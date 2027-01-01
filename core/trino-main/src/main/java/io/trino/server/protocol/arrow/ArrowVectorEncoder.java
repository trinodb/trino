/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.server.protocol.arrow;

import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.Fixed12Block;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.type.TimeZoneKey;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;

import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.DateTimeEncoding.unpackZoneKey;
import static java.util.Objects.requireNonNull;

/// Appends the values of a block to a batch, as one Arrow array.
interface ArrowVectorEncoder
{
    void encode(ValueBlock block, ArrowBatch batch);

    /// Encodes any block. Dictionaries and repeated values are expanded: an Arrow stream has the dictionaries outside the
    /// batches, and fixes in the schema which columns use one.
    static void encodeVector(ArrowVectorEncoder encoder, Block block, ArrowBatch batch)
    {
        ValueBlock values = switch (block) {
            case RunLengthEncodedBlock runLengthEncodedBlock -> runLengthEncodedBlock.getValue().copyPositions(new int[block.getPositionCount()], 0, block.getPositionCount());
            case DictionaryBlock dictionaryBlock -> dictionaryBlock.getDictionary().copyPositions(dictionaryBlock.getRawIds(), dictionaryBlock.getRawIdsOffset(), block.getPositionCount());
            case ValueBlock valueBlock -> valueBlock;
        };
        encoder.encode(values, batch);
    }

    /// All values are null, and the array has no buffers.
    final class NullEncoder
            implements ArrowVectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ArrowBatch batch)
        {
            batch.addNode(block.getPositionCount(), block.getPositionCount());
        }
    }

    final class BooleanEncoder
            implements ArrowVectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ArrowBatch batch)
        {
            BitArrayBlock values = (BitArrayBlock) block;
            batch.addNode(values.getPositionCount(), values.getValidityBitmap());
            batch.writeBitmap(new Bitmap(values.getRawValues(), values.getRawValuesOffset(), values.getPositionCount()));
        }
    }

    final class ByteEncoder
            implements ArrowVectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ArrowBatch batch)
        {
            ByteArrayBlock values = (ByteArrayBlock) block;
            batch.addNode(values.getPositionCount(), values.getValidityBitmap());
            batch.writeBytes(values.getRawValues(), values.getRawValuesOffset(), values.getPositionCount());
        }
    }

    final class ShortEncoder
            implements ArrowVectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ArrowBatch batch)
        {
            ShortArrayBlock values = (ShortArrayBlock) block;
            batch.addNode(values.getPositionCount(), values.getValidityBitmap());
            int start = batch.reserve((long) values.getPositionCount() * Short.BYTES);
            batch.body().setShorts(start, values.getRawValues(), values.getRawValuesOffset(), values.getPositionCount());
        }
    }

    final class IntEncoder
            implements ArrowVectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ArrowBatch batch)
        {
            IntArrayBlock values = (IntArrayBlock) block;
            batch.addNode(values.getPositionCount(), values.getValidityBitmap());
            batch.writeInts(values.getRawValues(), values.getRawValuesOffset(), values.getPositionCount());
        }
    }

    final class LongEncoder
            implements ArrowVectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ArrowBatch batch)
        {
            LongArrayBlock values = (LongArrayBlock) block;
            batch.addNode(values.getPositionCount(), values.getValidityBitmap());
            batch.writeLongs(values.getRawValues(), values.getRawValuesOffset(), values.getPositionCount());
        }
    }

    final class ShortDecimalEncoder
            implements ArrowVectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ArrowBatch batch)
        {
            LongArrayBlock values = (LongArrayBlock) block;
            batch.addNode(values.getPositionCount(), values.getValidityBitmap());
            int start = batch.reserve(values.getPositionCount() * 2L * Long.BYTES);
            Slice body = batch.body();
            for (int position = 0; position < values.getPositionCount(); position++) {
                long value = values.getLong(position);
                body.setLong(start + position * 2 * Long.BYTES, value);
                body.setLong(start + position * 2 * Long.BYTES + Long.BYTES, value >> (Long.SIZE - 1));
            }
        }
    }

    final class LongDecimalEncoder
            implements ArrowVectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ArrowBatch batch)
        {
            Int128ArrayBlock values = (Int128ArrayBlock) block;
            batch.addNode(values.getPositionCount(), values.getValidityBitmap());
            int start = batch.reserve(values.getPositionCount() * 2L * Long.BYTES);
            Slice body = batch.body();
            for (int position = 0; position < values.getPositionCount(); position++) {
                body.setLong(start + position * 2 * Long.BYTES, values.getInt128Low(position));
                body.setLong(start + position * 2 * Long.BYTES + Long.BYTES, values.getInt128High(position));
            }
        }
    }

    final class UuidEncoder
            implements ArrowVectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ArrowBatch batch)
        {
            Int128ArrayBlock values = (Int128ArrayBlock) block;
            batch.addNode(values.getPositionCount(), values.getValidityBitmap());
            batch.writeLongs(values.getRawValues(), values.getRawOffset() * 2, values.getPositionCount() * 2);
        }
    }

    /// @param picosPerUnit the picoseconds in the unit of the Arrow type
    record TimeEncoder(long picosPerUnit)
            implements ArrowVectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ArrowBatch batch)
        {
            LongArrayBlock values = (LongArrayBlock) block;
            batch.addNode(values.getPositionCount(), values.getValidityBitmap());
            int start = batch.reserve((long) values.getPositionCount() * Long.BYTES);
            Slice body = batch.body();
            for (int position = 0; position < values.getPositionCount(); position++) {
                body.setLong(start + position * Long.BYTES, values.getLong(position) / picosPerUnit);
            }
        }
    }

    record TimestampEncoder(boolean isShort, ArrowTimeUnit unit)
            implements ArrowVectorEncoder
    {
        public TimestampEncoder
        {
            requireNonNull(unit, "unit is null");
        }

        @Override
        public void encode(ValueBlock block, ArrowBatch batch)
        {
            int positionCount = block.getPositionCount();
            batch.addNode(positionCount, block.getValidityBitmap());
            int start = batch.reserve((long) positionCount * Long.BYTES);
            Slice body = batch.body();
            for (int position = 0; position < positionCount; position++) {
                long value = 0;
                if (!block.isNull(position)) {
                    if (isShort) {
                        value = unit.fromEpochMicros(((LongArrayBlock) block).getLong(position), 0);
                    }
                    else {
                        Fixed12Block values = (Fixed12Block) block;
                        value = unit.fromEpochMicros(values.getFixed12First(position), values.getFixed12Second(position));
                    }
                }
                body.setLong(start + position * Long.BYTES, value);
            }
        }
    }

    /// Writes the instants of timestamps with time zone.
    record InstantEncoder(boolean isShort, ArrowTimeUnit unit)
            implements ArrowVectorEncoder
    {
        public InstantEncoder
        {
            requireNonNull(unit, "unit is null");
        }

        @Override
        public void encode(ValueBlock block, ArrowBatch batch)
        {
            batch.addNode(block.getPositionCount(), block.getValidityBitmap());
            writeInstants(block, batch);
        }

        void writeInstants(ValueBlock block, ArrowBatch batch)
        {
            int positionCount = block.getPositionCount();
            int start = batch.reserve((long) positionCount * Long.BYTES);
            Slice body = batch.body();
            for (int position = 0; position < positionCount; position++) {
                long value = 0;
                if (!block.isNull(position)) {
                    if (isShort) {
                        value = unit.fromEpochMicros(unpackMillisUtc(((LongArrayBlock) block).getLong(position)) * 1_000, 0);
                    }
                    else {
                        Fixed12Block values = (Fixed12Block) block;
                        int picosOfMilli = values.getFixed12Second(position);
                        long epochMicros = unpackMillisUtc(values.getFixed12First(position)) * 1_000 + picosOfMilli / 1_000_000;
                        value = unit.fromEpochMicros(epochMicros, picosOfMilli % 1_000_000);
                    }
                }
                body.setLong(start + position * Long.BYTES, value);
            }
        }
    }

    /// Writes instants, and the offset of the time zone at each instant.
    record TimestampWithOffsetEncoder(boolean isShort, InstantEncoder instantEncoder)
            implements ArrowVectorEncoder
    {
        public TimestampWithOffsetEncoder
        {
            requireNonNull(instantEncoder, "instantEncoder is null");
        }

        @Override
        public void encode(ValueBlock block, ArrowBatch batch)
        {
            int positionCount = block.getPositionCount();
            batch.addNode(positionCount, block.getValidityBitmap());

            batch.addNode(positionCount, Optional.empty());
            instantEncoder.writeInstants(block, batch);

            batch.addNode(positionCount, Optional.empty());
            int start = batch.reserve((long) positionCount * Short.BYTES);
            Slice body = batch.body();
            for (int position = 0; position < positionCount; position++) {
                int offsetMinutes = 0;
                if (!block.isNull(position)) {
                    offsetMinutes = offsetMinutes(isShort ? ((LongArrayBlock) block).getLong(position) : ((Fixed12Block) block).getFixed12First(position));
                }
                body.setShort(start + position * Short.BYTES, offsetMinutes);
            }
        }

        private static int offsetMinutes(long packedDateTimeWithZone)
        {
            TimeZoneKey zone = unpackZoneKey(packedDateTimeWithZone);
            ZoneOffset offset = zone.getZoneId().getRules().getOffset(Instant.ofEpochMilli(unpackMillisUtc(packedDateTimeWithZone)));
            if (offset.getTotalSeconds() % 60 != 0) {
                throw new TrinoException(
                        NOT_SUPPORTED,
                        "An Arrow timestamp with an offset has whole minutes, and the time zone %s had the offset %s at the time. Change the time zone with AT TIME ZONE, or disable arrow_strict_types.".formatted(zone.getId(), offset));
            }
            return offset.getTotalSeconds() / 60;
        }
    }

    /// @param nullable whether the nulls of the block are nulls in the array. They are empty values otherwise.
    record BytesEncoder(boolean nullable)
            implements ArrowVectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ArrowBatch batch)
        {
            VariableWidthBlock values = (VariableWidthBlock) block;
            int positionCount = values.getPositionCount();
            int[] offsets = values.getRawOffsets();
            int base = values.getRawArrayBase();
            int start = 0;
            int length = 0;
            if (positionCount > 0) {
                start = offsets[base];
                length = offsets[base + positionCount] - start;
            }
            batch.addNode(positionCount, nullable ? values.getValidityBitmap() : Optional.empty());
            batch.writeOffsets(offsets, base, positionCount);
            batch.writeBytes(values.getRawSlice(), start, length);
        }
    }

    /// Writes bytes that have to be created for each value.
    record ConvertedBytesEncoder(Conversion conversion)
            implements ArrowVectorEncoder
    {
        public ConvertedBytesEncoder
        {
            requireNonNull(conversion, "conversion is null");
        }

        @Override
        public void encode(ValueBlock block, ArrowBatch batch)
        {
            int positionCount = block.getPositionCount();
            int[] offsets = new int[positionCount + 1];
            DynamicSliceOutput bytes = new DynamicSliceOutput(positionCount * 16);
            for (int position = 0; position < positionCount; position++) {
                if (!block.isNull(position)) {
                    bytes.writeBytes(conversion.convert(block, position));
                }
                offsets[position + 1] = bytes.size();
            }
            batch.addNode(positionCount, block.getValidityBitmap());
            batch.writeOffsets(offsets, 0, positionCount);
            batch.writeBytes(bytes.slice(), 0, bytes.size());
        }

        interface Conversion
        {
            Slice convert(ValueBlock block, int position);
        }
    }

    final class VariantEncoder
            implements ArrowVectorEncoder
    {
        private static final ArrowVectorEncoder BYTES_ENCODER = new BytesEncoder(false);

        @Override
        public void encode(ValueBlock block, ArrowBatch batch)
        {
            VariantBlock values = (VariantBlock) block;
            batch.addNode(values.getPositionCount(), values.getValidityBitmap());
            encodeVector(BYTES_ENCODER, values.getMetadata(), batch);
            encodeVector(BYTES_ENCODER, values.getValues(), batch);
        }
    }

    record ListEncoder(ArrowVectorEncoder elementEncoder)
            implements ArrowVectorEncoder
    {
        public ListEncoder
        {
            requireNonNull(elementEncoder, "elementEncoder is null");
        }

        @Override
        public void encode(ValueBlock block, ArrowBatch batch)
        {
            ArrayBlock arrays = (ArrayBlock) block;
            batch.addNode(arrays.getPositionCount(), arrays.getValidityBitmap());
            batch.writeOffsets(arrays.getRawOffsets(), arrays.getOffsetBase(), arrays.getPositionCount());
            encodeVector(elementEncoder, arrays.getElementsBlock(), batch);
        }
    }

    record MapEncoder(ArrowVectorEncoder keyEncoder, ArrowVectorEncoder valueEncoder)
            implements ArrowVectorEncoder
    {
        public MapEncoder
        {
            requireNonNull(keyEncoder, "keyEncoder is null");
            requireNonNull(valueEncoder, "valueEncoder is null");
        }

        @Override
        public void encode(ValueBlock block, ArrowBatch batch)
        {
            MapBlock maps = (MapBlock) block;
            Block keys = maps.getKeyBlock();
            batch.addNode(maps.getPositionCount(), maps.getValidityBitmap());
            batch.writeOffsets(maps.getRawOffsets(), maps.getOffsetBase(), maps.getPositionCount());

            // the entries are structs
            batch.addNode(keys.getPositionCount(), Optional.empty());
            encodeVector(keyEncoder, keys, batch);
            encodeVector(valueEncoder, maps.getValueBlock(), batch);
        }
    }

    record StructEncoder(List<ArrowVectorEncoder> fieldEncoders)
            implements ArrowVectorEncoder
    {
        public StructEncoder
        {
            requireNonNull(fieldEncoders, "fieldEncoders is null");
        }

        @Override
        public void encode(ValueBlock block, ArrowBatch batch)
        {
            RowBlock rows = (RowBlock) block;
            batch.addNode(rows.getPositionCount(), rows.getValidityBitmap());
            for (int i = 0; i < fieldEncoders.size(); i++) {
                encodeVector(fieldEncoders.get(i), rows.getFieldBlock(i), batch);
            }
        }
    }
}
