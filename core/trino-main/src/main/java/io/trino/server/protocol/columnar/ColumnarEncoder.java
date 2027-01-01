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
package io.trino.server.protocol.columnar;

import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.trino.Session;
import io.trino.client.ClientCapabilities;
import io.trino.client.columnar.ColumnarFormat;
import io.trino.json.Json;
import io.trino.json.JsonItems;
import io.trino.server.protocol.JsonEncodingUtils.TypeEncoder;
import io.trino.server.protocol.OutputColumn;
import io.trino.spi.Page;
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
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.UuidType;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import io.trino.spi.type.VariantType;
import io.trino.type.JsonType;
import tools.jackson.core.JsonGenerator;
import tools.jackson.databind.json.JsonMapper;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.time.ZoneId;
import java.util.List;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.server.protocol.JsonEncodingUtils.createTypeEncoder;
import static io.trino.spi.StandardErrorCode.SERIALIZATION_ERROR;
import static io.trino.spi.type.Chars.padSpaces;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.DateTimeEncoding.unpackZoneKey;
import static java.util.Objects.requireNonNull;

/// Encodes pages in the [ColumnarFormat].
///
/// Blocks already have the layout of the format, so most columns are copied as whole arrays. A type without an
/// encoding of its own, and a client that lacks a capability which changes how values look, get the JSON protocol's
/// encoding of each value instead. That keeps the results of both protocols equal for every type.
public final class ColumnarEncoder
{
    private final List<VectorEncoder> encoders;
    private final int[] channels;

    public ColumnarEncoder(Session session, List<OutputColumn> columns, JsonMapper mapper)
    {
        EncoderFactory factory = new EncoderFactory(session.getClientCapabilities(), mapper);
        encoders = columns.stream()
                .map(column -> factory.create(column.type()))
                .collect(toImmutableList());
        channels = columns.stream()
                .mapToInt(OutputColumn::sourcePageChannel)
                .toArray();
    }

    /// Appends one batch for each page.
    public void encode(List<Page> pages, ColumnarOutput output)
    {
        for (Page page : pages) {
            output.writeBatchHeader(page.getPositionCount(), channels.length);
            for (int i = 0; i < channels.length; i++) {
                encodeVector(encoders.get(i), page.getBlock(channels[i]), output);
            }
        }
    }

    private static void encodeVector(VectorEncoder encoder, Block block, ColumnarOutput output)
    {
        switch (block) {
            case RunLengthEncodedBlock runLengthEncodedBlock -> {
                output.writeVectorHeader(ColumnarFormat.CONSTANT, 1);
                encoder.encode(runLengthEncodedBlock.getValue(), output);
            }
            case DictionaryBlock dictionaryBlock -> {
                ValueBlock dictionary = dictionaryBlock.getDictionary();
                int positionCount = dictionaryBlock.getPositionCount();
                if (encoder.prefersDictionary() && dictionary.getPositionCount() <= positionCount) {
                    output.writeVectorHeader(ColumnarFormat.DICTIONARY, dictionary.getPositionCount());
                    output.writeInts(dictionaryBlock.getRawIds(), dictionaryBlock.getRawIdsOffset(), positionCount);
                    encoder.encode(dictionary, output);
                }
                else {
                    encoder.encode(dictionary.copyPositions(dictionaryBlock.getRawIds(), dictionaryBlock.getRawIdsOffset(), positionCount), output);
                }
            }
            case ValueBlock valueBlock -> encoder.encode(valueBlock, output);
        }
    }

    private interface VectorEncoder
    {
        void encode(ValueBlock block, ColumnarOutput output);

        /// Whether a dictionary index is likely to be smaller than the value, or cheaper to decode.
        default boolean prefersDictionary()
        {
            return true;
        }
    }

    private record EncoderFactory(Set<String> capabilities, JsonMapper mapper)
    {
        private EncoderFactory
        {
            requireNonNull(capabilities, "capabilities is null");
            requireNonNull(mapper, "mapper is null");
        }

        public VectorEncoder create(Type type)
        {
            boolean parametricDateTime = supports(ClientCapabilities.PARAMETRIC_DATETIME);
            return switch (type) {
                case BooleanType _ -> new BooleanEncoder();
                case TinyintType _ -> new TinyintEncoder();
                case SmallintType _ -> new SmallintEncoder();
                case IntegerType _, DateType _ -> new IntEncoder(ColumnarFormat.INT32);
                case RealType _ -> new IntEncoder(ColumnarFormat.FLOAT32);
                case BigintType _ -> new LongEncoder(ColumnarFormat.INT64);
                case DoubleType _ -> new LongEncoder(ColumnarFormat.FLOAT64);
                case DecimalType decimalType -> decimalType.isShort() ? new LongEncoder(ColumnarFormat.INT64) : new LongDecimalEncoder();
                case VarcharType _, VarbinaryType _ -> new BytesEncoder();
                case CharType charType -> new CharEncoder(charType.getLength());
                case JsonType _ -> new JsonTextEncoder();
                case UuidType _ -> new UuidEncoder();
                case TimeType _ when parametricDateTime -> new LongEncoder(ColumnarFormat.INT64);
                case TimestampType timestampType when parametricDateTime -> timestampType.isShort() ? new LongEncoder(ColumnarFormat.INT64) : new LongTimestampEncoder();
                case TimestampWithTimeZoneType timestampType when parametricDateTime -> new TimestampWithTimeZoneEncoder(timestampType.isShort());
                case VariantType _ when supports(ClientCapabilities.VARIANT_BINARY) -> new VariantEncoder();
                case ArrayType arrayType -> new ArrayEncoder(create(arrayType.getElementType()));
                case MapType mapType when hasPlainKeys(mapType) -> new MapEncoder(create(mapType.getKeyType()), create(mapType.getValueType()));
                case RowType rowType -> new RowEncoder(rowType.getFieldTypes().stream().map(this::create).collect(toImmutableList()));
                case Type _ -> createJsonEncoder(type);
            };
        }

        /// The JSON protocol sends the key of a map as the text of its object, and the client parses it only for some
        /// types. These are the types for which that gives the same object as a value has outside a map.
        private static boolean hasPlainKeys(MapType type)
        {
            return switch (type.getKeyType()) {
                case BooleanType _, TinyintType _, SmallintType _, IntegerType _, BigintType _, RealType _, DoubleType _, DecimalType _,
                     VarcharType _, CharType _, VarbinaryType _, DateType _, UuidType _ -> true;
                case Type _ -> false;
            };
        }

        private JsonValueEncoder createJsonEncoder(Type type)
        {
            return new JsonValueEncoder(mapper, createTypeEncoder(
                    type,
                    supports(ClientCapabilities.PARAMETRIC_DATETIME),
                    supports(ClientCapabilities.PARAMETRIC_INTERVAL),
                    supports(ClientCapabilities.VARIANT),
                    supports(ClientCapabilities.VARIANT_BINARY)));
        }

        private boolean supports(ClientCapabilities capability)
        {
            return capabilities.contains(capability.toString());
        }
    }

    private static final class BooleanEncoder
            implements VectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ColumnarOutput output)
        {
            BitArrayBlock values = (BitArrayBlock) block;
            output.writeVectorHeader(ColumnarFormat.BITS, values.getValidityBitmap(), 0);
            output.writeBitmap(new Bitmap(values.getRawValues(), values.getRawValuesOffset(), values.getPositionCount()));
        }

        @Override
        public boolean prefersDictionary()
        {
            return false;
        }
    }

    private static final class TinyintEncoder
            implements VectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ColumnarOutput output)
        {
            ByteArrayBlock values = (ByteArrayBlock) block;
            output.writeVectorHeader(ColumnarFormat.INT8, values.getValidityBitmap(), 0);
            output.writeBytes(values.getRawValues(), values.getRawValuesOffset(), values.getPositionCount());
        }

        @Override
        public boolean prefersDictionary()
        {
            return false;
        }
    }

    private static final class SmallintEncoder
            implements VectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ColumnarOutput output)
        {
            ShortArrayBlock values = (ShortArrayBlock) block;
            output.writeVectorHeader(ColumnarFormat.INT16, values.getValidityBitmap(), 0);
            int start = output.reserve((long) values.getPositionCount() * Short.BYTES);
            output.slice().setShorts(start, values.getRawValues(), values.getRawValuesOffset(), values.getPositionCount());
        }

        @Override
        public boolean prefersDictionary()
        {
            return false;
        }
    }

    private record IntEncoder(byte encoding)
            implements VectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ColumnarOutput output)
        {
            IntArrayBlock values = (IntArrayBlock) block;
            output.writeVectorHeader(encoding, values.getValidityBitmap(), 0);
            output.writeInts(values.getRawValues(), values.getRawValuesOffset(), values.getPositionCount());
        }

        @Override
        public boolean prefersDictionary()
        {
            return false;
        }
    }

    private record LongEncoder(byte encoding)
            implements VectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ColumnarOutput output)
        {
            LongArrayBlock values = (LongArrayBlock) block;
            output.writeVectorHeader(encoding, values.getValidityBitmap(), 0);
            output.writeLongs(values.getRawValues(), values.getRawValuesOffset(), values.getPositionCount());
        }
    }

    private static final class LongDecimalEncoder
            implements VectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ColumnarOutput output)
        {
            Int128ArrayBlock values = (Int128ArrayBlock) block;
            output.writeVectorHeader(ColumnarFormat.INT128, values.getValidityBitmap(), 0);
            int start = output.reserve(values.getPositionCount() * 2L * Long.BYTES);
            Slice slice = output.slice();
            for (int i = 0; i < values.getPositionCount(); i++) {
                slice.setLong(start + i * 2 * Long.BYTES, values.getInt128Low(i));
                slice.setLong(start + i * 2 * Long.BYTES + Long.BYTES, values.getInt128High(i));
            }
        }
    }

    private static final class UuidEncoder
            implements VectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ColumnarOutput output)
        {
            Int128ArrayBlock values = (Int128ArrayBlock) block;
            output.writeVectorHeader(ColumnarFormat.BYTES16, values.getValidityBitmap(), 0);
            output.writeLongs(values.getRawValues(), values.getRawOffset() * 2, values.getPositionCount() * 2);
        }
    }

    private static final class BytesEncoder
            implements VectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ColumnarOutput output)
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
            output.writeVectorHeader(ColumnarFormat.BYTES, values.getValidityBitmap(), length);
            output.writeOffsets(offsets, base, positionCount);
            output.writeBytes(values.getRawSlice(), start, length);
        }
    }

    /// Writes text that has to be created for each value.
    private abstract static class TextEncoder
            implements VectorEncoder
    {
        protected abstract Slice text(ValueBlock block, int position);

        @Override
        public final void encode(ValueBlock block, ColumnarOutput output)
        {
            int positionCount = block.getPositionCount();
            int[] offsets = new int[positionCount + 1];
            DynamicSliceOutput bytes = new DynamicSliceOutput(positionCount * 16);
            for (int position = 0; position < positionCount; position++) {
                if (!block.isNull(position)) {
                    bytes.writeBytes(text(block, position));
                }
                offsets[position + 1] = bytes.size();
            }
            output.writeVectorHeader(ColumnarFormat.BYTES, block.getValidityBitmap(), bytes.size());
            output.writeOffsets(offsets, 0, positionCount);
            output.writeBytes(bytes.slice(), 0, bytes.size());
        }
    }

    private static final class CharEncoder
            extends TextEncoder
    {
        private final int length;

        private CharEncoder(int length)
        {
            this.length = length;
        }

        @Override
        protected Slice text(ValueBlock block, int position)
        {
            return padSpaces(((VariableWidthBlock) block).getSlice(position), length);
        }
    }

    private static final class JsonTextEncoder
            extends TextEncoder
    {
        @Override
        protected Slice text(ValueBlock block, int position)
        {
            return JsonItems.toText((Json) JsonType.JSON.getObject(block, position));
        }
    }

    private static final class LongTimestampEncoder
            implements VectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ColumnarOutput output)
        {
            Fixed12Block values = (Fixed12Block) block;
            output.writeVectorHeader(ColumnarFormat.ROW, values.getValidityBitmap(), 2);
            output.writeVectorHeader(ColumnarFormat.INT64, 0);
            int micros = output.reserve((long) values.getPositionCount() * Long.BYTES);
            for (int i = 0; i < values.getPositionCount(); i++) {
                output.slice().setLong(micros + i * Long.BYTES, values.getFixed12First(i));
            }
            writeSecond(values, output);
        }
    }

    private static void writeSecond(Fixed12Block values, ColumnarOutput output)
    {
        output.writeVectorHeader(ColumnarFormat.INT32, 0);
        int start = output.reserve((long) values.getPositionCount() * Integer.BYTES);
        for (int i = 0; i < values.getPositionCount(); i++) {
            output.slice().setInt(start + i * Integer.BYTES, values.getFixed12Second(i));
        }
    }

    private record TimestampWithTimeZoneEncoder(boolean isShort)
            implements VectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ColumnarOutput output)
        {
            int positionCount = block.getPositionCount();
            output.writeVectorHeader(ColumnarFormat.ROW, block.getValidityBitmap(), isShort ? 3 : 4);

            output.writeVectorHeader(ColumnarFormat.INT64, 0);
            int millis = output.reserve((long) positionCount * Long.BYTES);
            int[] zoneOffsets = new int[positionCount];
            int[] zoneNameOffsets = new int[positionCount + 1];
            DynamicSliceOutput zoneNames = new DynamicSliceOutput(positionCount * 4);
            short lastZoneKey = -1;
            ZoneId zone = null;
            Slice zoneName = null;
            boolean singleZone = !block.mayHaveNull();
            for (int i = 0; i < positionCount; i++) {
                long epochMillis = 0;
                if (!block.isNull(i)) {
                    long packed = isShort ? ((LongArrayBlock) block).getLong(i) : ((Fixed12Block) block).getFixed12First(i);
                    short zoneKey = unpackZoneKey(packed).getKey();
                    if (zone == null || zoneKey != lastZoneKey) {
                        singleZone &= zone == null;
                        lastZoneKey = zoneKey;
                        zone = unpackZoneKey(packed).getZoneId();
                        zoneName = utf8Slice(zone.getId());
                    }
                    epochMillis = unpackMillisUtc(packed);
                    zoneOffsets[i] = zone.getRules().getOffset(Instant.ofEpochMilli(epochMillis)).getTotalSeconds();
                    zoneNames.writeBytes(zoneName);
                }
                output.slice().setLong(millis + i * Long.BYTES, epochMillis);
                zoneNameOffsets[i + 1] = zoneNames.size();
            }

            output.writeVectorHeader(ColumnarFormat.INT32, 0);
            output.writeInts(zoneOffsets, 0, positionCount);

            if (singleZone && zone != null) {
                output.writeVectorHeader(ColumnarFormat.CONSTANT, 1);
                positionCount = 1;
            }
            output.writeVectorHeader(ColumnarFormat.BYTES, zoneNameOffsets[positionCount]);
            output.writeOffsets(zoneNameOffsets, 0, positionCount);
            output.writeBytes(zoneNames.slice(), 0, zoneNameOffsets[positionCount]);

            if (!isShort) {
                writeSecond((Fixed12Block) block, output);
            }
        }
    }

    private static final class VariantEncoder
            implements VectorEncoder
    {
        private final VectorEncoder bytesEncoder = new BytesEncoder();

        @Override
        public void encode(ValueBlock block, ColumnarOutput output)
        {
            VariantBlock values = (VariantBlock) block;
            output.writeVectorHeader(ColumnarFormat.ROW, values.getValidityBitmap(), 2);
            encodeVector(bytesEncoder, values.getMetadata(), output);
            encodeVector(bytesEncoder, values.getValues(), output);
        }
    }

    private record ArrayEncoder(VectorEncoder elementEncoder)
            implements VectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ColumnarOutput output)
        {
            ArrayBlock arrays = (ArrayBlock) block;
            Block elements = arrays.getElementsBlock();
            output.writeVectorHeader(ColumnarFormat.ARRAY, arrays.getValidityBitmap(), elements.getPositionCount());
            output.writeOffsets(arrays.getRawOffsets(), arrays.getOffsetBase(), arrays.getPositionCount());
            encodeVector(elementEncoder, elements, output);
        }
    }

    private record MapEncoder(VectorEncoder keyEncoder, VectorEncoder valueEncoder)
            implements VectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ColumnarOutput output)
        {
            MapBlock maps = (MapBlock) block;
            Block keys = maps.getKeyBlock();
            output.writeVectorHeader(ColumnarFormat.MAP, maps.getValidityBitmap(), keys.getPositionCount());
            output.writeOffsets(maps.getRawOffsets(), maps.getOffsetBase(), maps.getPositionCount());
            encodeVector(keyEncoder, keys, output);
            encodeVector(valueEncoder, maps.getValueBlock(), output);
        }
    }

    private record RowEncoder(List<VectorEncoder> fieldEncoders)
            implements VectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ColumnarOutput output)
        {
            RowBlock rows = (RowBlock) block;
            output.writeVectorHeader(ColumnarFormat.ROW, rows.getValidityBitmap(), fieldEncoders.size());
            for (int i = 0; i < fieldEncoders.size(); i++) {
                encodeVector(fieldEncoders.get(i), rows.getFieldBlock(i), output);
            }
        }
    }

    private record JsonValueEncoder(JsonMapper mapper, TypeEncoder typeEncoder)
            implements VectorEncoder
    {
        @Override
        public void encode(ValueBlock block, ColumnarOutput output)
        {
            ByteArrayOutputStream json = new ByteArrayOutputStream();
            try (JsonGenerator generator = mapper.createGenerator(json)) {
                generator.writeStartArray();
                for (int position = 0; position < block.getPositionCount(); position++) {
                    typeEncoder.encode(generator, block, position);
                }
                generator.writeEndArray();
            }
            catch (IOException e) {
                throw new TrinoException(SERIALIZATION_ERROR, "Could not serialize data to JSON", e);
            }
            output.writeVectorHeader(ColumnarFormat.JSON, json.size());
            output.writeBytes(json.toByteArray(), 0, json.size());
        }
    }
}
