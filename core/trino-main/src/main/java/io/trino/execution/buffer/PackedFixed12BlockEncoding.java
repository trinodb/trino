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
package io.trino.execution.buffer;

import io.airlift.slice.SliceInput;
import io.airlift.slice.SliceOutput;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.block.Fixed12Block;

import java.util.Optional;

import static io.trino.execution.buffer.PackedBlockFormat.checkArraySize;
import static io.trino.spi.block.Fixed12Block.encodeFixed12;
import static java.lang.Math.min;

/// Writes a [Fixed12Block] as its validity and the non-null values split into two packed columns, their last 4 bytes
/// and then their first 8, so a column such as `timestamp(6) with time zone` packs both its fraction and its clustered
/// instants. See [PackedBlockFormat].
public class PackedFixed12BlockEncoding
        implements PackedBlockEncoding
{
    public static final String NAME = "PACKED_FIXED12";

    @Override
    public String getName()
    {
        return NAME;
    }

    @Override
    public Class<? extends Block> getBlockClass()
    {
        return Fixed12Block.class;
    }

    @Override
    public void writeBlock(BlockEncodingSerde blockEncodingSerde, SliceOutput sliceOutput, Block block)
    {
        Fixed12Block fixed12Block = (Fixed12Block) block;
        int positionCount = fixed12Block.getPositionCount();
        int offset = fixed12Block.getRawOffset();
        int[] values = fixed12Block.getRawValues();
        long[] valueIsValid = fixed12Block.getRawValueIsValid();
        sliceOutput.appendInt(positionCount);
        PackedValueWriter writer = PackedValueWriter.forSerde(blockEncodingSerde);
        int nonNullCount = writer.writeValidity(sliceOutput, valueIsValid, offset, positionCount);

        // the two parts of the non-null values, gathered without branches as in PackedBlockFormat
        long[] firsts = writer.longScratch(positionCount + 1);
        int[] seconds = writer.intScratch(positionCount + 1);
        int filled = 0;
        for (int position = 0; position < positionCount; position += Long.SIZE) {
            int bitCount = min(Long.SIZE, positionCount - position);
            long valid = -1L;
            if (nonNullCount < positionCount) {
                valid = Bitmap.getBits(valueIsValid, offset, position, bitCount);
            }
            for (int bit = 0; bit < bitCount; bit++) {
                // decoded in place; calling the Fixed12Block decoders here measured 7% slower
                int entry = (offset + position + bit) * 3;
                firsts[filled] = (values[entry] & 0xFFFF_FFFFL) | ((long) values[entry + 1] << 32);
                seconds[filled] = values[entry + 2];
                filled += (int) (valid >>> bit) & 1;
            }
        }
        writer.writeIntegers(sliceOutput, seconds, 0, nonNullCount, Integer.BYTES, false);
        writer.writeIntegers(sliceOutput, firsts, 0, nonNullCount, Long.BYTES, false);
    }

    @Override
    public Block readBlock(BlockEncodingSerde blockEncodingSerde, SliceInput sliceInput)
    {
        PackedValueReader reader = new PackedValueReader(sliceInput);
        int positionCount = reader.readPositionCount();
        // check the size of the values before allocating their parts
        int valuesLength = checkArraySize(positionCount * 3L);
        long[] valueIsValid = reader.readValidity(positionCount);
        int[] seconds = reader.readInts(positionCount, valueIsValid);
        long[] firsts = reader.readLongs(positionCount, valueIsValid);
        int[] values = new int[valuesLength];
        for (int position = 0; position < positionCount; position++) {
            encodeFixed12(firsts[position], seconds[position], values, position);
        }
        return new Fixed12Block(positionCount, Optional.ofNullable(valueIsValid), values);
    }
}
