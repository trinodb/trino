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
import io.trino.spi.block.Int128ArrayBlock;
import jakarta.annotation.Nullable;

import java.util.Optional;

import static io.trino.execution.buffer.PackedBlockFormat.checkArraySize;
import static io.trino.execution.buffer.PackedBlockFormat.corrupt;
import static io.trino.execution.buffer.PackedBlockFormat.expandNonNullPairs;
import static io.trino.execution.buffer.PackedValueReader.valueCount;
import static java.lang.Math.min;

/// Writes an [Int128ArrayBlock] as its validity and its non-null values. When every value fits in 64 bits, as for most
/// decimals, only the low words are sent, packed like a long column; otherwise both words are sent at native width and
/// compressed when they are compressible. See [PackedBlockFormat].
public class PackedInt128ArrayBlockEncoding
        implements PackedBlockEncoding
{
    public static final String NAME = "PACKED_INT128";
    private static final byte SIGN_EXTENDED = 0;
    private static final byte FULL_WIDTH = 1;

    @Override
    public String getName()
    {
        return NAME;
    }

    @Override
    public Class<? extends Block> getBlockClass()
    {
        return Int128ArrayBlock.class;
    }

    @Override
    public void writeBlock(BlockEncodingSerde blockEncodingSerde, SliceOutput sliceOutput, Block block)
    {
        Int128ArrayBlock int128ArrayBlock = (Int128ArrayBlock) block;
        int positionCount = int128ArrayBlock.getPositionCount();
        int offset = int128ArrayBlock.getRawOffset();
        long[] values = int128ArrayBlock.getRawValues();
        long[] valueIsValid = int128ArrayBlock.getRawValueIsValid();
        sliceOutput.appendInt(positionCount);
        PackedValueWriter writer = PackedValueWriter.forSerde(blockEncodingSerde);
        int nonNullCount = writer.writeValidity(sliceOutput, valueIsValid, offset, positionCount);

        boolean signExtended = isSignExtendedInt64(values, offset, positionCount, valueIsValid);
        sliceOutput.writeByte(signExtended ? SIGN_EXTENDED : FULL_WIDTH);
        if (!signExtended && nonNullCount == positionCount) {
            writer.writeNative(sliceOutput, values, offset * 2, positionCount * 2, Long.BYTES, true);
            return;
        }
        int wordsPerValue = signExtended ? 1 : 2;
        // the words of the non-null values, gathered without branches as in PackedBlockFormat
        long[] words = writer.longScratch(positionCount * wordsPerValue + 2);
        int filled = 0;
        for (int position = 0; position < positionCount; position += Long.SIZE) {
            int bitCount = min(Long.SIZE, positionCount - position);
            long valid = -1L;
            if (nonNullCount < positionCount) {
                valid = Bitmap.getBits(valueIsValid, offset, position, bitCount);
            }
            for (int bit = 0; bit < bitCount; bit++) {
                int index = (offset + position + bit) * 2;
                long isValid = (valid >>> bit) & 1;
                if (signExtended) {
                    words[filled] = values[index + 1];
                }
                else {
                    words[filled] = values[index];
                    words[filled + 1] = values[index + 1];
                }
                filled += (int) isValid * wordsPerValue;
            }
        }
        if (signExtended) {
            writer.writeIntegers(sliceOutput, words, 0, nonNullCount, Long.BYTES, true);
            writer.addSavedBytes((long) nonNullCount * Long.BYTES);
        }
        else {
            writer.writeNative(sliceOutput, words, 0, nonNullCount * 2, Long.BYTES, true);
        }
    }

    /// Returns true if the high word of every non-null value is the sign extension of its low word.
    private static boolean isSignExtendedInt64(long[] values, int offset, int positionCount, @Nullable long[] valueIsValid)
    {
        for (int position = 0; position < positionCount; position++) {
            int index = (offset + position) * 2;
            if (values[index] != (values[index + 1] >> 63) && (valueIsValid == null || Bitmap.isSet(valueIsValid, offset, position))) {
                return false;
            }
        }
        return true;
    }

    @Override
    public Block readBlock(BlockEncodingSerde blockEncodingSerde, SliceInput sliceInput)
    {
        PackedValueReader reader = new PackedValueReader(sliceInput);
        int positionCount = reader.readPositionCount();
        // check the size of the values before allocating anything, and allocate them after their header
        int valuesLength = checkArraySize(positionCount * 2L);
        long[] valueIsValid = reader.readValidity(positionCount);
        int valueCount = valueCount(positionCount, valueIsValid);
        byte encoding = sliceInput.readByte();
        if (encoding == SIGN_EXTENDED) {
            int header = reader.readIntegersHeader(valueCount, Long.BYTES);
            long[] values = new long[valuesLength];
            // read the low words into the upper half, then spread them out front to back; a word never moves backwards
            reader.readLongs(header, values, positionCount, positionCount, valueCount, valueIsValid);
            for (int position = 0; position < positionCount; position++) {
                long low = values[positionCount + position];
                values[position * 2] = low >> 63;
                values[position * 2 + 1] = low;
            }
            return new Int128ArrayBlock(positionCount, Optional.ofNullable(valueIsValid), values);
        }
        if (encoding != FULL_WIDTH) {
            throw corrupt("unknown Int128 encoding " + encoding);
        }
        int header = reader.readNativeHeader(valueCount * 2, Long.BYTES);
        long[] values = new long[valuesLength];
        // read the non-null values into the tail and spread them forward in place
        int source = (positionCount - valueCount) * 2;
        reader.readNative(header, values, source, valueCount * 2, Long.BYTES);
        if (valueIsValid != null) {
            expandNonNullPairs(values, positionCount, valueIsValid, source);
        }
        return new Int128ArrayBlock(positionCount, Optional.ofNullable(valueIsValid), values);
    }
}
