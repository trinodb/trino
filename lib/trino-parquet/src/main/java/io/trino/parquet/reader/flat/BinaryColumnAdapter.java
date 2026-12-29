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
package io.trino.parquet.reader.flat;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.Block;
import io.trino.spi.block.VariableWidthBlock;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.clear;
import static io.trino.spi.block.Bitmap.countTransitions;
import static io.trino.spi.block.Bitmap.getBits;
import static java.lang.Math.min;
import static java.util.Arrays.fill;

public class BinaryColumnAdapter
        implements ColumnAdapter<BinaryBuffer>
{
    public static final BinaryColumnAdapter BINARY_ADAPTER = new BinaryColumnAdapter();

    @Override
    public BinaryBuffer createBuffer(int batchSize)
    {
        return new BinaryBuffer(batchSize);
    }

    @Override
    public BinaryBuffer createTemporaryBuffer(int currentOffset, int size, BinaryBuffer buffer)
    {
        return buffer.withTemporaryOffsets(currentOffset, size);
    }

    @Override
    public Block createNullableBlock(long[] valueIsValid, BinaryBuffer values)
    {
        return createBlock(values, Optional.of(valueIsValid));
    }

    @Override
    public Block createNullableDictionaryBlock(BinaryBuffer dictionary, int nonNullsCount)
    {
        checkArgument(
                dictionary.getValueCount() == nonNullsCount + 1,
                "Dictionary buffer size %s did not match the expected value of %s",
                dictionary.getValueCount(),
                nonNullsCount + 1);
        long[] valueIsValid = allocateWords(nonNullsCount + 1, true);
        clear(valueIsValid, 0, nonNullsCount);
        // Overwrite the next after last position with an empty value. This will be used as null.
        int[] offsets = dictionary.getOffsets();
        offsets[nonNullsCount + 1] = offsets[nonNullsCount];
        return createBlock(dictionary, Optional.of(valueIsValid));
    }

    @Override
    public Block createNonNullBlock(BinaryBuffer values)
    {
        return createBlock(values, Optional.empty());
    }

    protected Block createBlock(BinaryBuffer values, Optional<long[]> valueIsValid)
    {
        return new VariableWidthBlock(values.getValueCount(), values.asSlice(), values.getOffsets(), valueIsValid);
    }

    @Override
    public void unpackNullValues(BinaryBuffer sourceBuffer, BinaryBuffer destinationBuffer, long[] valueIsValid, int destOffset, int nonNullCount, int totalValuesCount)
    {
        // Benchmarking shows scalar copying is faster once a validity word contains this many short runs.
        int scalarCopyTransitionThreshold = 12;
        int endOffset = destOffset + totalValuesCount;
        int srcOffset = 0;
        int[] destination = destinationBuffer.getOffsets();
        int[] source = sourceBuffer.getOffsets();

        while (srcOffset < nonNullCount && destOffset < endOffset) {
            int bitsInWord = min(Long.SIZE, endOffset - destOffset);
            long validBits = getBits(valueIsValid, 0, destOffset, bitsInWord);
            if (validBits == 0) {
                fill(destination, destOffset, destOffset + bitsInWord, source[srcOffset]);
                destOffset += bitsInWord;
                continue;
            }
            if (Long.bitCount(validBits) == bitsInWord) {
                System.arraycopy(source, srcOffset, destination, destOffset, bitsInWord);
                srcOffset += bitsInWord;
                destOffset += bitsInWord;
                continue;
            }
            if (countTransitions(validBits, bitsInWord) >= scalarCopyTransitionThreshold) {
                int endOffsetInWord = destOffset + bitsInWord;
                while (destOffset < endOffsetInWord) {
                    destination[destOffset] = source[srcOffset];
                    srcOffset += (int) (validBits & 1);
                    destOffset++;
                    validBits >>>= 1;
                }
                continue;
            }

            int offsetInWord = 0;
            while (offsetInWord < bitsInWord) {
                int nullCount = min(Long.numberOfTrailingZeros(validBits), bitsInWord - offsetInWord);
                fill(destination, destOffset, destOffset + nullCount, source[srcOffset]);
                destOffset += nullCount;
                offsetInWord += nullCount;
                validBits >>>= nullCount;
                if (offsetInWord == bitsInWord) {
                    break;
                }

                int validCount = min(Long.numberOfTrailingZeros(~validBits), bitsInWord - offsetInWord);
                if (validCount == 1) {
                    // Avoid System.arraycopy overhead for singleton valid runs.
                    destination[destOffset] = source[srcOffset];
                }
                else {
                    System.arraycopy(source, srcOffset, destination, destOffset, validCount);
                }
                srcOffset += validCount;
                destOffset += validCount;
                offsetInWord += validCount;
                validBits >>>= validCount;
            }
        }
        // The last+1 offset is always a sentinel value equal to last offset + last position length.
        // In case of null values at the end, the last offset value needs to be repeated for every null position
        while (destOffset <= endOffset) {
            destination[destOffset++] = source[nonNullCount];
        }
    }

    @Override
    public void decodeDictionaryIds(BinaryBuffer values, int offset, int length, int[] ids, int idsOffset, BinaryBuffer dictionary)
    {
        Slice dictionarySlice = dictionary.asSlice();
        int[] outputOffsets = values.getOffsets();
        int[] dictionaryOffsets = dictionary.getOffsets();
        int outputLength = 0;
        for (int i = 0; i < length; i++) {
            int id = ids[idsOffset + i];
            int positionLength = dictionaryOffsets[id + 1] - dictionaryOffsets[id];
            outputLength += positionLength;
            outputOffsets[offset + i + 1] = outputOffsets[offset + i] + positionLength;
        }
        byte[] outputChunk = new byte[outputLength];
        int outputIndex = 0;
        for (int i = 0; i < length; i++) {
            int id = ids[idsOffset + i];
            int startIndex = dictionaryOffsets[id];
            int endIndex = dictionaryOffsets[id + 1];
            int positionLength = endIndex - startIndex;
            dictionarySlice.getBytes(startIndex, outputChunk, outputIndex, positionLength);
            outputIndex += positionLength;
        }

        values.addChunk(Slices.wrappedBuffer(outputChunk));
    }

    @Override
    public void decodeNullableDictionaryIds(BinaryBuffer values, long[] valueIsValid, int offset, int nonNullCount, int length, int[] ids, BinaryBuffer dictionary)
    {
        int[] outputOffsets = values.getOffsets();
        int[] dictionaryOffsets = dictionary.getOffsets();
        int startDataOffset = outputOffsets[offset];
        int dataOffset = startDataOffset;
        int idsOffset = 0;
        int endOffset = offset + length;
        while (offset < endOffset) {
            int bitsInWord = min(Long.SIZE, endOffset - offset);
            long validBits = getBits(valueIsValid, 0, offset, bitsInWord);
            if (validBits == 0) {
                fill(outputOffsets, offset + 1, offset + bitsInWord + 1, dataOffset);
            }
            else if (validBits == -1L) {
                for (int i = 0; i < Long.SIZE; i++) {
                    int id = ids[idsOffset + i];
                    dataOffset += dictionaryOffsets[id + 1] - dictionaryOffsets[id];
                    outputOffsets[offset + i + 1] = dataOffset;
                }
                idsOffset += Long.SIZE;
            }
            else {
                dataOffset = decodeWordOffsets(outputOffsets, offset, bitsInWord, dataOffset, validBits, ids, idsOffset, dictionaryOffsets);
                idsOffset += Long.bitCount(validBits);
            }
            offset += bitsInWord;
        }
        checkArgument(idsOffset == nonNullCount, "Validity bitmap has %s non-null values, but nonNullCount is %s", idsOffset, nonNullCount);

        // This repeats the loop of decodeDictionaryIds, because sharing a method makes reading strings without nulls slower
        Slice dictionarySlice = dictionary.asSlice();
        byte[] outputChunk = new byte[dataOffset - startDataOffset];
        int outputIndex = 0;
        for (int i = 0; i < nonNullCount; i++) {
            int id = ids[i];
            int startIndex = dictionaryOffsets[id];
            int positionLength = dictionaryOffsets[id + 1] - startIndex;
            dictionarySlice.getBytes(startIndex, outputChunk, outputIndex, positionLength);
            outputIndex += positionLength;
        }
        values.addChunk(Slices.wrappedBuffer(outputChunk));
    }

    /// Writes the end offset of every position of a validity word and returns the last one. Null positions are empty.
    private static int decodeWordOffsets(int[] outputOffsets, int offset, int length, int dataOffset, long validBits, int[] ids, int idsOffset, int[] dictionaryOffsets)
    {
        int validCount = Long.bitCount(validBits);
        if (validCount * 2 <= length) {
            // With at most half of the positions valid, write the lengths of the values and then add them up to end offsets
            fill(outputOffsets, offset + 1, offset + length + 1, 0);
            for (int i = 0; i < validCount; i++) {
                int id = ids[idsOffset + i];
                outputOffsets[offset + Long.numberOfTrailingZeros(validBits) + 1] = dictionaryOffsets[id + 1] - dictionaryOffsets[id];
                validBits &= validBits - 1;
            }
            for (int i = 1; i <= length; i++) {
                dataOffset += outputOffsets[offset + i];
                outputOffsets[offset + i] = dataOffset;
            }
            return dataOffset;
        }

        // A null position reads the id of the next value and adds none of its length, which avoids a branch per position.
        // Nulls after the last value of the word are filled, because there may be no next id.
        int lengthToLastValue = Long.SIZE - Long.numberOfLeadingZeros(validBits);
        for (int i = 0; i < lengthToLastValue; i++) {
            int id = ids[idsOffset];
            int valid = (int) (validBits & 1);
            dataOffset += (dictionaryOffsets[id + 1] - dictionaryOffsets[id]) & -valid;
            outputOffsets[offset + i + 1] = dataOffset;
            idsOffset += valid;
            validBits >>>= 1;
        }
        fill(outputOffsets, offset + lengthToLastValue + 1, offset + length + 1, dataOffset);
        return dataOffset;
    }

    @Override
    public long getSizeInBytes(BinaryBuffer values)
    {
        return values.getRetainedSize();
    }

    @Override
    public BinaryBuffer merge(List<BinaryBuffer> buffers)
    {
        if (buffers.isEmpty()) {
            return new BinaryBuffer(0);
        }

        int valueCount = 0;
        for (BinaryBuffer binaryBuffer : buffers) {
            valueCount += binaryBuffer.getValueCount();
        }
        BinaryBuffer result = new BinaryBuffer(valueCount);
        for (BinaryBuffer binaryBuffer : buffers) {
            result.addChunk(binaryBuffer.asSlice());
        }
        int[] resultOffsets = result.getOffsets();
        int[] firstOffsets = buffers.get(0).getOffsets();
        System.arraycopy(firstOffsets, 0, resultOffsets, 0, firstOffsets.length);

        int dataOffset = firstOffsets[firstOffsets.length - 1];
        int outputArrayOffset = firstOffsets.length;
        for (int i = 1; i < buffers.size(); i++) {
            int[] currentOffsets = buffers.get(i).getOffsets();
            for (int j = 1; j < currentOffsets.length; j++) {
                resultOffsets[outputArrayOffset + j - 1] = dataOffset + currentOffsets[j];
            }
            outputArrayOffset += currentOffsets.length - 1;
            dataOffset = resultOffsets[outputArrayOffset - 1];
        }

        return result;
    }
}
