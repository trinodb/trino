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

import io.trino.spi.block.Block;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.clear;
import static io.trino.spi.block.Bitmap.countTransitions;
import static io.trino.spi.block.Bitmap.getBits;

public interface ColumnAdapter<BufferType>
{
    /**
     * Temporary buffer used for null unpacking
     */
    default BufferType createTemporaryBuffer(int currentOffset, int size, BufferType buffer)
    {
        // Null unpacking may read one sentinel value after the last non-null value when filling trailing nulls.
        return createBuffer(size + 1);
    }

    BufferType createBuffer(int size);

    void copyValue(BufferType source, int sourceIndex, BufferType destination, int destinationIndex);

    void copyValues(BufferType source, int sourceIndex, BufferType destination, int destinationIndex, int length);

    /// Expands packed values to `length` positions, whose validity is in the low bits of `validBits`. The length is at
    /// most [Long#SIZE], and the bits of `validBits` from `length` up are clear.
    ///
    /// The value at a null position is undefined. When at most half of the positions are valid, null positions are not
    /// written. Otherwise, a null position gets the next packed value, so trailing nulls read one element after the last
    /// non-null value.
    ///
    /// This works on a validity word at a time because columns of many types share the loop of `unpackNullValues`, where
    /// the JIT cannot inline a call per value.
    void copyScatteredValues(BufferType source, int sourceIndex, BufferType destination, int destinationIndex, long validBits, int length);

    static void checkValidityWord(long validBits, int length)
    {
        checkArgument(length >= 0 && length <= Long.SIZE, "length %s should be in range (0-%s)", length, Long.SIZE);
        checkArgument(length == Long.SIZE || validBits >>> length == 0, "validBits has a bit set at or above length %s", length);
    }

    /// Creates a block from values and a validity bitmap using the [io.trino.spi.block.Bitmap] encoding.
    Block createNullableBlock(long[] valueIsValid, BufferType values);

    /// Creates a dictionary block with one trailing null entry. The validity bitmap uses the
    /// [io.trino.spi.block.Bitmap] encoding.
    default Block createNullableDictionaryBlock(BufferType dictionary, int nonNullsCount)
    {
        long[] valueIsValid = allocateWords(nonNullsCount + 1, true);
        clear(valueIsValid, 0, nonNullsCount);
        return createNullableBlock(valueIsValid, dictionary);
    }

    Block createNonNullBlock(BufferType values);

    /// Expands packed non-null values into a destination shaped by a validity bitmap using the
    /// [io.trino.spi.block.Bitmap] encoding.
    default void unpackNullValues(BufferType source, BufferType destination, long[] valueIsValid, int destOffset, int nonNullCount, int totalValuesCount)
    {
        // Benchmarking shows scalar copying is faster once a validity word contains this many short runs.
        int scalarCopyTransitionThreshold = 8;
        int srcOffset = 0;
        int endOffset = destOffset + totalValuesCount;
        while (srcOffset < nonNullCount && destOffset < endOffset) {
            int bitsInWord = Math.min(Long.SIZE, endOffset - destOffset);
            long validBits = getBits(valueIsValid, 0, destOffset, bitsInWord);
            if (validBits == 0) {
                destOffset += bitsInWord;
                continue;
            }
            if (Long.bitCount(validBits) == bitsInWord) {
                copyValues(source, srcOffset, destination, destOffset, bitsInWord);
                srcOffset += bitsInWord;
                destOffset += bitsInWord;
                continue;
            }
            if (countTransitions(validBits, bitsInWord) >= scalarCopyTransitionThreshold) {
                copyScatteredValues(source, srcOffset, destination, destOffset, validBits, bitsInWord);
                srcOffset += Long.bitCount(validBits);
                destOffset += bitsInWord;
                continue;
            }

            int offsetInWord = 0;
            while (offsetInWord < bitsInWord) {
                int nullCount = Math.min(Long.numberOfTrailingZeros(validBits), bitsInWord - offsetInWord);
                destOffset += nullCount;
                offsetInWord += nullCount;
                validBits >>>= nullCount;
                if (offsetInWord == bitsInWord) {
                    break;
                }

                int validCount = Math.min(Long.numberOfTrailingZeros(~validBits), bitsInWord - offsetInWord);
                if (validCount == 1) {
                    // Avoid copyValues overhead for singleton valid runs.
                    copyValue(source, srcOffset, destination, destOffset);
                }
                else {
                    copyValues(source, srcOffset, destination, destOffset, validCount);
                }
                srcOffset += validCount;
                destOffset += validCount;
                offsetInWord += validCount;
                validBits >>>= validCount;
            }
        }
    }

    void decodeDictionaryIds(BufferType values, int offset, int length, int[] ids, int idsOffset, BufferType dictionary);

    /// Decodes one id for every set bit of `validBits`, where bit 0 is the position `offset`. Other positions are not
    /// written.
    void decodeScatteredDictionaryIds(BufferType values, int offset, long validBits, int[] ids, int idsOffset, BufferType dictionary);

    /// Decodes the ids of the non-null values directly to the positions that are set in the validity bitmap, which uses
    /// the [io.trino.spi.block.Bitmap] encoding.
    default void decodeNullableDictionaryIds(BufferType values, long[] valueIsValid, int offset, int nonNullCount, int length, int[] ids, BufferType dictionary)
    {
        // Benchmarking shows decoding value by value is faster once a validity word contains this many short runs.
        int scatteredTransitionThreshold = 8;
        int idsOffset = 0;
        int endOffset = offset + length;
        while (offset < endOffset) {
            int bitsInWord = Math.min(Long.SIZE, endOffset - offset);
            long validBits = getBits(valueIsValid, 0, offset, bitsInWord);
            if (validBits == 0) {
                offset += bitsInWord;
                continue;
            }
            if (validBits == -1L) {
                // Decode adjacent words without nulls in one call
                int validCount = Long.SIZE;
                while (endOffset - offset - validCount >= Long.SIZE && getBits(valueIsValid, 0, offset + validCount, Long.SIZE) == -1L) {
                    validCount += Long.SIZE;
                }
                decodeDictionaryIds(values, offset, validCount, ids, idsOffset, dictionary);
                idsOffset += validCount;
                offset += validCount;
                continue;
            }
            if (countTransitions(validBits, bitsInWord) >= scatteredTransitionThreshold) {
                decodeScatteredDictionaryIds(values, offset, validBits, ids, idsOffset, dictionary);
                idsOffset += Long.bitCount(validBits);
            }
            else {
                int runOffset = offset;
                while (validBits != 0) {
                    int nullCount = Long.numberOfTrailingZeros(validBits);
                    runOffset += nullCount;
                    validBits >>>= nullCount;
                    int validCount = Long.numberOfTrailingZeros(~validBits);
                    decodeDictionaryIds(values, runOffset, validCount, ids, idsOffset, dictionary);
                    idsOffset += validCount;
                    runOffset += validCount;
                    validBits >>>= validCount;
                }
            }
            offset += bitsInWord;
        }
        checkArgument(idsOffset == nonNullCount, "Validity bitmap has %s non-null values, but nonNullCount is %s", idsOffset, nonNullCount);
    }

    long getSizeInBytes(BufferType values);

    BufferType merge(List<BufferType> buffers);
}
