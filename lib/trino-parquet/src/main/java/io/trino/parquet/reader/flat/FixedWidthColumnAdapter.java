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

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.block.Bitmap.countTransitions;
import static io.trino.spi.block.Bitmap.getBits;

/// Places values around nulls for types whose values all have the same size in an array. The loops over the validity
/// bitmap are shared, and each type copies or looks up the values of a run or a validity word.
abstract class FixedWidthColumnAdapter<BufferType>
        implements ColumnAdapter<BufferType>
{
    // Benchmarking shows placing value by value is faster once a validity word contains this many short runs
    private static final int SCATTERED_TRANSITION_THRESHOLD = 8;

    @Override
    public BufferType createTemporaryBuffer(int currentOffset, int size, BufferType buffer)
    {
        // Null unpacking may read one sentinel value after the last non-null value when filling trailing nulls.
        return createBuffer(size + 1);
    }

    @Override
    public void unpackNullValues(BufferType source, BufferType destination, long[] valueIsValid, int destOffset, int nonNullCount, int totalValuesCount)
    {
        int srcOffset = 0;
        int endOffset = destOffset + totalValuesCount;
        while (srcOffset < nonNullCount && destOffset < endOffset) {
            int bitsInWord = Math.min(Long.SIZE, endOffset - destOffset);
            long validBits = getBits(valueIsValid, 0, destOffset, bitsInWord);
            if (validBits == 0) {
                destOffset += bitsInWord;
                continue;
            }
            if (validBits == -1L) {
                int validCount = countAdjacentValidPositions(valueIsValid, destOffset, endOffset);
                copyValues(source, srcOffset, destination, destOffset, validCount);
                srcOffset += validCount;
                destOffset += validCount;
                continue;
            }
            if (countTransitions(validBits, bitsInWord) >= SCATTERED_TRANSITION_THRESHOLD) {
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

    @Override
    public void decodeNullableDictionaryIds(BufferType values, long[] valueIsValid, int offset, int nonNullCount, int length, int[] ids, BufferType dictionary)
    {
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
                int validCount = countAdjacentValidPositions(valueIsValid, offset, endOffset);
                decodeDictionaryIds(values, offset, validCount, ids, idsOffset, dictionary);
                idsOffset += validCount;
                offset += validCount;
                continue;
            }
            if (countTransitions(validBits, bitsInWord) >= SCATTERED_TRANSITION_THRESHOLD) {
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

    protected abstract void copyValue(BufferType source, int sourceIndex, BufferType destination, int destinationIndex);

    protected abstract void copyValues(BufferType source, int sourceIndex, BufferType destination, int destinationIndex, int length);

    /// Expands packed values to `length` positions, whose validity is in the low bits of `validBits`. The length is at
    /// most [Long#SIZE], and the bits of `validBits` from `length` up are clear.
    ///
    /// The value at a null position is undefined. When at most half of the positions are valid, null positions are not
    /// written. Otherwise, a null position gets the next packed value, so trailing nulls read one element after the last
    /// non-null value.
    ///
    /// This works on a validity word at a time because columns of many types share the loop of `unpackNullValues`, where
    /// the JIT cannot inline a call per value.
    protected abstract void copyScatteredValues(BufferType source, int sourceIndex, BufferType destination, int destinationIndex, long validBits, int length);

    /// Decodes one id for every set bit of `validBits`, where bit 0 is the position `offset`. Other positions are not
    /// written.
    protected abstract void decodeScatteredDictionaryIds(BufferType values, int offset, long validBits, int[] ids, int idsOffset, BufferType dictionary);

    protected static void checkValidityWord(long validBits, int length)
    {
        checkArgument(length >= 0 && length <= Long.SIZE, "length %s should be in range (0-%s)", length, Long.SIZE);
        checkArgument(length == Long.SIZE || validBits >>> length == 0, "validBits has a bit set at or above length %s", length);
    }

    /// Counts the positions in adjacent validity words without nulls. The caller has checked the word at `offset`, which is
    /// the first of them.
    ///
    /// This is a separate method to keep `unpackNullValues` below the size at which the JIT stops inlining it.
    private static int countAdjacentValidPositions(long[] valueIsValid, int offset, int endOffset)
    {
        int length = Long.SIZE;
        while (endOffset - offset - length >= Long.SIZE && getBits(valueIsValid, 0, offset + length, Long.SIZE) == -1L) {
            length += Long.SIZE;
        }
        return length;
    }
}
