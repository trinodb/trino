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
package io.trino.spi.block;

import io.airlift.slice.SliceInput;
import io.airlift.slice.SliceOutput;
import jakarta.annotation.Nullable;

import static io.trino.spi.block.Bitmap.getAlignedWord;
import static io.trino.spi.block.Bitmap.hasUnsetBit;
import static io.trino.spi.block.Bitmap.lowBitsMask;
import static io.trino.spi.block.Bitmap.wordsForBits;

final class EncoderUtil
{
    private EncoderUtil() {}

    /// Writes the validity presence flag and, only when the range has a null position, its bitmap.
    ///
    /// Returns the validity the values must be encoded against: `null` when the range has no null positions, in which
    /// case every value in the range must be written, otherwise `validity`.
    @Nullable
    public static long[] encodeValidityAsLongs(SliceOutput sliceOutput, @Nullable long[] validity, int offset, int positionCount)
    {
        if (!hasUnsetBit(validity, offset, positionCount)) {
            sliceOutput.writeBoolean(false);
            return null;
        }

        sliceOutput.writeBoolean(true);
        encodeBitmapAsLongs(sliceOutput, validity, offset, positionCount);
        return validity;
    }

    public static void encodeBitmapAsLongs(SliceOutput sliceOutput, long[] bitmap, int offset, int positionCount)
    {
        Bitmap.checkBitRange(bitmap, offset, positionCount);

        if ((offset & 63) == 0) {
            int wordOffset = offset >>> 6;
            int fullWords = positionCount >>> 6;
            sliceOutput.writeLongs(bitmap, wordOffset, fullWords);
            int remaining = positionCount & 63;
            if (remaining != 0) {
                sliceOutput.writeLong(bitmap[wordOffset + fullWords] & lowBitsMask(remaining));
            }
            return;
        }

        int wordCount = wordsForBits(positionCount);
        for (int wordIndex = 0; wordIndex < wordCount; wordIndex++) {
            int position = wordIndex << 6;
            long word = getAlignedWord(bitmap, offset, position);
            int remaining = positionCount - position;
            if (remaining < Long.SIZE) {
                word &= lowBitsMask(remaining);
            }
            sliceOutput.writeLong(word);
        }
    }

    /// Writes `positionCount + 1` offsets beginning at `offsetBase`, rebased so the first written offset is zero.
    static void encodeOffsets(SliceOutput sliceOutput, int[] offsets, int offsetBase, int positionCount)
    {
        int startOffset = offsets[offsetBase];
        if (startOffset == 0) {
            sliceOutput.writeInts(offsets, offsetBase, positionCount + 1);
            return;
        }
        for (int position = 0; position < positionCount + 1; position++) {
            sliceOutput.writeInt(offsets[offsetBase + position] - startOffset);
        }
    }

    @Nullable
    public static long[] decodeValidityAsLongs(SliceInput sliceInput, int positionCount)
    {
        if (!sliceInput.readBoolean()) {
            return null;
        }

        return decodeBitmapAsLongs(sliceInput, positionCount);
    }

    public static long[] decodeBitmapAsLongs(SliceInput sliceInput, int positionCount)
    {
        long[] bitmap = new long[wordsForBits(positionCount)];
        sliceInput.readLongs(bitmap);
        return bitmap;
    }

    /// Verifies the in-place expansion of null-suppressed values consumed exactly the encoded non-null values. A count
    /// that matches the null flags consumes every value down to the one just before the first null.
    static void checkNonNullPositionCount(int compactedIndex, int firstNull, int nonNullPositionCount)
    {
        if (compactedIndex != firstNull - 1) {
            throw new IllegalArgumentException("nonNullPositionCount must match the number of non-null positions, found: %s".formatted(nonNullPositionCount));
        }
    }
}
