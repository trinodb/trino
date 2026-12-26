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
package io.trino.sql.gen.tile;

import static io.trino.sql.gen.tile.NullMasks.intNullMask;

/// Selects the left value, or the right value where the left one is null, for types that are stored as a long.
final class LongCoalesceKernel
        implements TileKernel
{
    @Override
    public NullRule nullRule()
    {
        return NullRule.BOTH_NULL;
    }

    @Override
    public boolean evaluate(TileRegister left, TileRegister right, TileRegister output, int length)
    {
        long[] leftValues = left.longs();
        int leftOffset = left.offset();
        long[] results = output.longs();
        int resultsOffset = output.offset();
        long[] validity = left.validity();
        if (validity == null || left == right) {
            System.arraycopy(leftValues, leftOffset, results, resultsOffset, length);
            return false;
        }

        long[] rightValues = right.longs();
        int rightOffset = right.offset();
        // C2 only vectorizes a loop over these arrays if it uses the same index for all of them. A copy is fast at any offset, so
        // copy one operand first, and then replace rows with those of the operand that has the offset of the results.
        if (rightOffset == resultsOffset) {
            System.arraycopy(leftValues, leftOffset, results, resultsOffset, length);
            replaceRows(results, rightValues, resultsOffset, left, true, length);
            return false;
        }
        if (leftOffset == resultsOffset) {
            System.arraycopy(rightValues, rightOffset, results, resultsOffset, length);
            replaceRows(results, leftValues, resultsOffset, left, false, length);
            return false;
        }

        int validityOffset = left.validityOffset();
        for (int row = 0; row < length; row++) {
            int index = validityOffset + row;
            // All ones if the left value is valid, and zero if it is null. A branch would be slow, because nulls are often
            // unpredictable.
            long mask = -((validity[index >>> 6] >>> index) & 1);
            long leftValue = leftValues[leftOffset + row];
            long rightValue = rightValues[rightOffset + row];
            results[resultsOffset + row] = rightValue ^ ((leftValue ^ rightValue) & mask);
        }
        return false;
    }

    /// Replaces the results of the rows that are null in the left operand, or of those that are valid.
    ///
    /// The masks come from the table of ints, because this loop writes longs, see [NullMasks].
    private static void replaceRows(long[] results, long[] replacements, int offset, TileRegister left, boolean replaceNulls, int length)
    {
        int flip = replaceNulls ? 0 : -1;
        for (int start = 0; start < length; start += Integer.SIZE) {
            int end = Math.min(start + Integer.SIZE, length);
            int groupValidity = (int) left.validityBits(start, end - start) ^ flip;
            for (int row = start; row < end; row++) {
                long result = results[offset + row];
                results[offset + row] = result ^ ((replacements[offset + row] ^ result) & intNullMask(groupValidity, row));
            }
        }
    }
}
