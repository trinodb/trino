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

import io.trino.sql.gen.tile.TileProgram.KernelStep;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.sql.gen.tile.TileKernel.NullRule.ANY_NULL;

/// Decides whether a failure that a kernel reports is one of a row that needs the result.
///
/// A kernel evaluates every row of a tile. The rows that do not need the result, and those with a null operand, have
/// arbitrary values, so failures of these rows are common and must not count.
final class TileFailures
{
    private TileFailures() {}

    /// Reruns a kernel that has reported a failure, with the operands of a needed row in place of those of every row that does
    /// not count, and overwrites the output. This works for any kernel that computes each row only from its operands.
    ///
    /// Returns true if a needed row may have failed. Otherwise, the output has the correct results for the needed rows. The
    /// kernel does not run again if no row is needed, or if every row is.
    public static boolean rerunNeededRows(KernelStep step, TileRegister left, TileRegister right, TileRegister output, TileGuards guards, int length)
    {
        // The operands that run again have no nulls, and a null operand must not hide a failure
        checkArgument(step.kernel().nullRule() == ANY_NULL, "Unsupported null rule: %s", step.kernel().nullRule());

        long[] needed = new long[wordsForBits(length)];
        int neededCount = 0;
        int neededRow = -1;
        for (int position = 0; position < length; position += Long.SIZE) {
            int count = Math.min(Long.SIZE, length - position);
            long bits = guards.neededBits(step.guard(), position, count) & left.validityBits(position, count) & right.validityBits(position, count);
            if (neededRow < 0 && bits != 0) {
                neededRow = position + Long.numberOfTrailingZeros(bits);
            }
            needed[position / Long.SIZE] = bits;
            neededCount += Long.bitCount(bits);
        }
        if (neededCount == 0) {
            return false;
        }
        if (neededCount == length) {
            return true;
        }

        TileRegister neededLeft = replaceOtherRows(left, needed, neededRow, length);
        // The operands of a unary kernel are the same register
        TileRegister neededRight = left == right ? neededLeft : replaceOtherRows(right, needed, neededRow, length);
        return step.kernel().evaluate(neededLeft, neededRight, output, length);
    }

    private static TileRegister replaceOtherRows(TileRegister operand, long[] needed, int neededRow, int length)
    {
        TileRegister result = new TileRegister();
        int offset = operand.offset();
        switch (operand.storage()) {
            case INT, BOOLEAN -> {
                int[] values = operand.ints();
                int[] results = new int[length];
                int replacement = values[offset + neededRow];
                for (int row = 0; row < length; row++) {
                    int mask = -(int) ((needed[row >>> 6] >>> row) & 1);
                    results[row] = replacement ^ ((values[offset + row] ^ replacement) & mask);
                }
                result.setValues(operand.storage(), results, 0);
            }
            case LONG -> {
                long[] values = operand.longs();
                long[] results = new long[length];
                long replacement = values[offset + neededRow];
                for (int row = 0; row < length; row++) {
                    long mask = -((needed[row >>> 6] >>> row) & 1);
                    results[row] = replacement ^ ((values[offset + row] ^ replacement) & mask);
                }
                result.setValues(operand.storage(), results, 0);
            }
            case INT128 -> {
                long[] values = operand.longs();
                long[] results = new long[2 * length];
                long replacementHigh = values[offset + 2 * neededRow];
                long replacementLow = values[offset + 2 * neededRow + 1];
                for (int row = 0; row < length; row++) {
                    long mask = -((needed[row >>> 6] >>> row) & 1);
                    results[2 * row] = replacementHigh ^ ((values[offset + 2 * row] ^ replacementHigh) & mask);
                    results[2 * row + 1] = replacementLow ^ ((values[offset + 2 * row + 1] ^ replacementLow) & mask);
                }
                result.setValues(operand.storage(), results, 0);
            }
        }
        return result;
    }
}
