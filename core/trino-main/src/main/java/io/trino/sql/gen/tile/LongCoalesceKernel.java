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

        int validityOffset = left.validityOffset();
        long[] rightValues = right.longs();
        int rightOffset = right.offset();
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
}
