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

/// Compares two values of a type that is stored as an int.
final class IntLessThanOrEqualKernel
        implements TileKernel
{
    @Override
    public boolean needsZeroOffsets()
    {
        return true;
    }

    @Override
    public boolean evaluate(TileRegister left, TileRegister right, TileRegister output, int length)
    {
        int[] leftValues = left.ints();
        int[] rightValues = right.ints();
        int[] results = output.ints();
        for (int row = 0; row < length; row++) {
            int leftValue = leftValues[row];
            int rightValue = rightValues[row];
            // The sign bit is set when the right value is smaller. The difference decides that only for values of the same sign,
            // because it can overflow for others.
            int greater = (rightValue & ~leftValue) | (~(leftValue ^ rightValue) & (rightValue - leftValue));
            results[row] = (greater >>> 31) - 1;
        }
        return false;
    }
}
