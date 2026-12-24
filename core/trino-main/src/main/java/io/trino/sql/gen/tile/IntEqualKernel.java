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
final class IntEqualKernel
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
            int difference = leftValues[row] ^ rightValues[row];
            // The sign bit is set when the values differ
            results[row] = ((difference | -difference) >>> 31) - 1;
        }
        return false;
    }
}
