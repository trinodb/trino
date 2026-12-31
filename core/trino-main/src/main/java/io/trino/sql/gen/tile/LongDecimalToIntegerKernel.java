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

/// Converts a long decimal without digits after the decimal point to an `integer`, and checks the range.
final class LongDecimalToIntegerKernel
        implements TileKernel
{
    @Override
    public boolean evaluate(TileRegister left, TileRegister right, TileRegister output, int length)
    {
        long[] values = left.longs();
        int valuesOffset = left.offset();
        int[] results = output.ints();
        int resultsOffset = output.offset();
        long lostBits = 0;
        for (int row = 0; row < length; row++) {
            long high = values[valuesOffset + 2 * row];
            long low = values[valuesOffset + 2 * row + 1];
            int result = (int) low;
            // Both halves of a value in range follow from the result by sign extension
            lostBits |= (low ^ result) | (high ^ (result >> 31));
            results[resultsOffset + row] = result;
        }
        return lostBits != 0;
    }
}
