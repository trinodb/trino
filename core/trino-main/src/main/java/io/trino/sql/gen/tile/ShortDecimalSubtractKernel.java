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

import static io.trino.sql.gen.tile.TileKernel.haveSameOffset;

/// Subtracts two short decimals with the scale of the result.
final class ShortDecimalSubtractKernel
        implements TileKernel
{
    @Override
    public boolean evaluate(TileRegister left, TileRegister right, TileRegister output, int length)
    {
        long[] leftValues = left.longs();
        int leftOffset = left.offset();
        long[] rightValues = right.longs();
        int rightOffset = right.offset();
        long[] results = output.longs();
        int resultsOffset = output.offset();
        if (haveSameOffset(left, right, output)) {
            for (int row = 0; row < length; row++) {
                results[resultsOffset + row] = leftValues[resultsOffset + row] - rightValues[resultsOffset + row];
            }
        }
        else {
            for (int row = 0; row < length; row++) {
                results[resultsOffset + row] = leftValues[leftOffset + row] - rightValues[rightOffset + row];
            }
        }
        return false;
    }
}
