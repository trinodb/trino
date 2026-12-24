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

/// Selects between two values of a type that is stored as a long.
final class LongSelectKernel
        implements TileSelectKernel
{
    @Override
    public void evaluate(TileRegister condition, TileRegister left, TileRegister right, TileRegister output, int length)
    {
        int[] conditions = condition.ints();
        long[] leftValues = left.longs();
        long[] rightValues = right.longs();
        long[] results = output.longs();
        for (int row = 0; row < length; row++) {
            long rightValue = rightValues[row];
            results[row] = rightValue ^ ((leftValues[row] ^ rightValue) & conditions[row]);
        }
    }
}
