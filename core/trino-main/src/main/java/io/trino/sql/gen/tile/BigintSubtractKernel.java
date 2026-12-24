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

final class BigintSubtractKernel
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
        long overflow = 0;
        for (int row = 0; row < length; row++) {
            long leftValue = leftValues[leftOffset + row];
            long rightValue = rightValues[rightOffset + row];
            long difference = leftValue - rightValue;
            // The sign bit is set when the operands have different signs, and the difference has not kept the left one
            overflow |= (leftValue ^ rightValue) & (leftValue ^ difference);
            results[resultsOffset + row] = difference;
        }
        return overflow < 0;
    }
}
