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

import io.trino.spi.type.DecimalType;

import static io.trino.spi.type.Decimals.longTenToNth;

/// Multiplies a `bigint` or short decimal by a power of ten, which gives a short decimal. When `scaleIncrease` is zero,
/// this only checks the range.
final class LongScaleUpToShortDecimalKernel
        implements TileKernel
{
    private final long factor;
    private final long maxInput;

    public LongScaleUpToShortDecimalKernel(int scaleIncrease, DecimalType resultType)
    {
        factor = longTenToNth(scaleIncrease);
        maxInput = (longTenToNth(resultType.getPrecision()) - 1) / factor;
    }

    @Override
    public boolean evaluate(TileRegister left, TileRegister right, TileRegister output, int length)
    {
        long factor = this.factor;
        long maxInput = this.maxInput;
        long[] values = left.longs();
        int valuesOffset = left.offset();
        long[] results = output.longs();
        int resultsOffset = output.offset();
        long outOfRange = 0;
        for (int row = 0; row < length; row++) {
            long value = values[valuesOffset + row];
            // The product cannot be checked instead, because it can wrap back into range
            outOfRange |= maxInput - Math.abs(value);
            results[resultsOffset + row] = value * factor;
        }
        return outOfRange < 0;
    }
}
