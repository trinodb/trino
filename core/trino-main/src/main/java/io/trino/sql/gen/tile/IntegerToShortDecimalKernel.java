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

final class IntegerToShortDecimalKernel
        implements TileKernel
{
    private final long factor;
    private final long limit;

    public IntegerToShortDecimalKernel(DecimalType type)
    {
        factor = longTenToNth(type.getScale());
        limit = longTenToNth(type.getPrecision() - type.getScale());
    }

    @Override
    public boolean evaluate(TileRegister left, TileRegister right, TileRegister output, int length)
    {
        long factor = this.factor;
        long limit = this.limit;
        int[] values = left.ints();
        int valuesOffset = left.offset();
        long[] results = output.longs();
        int resultsOffset = output.offset();
        long outOfRange = 0;
        for (int row = 0; row < length; row++) {
            long value = values[valuesOffset + row];
            // The sign bit is set when the value has too many digits. The product cannot be checked instead, because it can
            // wrap back into range.
            outOfRange |= limit - 1 - Math.abs(value);
            results[resultsOffset + row] = value * factor;
        }
        return outOfRange < 0;
    }
}
