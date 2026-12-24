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

import io.trino.spi.type.Int128;

import static io.trino.spi.type.Int128Math.powerOfTen;
import static io.trino.sql.gen.tile.Int128Arithmetic.maxScaleUpInput;
import static io.trino.sql.gen.tile.Int128Arithmetic.outOfRange;
import static io.trino.sql.gen.tile.Int128Arithmetic.signedHighFactor;
import static java.lang.Math.multiplyHigh;

/// Multiplies a `bigint` or short decimal by a power of ten, which gives a long decimal. When `scaleIncrease` is zero,
/// this widens the value and checks the range.
final class LongScaleUpToLongDecimalKernel
        implements TileKernel
{
    private final long factorLow;
    private final long signedHighFactor;
    private final boolean checkRange;
    private final long maxInput;

    /// @param limit the largest magnitude of the result
    public LongScaleUpToLongDecimalKernel(int scaleIncrease, Int128 limit)
    {
        Int128 factor = powerOfTen(scaleIncrease);
        factorLow = factor.getLow();
        signedHighFactor = signedHighFactor(factor.getHigh(), factorLow);
        Int128 maxInput = maxScaleUpInput(limit, scaleIncrease);
        // Every 64-bit value is in range if the largest input is 2^63 or more
        checkRange = maxInput.getHigh() == 0 && maxInput.getLow() >= 0;
        this.maxInput = maxInput.getLow();
    }

    @Override
    public boolean evaluate(TileRegister left, TileRegister right, TileRegister output, int length)
    {
        if (signedHighFactor == 0 && factorLow == 1 && !checkRange) {
            widen(left, output, length);
            return false;
        }
        return multiply(left, output, length);
    }

    private static void widen(TileRegister input, TileRegister output, int length)
    {
        long[] values = input.longs();
        int valuesOffset = input.offset();
        long[] results = output.longs();
        int resultsOffset = output.offset();
        for (int row = 0; row < length; row++) {
            long value = values[valuesOffset + row];
            results[resultsOffset + 2 * row] = value >> 63;
            results[resultsOffset + 2 * row + 1] = value;
        }
    }

    private boolean multiply(TileRegister input, TileRegister output, int length)
    {
        long factorLow = this.factorLow;
        long signedHighFactor = this.signedHighFactor;
        // C2 moves this condition out of the loop
        boolean checkRange = this.checkRange;
        long maxInput = this.maxInput;
        long[] values = input.longs();
        int valuesOffset = input.offset();
        long[] results = output.longs();
        int resultsOffset = output.offset();
        long outOfRange = 0;
        for (int row = 0; row < length; row++) {
            long value = values[valuesOffset + row];
            if (checkRange) {
                outOfRange |= outOfRange(value, maxInput);
            }
            // The product cannot wrap when the value is in range
            results[resultsOffset + 2 * row] = multiplyHigh(value, factorLow) + value * signedHighFactor;
            results[resultsOffset + 2 * row + 1] = value * factorLow;
        }
        return outOfRange < 0;
    }
}
