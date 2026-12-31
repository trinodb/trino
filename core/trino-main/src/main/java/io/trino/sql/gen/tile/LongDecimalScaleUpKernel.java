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
import static java.lang.Math.unsignedMultiplyHigh;

/// Multiplies a long decimal by a power of ten. When `scaleIncrease` is zero, this only checks the range.
final class LongDecimalScaleUpKernel
        implements TileKernel
{
    private final long factorHigh;
    private final long factorLow;
    private final long maxInputHigh;
    private final long maxInputLow;

    /// @param limit the largest magnitude of the result
    public LongDecimalScaleUpKernel(int scaleIncrease, Int128 limit)
    {
        Int128 factor = powerOfTen(scaleIncrease);
        factorHigh = factor.getHigh();
        factorLow = factor.getLow();
        Int128 maxInput = maxScaleUpInput(limit, scaleIncrease);
        maxInputHigh = maxInput.getHigh();
        maxInputLow = maxInput.getLow();
    }

    @Override
    public boolean evaluate(TileRegister left, TileRegister right, TileRegister output, int length)
    {
        long factorLow = this.factorLow;
        long signedHighFactor = signedHighFactor(factorHigh, factorLow);
        // Every 64-bit value is in range if the largest input is 2^63 or more. C2 moves this condition out of the loop.
        boolean checkRange = maxInputHigh == 0 && maxInputLow >= 0;
        long maxInput = maxInputLow;
        long[] values = left.longs();
        int valuesOffset = left.offset();
        long[] results = output.longs();
        int resultsOffset = output.offset();
        long wide = 0;
        long outOfRange = 0;
        for (int row = 0; row < length; row++) {
            long high = values[valuesOffset + 2 * row];
            long low = values[valuesOffset + 2 * row + 1];
            // The high half of a value that fits in 64 bits is a copy of its sign
            wide |= high ^ (low >> 63);
            if (checkRange) {
                outOfRange |= outOfRange(low, maxInput);
            }
            results[resultsOffset + 2 * row] = multiplyHigh(low, factorLow) + low * signedHighFactor;
            results[resultsOffset + 2 * row + 1] = low * factorLow;
        }
        // The loop only checks a range that ends below 2^63, and then every wide value is out of range
        return outOfRange < 0 || (wide != 0 && multiplyWide(left, output, length));
    }

    /// Multiplies the values that do not fit in 64 bits.
    private boolean multiplyWide(TileRegister input, TileRegister output, int length)
    {
        long factorHigh = this.factorHigh;
        long factorLow = this.factorLow;
        long maxInputHigh = this.maxInputHigh;
        long maxInputLow = this.maxInputLow;
        long[] values = input.longs();
        int valuesOffset = input.offset();
        long[] results = output.longs();
        int resultsOffset = output.offset();
        long outOfRange = 0;
        for (int row = 0; row < length; row++) {
            long high = values[valuesOffset + 2 * row];
            long low = values[valuesOffset + 2 * row + 1];
            if (high == low >> 63) {
                continue;
            }
            // The product cannot wrap when the value is in range
            outOfRange |= outOfRange(high, low, maxInputHigh, maxInputLow);
            results[resultsOffset + 2 * row] = unsignedMultiplyHigh(low, factorLow) + high * factorLow + low * factorHigh;
            results[resultsOffset + 2 * row + 1] = low * factorLow;
        }
        return outOfRange < 0;
    }
}
