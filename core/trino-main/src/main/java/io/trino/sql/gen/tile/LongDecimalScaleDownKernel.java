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

import java.math.BigInteger;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.type.Int128Math.powerOfTen;
import static io.trino.sql.gen.tile.Int128Arithmetic.applySignToHigh;
import static io.trino.sql.gen.tile.Int128Arithmetic.applySignToLow;
import static io.trino.sql.gen.tile.Int128Arithmetic.carry;
import static io.trino.sql.gen.tile.Int128Arithmetic.divideUnsigned;
import static io.trino.sql.gen.tile.Int128Arithmetic.magnitudeOutOfRange;
import static io.trino.sql.gen.tile.Int128Arithmetic.roundHalfUp;
import static java.lang.Math.unsignedMultiplyHigh;

/// Divides a long decimal by a power of ten, and rounds half away from zero.
final class LongDecimalScaleDownKernel
        implements TileKernel
{
    /// 10^19 is the largest power of ten that fits in an unsigned 64-bit number.
    private static final int MAX_DIVISOR_DIGITS = 19;

    private final int scaleDecrease;
    // Unsigned numbers. The last divisor is 1 if one division is enough.
    private final long divisor;
    private final long lastDivisor;
    private final long limitHigh;
    private final long limitLow;

    // The multiplier and shift that replace a division by 5^scaleDecrease if one division is enough
    private final long reciprocal;
    private final int reciprocalShift;

    /// @param limit the largest magnitude of the rounded result
    public LongDecimalScaleDownKernel(int scaleDecrease, Int128 limit)
    {
        checkArgument(scaleDecrease >= 1 && scaleDecrease <= 2 * MAX_DIVISOR_DIGITS, "scaleDecrease must be between 1 and 38: %s", scaleDecrease);
        this.scaleDecrease = scaleDecrease;
        divisor = powerOfTen(Math.min(scaleDecrease, MAX_DIVISOR_DIGITS)).getLow();
        lastDivisor = powerOfTen(Math.max(scaleDecrease - MAX_DIVISOR_DIGITS, 0)).getLow();
        limitHigh = limit.getHigh();
        limitLow = limit.getLow();

        if (lastDivisor == 1) {
            // 2^(64 + shift) / 5^scaleDecrease, rounded up. This shift gives it exactly 64 bits.
            BigInteger powerOfFive = BigInteger.valueOf(5).pow(scaleDecrease);
            reciprocalShift = powerOfFive.bitLength() - 1;
            reciprocal = BigInteger.ONE.shiftLeft(Long.SIZE + reciprocalShift).divide(powerOfFive).add(BigInteger.ONE).longValue();
        }
        else {
            reciprocalShift = 0;
            reciprocal = 0;
        }
    }

    @Override
    public boolean evaluate(TileRegister left, TileRegister right, TileRegister output, int length)
    {
        if (lastDivisor == 1) {
            return divideOnce(left, output, length);
        }
        return divideTwice(left, output, length);
    }

    /// To divide a 64-bit value by 10^n, this shifts by n and multiplies by the reciprocal of 5^n. Rounding the reciprocal up adds
    /// at most 2^-(64 + shift), and the shifted value is less than 2^(64 - n), so the quotient is too large by less than
    /// 2^-(n + shift). This is less than 1 / 5^n, the smallest distance to the next whole number, so truncation is exact.
    private boolean divideOnce(TileRegister input, TileRegister output, int length)
    {
        int scaleDecrease = this.scaleDecrease;
        long half = divisor >>> 1;
        long reciprocal = this.reciprocal;
        int reciprocalShift = this.reciprocalShift;
        // Dividing a 64-bit value by at least 10 cannot exceed this
        long limit = Long.MAX_VALUE;
        if (limitHigh == 0 && limitLow >= 0) {
            limit = limitLow;
        }
        long[] values = input.longs();
        int valuesOffset = input.offset();
        long[] results = output.longs();
        int resultsOffset = output.offset();
        long wide = 0;
        long outOfRange = 0;
        for (int row = 0; row < length; row++) {
            long high = values[valuesOffset + 2 * row];
            long low = values[valuesOffset + 2 * row + 1];
            // The high half of a value that fits in 64 bits is a copy of its sign
            long sign = low >> 63;
            wide |= high ^ sign;

            // Adding half of the divisor rounds half up. The sum is an unsigned number, and at most 2^63 + 10^19 / 2.
            long dividend = applySignToLow(low, sign) + half;
            long quotient = unsignedMultiplyHigh(dividend >>> scaleDecrease, reciprocal) >>> reciprocalShift;
            outOfRange |= limit - quotient;
            long result = applySignToLow(quotient, sign);
            results[resultsOffset + 2 * row] = result >> 63;
            results[resultsOffset + 2 * row + 1] = result;
        }
        // The magnitude of a wide value is at least 2^63, and that of its signed low half is at most 2^63, so a wide row is only
        // reported if it is out of range
        return outOfRange < 0 || (wide != 0 && divideWide(input, output, length));
    }

    /// Divides the values that do not fit in 64 bits.
    private boolean divideWide(TileRegister input, TileRegister output, int length)
    {
        long divisor = this.divisor;
        long limitHigh = this.limitHigh;
        long limitLow = this.limitLow;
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
            long sign = high >> 63;
            high = applySignToHigh(high, low, sign);
            low = applySignToLow(low, sign);

            long quotientHigh = 0;
            if (Long.compareUnsigned(high, divisor) >= 0) {
                quotientHigh = Long.divideUnsigned(high, divisor);
            }
            long quotientLow = divideUnsigned(high - quotientHigh * divisor, low, divisor);
            long increment = roundHalfUp(low - quotientLow * divisor, divisor);
            quotientHigh += carry(quotientLow, increment);
            quotientLow += increment;
            outOfRange |= magnitudeOutOfRange(quotientHigh, quotientLow, limitHigh, limitLow);
            results[resultsOffset + 2 * row] = applySignToHigh(quotientHigh, quotientLow, sign);
            results[resultsOffset + 2 * row + 1] = applySignToLow(quotientLow, sign);
        }
        return outOfRange < 0;
    }

    /// The first division truncates. Its remainder cannot change how the second division rounds, because half of the last divisor
    /// is a whole number.
    private boolean divideTwice(TileRegister input, TileRegister output, int length)
    {
        long divisor = this.divisor;
        long lastDivisor = this.lastDivisor;
        long limitHigh = this.limitHigh;
        long limitLow = this.limitLow;
        long[] values = input.longs();
        int valuesOffset = input.offset();
        long[] results = output.longs();
        int resultsOffset = output.offset();
        long outOfRange = 0;
        for (int row = 0; row < length; row++) {
            long high = values[valuesOffset + 2 * row];
            long low = values[valuesOffset + 2 * row + 1];
            long sign = high >> 63;
            high = applySignToHigh(high, low, sign);
            low = applySignToLow(low, sign);

            // The high half is at most 2^63, which is less than 10^19
            long truncated = divideUnsigned(high, low, divisor);
            long quotient = Long.divideUnsigned(truncated, lastDivisor);
            quotient += roundHalfUp(truncated - quotient * lastDivisor, lastDivisor);

            outOfRange |= magnitudeOutOfRange(0, quotient, limitHigh, limitLow);
            results[resultsOffset + 2 * row] = applySignToHigh(0, quotient, sign);
            results[resultsOffset + 2 * row + 1] = applySignToLow(quotient, sign);
        }
        return outOfRange < 0;
    }
}
