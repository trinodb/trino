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

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.sql.gen.tile.Int128Arithmetic.applySignToHigh;
import static io.trino.sql.gen.tile.Int128Arithmetic.applySignToLow;
import static io.trino.sql.gen.tile.Int128Arithmetic.carry;
import static io.trino.sql.gen.tile.Int128Arithmetic.divideByLargeAndRound;
import static io.trino.sql.gen.tile.Int128Arithmetic.divideUnsigned;
import static io.trino.sql.gen.tile.Int128Arithmetic.magnitudeOutOfRange;
import static io.trino.sql.gen.tile.Int128Arithmetic.nonZero;
import static io.trino.sql.gen.tile.Int128Arithmetic.roundHalfUp;

/// Divides the unscaled values of two long decimals, and rounds half away from zero.
///
/// This checks for nulls when a divisor is zero, because a block builder stores zero under a null.
final class LongDecimalDivideKernel
        implements TileKernel
{
    private final long limitHigh;
    private final long limitLow;

    /// @param limit the largest magnitude of the rounded result, which is a long decimal
    public LongDecimalDivideKernel(Int128 limit)
    {
        limitHigh = limit.getHigh();
        limitLow = limit.getLow();
        checkArgument(limitHigh > 0 || (limitHigh == 0 && limitLow < 0), "limit must be at least 2^63: %s", limit);
    }

    @Override
    public boolean evaluate(TileRegister left, TileRegister right, TileRegister output, int length)
    {
        long limitHigh = this.limitHigh;
        long limitLow = this.limitLow;
        long[] leftValues = left.longs();
        int leftOffset = left.offset();
        long[] rightValues = right.longs();
        int rightOffset = right.offset();
        long[] results = output.longs();
        int resultsOffset = output.offset();
        // The sign bit is set if a row is out of range, or has a zero divisor
        long outOfRange = 0;
        long zeroDivisors = 0;
        for (int row = 0; row < length; row++) {
            long leftHigh = leftValues[leftOffset + 2 * row];
            long leftLow = leftValues[leftOffset + 2 * row + 1];
            long rightHigh = rightValues[rightOffset + 2 * row];
            long rightLow = rightValues[rightOffset + 2 * row + 1];

            // Most values fit in 64 bits, and then the high half is a copy of the sign
            long leftSign = leftLow >> 63;
            long rightSign = rightLow >> 63;
            if (((leftHigh ^ leftSign) | (rightHigh ^ rightSign)) == 0) {
                long divisor = applySignToLow(rightLow, rightSign);
                // Divide by one instead of zero
                long zeroDivisor = divisor - 1;
                zeroDivisors |= zeroDivisor;
                divisor += zeroDivisor >>> 63;
                // Adding half of the divisor rounds half up. The sum is negative if it is 2^63 or more.
                long dividend = applySignToLow(leftLow, leftSign) + (divisor >>> 1);
                if (dividend >= 0) {
                    // The limit is larger than any 64-bit quotient
                    long result = applySignToLow(dividend / divisor, leftSign ^ rightSign);
                    results[resultsOffset + 2 * row] = result >> 63;
                    results[resultsOffset + 2 * row + 1] = result;
                    continue;
                }
            }

            leftSign = leftHigh >> 63;
            leftHigh = applySignToHigh(leftHigh, leftLow, leftSign);
            leftLow = applySignToLow(leftLow, leftSign);
            rightSign = rightHigh >> 63;
            rightHigh = applySignToHigh(rightHigh, rightLow, rightSign);
            rightLow = applySignToLow(rightLow, rightSign);

            long zeroDivisor = ~nonZero(rightHigh | rightLow);
            zeroDivisors |= zeroDivisor;
            rightLow += zeroDivisor >>> 63;

            long quotientHigh = 0;
            long quotientLow;
            if (rightHigh == 0) {
                if (Long.compareUnsigned(leftHigh, rightLow) >= 0) {
                    quotientHigh = Long.divideUnsigned(leftHigh, rightLow);
                }
                quotientLow = divideUnsigned(leftHigh - quotientHigh * rightLow, leftLow, rightLow);
                long increment = roundHalfUp(leftLow - quotientLow * rightLow, rightLow);
                quotientHigh += carry(quotientLow, increment);
                quotientLow += increment;
            }
            else {
                quotientLow = divideByLargeAndRound(leftHigh, leftLow, rightHigh, rightLow);
            }

            outOfRange |= magnitudeOutOfRange(quotientHigh, quotientLow, limitHigh, limitLow);
            results[resultsOffset + 2 * row] = applySignToHigh(quotientHigh, quotientLow, leftSign ^ rightSign);
            results[resultsOffset + 2 * row + 1] = applySignToLow(quotientLow, leftSign ^ rightSign);
        }
        return outOfRange < 0 || (zeroDivisors < 0 && dividesByZero(left, right, length));
    }

    /// Returns true if a row has a zero divisor and no null operand.
    private static boolean dividesByZero(TileRegister left, TileRegister right, int length)
    {
        long[] divisors = right.longs();
        int divisorsOffset = right.offset();
        for (int row = 0; row < length; row++) {
            if ((divisors[divisorsOffset + 2 * row] | divisors[divisorsOffset + 2 * row + 1]) == 0 && isValid(left, row) && isValid(right, row)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isValid(TileRegister register, int row)
    {
        return register.validity() == null || isSet(register.validity(), register.validityOffset(), row);
    }
}
