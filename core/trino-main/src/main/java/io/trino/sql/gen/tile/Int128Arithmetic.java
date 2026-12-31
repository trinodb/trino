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

import static io.trino.spi.type.Decimals.bigIntegerTenToNth;
import static java.lang.Math.unsignedMultiplyHigh;

/// Arithmetic on the high and low half of a 128-bit integer, for kernels that work on raw arrays without allocating.
/// Only division branches on the data.
///
/// A condition is returned in the sign bit, so a loop can combine the conditions of all rows with OR.
final class Int128Arithmetic
{
    private Int128Arithmetic() {}

    /// The largest value that does not exceed the limit after it is multiplied by a power of ten.
    public static Int128 maxScaleUpInput(Int128 limit, int scaleIncrease)
    {
        BigInteger maxInput = limit.toBigInteger().divide(bigIntegerTenToNth(scaleIncrease));
        return Int128.valueOf(maxInput);
    }

    /// Returns `signedHighFactor`, with which the high half of a signed 64-bit value times a factor is
    /// `multiplyHigh(value, factorLow) + value * signedHighFactor`. This is one more than the high half of the factor if
    /// `multiplyHigh` reads the low half as a negative number.
    public static long signedHighFactor(long factorHigh, long factorLow)
    {
        return factorHigh + (factorLow >>> 63);
    }

    /// Returns 1 if the unsigned sum of the low halves does not fit in 64 bits, and 0 otherwise.
    public static long carry(long leftLow, long rightLow)
    {
        return ((leftLow & rightLow) | ((leftLow | rightLow) & ~(leftLow + rightLow))) >>> 63;
    }

    /// Returns 1 if the left low half is smaller than the right one as an unsigned number, and 0 otherwise.
    public static long borrow(long leftLow, long rightLow)
    {
        return ((~leftLow & rightLow) | (~(leftLow ^ rightLow) & (leftLow - rightLow))) >>> 63;
    }

    /// Returns a value whose sign bit is set if the argument is not zero.
    public static long nonZero(long value)
    {
        return value | -value;
    }

    /// Returns the high half after negating the value if the sign is -1, or the same value if the sign is 0. With the sign of
    /// the value itself, this is the magnitude, which is an unsigned number because it can be 2^127.
    public static long applySignToHigh(long high, long low, long sign)
    {
        // The negation carries into the high half only if the low half is zero
        return (high ^ sign) - (sign & (~nonZero(low) >> 63));
    }

    /// Returns the low half for [#applySignToHigh].
    public static long applySignToLow(long low, long sign)
    {
        return (low ^ sign) - sign;
    }

    /// Returns a value whose sign bit is set if the magnitude of the signed value exceeds the limit, which is not negative.
    public static long outOfRange(long value, long limit)
    {
        // The magnitude of -2^63 is negative, and the difference then wraps to a negative number
        return limit - applySignToLow(value, value >> 63);
    }

    /// Returns a value whose sign bit is set if the magnitude of the signed value exceeds the limit, which is not negative.
    public static long outOfRange(long high, long low, long limitHigh, long limitLow)
    {
        long sign = high >> 63;
        return magnitudeOutOfRange(applySignToHigh(high, low, sign), applySignToLow(low, sign), limitHigh, limitLow);
    }

    /// Returns a value whose sign bit is set if the unsigned magnitude exceeds the limit, which is not negative.
    public static long magnitudeOutOfRange(long high, long low, long limitHigh, long limitLow)
    {
        // The difference is exact unless the magnitude is 2^127 or more, which exceeds every limit
        return high | (limitHigh - high - borrow(limitLow, low));
    }

    /// Returns a value whose sign bit is set if the magnitude of the signed value may exceed the limit, which is not negative.
    /// This only looks at the high halves, so it also reports values that are in range but within 2^64 of the limit.
    public static long mayBeOutOfRange(long high, long limitHigh)
    {
        // For a negative value, the flipped high half is one less than the magnitude rounded up to a multiple of 2^64
        return limitHigh - 1 - (high ^ (high >> 63));
    }

    /// Divides an unsigned 128-bit number by an unsigned 64-bit number. The high half must be smaller than the divisor, so that
    /// the quotient fits in 64 bits. The remainder is `low - quotient * divisor`.
    public static long divideUnsigned(long high, long low, long divisor)
    {
        if (divisor >>> 32 == 0) {
            // Schoolbook division with digits of 32 bits. Every dividend fits in 64 bits, because its high half is a remainder.
            long dividend = (high << 32) | (low >>> 32);
            long quotientHigh = Long.divideUnsigned(dividend, divisor);
            dividend = ((dividend - quotientHigh * divisor) << 32) | (low & 0xFFFF_FFFFL);
            return (quotientHigh << 32) | Long.divideUnsigned(dividend, divisor);
        }

        // Hacker's Delight 9-3 (divlu): schoolbook division with two digits of 32 bits. In a normalized divisor the first digit
        // has its top bit set, so the estimate of a quotient digit is at most two too large.
        int shift = Long.numberOfLeadingZeros(divisor);
        divisor <<= shift;
        long divisorHigh = divisor >>> 32;
        long divisorLow = divisor & 0xFFFF_FFFFL;
        // Two shifts, because a shift by 64 would not clear the bits when the divisor is already normalized
        long dividend = (high << shift) | (low >>> 1 >>> (63 - shift));
        low <<= shift;

        long quotientHigh = quotientDigit(dividend, low >>> 32, divisorHigh, divisorLow);
        dividend = (dividend << 32) + (low >>> 32) - quotientHigh * divisor;
        long quotientLow = quotientDigit(dividend, low & 0xFFFF_FFFFL, divisorHigh, divisorLow);
        return (quotientHigh << 32) + quotientLow;
    }

    private static long quotientDigit(long dividend, long nextDigit, long divisorHigh, long divisorLow)
    {
        long quotient = Long.divideUnsigned(dividend, divisorHigh);
        long remainder = dividend - quotient * divisorHigh;
        while (quotient >>> 32 != 0 || Long.compareUnsigned(quotient * divisorLow, (remainder << 32) | nextDigit) > 0) {
            quotient--;
            remainder += divisorHigh;
            if (remainder >>> 32 != 0) {
                break;
            }
        }
        return quotient;
    }

    /// Divides two magnitudes of at most 2^127, and rounds half up. The divisor must be at least 2^64, so the result is at most
    /// 2^63, which is an unsigned number. The two differences whose sign bit is tested below are at least -2^127 and less than
    /// 2^127, so this bit is their sign.
    public static long divideByLargeAndRound(long dividendHigh, long dividendLow, long divisorHigh, long divisorLow)
    {
        // Hacker's Delight 9-5 (udivdi3): dividing by only the top 64 bits of the divisor gives the quotient or one more.
        // Halving the dividend keeps its high half smaller than these bits.
        int shift = Long.numberOfLeadingZeros(divisorHigh);
        long divisorTop = (divisorHigh << shift) | (divisorLow >>> 1 >>> (63 - shift));
        long quotient = divideUnsigned(dividendHigh >>> 1, (dividendHigh << 63) | (dividendLow >>> 1), divisorTop) >>> (63 - shift);
        // Subtract one unless this is zero. The estimate is then never too large, so the remainder cannot be negative.
        quotient += nonZero(quotient) >> 63;

        long productLow = quotient * divisorLow;
        long remainderHigh = dividendHigh - unsignedMultiplyHigh(quotient, divisorLow) - quotient * divisorHigh - borrow(dividendLow, productLow);
        long remainderLow = dividendLow - productLow;
        long excessHigh = remainderHigh - divisorHigh - borrow(remainderLow, divisorLow);
        if (excessHigh >= 0) {
            quotient++;
            remainderHigh = excessHigh;
            remainderLow -= divisorLow;
        }

        // Round up if remainder >= divisor - remainder
        long complementHigh = divisorHigh - remainderHigh - borrow(divisorLow, remainderLow);
        long complementLow = divisorLow - remainderLow;
        long differenceHigh = remainderHigh - complementHigh - borrow(remainderLow, complementLow);
        return quotient + (~differenceHigh >>> 63);
    }

    /// Returns 1 if the remainder of an unsigned division is at least half of the divisor, and 0 otherwise.
    public static long roundHalfUp(long remainder, long divisor)
    {
        // Doubling the remainder could overflow
        return 1 - borrow(remainder, divisor - remainder);
    }
}
