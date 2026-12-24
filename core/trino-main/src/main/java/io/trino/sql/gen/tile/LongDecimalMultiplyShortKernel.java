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

import static io.trino.sql.gen.tile.Int128Arithmetic.applySignToHigh;
import static io.trino.sql.gen.tile.Int128Arithmetic.applySignToLow;
import static io.trino.sql.gen.tile.Int128Arithmetic.magnitudeOutOfRange;
import static io.trino.sql.gen.tile.Int128Arithmetic.mayBeOutOfRange;
import static io.trino.sql.gen.tile.Int128Arithmetic.nonZero;
import static java.lang.Math.multiplyHigh;
import static java.lang.Math.unsignedMultiplyHigh;

/// Multiplies a long decimal and a short decimal, in either order.
final class LongDecimalMultiplyShortKernel
        implements TileKernel
{
    private final long limitHigh;
    private final long limitLow;
    private final boolean isLeftShort;

    /// @param limit the largest magnitude of the result
    /// @param isLeftShort whether the short decimal is the left operand and not the right one
    public LongDecimalMultiplyShortKernel(Int128 limit, boolean isLeftShort)
    {
        limitHigh = limit.getHigh();
        limitLow = limit.getLow();
        this.isLeftShort = isLeftShort;
    }

    @Override
    public boolean evaluate(TileRegister left, TileRegister right, TileRegister output, int length)
    {
        if (isLeftShort) {
            return multiply(right, left, output, length);
        }
        return multiply(left, right, output, length);
    }

    private boolean multiply(TileRegister longOperand, TileRegister shortOperand, TileRegister output, int length)
    {
        long limitHigh = this.limitHigh;
        // The product of two 64-bit values is at most 2^126. C2 moves this condition out of the loop, which is much faster
        // without the check.
        boolean checkRange = limitHigh < (1L << 62);
        long[] longValues = longOperand.longs();
        int longOffset = longOperand.offset();
        long[] shortValues = shortOperand.longs();
        int shortOffset = shortOperand.offset();
        long[] results = output.longs();
        int resultsOffset = output.offset();
        long wide = 0;
        long uncertain = 0;
        for (int row = 0; row < length; row++) {
            long longHigh = longValues[longOffset + 2 * row];
            long longLow = longValues[longOffset + 2 * row + 1];
            long shortValue = shortValues[shortOffset + row];
            // The high half of a value that fits in 64 bits is a copy of its sign
            wide |= longHigh ^ (longLow >> 63);
            long high = multiplyHigh(longLow, shortValue);
            if (checkRange) {
                uncertain |= mayBeOutOfRange(high, limitHigh);
            }
            results[resultsOffset + 2 * row] = high;
            results[resultsOffset + 2 * row + 1] = longLow * shortValue;
        }
        if (wide == 0 && uncertain >= 0) {
            return false;
        }
        // Only the wide rows are left, unless a product may be out of range
        return multiplyExact(longOperand, shortOperand, output, length, uncertain >= 0);
    }

    /// @param onlyWide whether to skip the rows with a long decimal that fits in 64 bits
    private boolean multiplyExact(TileRegister longOperand, TileRegister shortOperand, TileRegister output, int length, boolean onlyWide)
    {
        long limitHigh = this.limitHigh;
        long limitLow = this.limitLow;
        long[] longValues = longOperand.longs();
        int longOffset = longOperand.offset();
        long[] shortValues = shortOperand.longs();
        int shortOffset = shortOperand.offset();
        long[] results = output.longs();
        int resultsOffset = output.offset();
        long outOfRange = 0;
        for (int row = 0; row < length; row++) {
            long longHigh = longValues[longOffset + 2 * row];
            long longLow = longValues[longOffset + 2 * row + 1];
            if (onlyWide && longHigh == longLow >> 63) {
                continue;
            }
            long shortValue = shortValues[shortOffset + row];
            long longSign = longHigh >> 63;
            longHigh = applySignToHigh(longHigh, longLow, longSign);
            longLow = applySignToLow(longLow, longSign);
            long shortSign = shortValue >> 63;
            shortValue = applySignToLow(shortValue, shortSign);

            // The product of the magnitudes, as in LongDecimalMultiplyKernel
            long lowProductHigh = unsignedMultiplyHigh(longLow, shortValue);
            long highProduct = longHigh * shortValue;
            long high = lowProductHigh + highProduct;
            long low = longLow * shortValue;
            outOfRange |= lowProductHigh | highProduct | nonZero(unsignedMultiplyHigh(longHigh, shortValue));
            outOfRange |= magnitudeOutOfRange(high, low, limitHigh, limitLow);
            results[resultsOffset + 2 * row] = applySignToHigh(high, low, longSign ^ shortSign);
            results[resultsOffset + 2 * row + 1] = applySignToLow(low, longSign ^ shortSign);
        }
        return outOfRange < 0;
    }
}
