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

    private boolean multiply(TileRegister left, TileRegister right, TileRegister output, int length)
    {
        long limitHigh = this.limitHigh;
        // The product of two 64-bit values is at most 2^126. C2 moves this condition out of the loop, which is much faster
        // without the check.
        boolean checkRange = limitHigh < (1L << 62);
        long[] leftValues = left.longs();
        int leftOffset = left.offset();
        long[] rightValues = right.longs();
        int rightOffset = right.offset();
        long[] results = output.longs();
        int resultsOffset = output.offset();
        long wide = 0;
        long uncertain = 0;
        for (int row = 0; row < length; row++) {
            long leftHigh = leftValues[leftOffset + 2 * row];
            long leftLow = leftValues[leftOffset + 2 * row + 1];
            long rightValue = rightValues[rightOffset + row];
            // The high half of a value that fits in 64 bits is a copy of its sign
            wide |= leftHigh ^ (leftLow >> 63);
            long high = multiplyHigh(leftLow, rightValue);
            if (checkRange) {
                uncertain |= mayBeOutOfRange(high, limitHigh);
            }
            results[resultsOffset + 2 * row] = high;
            results[resultsOffset + 2 * row + 1] = leftLow * rightValue;
        }
        if (wide == 0 && uncertain >= 0) {
            return false;
        }
        // Only the wide rows are left, unless a product may be out of range
        return multiplyExact(left, right, output, length, uncertain >= 0);
    }

    /// @param onlyWide whether to skip the rows with a long decimal that fits in 64 bits
    private boolean multiplyExact(TileRegister left, TileRegister right, TileRegister output, int length, boolean onlyWide)
    {
        long limitHigh = this.limitHigh;
        long limitLow = this.limitLow;
        long[] leftValues = left.longs();
        int leftOffset = left.offset();
        long[] rightValues = right.longs();
        int rightOffset = right.offset();
        long[] results = output.longs();
        int resultsOffset = output.offset();
        long outOfRange = 0;
        for (int row = 0; row < length; row++) {
            long leftHigh = leftValues[leftOffset + 2 * row];
            long leftLow = leftValues[leftOffset + 2 * row + 1];
            if (onlyWide && leftHigh == leftLow >> 63) {
                continue;
            }
            long rightValue = rightValues[rightOffset + row];
            long leftSign = leftHigh >> 63;
            leftHigh = applySignToHigh(leftHigh, leftLow, leftSign);
            leftLow = applySignToLow(leftLow, leftSign);
            long rightSign = rightValue >> 63;
            rightValue = applySignToLow(rightValue, rightSign);

            // The product of the magnitudes, as in LongDecimalMultiplyKernel
            long lowProductHigh = unsignedMultiplyHigh(leftLow, rightValue);
            long highProduct = leftHigh * rightValue;
            long high = lowProductHigh + highProduct;
            long low = leftLow * rightValue;
            outOfRange |= lowProductHigh | highProduct | nonZero(unsignedMultiplyHigh(leftHigh, rightValue));
            outOfRange |= magnitudeOutOfRange(high, low, limitHigh, limitLow);
            results[resultsOffset + 2 * row] = applySignToHigh(high, low, leftSign ^ rightSign);
            results[resultsOffset + 2 * row + 1] = applySignToLow(low, leftSign ^ rightSign);
        }
        return outOfRange < 0;
    }
}
