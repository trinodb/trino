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

import static io.trino.sql.gen.tile.Int128Arithmetic.borrow;
import static io.trino.sql.gen.tile.Int128Arithmetic.mayBeOutOfRange;
import static io.trino.sql.gen.tile.Int128Arithmetic.outOfRange;

/// Subtracts two long decimals with the same scale.
final class LongDecimalSubtractKernel
        implements TileKernel
{
    private final long limitHigh;
    private final long limitLow;

    /// @param limit the largest magnitude of the result
    public LongDecimalSubtractKernel(Int128 limit)
    {
        limitHigh = limit.getHigh();
        limitLow = limit.getLow();
    }

    @Override
    public boolean evaluate(TileRegister left, TileRegister right, TileRegister output, int length)
    {
        // With a limit below 2^64, the high half never shows that a result is in range
        if (limitHigh > 0 && trySubtract(left, right, output, length)) {
            return false;
        }
        return subtractWithExactLimit(left, right, output, length);
    }

    /// Returns false if a result may be out of range. This only compares the high half of the difference to the limit, which is
    /// faster and enough for almost every value.
    private boolean trySubtract(TileRegister left, TileRegister right, TileRegister output, int length)
    {
        long limitHigh = this.limitHigh;
        long[] leftValues = left.longs();
        int leftOffset = left.offset();
        long[] rightValues = right.longs();
        int rightOffset = right.offset();
        long[] results = output.longs();
        int resultsOffset = output.offset();
        long uncertain = 0;
        for (int row = 0; row < length; row++) {
            long leftHigh = leftValues[leftOffset + 2 * row];
            long leftLow = leftValues[leftOffset + 2 * row + 1];
            long rightHigh = rightValues[rightOffset + 2 * row];
            long rightLow = rightValues[rightOffset + 2 * row + 1];
            long low = leftLow - rightLow;
            long high = leftHigh - rightHigh - borrow(leftLow, rightLow);
            // The first term is the overflow of the 128-bit result
            uncertain |= ((leftHigh ^ rightHigh) & (leftHigh ^ high)) | mayBeOutOfRange(high, limitHigh);
            results[resultsOffset + 2 * row] = high;
            results[resultsOffset + 2 * row + 1] = low;
        }
        return uncertain >= 0;
    }

    private boolean subtractWithExactLimit(TileRegister left, TileRegister right, TileRegister output, int length)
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
            long rightHigh = rightValues[rightOffset + 2 * row];
            long rightLow = rightValues[rightOffset + 2 * row + 1];
            long low = leftLow - rightLow;
            long high = leftHigh - rightHigh - borrow(leftLow, rightLow);
            // The first term is the overflow of the 128-bit result
            outOfRange |= ((leftHigh ^ rightHigh) & (leftHigh ^ high)) | outOfRange(high, low, limitHigh, limitLow);
            results[resultsOffset + 2 * row] = high;
            results[resultsOffset + 2 * row + 1] = low;
        }
        return outOfRange < 0;
    }
}
