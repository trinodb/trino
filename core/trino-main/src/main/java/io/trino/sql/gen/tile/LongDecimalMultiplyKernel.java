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
import static io.trino.sql.gen.tile.Int128Arithmetic.nonZero;
import static java.lang.Math.unsignedMultiplyHigh;

/// Multiplies two long decimals.
// TODO: add a loop for operands that fit in 64 bits, as in LongDecimalMultiplyShortKernel
final class LongDecimalMultiplyKernel
        implements TileKernel
{
    private final long limitHigh;
    private final long limitLow;

    /// @param limit the largest magnitude of the result
    public LongDecimalMultiplyKernel(Int128 limit)
    {
        limitHigh = limit.getHigh();
        limitLow = limit.getLow();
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
        long outOfRange = 0;
        for (int row = 0; row < length; row++) {
            long leftHigh = leftValues[leftOffset + 2 * row];
            long leftLow = leftValues[leftOffset + 2 * row + 1];
            long rightHigh = rightValues[rightOffset + 2 * row];
            long rightLow = rightValues[rightOffset + 2 * row + 1];
            long leftSign = leftHigh >> 63;
            leftHigh = applySignToHigh(leftHigh, leftLow, leftSign);
            leftLow = applySignToLow(leftLow, leftSign);
            long rightSign = rightHigh >> 63;
            rightHigh = applySignToHigh(rightHigh, rightLow, rightSign);
            rightLow = applySignToLow(rightLow, rightSign);

            // The product of the magnitudes has to be less than 2^127. It is not if a term for the high half has its top bit set,
            // a term for the bits above the high half is not zero, or the sum of the terms has its top bit set. The sum cannot wrap
            // past that, because at most two terms are not zero unless both high halves are, which is reported on its own.
            long lowProductHigh = unsignedMultiplyHigh(leftLow, rightLow);
            long leftHighProduct = leftHigh * rightLow;
            long rightHighProduct = leftLow * rightHigh;
            long high = lowProductHigh + leftHighProduct + rightHighProduct;
            long low = leftLow * rightLow;
            outOfRange |= lowProductHigh | leftHighProduct | rightHighProduct |
                    nonZero(unsignedMultiplyHigh(leftHigh, rightLow)) |
                    nonZero(unsignedMultiplyHigh(leftLow, rightHigh)) |
                    (nonZero(leftHigh) & nonZero(rightHigh));
            outOfRange |= magnitudeOutOfRange(high, low, limitHigh, limitLow);
            results[resultsOffset + 2 * row] = applySignToHigh(high, low, leftSign ^ rightSign);
            results[resultsOffset + 2 * row + 1] = applySignToLow(low, leftSign ^ rightSign);
        }
        return outOfRange < 0;
    }
}
