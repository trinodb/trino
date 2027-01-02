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
package io.trino.operator.aggregation;

import io.trino.operator.window.InternalWindowIndex;
import io.trino.operator.window.ReusableWindowAccumulator.ExactRemoval;
import io.trino.spi.block.Block;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.function.WindowIndex;
import io.trino.spi.type.Int128;

import static io.trino.operator.window.InternalWindowIndex.mayHaveNull;
import static io.trino.spi.type.Int128Math.addWithOverflow;

abstract class AbstractDecimalWindowAccumulator
        implements ExactRemoval
{
    // sum[0] is the high 64 bits, sum[1] the low 64 bits of the running 128-bit sum
    final long[] sum;
    long overflow;
    long count;
    final boolean longDecimal;

    AbstractDecimalWindowAccumulator(long[] sum, long overflow, long count, boolean longDecimal)
    {
        this.sum = sum;
        this.overflow = overflow;
        this.count = count;
        this.longDecimal = longDecimal;
    }

    @Override
    public final void addInput(WindowIndex index, int startPosition, int endPosition)
    {
        accumulate(index, startPosition, endPosition, false);
    }

    @Override
    public final boolean removeInput(WindowIndex index, int startPosition, int endPosition)
    {
        // Removal is addition of the negated value: because the accumulator is plain modular 128-bit
        // arithmetic, this exactly reverses a prior addInput, including the overflow count.
        accumulate(index, startPosition, endPosition, true);
        return true;
    }

    private void accumulate(WindowIndex index, int startPosition, int endPosition, boolean subtract)
    {
        boolean checkNulls = mayHaveNull(index, 0);
        for (int i = startPosition; i <= endPosition; i++) {
            if (checkNulls && index.isNull(0, i)) {
                continue;
            }

            long high;
            long low;
            if (longDecimal && index instanceof InternalWindowIndex internalIndex) {
                Block block = internalIndex.getRawBlock(0, i);
                int position = block.getUnderlyingValuePosition(internalIndex.getRawBlockPosition(i));
                Int128ArrayBlock values = (Int128ArrayBlock) block.getUnderlyingValueBlock();
                high = values.getInt128High(position);
                low = values.getInt128Low(position);
            }
            else if (longDecimal) {
                Int128 value = (Int128) index.getObject(0, i);
                high = value.getHigh();
                low = value.getLow();
            }
            else {
                long value = index.getLong(0, i);
                high = value >> 63;
                low = value;
            }

            if (subtract) {
                // Two's-complement negation of the 128-bit addend; decimal magnitudes never reach
                // Int128.MIN, so negation cannot overflow.
                long negatedHigh = ~high;
                if (low == 0) {
                    negatedHigh++;
                }
                high = negatedHigh;
                low = -low;
                count--;
            }
            else {
                count++;
            }

            overflow += addWithOverflow(sum[0], sum[1], high, low, sum, 0);
        }
    }
}
