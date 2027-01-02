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

import io.trino.annotation.UsedByGeneratedCode;
import io.trino.operator.aggregation.state.NullableLongState;
import io.trino.operator.window.CombinableWindowAccumulator;
import io.trino.operator.window.ReusableWindowAccumulator.ExactRemoval;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.WindowAccumulator;
import io.trino.spi.function.WindowIndex;
import io.trino.type.BigintOperators;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.operator.window.InternalWindowIndex.mayHaveNull;
import static io.trino.type.IntervalYearMonthType.INTERVAL_YEAR_MONTH;

@AggregationFunction(value = "sum", windowAccumulator = IntervalYearToMonthSumAggregation.IntervalYearToMonthSumWindowAccumulator.class)
public final class IntervalYearToMonthSumAggregation
{
    private IntervalYearToMonthSumAggregation() {}

    // The sum is a derived interval, so it carries the field-maximum leading precision — the canonical
    // year-month interval that every operand widens to, and that the sum cannot spuriously overflow.
    @InputFunction
    public static void sum(NullableLongState state, @SqlType("interval year(9) to month") long value)
    {
        state.setNull(false);
        state.setValue(BigintOperators.add(state.getValue(), value));
    }

    @CombineFunction
    public static void combine(NullableLongState state, NullableLongState otherState)
    {
        // otherState is never null here: a null partial state is written as null and skipped, and a window
        // function uses the accumulator below. The value of an empty state starts at zero, so adding to it
        // needs no check either.
        state.setNull(false);
        state.setValue(BigintOperators.add(state.getValue(), otherState.getValue()));
    }

    @SqlNullable
    @OutputFunction("interval year(9) to month")
    public static void output(NullableLongState state, BlockBuilder out)
    {
        NullableLongState.write(INTERVAL_YEAR_MONTH, state, out);
    }

    public static class IntervalYearToMonthSumWindowAccumulator
            implements CombinableWindowAccumulator, ExactRemoval
    {
        private static final int INSTANCE_SIZE = instanceSize(IntervalYearToMonthSumWindowAccumulator.class);

        // Year-month values are 32-bit signed month counts and a partition has at most Integer.MAX_VALUE rows,
        // so the running sum fits in a signed 64-bit long without overflow; writeLong checks 32-bit output bounds.
        private long count;
        private long sum;

        @UsedByGeneratedCode
        public IntervalYearToMonthSumWindowAccumulator() {}

        private IntervalYearToMonthSumWindowAccumulator(long count, long sum)
        {
            this.count = count;
            this.sum = sum;
        }

        @Override
        public long getEstimatedSize()
        {
            return INSTANCE_SIZE;
        }

        @Override
        public WindowAccumulator copy()
        {
            return new IntervalYearToMonthSumWindowAccumulator(count, sum);
        }

        @Override
        public void addInput(WindowIndex index, int startPosition, int endPosition)
        {
            boolean checkNulls = mayHaveNull(index, 0);
            for (int i = startPosition; i <= endPosition; i++) {
                if (checkNulls && index.isNull(0, i)) {
                    continue;
                }
                sum += index.getLong(0, i);
                count++;
            }
        }

        @Override
        public boolean removeInput(WindowIndex index, int startPosition, int endPosition)
        {
            boolean checkNulls = mayHaveNull(index, 0);
            for (int i = startPosition; i <= endPosition; i++) {
                if (checkNulls && index.isNull(0, i)) {
                    continue;
                }
                sum -= index.getLong(0, i);
                count--;
            }
            return true;
        }

        @Override
        public void combine(CombinableWindowAccumulator other)
        {
            IntervalYearToMonthSumWindowAccumulator that = (IntervalYearToMonthSumWindowAccumulator) other;
            sum += that.sum;
            count += that.count;
        }

        @Override
        public void output(BlockBuilder blockBuilder)
        {
            if (count == 0) {
                blockBuilder.appendNull();
            }
            else {
                INTERVAL_YEAR_MONTH.writeLong(blockBuilder, sum);
            }
        }
    }
}
