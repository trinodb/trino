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
import io.trino.operator.aggregation.state.LongAndDoubleState;
import io.trino.operator.window.CombinableWindowAccumulator;
import io.trino.operator.window.ReusableWindowAccumulator.ExactRemoval;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.WindowAccumulator;
import io.trino.spi.function.WindowIndex;
import io.trino.spi.type.StandardTypes;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.operator.window.InternalWindowIndex.mayHaveNull;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.type.IntervalYearMonthType.INTERVAL_YEAR_MONTH;
import static java.lang.Math.abs;
import static java.lang.Math.round;

@AggregationFunction(value = "avg", windowAccumulator = BigintAverageAggregations.BigintAverageWindowAccumulator.class)
public final class BigintAverageAggregations
{
    private BigintAverageAggregations() {}

    @InputFunction
    public static void input(@AggregationState LongAndDoubleState state, @SqlType(StandardTypes.BIGINT) long value)
    {
        state.setLong(state.getLong() + 1);
        state.setDouble(state.getDouble() + value);
    }

    @CombineFunction
    public static void combine(@AggregationState LongAndDoubleState state, @AggregationState LongAndDoubleState otherState)
    {
        state.setLong(state.getLong() + otherState.getLong());
        state.setDouble(state.getDouble() + otherState.getDouble());
    }

    @SqlNullable
    @OutputFunction(StandardTypes.DOUBLE)
    public static void output(@AggregationState LongAndDoubleState state, BlockBuilder out)
    {
        long count = state.getLong();
        if (count == 0) {
            out.appendNull();
        }
        else {
            double value = state.getDouble();
            DOUBLE.writeDouble(out, value / count);
        }
    }

    public static class BigintAverageWindowAccumulator
            implements CombinableWindowAccumulator, ExactRemoval
    {
        private static final int INSTANCE_SIZE = instanceSize(BigintAverageWindowAccumulator.class);
        // When the sum of magnitudes (absSum) stays strictly below 2^53, every input and every partial sum in any
        // evaluation order (left-to-right, segment-tree, or sliding) has magnitude < 2^53 and is represented without
        // rounding in IEEE-754 double. Once absSum reaches 2^53 (where 2^53 + 1 rounds back to even 2^53), low bits
        // may depend on association order, so hasReusableState() becomes false and incremental updates rebuild instead.
        private static final double MAX_EXACT_DOUBLE_BOUND = 1L << 53;

        private final boolean roundToYearMonthInterval;
        private long count;
        private double sum;
        private double absSum;
        private boolean exact = true;

        @UsedByGeneratedCode
        public BigintAverageWindowAccumulator(BoundSignature boundSignature)
        {
            this(boundSignature.getReturnType().equals(INTERVAL_YEAR_MONTH), 0, 0, 0, true);
        }

        private BigintAverageWindowAccumulator(boolean roundToYearMonthInterval, long count, double sum, double absSum, boolean exact)
        {
            this.roundToYearMonthInterval = roundToYearMonthInterval;
            this.count = count;
            this.sum = sum;
            this.absSum = absSum;
            this.exact = exact;
        }

        @Override
        public long getEstimatedSize()
        {
            return INSTANCE_SIZE;
        }

        @Override
        public WindowAccumulator copy()
        {
            return new BigintAverageWindowAccumulator(roundToYearMonthInterval, count, sum, absSum, exact);
        }

        @Override
        public boolean hasReusableState()
        {
            return exact;
        }

        @Override
        public void addInput(WindowIndex index, int startPosition, int endPosition)
        {
            if (startPosition > endPosition) {
                return;
            }
            boolean checkNulls = mayHaveNull(index, 0);
            double currentSum = sum;
            double currentAbsSum = absSum;
            boolean currentExact = exact;
            long currentCount = count;
            for (int i = startPosition; i <= endPosition; i++) {
                if (checkNulls && index.isNull(0, i)) {
                    continue;
                }
                double value = index.getLong(0, i);
                currentSum += value;
                if (currentExact) {
                    currentAbsSum += abs(value);
                    if (currentAbsSum >= MAX_EXACT_DOUBLE_BOUND) {
                        currentExact = false;
                    }
                }
                currentCount++;
            }
            sum = currentSum;
            absSum = currentAbsSum;
            exact = currentExact;
            count = currentCount;
        }

        @Override
        public boolean removeInput(WindowIndex index, int startPosition, int endPosition)
        {
            if (!exact) {
                return false;
            }
            if (startPosition > endPosition) {
                return true;
            }
            boolean checkNulls = mayHaveNull(index, 0);
            double currentSum = sum;
            double currentAbsSum = absSum;
            long currentCount = count;
            for (int i = startPosition; i <= endPosition; i++) {
                if (checkNulls && index.isNull(0, i)) {
                    continue;
                }
                double value = index.getLong(0, i);
                double absValue = abs(value);
                double nextSum = currentSum - value;
                double nextAbsSum = currentAbsSum - absValue;
                if (absValue >= MAX_EXACT_DOUBLE_BOUND || nextAbsSum < 0 || abs(nextSum) >= MAX_EXACT_DOUBLE_BOUND) {
                    return false;
                }
                currentSum = nextSum;
                currentAbsSum = nextAbsSum;
                currentCount--;
            }
            sum = currentSum;
            absSum = currentAbsSum;
            count = currentCount;
            return true;
        }

        @Override
        public void combine(CombinableWindowAccumulator other)
        {
            BigintAverageWindowAccumulator that = (BigintAverageWindowAccumulator) other;
            count += that.count;
            sum += that.sum;
            if (exact) {
                if (!that.exact) {
                    exact = false;
                }
                else {
                    absSum += that.absSum;
                    if (absSum >= MAX_EXACT_DOUBLE_BOUND) {
                        exact = false;
                    }
                }
            }
        }

        @Override
        public void output(BlockBuilder blockBuilder)
        {
            if (count == 0) {
                blockBuilder.appendNull();
            }
            else if (roundToYearMonthInterval) {
                INTERVAL_YEAR_MONTH.writeLong(blockBuilder, round(sum / count));
            }
            else {
                DOUBLE.writeDouble(blockBuilder, sum / count);
            }
        }
    }
}
