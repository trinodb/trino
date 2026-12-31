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
import io.trino.operator.window.ReusableWindowAccumulator.ExactRemoval;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.WindowAccumulator;
import io.trino.spi.function.WindowIndex;
import io.trino.spi.type.StandardTypes;
import io.trino.type.BigintOperators;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.operator.window.InternalWindowIndex.mayHaveNull;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.BigintType.BIGINT;

@AggregationFunction(value = "sum", windowAccumulator = BigintSumAggregation.LongSumWindowAccumulator.class)
public final class BigintSumAggregation
{
    private BigintSumAggregation() {}

    @InputFunction
    public static void sum(@AggregationState NullableLongState state, @SqlType(StandardTypes.BIGINT) long value)
    {
        state.setNull(false);
        state.setValue(BigintOperators.add(state.getValue(), value));
    }

    @CombineFunction
    public static void combine(@AggregationState NullableLongState state, @AggregationState NullableLongState otherState)
    {
        // otherState is never null here: a null partial state is written as null and skipped, and a window
        // function uses the accumulator below, which does not combine states. The value of an empty state
        // starts at zero, so adding to it needs no check either.
        state.setNull(false);
        state.setValue(BigintOperators.add(state.getValue(), otherState.getValue()));
    }

    @SqlNullable
    @OutputFunction(StandardTypes.BIGINT)
    public static void output(@AggregationState NullableLongState state, BlockBuilder out)
    {
        NullableLongState.write(BIGINT, state, out);
    }

    public static class LongSumWindowAccumulator
            implements ExactRemoval
    {
        private static final int INSTANCE_SIZE = instanceSize(LongSumWindowAccumulator.class);

        private long count;
        private long sumHigh;
        private long sumLow;

        @UsedByGeneratedCode
        public LongSumWindowAccumulator() {}

        private LongSumWindowAccumulator(long count, long sumHigh, long sumLow)
        {
            this.count = count;
            this.sumHigh = sumHigh;
            this.sumLow = sumLow;
        }

        @Override
        public long getEstimatedSize()
        {
            return INSTANCE_SIZE;
        }

        @Override
        public WindowAccumulator copy()
        {
            return new LongSumWindowAccumulator(count, sumHigh, sumLow);
        }

        @Override
        public void addInput(WindowIndex index, int startPosition, int endPosition)
        {
            boolean checkNulls = mayHaveNull(index, 0);
            for (int i = startPosition; i <= endPosition; i++) {
                if (checkNulls && index.isNull(0, i)) {
                    continue;
                }
                addSigned(index.getLong(0, i));
                count++;
            }
        }

        @Override
        public boolean removeInput(WindowIndex index, int startPosition, int endPosition)
        {
            // Modular 128-bit accumulation reverses addInput without intermediate overflow when excluded
            // or sliding rows temporarily push the running total past 64 bits.
            boolean checkNulls = mayHaveNull(index, 0);
            for (int i = startPosition; i <= endPosition; i++) {
                if (checkNulls && index.isNull(0, i)) {
                    continue;
                }
                subtractSigned(index.getLong(0, i));
                count--;
            }
            return true;
        }

        private void addSigned(long value)
        {
            long low = sumLow + value;
            long carry = ((sumLow & value) | ((sumLow | value) & ~low)) >>> 63;
            sumHigh += (value >> 63) + carry;
            sumLow = low;
        }

        private void subtractSigned(long value)
        {
            long low = sumLow - value;
            long borrow = ((~sumLow & value) | (~(sumLow ^ value) & low)) >>> 63;
            sumHigh -= (value >> 63) + borrow;
            sumLow = low;
        }

        @Override
        public void output(BlockBuilder blockBuilder)
        {
            if (count == 0) {
                blockBuilder.appendNull();
                return;
            }
            if (sumHigh != (sumLow >> 63)) {
                throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Bigint sum overflow");
            }
            BIGINT.writeLong(blockBuilder, sumLow);
        }
    }
}
