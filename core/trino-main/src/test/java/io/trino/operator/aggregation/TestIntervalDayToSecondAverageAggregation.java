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

import com.google.common.collect.ImmutableList;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowAndLongState;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowAndLongStateFactory;
import io.trino.operator.window.AggregationWindowFunctionSupplier;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.GroupedAccumulatorState;
import io.trino.spi.function.WindowFunction;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import io.trino.type.IntervalDayTimeType;
import io.trino.type.LongInterval;
import io.trino.type.SqlIntervalDayTime;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.Decimals.longTenToNth;
import static io.trino.spi.type.IntervalField.DAY;
import static io.trino.spi.type.IntervalField.SECOND;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.IntervalDayTimeType.INTERVAL_DAY_TIME;
import static io.trino.type.IntervalDayTimeType.createIntervalDayTimeType;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.lang.Math.round;
import static org.assertj.core.api.Assertions.assertThat;

public class TestIntervalDayToSecondAverageAggregation
        extends AbstractTestAggregationFunction
{
    @Override
    protected Block[] getSequenceBlocks(int start, int length)
    {
        BlockBuilder blockBuilder = INTERVAL_DAY_TIME.createFixedSizeBlockBuilder(length);
        for (int i = start; i < start + length; i++) {
            INTERVAL_DAY_TIME.writeLong(blockBuilder, i * 250L);
        }
        return new Block[] {blockBuilder.build()};
    }

    @Override
    protected SqlIntervalDayTime getExpectedValue(int start, int length)
    {
        if (length == 0) {
            return null;
        }

        double sum = 0;
        for (int i = start; i < start + length; i++) {
            sum += i * 250;
        }
        return new SqlIntervalDayTime(round(sum / length));
    }

    @Override
    protected String getFunctionName()
    {
        return "avg";
    }

    @Override
    protected List<Type> getFunctionParameterTypes()
    {
        return ImmutableList.of(INTERVAL_DAY_TIME);
    }

    @Test
    public void testRoundingToOutputPrecision()
    {
        for (int precision = 0; precision <= 12; precision++) {
            long quantum = longTenToNth(12 - precision);
            for (long base : new long[] {-1001, -1, 0, 1, 1001}) {
                for (int sign : new int[] {-1, 1}) {
                    // Values on either side of the midpoint, and exactly at the midpoint.
                    assertAverage(precision, base * quantum, sign * quantum, 5, 11, base * quantum);
                    assertAverage(precision, base * quantum, sign * quantum, 6, 11, (base + sign) * quantum);
                    assertAverage(precision, base * quantum, sign * quantum, 1, 2, (base + (sign > 0 ? 1 : 0)) * quantum);
                }
            }
        }
    }

    @Test
    public void testOutputStorageBounds()
    {
        for (long micros : new long[] {Long.MIN_VALUE, Long.MAX_VALUE}) {
            LongDecimalWithOverflowAndLongState state = new LongDecimalWithOverflowAndLongStateFactory().createSingleState();
            IntervalDayToSecondAverageAggregation.averageShort(state, micros);
            IntervalDayTimeType exactType = createIntervalDayTimeType(DAY, SECOND, 9, 6);
            BlockBuilder exact = exactType.createBlockBuilder(null, 1);
            IntervalDayToSecondAverageAggregation.output(6, state, exact);
            assertThat(exactType.getObjectValue(exact.build(), 0)).isEqualTo(new SqlIntervalDayTime(micros));

            // A state rounded at a coarser output precision must report a storage overflow cleanly.
            IntervalDayTimeType roundedType = createIntervalDayTimeType(DAY, SECOND, 9, 0);
            assertTrinoExceptionThrownBy(() -> IntervalDayToSecondAverageAggregation.output(0, state, roundedType.createBlockBuilder(null, 1)))
                    .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                    .hasMessage("Interval day to second average overflow");
        }
    }

    @Test
    public void testCombineIntoEmptyState()
    {
        for (long micros : new long[] {Long.MIN_VALUE, Long.MAX_VALUE}) {
            LongDecimalWithOverflowAndLongState otherState = new LongDecimalWithOverflowAndLongStateFactory().createSingleState();
            IntervalDayToSecondAverageAggregation.averageShort(otherState, micros);
            // Overflowing the 128-bit sum takes 2^45 of the largest intervals, so double the state instead of adding each one
            for (int i = 0; i < 45; i++) {
                LongDecimalWithOverflowAndLongState doubled = new LongDecimalWithOverflowAndLongStateFactory().createSingleState();
                IntervalDayToSecondAverageAggregation.combine(doubled, otherState);
                IntervalDayToSecondAverageAggregation.combine(doubled, otherState);
                otherState = doubled;
            }
            assertThat(otherState.getLong()).isEqualTo(1L << 45);
            assertThat(otherState.getOverflow()).isEqualTo(micros < 0 ? -1 : 1);

            LongDecimalWithOverflowAndLongState groupedState = new LongDecimalWithOverflowAndLongStateFactory().createGroupedState();
            ((GroupedAccumulatorState) groupedState).ensureCapacity(2);
            ((GroupedAccumulatorState) groupedState).setGroupId(1);

            for (LongDecimalWithOverflowAndLongState state : ImmutableList.of(new LongDecimalWithOverflowAndLongStateFactory().createSingleState(), groupedState)) {
                IntervalDayToSecondAverageAggregation.combine(state, otherState);
                assertThat(state.getLong()).isEqualTo(otherState.getLong());
                assertThat(state.getOverflow()).isEqualTo(otherState.getOverflow());
                assertThat(getDecimal(state)).isEqualTo(getDecimal(otherState));

                IntervalDayTimeType type = createIntervalDayTimeType(DAY, SECOND, 9, 6);
                BlockBuilder builder = type.createBlockBuilder(null, 1);
                IntervalDayToSecondAverageAggregation.output(6, state, builder);
                assertThat(type.getObjectValue(builder.build(), 0)).isEqualTo(new SqlIntervalDayTime(micros));
            }
        }
    }

    @Test
    public void testPicosecondSlidingWindow()
    {
        Type type = createIntervalDayTimeType(DAY, SECOND, 9, 12);
        AggregationWindowFunctionSupplier supplier = createWindowFunctionSupplier(type);
        assertThat(supplier.hasRemoveInput()).isTrue();
        WindowFunction windowFunction = supplier.createWindowFunction(false, ImmutableList.of());

        List<LongInterval> values = ImmutableList.of(
                new LongInterval(Long.MAX_VALUE, 123_456),
                new LongInterval(1, 600_000),
                new LongInterval(2, 700_000),
                new LongInterval(4, 200_000));

        windowFunction.reset(createWindowIndex(type, values));

        BlockBuilder output = type.createBlockBuilder(null, 2);
        windowFunction.processRow(output, 0, 0, 0, 2, 0, -1, -1);
        windowFunction.processRow(output, 1, 1, 1, 3, 0, -1, -1);

        Block result = output.build();
        // After (Long.MAX_VALUE, 123_456) leaves the 3-row sliding frame, (1.6 + 2.7 + 4.2) / 3 = 8.5 / 3 us rounds to 2.833333000000 us
        assertThat(type.getObjectValue(result, 1)).isEqualTo(new SqlIntervalDayTime(2, 833_333, 12));
    }

    private static Int128 getDecimal(LongDecimalWithOverflowAndLongState state)
    {
        return Int128.valueOf(state.getDecimalHigh(), state.getDecimalLow());
    }

    private static void assertAverage(int precision, long basePicos, long incrementPicos, int incrementCount, int count, long expectedPicos)
    {
        IntervalDayTimeType type = createIntervalDayTimeType(DAY, SECOND, 9, precision);
        LongDecimalWithOverflowAndLongState direct = new LongDecimalWithOverflowAndLongStateFactory().createSingleState();
        LongDecimalWithOverflowAndLongState combined = new LongDecimalWithOverflowAndLongStateFactory().createSingleState();
        for (int index = 0; index < count; index++) {
            long picos = basePicos + (index < incrementCount ? incrementPicos : 0);
            LongDecimalWithOverflowAndLongState partial = new LongDecimalWithOverflowAndLongStateFactory().createSingleState();
            if (type.isShort()) {
                IntervalDayToSecondAverageAggregation.averageShort(direct, picos / 1_000_000);
                IntervalDayToSecondAverageAggregation.averageShort(partial, picos / 1_000_000);
            }
            else {
                LongInterval value = new LongInterval(floorDiv(picos, 1_000_000), floorMod(picos, 1_000_000));
                IntervalDayToSecondAverageAggregation.averageLong(direct, value);
                IntervalDayToSecondAverageAggregation.averageLong(partial, value);
            }
            IntervalDayToSecondAverageAggregation.combine(combined, partial);
        }
        for (LongDecimalWithOverflowAndLongState state : new LongDecimalWithOverflowAndLongState[] {direct, combined}) {
            BlockBuilder builder = type.createBlockBuilder(null, 1);
            IntervalDayToSecondAverageAggregation.output(precision, state, builder);
            assertThat(type.getObjectValue(builder.build(), 0))
                    .as("precision %s, base %s, increment %s, count %s/%s", precision, basePicos, incrementPicos, incrementCount, count)
                    .isEqualTo(new SqlIntervalDayTime(floorDiv(expectedPicos, 1_000_000), floorMod(expectedPicos, 1_000_000), precision));
        }
    }
}
