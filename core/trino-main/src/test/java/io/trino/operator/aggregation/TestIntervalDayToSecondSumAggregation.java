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
import io.trino.operator.aggregation.state.LongIntervalState;
import io.trino.operator.aggregation.state.StateCompiler;
import io.trino.operator.window.AggregationWindowFunctionSupplier;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.WindowFunction;
import io.trino.spi.type.Type;
import io.trino.type.LongInterval;
import io.trino.type.SqlIntervalDayTime;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.operator.aggregation.AggregationTestUtils.assertAggregation;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.IntervalField.DAY;
import static io.trino.spi.type.IntervalField.SECOND;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.IntervalDayTimeType.INTERVAL_DAY_TIME;
import static io.trino.type.IntervalDayTimeType.createIntervalDayTimeType;
import static org.assertj.core.api.Assertions.assertThat;

public class TestIntervalDayToSecondSumAggregation
        extends AbstractTestAggregationFunction
{
    @Override
    protected Block[] getSequenceBlocks(int start, int length)
    {
        BlockBuilder blockBuilder = INTERVAL_DAY_TIME.createFixedSizeBlockBuilder(length);
        for (int i = start; i < start + length; i++) {
            INTERVAL_DAY_TIME.writeLong(blockBuilder, i * 1000L);
        }
        return new Block[] {blockBuilder.build()};
    }

    @Override
    protected SqlIntervalDayTime getExpectedValue(int start, int length)
    {
        if (length == 0) {
            return null;
        }

        long sum = 0;
        for (int i = start; i < start + length; i++) {
            sum += i * 1000L;
        }
        return new SqlIntervalDayTime(sum);
    }

    @Override
    protected String getFunctionName()
    {
        return "sum";
    }

    @Override
    protected List<Type> getFunctionParameterTypes()
    {
        return ImmutableList.of(INTERVAL_DAY_TIME);
    }

    @Test
    public void testPicosecondPrecision()
    {
        // each half of the rows becomes a partial sum, and the picoseconds carry only when the two are combined
        assertPicosecondSum(new SqlIntervalDayTime(4, 300_000, 12), null, new LongInterval(1, 600_000), new LongInterval(2, 700_000), null);
        assertPicosecondSum(null, null, null);
    }

    private void assertPicosecondSum(SqlIntervalDayTime expected, LongInterval... values)
    {
        Type type = createIntervalDayTimeType(DAY, SECOND, 9, 12);
        BlockBuilder blockBuilder = type.createBlockBuilder(null, values.length);
        for (LongInterval value : values) {
            writeNativeValue(type, blockBuilder, value);
        }
        assertAggregation(functionResolution, getFunctionName(), fromTypes(type), expected, blockBuilder.build());
    }

    @Test
    public void testFractionalCarryAtStorageBoundary()
    {
        LongInterval large = new LongInterval(Long.MIN_VALUE, 500_000);
        LongInterval small = new LongInterval(-1, 500_000);
        for (boolean reverse : new boolean[] {false, true}) {
            LongInterval first = reverse ? small : large;
            LongInterval second = reverse ? large : small;
            LongIntervalState inputState = StateCompiler.generateStateFactory(LongIntervalState.class).createSingleState();
            IntervalDayToSecondSumAggregation.sumLong(inputState, first);
            IntervalDayToSecondSumAggregation.sumLong(inputState, second);
            assertThat(inputState.getMicros()).isEqualTo(Long.MIN_VALUE);
            assertThat(inputState.getPicosOfMicro()).isZero();

            LongIntervalState firstPartial = StateCompiler.generateStateFactory(LongIntervalState.class).createSingleState();
            LongIntervalState secondPartial = StateCompiler.generateStateFactory(LongIntervalState.class).createSingleState();
            IntervalDayToSecondSumAggregation.sumLong(firstPartial, first);
            IntervalDayToSecondSumAggregation.sumLong(secondPartial, second);
            IntervalDayToSecondSumAggregation.combine(12, firstPartial, secondPartial);
            assertThat(firstPartial.getMicros()).isEqualTo(Long.MIN_VALUE);
            assertThat(firstPartial.getPicosOfMicro()).isZero();
        }
    }

    @Test
    public void testFractionalSumOverflow()
    {
        for (LongInterval value : new LongInterval[] {new LongInterval(Long.MAX_VALUE, 500_000), new LongInterval(Long.MIN_VALUE, 0)}) {
            LongInterval increment = value.getMicros() > 0 ? new LongInterval(0, 500_000) : new LongInterval(-1, 999_999);
            LongIntervalState inputState = StateCompiler.generateStateFactory(LongIntervalState.class).createSingleState();
            IntervalDayToSecondSumAggregation.sumLong(inputState, value);
            assertTrinoExceptionThrownBy(() -> IntervalDayToSecondSumAggregation.sumLong(inputState, increment))
                    .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE);

            LongIntervalState firstPartial = StateCompiler.generateStateFactory(LongIntervalState.class).createSingleState();
            LongIntervalState secondPartial = StateCompiler.generateStateFactory(LongIntervalState.class).createSingleState();
            IntervalDayToSecondSumAggregation.sumLong(firstPartial, value);
            IntervalDayToSecondSumAggregation.sumLong(secondPartial, increment);
            assertTrinoExceptionThrownBy(() -> IntervalDayToSecondSumAggregation.combine(12, firstPartial, secondPartial))
                    .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE);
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
                new LongInterval(-Long.MAX_VALUE, 0),
                new LongInterval(Long.MAX_VALUE, 400_000),
                new LongInterval(1, 700_000),
                new LongInterval(2, 500_000),
                new LongInterval(0, 0));

        windowFunction.reset(createWindowIndex(type, values));

        // Frame [0, 1] sums (-MAX + MAX + 0.4us) = 0.4us; frame [1, 3] genuinely overflows Long.MAX_VALUE
        BlockBuilder output = type.createBlockBuilder(null, 3);
        windowFunction.processRow(output, 0, 0, 0, 1, 0, -1, -1);
        assertThat(type.getObjectValue(output.build(), 0)).isEqualTo(new SqlIntervalDayTime(0, 400_000, 12));
        assertTrinoExceptionThrownBy(() -> windowFunction.processRow(output, 1, 1, 1, 3, 0, -1, -1))
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE);

        // Sliding [0, 4] -> [2, 4]: overlap (3 rows) exceeds prefix removal (2 rows), so removeInput removes
        // values[0] (-MAX) and values[1] (+MAX + 0.4us) through modular 128-bit arithmetic without overflowing.
        windowFunction.reset(createWindowIndex(type, values));
        BlockBuilder validOutput = type.createBlockBuilder(null, 2);
        windowFunction.processRow(validOutput, 0, 0, 0, 4, 0, -1, -1);
        windowFunction.processRow(validOutput, 1, 1, 2, 4, 0, -1, -1);
        Block validResult = validOutput.build();
        assertThat(type.getObjectValue(validResult, 0)).isEqualTo(new SqlIntervalDayTime(4, 600_000, 12));
        assertThat(type.getObjectValue(validResult, 1)).isEqualTo(new SqlIntervalDayTime(4, 200_000, 12));

        // Both large values are added before their sum is brought back into range.
        windowFunction.reset(createWindowIndex(type, ImmutableList.of(
                new LongInterval(Long.MAX_VALUE, 0), new LongInterval(1, 0), new LongInterval(-1, 0))));
        BlockBuilder transientOutput = type.createBlockBuilder(null, 1);
        windowFunction.processRow(transientOutput, 0, 0, 0, 2, 0, -1, -1);
        assertThat(type.getObjectValue(transientOutput.build(), 0)).isEqualTo(new SqlIntervalDayTime(Long.MAX_VALUE, 0, 12));

        // Removing 0.8 microseconds from 1.2 requires borrowing one microsecond.
        windowFunction.reset(createWindowIndex(type, ImmutableList.of(
                new LongInterval(0, 800_000), new LongInterval(0, 400_000), new LongInterval(0, 0), new LongInterval(0, 0))));
        BlockBuilder borrowOutput = type.createBlockBuilder(null, 2);
        windowFunction.processRow(borrowOutput, 0, 0, 0, 2, 0, -1, -1);
        windowFunction.processRow(borrowOutput, 1, 1, 1, 3, 0, -1, -1);
        assertThat(type.getObjectValue(borrowOutput.build(), 1)).isEqualTo(new SqlIntervalDayTime(0, 400_000, 12));

        // EXCLUDE CURRENT ROW over two large rows whose combined sum exceeds Long.MAX_VALUE: each row's
        // surviving frame contains only the other row and must not spuriously overflow.
        LongInterval largeHalf = new LongInterval(Long.MAX_VALUE / 2 + 100, 700_000);
        windowFunction.reset(createWindowIndex(type, ImmutableList.of(largeHalf, largeHalf)));

        BlockBuilder excludeOutput = type.createBlockBuilder(null, 2);
        windowFunction.processRow(excludeOutput, 0, 0, 0, 1, 0, 0, -1);
        windowFunction.processRow(excludeOutput, 1, 1, 0, 1, 1, 1, -1);
        Block excludeResult = excludeOutput.build();
        SqlIntervalDayTime expectedHalf = new SqlIntervalDayTime(largeHalf.getMicros(), largeHalf.getPicosOfMicro(), 12);
        assertThat(type.getObjectValue(excludeResult, 0)).isEqualTo(expectedHalf);
        assertThat(type.getObjectValue(excludeResult, 1)).isEqualTo(expectedHalf);
    }
}
