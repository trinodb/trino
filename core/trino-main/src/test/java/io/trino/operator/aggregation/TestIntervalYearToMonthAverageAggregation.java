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
import io.trino.operator.PagesIndex;
import io.trino.operator.aggregation.state.LongAndDoubleState;
import io.trino.operator.aggregation.state.StateCompiler;
import io.trino.operator.window.AggregationWindowFunctionSupplier;
import io.trino.operator.window.PagesWindowIndex;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.function.WindowFunction;
import io.trino.spi.type.Type;
import io.trino.type.SqlIntervalYearMonth;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.type.IntervalYearMonthType.INTERVAL_YEAR_MONTH;
import static java.lang.Math.round;
import static java.lang.Math.toIntExact;
import static org.assertj.core.api.Assertions.assertThat;

public class TestIntervalYearToMonthAverageAggregation
        extends AbstractTestAggregationFunction
{
    @Override
    protected Block[] getSequenceBlocks(int start, int length)
    {
        BlockBuilder blockBuilder = INTERVAL_YEAR_MONTH.createFixedSizeBlockBuilder(length);
        for (int i = start; i < start + length; i++) {
            INTERVAL_YEAR_MONTH.writeLong(blockBuilder, i);
        }
        return new Block[] {blockBuilder.build()};
    }

    @Override
    protected SqlIntervalYearMonth getExpectedValue(int start, int length)
    {
        if (length == 0) {
            return null;
        }

        double sum = 0;
        for (int i = start; i < start + length; i++) {
            sum += i;
        }
        return new SqlIntervalYearMonth(toIntExact(round(sum / length)));
    }

    @Override
    protected String getFunctionName()
    {
        return "avg";
    }

    @Override
    protected List<Type> getFunctionParameterTypes()
    {
        return ImmutableList.of(INTERVAL_YEAR_MONTH);
    }

    @Test
    public void testLargeWindowSumMatchesGroupedAverageRounding()
    {
        // Window avg(interval year to month) uses the same double summation and Math.round rules as grouped avg
        assertWindowMatchesGroupedAverage(2_000_000_000, 2_500_001, 2_000_000_001, 2_499_999);
        assertWindowMatchesGroupedAverage(2_000_000_000, 2_500_000, 2_000_000_001, 2_500_000);
        assertWindowMatchesGroupedAverage(-2_000_000_000, 2_500_000, -2_000_000_001, 2_500_000);
        assertWindowMatchesGroupedAverage(-2_000_000_000, 2_499_999, -2_000_000_001, 2_500_001);
    }

    private void assertWindowMatchesGroupedAverage(int firstMonths, int firstCount, int secondMonths, int secondCount)
    {
        int totalRows = firstCount + secondCount;
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(ImmutableList.of(INTERVAL_YEAR_MONTH), totalRows);
        pagesIndex.addPage(new Page(RunLengthEncodedBlock.create(singleMonthBlock(firstMonths), firstCount)));
        pagesIndex.addPage(new Page(RunLengthEncodedBlock.create(singleMonthBlock(secondMonths), secondCount)));

        AggregationWindowFunctionSupplier supplier = createWindowFunctionSupplier(INTERVAL_YEAR_MONTH);
        assertThat(supplier.hasRemoveInput()).isTrue();
        WindowFunction windowFunction = supplier.createWindowFunction(false, ImmutableList.of());
        windowFunction.reset(new PagesWindowIndex(pagesIndex, 0, totalRows));

        BlockBuilder windowOutput = INTERVAL_YEAR_MONTH.createFixedSizeBlockBuilder(1);
        windowFunction.processRow(windowOutput, 0, 0, 0, totalRows - 1, 0, -1, -1);

        LongAndDoubleState groupedState = StateCompiler.generateStateFactory(LongAndDoubleState.class).createSingleState();
        for (int i = 0; i < firstCount; i++) {
            IntervalYearToMonthAverageAggregation.input(groupedState, firstMonths);
        }
        for (int i = 0; i < secondCount; i++) {
            IntervalYearToMonthAverageAggregation.input(groupedState, secondMonths);
        }
        BlockBuilder groupedOutput = INTERVAL_YEAR_MONTH.createFixedSizeBlockBuilder(1);
        IntervalYearToMonthAverageAggregation.output(groupedState, groupedOutput);

        assertThat(INTERVAL_YEAR_MONTH.getInt(windowOutput.build(), 0))
                .isEqualTo(INTERVAL_YEAR_MONTH.getInt(groupedOutput.build(), 0));
    }

    private static Block singleMonthBlock(int months)
    {
        BlockBuilder builder = INTERVAL_YEAR_MONTH.createFixedSizeBlockBuilder(1);
        INTERVAL_YEAR_MONTH.writeInt(builder, months);
        return builder.build();
    }
}
