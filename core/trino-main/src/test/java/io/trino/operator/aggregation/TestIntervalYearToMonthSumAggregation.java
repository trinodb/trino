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
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.Type;
import io.trino.type.SqlIntervalYearMonth;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.operator.aggregation.AggregationTestUtils.aggregation;
import static io.trino.operator.aggregation.AggregationTestUtils.groupedAggregation;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.IntervalYearMonthType.INTERVAL_YEAR_MONTH;

public class TestIntervalYearToMonthSumAggregation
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

        int sum = 0;
        for (int i = start; i < start + length; i++) {
            sum += i;
        }
        return new SqlIntervalYearMonth(sum);
    }

    @Override
    protected String getFunctionName()
    {
        return "sum";
    }

    @Override
    protected List<Type> getFunctionParameterTypes()
    {
        return ImmutableList.of(INTERVAL_YEAR_MONTH);
    }

    @Test
    public void testRange()
    {
        testAggregation(new SqlIntervalYearMonth(Integer.MAX_VALUE), createMonthsBlock(Integer.MAX_VALUE - 1, 1));
        testAggregation(new SqlIntervalYearMonth(Integer.MIN_VALUE), createMonthsBlock(Integer.MIN_VALUE + 1, -1));

        // only the final value has to fit the type
        testAggregation(new SqlIntervalYearMonth(Integer.MAX_VALUE), createMonthsBlock(Integer.MAX_VALUE, 1, -1));

        assertOverflow("2147483648", Integer.MAX_VALUE, 1);
        assertOverflow("-2147483649", Integer.MIN_VALUE, -1);
    }

    private void assertOverflow(String sum, int... months)
    {
        TestingAggregationFunction function = functionResolution.getAggregateFunction("sum", fromTypes(INTERVAL_YEAR_MONTH));
        Page page = new Page(createMonthsBlock(months));

        assertTrinoExceptionThrownBy(() -> aggregation(function, page))
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage("interval year to month sum overflow: " + sum);
        assertTrinoExceptionThrownBy(() -> groupedAggregation(function, page))
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage("interval year to month sum overflow: " + sum);
    }

    private static Block createMonthsBlock(int... months)
    {
        BlockBuilder blockBuilder = INTERVAL_YEAR_MONTH.createFixedSizeBlockBuilder(months.length);
        for (int value : months) {
            INTERVAL_YEAR_MONTH.writeLong(blockBuilder, value);
        }
        return blockBuilder.build();
    }
}
