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
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.operator.aggregation.AggregationTestUtils.groupedPartialAggregation;
import static io.trino.operator.aggregation.AggregationTestUtils.partialAggregation;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;

public class TestBigintSumAggregation
        extends AbstractTestAggregationFunction
{
    @Override
    protected Block[] getSequenceBlocks(int start, int length)
    {
        BlockBuilder blockBuilder = BIGINT.createFixedSizeBlockBuilder(length);
        for (int i = start; i < start + length; i++) {
            BIGINT.writeLong(blockBuilder, i);
        }
        return new Block[] {blockBuilder.build()};
    }

    @Override
    protected Number getExpectedValue(int start, int length)
    {
        if (length == 0) {
            return null;
        }

        long sum = 0;
        for (int i = start; i < start + length; i++) {
            sum += i;
        }
        return sum;
    }

    @Override
    protected String getFunctionName()
    {
        return "sum";
    }

    @Override
    protected List<Type> getFunctionParameterTypes()
    {
        return ImmutableList.of(BIGINT);
    }

    @Test
    public void testCombineOverflow()
    {
        assertCombineOverflow(Long.MAX_VALUE, 1);
        assertCombineOverflow(Long.MIN_VALUE, -1);
    }

    private void assertCombineOverflow(long first, long second)
    {
        // each page becomes a partial sum of its own, so the overflow happens when they are combined
        TestingAggregationFunction sum = functionResolution.getAggregateFunction("sum", fromTypes(BIGINT));
        Page[] pages = {new Page(createLongsBlock(first)), new Page(createLongsBlock(second))};
        assertTrinoExceptionThrownBy(() -> partialAggregation(sum, pages))
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage("bigint addition overflow: %s + %s", first, second);
        assertTrinoExceptionThrownBy(() -> groupedPartialAggregation(sum, pages))
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage("bigint addition overflow: %s + %s", first, second);
    }
}
