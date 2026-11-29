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
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.AggregationMetrics;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.OptionalInt;
import java.util.Random;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static java.math.RoundingMode.HALF_UP;
import static org.assertj.core.api.Assertions.assertThat;

public class TestGroupedAggregatorPrefetch
{
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();
    // large enough for the states to exceed the prefetch threshold
    private static final int GROUP_COUNT = 1_000_000;
    // not a multiple of the prefetch batch size
    private static final int PAGE_SIZE = 1000;
    private static final int PAGE_COUNT = 3 * GROUP_COUNT / PAGE_SIZE;

    @Test
    public void testPrefetchSupported()
    {
        DecimalType shortDecimal = createDecimalType(15, 2);
        assertThat(accumulator("sum", shortDecimal).isPrefetchSupported()).isTrue();
        assertThat(accumulator("avg", shortDecimal).isPrefetchSupported()).isTrue();
        assertThat(accumulator("sum", createDecimalType(30, 2)).isPrefetchSupported()).isTrue();
        assertThat(accumulator("sum", BIGINT).isPrefetchSupported()).isFalse();
        assertThat(accumulator("count", BIGINT).isPrefetchSupported()).isFalse();
    }

    @Test
    public void testShortDecimalSum()
    {
        testAggregation("sum", createDecimalType(15, 2));
    }

    @Test
    public void testShortDecimalAverage()
    {
        testAggregation("avg", createDecimalType(15, 2));
    }

    private static void testAggregation(String function, DecimalType type)
    {
        TestingAggregationFunction implementation = FUNCTION_RESOLUTION.getAggregateFunction(function, fromTypes(type));
        Random random = new Random(42);
        int[][] groupIds = new int[PAGE_COUNT][];
        Page[] pages = new Page[PAGE_COUNT];
        BigInteger[] sums = new BigInteger[GROUP_COUNT];
        long[] counts = new long[GROUP_COUNT];
        for (int page = 0; page < PAGE_COUNT; page++) {
            int[] ids = new int[PAGE_SIZE];
            BlockBuilder builder = type.createBlockBuilder(null, PAGE_SIZE);
            for (int position = 0; position < PAGE_SIZE; position++) {
                // groups are added in order, so that every group id of a page is below the group count
                int groupId = page < PAGE_COUNT / 3 ? page * PAGE_SIZE + position : random.nextInt(GROUP_COUNT);
                long value = random.nextLong(-999_999_999_999L, 999_999_999_999L);
                ids[position] = groupId;
                type.writeLong(builder, value);
                sums[groupId] = sums[groupId] == null ? BigInteger.valueOf(value) : sums[groupId].add(BigInteger.valueOf(value));
                counts[groupId]++;
            }
            groupIds[page] = ids;
            pages[page] = new Page(builder.build());
        }

        // raw input
        GroupedAggregator single = implementation.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty()).createGroupedAggregator(new AggregationMetrics());
        for (int page = 0; page < PAGE_COUNT; page++) {
            single.processPage(groupCount(page), groupIds[page], pages[page]);
        }
        assertResults(function, type, single, sums, counts);

        // intermediate input, one partial state per row as produced when partial aggregation is skipped
        GroupedAggregator fin = implementation.createAggregatorFactory(FINAL, ImmutableList.of(0), OptionalInt.empty()).createGroupedAggregator(new AggregationMetrics());
        int[] identity = new int[PAGE_SIZE];
        for (int position = 0; position < PAGE_SIZE; position++) {
            identity[position] = position;
        }
        for (int page = 0; page < PAGE_COUNT; page++) {
            GroupedAggregator partial = implementation.createAggregatorFactory(PARTIAL, ImmutableList.of(0), OptionalInt.empty()).createGroupedAggregator(new AggregationMetrics());
            partial.processPage(PAGE_SIZE, identity, pages[page]);
            BlockBuilder intermediate = partial.getType().createBlockBuilder(null, PAGE_SIZE);
            for (int position = 0; position < PAGE_SIZE; position++) {
                partial.evaluate(position, intermediate);
            }
            fin.processPage(groupCount(page), groupIds[page], new Page(intermediate.build()));
        }
        assertResults(function, type, fin, sums, counts);
    }

    private static int groupCount(int page)
    {
        return page < PAGE_COUNT / 3 ? (page + 1) * PAGE_SIZE : GROUP_COUNT;
    }

    private static void assertResults(String function, DecimalType type, GroupedAggregator aggregator, BigInteger[] sums, long[] counts)
    {
        Type outputType = aggregator.getType();
        BlockBuilder output = outputType.createBlockBuilder(null, GROUP_COUNT);
        for (int groupId = 0; groupId < GROUP_COUNT; groupId++) {
            aggregator.evaluate(groupId, output);
        }
        Block block = output.build();
        for (int groupId = 0; groupId < GROUP_COUNT; groupId++) {
            BigInteger expected = function.equals("sum")
                    ? sums[groupId]
                    : new BigDecimal(sums[groupId]).divide(BigDecimal.valueOf(counts[groupId]), 0, HALF_UP).toBigIntegerExact();
            BigInteger actual = outputType instanceof DecimalType decimalType && !decimalType.isShort()
                    ? ((Int128) outputType.getObject(block, groupId)).toBigInteger()
                    : BigInteger.valueOf(outputType.getLong(block, groupId));
            assertThat(actual).as("group %s", groupId).isEqualTo(expected);
        }
    }

    private static GroupedAggregator accumulator(String function, Type type)
    {
        return FUNCTION_RESOLUTION.getAggregateFunction(function, fromTypes(type))
                .createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty())
                .createGroupedAggregator(new AggregationMetrics());
    }
}
