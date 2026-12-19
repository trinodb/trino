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
import com.google.common.collect.ImmutableMap;
import com.google.common.primitives.Ints;
import io.airlift.slice.Slice;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.AggregationMetrics;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.sql.planner.plan.AggregationNode.Step;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.OptionalInt;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.createLongRepeatBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.block.BlockAssertions.getOnlyValue;
import static io.trino.operator.aggregation.AggregationTestUtils.createArgs;
import static io.trino.operator.aggregation.AggregationTestUtils.getFinalBlock;
import static io.trino.operator.aggregation.AggregationTestUtils.getGroupValue;
import static io.trino.operator.aggregation.AggregationTestUtils.getIntermediateBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static org.assertj.core.api.Assertions.assertThat;

public class TestAggregationMemory
{
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();

    @ParameterizedTest
    @EnumSource(value = Step.class, names = {"SINGLE", "FINAL"})
    public void testBigintApproximateMostFrequent(Step step)
    {
        var histogram = new ApproximateMostFrequentHistogram<Long>(
                2,
                2,
                LongApproximateMostFrequentStateSerializer::serializeBucket,
                LongApproximateMostFrequentStateSerializer::deserializeBucket,
                LongApproximateMostFrequentStateSerializer::estimatedKeySize);
        histogram.add(1L);
        long firstSize = histogram.estimatedInMemorySize();
        histogram.add(1L);
        histogram.add(2L);

        assertAggregationMemory(
                FUNCTION_RESOLUTION.getAggregateFunction("approx_most_frequent", fromTypes(BIGINT, BIGINT, BIGINT)),
                step,
                ImmutableMap.of(1L, 2L, 2L, 1L),
                new Input(histogramPage(createLongsBlock(1L)), firstSize),
                new Input(histogramPage(createLongsBlock(1L, 2L)), histogram.estimatedInMemorySize()));
    }

    @ParameterizedTest
    @EnumSource(value = Step.class, names = {"SINGLE", "FINAL"})
    public void testVarcharApproximateMostFrequent(Step step)
    {
        var histogram = new ApproximateMostFrequentHistogram<Slice>(
                2,
                2,
                StringApproximateMostFrequentStateSerializer::serializeBucket,
                StringApproximateMostFrequentStateSerializer::deserializeBucket,
                StringApproximateMostFrequentStateSerializer::estimatedKeySize);
        histogram.add(utf8Slice("a"));
        long firstSize = histogram.estimatedInMemorySize();
        histogram.add(utf8Slice("a"));
        histogram.add(utf8Slice("b"));

        assertAggregationMemory(
                FUNCTION_RESOLUTION.getAggregateFunction("approx_most_frequent", fromTypes(BIGINT, VARCHAR, BIGINT)),
                step,
                ImmutableMap.of("a", 2L, "b", 1L),
                new Input(histogramPage(createStringsBlock("a")), firstSize),
                new Input(histogramPage(createStringsBlock("a", "b")), histogram.estimatedInMemorySize()));
    }

    private static Page histogramPage(Block values)
    {
        Block limit = createLongRepeatBlock(2, values.getPositionCount());
        return new Page(limit, values, limit);
    }

    private record Input(Page page, long expectedSize) {}

    private static void assertAggregationMemory(TestingAggregationFunction function, Step step, Object expectedResult, Input... inputs)
    {
        List<Integer> channels = Ints.asList(createArgs(function.getParameterCount()));
        AggregatorFactory partialFactory = function.createAggregatorFactory(PARTIAL, channels, OptionalInt.empty());
        AggregatorFactory factory = function.createAggregatorFactory(step, step.isInputRaw() ? channels : ImmutableList.of(0), OptionalInt.empty());
        GroupedAggregator groupedAggregator = factory.createGroupedAggregator(new AggregationMetrics());
        Aggregator globalAggregator = factory.createAggregator(new AggregationMetrics());
        long groupedEmptySize = groupedAggregator.getEstimatedSize();
        long globalEmptySize = globalAggregator.getEstimatedSize();
        for (Input input : inputs) {
            Page page = input.page();
            if (!step.isInputRaw()) {
                GroupedAggregator partial = partialFactory.createGroupedAggregator(new AggregationMetrics());
                partial.processPage(1, new int[page.getPositionCount()], page);
                page = new Page(getIntermediateBlock(function.getIntermediateType(), partial));
            }
            groupedAggregator.processPage(1, new int[page.getPositionCount()], page);
            assertThat(groupedAggregator.getEstimatedSize()).isEqualTo(groupedEmptySize + input.expectedSize());
            globalAggregator.processPage(page);
            assertThat(globalAggregator.getEstimatedSize()).isEqualTo(globalEmptySize + input.expectedSize());
        }
        assertThat(getGroupValue(function.getFinalType(), groupedAggregator, 0)).isEqualTo(expectedResult);
        assertThat(getOnlyValue(function.getFinalType(), getFinalBlock(function.getFinalType(), globalAggregator))).isEqualTo(expectedResult);
    }
}
