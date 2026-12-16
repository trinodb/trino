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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.OptionalInt;

import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.operator.aggregation.AggregationTestUtils.getGroupValue;
import static io.trino.operator.aggregation.AggregationTestUtils.getIntermediateBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static org.assertj.core.api.Assertions.assertThat;

public class TestGroupedMinMaxN
{
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();

    @ParameterizedTest
    @ValueSource(strings = {"min", "max", "min_by", "max_by"})
    public void testEstimatedSizeAfterMerge(String name)
    {
        boolean hasKey = name.endsWith("_by");
        TestingAggregationFunction function = FUNCTION_RESOLUTION.getAggregateFunction(name, hasKey ? fromTypes(VARCHAR, BIGINT, BIGINT) : fromTypes(VARCHAR, BIGINT));
        List<Integer> channels = hasKey ? ImmutableList.of(0, 1, 2) : ImmutableList.of(0, 2);
        AggregatorFactory partialFactory = function.createAggregatorFactory(PARTIAL, channels, OptionalInt.empty());
        GroupedAggregator direct = partialFactory.createGroupedAggregator(new AggregationMetrics());
        GroupedAggregator merged = function.createAggregatorFactory(FINAL, ImmutableList.of(0), OptionalInt.empty())
                .createGroupedAggregator(new AggregationMetrics());

        // Force a new variable-width allocation on both the initial and subsequent merge.
        String first = "a".repeat(128);
        String second = "b".repeat(8192);
        long previousSize = direct.getEstimatedSize();
        for (Page input : ImmutableList.of(
                new Page(createStringsBlock(first), createLongsBlock(1L), createLongsBlock(2L)),
                new Page(createStringsBlock(second), createLongsBlock(2L), createLongsBlock(2L)))) {
            direct.processPage(1, new int[1], input);
            GroupedAggregator partial = partialFactory.createGroupedAggregator(new AggregationMetrics());
            partial.processPage(1, new int[1], input);
            merged.processPage(1, new int[1], new Page(getIntermediateBlock(function.getIntermediateType(), partial)));

            assertThat(direct.getEstimatedSize()).isGreaterThan(previousSize);
            assertThat(merged.getEstimatedSize()).isEqualTo(direct.getEstimatedSize());
            previousSize = direct.getEstimatedSize();
        }
        assertThat(getGroupValue(function.getFinalType(), merged, 0))
                .isEqualTo(name.startsWith("min") ? ImmutableList.of(first, second) : ImmutableList.of(second, first));
    }
}
