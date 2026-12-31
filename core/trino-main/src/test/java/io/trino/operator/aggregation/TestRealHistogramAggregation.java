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
import com.google.common.collect.Maps;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.type.MapType;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.query.QueryAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.Map;
import java.util.OptionalInt;

import static io.trino.block.BlockAssertions.createBlockOfReals;
import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createRepeatedValuesBlock;
import static io.trino.operator.aggregation.AggregationTestUtils.assertAggregation;
import static io.trino.operator.aggregation.AggregationTestUtils.assertAggregationFails;
import static io.trino.operator.aggregation.AggregationTestUtils.getFinalBlock;
import static io.trino.operator.aggregation.AggregationTestUtils.getIntermediateBlock;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.util.StructuralTestUtil.mapType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestRealHistogramAggregation
{
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();

    private final TestingAggregationFunction function;
    private final Page input;
    private final QueryAssertions assertions = new QueryAssertions();

    public TestRealHistogramAggregation()
    {
        function = FUNCTION_RESOLUTION.getAggregateFunction("numeric_histogram", fromTypes(BIGINT, REAL, DOUBLE));

        input = makeInput(10);
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void test()
    {
        Aggregator singleStep = createAggregator(SINGLE);
        singleStep.processPage(input);
        Block expected = getFinalBlock(function.getFinalType(), singleStep);

        Aggregator partialStep = createAggregator(PARTIAL);
        partialStep.processPage(input);
        Block partialBlock = getIntermediateBlock(function.getIntermediateType(), partialStep);

        Aggregator finalStep = createAggregator(FINAL);
        finalStep.processPage(new Page(partialBlock));
        Block actual = getFinalBlock(function.getFinalType(), finalStep);

        assertThat(extractSingleValue(actual)).isEqualTo(extractSingleValue(expected));
    }

    @Test
    public void testMerge()
    {
        Aggregator singleStep = createAggregator(SINGLE);
        singleStep.processPage(input);
        Block singleStepResult = getFinalBlock(function.getFinalType(), singleStep);

        Aggregator partialStep = createAggregator(PARTIAL);
        partialStep.processPage(input);
        Block intermediate = getIntermediateBlock(function.getIntermediateType(), partialStep);

        Aggregator finalStep = createAggregator(FINAL);

        finalStep.processPage(new Page(intermediate));
        finalStep.processPage(new Page(intermediate));
        Block actual = getFinalBlock(function.getFinalType(), finalStep);

        Map<Float, Float> expected = Maps.transformValues(extractSingleValue(singleStepResult), value -> value * 2);

        assertThat(extractSingleValue(actual)).isEqualTo(expected);
    }

    @Test
    public void testTooLargeBucketCount()
    {
        for (long buckets : new long[] {Integer.MAX_VALUE + 1L, (1L << Integer.SIZE) + 3, Long.MAX_VALUE}) {
            String expectedMessage = "numeric_histogram bucket count must be less than or equal to 2147483647; found " + buckets;
            assertAggregationFails(FUNCTION_RESOLUTION, "numeric_histogram", fromTypes(BIGINT, REAL), createLongsBlock(buckets), createBlockOfReals(1.0f))
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                    .hasMessage(expectedMessage);
            assertAggregationFails(FUNCTION_RESOLUTION, "numeric_histogram", fromTypes(BIGINT, REAL, DOUBLE), createLongsBlock(buckets), createBlockOfReals(1.0f), createDoublesBlock(2.0))
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                    .hasMessage(expectedMessage);
        }
    }

    @Test
    public void testLargestBucketCount()
    {
        Block buckets = createRepeatedValuesBlock(Integer.MAX_VALUE, 4);
        Block values = createBlockOfReals(1.0f, 1.0f, 2.0f, 4.0f);
        assertAggregation(FUNCTION_RESOLUTION, "numeric_histogram", fromTypes(BIGINT, REAL), ImmutableMap.of(1.0f, 2.0f, 2.0f, 1.0f, 4.0f, 1.0f), buckets, values);
        assertAggregation(FUNCTION_RESOLUTION, "numeric_histogram", fromTypes(BIGINT, REAL, DOUBLE), ImmutableMap.of(1.0f, 4.0f, 2.0f, 2.0f, 4.0f, 2.0f), buckets, values, createRepeatedValuesBlock(2.0, 4));
    }

    @Test
    public void testLargeWeights()
    {
        assertThat(assertions.query("SELECT map_keys(numeric_histogram(2, x, 1e200)) FROM (VALUES REAL '1', REAL '2', REAL '4') t(x)"))
                .matches("VALUES ARRAY[REAL '1.5', REAL '4']");
    }

    @Test
    public void testLargeValuesAndWeights()
    {
        assertThat(assertions.query("SELECT map_keys(numeric_histogram(2, x, 1e290)) FROM (VALUES REAL '1e38', REAL '3e38', REAL '3.2e38') t(x)"))
                .matches("VALUES ARRAY[REAL '1e38', REAL '3.1e38']");
    }

    private Aggregator createAggregator(Step step)
    {
        return function.createAggregatorFactory(step, step.isInputRaw() ? ImmutableList.of(0, 1, 2) : ImmutableList.of(0), OptionalInt.empty())
                .createAggregator();
    }

    @Test
    public void testNull()
    {
        Aggregator aggregator = createAggregator(SINGLE);
        Block result = getFinalBlock(function.getFinalType(), aggregator);

        assertThat(result.getPositionCount()).isEqualTo(1);
        assertThat(result.isNull(0)).isTrue();
    }

    @Test
    public void testBadNumberOfBuckets()
    {
        Aggregator singleStep = createAggregator(SINGLE);
        assertThatThrownBy(() -> singleStep.processPage(makeInput(0)))
                .isInstanceOf(TrinoException.class)
                .hasMessage("numeric_histogram bucket count must be greater than one");
        getFinalBlock(function.getFinalType(), singleStep);
    }

    private static Map<Float, Float> extractSingleValue(Block block)
    {
        MapType mapType = mapType(REAL, REAL);
        return (Map<Float, Float>) mapType.getObjectValue(block, 0);
    }

    private static Page makeInput(int numberOfBuckets)
    {
        PageBuilder builder = new PageBuilder(ImmutableList.of(BIGINT, REAL, DOUBLE));

        for (int i = 0; i < 100; i++) {
            builder.declarePosition();

            BIGINT.writeLong(builder.getBlockBuilder(0), numberOfBuckets);
            REAL.writeLong(builder.getBlockBuilder(1), i); // value
            DOUBLE.writeDouble(builder.getBlockBuilder(2), 1); // weight
        }

        return builder.build();
    }
}
