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
import io.trino.operator.aggregation.DoubleHistogramAggregation.State;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.function.GroupedAccumulatorState;
import io.trino.spi.type.MapType;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.query.QueryAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.Map;
import java.util.OptionalInt;

import static io.trino.block.BlockAssertions.createDoubleSequenceBlock;
import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createRepeatedValuesBlock;
import static io.trino.operator.aggregation.AggregationTestUtils.assertAggregation;
import static io.trino.operator.aggregation.AggregationTestUtils.assertAggregationFails;
import static io.trino.operator.aggregation.AggregationTestUtils.getFinalBlock;
import static io.trino.operator.aggregation.AggregationTestUtils.getIntermediateBlock;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.util.StructuralTestUtil.mapType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestDoubleHistogramAggregation
{
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();

    private final TestingAggregationFunction function;
    private final Type intermediateType;
    private final Type finalType;
    private final Page input;
    private final QueryAssertions assertions = new QueryAssertions();

    public TestDoubleHistogramAggregation()
    {
        function = FUNCTION_RESOLUTION.getAggregateFunction("numeric_histogram", fromTypes(BIGINT, DOUBLE, DOUBLE));
        intermediateType = function.getIntermediateType();
        finalType = function.getFinalType();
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
        Aggregator singleStep = getAggregator(SINGLE);
        singleStep.processPage(input);
        Block expected = getFinalBlock(finalType, singleStep);

        Aggregator partialStep = getAggregator(PARTIAL);
        partialStep.processPage(input);
        Block partialBlock = getIntermediateBlock(intermediateType, partialStep);

        Aggregator finalStep = getAggregator(FINAL);
        finalStep.processPage(new Page(partialBlock));
        Block actual = getFinalBlock(finalType, finalStep);

        assertThat(extractSingleValue(actual)).isEqualTo(extractSingleValue(expected));
    }

    @Test
    public void testMerge()
    {
        Aggregator singleStep = getAggregator(SINGLE);
        singleStep.processPage(input);
        Block singleStepResult = getFinalBlock(finalType, singleStep);

        Aggregator partialStep = getAggregator(PARTIAL);
        partialStep.processPage(input);
        Block intermediate = getIntermediateBlock(intermediateType, partialStep);

        Aggregator finalStep = getAggregator(FINAL);

        finalStep.processPage(new Page(intermediate));
        finalStep.processPage(new Page(intermediate));
        Block actual = getFinalBlock(finalType, finalStep);

        Map<Double, Double> expected = Maps.transformValues(extractSingleValue(singleStepResult), value -> value * 2);

        assertThat(extractSingleValue(actual)).isEqualTo(expected);
    }

    @Test
    public void testNull()
    {
        Aggregator aggregator = getAggregator(SINGLE);
        Block result = getFinalBlock(finalType, aggregator);

        assertThat(result.getPositionCount() == 1).isTrue();
        assertThat(result.isNull(0)).isTrue();
    }

    @Test
    public void testBadNumberOfBuckets()
    {
        Aggregator singleStep = getAggregator(SINGLE);
        assertThatThrownBy(() -> singleStep.processPage(makeInput(0)))
                .isInstanceOf(TrinoException.class)
                .hasMessage("numeric_histogram bucket count must be greater than one");
        getFinalBlock(finalType, singleStep);
    }

    @Test
    public void testTooLargeBucketCount()
    {
        for (long buckets : new long[] {Integer.MAX_VALUE + 1L, (1L << Integer.SIZE) + 3, Long.MAX_VALUE}) {
            String expectedMessage = "numeric_histogram bucket count must be less than or equal to 2147483647; found " + buckets;
            assertAggregationFails(FUNCTION_RESOLUTION, "numeric_histogram", fromTypes(BIGINT, DOUBLE), createLongsBlock(buckets), createDoublesBlock(1.0))
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                    .hasMessage(expectedMessage);
            assertAggregationFails(FUNCTION_RESOLUTION, "numeric_histogram", fromTypes(BIGINT, DOUBLE, DOUBLE), createLongsBlock(buckets), createDoublesBlock(1.0), createDoublesBlock(2.0))
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                    .hasMessage(expectedMessage);
        }
    }

    @Test
    public void testLargestBucketCount()
    {
        Block buckets = createRepeatedValuesBlock(Integer.MAX_VALUE, 4);
        Block values = createDoublesBlock(1.0, 1.0, 2.0, 4.0);
        assertAggregation(FUNCTION_RESOLUTION, "numeric_histogram", fromTypes(BIGINT, DOUBLE), ImmutableMap.of(1.0, 2.0, 2.0, 1.0, 4.0, 1.0), buckets, values);
        assertAggregation(FUNCTION_RESOLUTION, "numeric_histogram", fromTypes(BIGINT, DOUBLE, DOUBLE), ImmutableMap.of(1.0, 4.0, 2.0, 2.0, 4.0, 2.0), buckets, values, createRepeatedValuesBlock(2.0, 4));
    }

    @Test
    public void testLargeBucketCountInQuery()
    {
        assertThat(assertions.query("SELECT numeric_histogram(2147483647, x) FROM (VALUES 1e0, 1e0, 2e0) t(x)"))
                .matches("VALUES MAP(ARRAY[1e0, 2e0], ARRAY[2e0, 1e0])");
        assertThat(assertions.query("SELECT numeric_histogram(1000000000, x) FROM (VALUES 1e0, 1e0, 2e0) t(x)"))
                .matches("VALUES MAP(ARRAY[1e0, 2e0], ARRAY[2e0, 1e0])");
        assertThat(assertions.query("SELECT numeric_histogram(2147483648, x) FROM (VALUES 1e0, 1e0, 2e0) t(x)"))
                .failure()
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("numeric_histogram bucket count must be less than or equal to 2147483647; found 2147483648");
    }

    @Test
    public void testManyDistinctValues()
    {
        int count = 10_000;
        ImmutableMap.Builder<Double, Double> expected = ImmutableMap.builder();
        for (int i = 0; i < count; i++) {
            expected.put((double) i, 1.0);
        }
        assertAggregation(FUNCTION_RESOLUTION, "numeric_histogram", fromTypes(BIGINT, DOUBLE), expected.buildOrThrow(), createRepeatedValuesBlock(count, count), createDoubleSequenceBlock(0, count));
    }

    @Test
    public void testGroupedStateMemoryAccounting()
    {
        NumericHistogramStateFactory stateFactory = new NumericHistogramStateFactory();
        State state = stateFactory.createGroupedState();
        long emptyStateSize = state.getEstimatedSize();

        ((GroupedAccumulatorState) state).setGroupId(0);
        for (int i = 0; i < 10_000; i++) {
            DoubleHistogramAggregation.add(state, 20_000, i);
        }
        NumericHistogram first = state.get();
        assertThat(first.estimatedInMemorySize()).isGreaterThan(10_000 * 2 * Double.BYTES);
        assertThat(state.getEstimatedSize()).isEqualTo(emptyStateSize + first.estimatedInMemorySize());

        ((GroupedAccumulatorState) state).setGroupId(1);
        DoubleHistogramAggregation.add(state, 20_000, 1);
        State other = stateFactory.createSingleState();
        for (int i = 0; i < 5_000; i++) {
            DoubleHistogramAggregation.add(other, 20_000, i);
        }
        DoubleHistogramAggregation.merge(state, other);
        NumericHistogram second = state.get();
        assertThat(second.estimatedInMemorySize()).isGreaterThan(5_000 * 2 * Double.BYTES);
        assertThat(state.getEstimatedSize()).isEqualTo(emptyStateSize + first.estimatedInMemorySize() + second.estimatedInMemorySize());
    }

    @Test
    public void testLargeWeights()
    {
        assertThat(assertions.query("SELECT numeric_histogram(2, x, 1e200) FROM (VALUES 1e0, 2e0, 4e0) t(x)"))
                .matches("VALUES MAP(ARRAY[1.5e0, 4e0], ARRAY[2e200, 1e200])");
        assertThat(assertions.query("SELECT numeric_histogram(2, x, w) FROM (VALUES (1e0, 1e0), (5e0, 1e200), (6e0, 1e0)) t(x, w)"))
                .matches("VALUES MAP(ARRAY[1e0, 5e0], ARRAY[1e0, 1e200])");
    }

    @Test
    public void testSmallWeights()
    {
        assertThat(assertions.query("SELECT numeric_histogram(2, x, 1e-200) FROM (VALUES 1e0, 2e0, 4e0) t(x)"))
                .matches("VALUES MAP(ARRAY[1.5e0, 4e0], ARRAY[2e-200, 1e-200])");
    }

    @Test
    public void testWeightsOfDifferentMagnitudes()
    {
        assertThat(assertions.query("SELECT numeric_histogram(2, x, w) FROM (VALUES (1e0, 1e150), (5e0, 1e-200), (6e0, 1e-200)) t(x, w)"))
                .matches("VALUES MAP(ARRAY[1e0, 5.5e0], ARRAY[1e150, 2e-200])");
        assertThat(assertions.query("SELECT numeric_histogram(2, x, w) FROM (VALUES (1e0, 1e-150), (5e0, 1e-180), (6e0, 1e-180)) t(x, w)"))
                .matches("VALUES MAP(ARRAY[1e0, 5.5e0], ARRAY[1e-150, 2e-180])");
        assertThat(assertions.query("SELECT numeric_histogram(2, x, w) FROM (VALUES (1e0, 1e100), (2e0, 2.6e-224), (3.6e0, 2.6e-224)) t(x, w)"))
                .matches("VALUES MAP(ARRAY[1e0, 3.6e0], ARRAY[1e100, 2.6e-224])");
        assertThat(assertions.query("SELECT numeric_histogram(2, x, w) FROM (VALUES (1e0, 1e-150), (2e0, 3.5e-174), (3.55e0, 3.5e-174)) t(x, w)"))
                .matches("VALUES MAP(ARRAY[1e0, 3.55e0], ARRAY[1e-150, 3.5e-174])");
    }

    @Test
    public void testLargeValues()
    {
        assertThat(assertions.query("SELECT numeric_histogram(2, x) FROM (VALUES 1e308, 1.6e308, 1.7e308) t(x)"))
                .matches("VALUES MAP(ARRAY[1e308, 1.65e308], ARRAY[1e0, 2e0])");
        assertThat(assertions.query("SELECT numeric_histogram(2, x) FROM (VALUES -1.7e308, 1.6e308, 1.7e308) t(x)"))
                .matches("VALUES MAP(ARRAY[-1.7e308, 1.65e308], ARRAY[1e0, 2e0])");
        assertThat(assertions.query("SELECT numeric_histogram(2, x, 1e200) FROM (VALUES 1e200, 2e200, 4e200) t(x)"))
                .matches("VALUES MAP(ARRAY[1.5e200, 4e200], ARRAY[2e200, 1e200])");
        assertThat(assertions.query("SELECT numeric_histogram(2, x, w) = MAP(ARRAY[0e0, 1.7976931348623157e308], ARRAY[1e0, 1e0]) FROM (VALUES (0e0, 1e0), (1.1e308, 1e-16), (1.7976931348623157e308, 1e0)) t(x, w)"))
                .matches("VALUES true");
    }

    @Test
    public void testMergedWeightOutOfRange()
    {
        assertThat(assertions.query("SELECT numeric_histogram(2, x, 1e308) FROM (VALUES 1e0, 2e0, 4e0) t(x)"))
                .failure()
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage("numeric_histogram bucket weight is out of range");
    }

    @Test
    public void testWeightOfEqualValuesOutOfRange()
    {
        assertThat(assertions.query("SELECT numeric_histogram(2, x, w) FROM (VALUES (1e0, 1e308), (1e0, 1e308), (2e0, 1e0), (4e0, 1e0)) t(x, w)"))
                .failure()
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage("numeric_histogram bucket weight is out of range");
        assertThat(assertions.query("SELECT numeric_histogram(2, x, 1e308) FROM (VALUES 1e0, 1e0, 2e0, 2e0, 3e0) t(x)"))
                .failure()
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage("numeric_histogram bucket weight is out of range");
    }

    private Aggregator getAggregator(Step step)
    {
        return function.createAggregatorFactory(step, step.isInputRaw() ? ImmutableList.of(0, 1, 2) : ImmutableList.of(0), OptionalInt.empty())
                .createAggregator();
    }

    private static Map<Double, Double> extractSingleValue(Block block)
    {
        MapType mapType = mapType(DOUBLE, DOUBLE);
        return (Map<Double, Double>) mapType.getObjectValue(block, 0);
    }

    private static Page makeInput(int numberOfBuckets)
    {
        PageBuilder builder = new PageBuilder(ImmutableList.of(BIGINT, DOUBLE, DOUBLE));

        for (int i = 0; i < 100; i++) {
            builder.declarePosition();

            BIGINT.writeLong(builder.getBlockBuilder(0), numberOfBuckets);
            DOUBLE.writeDouble(builder.getBlockBuilder(1), i); // value
            DOUBLE.writeDouble(builder.getBlockBuilder(2), 1); // weight
        }

        return builder.build();
    }
}
