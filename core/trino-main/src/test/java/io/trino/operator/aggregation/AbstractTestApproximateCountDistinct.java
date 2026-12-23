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
import io.airlift.slice.Slice;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.Type;
import org.apache.commons.math3.stat.descriptive.DescriptiveStatistics;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.block.BlockAssertions.createDoubleRepeatBlock;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;

public abstract class AbstractTestApproximateCountDistinct
{
    protected abstract Type getValueType();

    protected abstract Object randomValue();

    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();
    private static final Map<Type, TestingAggregationFunction> AGGREGATION_FUNCTIONS = new ConcurrentHashMap<>();

    protected int getUniqueValuesCount()
    {
        return 20000;
    }

    @Test
    public void testNoPositions()
    {
        assertCount(ImmutableList.of(), 0.0230, 0);
        assertCount(ImmutableList.of(), 0.0115, 0);
    }

    @Test
    public void testSinglePosition()
    {
        assertCount(ImmutableList.of(randomValue()), 0.0230, 1);
        assertCount(ImmutableList.of(randomValue()), 0.0115, 1);
    }

    @Test
    public void testAllPositionsNull()
    {
        assertCount(nCopies(100, null), 0.0230, 0);
        assertCount(nCopies(100, null), 0.0115, 0);
    }

    @Test
    public void testMixedNullsAndNonNulls()
    {
        testMixedNullsAndNonNulls(0.0230);
        testMixedNullsAndNonNulls(0.0115);
    }

    private void testMixedNullsAndNonNulls(double maxStandardError)
    {
        int uniques = getUniqueValuesCount();
        List<Object> baseline = createRandomSample(uniques, (int) (uniques * 1.5));

        // Randomly insert nulls
        // We need to retain the preexisting order to ensure that the HLL can generate the same estimates.
        Iterator<Object> iterator = baseline.iterator();
        List<Object> mixed = new ArrayList<>();
        while (iterator.hasNext()) {
            mixed.add(ThreadLocalRandom.current().nextBoolean() ? null : iterator.next());
        }

        assertCount(mixed, maxStandardError, estimateGroupByCount(baseline, maxStandardError));
    }

    @Test
    public void testMultiplePositions()
    {
        testMultiplePositions(0.0230);
        testMultiplePositions(0.0115);
    }

    private void testMultiplePositions(double maxStandardError)
    {
        DescriptiveStatistics stats = new DescriptiveStatistics();

        for (int i = 0; i < 500; ++i) {
            int uniques = ThreadLocalRandom.current().nextInt(getUniqueValuesCount()) + 1;

            List<Object> values = createRandomSample(uniques, (int) (uniques * 1.5));

            long actual = estimateGroupByCount(values, maxStandardError);
            double error = (actual - uniques) * 1.0 / uniques;

            stats.addValue(error);
        }

        assertThat(stats.getMean()).isLessThan(1.0e-2);
        assertThat(stats.getStandardDeviation()).isLessThan(1.0e-2 + maxStandardError);
    }

    @Test
    public void testMultiplePositionsPartial()
    {
        testMultiplePositionsPartial(0.0230);
        testMultiplePositionsPartial(0.0115);
    }

    private void testMultiplePositionsPartial(double maxStandardError)
    {
        for (int i = 0; i < 100; ++i) {
            int uniques = ThreadLocalRandom.current().nextInt(getUniqueValuesCount()) + 1;
            List<Object> values = createRandomSample(uniques, (int) (uniques * 1.5));
            Page page = createPage(values, maxStandardError);
            assertThat(estimateCountPartial(page)).isEqualTo(estimateGroupByCount(page));
        }
    }

    protected void assertCount(List<?> values, double maxStandardError, long expectedCount)
    {
        Page page = createPage(values, maxStandardError);
        if (!values.isEmpty()) {
            assertThat(estimateGroupByCount(page)).isEqualTo(expectedCount);
        }
        assertThat(estimateCount(page)).isEqualTo(expectedCount);
        assertThat(estimateCountPartial(page)).isEqualTo(expectedCount);
    }

    private long estimateGroupByCount(List<?> values, double maxStandardError)
    {
        return estimateGroupByCount(createPage(values, maxStandardError));
    }

    private long estimateGroupByCount(Page page)
    {
        Object result = AggregationTestUtils.groupedAggregation(getAggregationFunction(), page);
        return (long) result;
    }

    private long estimateCount(Page page)
    {
        Object result = AggregationTestUtils.aggregation(getAggregationFunction(), page);
        return (long) result;
    }

    private long estimateCountPartial(Page page)
    {
        Object result = AggregationTestUtils.partialAggregation(getAggregationFunction(), page);
        return (long) result;
    }

    private TestingAggregationFunction getAggregationFunction()
    {
        return AGGREGATION_FUNCTIONS.computeIfAbsent(
                getValueType(),
                type -> FUNCTION_RESOLUTION.getAggregateFunction("approx_distinct", fromTypes(type, DOUBLE)));
    }

    private Page createPage(List<?> values, double maxStandardError)
    {
        if (values.isEmpty()) {
            return new Page(0);
        }
        return new Page(
                values.size(),
                createBlock(getValueType(), values),
                createDoubleRepeatBlock(maxStandardError, values.size()));
    }

    /**
     * Produce a block with the given values in the last field.
     */
    private static Block createBlock(Type type, List<?> values)
    {
        BlockBuilder blockBuilder = type.createBlockBuilder(null, values.size());

        for (Object value : values) {
            Class<?> javaType = type.getJavaType();
            if (value == null) {
                blockBuilder.appendNull();
            }
            else if (javaType == boolean.class) {
                type.writeBoolean(blockBuilder, (Boolean) value);
            }
            else if (javaType == long.class) {
                type.writeLong(blockBuilder, (Long) value);
            }
            else if (javaType == double.class) {
                type.writeDouble(blockBuilder, (Double) value);
            }
            else if (javaType == Slice.class) {
                Slice slice = (Slice) value;
                type.writeSlice(blockBuilder, slice, 0, slice.length());
            }
            else {
                type.writeObject(blockBuilder, value);
            }
        }

        return blockBuilder.build();
    }

    private List<Object> createRandomSample(int uniques, int total)
    {
        checkArgument(uniques <= total, "uniques (%s) must be <= total (%s)", uniques, total);

        List<Object> result = new ArrayList<>(total);
        result.addAll(makeRandomSet(uniques));

        Random random = ThreadLocalRandom.current();
        while (result.size() < total) {
            int index = random.nextInt(result.size());
            result.add(result.get(index));
        }

        return result;
    }

    private Set<Object> makeRandomSet(int count)
    {
        Set<Object> result = new HashSet<>();
        while (result.size() < count) {
            result.add(randomValue());
        }

        return result;
    }
}
