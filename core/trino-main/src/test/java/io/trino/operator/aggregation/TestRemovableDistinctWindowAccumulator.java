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
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PagesIndex;
import io.trino.operator.window.AggregateWindowFunction;
import io.trino.operator.window.AggregationWindowFunctionSupplier;
import io.trino.operator.window.PagesWindowIndex;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AggregationImplementation;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static java.lang.Double.POSITIVE_INFINITY;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static org.assertj.core.api.Assertions.assertThat;

public class TestRemovableDistinctWindowAccumulator
{
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final FlatHashStrategyCompiler HASH_STRATEGY_COMPILER = new FlatHashStrategyCompiler(TYPE_OPERATORS, new NullSafeHashCompiler(TYPE_OPERATORS));

    @Test
    public void testChangingFrames()
    {
        // every value is in several rows of the partition, near each other and far apart
        List<Long> values = new ArrayList<>();
        for (long position = 0; position < 200; position++) {
            values.add(position % 7 == 3 ? null : (position * position) % 23);
        }

        List<Frame> frames = new ArrayList<>();
        // grow, then slide by one row and by several rows
        for (int row = 0; row < 200; row++) {
            frames.add(new Frame(max(0, row - 40), row));
        }
        for (int row = 0; row < 150; row += 9) {
            frames.add(new Frame(row, row + 49));
        }
        // shrink from both ends, jump back past the start, and leave the frame empty
        for (int row = 0; row < 50; row += 3) {
            frames.add(new Frame(100 + row, 199 - row));
        }
        frames.add(new Frame(10, 60));
        frames.add(new Frame(5, 55));
        frames.add(new Frame(-1, -1));
        frames.add(new Frame(20, 80));
        // EXCLUDE CURRENT ROW, then EXCLUDE GROUP and EXCLUDE TIES with five peers
        for (int row = 0; row < 200; row++) {
            frames.add(new Frame(max(0, row - 10), min(199, row + 10), row, row, -1));
        }
        for (int row = 0; row < 200; row++) {
            int peerGroupStart = row / 5 * 5;
            frames.add(new Frame(max(0, row - 10), min(199, row + 10), peerGroupStart, peerGroupStart + 4, -1));
            frames.add(new Frame(max(0, row - 10), min(199, row + 10), peerGroupStart, peerGroupStart + 4, row));
        }

        // only frames that jump start over, and all others slide
        assertThat(assertFrames(values, frames)).isLessThan(20);
    }

    @Test
    public void testSmallExcludedFramesReuseHash()
    {
        List<Long> values = LongStream.range(0, 100).boxed().toList();
        List<Frame> frames = new ArrayList<>();
        for (int row = 0; row < values.size(); row++) {
            frames.add(new Frame(max(0, row - 1), min(values.size() - 1, row + 1), row, row, -1));
        }
        assertThat(assertFrames(values, frames)).isEqualTo(assertFrames(values, frames.subList(0, 1)));
    }

    @Test
    public void testManyValuesLeaveFrame()
    {
        int rowCount = 25_000;
        List<Long> values = LongStream.range(0, rowCount).boxed().toList();

        List<Frame> frames = new ArrayList<>();
        for (int row = 0; row < rowCount; row++) {
            frames.add(new Frame(max(0, row - 99), row));
        }
        // the frame is rebuilt a few times, so that the values which left it do not pile up
        assertThat(assertFrames(values, frames)).isBetween(3, 10);

        // far fewer wide values may pile up
        Block wideValues = createStringsBlock(IntStream.range(0, 1000)
                .mapToObj(value -> "x".repeat(10_000) + value)
                .toList());
        List<Object> expectedCounts = LongStream.range(0, 1000)
                .mapToObj(row -> (Object) min(100, row + 1))
                .toList();
        assertThat(assertFrames("count", VARCHAR, wideValues, frames.subList(0, 1000), expectedCounts)).isBetween(3, 10);
    }

    @Test
    public void testManyValuesStayInFrame()
    {
        // more than a page of rows leaves the frame at once, but even more rows stay
        List<Long> values = LongStream.range(0, 25_000).boxed().toList();
        List<Frame> frames = ImmutableList.of(new Frame(0, 24_999), new Frame(12_000, 24_999), new Frame(12_001, 24_999));

        // sliding needs no accumulators beyond those of the first frame
        assertThat(assertFrames(values, frames)).isEqualTo(assertFrames(values, frames.subList(0, 1)));
    }

    @Test
    public void testAggregateCannotRemoveValue()
    {
        // infinity cannot be removed, and it leaves the frame together with a duplicate of a value that stays
        Block values = createDoublesBlock(POSITIVE_INFINITY, 1.0, 1.0, 2.0, 3.0, 4.0);
        List<Frame> frames = ImmutableList.of(new Frame(0, 4), new Frame(2, 4), new Frame(2, 5), new Frame(3, 5));
        List<Object> expectedSums = ImmutableList.of(POSITIVE_INFINITY, 6.0, 10.0, 9.0);

        // the frame without infinity is rebuilt, and slides again after that
        assertThat(assertFrames("sum", DOUBLE, values, frames, expectedSums))
                .isEqualTo(assertFrames("sum", DOUBLE, values, frames.subList(0, 1), expectedSums) + 1);
    }

    /**
     * Returns the number of accumulators that were needed for the frames.
     */
    private static int assertFrames(List<Long> values, List<Frame> frames)
    {
        Block bigints = createLongsBlock(values);
        Block varchars = createStringsBlock(values.stream()
                .map(value -> value == null ? null : "a value which is stored outside of the fixed size part of the hash ".repeat(2) + value)
                .toList());

        List<Object> expectedCounts = new ArrayList<>();
        List<Object> expectedSums = new ArrayList<>();
        for (Frame frame : frames) {
            List<Long> distinctValues = frame.positions()
                    .mapToObj(values::get)
                    .filter(Objects::nonNull)
                    .distinct()
                    .toList();
            expectedCounts.add((long) distinctValues.size());
            expectedSums.add(distinctValues.isEmpty() ? null : distinctValues.stream().mapToLong(Long::longValue).sum());
        }

        int accumulators = assertFrames("count", BIGINT, bigints, frames, expectedCounts);
        assertThat(assertFrames("sum", BIGINT, bigints, frames, expectedSums)).isEqualTo(accumulators);
        assertThat(assertFrames("count", VARCHAR, varchars, frames, expectedCounts)).isEqualTo(accumulators);
        return accumulators;
    }

    private static int assertFrames(String functionName, Type type, Block block, List<Frame> frames, List<Object> expected)
    {
        ResolvedFunction function = FUNCTION_RESOLUTION.resolveFunction(functionName, fromTypes(type));
        AggregationImplementation implementation = FUNCTION_RESOLUTION.getPlannerContext().getFunctionManager().getAggregationImplementation(function);
        AggregationWindowFunctionSupplier aggregation = new AggregationWindowFunctionSupplier(function.signature(), implementation, function.functionNullability());

        Type outputType = function.signature().getReturnType();
        AtomicInteger accumulators = new AtomicInteger();
        AggregateWindowFunction windowFunction = new AggregateWindowFunction(
                () -> {
                    accumulators.incrementAndGet();
                    return new RemovableDistinctWindowAccumulator(
                            aggregation.createWindowAccumulator(ImmutableList.of()),
                            ImmutableList.of(type),
                            HASH_STRATEGY_COMPILER,
                            TEST_SESSION);
                },
                true,
                outputType);

        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(ImmutableList.of(type), block.getPositionCount());
        pagesIndex.addPage(new Page(block));
        windowFunction.reset(new PagesWindowIndex(pagesIndex, 0, block.getPositionCount()));

        BlockBuilder output = outputType.createBlockBuilder(null, frames.size());
        for (Frame frame : frames) {
            windowFunction.processRow(output, 0, 0, frame.start(), frame.end(), frame.excludedStart(), frame.excludedEnd(), frame.keptRow());
        }

        Block result = output.build();
        for (int i = 0; i < frames.size(); i++) {
            assertThat(outputType.getObjectValue(result, i))
                    .describedAs("%s(DISTINCT %s) over %s", functionName, type, frames.get(i))
                    .isEqualTo(expected.get(i));
        }
        return accumulators.get();
    }

    private record Frame(int start, int end, int excludedStart, int excludedEnd, int keptRow)
    {
        public Frame(int start, int end)
        {
            this(start, end, 0, -1, -1);
        }

        public IntStream positions()
        {
            if (start < 0) {
                return IntStream.empty();
            }
            return IntStream.rangeClosed(start, end)
                    .filter(position -> position < excludedStart || position > excludedEnd || position == keptRow);
        }
    }
}
