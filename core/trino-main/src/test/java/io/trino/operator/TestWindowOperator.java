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
package io.trino.operator;

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ListMultimap;
import com.google.common.primitives.Ints;
import com.google.common.primitives.Longs;
import io.airlift.units.DataSize;
import io.trino.ExceededMemoryLimitException;
import io.trino.RowPagesBuilder;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.WindowOperator.WindowOperatorFactory;
import io.trino.operator.window.FirstValueFunction;
import io.trino.operator.window.FrameInfo;
import io.trino.operator.window.LagFunction;
import io.trino.operator.window.LastValueFunction;
import io.trino.operator.window.LeadFunction;
import io.trino.operator.window.NthValueFunction;
import io.trino.operator.window.RankFunction;
import io.trino.operator.window.ReflectionWindowFunctionSupplier;
import io.trino.operator.window.RegularPartitionerSupplier;
import io.trino.operator.window.RowNumberFunction;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.function.RankingWindowFunction;
import io.trino.spi.function.WindowFunction;
import io.trino.spi.function.WindowFunctionSupplier;
import io.trino.spi.metrics.Metric;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.SpillerFactory;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.gen.lambda.UnaryFunctionInterface;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.MaterializedResult;
import io.trino.testing.TestingTaskContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.ExceededMemoryLimitException.exceededLocalUserMemoryLimit;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createDoubleSequenceBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createRepeatedValuesBlock;
import static io.trino.block.BlockAssertions.createStringSequenceBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.operator.OperatorAssertion.assertOperatorEquals;
import static io.trino.operator.OperatorAssertion.assertOperatorEqualsIgnoreOrder;
import static io.trino.operator.OperatorAssertion.finishOperator;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.OperatorAssertion.toPages;
import static io.trino.operator.OperatorAssertion.toPagesPartial;
import static io.trino.operator.PositionSearcher.findEndPosition;
import static io.trino.operator.WindowFunctionDefinition.window;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.plan.FrameBoundType.CURRENT_ROW;
import static io.trino.sql.planner.plan.FrameBoundType.PRECEDING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_PRECEDING;
import static io.trino.sql.planner.plan.FrameExclusion.NO_OTHERS;
import static io.trino.sql.planner.plan.WindowFrameType.RANGE;
import static io.trino.sql.planner.plan.WindowFrameType.ROWS;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static io.trino.type.IpAddressType.IPADDRESS;
import static java.lang.Math.min;
import static java.lang.String.format;
import static java.util.Arrays.fill;
import static java.util.Collections.emptyIterator;
import static java.util.Collections.nCopies;
import static java.util.Collections.shuffle;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestWindowOperator
{
    private static final TypeOperators TYPE_OPERATORS_CACHE = new TypeOperators();
    private static final FlatSortCodecCompiler FLAT_SORT_CODEC_COMPILER = new FlatSortCodecCompiler(TYPE_OPERATORS_CACHE);
    private static final FrameInfo UNBOUNDED_FRAME = new FrameInfo(RANGE, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), UNBOUNDED_FOLLOWING, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), NO_OTHERS);

    private static final int SINGLE_PARTITION_ROWS = 100_000;
    private static final int WIDE_VALUE_SIZE = 100_000;

    public static final List<WindowFunctionDefinition> ROW_NUMBER = ImmutableList.of(
            window(new ReflectionWindowFunctionSupplier(0, RowNumberFunction.class), BIGINT, UNBOUNDED_FRAME, false, ImmutableList.of()));

    public static final List<WindowFunctionDefinition> RANK = ImmutableList.of(
            window(new ReflectionWindowFunctionSupplier(0, RankFunction.class), BIGINT, UNBOUNDED_FRAME, false, ImmutableList.of()));

    private static final List<WindowFunctionDefinition> FIRST_VALUE = ImmutableList.of(
            window(new ReflectionWindowFunctionSupplier(1, FirstValueFunction.class), VARCHAR, UNBOUNDED_FRAME, false, ImmutableList.of(), 1));

    private static final List<WindowFunctionDefinition> LAST_VALUE = ImmutableList.of(
            window(new ReflectionWindowFunctionSupplier(1, LastValueFunction.class), VARCHAR, UNBOUNDED_FRAME, false, ImmutableList.of(), 1));

    private static final List<WindowFunctionDefinition> NTH_VALUE = ImmutableList.of(
            window(new ReflectionWindowFunctionSupplier(2, NthValueFunction.class), VARCHAR, UNBOUNDED_FRAME, false, ImmutableList.of(), 1, 3));

    private static final List<WindowFunctionDefinition> LAG = ImmutableList.of(
            window(new ReflectionWindowFunctionSupplier(3, LagFunction.class), VARCHAR, UNBOUNDED_FRAME, false, ImmutableList.of(), 1, 3, 4));

    private static final List<WindowFunctionDefinition> LEAD = ImmutableList.of(
            window(new ReflectionWindowFunctionSupplier(3, LeadFunction.class), VARCHAR, UNBOUNDED_FRAME, false, ImmutableList.of(), 1, 3, 4));

    private static final List<WindowFunctionDefinition> FIRST_AND_LAST_BIGINT_VALUE = ImmutableList.of(
            window(new ReflectionWindowFunctionSupplier(1, FirstValueFunction.class), BIGINT, UNBOUNDED_FRAME, false, ImmutableList.of(), 1),
            window(new ReflectionWindowFunctionSupplier(1, LastValueFunction.class), BIGINT, UNBOUNDED_FRAME, false, ImmutableList.of(), 1));

    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
    private final ScheduledExecutorService scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));

    @AfterAll
    public void tearDown()
    {
        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testMultipleOutputPages(boolean flatSortBufferEnabled)
    {
        testMultipleOutputPages(false, false, 0, flatSortBufferEnabled);
        testMultipleOutputPages(true, false, 8, flatSortBufferEnabled);
        testMultipleOutputPages(true, true, 8, flatSortBufferEnabled);
        testMultipleOutputPages(true, false, 0, flatSortBufferEnabled);
        testMultipleOutputPages(true, true, 0, flatSortBufferEnabled);
    }

    private void testMultipleOutputPages(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimit, boolean flatSortBufferEnabled)
    {
        DummySpillerFactory spillerFactory = new DummySpillerFactory();

        // make operator produce multiple pages during finish phase
        int numberOfRows = 80_000;
        List<Page> input = rowPagesBuilder(BIGINT, DOUBLE, BIGINT)
                .addBlocksPage(
                        createLongSequenceBlock(0, numberOfRows),
                        createDoubleSequenceBlock(0, numberOfRows),
                        createRepeatedValuesBlock(1L, numberOfRows))
                .build();

        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(BIGINT, DOUBLE, BIGINT),
                Ints.asList(1, 0),
                ROW_NUMBER,
                Ints.asList(2),
                Ints.asList(0),
                ImmutableList.copyOf(new SortOrder[] {SortOrder.DESC_NULLS_FIRST}),
                spillerFactory,
                spillEnabled,
                flatSortBufferEnabled);
        assertSortPath(operatorFactory, flatSortBufferEnabled);

        DriverContext driverContext = createDriverContext(memoryLimit);
        MaterializedResult.Builder expectedBuilder = resultBuilder(DOUBLE, BIGINT, BIGINT);
        for (int i = 0; i < numberOfRows; ++i) {
            expectedBuilder.row((double) numberOfRows - i - 1, (long) numberOfRows - i - 1, (long) i + 1);
        }
        MaterializedResult expected = expectedBuilder.build();

        List<Page> pages = toPages(operatorFactory, driverContext, input, revokeMemoryWhenAddingPages);
        assertThat(pages).as("Expected more than one output page").hasSizeGreaterThan(1);

        MaterializedResult actual = toMaterializedResult(expected.getTypes(), pages);
        assertThat(actual.getMaterializedRows()).isEqualTo(expected.getMaterializedRows());

        assertThat(spillEnabled == (spillerFactory.getSpillsCount() > 0))
                .describedAs(format("Spill state mismatch. Expected spill: %s, spill count: %s", spillEnabled, spillerFactory.getSpillsCount()))
                .isTrue();
    }

    @Test
    public void testPageSizeWithWideRowsAfterNarrowRows()
    {
        // 200 narrow values followed by 40 wide values
        Block narrowValues = createStringSequenceBlock(0, 200);
        Block wideValue = createStringsBlock("w".repeat(WIDE_VALUE_SIZE));
        int[] ids = IntStream.range(0, 240)
                .map(row -> min(row, 200))
                .toArray();
        BlockBuilder dictionaryBuilder = VARCHAR.createBlockBuilder(null, 201);
        dictionaryBuilder.appendBlockRange(narrowValues, 0, 200);
        dictionaryBuilder.appendBlockRange(wideValue, 0, 1);
        Block dictionary = dictionaryBuilder.build();
        Block dictionaryValues = DictionaryBlock.create(240, dictionary, ids);
        Block values = dictionary.copyPositions(ids, 0, 240);

        // the page is filled by the sum of the columns
        assertPageSizeWithWideRowsAfterNarrowRows(VARCHAR, Ints.asList(2, 1, 1), ROW_NUMBER, values);
        assertPageSizeWithWideRowsAfterNarrowRows(VARCHAR, Ints.asList(2, 1, 1), ROW_NUMBER, dictionaryValues);
        assertPageSizeWithWideRowsAfterNarrowRows(VARCHAR, Ints.asList(2, 1, 1), ROW_NUMBER, narrowValues, RunLengthEncodedBlock.create(wideValue, 40));

        // each array has one element from the dictionary, which only knows the average size of its values
        Block arrays = ArrayBlock.fromElementBlock(240, Optional.empty(), IntStream.rangeClosed(0, 240).toArray(), dictionaryValues);
        assertPageSizeWithWideRowsAfterNarrowRows(new ArrayType(VARCHAR), Ints.asList(2, 1, 1), ROW_NUMBER, arrays);

        // the function result is wide
        assertPageSizeWithWideRowsAfterNarrowRows(VARCHAR, Ints.asList(2), FIRST_VALUE, values);
    }

    private void assertPageSizeWithWideRowsAfterNarrowRows(Type valueType, List<Integer> outputChannels, List<WindowFunctionDefinition> functions, Block... valueBlocks)
    {
        // partition key for first_value, which separates the narrow and wide values
        ImmutableList.Builder<Page> input = ImmutableList.builder();
        int inputRows = 0;
        for (Block values : valueBlocks) {
            int firstRow = inputRows;
            int[] partitions = IntStream.range(0, values.getPositionCount())
                    .map(position -> firstRow + position < 200 ? 0 : 1)
                    .toArray();
            input.add(new Page(createLongsBlock(partitions), values, createLongSequenceBlock(firstRow, firstRow + values.getPositionCount())));
            inputRows += values.getPositionCount();
        }

        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(BIGINT, valueType, BIGINT),
                outputChannels,
                functions,
                functions == FIRST_VALUE ? Ints.asList(0) : Ints.asList(),
                Ints.asList(2),
                ImmutableList.of(SortOrder.ASC_NULLS_LAST),
                new DummySpillerFactory(),
                false,
                true);

        int row = 0;
        for (Page page : toPages(operatorFactory, createDriverContext(), input.build(), false)) {
            // the row that fills the page can have two wide values
            assertThat(page.getSizeInBytes()).isLessThan(DEFAULT_MAX_PAGE_SIZE_IN_BYTES + 2 * WIDE_VALUE_SIZE + 10_000);
            for (int position = 0; position < page.getPositionCount(); position++) {
                assertThat(BIGINT.getLong(page.getBlock(0), position)).isEqualTo(row);
                assertThat(page.getBlock(1).getRegionSizeInBytes(position, 1) > WIDE_VALUE_SIZE).isEqualTo(row >= 200);
                row++;
            }
        }
        assertThat(row).isEqualTo(inputRows);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRowNumber(boolean flatSortBufferEnabled)
    {
        testRowNumber(false, false, 0, flatSortBufferEnabled);
        testRowNumber(true, false, 8, flatSortBufferEnabled);
        testRowNumber(true, true, 8, flatSortBufferEnabled);
        testRowNumber(true, false, 0, flatSortBufferEnabled);
        testRowNumber(true, true, 0, flatSortBufferEnabled);
    }

    private void testRowNumber(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimit, boolean flatSortBufferEnabled)
    {
        List<Page> input = rowPagesBuilder(BIGINT, DOUBLE)
                .row(2L, 0.3)
                .row(4L, 0.2)
                .row(6L, 0.1)
                .pageBreak()
                .row(-1L, -0.1)
                .row(5L, 0.4)
                .build();

        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(BIGINT, DOUBLE),
                Ints.asList(1, 0),
                ROW_NUMBER,
                Ints.asList(),
                Ints.asList(0),
                ImmutableList.copyOf(new SortOrder[] {SortOrder.ASC_NULLS_LAST}),
                new DummySpillerFactory(),
                spillEnabled,
                flatSortBufferEnabled);
        // without spill, a window without partition channels does not hold its only partition twice
        assertSortPath(operatorFactory, flatSortBufferEnabled && spillEnabled);

        DriverContext driverContext = createDriverContext(memoryLimit);
        MaterializedResult expected = resultBuilder(DOUBLE, BIGINT, BIGINT)
                .row(-0.1, -1L, 1L)
                .row(0.3, 2L, 2L)
                .row(0.2, 4L, 3L)
                .row(0.4, 5L, 4L)
                .row(0.1, 6L, 5L)
                .build();

        assertOperatorEquals(operatorFactory, driverContext, input, expected, revokeMemoryWhenAddingPages);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRowNumberPartition(boolean flatSortBufferEnabled)
    {
        testRowNumberPartition(false, false, 0, flatSortBufferEnabled);
        testRowNumberPartition(true, false, 8, flatSortBufferEnabled);
        testRowNumberPartition(true, true, 8, flatSortBufferEnabled);
        testRowNumberPartition(true, false, 0, flatSortBufferEnabled);
        testRowNumberPartition(true, true, 0, flatSortBufferEnabled);
    }

    private void testRowNumberPartition(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimit, boolean flatSortBufferEnabled)
    {
        List<Page> input = rowPagesBuilder(VARCHAR, BIGINT, DOUBLE, BOOLEAN)
                .row("b", -1L, -0.1, true)
                .row("a", 2L, 0.3, false)
                .row("a", 4L, 0.2, true)
                .pageBreak()
                .row("b", 5L, 0.4, false)
                .row("a", 6L, 0.1, true)
                .build();

        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(VARCHAR, BIGINT, DOUBLE, BOOLEAN),
                Ints.asList(0, 1, 2, 3),
                ROW_NUMBER,
                Ints.asList(0),
                Ints.asList(1),
                ImmutableList.copyOf(new SortOrder[] {SortOrder.ASC_NULLS_LAST}),
                new DummySpillerFactory(),
                spillEnabled,
                flatSortBufferEnabled);
        assertSortPath(operatorFactory, flatSortBufferEnabled);

        DriverContext driverContext = createDriverContext(memoryLimit);
        MaterializedResult expected = resultBuilder(VARCHAR, BIGINT, DOUBLE, BOOLEAN, BIGINT)
                .row("a", 2L, 0.3, false, 1L)
                .row("a", 4L, 0.2, true, 2L)
                .row("a", 6L, 0.1, true, 3L)
                .row("b", -1L, -0.1, true, 1L)
                .row("b", 5L, 0.4, false, 2L)
                .build();

        assertOperatorEquals(operatorFactory, driverContext, input, expected, revokeMemoryWhenAddingPages);
    }

    @Test
    public void testRowNumberArbitrary()
    {
        List<Page> input = rowPagesBuilder(BIGINT)
                .row(1L)
                .row(3L)
                .row(5L)
                .row(7L)
                .pageBreak()
                .row(2L)
                .row(4L)
                .row(6L)
                .row(8L)
                .build();

        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(BIGINT),
                Ints.asList(0),
                ROW_NUMBER,
                Ints.asList(),
                Ints.asList(),
                ImmutableList.copyOf(new SortOrder[] {}),
                new DummySpillerFactory(),
                false,
                true);
        assertSortPath(operatorFactory, false);

        DriverContext driverContext = createDriverContext();
        MaterializedResult expected = resultBuilder(BIGINT, BIGINT)
                .row(1L, 1L)
                .row(3L, 2L)
                .row(5L, 3L)
                .row(7L, 4L)
                .row(2L, 5L)
                .row(4L, 6L)
                .row(6L, 7L)
                .row(8L, 8L)
                .build();

        assertOperatorEquals(operatorFactory, driverContext, input, expected);
    }

    @Test
    public void testRowNumberArbitraryWithSpill()
    {
        List<Page> input = rowPagesBuilder(BIGINT)
                .row(1L)
                .row(3L)
                .row(5L)
                .row(7L)
                .pageBreak()
                .row(2L)
                .row(4L)
                .row(6L)
                .row(8L)
                .build();

        DummySpillerFactory spillerFactory = new DummySpillerFactory();
        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(BIGINT),
                Ints.asList(0),
                ROW_NUMBER,
                Ints.asList(),
                Ints.asList(),
                ImmutableList.copyOf(new SortOrder[] {}),
                spillerFactory,
                true,
                true);
        assertSortPath(operatorFactory, false);

        DriverContext driverContext = createDriverContext();
        // spilled rows are merged without a sort key, so they stay in the order of the input, like without spill
        MaterializedResult expected = resultBuilder(BIGINT, BIGINT)
                .row(1L, 1L)
                .row(3L, 2L)
                .row(5L, 3L)
                .row(7L, 4L)
                .row(2L, 5L)
                .row(4L, 6L)
                .row(6L, 7L)
                .row(8L, 8L)
                .build();

        assertOperatorEquals(operatorFactory, driverContext, input, expected);
        assertThat(spillerFactory.getSpillsCount()).isGreaterThan(0);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDistinctPartitionAndPeers(boolean flatSortBufferEnabled)
    {
        testDistinctPartitionAndPeers(false, false, 0, flatSortBufferEnabled);
        testDistinctPartitionAndPeers(true, false, 8, flatSortBufferEnabled);
        testDistinctPartitionAndPeers(true, true, 8, flatSortBufferEnabled);
        testDistinctPartitionAndPeers(true, false, 0, flatSortBufferEnabled);
        testDistinctPartitionAndPeers(true, true, 0, flatSortBufferEnabled);
    }

    private void testDistinctPartitionAndPeers(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimit, boolean flatSortBufferEnabled)
    {
        List<Page> input = rowPagesBuilder(DOUBLE, DOUBLE)
                .row(1.0, 1.0)
                .row(1.0, 0.0)
                .row(1.0, Double.NaN)
                .row(1.0, null)
                .row(2.0, 2.0)
                .row(2.0, Double.NaN)
                .row(Double.NaN, Double.NaN)
                .row(Double.NaN, Double.NaN)
                .row(null, null)
                .row(null, 1.0)
                .row(null, null)
                .pageBreak()
                .row(1.0, Double.NaN)
                .row(1.0, null)
                .row(2.0, 2.0)
                .row(2.0, null)
                .row(Double.NaN, 3.0)
                .row(Double.NaN, null)
                .row(null, 2.0)
                .row(null, null)
                .build();

        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(DOUBLE, DOUBLE),
                Ints.asList(0, 1),
                RANK,
                Ints.asList(0),
                Ints.asList(1),
                ImmutableList.copyOf(new SortOrder[] {SortOrder.ASC_NULLS_LAST}),
                new DummySpillerFactory(),
                spillEnabled,
                flatSortBufferEnabled);
        assertSortPath(operatorFactory, flatSortBufferEnabled);

        DriverContext driverContext = createDriverContext(memoryLimit);
        MaterializedResult expected = resultBuilder(DOUBLE, DOUBLE, BIGINT)
                .row(1.0, 0.0, 1L)
                .row(1.0, 1.0, 2L)
                .row(1.0, Double.NaN, 3L)
                .row(1.0, Double.NaN, 3L)
                .row(1.0, null, 5L)
                .row(1.0, null, 5L)
                .row(2.0, 2.0, 1L)
                .row(2.0, 2.0, 1L)
                .row(2.0, Double.NaN, 3L)
                .row(2.0, null, 4L)
                .row(Double.NaN, 3.0, 1L)
                .row(Double.NaN, Double.NaN, 2L)
                .row(Double.NaN, Double.NaN, 2L)
                .row(Double.NaN, null, 4L)
                .row(null, 1.0, 1L)
                .row(null, 2.0, 2L)
                .row(null, null, 3L)
                .row(null, null, 3L)
                .row(null, null, 3L)
                .build();

        assertOperatorEquals(operatorFactory, driverContext, input, expected, revokeMemoryWhenAddingPages);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testMemoryLimit(boolean flatSortBufferEnabled)
    {
        assertThatThrownBy(() -> {
            List<Page> input = rowPagesBuilder(BIGINT, DOUBLE)
                    .row(1L, 0.1)
                    .row(2L, 0.2)
                    .pageBreak()
                    .row(-1L, -0.1)
                    .row(4L, 0.4)
                    .build();

            DriverContext driverContext = createDriverContextWithQueryMaxMemory(DataSize.ofBytes(10));

            WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                    ImmutableList.of(BIGINT, DOUBLE),
                    Ints.asList(1),
                    ROW_NUMBER,
                    Ints.asList(0),
                    Ints.asList(1),
                    ImmutableList.copyOf(new SortOrder[] {SortOrder.ASC_NULLS_LAST}),
                    new DummySpillerFactory(),
                    false,
                    flatSortBufferEnabled);
            assertSortPath(operatorFactory, flatSortBufferEnabled);

            toPages(operatorFactory, driverContext, input);
        })
                .isInstanceOf(ExceededMemoryLimitException.class)
                .hasMessageMatching("Query exceeded per-node memory limit of 10B.*");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testSpillExceedsMemoryLimit(boolean flatSortBufferEnabled)
            throws Exception
    {
        // the spiller's buffers are charged to the query's memory, so a spill can exceed the memory limit
        ExceededMemoryLimitException spillFailure = exceededLocalUserMemoryLimit(DataSize.ofBytes(8), "spill");
        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(BIGINT, DOUBLE),
                Ints.asList(1),
                ROW_NUMBER,
                Ints.asList(0),
                Ints.asList(1),
                ImmutableList.of(SortOrder.ASC_NULLS_LAST),
                new DummySpillerFactory().failSpill(spillFailure),
                true,
                flatSortBufferEnabled);
        assertSortPath(operatorFactory, flatSortBufferEnabled);

        try (Operator operator = operatorFactory.createOperator(createDriverContext(8))) {
            operator.addInput(rowPagesBuilder(BIGINT, DOUBLE).row(1L, 0.1).buildPage());
            // the memory pool cannot hold the rows as user memory when the input ends, so the operator spills them itself;
            // pulling output, as the driver does, completes the spill
            operator.finish();
            assertThatThrownBy(() -> {
                for (int calls = 0; calls < 1_000 && !operator.isFinished(); calls++) {
                    operator.getOutput();
                }
            }).isSameAs(spillFailure);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testFirstValuePartition(boolean flatSortBufferEnabled)
    {
        testFirstValuePartition(false, false, 0, flatSortBufferEnabled);
        testFirstValuePartition(true, false, 8, flatSortBufferEnabled);
        testFirstValuePartition(true, true, 8, flatSortBufferEnabled);
        testFirstValuePartition(true, false, 0, flatSortBufferEnabled);
        testFirstValuePartition(true, true, 0, flatSortBufferEnabled);
    }

    private void testFirstValuePartition(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimit, boolean flatSortBufferEnabled)
    {
        List<Page> input = rowPagesBuilder(VARCHAR, VARCHAR, BIGINT, BOOLEAN, VARCHAR)
                .row("b", "A1", 1L, true, "")
                .row("a", "A2", 1L, false, "")
                .row("a", "B1", 2L, true, "")
                .pageBreak()
                .row("b", "C1", 2L, false, "")
                .row("a", "C2", 3L, true, "")
                .row("c", "A3", 1L, true, "")
                .build();

        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(VARCHAR, VARCHAR, BIGINT, BOOLEAN, VARCHAR),
                Ints.asList(0, 1, 2, 3),
                FIRST_VALUE,
                Ints.asList(0),
                Ints.asList(2),
                ImmutableList.copyOf(new SortOrder[] {SortOrder.ASC_NULLS_LAST}),
                new DummySpillerFactory(),
                spillEnabled,
                flatSortBufferEnabled);
        assertSortPath(operatorFactory, flatSortBufferEnabled);

        DriverContext driverContext = createDriverContext(memoryLimit);
        MaterializedResult expected = resultBuilder(VARCHAR, VARCHAR, BIGINT, BOOLEAN, VARCHAR)
                .row("a", "A2", 1L, false, "A2")
                .row("a", "B1", 2L, true, "A2")
                .row("a", "C2", 3L, true, "A2")
                .row("b", "A1", 1L, true, "A1")
                .row("b", "C1", 2L, false, "A1")
                .row("c", "A3", 1L, true, "A3")
                .build();

        assertOperatorEquals(operatorFactory, driverContext, input, expected, revokeMemoryWhenAddingPages);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testClose(boolean flatSortBufferEnabled)
            throws Exception
    {
        RowPagesBuilder pageBuilder = rowPagesBuilder(VARCHAR, BIGINT);
        for (int i = 0; i < 500_000; ++i) {
            pageBuilder.row("a", 0L);
        }
        for (int i = 0; i < 500_000; ++i) {
            pageBuilder.row("b", 0L);
        }
        Page input = pageBuilder.buildPage();

        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(VARCHAR, BIGINT),
                Ints.asList(0, 1),
                ROW_NUMBER,
                Ints.asList(0),
                Ints.asList(1),
                ImmutableList.copyOf(new SortOrder[] {SortOrder.ASC_NULLS_LAST}),
                new DummySpillerFactory(),
                false,
                flatSortBufferEnabled);
        assertSortPath(operatorFactory, flatSortBufferEnabled);

        DriverContext driverContext = createDriverContext(1000);
        try (Operator operator = operatorFactory.createOperator(driverContext)) {
            operatorFactory.noMoreOperators();
            assertThat(operator.isFinished()).isFalse();
            assertThat(operator.needsInput()).isTrue();
            operator.addInput(input);
            operator.finish();
            operator.getOutput();

            // implicit close should not fail
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testLastValuePartition(boolean flatSortBufferEnabled)
    {
        testLastValuePartition(false, false, 0, flatSortBufferEnabled);
        testLastValuePartition(true, false, 8, flatSortBufferEnabled);
        testLastValuePartition(true, true, 8, flatSortBufferEnabled);
        testLastValuePartition(true, false, 0, flatSortBufferEnabled);
        testLastValuePartition(true, true, 0, flatSortBufferEnabled);
    }

    private void testLastValuePartition(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimit, boolean flatSortBufferEnabled)
    {
        List<Page> input = rowPagesBuilder(VARCHAR, VARCHAR, BIGINT, BOOLEAN, VARCHAR)
                .row("b", "A1", 1L, true, "")
                .row("a", "A2", 1L, false, "")
                .row("a", "B1", 2L, true, "")
                .pageBreak()
                .row("b", "C1", 2L, false, "")
                .row("a", "C2", 3L, true, "")
                .row("c", "A3", 1L, true, "")
                .build();

        DriverContext driverContext = createDriverContext(memoryLimit);
        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(VARCHAR, VARCHAR, BIGINT, BOOLEAN, VARCHAR),
                Ints.asList(0, 1, 2, 3),
                LAST_VALUE,
                Ints.asList(0),
                Ints.asList(2),
                ImmutableList.copyOf(new SortOrder[] {SortOrder.ASC_NULLS_LAST}),
                new DummySpillerFactory(),
                spillEnabled,
                flatSortBufferEnabled);
        assertSortPath(operatorFactory, flatSortBufferEnabled);

        MaterializedResult expected = resultBuilder(VARCHAR, VARCHAR, BIGINT, BOOLEAN, VARCHAR)
                .row("a", "A2", 1L, false, "C2")
                .row("a", "B1", 2L, true, "C2")
                .row("a", "C2", 3L, true, "C2")
                .row("b", "A1", 1L, true, "C1")
                .row("b", "C1", 2L, false, "C1")
                .row("c", "A3", 1L, true, "A3")
                .build();
        assertOperatorEquals(operatorFactory, driverContext, input, expected, revokeMemoryWhenAddingPages);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testNthValuePartition(boolean flatSortBufferEnabled)
    {
        testNthValuePartition(false, false, 0, flatSortBufferEnabled);
        testNthValuePartition(true, false, 8, flatSortBufferEnabled);
        testNthValuePartition(true, true, 8, flatSortBufferEnabled);
        testNthValuePartition(true, false, 0, flatSortBufferEnabled);
        testNthValuePartition(true, true, 0, flatSortBufferEnabled);
    }

    private void testNthValuePartition(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimit, boolean flatSortBufferEnabled)
    {
        List<Page> input = rowPagesBuilder(VARCHAR, VARCHAR, BIGINT, BIGINT, BOOLEAN, VARCHAR)
                .row("b", "A1", 1L, 2L, true, "")
                .row("a", "A2", 1L, 3L, false, "")
                .row("a", "B1", 2L, 2L, true, "")
                .pageBreak()
                .row("b", "C1", 2L, 3L, false, "")
                .row("a", "C2", 3L, 1L, true, "")
                .row("c", "A3", 1L, null, true, "")
                .build();

        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(VARCHAR, VARCHAR, BIGINT, BIGINT, BOOLEAN, VARCHAR),
                Ints.asList(0, 1, 2, 4),
                NTH_VALUE,
                Ints.asList(0),
                Ints.asList(2),
                ImmutableList.copyOf(new SortOrder[] {SortOrder.ASC_NULLS_LAST}),
                new DummySpillerFactory(),
                spillEnabled,
                flatSortBufferEnabled);
        assertSortPath(operatorFactory, flatSortBufferEnabled);

        DriverContext driverContext = createDriverContext(memoryLimit);
        MaterializedResult expected = resultBuilder(VARCHAR, VARCHAR, BIGINT, BOOLEAN, VARCHAR)
                .row("a", "A2", 1L, false, "C2")
                .row("a", "B1", 2L, true, "B1")
                .row("a", "C2", 3L, true, "A2")
                .row("b", "A1", 1L, true, "C1")
                .row("b", "C1", 2L, false, null)
                .row("c", "A3", 1L, true, null)
                .build();

        assertOperatorEquals(operatorFactory, driverContext, input, expected, revokeMemoryWhenAddingPages);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testLagPartition(boolean flatSortBufferEnabled)
    {
        testLagPartition(false, false, 0, flatSortBufferEnabled);
        testLagPartition(true, false, 8, flatSortBufferEnabled);
        testLagPartition(true, true, 8, flatSortBufferEnabled);
        testLagPartition(true, false, 0, flatSortBufferEnabled);
        testLagPartition(true, true, 0, flatSortBufferEnabled);
    }

    private void testLagPartition(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimit, boolean flatSortBufferEnabled)
    {
        List<Page> input = rowPagesBuilder(VARCHAR, VARCHAR, BIGINT, BIGINT, VARCHAR, BOOLEAN, VARCHAR)
                .row("b", "A1", 1L, 1L, "D", true, "")
                .row("a", "A2", 1L, 2L, "D", false, "")
                .row("a", "B1", 2L, 2L, "D", true, "")
                .pageBreak()
                .row("b", "C1", 2L, 1L, "D", false, "")
                .row("a", "C2", 3L, 2L, "D", true, "")
                .row("c", "A3", 1L, 1L, "D", true, "")
                .build();

        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(VARCHAR, VARCHAR, BIGINT, BIGINT, VARCHAR, BOOLEAN, VARCHAR),
                Ints.asList(0, 1, 2, 5),
                LAG,
                Ints.asList(0),
                Ints.asList(2),
                ImmutableList.copyOf(new SortOrder[] {SortOrder.ASC_NULLS_LAST}),
                new DummySpillerFactory(),
                spillEnabled,
                flatSortBufferEnabled);
        assertSortPath(operatorFactory, flatSortBufferEnabled);

        DriverContext driverContext = createDriverContext(memoryLimit);
        MaterializedResult expected = resultBuilder(VARCHAR, VARCHAR, BIGINT, BOOLEAN, VARCHAR)
                .row("a", "A2", 1L, false, "D")
                .row("a", "B1", 2L, true, "D")
                .row("a", "C2", 3L, true, "A2")
                .row("b", "A1", 1L, true, "D")
                .row("b", "C1", 2L, false, "A1")
                .row("c", "A3", 1L, true, "D")
                .build();

        assertOperatorEquals(operatorFactory, driverContext, input, expected, revokeMemoryWhenAddingPages);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testLeadPartition(boolean flatSortBufferEnabled)
    {
        testLeadPartition(false, false, 0, flatSortBufferEnabled);
        testLeadPartition(true, false, 8, flatSortBufferEnabled);
        testLeadPartition(true, true, 8, flatSortBufferEnabled);
        testLeadPartition(true, false, 0, flatSortBufferEnabled);
        testLeadPartition(true, true, 0, flatSortBufferEnabled);
    }

    private void testLeadPartition(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimit, boolean flatSortBufferEnabled)
    {
        List<Page> input = rowPagesBuilder(VARCHAR, VARCHAR, BIGINT, BIGINT, VARCHAR, BOOLEAN, VARCHAR)
                .row("b", "A1", 1L, 1L, "D", true, "")
                .row("a", "A2", 1L, 2L, "D", false, "")
                .row("a", "B1", 2L, 2L, "D", true, "")
                .pageBreak()
                .row("b", "C1", 2L, 1L, "D", false, "")
                .row("a", "C2", 3L, 2L, "D", true, "")
                .row("c", "A3", 1L, 1L, "D", true, "")
                .build();

        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(VARCHAR, VARCHAR, BIGINT, BIGINT, VARCHAR, BOOLEAN, VARCHAR),
                Ints.asList(0, 1, 2, 5),
                LEAD,
                Ints.asList(0),
                Ints.asList(2),
                ImmutableList.copyOf(new SortOrder[] {SortOrder.ASC_NULLS_LAST}),
                new DummySpillerFactory(),
                spillEnabled,
                flatSortBufferEnabled);
        assertSortPath(operatorFactory, flatSortBufferEnabled);

        DriverContext driverContext = createDriverContext(memoryLimit);
        MaterializedResult expected = resultBuilder(VARCHAR, VARCHAR, BIGINT, BOOLEAN, VARCHAR)
                .row("a", "A2", 1L, false, "C2")
                .row("a", "B1", 2L, true, "D")
                .row("a", "C2", 3L, true, "D")
                .row("b", "A1", 1L, true, "C1")
                .row("b", "C1", 2L, false, "D")
                .row("c", "A3", 1L, true, "D")
                .build();

        assertOperatorEquals(operatorFactory, driverContext, input, expected, revokeMemoryWhenAddingPages);
    }

    @Test
    public void testPartiallyPreGroupedPartitionWithEmptyInput()
    {
        testPartiallyPreGroupedPartitionWithEmptyInput(false, false, 0);
        testPartiallyPreGroupedPartitionWithEmptyInput(true, false, 8);
        testPartiallyPreGroupedPartitionWithEmptyInput(true, true, 8);
        testPartiallyPreGroupedPartitionWithEmptyInput(true, false, 0);
        testPartiallyPreGroupedPartitionWithEmptyInput(true, true, 0);
    }

    private void testPartiallyPreGroupedPartitionWithEmptyInput(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimit)
    {
        List<Page> input = rowPagesBuilder(BIGINT, VARCHAR, BIGINT, VARCHAR)
                .pageBreak()
                .pageBreak()
                .build();

        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(BIGINT, VARCHAR, BIGINT, VARCHAR),
                Ints.asList(0, 1, 2, 3),
                ROW_NUMBER,
                Ints.asList(0, 1),
                Ints.asList(1),
                Ints.asList(3),
                ImmutableList.of(SortOrder.ASC_NULLS_LAST),
                0,
                new DummySpillerFactory(),
                spillEnabled,
                true);
        assertSortPath(operatorFactory, false);

        DriverContext driverContext = createDriverContext(memoryLimit);
        MaterializedResult expected = resultBuilder(BIGINT, VARCHAR, BIGINT, VARCHAR, BIGINT)
                .build();

        assertOperatorEquals(operatorFactory, driverContext, input, expected, revokeMemoryWhenAddingPages);
    }

    @Test
    public void testPartiallyPreGroupedPartition()
    {
        testPartiallyPreGroupedPartition(false, false, 0);
        testPartiallyPreGroupedPartition(true, false, 8);
        testPartiallyPreGroupedPartition(true, true, 8);
        testPartiallyPreGroupedPartition(true, false, 0);
        testPartiallyPreGroupedPartition(true, true, 0);
    }

    private void testPartiallyPreGroupedPartition(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimit)
    {
        List<Page> input = rowPagesBuilder(BIGINT, VARCHAR, BIGINT, VARCHAR)
                .pageBreak()
                .row(1L, "a", 100L, "A")
                .row(2L, "a", 101L, "B")
                .pageBreak()
                .row(3L, "b", 102L, "E")
                .row(1L, "b", 103L, "D")
                .pageBreak()
                .row(3L, "b", 104L, "C")
                .row(1L, "c", 105L, "F")
                .pageBreak()
                .build();

        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(BIGINT, VARCHAR, BIGINT, VARCHAR),
                Ints.asList(0, 1, 2, 3),
                ROW_NUMBER,
                Ints.asList(0, 1),
                Ints.asList(1),
                Ints.asList(3),
                ImmutableList.of(SortOrder.ASC_NULLS_LAST),
                0,
                new DummySpillerFactory(),
                spillEnabled,
                true);
        assertSortPath(operatorFactory, false);

        DriverContext driverContext = createDriverContext(memoryLimit);
        MaterializedResult expected = resultBuilder(BIGINT, VARCHAR, BIGINT, VARCHAR, BIGINT)
                .row(1L, "a", 100L, "A", 1L)
                .row(2L, "a", 101L, "B", 1L)
                .row(3L, "b", 104L, "C", 1L)
                .row(3L, "b", 102L, "E", 2L)
                .row(1L, "b", 103L, "D", 1L)
                .row(1L, "c", 105L, "F", 1L)
                .build();

        assertOperatorEqualsIgnoreOrder(operatorFactory, driverContext, input, expected, revokeMemoryWhenAddingPages);
    }

    @Test
    public void testFullyPreGroupedPartition()
    {
        testFullyPreGroupedPartition(false, false, 0);
        testFullyPreGroupedPartition(true, false, 8);
        testFullyPreGroupedPartition(true, true, 8);
        testFullyPreGroupedPartition(true, false, 0);
        testFullyPreGroupedPartition(true, true, 0);
    }

    private void testFullyPreGroupedPartition(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimit)
    {
        List<Page> input = rowPagesBuilder(BIGINT, VARCHAR, BIGINT, VARCHAR)
                .pageBreak()
                .row(1L, "a", 100L, "A")
                .pageBreak()
                .row(2L, "a", 101L, "B")
                .pageBreak()
                .row(2L, "b", 102L, "D")
                .row(2L, "b", 103L, "C")
                .row(1L, "b", 104L, "E")
                .pageBreak()
                .row(1L, "b", 105L, "F")
                .row(3L, "c", 106L, "G")
                .build();

        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(BIGINT, VARCHAR, BIGINT, VARCHAR),
                Ints.asList(0, 1, 2, 3),
                ROW_NUMBER,
                Ints.asList(1, 0),
                Ints.asList(0, 1),
                Ints.asList(3),
                ImmutableList.of(SortOrder.ASC_NULLS_LAST),
                0,
                new DummySpillerFactory(),
                spillEnabled,
                true);
        assertSortPath(operatorFactory, false);

        DriverContext driverContext = createDriverContext(memoryLimit);
        MaterializedResult expected = resultBuilder(BIGINT, VARCHAR, BIGINT, VARCHAR, BIGINT)
                .row(1L, "a", 100L, "A", 1L)
                .row(2L, "a", 101L, "B", 1L)
                .row(2L, "b", 103L, "C", 1L)
                .row(2L, "b", 102L, "D", 2L)
                .row(1L, "b", 104L, "E", 1L)
                .row(1L, "b", 105L, "F", 2L)
                .row(3L, "c", 106L, "G", 1L)
                .build();

        assertOperatorEqualsIgnoreOrder(operatorFactory, driverContext, input, expected, revokeMemoryWhenAddingPages);
    }

    @Test
    public void testFullyPreGroupedAndPartiallySortedPartition()
    {
        testFullyPreGroupedAndPartiallySortedPartition(false, false, 0);
        testFullyPreGroupedAndPartiallySortedPartition(true, false, 8);
        testFullyPreGroupedAndPartiallySortedPartition(true, true, 8);
        testFullyPreGroupedAndPartiallySortedPartition(true, false, 0);
        testFullyPreGroupedAndPartiallySortedPartition(true, true, 0);
    }

    private void testFullyPreGroupedAndPartiallySortedPartition(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimit)
    {
        List<Page> input = rowPagesBuilder(BIGINT, VARCHAR, BIGINT, VARCHAR)
                .pageBreak()
                .row(1L, "a", 100L, "A")
                .pageBreak()
                .row(2L, "a", 100L, "A")
                .pageBreak()
                .row(2L, "b", 102L, "A")
                .row(2L, "b", 101L, "A")
                .row(2L, "b", 100L, "B")
                .row(1L, "b", 101L, "A")
                .pageBreak()
                .row(1L, "b", 100L, "A")
                .row(3L, "c", 100L, "A")
                .build();

        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(BIGINT, VARCHAR, BIGINT, VARCHAR),
                Ints.asList(0, 1, 2, 3),
                ROW_NUMBER,
                Ints.asList(1, 0),
                Ints.asList(0, 1),
                Ints.asList(3, 2),
                ImmutableList.of(SortOrder.ASC_NULLS_LAST, SortOrder.ASC_NULLS_LAST),
                1,
                new DummySpillerFactory(),
                spillEnabled,
                true);
        assertSortPath(operatorFactory, false);

        DriverContext driverContext = createDriverContext(memoryLimit);
        MaterializedResult expected = resultBuilder(BIGINT, VARCHAR, BIGINT, VARCHAR, BIGINT)
                .row(1L, "a", 100L, "A", 1L)
                .row(2L, "a", 100L, "A", 1L)
                .row(2L, "b", 101L, "A", 1L)
                .row(2L, "b", 102L, "A", 2L)
                .row(2L, "b", 100L, "B", 3L)
                .row(1L, "b", 100L, "A", 1L)
                .row(1L, "b", 101L, "A", 2L)
                .row(3L, "c", 100L, "A", 1L)
                .build();

        assertOperatorEqualsIgnoreOrder(operatorFactory, driverContext, input, expected, revokeMemoryWhenAddingPages);
    }

    @Test
    public void testFullyPreGroupedAndFullySortedPartition()
    {
        testFullyPreGroupedAndFullySortedPartition(false, false, 0);
        testFullyPreGroupedAndFullySortedPartition(true, false, 8);
        testFullyPreGroupedAndFullySortedPartition(true, true, 8);
        testFullyPreGroupedAndFullySortedPartition(true, false, 0);
        testFullyPreGroupedAndFullySortedPartition(true, true, 0);
    }

    private void testFullyPreGroupedAndFullySortedPartition(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimit)
    {
        List<Page> input = rowPagesBuilder(BIGINT, VARCHAR, BIGINT, VARCHAR)
                .pageBreak()
                .row(1L, "a", 100L, "A")
                .pageBreak()
                .row(2L, "a", 101L, "A")
                .pageBreak()
                .row(2L, "b", 102L, "A")
                .row(2L, "b", 103L, "A")
                .row(2L, "b", 104L, "B")
                .row(1L, "b", 105L, "A")
                .pageBreak()
                .row(1L, "b", 106L, "A")
                .row(3L, "c", 107L, "A")
                .build();

        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(BIGINT, VARCHAR, BIGINT, VARCHAR),
                Ints.asList(0, 1, 2, 3),
                ROW_NUMBER,
                Ints.asList(1, 0),
                Ints.asList(0, 1),
                Ints.asList(3),
                ImmutableList.of(SortOrder.ASC_NULLS_LAST),
                1,
                new DummySpillerFactory(),
                spillEnabled,
                true);
        assertSortPath(operatorFactory, false);

        DriverContext driverContext = createDriverContext(memoryLimit);
        MaterializedResult expected = resultBuilder(BIGINT, VARCHAR, BIGINT, VARCHAR, BIGINT)
                .row(1L, "a", 100L, "A", 1L)
                .row(2L, "a", 101L, "A", 1L)
                .row(2L, "b", 102L, "A", 1L)
                .row(2L, "b", 103L, "A", 2L)
                .row(2L, "b", 104L, "B", 3L)
                .row(1L, "b", 105L, "A", 1L)
                .row(1L, "b", 106L, "A", 2L)
                .row(3L, "c", 107L, "A", 1L)
                .build();

        // Since fully grouped and sorted already, should respect original input order
        assertOperatorEquals(operatorFactory, driverContext, input, expected, revokeMemoryWhenAddingPages);
    }

    @Test
    public void testFullySortedWithoutPartition()
    {
        List<Page> input = rowPagesBuilder(BIGINT)
                .row(1L)
                .row(2L)
                .pageBreak()
                .row(3L)
                .build();

        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(BIGINT),
                Ints.asList(0),
                ROW_NUMBER,
                Ints.asList(),
                Ints.asList(),
                Ints.asList(0),
                ImmutableList.of(SortOrder.ASC_NULLS_LAST),
                1,
                new DummySpillerFactory(),
                false,
                true);
        // the input is already sorted, so its rows are not copied to be sorted again
        assertSortPath(operatorFactory, false);

        MaterializedResult expected = resultBuilder(BIGINT, BIGINT)
                .row(1L, 1L)
                .row(2L, 2L)
                .row(3L, 3L)
                .build();

        assertOperatorEquals(operatorFactory, createDriverContext(), input, expected);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testFlatSortPartitionsAcrossSortedPages(boolean spillEnabled)
            throws Exception
    {
        // The payload puts 11 rows in a sorted page, so the partitions of 1 to 24 rows are read from part of a page, from
        // several pages, and, as the first 10 of them have 55 rows, from pages that start and end with a partition. The
        // single row partitions after them are read many to a page. The rows are partitioned by two channels that are not
        // in the order of the input, and the last value of each key is null.
        String payload = "x".repeat(100_000);
        List<Object[]> rows = new ArrayList<>();
        MaterializedResult.Builder expectedBuilder = resultBuilder(BIGINT, BIGINT, BIGINT, BIGINT, BIGINT);
        for (int partition = 0; partition < 64; partition++) {
            Long firstKey = partition / 8 == 7 ? null : (long) (partition / 8);
            Long secondKey = partition % 8 == 7 ? null : (long) (partition % 8);
            long size = partition < 24 ? partition + 1 : 1;
            for (long value = 0; value < size; value++) {
                rows.add(new Object[] {secondKey, value, firstKey, payload});
                expectedBuilder.row(firstKey, secondKey, value, 0L, size - 1);
            }
        }
        MaterializedResult expected = expectedBuilder.build();
        shuffle(rows, new Random(42));
        RowPagesBuilder pagesBuilder = rowPagesBuilder(BIGINT, BIGINT, BIGINT, VARCHAR);
        for (int row = 0; row < rows.size(); row++) {
            if (row % 100 == 0) {
                pagesBuilder.pageBreak();
            }
            pagesBuilder.row(rows.get(row));
        }
        List<Page> input = pagesBuilder.build();

        DummySpillerFactory spillerFactory = new DummySpillerFactory();
        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(BIGINT, BIGINT, BIGINT, VARCHAR),
                Ints.asList(2, 0, 1),
                FIRST_AND_LAST_BIGINT_VALUE,
                Ints.asList(2, 0),
                Ints.asList(1),
                ImmutableList.of(SortOrder.ASC_NULLS_LAST),
                spillerFactory,
                spillEnabled,
                true);
        assertSortPath(operatorFactory, true);

        try (Operator operator = operatorFactory.createOperator(createDriverContext())) {
            // the last page is still in memory when the input finishes
            int lastPage = input.size() - 1;
            toPagesPartial(operator, input.subList(0, lastPage).iterator(), true);
            toPagesPartial(operator, input.subList(lastPage, input.size()).iterator(), false);
            List<Page> output = finishOperator(operator);

            assertThat(toMaterializedResult(expected.getTypes(), output).getMaterializedRows()).isEqualTo(expected.getMaterializedRows());
            assertThat(spillerFactory.getSpillsCount()).isEqualTo(spillEnabled ? input.size() : 0);
            assertNoMemoryReserved(operator);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testFlatSortWithEmptyInput(boolean spillEnabled)
            throws Exception
    {
        DummySpillerFactory spillerFactory = new DummySpillerFactory();
        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(BIGINT, BIGINT),
                Ints.asList(0, 1),
                ROW_NUMBER,
                Ints.asList(0),
                Ints.asList(1),
                ImmutableList.of(SortOrder.ASC_NULLS_LAST),
                spillerFactory,
                spillEnabled,
                true);
        assertSortPath(operatorFactory, true);

        try (Operator operator = operatorFactory.createOperator(createDriverContext())) {
            assertThat(toPages(operator, emptyIterator())).isEmpty();
            assertThat(spillerFactory.getSpillsCount()).isZero();
            assertNoMemoryReserved(operator);
        }
    }

    @Test
    public void testContainerKeysSortWithPagesIndex()
    {
        for (Type keyType : ImmutableList.of(new ArrayType(BIGINT), RowType.anonymous(ImmutableList.of(BIGINT)))) {
            // each key is a partition of one row
            testContainerKeySortsWithPagesIndex(keyType, 0, 1, 1, 1, 1);
            // all rows are one partition, sorted by the key
            testContainerKeySortsWithPagesIndex(keyType, 1, 0, 1, 2, 3);
        }
    }

    private void testContainerKeySortsWithPagesIndex(Type keyType, int partitionChannel, int sortChannel, long... expectedRowNumbers)
    {
        List<Page> input = rowPagesBuilder(keyType, BIGINT, BIGINT)
                .row(ImmutableList.of(2L), 0L, 2L)
                .row(ImmutableList.of(1L), 0L, 1L)
                .pageBreak()
                .row(ImmutableList.of(3L), 0L, 3L)
                .build();

        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(keyType, BIGINT, BIGINT),
                Ints.asList(2),
                ROW_NUMBER,
                Ints.asList(partitionChannel),
                Ints.asList(sortChannel),
                ImmutableList.of(SortOrder.ASC_NULLS_LAST),
                new DummySpillerFactory(),
                false,
                true);
        assertSortPath(operatorFactory, false);

        MaterializedResult expected = resultBuilder(BIGINT, BIGINT)
                .row(1L, expectedRowNumbers[0])
                .row(2L, expectedRowNumbers[1])
                .row(3L, expectedRowNumbers[2])
                .build();
        assertOperatorEquals(operatorFactory, createDriverContext(), input, expected);
    }

    @Test
    public void testFlatSortSpillsWhenSortedPagesDoNotFit()
            throws Exception
    {
        // the payload makes the sorted rows take many pages
        String payload = "x".repeat(100);
        List<Page> input = singlePartitionInput(1, _ -> payload);
        long reservedBytes = sortedRowsReservation(input);

        // a limit that holds the rows, but not also the sorted copy of their only partition, spills the rows
        assertSinglePartition(input, reservedBytes * 3 / 4, 1);
        assertSecondOperatorSpills(input, reservedBytes);
    }

    @Test
    public void testFlatSortReservesSortedPages()
            throws Exception
    {
        // the first of the sorted rows take most of the copy
        String payload = "x".repeat(5_000);
        List<Page> largeRowsFirst = singlePartitionInput(1, value -> value < 1_000 ? payload : "");
        assertSinglePartition(largeRowsFirst, sortedRowsReservation(largeRowsFirst), 0);

        // short strings take more memory in the sorted pages than in the rows
        List<Page> shortStrings = singlePartitionInput(20, value -> value % 100 == 0 ? null : "abc");
        assertSinglePartition(shortStrings, sortedRowsReservation(shortStrings), 0);
    }

    /**
     * Shuffled rows of one partition, with payload columns chosen by the value they are sorted by.
     */
    private static List<Page> singlePartitionInput(int payloadColumns, IntFunction<String> payload)
    {
        RowPagesBuilder pagesBuilder = rowPagesBuilder(singlePartitionTypes(payloadColumns));
        for (int i = 0; i < SINGLE_PARTITION_ROWS; i++) {
            int value = (int) (i * 7919L % SINGLE_PARTITION_ROWS);
            Object[] row = new Object[payloadColumns + 2];
            fill(row, payload.apply(value));
            row[0] = 1L;
            row[1] = (long) value;
            pagesBuilder.row(row);
        }
        return pagesBuilder.build();
    }

    private static List<Type> singlePartitionTypes(int payloadColumns)
    {
        return ImmutableList.<Type>builder()
                .add(BIGINT, BIGINT)
                .addAll(nCopies(payloadColumns, VARCHAR))
                .build();
    }

    private WindowOperatorFactory createSinglePartitionFactory(List<Page> input, DummySpillerFactory spillerFactory)
    {
        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                singlePartitionTypes(input.getFirst().getChannelCount() - 2),
                Ints.asList(1),
                FIRST_AND_LAST_BIGINT_VALUE,
                Ints.asList(0),
                Ints.asList(1),
                ImmutableList.of(SortOrder.ASC_NULLS_LAST),
                spillerFactory,
                true,
                true);
        assertSortPath(operatorFactory, true);
        return operatorFactory;
    }

    private static void assertSinglePartitionOutput(Operator operator, List<Page> output)
    {
        MaterializedResult.Builder expectedBuilder = resultBuilder(BIGINT, BIGINT, BIGINT);
        for (long value = 0; value < SINGLE_PARTITION_ROWS; value++) {
            expectedBuilder.row(value, 0L, SINGLE_PARTITION_ROWS - 1L);
        }
        MaterializedResult expected = expectedBuilder.build();
        assertThat(toMaterializedResult(expected.getTypes(), output).getMaterializedRows()).isEqualTo(expected.getMaterializedRows());
        assertNoMemoryReserved(operator);
    }

    @Test
    public void testFirstValueJumpTableMemoryAccountingAndEarlyClose()
            throws Exception
    {
        int rows = 8_192;
        long expectedJumpTableBytes = sizeOfIntArray(rows);
        List<String> values = new ArrayList<>(nCopies(rows, null));
        values.set(0, "x".repeat(512));
        int[] monotonicOffsets = new int[rows];
        int[] backwardOffsets = new int[rows];
        monotonicOffsets[1] = 1;
        for (int row = 2; row < rows; row++) {
            monotonicOffsets[row] = row;
            backwardOffsets[row] = row;
        }
        // Columns: [sortKey, nullableValue, dynamicOffset]
        // monotonicInput keeps frameStart=0 on every row, whereas backwardInput jumps frameStart 0 -> 1 -> 0.
        List<Page> backwardInput = ImmutableList.of(new Page(
                createLongSequenceBlock(0, rows),
                createStringsBlock(values),
                createLongsBlock(backwardOffsets)));
        List<Page> monotonicInput = ImmutableList.of(new Page(
                createLongSequenceBlock(0, rows),
                createStringsBlock(values),
                createLongsBlock(monotonicOffsets)));

        FrameInfo dynamicPrecedingFrame = new FrameInfo(
                ROWS,
                PRECEDING,
                Optional.of(2),
                Optional.empty(),
                CURRENT_ROW,
                Optional.empty(),
                Optional.empty(),
                Optional.of(0),
                Optional.of(SortOrder.ASC_NULLS_LAST),
                NO_OTHERS);
        List<WindowFunctionDefinition> firstValueIgnoreNulls = ImmutableList.of(
                window(new ReflectionWindowFunctionSupplier(1, FirstValueFunction.class), VARCHAR, dynamicPrecedingFrame, true, ImmutableList.of(), 1));

        WindowOperatorFactory factory = createFactoryUnbounded(
                ImmutableList.of(BIGINT, VARCHAR, BIGINT),
                ImmutableList.of(0),
                firstValueIgnoreNulls,
                ImmutableList.of(),
                ImmutableList.of(),
                ImmutableList.of(0),
                ImmutableList.of(SortOrder.ASC_NULLS_LAST),
                0,
                new DummySpillerFactory(),
                false,
                false);

        long monotonicMidPartitionBytes;
        DriverContext monotonicDriver = createDriverContext();
        try (Operator monotonicOperator = factory.createOperator(monotonicDriver)) {
            monotonicOperator.addInput(monotonicInput.getFirst());
            monotonicOperator.finish();
            Page firstPage = monotonicOperator.getOutput();
            assertThat(firstPage).isNotNull();
            assertThat(firstPage.getPositionCount()).isLessThan(rows);
            monotonicMidPartitionBytes = monotonicOperator.getOperatorContext().getOperatorStats().getUserMemoryReservation().toBytes();
        }
        monotonicDriver.finished();

        // Mid-partition user memory includes sizeOfIntArray(rows), and early close() releases the jump table reservation
        DriverContext earlyCloseDriver = createDriverContext();
        Operator earlyCloseOperator = factory.createOperator(earlyCloseDriver);
        earlyCloseOperator.addInput(backwardInput.getFirst());
        earlyCloseOperator.finish();
        Page firstBackwardPage = earlyCloseOperator.getOutput();
        assertThat(firstBackwardPage).isNotNull();
        assertThat(firstBackwardPage.getPositionCount()).isLessThan(rows);
        assertThat(VARCHAR.getSlice(firstBackwardPage.getBlock(1), 0).toStringUtf8()).isEqualTo("x".repeat(512));
        assertThat(firstBackwardPage.getBlock(1).isNull(1)).isTrue();
        assertThat(VARCHAR.getSlice(firstBackwardPage.getBlock(1), 2).toStringUtf8()).isEqualTo("x".repeat(512));

        long backwardMidPartitionBytes = earlyCloseOperator.getOperatorContext().getOperatorStats().getUserMemoryReservation().toBytes();
        assertThat(backwardMidPartitionBytes - monotonicMidPartitionBytes).isEqualTo(expectedJumpTableBytes);
        earlyCloseOperator.close();
        long afterEarlyCloseBytes = earlyCloseOperator.getOperatorContext().getOperatorStats().getUserMemoryReservation().toBytes();
        assertThat(afterEarlyCloseBytes).isEqualTo(monotonicMidPartitionBytes);
        earlyCloseOperator.getOperatorContext().destroy();
        earlyCloseDriver.finished();

        // Only the backward jump needs enough query memory for the jump table
        DriverContext tightMonotonicDriver = createDriverContextWithQueryMaxMemory(DataSize.ofBytes(monotonicMidPartitionBytes + expectedJumpTableBytes - 1));
        List<Page> monotonicPages = toPages(factory.duplicate(), tightMonotonicDriver, monotonicInput);
        assertThat(monotonicPages.stream().mapToInt(Page::getPositionCount).sum()).isEqualTo(rows);

        DriverContext tightBackwardDriver = createDriverContextWithQueryMaxMemory(DataSize.ofBytes(monotonicMidPartitionBytes + expectedJumpTableBytes - 1));
        assertThatThrownBy(() -> toPages(factory.duplicate(), tightBackwardDriver, backwardInput))
                .isInstanceOf(ExceededMemoryLimitException.class);
    }

    /**
     * The memory reserved to read the sorted rows from memory: the rows and a copy of them.
     */
    private long sortedRowsReservation(List<Page> input)
            throws Exception
    {
        DriverContext driverContext = createDriverContextWithQueryMaxMemory(DataSize.of(100, MEGABYTE));
        try (Operator operator = createSinglePartitionFactory(input, new DummySpillerFactory()).createOperator(driverContext)) {
            toPagesPartial(operator, input.iterator(), false);
            // yield before the first sorted page is read
            driverContext.getYieldSignal().forceYieldForTesting();
            operator.finish();
            assertThat(operator.getOutput()).isNull();
            return operator.getOperatorContext().getOperatorStats().getUserMemoryReservation().toBytes();
        }
    }

    private void assertSinglePartition(List<Page> input, long queryMaxMemory, int expectedSpills)
            throws Exception
    {
        DummySpillerFactory spillerFactory = new DummySpillerFactory();
        try (Operator operator = createSinglePartitionFactory(input, spillerFactory).createOperator(createDriverContextWithQueryMaxMemory(DataSize.ofBytes(queryMaxMemory)))) {
            assertSinglePartitionOutput(operator, toPages(operator, input.iterator(), false));
            assertThat(spillerFactory.getSpillsCount()).isEqualTo(expectedSpills);
        }
    }

    /**
     * Finishes a second operator after the first one has read two of its sorted pages, with a limit that holds one operator
     * reading its rows from memory and one that spilled, but not two reading from memory at once.
     */
    private void assertSecondOperatorSpills(List<Page> input, long reservedBytes)
            throws Exception
    {
        DummySpillerFactory spillerFactory = new DummySpillerFactory();
        WindowOperatorFactory operatorFactory = createSinglePartitionFactory(input, spillerFactory);
        DriverContext firstDriver = createDriverContextWithQueryMaxMemory(DataSize.ofBytes(reservedBytes * 15 / 8));
        DriverContext secondDriver = firstDriver.getPipelineContext().addDriverContext();
        try (Operator first = operatorFactory.createOperator(firstDriver);
                Operator second = operatorFactory.createOperator(secondDriver)) {
            toPagesPartial(first, input.iterator(), false);
            toPagesPartial(second, input.iterator(), false);

            // the first call for output sorts the rows, and each call after it reads one sorted page
            firstDriver.getYieldSignal().forceYieldForTesting();
            secondDriver.getYieldSignal().forceYieldForTesting();
            first.finish();
            for (int i = 0; i < 3; i++) {
                assertThat(first.getOutput()).isNull();
            }

            second.finish();
            ListMultimap<Operator, Page> output = ArrayListMultimap.create();
            while (!first.isFinished() || !second.isFinished()) {
                for (Operator operator : ImmutableList.of(first, second)) {
                    Page page = operator.getOutput();
                    if (page != null) {
                        output.put(operator, page);
                    }
                }
            }
            assertSinglePartitionOutput(first, output.get(first));
            assertSinglePartitionOutput(second, output.get(second));
            assertThat(spillerFactory.getSpillsCount()).isEqualTo(1);
        }
    }

    @Test
    public void testFlatSortReservesSortedPageOfNextPartition()
            throws Exception
    {
        // each row is a partition and a sorted page of its own
        String payload = "x".repeat(2 * 1024 * 1024);
        List<Page> input = rowPagesBuilder(BIGINT, VARCHAR)
                .row(1L, payload)
                .row(2L, payload)
                .build();
        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(BIGINT, VARCHAR),
                Ints.asList(0, 1),
                ROW_NUMBER,
                Ints.asList(0),
                Ints.asList(),
                ImmutableList.of(),
                new DummySpillerFactory(),
                false,
                true);
        assertSortPath(operatorFactory, true);

        try (Operator operator = operatorFactory.createOperator(createDriverContext())) {
            toPagesPartial(operator, input.iterator(), false);
            operator.finish();
            // the first partition is output while the page of the second one waits to be read, and the unsorted rows are freed
            assertThat(operator.getOutput().getPositionCount()).isEqualTo(1);
            assertThat(operator.getOperatorContext().getOperatorStats().getUserMemoryReservation().toBytes()).isBetween(2L * payload.length(), 3L * payload.length());
        }
    }

    @Test
    public void testFlatSortCompactsSortedPagesThatDoNotFit()
            throws Exception
    {
        // a sorted page holds two of the strings, in an array of twice their size
        int rows = 40;
        RowPagesBuilder pagesBuilder = rowPagesBuilder(BIGINT, BIGINT, VARCHAR);
        MaterializedResult.Builder expectedBuilder = resultBuilder(BIGINT, VARCHAR, BIGINT);
        for (int i = 0; i < rows; i++) {
            pagesBuilder.row(1L, rows - 1L - i, largeString(rows - 1 - i));
            expectedBuilder.row((long) i, largeString(i), i + 1L);
        }
        MaterializedResult expected = expectedBuilder.build();
        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(BIGINT, BIGINT, VARCHAR),
                Ints.asList(1, 2),
                ROW_NUMBER,
                Ints.asList(0),
                Ints.asList(1),
                ImmutableList.of(SortOrder.ASC_NULLS_LAST),
                new DummySpillerFactory(),
                false,
                true);
        assertSortPath(operatorFactory, true);

        // the limit holds the 20 MB of rows and a compact copy of them, but not also the unused half of the sorted pages
        try (Operator operator = operatorFactory.createOperator(createDriverContextWithQueryMaxMemory(DataSize.of(50, MEGABYTE)))) {
            List<Page> output = toPages(operator, pagesBuilder.build().iterator());
            assertThat(toMaterializedResult(expected.getTypes(), output).getMaterializedRows()).isEqualTo(expected.getMaterializedRows());
            assertNoMemoryReserved(operator);
        }
    }

    private static String largeString(int value)
    {
        return Character.toString('0' + value).repeat(512 * 1024 + 1);
    }

    @Test
    public void testFlatSortSpillsWithoutUserMemory()
            throws Exception
    {
        // an IPADDRESS key has no sort key prefix, so the sort compares rows, which takes working memory for every row
        int rows = 10_000;
        RowPagesBuilder pagesBuilder = rowPagesBuilder(BIGINT, IPADDRESS);
        MaterializedResult.Builder expectedBuilder = resultBuilder(BIGINT, BIGINT);
        for (int i = 0; i < rows; i++) {
            long value = i * 7919L % rows;
            // the address whose big-endian bytes start with the value
            pagesBuilder.row(value, wrappedBuffer(Arrays.copyOf(Longs.toByteArray(value), 16)));
            expectedBuilder.row((long) i, i + 1L);
        }
        MaterializedResult expected = expectedBuilder.build();
        DummySpillerFactory spillerFactory = new DummySpillerFactory();
        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(BIGINT, IPADDRESS),
                Ints.asList(0),
                ROW_NUMBER,
                Ints.asList(),
                Ints.asList(1),
                ImmutableList.of(SortOrder.ASC_NULLS_LAST),
                spillerFactory,
                true,
                true);
        assertSortPath(operatorFactory, true);

        DataSize queryMaxMemory = DataSize.of(100, MEGABYTE);
        DriverContext driverContext = createDriverContextWithQueryMaxMemory(queryMaxMemory);
        LocalMemoryContext otherOperatorMemory = driverContext.addOperatorContext(1, new PlanNodeId("other"), "other").localUserMemoryContext();
        try (Operator operator = operatorFactory.createOperator(driverContext)) {
            otherOperatorMemory.setBytes(queryMaxMemory.toBytes() - 1024);
            toPagesPartial(operator, pagesBuilder.build().iterator(), true);
            assertThat(spillerFactory.getSpillsCount()).isEqualTo(1);

            otherOperatorMemory.setBytes(0);
            List<Page> output = finishOperator(operator);
            assertThat(toMaterializedResult(expected.getTypes(), output).getMaterializedRows()).isEqualTo(expected.getMaterializedRows());
            assertNoMemoryReserved(operator);
        }
    }

    @Test
    public void testFindEndPosition()
    {
        assertFindEndPosition("0", 1);
        assertFindEndPosition("11", 2);
        assertFindEndPosition("1111111111", 10);

        assertFindEndPosition("01", 1);
        assertFindEndPosition("011", 1);
        assertFindEndPosition("0111", 1);
        assertFindEndPosition("0111111111", 1);

        assertFindEndPosition("012", 1);
        assertFindEndPosition("01234", 1);
        assertFindEndPosition("0123456789", 1);

        assertFindEndPosition("001", 2);
        assertFindEndPosition("0001", 3);
        assertFindEndPosition("0000000001", 9);

        assertFindEndPosition("000111", 3);
        assertFindEndPosition("0001111", 3);
        assertFindEndPosition("0000111", 4);
        assertFindEndPosition("000000000000001111111111", 14);
    }

    private static void assertFindEndPosition(String values, int expected)
    {
        char[] array = values.toCharArray();
        assertThat(findEndPosition(0, array.length, (first, second) -> array[first] == array[second])).isEqualTo(expected);
    }

    @Test
    public void testMetrics()
    {
        // The first channel is pre-grouped, so each of its values gets its own index. The last driver has no input.
        Map<String, Metric<?>> metrics = runDrivers(ROW_NUMBER, ImmutableList.of(
                rowPagesBuilder(BIGINT, BIGINT).row(1L, 1L).row(1L, 1L).row(1L, 1L).row(1L, 2L).row(2L, 3L).build(),
                rowPagesBuilder(BIGINT, BIGINT).row(3L, 4L).row(3L, 4L).build(),
                ImmutableList.of()));

        assertThat(((TDigestHistogram) metrics.get("Index size distribution (bytes)")).getTotal()).isEqualTo(3);
        assertDistribution(metrics.get("Index rows distribution"), 3, 1, 4);
        assertDistribution(metrics.get("Indexes per driver distribution"), 2, 1, 2);
        assertDistribution(metrics.get("Partition rows distribution"), 4, 1, 3);
    }

    @Test
    public void testMetricsOfDriverWithoutPartitions()
    {
        List<WindowFunctionDefinition> failingFunction = ImmutableList.of(
                window(new ReflectionWindowFunctionSupplier(0, FailingFunction.class), BIGINT, UNBOUNDED_FRAME, false, ImmutableList.of()));

        assertThat(runDrivers(failingFunction, ImmutableList.of(rowPagesBuilder(BIGINT, BIGINT).row(1L, 1L).build())))
                .containsKey("Index rows distribution")
                .doesNotContainKey("Partition rows distribution");
    }

    @Test
    public void testOperatorsDoNotShareLambdaProviders()
            throws Exception
    {
        WindowFunctionSupplier rowNumber = new ReflectionWindowFunctionSupplier(0, RowNumberFunction.class);
        List<Supplier<Object>> receivedProviders = new ArrayList<>();
        WindowFunctionSupplier recordingSupplier = new WindowFunctionSupplier()
        {
            @Override
            public WindowFunction createWindowFunction(boolean ignoreNulls, List<Supplier<Object>> lambdaProviders)
            {
                receivedProviders.addAll(lambdaProviders);
                return rowNumber.createWindowFunction(ignoreNulls, ImmutableList.of());
            }

            @Override
            public List<Class<?>> getLambdaInterfaces()
            {
                return ImmutableList.of(UnaryFunctionInterface.class);
            }
        };
        Supplier<Supplier<Object>> providerFactory = () -> {
            Object lambda = new Object();
            return () -> lambda;
        };
        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(BIGINT),
                Ints.asList(0),
                ImmutableList.of(window(recordingSupplier, BIGINT, UNBOUNDED_FRAME, false, ImmutableList.of(providerFactory))),
                Ints.asList(),
                Ints.asList(),
                ImmutableList.of(),
                new DummySpillerFactory(),
                false,
                true);

        try (Operator _ = operatorFactory.createOperator(createDriverContext());
                Operator _ = operatorFactory.createOperator(createDriverContext())) {
            assertThat(receivedProviders)
                    .hasSize(2)
                    .doesNotHaveDuplicates();
        }
    }

    private static void assertDistribution(Metric<?> metric, long count, double min, double max)
    {
        TDigestHistogram histogram = (TDigestHistogram) metric;
        assertThat(histogram.getTotal()).isEqualTo(count);
        assertThat(histogram.getMin()).isEqualTo(min);
        assertThat(histogram.getMax()).isEqualTo(max);
    }

    private Map<String, Metric<?>> runDrivers(List<WindowFunctionDefinition> functions, List<List<Page>> inputs)
    {
        WindowOperatorFactory operatorFactory = createFactoryUnbounded(
                ImmutableList.of(BIGINT, BIGINT),
                Ints.asList(0, 1),
                functions,
                Ints.asList(0, 1),
                Ints.asList(0),
                Ints.asList(),
                ImmutableList.of(),
                0,
                new DummySpillerFactory(),
                false,
                true);
        PipelineContext pipelineContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION)
                .addPipelineContext(0, true, true, false);
        for (List<Page> input : inputs) {
            DriverContext driverContext = pipelineContext.addDriverContext();
            try {
                toPages(operatorFactory, driverContext, input, false, false);
            }
            catch (IllegalStateException e) {
                assertThat(e).hasMessage("reset failed");
            }
            driverContext.finished();
        }
        return getOnlyElement(pipelineContext.getPipelineStats().getOperatorSummaries()).getMetrics().getMetrics();
    }

    private WindowOperatorFactory createFactoryUnbounded(
            List<? extends Type> sourceTypes,
            List<Integer> outputChannels,
            List<WindowFunctionDefinition> functions,
            List<Integer> partitionChannels,
            List<Integer> sortChannels,
            List<SortOrder> sortOrder,
            SpillerFactory spillerFactory,
            boolean spillEnabled,
            boolean flatSortBufferEnabled)
    {
        return createFactoryUnbounded(
                sourceTypes,
                outputChannels,
                functions,
                partitionChannels,
                ImmutableList.of(),
                sortChannels,
                sortOrder,
                0,
                spillerFactory,
                spillEnabled,
                flatSortBufferEnabled);
    }

    public static WindowOperatorFactory createFactoryUnbounded(
            List<? extends Type> sourceTypes,
            List<Integer> outputChannels,
            List<WindowFunctionDefinition> functions,
            List<Integer> partitionChannels,
            List<Integer> preGroupedChannels,
            List<Integer> sortChannels,
            List<SortOrder> sortOrder,
            int preSortedChannelPrefix,
            SpillerFactory spillerFactory,
            boolean spillEnabled,
            boolean flatSortBufferEnabled)
    {
        return new WindowOperatorFactory(
                0,
                new PlanNodeId("test"),
                sourceTypes,
                outputChannels,
                functions,
                partitionChannels,
                preGroupedChannels,
                sortChannels,
                sortOrder,
                preSortedChannelPrefix,
                10,
                new PagesIndex.TestingFactory(false),
                spillEnabled,
                spillerFactory,
                new OrderingCompiler(TYPE_OPERATORS_CACHE),
                ImmutableList.of(),
                new RegularPartitionerSupplier(),
                flatSortBufferEnabled,
                FLAT_SORT_CODEC_COMPILER);
    }

    private void assertSortPath(WindowOperatorFactory operatorFactory, boolean flatSort)
    {
        try (WindowOperator operator = (WindowOperator) operatorFactory.createOperator(createDriverContext(0))) {
            assertThat(operator.usesFlatSortBuffer()).isEqualTo(flatSort);
        }
    }

    private static void assertNoMemoryReserved(Operator operator)
    {
        OperatorStats operatorStats = operator.getOperatorContext().getOperatorStats();
        assertThat(operatorStats.getUserMemoryReservation().toBytes()).isZero();
        assertThat(operatorStats.getRevocableMemoryReservation().toBytes()).isZero();
    }

    private DriverContext createDriverContextWithQueryMaxMemory(DataSize queryMaxMemory)
    {
        return createTaskContext(executor, scheduledExecutor, TEST_SESSION, queryMaxMemory)
                .addPipelineContext(0, true, true, false)
                .addDriverContext();
    }

    private DriverContext createDriverContext()
    {
        return createDriverContext(Long.MAX_VALUE);
    }

    private DriverContext createDriverContext(long memoryLimit)
    {
        return TestingTaskContext.builder(executor, scheduledExecutor, TEST_SESSION)
                .setMemoryPoolSize(succinctBytes(memoryLimit))
                .build()
                .addPipelineContext(0, true, true, false)
                .addDriverContext();
    }

    public static class FailingFunction
            extends RankingWindowFunction
    {
        @Override
        public void reset()
        {
            throw new IllegalStateException("reset failed");
        }

        @Override
        public void processRow(BlockBuilder output, boolean newPeerGroup, int peerGroupCount, int currentPosition) {}
    }
}
