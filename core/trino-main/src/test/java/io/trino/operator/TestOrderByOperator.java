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

import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Longs;
import io.airlift.units.DataSize;
import io.trino.ExceededMemoryLimitException;
import io.trino.RowPagesBuilder;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.OrderByOperator.OrderByOperatorFactory;
import io.trino.spi.Page;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.MaterializedResult;
import io.trino.testing.MaterializedRow;
import io.trino.testing.TestingTaskContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.operator.FlatSortRadixSorter.SMALL_SORT_MAX_ENTRIES;
import static io.trino.operator.OperatorAssertion.assertOperatorEquals;
import static io.trino.operator.OperatorAssertion.finishOperator;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.OperatorAssertion.toPages;
import static io.trino.operator.OperatorAssertion.toPagesPartial;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static io.trino.type.IpAddressType.IPADDRESS;
import static java.lang.String.format;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestOrderByOperator
{
    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
    private final ScheduledExecutorService scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));
    private final TypeOperators typeOperators = new TypeOperators();
    private final FlatSortCodecCompiler flatSortCodecCompiler = new FlatSortCodecCompiler(typeOperators);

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
        List<Page> input = rowPagesBuilder(BIGINT, DOUBLE)
                .addSequencePage(numberOfRows, 0, 0)
                .build();

        OrderByOperatorFactory operatorFactory = new OrderByOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, DOUBLE),
                ImmutableList.of(1),
                10,
                ImmutableList.of(0),
                ImmutableList.of(DESC_NULLS_LAST),
                new PagesIndex.TestingFactory(false),
                spillEnabled,
                Optional.of(spillerFactory),
                new OrderingCompiler(typeOperators),
                flatSortBufferEnabled,
                flatSortCodecCompiler);
        assertSortPath(operatorFactory, flatSortBufferEnabled);

        DriverContext driverContext = createDriverContext(memoryLimit);
        MaterializedResult.Builder expectedBuilder = resultBuilder(DOUBLE);
        for (int i = 0; i < numberOfRows; ++i) {
            expectedBuilder.row((double) numberOfRows - i - 1);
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

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testSingleFieldKey(boolean flatSortBufferEnabled)
    {
        testSingleFieldKey(false, false, 0, flatSortBufferEnabled);
        testSingleFieldKey(true, false, 8, flatSortBufferEnabled);
        testSingleFieldKey(true, true, 8, flatSortBufferEnabled);
        testSingleFieldKey(true, false, 0, flatSortBufferEnabled);
        testSingleFieldKey(true, true, 0, flatSortBufferEnabled);
    }

    private void testSingleFieldKey(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimit, boolean flatSortBufferEnabled)
    {
        List<Page> input = rowPagesBuilder(BIGINT, DOUBLE)
                .row(1L, 0.1)
                .row(2L, 0.2)
                .pageBreak()
                .row(-1L, -0.1)
                .row(4L, 0.4)
                .build();

        OrderByOperatorFactory operatorFactory = new OrderByOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, DOUBLE),
                ImmutableList.of(1),
                10,
                ImmutableList.of(0),
                ImmutableList.of(ASC_NULLS_LAST),
                new PagesIndex.TestingFactory(false),
                spillEnabled,
                Optional.of(new DummySpillerFactory()),
                new OrderingCompiler(typeOperators),
                flatSortBufferEnabled,
                flatSortCodecCompiler);
        assertSortPath(operatorFactory, flatSortBufferEnabled);

        DriverContext driverContext = createDriverContext(memoryLimit);
        MaterializedResult expected = resultBuilder(DOUBLE)
                .row(-0.1)
                .row(0.1)
                .row(0.2)
                .row(0.4)
                .build();

        assertOperatorEquals(operatorFactory, driverContext, input, expected, revokeMemoryWhenAddingPages);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testMultiFieldKey(boolean flatSortBufferEnabled)
    {
        testMultiFieldKey(false, false, 0, flatSortBufferEnabled);
        testMultiFieldKey(true, false, 8, flatSortBufferEnabled);
        testMultiFieldKey(true, true, 8, flatSortBufferEnabled);
        testMultiFieldKey(true, false, 0, flatSortBufferEnabled);
        testMultiFieldKey(true, true, 0, flatSortBufferEnabled);
    }

    private void testMultiFieldKey(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimit, boolean flatSortBufferEnabled)
    {
        List<Page> input = rowPagesBuilder(VARCHAR, BIGINT)
                .row("a", 1L)
                .row("b", 2L)
                .pageBreak()
                .row("b", 3L)
                .row("a", 4L)
                .build();

        OrderByOperatorFactory operatorFactory = new OrderByOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(VARCHAR, BIGINT),
                ImmutableList.of(0, 1),
                10,
                ImmutableList.of(0, 1),
                ImmutableList.of(ASC_NULLS_LAST, DESC_NULLS_LAST),
                new PagesIndex.TestingFactory(false),
                spillEnabled,
                Optional.of(new DummySpillerFactory()),
                new OrderingCompiler(typeOperators),
                flatSortBufferEnabled,
                flatSortCodecCompiler);
        assertSortPath(operatorFactory, flatSortBufferEnabled);

        DriverContext driverContext = createDriverContext(memoryLimit);
        MaterializedResult expected = MaterializedResult.resultBuilder(VARCHAR, BIGINT)
                .row("a", 4L)
                .row("a", 1L)
                .row("b", 3L)
                .row("b", 2L)
                .build();

        assertOperatorEquals(operatorFactory, driverContext, input, expected, revokeMemoryWhenAddingPages);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testReverseOrder(boolean flatSortBufferEnabled)
    {
        testReverseOrder(false, false, 0, flatSortBufferEnabled);
        testReverseOrder(true, false, 8, flatSortBufferEnabled);
        testReverseOrder(true, true, 8, flatSortBufferEnabled);
        testReverseOrder(true, false, 0, flatSortBufferEnabled);
        testReverseOrder(true, true, 0, flatSortBufferEnabled);
    }

    private void testReverseOrder(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimit, boolean flatSortBufferEnabled)
    {
        List<Page> input = rowPagesBuilder(BIGINT, DOUBLE)
                .row(1L, 0.1)
                .row(2L, 0.2)
                .pageBreak()
                .row(-1L, -0.1)
                .row(4L, 0.4)
                .build();

        OrderByOperatorFactory operatorFactory = new OrderByOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, DOUBLE),
                ImmutableList.of(0),
                10,
                ImmutableList.of(0),
                ImmutableList.of(DESC_NULLS_LAST),
                new PagesIndex.TestingFactory(false),
                spillEnabled,
                Optional.of(new DummySpillerFactory()),
                new OrderingCompiler(typeOperators),
                flatSortBufferEnabled,
                flatSortCodecCompiler);
        assertSortPath(operatorFactory, flatSortBufferEnabled);

        DriverContext driverContext = createDriverContext(memoryLimit);
        MaterializedResult expected = resultBuilder(BIGINT)
                .row(4L)
                .row(2L)
                .row(1L)
                .row(-1L)
                .build();

        assertOperatorEquals(operatorFactory, driverContext, input, expected, revokeMemoryWhenAddingPages);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testMemoryLimit(boolean flatSortBufferEnabled)
    {
        List<Page> input = rowPagesBuilder(BIGINT, DOUBLE)
                .row(1L, 0.1)
                .row(2L, 0.2)
                .pageBreak()
                .row(-1L, -0.1)
                .row(4L, 0.4)
                .build();

        DriverContext driverContext = createDriverContextWithQueryMaxMemory(DataSize.ofBytes(10));

        OrderByOperatorFactory operatorFactory = new OrderByOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, DOUBLE),
                ImmutableList.of(1),
                10,
                ImmutableList.of(0),
                ImmutableList.of(ASC_NULLS_LAST),
                new PagesIndex.TestingFactory(false),
                false,
                Optional.of(new DummySpillerFactory()),
                new OrderingCompiler(typeOperators),
                flatSortBufferEnabled,
                flatSortCodecCompiler);
        assertSortPath(operatorFactory, flatSortBufferEnabled);

        assertThatThrownBy(() -> toPages(operatorFactory, driverContext, input))
                .isInstanceOf(ExceededMemoryLimitException.class)
                .hasMessageMatching("Query exceeded per-node memory limit of 10B.*");
    }

    @Test
    public void testFlatSortMemory()
    {
        // enough rows for the radix sort, whose working memory is charged while it sorts
        List<Page> input = rowPagesBuilder(BIGINT, DOUBLE)
                .addSequencePage(5 * SMALL_SORT_MAX_ENTRIES, 0, 0)
                .build();
        OrderByOperatorFactory operatorFactory = new OrderByOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT, DOUBLE),
                ImmutableList.of(1),
                10,
                ImmutableList.of(0),
                ImmutableList.of(DESC_NULLS_LAST),
                new PagesIndex.TestingFactory(false),
                false,
                Optional.empty(),
                new OrderingCompiler(typeOperators),
                true,
                flatSortCodecCompiler);
        // only the flat sort's working memory is required; the pages index's sort key prefixes are optional
        assertSortPath(operatorFactory, true);

        // with memory to spare, the sort charges its working memory while it runs and releases it afterwards
        long ingestedBytes;
        long peakBytes;
        try (OrderByOperator operator = (OrderByOperator) operatorFactory.createOperator(createDriverContextWithQueryMaxMemory(DataSize.of(100, MEGABYTE)))) {
            for (Page page : input) {
                operator.addInput(page);
            }
            OperatorContext operatorContext = operator.getOperatorContext();
            ingestedBytes = operatorContext.getOperatorStats().getUserMemoryReservation().toBytes();
            operator.finish();
            assertThat(operatorContext.getOperatorStats().getUserMemoryReservation().toBytes()).isEqualTo(ingestedBytes);
            peakBytes = operatorContext.getOperatorStats().getPeakUserMemoryReservation().toBytes();
            assertThat(peakBytes).isGreaterThan(ingestedBytes);

            // the sorted rows are released once the output is drained
            finishOperator(operator);
            assertThat(operatorContext.getOperatorStats().getUserMemoryReservation().toBytes()).isZero();
        }

        // a limit that holds the rows but not the sort's working memory fails the sort
        try (OrderByOperator operator = (OrderByOperator) operatorFactory.createOperator(createDriverContextWithQueryMaxMemory(DataSize.ofBytes((ingestedBytes + peakBytes) / 2)))) {
            for (Page page : input) {
                operator.addInput(page);
            }
            assertThatThrownBy(operator::finish)
                    .isInstanceOf(ExceededMemoryLimitException.class)
                    .hasMessageMatching("Query exceeded per-node memory limit of .*");
            // the working memory the sort charged before it failed is returned
            assertThat(operator.getOperatorContext().getOperatorStats().getUserMemoryReservation().toBytes()).isEqualTo(ingestedBytes);
        }
    }

    @Test
    public void testContainerKeysSortWithPagesIndex()
    {
        // a ROW or ARRAY key would be compared by reading each value back into a block, so its rows are sorted with
        // a pages index
        for (Type keyType : ImmutableList.of(new ArrayType(BIGINT), RowType.anonymous(ImmutableList.of(BIGINT)))) {
            List<Page> input = rowPagesBuilder(keyType, BIGINT)
                    .row(ImmutableList.of(2L), 2L)
                    .row(ImmutableList.of(1L), 1L)
                    .pageBreak()
                    .row(ImmutableList.of(3L), 3L)
                    .build();

            OrderByOperatorFactory operatorFactory = new OrderByOperatorFactory(
                    0,
                    new PlanNodeId("test"),
                    ImmutableList.of(keyType, BIGINT),
                    ImmutableList.of(1),
                    10,
                    ImmutableList.of(0),
                    ImmutableList.of(ASC_NULLS_LAST),
                    new PagesIndex.TestingFactory(false),
                    false,
                    Optional.empty(),
                    new OrderingCompiler(typeOperators),
                    true,
                    flatSortCodecCompiler);
            assertSortPath(operatorFactory, false);

            MaterializedResult expected = resultBuilder(BIGINT)
                    .row(1L)
                    .row(2L)
                    .row(3L)
                    .build();
            assertOperatorEquals(operatorFactory, createDriverContext(0), input, expected, false);
        }
    }

    @Test
    public void testFlatSortSpillsWhenWorkingMemoryDoesNotFit()
    {
        IpAddressKeyInput input = ipAddressKeyInput();
        DummySpillerFactory spillerFactory = new DummySpillerFactory();
        OrderByOperatorFactory operatorFactory = ipAddressKeyOperatorFactory(spillerFactory);

        long ingestedBytes;
        try (OrderByOperator operator = (OrderByOperator) operatorFactory.createOperator(createDriverContextWithQueryMaxMemory(DataSize.of(100, MEGABYTE)))) {
            for (Page page : input.pages()) {
                operator.addInput(page);
            }
            OperatorContext operatorContext = operator.getOperatorContext();
            ingestedBytes = operatorContext.getOperatorStats().getRevocableMemoryReservation().toBytes();
            // with memory to spare, the rows and the sort's working memory are reserved as user memory, and only the
            // working memory is given back after the sort
            operator.finish();
            assertThat(operatorContext.getOperatorStats().getUserMemoryReservation().toBytes()).isEqualTo(ingestedBytes);
            assertThat(operatorContext.getOperatorStats().getRevocableMemoryReservation().toBytes()).isZero();
            assertThat(operatorContext.getOperatorStats().getPeakUserMemoryReservation().toBytes()).isGreaterThan(ingestedBytes);
            assertThat(spillerFactory.getSpillsCount()).isZero();
        }

        // a limit that holds the rows but not the sort's working memory spills the rows rather than failing the sort
        List<Page> pages = toPages(operatorFactory, createDriverContextWithQueryMaxMemory(DataSize.ofBytes(ingestedBytes + 1)), input.pages(), false);
        assertThat(toMaterializedResult(ImmutableList.of(BIGINT), pages).getMaterializedRows()).isEqualTo(input.expected());
        assertThat(spillerFactory.getSpillsCount()).isPositive();
    }

    @Test
    public void testFlatSortSpillsWithoutUserMemory()
    {
        IpAddressKeyInput input = ipAddressKeyInput();
        DummySpillerFactory spillerFactory = new DummySpillerFactory();
        OrderByOperatorFactory operatorFactory = ipAddressKeyOperatorFactory(spillerFactory);

        // another operator holds user memory up to just under the limit, so a revoke must sort without user memory
        DataSize queryMaxMemory = DataSize.of(100, MEGABYTE);
        DriverContext driverContext = createDriverContextWithQueryMaxMemory(queryMaxMemory);
        LocalMemoryContext otherOperatorMemory = driverContext.addOperatorContext(1, new PlanNodeId("other"), "other").localUserMemoryContext();
        try (OrderByOperator operator = (OrderByOperator) operatorFactory.createOperator(driverContext)) {
            otherOperatorMemory.setBytes(queryMaxMemory.toBytes() - 1024);
            toPagesPartial(operator, input.pages().subList(0, 1).iterator(), true);
            assertThat(spillerFactory.getSpillsCount()).isEqualTo(1);

            // the rest of the rows stay in the buffer, and the sorted rows are merged with the spilled ones
            otherOperatorMemory.setBytes(0);
            toPagesPartial(operator, input.pages().subList(1, 2).iterator(), false);
            List<Page> pages = finishOperator(operator);
            assertThat(toMaterializedResult(ImmutableList.of(BIGINT), pages).getMaterializedRows()).isEqualTo(input.expected());
            assertThat(spillerFactory.getSpillsCount()).isEqualTo(1);
            OperatorStats operatorStats = operator.getOperatorContext().getOperatorStats();
            assertThat(operatorStats.getUserMemoryReservation().toBytes()).isZero();
            assertThat(operatorStats.getRevocableMemoryReservation().toBytes()).isZero();
        }
    }

    /**
     * Rows with an IPADDRESS sort key, which has no sort key prefix, so the flat sort compares rows, which takes working
     * memory for every row (its row ids, 4 bytes a row). The rows are in two pages, and the expected output is the
     * sorted BIGINT column.
     */
    private static IpAddressKeyInput ipAddressKeyInput()
    {
        int rows = 10_000;
        RowPagesBuilder pagesBuilder = rowPagesBuilder(IPADDRESS, BIGINT);
        MaterializedResult.Builder expectedBuilder = resultBuilder(BIGINT);
        for (int i = 0; i < rows; i++) {
            if (i == rows / 2) {
                pagesBuilder.pageBreak();
            }
            long value = i * 7919L % rows;
            // the address whose big-endian bytes start with the value
            pagesBuilder.row(wrappedBuffer(Arrays.copyOf(Longs.toByteArray(value), 16)), value);
            expectedBuilder.row((long) i);
        }
        return new IpAddressKeyInput(pagesBuilder.build(), expectedBuilder.build().getMaterializedRows());
    }

    private record IpAddressKeyInput(List<Page> pages, List<MaterializedRow> expected) {}

    /**
     * A spilling flat sort of {@link #ipAddressKeyInput()} by its IPADDRESS key, which outputs only the BIGINT column.
     */
    private OrderByOperatorFactory ipAddressKeyOperatorFactory(DummySpillerFactory spillerFactory)
    {
        OrderByOperatorFactory operatorFactory = new OrderByOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(IPADDRESS, BIGINT),
                ImmutableList.of(1),
                10,
                ImmutableList.of(0),
                ImmutableList.of(ASC_NULLS_LAST),
                new PagesIndex.TestingFactory(false),
                true,
                Optional.of(spillerFactory),
                new OrderingCompiler(typeOperators),
                true,
                flatSortCodecCompiler);
        assertSortPath(operatorFactory, true);
        return operatorFactory;
    }

    private void assertSortPath(OrderByOperatorFactory operatorFactory, boolean flatSortBufferEnabled)
    {
        try (OrderByOperator operator = (OrderByOperator) operatorFactory.createOperator(createDriverContext(0))) {
            assertThat(operator.usesFlatSortBuffer()).isEqualTo(flatSortBufferEnabled);
        }
    }

    private DriverContext createDriverContextWithQueryMaxMemory(DataSize queryMaxMemory)
    {
        return createTaskContext(executor, scheduledExecutor, TEST_SESSION, queryMaxMemory)
                .addPipelineContext(0, true, true, false)
                .addDriverContext();
    }

    private DriverContext createDriverContext(long memoryLimit)
    {
        return TestingTaskContext.builder(executor, scheduledExecutor, TEST_SESSION)
                .setMemoryPoolSize(succinctBytes(memoryLimit))
                .build()
                .addPipelineContext(0, true, true, false)
                .addDriverContext();
    }
}
