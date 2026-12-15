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
import com.google.common.collect.ImmutableMap;
import io.airlift.testing.TestingTicker;
import io.airlift.units.DataSize;
import io.trino.SequencePageBuilder;
import io.trino.Session;
import io.trino.block.BlockAssertions;
import io.trino.connector.CatalogServiceProvider;
import io.trino.connector.TestingColumnHandle;
import io.trino.execution.TestingPageSourceProvider;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Split;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.index.PageRecordSet;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.PageProcessor;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.operator.project.TestPageProcessor.LazyPagePageProjection;
import io.trino.operator.project.TestPageProcessor.SelectAllFilter;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.FixedPageSource;
import io.trino.spi.connector.RecordPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.split.PageSourceManager;
import io.trino.split.PageSourceProvider;
import io.trino.sql.gen.ExpressionCompiler;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.gen.columnar.ColumnarFilterCompiler;
import io.trino.sql.gen.columnar.PageFilterEvaluator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import io.trino.testing.TestingSplit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.testing.Closeables.closeAllRuntimeException;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestScanFilterAndProjectOperator
{
    private final Session session = TEST_SESSION;

    private ExecutorService executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
    private ScheduledExecutorService scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));
    private QueryRunner runner;
    private ExpressionCompiler expressionCompiler;

    @BeforeAll
    public final void initTestFunctions()
    {
        runner = new StandaloneQueryRunner(session);
        FunctionManager functionManager = runner.getPlannerContext().getFunctionManager();
        expressionCompiler = new ExpressionCompiler(
                new PageFunctionCompiler(functionManager, runner.getPlannerContext().getMetadata(), runner.getPlannerContext().getTypeManager(), 0),
                new ColumnarFilterCompiler(runner.getPlannerContext(), 0));
    }

    @AfterAll
    public void tearDown()
    {
        closeAllRuntimeException(runner);
        runner = null;

        executor.shutdownNow();
        executor = null;
        scheduledExecutor.shutdownNow();
        scheduledExecutor = null;
    }

    @Test
    public void testPageSource()
            throws Exception
    {
        Page input = SequencePageBuilder.createSequencePage(ImmutableList.of(VARCHAR), 10_000, 0);
        DriverContext driverContext = newDriverContext();

        Reference col0 = new Reference(VARCHAR, "$col_0");
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(VARCHAR, "$col_0"), 0);
        List<Expression> projections = ImmutableList.of(col0);
        Supplier<PageProcessor> pageProcessor = expressionCompiler.compilePageProcessor(TEST_SESSION, Optional.empty(), projections, layout);

        ScanFilterAndProjectOperator.ScanFilterAndProjectOperatorFactory factory = new ScanFilterAndProjectOperator.ScanFilterAndProjectOperatorFactory(
                0,
                new PlanNodeId("test"),
                new PlanNodeId("0"),
                (_, _) -> (_, _, _, _, _, _, memoryContext) -> new FixedPageSource(ImmutableList.of(input), memoryContext),
                _ -> pageProcessor.get(),
                TEST_TABLE_HANDLE,
                Optional.empty(),
                ImmutableList.of(),
                DynamicFilter.EMPTY,
                ImmutableList.of(VARCHAR),
                DataSize.ofBytes(0),
                0,
                newSimpleAggregatedMemoryContext());

        try (SourceOperator operator = factory.createOperator(driverContext)) {
            operator.addSplit(new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit()));
            operator.noMoreSplits();

            MaterializedResult expected = toMaterializedResult(ImmutableList.of(VARCHAR), ImmutableList.of(input));
            MaterializedResult actual = toMaterializedResult(ImmutableList.of(VARCHAR), toPages(operator));

            assertThat(actual).containsExactlyElementsOf(expected);
        }
    }

    @Test
    public void testSharedMemoryReleasedWithLastReference()
            throws Exception
    {
        AggregatedMemoryContext scanMemoryContext = newSimpleAggregatedMemoryContext();
        PageSourceProvider pageSourceProvider = createPageSourceProvider(scanMemoryContext);

        Reference col0 = new Reference(BIGINT, "$col_0");
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0);
        Supplier<PageProcessor> pageProcessor = expressionCompiler.compilePageProcessor(TEST_SESSION, Optional.empty(), ImmutableList.of(col0), layout);

        ScanFilterAndProjectOperator.ScanFilterAndProjectOperatorFactory factory = new ScanFilterAndProjectOperator.ScanFilterAndProjectOperatorFactory(
                0,
                new PlanNodeId("test"),
                new PlanNodeId("0"),
                (_, _) -> pageSourceProvider,
                _ -> pageProcessor.get(),
                TEST_TABLE_HANDLE,
                Optional.empty(),
                ImmutableList.of(new TestingColumnHandle("col0")),
                DynamicFilter.EMPTY,
                ImmutableList.of(BIGINT),
                DataSize.ofBytes(0),
                0,
                newSimpleAggregatedMemoryContext());

        SourceOperator operator = factory.createOperator(newDriverContext());
        operator.addSplit(new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit()));
        operator.noMoreSplits();
        toPages(operator);
        assertThat(scanMemoryContext.getBytes()).isEqualTo(1024);

        operator.close();
        assertThat(scanMemoryContext.getBytes()).isEqualTo(1024);

        factory.noMoreOperators();
        assertThat(scanMemoryContext.getBytes()).isEqualTo(0);
    }

    private static PageSourceProvider createPageSourceProvider(AggregatedMemoryContext scanMemoryContext)
    {
        return new PageSourceManager(CatalogServiceProvider.singleton(TEST_CATALOG_HANDLE, memoryContext -> {
            memoryContext.setBytes(1024);
            return new TestingPageSourceProvider();
        }))
                .createPageSourceProvider(TEST_CATALOG_HANDLE, scanMemoryContext);
    }

    @Test
    public void testPageSourceMergeOutput()
            throws Exception
    {
        List<Page> input = rowPagesBuilder(BIGINT)
                .addSequencePage(100, 0)
                .addSequencePage(100, 0)
                .addSequencePage(100, 0)
                .addSequencePage(100, 0)
                .build();

        Reference col0 = new Reference(BIGINT, "$col_0");
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0);
        Expression filter = call(
                new TestingFunctionResolution(runner).resolveOperator(EQUAL, ImmutableList.of(BIGINT, BIGINT)),
                col0,
                new Constant(BIGINT, 10L));
        List<Expression> projections = ImmutableList.of(col0);
        Supplier<PageProcessor> pageProcessor = expressionCompiler.compilePageProcessor(TEST_SESSION, Optional.of(filter), projections, layout);

        ScanFilterAndProjectOperator.ScanFilterAndProjectOperatorFactory factory = new ScanFilterAndProjectOperator.ScanFilterAndProjectOperatorFactory(
                0,
                new PlanNodeId("test"),
                new PlanNodeId("0"),
                (_, _) -> (_, _, _, _, _, _, memoryContext) -> new FixedPageSource(input, memoryContext),
                _ -> pageProcessor.get(),
                TEST_TABLE_HANDLE,
                Optional.empty(),
                ImmutableList.of(),
                DynamicFilter.EMPTY,
                ImmutableList.of(BIGINT),
                DataSize.of(64, KILOBYTE),
                2,
                newSimpleAggregatedMemoryContext());

        try (SourceOperator operator = factory.createOperator(newDriverContext())) {
            operator.addSplit(new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit()));
            operator.noMoreSplits();

            List<Page> actual = toPages(operator);
            assertThat(actual).hasSize(1);

            Page expected = rowPagesBuilder(BIGINT)
                    .row(10L)
                    .row(10L)
                    .row(10L)
                    .row(10L)
                    .buildPage();

            assertPageEquals(ImmutableList.of(BIGINT), actual.get(0), expected);
        }
    }

    @Test
    public void testPageSourceLazyLoad()
            throws Exception
    {
        Block inputBlock = BlockAssertions.createLongSequenceBlock(0, 100);
        // If column 1 is loaded, test will fail
        TestingSourcePage input = new TestingSourcePage(100, inputBlock, null);
        DriverContext driverContext = newDriverContext();

        PageProcessor pageProcessor = new PageProcessor(Optional.of(new PageFilterEvaluator(new SelectAllFilter())), ImmutableList.of(new LazyPagePageProjection()));

        ScanFilterAndProjectOperator.ScanFilterAndProjectOperatorFactory factory = new ScanFilterAndProjectOperator.ScanFilterAndProjectOperatorFactory(
                0,
                new PlanNodeId("test"),
                new PlanNodeId("0"),
                (_, _) -> (_, _, _, _, _, _, _) -> new SinglePagePageSource(input),
                _ -> pageProcessor,
                TEST_TABLE_HANDLE,
                Optional.empty(),
                ImmutableList.of(),
                DynamicFilter.EMPTY,
                ImmutableList.of(BIGINT),
                DataSize.ofBytes(0),
                0,
                newSimpleAggregatedMemoryContext());

        try (SourceOperator operator = factory.createOperator(driverContext)) {
            operator.addSplit(new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit()));
            operator.noMoreSplits();

            MaterializedResult expected = toMaterializedResult(ImmutableList.of(BIGINT), ImmutableList.of(new Page(inputBlock)));
            MaterializedResult actual = toMaterializedResult(ImmutableList.of(BIGINT), toPages(operator));

            assertThat(actual).containsExactlyElementsOf(expected);
        }
    }

    @Test
    public void testRecordCursorSource()
            throws Exception
    {
        Page input = SequencePageBuilder.createSequencePage(ImmutableList.of(VARCHAR), 10_000, 0);
        DriverContext driverContext = newDriverContext();

        Reference col0 = new Reference(VARCHAR, "$col_0");
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(VARCHAR, "$col_0"), 0);
        List<Expression> projections = ImmutableList.of(col0);
        Supplier<PageProcessor> pageProcessor = expressionCompiler.compilePageProcessor(TEST_SESSION, Optional.empty(), projections, layout);

        ScanFilterAndProjectOperator.ScanFilterAndProjectOperatorFactory factory = new ScanFilterAndProjectOperator.ScanFilterAndProjectOperatorFactory(
                0,
                new PlanNodeId("test"),
                new PlanNodeId("0"),
                (_, _) -> (_, _, _, _, _, _, memoryContext) -> new RecordPageSource(new PageRecordSet(ImmutableList.of(VARCHAR), input), memoryContext),
                _ -> pageProcessor.get(),
                TEST_TABLE_HANDLE,
                Optional.empty(),
                ImmutableList.of(),
                DynamicFilter.EMPTY,
                ImmutableList.of(VARCHAR),
                DataSize.ofBytes(0),
                0,
                newSimpleAggregatedMemoryContext());

        try (SourceOperator operator = factory.createOperator(driverContext)) {
            operator.addSplit(new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit()));
            operator.noMoreSplits();

            MaterializedResult expected = toMaterializedResult(ImmutableList.of(VARCHAR), ImmutableList.of(input));
            MaterializedResult actual = toMaterializedResult(ImmutableList.of(VARCHAR), toPages(operator));

            assertThat(actual).containsExactlyElementsOf(expected);
        }
    }

    @Test
    public void testRecordMaterializedBytes()
    {
        Block block = createIntsBlock(1, 2, 3);
        SourcePage page = new TestingSourcePage(3, block, block, block);

        page.getBlock(1);

        AtomicLong sizeInBytes = new AtomicLong();
        ScanFilterAndProjectOperator.ProcessedBytesMonitor monitor = new ScanFilterAndProjectOperator.ProcessedBytesMonitor(page, sizeInBytes::getAndAdd);

        assertThat(sizeInBytes.get()).isEqualTo(block.getSizeInBytes() * 1);

        page.getBlock(2);
        monitor.update();
        assertThat(sizeInBytes.get()).isEqualTo(block.getSizeInBytes() * 2);

        page.getBlock(1);
        monitor.update();
        assertThat(sizeInBytes.get()).isEqualTo(block.getSizeInBytes() * 2);

        page.getBlock(0);
        monitor.update();
        assertThat(sizeInBytes.get()).isEqualTo(block.getSizeInBytes() * 3);
    }

    @Test
    public void testYieldingBetweenSlowSmallBatches()
            throws Exception
    {
        DriverContext driverContext = newDriverContext();
        TestingTicker ticker = new TestingTicker();
        AtomicInteger evaluatedRows = new AtomicInteger();
        PageProjection slowSmallProjection = new PageProjection()
        {
            @Override
            public boolean isDeterministic()
            {
                return false;
            }

            @Override
            public InputChannels getInputChannels()
            {
                return new InputChannels(0);
            }

            @Override
            public Block project(ConnectorSession session, SourcePage page, SelectedPositions selectedPositions)
            {
                page.getBlock(0);
                if (evaluatedRows.addAndGet(selectedPositions.size()) == 1) {
                    driverContext.getYieldSignal().forceYieldForTesting();
                }
                ticker.increment(200, MILLISECONDS);
                BlockBuilder builder = BOOLEAN.createFixedSizeBlockBuilder(selectedPositions.size());
                for (int i = 0; i < selectedPositions.size(); i++) {
                    BOOLEAN.writeBoolean(builder, true);
                }
                return builder.build();
            }
        };

        PageProcessor pageProcessor = new PageProcessor(
                Optional.empty(),
                Optional.empty(),
                ImmutableList.of(slowSmallProjection),
                OptionalInt.of(1),
                ticker);
        List<Page> input = rowPagesBuilder(BIGINT).addSequencePage(10, 0).build();
        ScanFilterAndProjectOperator.ScanFilterAndProjectOperatorFactory factory = new ScanFilterAndProjectOperator.ScanFilterAndProjectOperatorFactory(
                0,
                new PlanNodeId("test"),
                new PlanNodeId("0"),
                (_, _) -> (_, _, _, _, _, _, memoryContext) -> new FixedPageSource(input, memoryContext),
                _ -> pageProcessor,
                TEST_TABLE_HANDLE,
                Optional.empty(),
                ImmutableList.of(),
                DynamicFilter.EMPTY,
                ImmutableList.of(BOOLEAN),
                DataSize.of(64, KILOBYTE),
                10,
                newSimpleAggregatedMemoryContext());

        try (SourceOperator operator = factory.createOperator(driverContext)) {
            operator.addSplit(new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit()));
            operator.noMoreSplits();

            // Yields after the first 1-row batch even though MergePages wants 10 rows
            assertThat(operator.getOutput()).isNull();
            assertThat(evaluatedRows.get()).isEqualTo(1);

            driverContext.getYieldSignal().resetYieldForTesting();
            List<Page> pages = toPages(operator);
            assertThat(evaluatedRows.get()).isEqualTo(10);
            assertThat(pages).extracting(Page::getPositionCount).containsExactly(10);
        }
    }

    private static List<Page> toPages(Operator operator)
    {
        ImmutableList.Builder<Page> outputPages = ImmutableList.builder();

        // read output until input is needed or operator is finished
        int nullPages = 0;
        while (!operator.isFinished()) {
            Page outputPage = operator.getOutput();
            if (outputPage == null) {
                // break infinite loop due to null pages
                assertThat(nullPages < 1_000_000)
                        .describedAs("Too many null pages; infinite loop?")
                        .isTrue();
                nullPages++;
            }
            else {
                outputPages.add(outputPage);
                nullPages = 0;
            }
        }

        return outputPages.build();
    }

    private DriverContext newDriverContext()
    {
        return createTaskContext(executor, scheduledExecutor, TEST_SESSION)
                .addPipelineContext(0, true, true, false)
                .addDriverContext();
    }

    public static class SinglePagePageSource
            implements ConnectorPageSource
    {
        private SourcePage page;

        public SinglePagePageSource(SourcePage page)
        {
            this.page = page;
        }

        @Override
        public void close()
        {
            page = null;
        }

        @Override
        public long getCompletedBytes()
        {
            return 0;
        }

        @Override
        public long getReadTimeNanos()
        {
            return 0;
        }

        @Override
        public boolean isFinished()
        {
            return page == null;
        }

        @Override
        public SourcePage getNextSourcePage()
        {
            SourcePage page = this.page;
            if (page == null) {
                return null;
            }
            this.page = null;
            return page;
        }
    }
}
