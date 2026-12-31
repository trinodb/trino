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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.connector.TestingColumnHandle;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.buffer.OutputBufferStateMachine;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.buffer.PartitionedOutputBuffer;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.FilterOperator.DynamicRowFilter;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.execution.v2.scheduler.DriverScheduler;
import io.trino.execution.v2.scheduler.DriverScheduler.DownstreamFinishedException;
import io.trino.memory.MemoryPool;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.Split;
import io.trino.metadata.TableHandle;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.DriverContext;
import io.trino.operator.GroupedTopNRowNumberBuilder;
import io.trino.operator.NoChannelGroupByHash;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.OperatorStats;
import io.trino.operator.PageOrdering;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.PartitionFunction;
import io.trino.operator.TaskContext;
import io.trino.operator.TestingSourcePage;
import io.trino.operator.exchange.LocalExchange;
import io.trino.operator.exchange.LocalExchange.LocalExchangeSinkFactory;
import io.trino.operator.exchange.LocalExchangeSink;
import io.trino.operator.exchange.LocalExchangeSource;
import io.trino.operator.output.PagePartitioner;
import io.trino.operator.output.PagePartitionerPool;
import io.trino.operator.output.PartitionedOutputOperator.PartitionedOutputInfo;
import io.trino.operator.output.PositionsAppenderFactory;
import io.trino.operator.project.SelectedPositions;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.split.EmptySplit;
import io.trino.split.PageSourceProvider;
import io.trino.sql.DynamicFilters.Descriptor;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.gen.columnar.ColumnarFilterCompiler;
import io.trino.sql.gen.columnar.DynamicPageFilter;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.TestingSplit;
import io.trino.type.BlockTypeOperators;
import io.trino.util.DynamicFiltersTestUtil.TestingDynamicFilter;
import jakarta.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongPredicate;
import java.util.function.ObjLongConsumer;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Sets.newIdentityHashSet;
import static com.google.common.util.concurrent.Futures.immediateCancelledFuture;
import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.SOURCE_PAGES_VALIDATION_ENABLED;
import static io.trino.SystemSessionProperties.getDynamicRowFilterSelectivityThreshold;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.buffer.PageSplitterUtil.splitAndSerializePage;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.execution.v2.TestingBatches.copy;
import static io.trino.execution.v2.TestingBatches.withAcquired;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.project.PageProcessorMetrics.DYNAMIC_FILTER_OUTPUT_POSITIONS;
import static io.trino.operator.project.PageProcessorMetrics.DYNAMIC_FILTER_TIME;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.StandardErrorCode.GENERIC_EXTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static io.trino.testing.TestingHandles.createTestCatalogHandle;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.util.Collections.nCopies;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.function.UnaryOperator.identity;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
final class TestTableScanBatchSource
{
    private static final PlanNodeId SCAN_ID = new PlanNodeId("scan");
    private static final PlanNodeId ID = new PlanNodeId("batch");
    // each value encodes its row and column, so every read can be checked
    private static final long ROW = 10_000;
    private static final OrderingCompiler ORDERING = new OrderingCompiler(new TypeOperators());
    private static final int TOP_N = 100;
    private static final int TOP_N_PAGES = 64;
    private static final int TOP_N_PAGE_ROWS = 1_024;
    private static final List<ColumnHandle> COLUMNS = ImmutableList.of(new TestingColumnHandle("c0"), new TestingColumnHandle("c1"));
    private static final Symbol C0 = new Symbol(BIGINT, "c0");
    private static final Symbol C1 = new Symbol(BIGINT, "c1");
    private static final Map<Symbol, Integer> LAYOUT = ImmutableMap.of(C0, 0, C1, 1);
    private static final TableScanNode SCAN = new TableScanNode(
            SCAN_ID,
            TEST_TABLE_HANDLE,
            ImmutableList.of(C0, C1),
            ImmutableMap.of(C0, COLUMNS.get(0), C1, COLUMNS.get(1)),
            TupleDomain.all(),
            Optional.empty(),
            false,
            Optional.empty());
    private static final DynamicFilterId FILTER = new DynamicFilterId("df");
    private static final List<Descriptor> DESCRIPTORS = ImmutableList.of(new Descriptor(FILTER, C0.toSymbolReference()));
    private static final Domain BUILD_KEYS = Domain.multipleValues(BIGINT, ImmutableList.of(1L, 3L));
    private static final TupleDomain<ColumnHandle> PREDICATE = TupleDomain.withColumnDomains(ImmutableMap.of(COLUMNS.get(0), BUILD_KEYS));

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-table-scan-batch-%s"));
    private final FairScheduler scheduler = FairScheduler.newInstance(1);
    private final TaskContext task = V2DriverHarness.v2TaskContext(directExecutor(), executor, TEST_SESSION, DataSize.of(8, MEGABYTE));
    private final CountingPageSourceProvider provider = new CountingPageSourceProvider();
    private final TestingDriverControl control = new TestingDriverControl();

    @AfterEach
    void tearDown()
    {
        scheduler.close();
        executor.shutdownNow();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
        assertThat(provider.references()).isZero();
    }

    /**
     * Like {@code SELECT c0, c600, c1199 FROM events WHERE c10 = ? AND c20 = ? LIMIT 5}
     * over 1,200 columns. The predicates decode whole pages, and a reader that
     * accepts the final selections decodes the projected columns only for the
     * rows the limit keeps.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testWideScanDecodesOnlyKeptRows(boolean acceptSelections)
            throws Exception
    {
        DecodingPageSource pageSource = provider.add(new DecodingPageSource(1_200, 1_000, 3).acceptSelections(acceptSelections));
        Operator filter = (input, output) -> {
            Batch first = input.select(matching(input.block(10), row -> row % 4 == 1));
            // like an AND, the second term reads only the rows that pass the first
            return output.emitFinal(first.select(matching(first.block(20), row -> row % 3 == 0)));
        };
        List<Long> rows = new ArrayList<>();
        Sink sink = input -> {
            Block keys = input.block(0);
            Block middle = input.block(600);
            Block last = input.block(1_199);
            for (int position = 0; position < input.positionCount(); position++) {
                long row = row(keys, position);
                rows.add(row);
                assertThat(BIGINT.getLong(middle, position)).isEqualTo(value(row, 600));
                assertThat(BIGINT.getLong(last, position)).isEqualTo(value(row, 1_199));
            }
            return true;
        };
        TestingExchangeDriver run = submit(newDriver(), createFactory(1_200), sink, filter, limit(5));
        run.awaitSuccess();

        assertThat(rows).containsExactly(9L, 21L, 33L, 45L, 57L);
        // the limit stopped the scan before its next read
        assertThat(pageSource.pagesRead()).isOne();
        assertThat(pageSource.selections()).containsExactly(83, 5);
        long kept = acceptSelections ? 5 : 1_000;
        assertThat(pageSource.decodedPositions()).isEqualTo(ImmutableMap.of(0, kept, 10, 1_000L, 20, 1_000L, 600, kept, 1_199, kept));
        assertThat(pageSource.closeCalls()).isOne();
        OperatorStats stats = run.driver().getOperatorStats().getFirst();
        assertThat(stats.getOperatorType()).isEqualTo(TableScanBatchSource.class.getSimpleName());
        assertThat(stats.getPhysicalInputPositions()).isEqualTo(1_000);
        assertThat(stats.getPhysicalInputDataSize().toBytes()).isEqualTo(pageSource.getCompletedBytes());
    }

    @Test
    void testOrdinaryDeliveryLeavesPageWhole()
            throws Exception
    {
        DecodingPageSource pageSource = provider.add(new DecodingPageSource(3, 6, 1).acceptSelections(true));
        Operator branches = (input, output) -> {
            // a subset read, a delivery, then a wider read of the same page
            assertThat(row(input.select(positionsRange(4, 2)).block(1), 0)).isEqualTo(4);
            assertThat(output.emit(input.select(positionsRange(1, 3)))).isTrue();
            assertThat(row(input.block(2), 5)).isEqualTo(5);
            return output.emit(input);
        };
        List<Long> rows = new ArrayList<>();
        Sink sink = input -> {
            Block keys = input.block(0);
            for (int position = 0; position < input.positionCount(); position++) {
                rows.add(row(keys, position));
            }
            return true;
        };
        submit(newDriver(), createFactory(3), sink, branches, limit(10)).awaitSuccess();

        assertThat(rows).containsExactly(1L, 2L, 3L, 0L, 1L, 2L, 3L, 4L, 5L);
        // the limit's final selections never reach the reader
        assertThat(pageSource.selections()).isEmpty();
        assertThat(pageSource.decodedPositions()).isEqualTo(ImmutableMap.of(0, 6L, 1, 6L, 2, 6L));
    }

    @Test
    void testReaderReusesBuffersOnlyAfterReturn()
            throws Exception
    {
        DecodingPageSource pageSource = provider.add(new DecodingPageSource(2, 4, 2).reuseBuffers());
        List<Page> copies = new ArrayList<>();
        List<Block> borrowed = new ArrayList<>();
        Sink sink = input -> {
            borrowed.add(input.block(1));
            copies.add(copy(input));
            return true;
        };
        submit(newDriver(), createFactory(2), sink).awaitSuccess();

        assertThat(copies).hasSize(2);
        for (int page = 0; page < copies.size(); page++) {
            for (int position = 0; position < 4; position++) {
                long row = page * 4L + position;
                assertThat(BIGINT.getLong(copies.get(page).getBlock(0), position)).isEqualTo(value(row, 0));
                assertThat(BIGINT.getLong(copies.get(page).getBlock(1), position)).isEqualTo(value(row, 1));
            }
        }
        // the reader decoded the second page into the first page's buffers
        assertThat(row(borrowed.getFirst(), 0)).isEqualTo(4);
        assertThat(pageSource.decodedPositions()).isEqualTo(ImmutableMap.of(0, 8L, 1, 8L));
    }

    @Test
    void testConnectorDictionariesAreStable()
    {
        ReaderPageSource pageSource = provider.add(new ReaderPageSource());
        pageSource.addPage(createLongsBlock(1, 2), DictionaryBlock.create(2, createLongsBlock(10, 20), new int[] {1, 0}));
        EndpointFactory<Source> factory = createFactory(DynamicFilter.EMPTY, immediateVoidFuture());
        BoundScan scan = bind(factory);
        scan.source().start(Optional.of(split()));
        // a consumer may keep a dictionary the connector lends beyond its call
        List<Boolean> stable = new ArrayList<>();
        scan.source().produce(batch -> stable.add(batch.block(1) instanceof DictionaryBlock dictionary && batch.isStableDictionary(1, dictionary)));
        assertThat(stable).containsExactly(true);
        scan.source().close();
        factory.close();
    }

    // How the connector's wait before the second page ends: the page arrives,
    // the connector fails or reports the end of its data, its failure is
    // translated by getNextSourcePage, the task is cancelled, or the input is
    // pruned
    private enum WaitOutcome
    {
        RESUME,
        FAIL,
        CANCEL,
        EOF,
        TRANSLATED,
        PRUNED,
    }

    @ParameterizedTest
    @EnumSource(WaitOutcome.class)
    void testFlushBeforeWaitingForConnector(WaitOutcome outcome)
            throws Exception
    {
        DecodingPageSource pageSource = provider.add(new DecodingPageSource(1, 2, 2));
        CompletableFuture<Void> ready = new CompletableFuture<>();
        pageSource.blockBeforePage(1, ready);
        if (outcome == WaitOutcome.TRANSLATED) {
            pageSource.translateWaitFailure(failure -> new TrinoException(GENERIC_EXTERNAL_ERROR, "translated connector error", failure));
        }
        SettableFuture<Void> pruned = SettableFuture.create();
        OperatorFactory pruner = new OperatorFactory(1, ID, "pruner", context -> {
            context.pruneInputWhen(pruned);
            return (input, output) -> output.emit(input);
        });
        List<String> events = new ArrayList<>();
        Sink sink = new Sink()
        {
            @Override
            public boolean emit(Batch input)
            {
                events.add("row " + row(input.block(0), 0));
                return true;
            }

            @Override
            public void flush()
            {
                events.add("flush");
            }
        };
        TestingExchangeDriver run = submit(newDriver(), createFactory(1), sink, outcome == WaitOutcome.PRUNED ? ImmutableList.of(pruner) : ImmutableList.of());
        run.assertBlocked(SOURCE);
        // the sink publishes the first page before the wait, and no page stays charged
        assertThat(events).containsExactly("row 0", "flush");
        assertThat(run.driver().getMemoryUsage()).isZero();

        switch (outcome) {
            case RESUME -> {
                ready.complete(null);
                run.awaitSuccess();
                assertThat(events).containsExactly("row 0", "flush", "row 2");
            }
            case FAIL -> {
                ready.completeExceptionally(new RuntimeException("connector failed"));
                assertThatThrownBy(() -> run.done().get(10, SECONDS)).hasRootCauseMessage("connector failed");
            }
            case CANCEL -> {
                run.owner().get(10, SECONDS).cancel();
                assertThatThrownBy(() -> run.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                assertThat(ready.isCancelled()).isFalse();
            }
            case EOF -> {
                // the split finishes normally
                ready.completeExceptionally(new NoSuchElementException("end of stream"));
                run.awaitSuccess();
                assertThat(events).containsExactly("row 0", "flush");
                assertThat(pageSource.pagesRead()).isOne();
            }
            case TRANSLATED -> {
                ready.completeExceptionally(new IllegalStateException("driver boom"));
                assertTrinoExceptionThrownBy(() -> getFutureValue(run.done()))
                        .hasErrorCode(GENERIC_EXTERNAL_ERROR)
                        .hasMessage("translated connector error")
                        .hasCauseInstanceOf(IllegalStateException.class);
                assertThat(events).containsExactly("row 0", "flush");
                assertThat(pageSource.pagesRead()).isOne();
            }
            case PRUNED -> {
                // pruning wakes the wait without cancelling the connector's future
                pruned.set(null);
                run.awaitSuccess();
                assertThat(events).containsExactly("row 0", "flush");
                assertThat(ready.isCancelled()).isFalse();
                assertThat(pageSource.pagesRead()).isOne();
            }
        }
        assertThat(run.driver().getMemoryUsage()).isZero();
        assertThat(pageSource.closeCalls()).isOne();
    }

    private enum Validation
    {
        UNTOUCHED_POISON,
        BAD_TYPE,
        WRONG_ARITY,
    }

    /**
     * The scan declares three bigint columns. Its connector reads column 1 as
     * varchar, and for a wrong arity returns only two columns.
     */
    @ParameterizedTest
    @EnumSource(Validation.class)
    void testSourcePageValidationReadsOnlyLoadedColumns(Validation validation)
            throws Exception
    {
        Session session = Session.builder(TEST_SESSION)
                .setSystemProperty(SOURCE_PAGES_VALIDATION_ENABLED, "true")
                .build();
        TaskContext validating = V2DriverHarness.v2TaskContext(directExecutor(), executor, session);
        int connectorColumns = validation == Validation.WRONG_ARITY ? 2 : 3;
        DecodingPageSource pageSource = provider.add(new DecodingPageSource(connectorColumns, 4, 1).readAsVarchar(1));
        int column = validation == Validation.BAD_TYPE ? 1 : 0;
        List<Long> rows = new ArrayList<>();
        Sink sink = input -> {
            rows.add(row(input.block(column), 0));
            return true;
        };
        TestingExchangeDriver run = submit(newDriver(validating), createFactory(3), sink);

        switch (validation) {
            case UNTOUCHED_POISON -> {
                run.awaitSuccess();
                assertThat(rows).containsExactly(0L);
                // validation never decoded the varchar column
                assertThat(pageSource.decodedPositions()).isEqualTo(ImmutableMap.of(0, 4L));
            }
            case BAD_TYPE -> {
                assertThatThrownBy(() -> run.done().get(10, SECONDS)).cause()
                        .isInstanceOf(TrinoException.class)
                        .hasMessageStartingWith("Bad block type found for context TableScanBatchSource(")
                        .hasMessageContaining("for channel 1 of type bigint");
                assertThat(rows).isEmpty();
                assertThat(pageSource.decodedPositions()).isEqualTo(ImmutableMap.of(1, 4L));
            }
            case WRONG_ARITY -> {
                assertThatThrownBy(() -> run.done().get(10, SECONDS)).cause()
                        .isInstanceOf(TrinoException.class)
                        .hasMessageStartingWith("Invalid number of channels; got 2 expected 3; context=TableScanBatchSource(");
                // the scan rejects the page before lending it
                assertThat(rows).isEmpty();
                assertThat(pageSource.decodedPositions()).isEmpty();
            }
        }
        assertThat(run.driver().getMemoryUsage()).isZero();
        assertThat(validating.getMemoryReservation().toBytes()).isZero();
        assertThat(pageSource.closeCalls()).isOne();
    }

    @Test
    void testChargeFollowsColumnLoads()
            throws Exception
    {
        int rows = 10_000;
        DecodingPageSource pageSource = provider.add(new DecodingPageSource(3, rows, 1));
        long columnBytes = new LongArrayBlock(rows, Optional.empty(), new long[rows]).getRetainedSizeInBytes();
        long oneColumnCharged = roundUp64KiB(columnBytes);
        long twoColumnsCharged = roundUp64KiB(2 * columnBytes);
        DriverContext driver = newDriver();
        List<Long> charges = new ArrayList<>();
        AtomicBoolean loadedSecond = new AtomicBoolean();
        Sink sink = input -> {
            charges.add(scanMemory(driver));
            input.block(0);
            charges.add(scanMemory(driver));
            input.block(1);
            loadedSecond.set(true);
            charges.add(scanMemory(driver));
            return true;
        };

        // room for one column's 64 KiB step, so the second load waits before the sink can use it
        try (MemoryPressureFixture pressure = MemoryPressureFixture.leaving(task, oneColumnCharged + 1)) {
            TestingExchangeDriver run = submit(driver, createFactory(3), sink);
            run.assertBlocked(MEMORY);
            assertThat(loadedSecond).isFalse();
            pressure.relieve();
            run.awaitSuccess();
        }

        assertThat(charges).containsExactly(0L, oneColumnCharged, twoColumnsCharged);
        assertThat(pageSource.decodedPositions()).isEqualTo(ImmutableMap.of(0, (long) rows, 1, (long) rows));
    }

    /**
     * Like {@code SELECT * FROM t WHERE c0 <> 10000 ORDER BY c0, c1, ..., c15 LIMIT 1}
     * over one page of 65,537 rows and a payload column. The filter drops the
     * second row and passes a list of 65,536 positions. TopN loads every sort
     * key before it compares a row, and the scan waits for memory as it charges
     * the last key. While the scan waits, each charge matches its owner, nothing
     * has been compared, and the payload is not loaded. A reader that refuses
     * the selection leaves each key to TopN as a view over the decoded block.
     * The views share one copy of the positions, so the copies do not grow with
     * the number of keys, and TopN charges that copy once while it copies the
     * winner. A reader that accepts the selection returns the narrowed keys
     * themselves.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testTopNKeyViewsShareOneCopyOfPositions(boolean acceptSelections)
            throws Exception
    {
        int pageRows = 65_537;
        int selected = pageRows - 1;
        int keys = 16;
        int lastKey = keys - 1;
        int channels = keys + 1;
        List<Type> types = nCopies(channels, BIGINT);
        List<Integer> sortChannels = IntStream.range(0, keys).boxed().collect(toImmutableList());
        PageOrdering compiled = ORDERING.compilePageOrdering(nCopies(keys, BIGINT), sortChannels, nCopies(keys, ASC_NULLS_FIRST));

        // Nothing is compared before the scan waits. After relief, the first
        // comparison records the keys as TopN compares them, by identity.
        Map<String, Long> observed = new ConcurrentHashMap<>();
        AtomicLong comparisons = new AtomicLong();
        PageWithPositionComparator comparator = compiled.getComparator();
        PageOrdering ordering = PageOrdering.comparatorOnly((left, leftPosition, right, rightPosition) -> {
            if (comparisons.getAndIncrement() == 0) {
                observeKeyViews(ImmutableList.of(left, right), keys, observed);
            }
            return comparator.compareTo(left, leftPosition, right, rightPosition);
        });

        // TopN reserves before it loads the keys: the empty heap and the scratch of the page
        var empty = new GroupedTopNRowNumberBuilder(types, ordering, 1, false, new int[0], new NoChannelGroupByHash());
        long scratch = 3 * sizeOfIntArray(selected) + 3 * sizeOfLongArray(selected) + sizeOfObjectArray(channels) + Page.getInstanceSizeInBytes(channels);
        long topNReserved = empty.getEstimatedSizeInBytes() + scratch;

        // keeps every row but the second, as a list of positions
        var predicate = comparison(NOT_EQUAL, new Reference(BIGINT, "c0"), new Constant(BIGINT, value(1, 0)));
        var functions = new TestingFunctionResolution();
        OperatorFactory filter = FilterOperator.createOperatorFactory(1, ID, functions.getPageFunctionCompiler(), functions.getColumnarFilterCompiler(), TEST_SESSION, predicate, ImmutableMap.of(new Symbol(BIGINT, "c0"), 0));
        OperatorFactory topN = TopNOperator.createOperatorFactory(2, ID, types, sortChannels, 1, ordering);

        // After relief, TopN charges the keys and copies the winner within this pool.
        TaskContext large = V2DriverHarness.v2TaskContext(directExecutor(), executor, TEST_SESSION, DataSize.of(64, MEGABYTE));
        MemoryPool pool = large.getQueryContext().getMemoryPool();
        MemoryPressureFixture pressure = MemoryPressureFixture.on(large);
        // Just before the last key decodes, the hook records what was loaded,
        // and from where, and leaves the pool one free byte. Just before the
        // payload decodes for the copy of the winner, a second hook records
        // what TopN charges.
        DriverContext driver = newDriver(large);
        Map<String, Object> snapshots = new ConcurrentHashMap<>();
        DecodingPageSource pageSource = provider.add(new DecodingPageSource(channels, pageRows, 1).acceptSelections(acceptSelections));
        pageSource.beforeDecoding(lastKey, () -> {
            snapshots.put("hook.decodeOrder", pageSource.decodeOrder());
            snapshots.put("hook.decoded", pageSource.decodedPositions());
            snapshots.put("hook.topNFrames", topNFrames());
            observed.put("hook.comparisons", comparisons.get());
            pageSource.beforeDecoding(keys, () -> {
                snapshots.put("detach.topNFrames", topNFrames());
                observed.put("detach.topN", topNMemory(driver));
            });
            pressure.leave(1);
        });
        List<Long> winners = new ArrayList<>();
        List<Long> payloads = new ArrayList<>();
        Sink sink = input -> {
            for (int position = 0; position < input.positionCount(); position++) {
                winners.add(row(input.block(0), position));
                payloads.add(BIGINT.getLong(input.block(keys), position));
            }
            return true;
        };
        try (pressure) {
            TestingExchangeDriver run = submit(driver, createFactory(channels), sink, ImmutableList.of(filter, topN));
            try {
                run.assertBlocked(MEMORY);
                // The scan waits to charge the last key. Neither the filter nor TopN waits.
                assertThat(memoryFuture(driver, 0)).isEqualTo("blocked");
                assertThat(memoryFuture(driver, 1)).isEqualTo("done");
                assertThat(memoryFuture(driver, 2)).isEqualTo("done");
                long column = columnBytes(acceptSelections ? selected : pageRows);
                long expectedScan = roundUp64KiB(keys * column);
                long lastKeyDelta = expectedScan - roundUp64KiB((keys - 1) * column);
                assertThat(pool.getFreeBytes()).isEqualTo(1 - lastKeyDelta);
                assertThat(pool.getReservedBytes()).isEqualTo(pressure.held() + driver.getMemoryUsage());

                // The scan charges the decoded keys, the filter its positions,
                // and TopN what it reserved before it loaded the keys.
                long scan = scanMemory(driver);
                long filtered = driver.getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque();
                long topNBytes = topNMemory(driver);
                long operators = driver.getV2Accounting().operators().stream()
                        .mapToLong(operator -> operator.operatorMemory().usedBytesOpaque())
                        .sum();
                assertThat(operators).isEqualTo(driver.getMemoryUsage());
                assertThat(scan + filtered + topNBytes).isEqualTo(operators);
                assertThat(scan).isEqualTo(expectedScan);
                // The columnar filter sizes its positions for the page, not for the rows it keeps
                assertThat(filtered).isEqualTo(positionsList(new int[pageRows], 0, selected).getRetainedSizeInBytes());
                assertThat(topNBytes).isEqualTo(topNReserved);

                // TopN loaded the keys in order from its comparison, and the last
                // one waits. Nothing was compared, and the payload is not loaded.
                // The test cannot see the heap here. That no key view or copy of
                // the positions exists yet follows from TopN taking the views
                // only after it loads every key.
                long otherKeys = acceptSelections ? selected : pageRows;
                assertThat(snapshots.get("hook.topNFrames")).isEqualTo(ImmutableList.of("processBorrowed", "process"));
                assertThat(snapshots.get("hook.decodeOrder")).isEqualTo(IntStream.range(0, lastKey).boxed().collect(toImmutableList()));
                assertThat(snapshots.get("hook.decoded")).isEqualTo(keysAndPayload(lastKey, pageRows, otherKeys, 0));
                assertThat(observed).containsEntry("hook.comparisons", 0L);
                assertThat(pageSource.decodeOrder()).isEqualTo(sortChannels);
                assertThat(pageSource.decodedPositions()).isEqualTo(keysAndPayload(keys, pageRows, otherKeys, 0));
                assertThat(pageSource.reads()).isEqualTo(keysAndPayload(keys, acceptSelections ? 2 : 1, 1, 0));
                assertThat(pageSource.selections()).containsExactly(selected);
                assertThat(comparisons).hasValue(0);

                pressure.relieve();
                run.awaitSuccess();
            }
            finally {
                // Reach cleanup even when an assertion above fails.
                pressure.relieve();
                awaitDone(run);
            }
        }

        assertThat(winners).containsExactly(0L);
        assertThat(payloads).containsExactly(value(0, keys));
        assertThat(pageSource.selections()).containsExactly(selected, 1);
        // each column decodes in order, the payload last, and none twice
        assertThat(pageSource.decodeOrder()).isEqualTo(IntStream.range(0, channels).boxed().collect(toImmutableList()));
        assertThat(pageSource.closeCalls()).isOne();
        assertThat(large.getMemoryReservation().toBytes()).isZero();
        assertThat(pool.getReservedBytes()).isZero();
        if (acceptSelections) {
            assertThat(observed).containsEntry("views.count", 0L);
            // The filter decodes c0 whole, the other keys decode for the rows
            // it passes, and the payload only for the winner. After each
            // narrowing the reader serves the keys again without decoding them.
            assertThat(pageSource.decodedPositions()).isEqualTo(keysAndPayload(keys, pageRows, selected, 1));
            assertThat(pageSource.reads()).isEqualTo(keysAndPayload(keys, 3, 2, 1));
        }
        else {
            // every column decodes whole, once
            assertThat(pageSource.decodedPositions()).isEqualTo(keysAndPayload(keys, pageRows, pageRows, pageRows));
            assertThat(pageSource.reads()).isEqualTo(keysAndPayload(keys, 1, 1, 1));
            // every key reaches TopN as a view, and all of them share one copy
            assertThat(observed)
                    .containsEntry("views.count", (long) keys)
                    .containsEntry("views.idArrays", 1L);
        }
        // While it copies the winner, TopN charges what it reserved, the growth
        // of its heap, and its keys, which share only the copy of the positions.
        // Charging that copy once for each key would exceed this.
        assertThat(snapshots.get("detach.topNFrames").toString()).startsWith("[detach, ").endsWith(", processBorrowed, process]");
        long beyondKeys = observed.get("detach.topN") - topNReserved - observed.get("views.partBytes");
        assertThat(beyondKeys).isBetween(0L, sizeOfIntArray(selected) - 1);
    }

    private enum MemoryWait
    {
        GRANTED,
        CANCELLED,
        DOWNSTREAM_FINISHED,
        // the connector's cleanup fails while it unwinds the stop
        DOWNSTREAM_FINISHED_CLEANUP_FAILED,
    }

    /**
     * Like a Parquet reader that knows the size of a read, the connector
     * charges it and waits for memory before decoding, and wraps any failure
     * in its own exception. A stop during that wait still unwinds as a stop.
     */
    @ParameterizedTest
    @EnumSource(MemoryWait.class)
    void testConnectorWaitsForMemoryBeforeDecoding(MemoryWait outcome)
            throws Exception
    {
        RuntimeException cleanupFailure = new RuntimeException("cleanup failed");
        DecodingPageSource pageSource = provider.add(new DecodingPageSource(1, 1_000, 1).waitForMemoryBeforeDecoding());
        if (outcome == MemoryWait.DOWNSTREAM_FINISHED_CLEANUP_FAILED) {
            pageSource.failCleanup(cleanupFailure);
        }
        long readBytes = sizeOfLongArray(1_000);
        SettableFuture<Void> lastReader = SettableFuture.create();
        List<Long> rows = new ArrayList<>();
        EndpointFactory<Source> scan = createFactory(1);
        EndpointFactory<Sink> output = new EndpointFactory<>(1, ID, "sink", context -> new Sink()
        {
            @Override
            public void start()
            {
                context.control().stopWhen(lastReader);
            }

            @Override
            public boolean emit(Batch input)
            {
                rows.add(row(input.block(0), 0));
                return true;
            }
        });
        DriverContext driver = newDriver();

        MemoryPool pool = task.getQueryContext().getMemoryPool();
        LocalMemoryContext pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        try {
            // one byte short of the read
            pressure.setBytes(pool.getFreeBytes() - readBytes + 1);
            TestingExchangeDriver run = TestingExchangeDriver.submit(scheduler, driver, scan, ImmutableList.of(), output, Optional.of(split()), () -> {
                scan.close();
                output.close();
            });
            run.assertBlocked(MEMORY);
            // the connector waits holding only the charge for its read
            assertThat(scanMemory(driver)).isEqualTo(readBytes);
            assertThat(pageSource.decodedPositions()).isEmpty();

            switch (outcome) {
                case GRANTED -> {
                    pressure.setBytes(0);
                    run.awaitSuccess();
                    assertThat(rows).containsExactly(0L);
                }
                case CANCELLED -> {
                    run.owner().get(10, SECONDS).cancel();
                    assertThatThrownBy(() -> run.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                }
                case DOWNSTREAM_FINISHED -> {
                    lastReader.set(null);
                    // a clean stop for the split runner, not a connector failure
                    assertThatThrownBy(() -> run.done().get(10, SECONDS)).cause()
                            .isInstanceOf(DownstreamFinishedException.class)
                            .hasNoSuppressedExceptions();
                }
                case DOWNSTREAM_FINISHED_CLEANUP_FAILED -> {
                    lastReader.set(null);
                    // the stop keeps the failure, so the split runner fails the driver
                    assertThatThrownBy(() -> run.done().get(10, SECONDS)).cause()
                            .isInstanceOf(DownstreamFinishedException.class)
                            .satisfies(stop -> assertThat(stop.getSuppressed()).containsExactly(cleanupFailure));
                }
            }
        }
        finally {
            pressure.close();
        }
        assertThat(driver.getMemoryUsage()).isZero();
        assertThat(pageSource.closeCalls()).isOne();
    }

    private enum Arrival
    {
        // ORDER BY c0: the first page holds every winner
        EARLY_WINNERS(ASC_NULLS_FIRST),
        // ORDER BY c0 DESC: every page replaces all the winners
        REPLACEMENTS(DESC_NULLS_LAST);

        private final SortOrder order;

        Arrival(SortOrder order)
        {
            this.order = order;
        }
    }

    private enum Delivery
    {
        // final deliveries to a reader that accepts selections
        ACCEPTED,
        // final deliveries to a reader that refuses selections
        REFUSED,
        // a non-final delivery, which never permits a selection
        ORDINARY,
    }

    /**
     * Like {@code SELECT c0, c1, c2 FROM t ORDER BY c0 LIMIT 100} over 64 pages
     * of 1,024 rows. An alias of c1 counts the rows TopN copies, apart from the
     * rows the reader decodes, the blocks it is asked for and the selections
     * it is offered.
     */
    @ParameterizedTest
    @EnumSource(Arrival.class)
    void testTopNDecodesPayloadOfCopiedRows(Arrival arrival)
            throws Exception
    {
        Map<Delivery, TopNScan> scans = new EnumMap<>(Delivery.class);
        for (Delivery delivery : Delivery.values()) {
            TopNScan scan = startTopN(arrival, delivery, UnaryOperator.identity());
            scan.run().awaitSuccess();
            assertThat(scan.pageSource().closeCalls()).isOne();
            scans.put(delivery, scan);
        }

        long scannedRows = (long) TOP_N_PAGES * TOP_N_PAGE_ROWS;
        List<Long> winners = switch (arrival) {
            case EARLY_WINNERS -> LongStream.range(0, TOP_N).boxed().toList();
            case REPLACEMENTS -> LongStream.range(0, TOP_N).map(rank -> scannedRows - 1 - rank).boxed().toList();
        };
        int pagesWithWinners = arrival == Arrival.EARLY_WINNERS ? 1 : TOP_N_PAGES;
        TopNScan accepted = scans.get(Delivery.ACCEPTED);
        long scratch = 3 * sizeOfIntArray(TOP_N_PAGE_ROWS) + 3 * sizeOfLongArray(TOP_N_PAGE_ROWS);
        assertThat(accepted.peak()).isGreaterThanOrEqualTo(Collections.max(accepted.memory()) + scratch);
        for (Map.Entry<Delivery, TopNScan> entry : scans.entrySet()) {
            Delivery delivery = entry.getKey();
            TopNScan scan = entry.getValue();
            DecodingPageSource pageSource = scan.pageSource();
            assertThat(scan.rows()).isEqualTo(winners);
            assertThat(scan.copies()).isEqualTo(nCopies(pagesWithWinners, TOP_N));
            assertThat(scan.memory()).hasSize(TOP_N_PAGES).isEqualTo(accepted.memory());
            assertThat(scan.peak()).isEqualTo(accepted.peak());
            // the keys of every row decode once
            if (delivery == Delivery.ACCEPTED) {
                // the reader serves the narrowed keys again without decoding them
                assertThat(pageSource.decodedPositions()).isEqualTo(perColumn(scannedRows, (long) pagesWithWinners * TOP_N));
                assertThat(pageSource.reads()).isEqualTo(perColumn(TOP_N_PAGES + pagesWithWinners, pagesWithWinners));
            }
            else {
                // a copy decodes whole payload pages
                assertThat(pageSource.decodedPositions()).isEqualTo(perColumn(scannedRows, (long) pagesWithWinners * TOP_N_PAGE_ROWS));
                assertThat(pageSource.reads()).isEqualTo(perColumn(TOP_N_PAGES, pagesWithWinners));
            }
            if (delivery == Delivery.ORDINARY) {
                assertThat(pageSource.selections()).isEmpty();
            }
            else {
                assertThat(pageSource.selections()).isEqualTo(nCopies(pagesWithWinners, TOP_N));
            }
        }
    }

    private enum DecodeFailure
    {
        DISCARDED_ROW,
        WINNER,
    }

    @ParameterizedTest
    @EnumSource(DecodeFailure.class)
    void testTopNSurfacesPayloadDecodeFailures(DecodeFailure failure)
            throws Exception
    {
        long row = failure == DecodeFailure.WINNER ? 50 : 500;
        for (Delivery delivery : Delivery.values()) {
            TopNScan scan = startTopN(Arrival.EARLY_WINNERS, delivery, pageSource -> pageSource.failDecoding(2, row));
            if (failure == DecodeFailure.DISCARDED_ROW && delivery == Delivery.ACCEPTED) {
                // a reader that accepts the survivors never decodes the discarded row
                scan.run().awaitSuccess();
                assertThat(scan.rows()).isEqualTo(LongStream.range(0, TOP_N).boxed().toList());
                assertThat(scan.pageSource().decodedPositions()).containsEntry(2, (long) TOP_N);
            }
            else {
                assertThatThrownBy(() -> scan.run().done().get(10, SECONDS)).hasRootCauseMessage("cannot decode row %s of column 2".formatted(row));
                assertThat(scan.rows()).isEmpty();
                assertThat(scan.run().driver().getMemoryUsage()).isZero();
            }
            assertThat(scan.pageSource().closeCalls()).isOne();
        }
    }

    @Test
    void testSplitsShareConnectorStateUntilLastClose()
    {
        TestingDynamicFilter dynamicFilter = new TestingDynamicFilter(1);
        dynamicFilter.update(TupleDomain.withColumnDomains(ImmutableMap.of(COLUMNS.getFirst(), Domain.singleValue(BIGINT, 1L))));
        ReaderPageSource first = provider.add(new ReaderPageSource());
        first.addPage(createLongsBlock(1, 2), createLongsBlock(10, 20));
        first.addPage(createLongsBlock(3), createLongsBlock(30));
        ReaderPageSource second = provider.add(new ReaderPageSource());
        second.addPage(createLongsBlock(4), createLongsBlock(40));

        EndpointFactory<Source> factory = createFactory(dynamicFilter, immediateVoidFuture());
        BoundScan firstScan = bind(factory);
        BoundScan secondScan = bind(factory);
        // no more drivers can bind, but the bound sources keep the connector state
        factory.close();
        assertThat(provider.references()).isEqualTo(2);

        firstScan.source().start(Optional.of(split()));
        assertThat(values(drain(firstScan.source()), 1)).containsExactly(10L, 20L, 30L);
        firstScan.source().close();
        secondScan.source().start(Optional.of(split()));
        assertThat(values(drain(secondScan.source()), 1)).containsExactly(40L);
        secondScan.source().close();

        assertThat(provider.references()).isZero();
        assertThat(provider.dynamicFilters()).containsExactly(dynamicFilter, dynamicFilter);
        assertThat(firstScan.operator().toOperatorStats().getDynamicFilterSplitsProcessed()).isEqualTo(1);
        assertPhysicalInput(firstScan.operator(), first, 3);
        assertPhysicalInput(secondScan.operator(), second, 1);
        assertThat(first.closeCalls()).isEqualTo(1);
        assertThat(second.closeCalls()).isEqualTo(1);
    }

    @Test
    void testCloseWhenFinalSampleFails()
    {
        ReaderPageSource pageSource = provider.add(new ReaderPageSource());
        pageSource.addPage(createLongsBlock(1), createLongsBlock(10));
        pageSource.addPage(createLongsBlock(2), createLongsBlock(20));

        EndpointFactory<Source> factory = createFactory(DynamicFilter.EMPTY, immediateVoidFuture());
        BoundScan scan = bind(factory);
        scan.source().start(Optional.of(split()));
        // the consumer stops after the first page
        List<Page> read = new ArrayList<>();
        scan.source().produce(batch -> withAcquired(batch, acquired -> {
            read.add(copy(acquired));
            return false;
        }));
        assertThat(read).hasSize(1);

        pageSource.failSamplesAndClose();
        assertThatThrownBy(scan.source()::close)
                .hasMessage("sample failed")
                .hasSuppressedException(new IllegalStateException("close failed"));
        assertThat(pageSource.closeCalls()).isEqualTo(1);
        assertThat(provider.references()).isEqualTo(1);
        factory.close();
    }

    @Test
    void testSourcesThatNeverRead()
    {
        // a pipeline that ends without binding a driver still retires its reference
        createFactory(DynamicFilter.EMPTY, immediateVoidFuture()).close();
        assertThat(provider.references()).isZero();

        EndpointFactory<Source> factory = createFactory(DynamicFilter.EMPTY, immediateVoidFuture());

        // a LIMIT 0 closes the source without starting it
        bind(factory).source().close();

        BoundScan empty = bind(factory);
        empty.source().start(Optional.of(new Split(TEST_CATALOG_HANDLE, new EmptySplit(TEST_CATALOG_HANDLE))));
        assertThat(drain(empty.source())).isEmpty();
        empty.source().close();

        try (Source source = bind(factory).source()) {
            assertThatThrownBy(() -> source.start(Optional.empty()))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Table scan requires a split");
        }
        try (Source source = bind(factory).source()) {
            Split foreign = new Split(createTestCatalogHandle("other"), TestingSplit.createLocalSplit());
            assertThatThrownBy(() -> source.start(Optional.of(foreign)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("is not for table");
        }

        factory.close();
        assertThat(provider.references()).isZero();
        assertThat(provider.dynamicFilters()).isEmpty();
    }

    @Test
    void testDynamicFilterDeliveredBeforeStart()
    {
        DynamicFilter dynamicFilter = ScanDynamicFilters.create(task, SCAN, DESCRIPTORS, PLANNER_CONTEXT);
        task.addDynamicFilter(ImmutableMap.of(FILTER, BUILD_KEYS));
        ReaderPageSource pageSource = provider.add(new ReaderPageSource());
        pageSource.addPage(createLongsBlock(1, 2), createLongsBlock(10, 20));
        pageSource.addPage(createLongsBlock(3, 4), createLongsBlock(30, 40));
        TestingSourcePage rejected = pageSource.addPage(createLongsBlock(2, 4), createLongsBlock(50, 60));

        EndpointFactory<Source> factory = createFactory(dynamicFilter, immediateVoidFuture());
        DriverRun run = readSplit(factory, filterC1AboveFifteen(dynamicFilter));
        factory.close();

        // the dynamic filter keeps c0 1 and 3, then c1 > 15 keeps 30
        assertThat(values(run.output(), 1)).containsExactly(30L);
        assertDynamicFilterApplied(run, 2);
        // with no rows left, the static filter does not load its column
        assertThat(rejected.wasLoaded(1)).isFalse();
        assertThat(run.scan().toOperatorStats().getInputPositions()).isEqualTo(6);
        assertPhysicalInput(run.scan(), pageSource, 6);
    }

    @Test
    void testLateDynamicFilterAppliesFromNextSplit()
    {
        DynamicFilter dynamicFilter = ScanDynamicFilters.create(task, SCAN, DESCRIPTORS, PLANNER_CONTEXT);
        ReaderPageSource early = provider.add(new ReaderPageSource());
        early.addPage(createLongsBlock(1, 2), createLongsBlock(10, 20));
        CompletableFuture<Void> ready = new CompletableFuture<>();
        early.blockBeforeNextPage(ready);
        early.addPage(createLongsBlock(3, 4), createLongsBlock(30, 40));
        provider.add(new ReaderPageSource()).addPage(createLongsBlock(1, 2), createLongsBlock(50, 60));
        control.onWait(SOURCE, () -> {
            task.addDynamicFilter(ImmutableMap.of(FILTER, BUILD_KEYS));
            ready.complete(null);
        });

        EndpointFactory<Source> factory = createFactory(dynamicFilter, immediateVoidFuture());
        OperatorFactory filter = filterC1AboveFifteen(dynamicFilter);
        DriverRun first = readSplit(factory, filter);
        DriverRun second = readSplit(factory, filter);
        factory.close();

        // The first split opened the connector before the filter arrived. Only
        // the row filter takes it up, from the next batch.
        assertThat(values(first.output(), 1)).containsExactly(20L, 30L);
        assertThat(first.scan().toOperatorStats().getDynamicFilterSplitsProcessed()).isZero();
        assertThat(values(second.output(), 1)).containsExactly(50L);
        assertThat(provider.predicates()).containsExactly(TupleDomain.all(), PREDICATE);
        assertDynamicFilterApplied(second, 1);
    }

    @Test
    void testEffectCheckDetectsUnboundFilter()
    {
        // created before any scan registered the filter, so it never receives the domain
        DynamicFilter unregistered = task.getLocalDynamicFiltersCollector().createDynamicFilter(DESCRIPTORS, SCAN.getAssignments(), PLANNER_CONTEXT);
        DynamicFilter dynamicFilter = ScanDynamicFilters.create(task, SCAN, DESCRIPTORS, PLANNER_CONTEXT);
        task.addDynamicFilter(ImmutableMap.of(FILTER, BUILD_KEYS));

        assertThatThrownBy(() -> assertDynamicFilterApplied(readOnePage(unregistered, unregistered), 1))
                .hasMessageContaining("connector predicate");
        assertThatThrownBy(() -> assertDynamicFilterApplied(readOnePage(DynamicFilter.EMPTY, dynamicFilter), 1))
                .hasMessageContaining("connector predicate");
        assertThatThrownBy(() -> assertDynamicFilterApplied(readOnePage(dynamicFilter, DynamicFilter.EMPTY), 1))
                .hasMessageContaining("rows selected by dynamic filter");
        assertDynamicFilterApplied(readOnePage(dynamicFilter, dynamicFilter), 1);
    }

    @Test
    void testProbeWaitsForLocalBuild()
    {
        // the join registers the filter it builds, and the coordinator sends the other
        task.getLocalDynamicFiltersCollector().register(ImmutableSet.of(FILTER));
        List<Descriptor> descriptors = ImmutableList.of(DESCRIPTORS.getFirst(), new Descriptor(new DynamicFilterId("remote"), C1.toSymbolReference()));
        DynamicFilter dynamicFilter = ScanDynamicFilters.create(task, SCAN, descriptors, PLANNER_CONTEXT);
        SettableFuture<Void> localBuildReady = SettableFuture.create();
        control.onWait(OPERATOR, () -> {
            assertThat(provider.predicates()).isEmpty();
            // the build delivers its filter before it is ready
            task.addDynamicFilter(ImmutableMap.of(FILTER, BUILD_KEYS));
            localBuildReady.set(null);
        });
        provider.add(new ReaderPageSource()).addPage(createLongsBlock(1, 2), createLongsBlock(20, 30));
        provider.add(new ReaderPageSource()).addPage(createLongsBlock(3, 4), createLongsBlock(40, 50));

        EndpointFactory<Source> factory = createFactory(dynamicFilter, localBuildReady);
        OperatorFactory filter = filterC1AboveFifteen(dynamicFilter);
        DriverRun first = readSplit(factory, filter);
        assertDynamicFilterApplied(first, 1);
        DriverRun later = readSplit(factory, filter);
        assertDynamicFilterApplied(later, 1);
        factory.close();

        assertThat(values(first.output(), 1)).containsExactly(20L);
        assertThat(values(later.output(), 1)).containsExactly(40L);
        // only the first split waited, and neither waited for the remote filter
        assertThat(control.waits(OPERATOR)).isOne();
        assertThat(dynamicFilter.isComplete()).isFalse();
    }

    @Test
    void testFailedBuildNeverOpensScan()
    {
        assertThatThrownBy(() -> startAfterBuild(immediateFailedFuture(new IllegalStateException("build failed"))))
                .hasMessage("build failed");
        assertThatThrownBy(() -> startAfterBuild(immediateCancelledFuture()))
                .isInstanceOf(CancellationException.class);
        assertThat(control.waits(OPERATOR)).isZero();
        assertThat(provider.predicates()).isEmpty();
        assertThat(provider.references()).isZero();
    }

    @Test
    void testScanThatNeedsNoInputDoesNotWaitForBuild()
    {
        // the control fails any wait for the pending build
        EndpointFactory<Source> factory = createFactory(DynamicFilter.EMPTY, SettableFuture.create());
        DriverRun run = readSplit(factory, new OperatorFactory(1, new PlanNodeId("limit"), "LimitOperator", _ -> new LimitOperator(0)));
        factory.close();

        assertThat(run.output()).isEmpty();
        assertThat(provider.predicates()).isEmpty();
        assertThat(provider.references()).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testWaitForLocalBuildFreesOnlySlot(boolean cancel)
            throws Exception
    {
        DynamicFilter dynamicFilter = ScanDynamicFilters.create(task, SCAN, DESCRIPTORS, PLANNER_CONTEXT);
        SettableFuture<Void> localBuildReady = SettableFuture.create();
        provider.add(new ReaderPageSource()).addPage(createLongsBlock(1, 2), createLongsBlock(20, 30));
        EndpointFactory<Source> factory = createFactory(dynamicFilter, localBuildReady);
        List<OperatorFactory> operators = ImmutableList.of(filterC1AboveFifteen(dynamicFilter));
        List<Page> output = new ArrayList<>();
        EndpointFactory<Sink> sink = new EndpointFactory<>(2, ID, "sink", _ -> batch -> output.add(copy(batch)));
        DriverContext driver = newDriver();
        SettableFuture<BlockedReason> blocked = SettableFuture.create();
        AtomicInteger unblocked = new AtomicInteger();
        AtomicReference<DriverScheduler> running = new AtomicReference<>();

        // the scheduler has one slot
        ListenableFuture<Void> probe = scheduler.submit(scheduler.createGroup("probe"), 0, slot -> {
            try (DriverScheduler driverControl = new DriverScheduler(driver, slot, reason -> {
                blocked.set(reason);
                return unblocked::incrementAndGet;
            }, _ -> {})) {
                running.set(driverControl);
                Driver.run(driver, driverControl, factory, operators, sink, Optional.of(split()), () -> {});
            }
        });
        assertThat(blocked.get(10, SECONDS)).isEqualTo(OPERATOR);

        // the build runs on the only slot, which the waiting probe gave up
        scheduler.submit(scheduler.createGroup("build"), 0, _ -> {
            assertThat(provider.predicates()).isEmpty();
            if (cancel) {
                running.get().cancel();
            }
            else {
                task.addDynamicFilter(ImmutableMap.of(FILTER, BUILD_KEYS));
                localBuildReady.set(null);
            }
        }).get(10, SECONDS);

        if (cancel) {
            assertThatThrownBy(() -> probe.get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
            assertThat(provider.predicates()).isEmpty();
            // the other probes still wait for the build
            assertThat(localBuildReady.isDone()).isFalse();
        }
        else {
            probe.get(10, SECONDS);
            assertThat(values(output, 1)).containsExactly(20L);
            assertThat(provider.predicates()).containsExactly(PREDICATE);
        }
        factory.close();
        sink.close();

        assertThat(unblocked).hasValue(1);
        assertThat(driver.getMemoryUsage()).isZero();
        assertThat(provider.references()).isZero();
    }

    @Test
    void testPausesWhileOverBudgetWithReclaimInFlight()
            throws Exception
    {
        ReaderPageSource pageSource = provider.add(new ReaderPageSource());
        pageSource.addPage(createLongsBlock(1, 2), createLongsBlock(10, 20));
        pageSource.addPage(createLongsBlock(3, 4), createLongsBlock(30, 40));

        try (V2DriverHarness harness = V2DriverHarness.create(DataSize.of(16, MEGABYTE), TEST_SESSION, 1)) {
            TaskContext budgeted = harness.budgetedTask(
                    DataSize.of(256, KILOBYTE),
                    DataSize.of(4, MEGABYTE),
                    MaintenanceHeadroom.NONE,
                    new SpillSpaceTracker(DataSize.of(1, GIGABYTE)));
            DynamicQueryBudget budget = budgeted.getQueryContext().getDynamicQueryBudget().orElseThrow();
            LocalMemoryContext ownerMemory = budgeted.aggregateUserMemoryContext().newLocalMemoryContext("owner");
            LocalMemoryContext peerMemory = budgeted.aggregateUserMemoryContext().newLocalMemoryContext("peer");
            // Leave room for the scan's 64 KiB active-page step before the peer pushes over 256 KiB.
            long ownerBytes = DataSize.of(180, KILOBYTE).toBytes();
            ownerMemory.setBytes(ownerBytes);
            AtomicLong reclaimable = new AtomicLong(ownerBytes);
            SettableFuture<Void> reclaimSignaled = SettableFuture.create();
            DynamicQueryBudget.OwnerHandle owner = budget.registerOwner(
                    new SpillableOwner()
                    {
                        @Override
                        public long reclaimableBytes()
                        {
                            return reclaimable.get();
                        }

                        @Override
                        public long reclaim(long targetBytes)
                        {
                            return 0;
                        }
                    },
                    (_, _) -> reclaimSignaled.set(null));

            AtomicInteger delivered = new AtomicInteger();
            EndpointFactory<Source> scanFactory = createFactory(DynamicFilter.EMPTY, immediateVoidFuture());
            EndpointFactory<Sink> sinkFactory = V2DriverHarness.sink(1, _ -> _ -> {
                if (delivered.incrementAndGet() == 1) {
                    // Push used > 256 KiB while budget stays positive (not evacuated) and a reclaim is in flight.
                    peerMemory.setBytes(DataSize.of(100, KILOBYTE).toBytes());
                }
                return true;
            });
            try {
                TestingExchangeDriver running = harness.submit(
                        budgeted.addPipelineContext(0, true, true, false).addDriverContext(),
                        scanFactory,
                        ImmutableList.of(),
                        sinkFactory,
                        Optional.of(split()));

                reclaimSignaled.get(10, SECONDS);
                assertThat(budget.isPaused()).isFalse();
                assertThat(budget.isPausedOrOverBudget()).isTrue();
                // Scan must pause before reading the second page from the connector.
                running.assertBlocked(MEMORY);
                assertThat(delivered).hasValue(1);
                assertThat(pageSource.isFinished()).isFalse();

                reclaimable.set(0);
                ownerMemory.setBytes(0);
                owner.reclaimFinished(ownerBytes);
                running.awaitSuccess();
                assertThat(delivered).hasValue(2);
                assertThat(pageSource.isFinished()).isTrue();
            }
            finally {
                peerMemory.close();
                ownerMemory.close();
                owner.close();
            }
            assertThat(budget.usedBytes()).isZero();
        }
    }

    @Test
    void testMultiColumnLazyPageCoalescesColumnLoadChargesWithinStep()
            throws Exception
    {
        int columns = 16;
        int pages = 10;
        DecodingPageSource pageSource = provider.add(new DecodingPageSource(columns, 128, pages));
        CompletableFuture<Void> blockedOnSecondHalf = new CompletableFuture<>();
        pageSource.blockBeforePage(pages / 2, blockedOnSecondHalf);

        DriverContext driver = newDriver();
        List<Long> nonZeroReserves = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger seen = new AtomicInteger();
        try (MemoryPressureFixture pressure = MemoryPressureFixture.on(task)) {
            pressure.onReserve(pool -> {
                long reserved = pool.getReservedBytes();
                if (reserved > 0) {
                    nonZeroReserves.add(reserved);
                }
            });
            TestingExchangeDriver run = submit(driver, createFactory(columns), input -> {
                for (int column = 0; column < columns; column++) {
                    input.block(column);
                }
                seen.incrementAndGet();
                return true;
            });

            // Between pages and on connector wait, active page is released to zero.
            run.assertBlocked(SOURCE);
            assertThat(seen.get()).isEqualTo(pages / 2);
            assertThat(scanMemory(driver)).isZero();
            // Each 16-column page fits inside one 64 KiB step: 1 reserve per page instead of 16.
            assertThat(nonZeroReserves).containsExactlyElementsOf(nCopies(pages / 2, 65_536L));

            blockedOnSecondHalf.complete(null);
            run.awaitSuccess();
        }
        assertThat(seen.get()).isEqualTo(pages);
        assertThat(nonZeroReserves).containsExactlyElementsOf(nCopies(pages, 65_536L));
        assertThat(scanMemory(driver)).isZero();
    }

    private enum LazyOpenCase
    {
        TASK_OUTPUT,
        PARTITIONED_OUTPUT,
        LOCAL_EXCHANGE,
        SECOND_PAGE,
        PRUNED_WHILE_WAITING,
        EMPTY_SPLIT,
        PRUNED_AT_OPEN,
    }

    @ParameterizedTest
    @EnumSource(LazyOpenCase.class)
    void testScanWaitsForOutputCapacityBeforeOpening(LazyOpenCase testCase)
            throws Exception
    {
        boolean secondPage = testCase == LazyOpenCase.SECOND_PAGE;
        boolean emptySplit = testCase == LazyOpenCase.EMPTY_SPLIT;
        boolean emitsPage = testCase == LazyOpenCase.TASK_OUTPUT || testCase == LazyOpenCase.PARTITIONED_OUTPUT || testCase == LazyOpenCase.LOCAL_EXCHANGE;
        ReaderPageSource pageSource = emptySplit ? null : provider.add(new ReaderPageSource());
        if (pageSource != null && testCase != LazyOpenCase.PRUNED_AT_OPEN) {
            pageSource.addPage(createLongsBlock(1, 2), createLongsBlock(10, 20));
            if (secondPage) {
                pageSource.addPage(createLongsBlock(3, 4), createLongsBlock(30, 40));
            }
        }

        Split scanSplit = emptySplit ? new Split(TEST_CATALOG_HANDLE, new EmptySplit(TEST_CATALOG_HANDLE)) : split();
        SettableFuture<Void> pruned = SettableFuture.create();
        List<OperatorFactory> operators = testCase == LazyOpenCase.PRUNED_WHILE_WAITING
                ? ImmutableList.of(new OperatorFactory(1, ID, "pruner", context -> {
            context.pruneInputWhen(pruned);
            return (input, output) -> output.emit(input);
        }))
                : ImmutableList.of();
        EndpointFactory<Source> scanFactory = createFactory(DynamicFilter.EMPTY, immediateVoidFuture());
        DriverContext driver = newDriver();

        EndpointFactory<Sink> sinkFactory;
        PartitionedOutputBuffer buffer = null;
        OutputBufferId bufferId = new OutputBufferId(0);
        LocalExchangeSource exchangeSource = null;
        if (testCase == LazyOpenCase.LOCAL_EXCHANGE || secondPage) {
            NullSafeHashCompiler hashCompiler = new NullSafeHashCompiler(new TypeOperators());
            LocalExchange exchange = new LocalExchange(
                    new PartitionFunctionProvider(hashCompiler, _ -> {
                        throw new AssertionError("Unexpected connector partitioning");
                    }),
                    TEST_SESSION,
                    1,
                    SINGLE_DISTRIBUTION,
                    OptionalInt.empty(),
                    ImmutableList.of(),
                    ImmutableList.of(),
                    DataSize.ofBytes(1),
                    task.aggregateUserMemoryContext(),
                    hashCompiler,
                    DataSize.of(32, MEGABYTE),
                    () -> task.getMemoryReservation().toBytes());
            exchangeSource = exchange.claimSource().source();
            sinkFactory = LocalExchangeEndpoints.sink(2, ID, exchange, identity());
            LocalExchangeSinkFactory prefillFactory = exchange.createSinkFactory();
            LocalExchangeSink prefill = prefillFactory.createSink();
            prefill.addPage(new Page(createLongsBlock(99), createLongsBlock(99)));
            prefill.finish();
            prefillFactory.close();
        }
        else {
            PagesSerdeFactory serde = createTestingPagesSerdeFactory();
            buffer = new PartitionedOutputBuffer(
                    task.getTaskId().attemptId(),
                    new OutputBufferStateMachine(task.getTaskId(), directExecutor()),
                    PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(bufferId, 0).withNoMoreBufferIds(),
                    DataSize.ofBytes(1),
                    Lazy.from(() -> task.aggregateUserMemoryContext().newLocalMemoryContext("output")),
                    directExecutor());
            ImmutableList.Builder<Slice> serializedPages = ImmutableList.builder();
            splitAndSerializePage(new Page(createLongsBlock(99), createLongsBlock(99)), serde.createSerializer(Optional.empty()), serializedPages::add);
            buffer.enqueue(serializedPages.build());
            assertThat(buffer.isFull().isDone()).isFalse();
            PartitionedOutputBuffer outputBuffer = buffer;
            sinkFactory = testCase == LazyOpenCase.PARTITIONED_OUTPUT
                    ? PartitionedOutputSink.createFactory(
                    2,
                    ID,
                    outputBuffer,
                    identity(),
                    ImmutableList.of(0, 1),
                    new PagePartitionerPool(1, () -> new PagePartitioner(
                            new PartitionFunction()
                            {
                                @Override
                                public int partitionCount()
                                {
                                    return 1;
                                }

                                @Override
                                public int getPartition(Page page, int position)
                                {
                                    return 0;
                                }
                            },
                            ImmutableList.of(0),
                            ImmutableList.of(Optional.empty()),
                            false,
                            OptionalInt.empty(),
                            outputBuffer,
                            serde,
                            ImmutableList.of(BIGINT, BIGINT),
                            DataSize.of(1, MEGABYTE),
                            new PositionsAppenderFactory(new BlockTypeOperators()),
                            Optional.empty(),
                            task.newAggregateMemoryContext(),
                            true)),
                    Futures::immediateVoidFuture,
                    DataSize.of(1, MEGABYTE),
                    Optional.empty(),
                    () -> new PartitionedOutputInfo(0, 0, 0),
                    Optional.empty())
                    : TaskOutputSink.createFactory(2, ID, outputBuffer, identity(), Optional.of(ImmutableList.of(0, 1)), ImmutableList.of(BIGINT, BIGINT), serde, Optional.empty());
        }

        try {
            TestingExchangeDriver run = TestingExchangeDriver.submit(scheduler, driver, scanFactory, operators, sinkFactory, Optional.of(scanSplit), () -> {
                scanFactory.close();
                sinkFactory.close();
            });
            run.assertBlocked(OUTPUT);
            assertThat(provider.predicates()).isEmpty();
            if (testCase == LazyOpenCase.PRUNED_WHILE_WAITING) {
                pruned.set(null);
                assertEventually(() -> assertThat(provider.references()).isZero());
                assertThat(provider.predicates()).isEmpty();
            }
            if (exchangeSource != null) {
                assertThat(exchangeSource.removePage()).isNotNull();
                if (secondPage) {
                    assertEventually(() -> assertThat(driver.getOperatorStats().getLast().getOutputPositions()).isEqualTo(2));
                    run.assertBlocked(OUTPUT);
                    assertThat(pageSource.getMetrics().getMetrics()).containsEntry("pages", new LongCount(1));
                    assertThat(scanMemory(driver)).isZero();
                    assertThat(exchangeSource.removePage().getPositionCount()).isEqualTo(2);
                }
                run.awaitSuccess();
                assertThat(exchangeSource.removePage().getPositionCount()).isEqualTo(2);
            }
            else {
                buffer.acknowledge(bufferId, 1);
                if (emitsPage) {
                    assertThat(buffer.get(bufferId, 1, DataSize.of(1, MEGABYTE)).get(10, SECONDS).serializedPages()).hasSize(1);
                    buffer.acknowledge(bufferId, 2);
                }
                run.awaitSuccess();
            }
        }
        finally {
            if (exchangeSource != null) {
                exchangeSource.close();
            }
            if (buffer != null) {
                buffer.destroy();
            }
        }

        boolean opened = testCase != LazyOpenCase.PRUNED_WHILE_WAITING && !emptySplit;
        assertThat(provider.predicates()).hasSize(opened ? 1 : 0);
        if (pageSource != null) {
            assertThat(pageSource.closeCalls()).isEqualTo(opened ? 1 : 0);
        }
        assertThat(scanMemory(driver)).isZero();
    }

    private static long roundUp64KiB(long bytes)
    {
        return bytes == 0 ? 0 : ((bytes + 65_535L) & ~65_535L);
    }

    private EndpointFactory<Source> createFactory(DynamicFilter dynamicFilter, ListenableFuture<?> localBuildReady)
    {
        return TableScanBatchSource.createOperatorFactory(
                0,
                SCAN_ID,
                (_, _) -> provider.newProvider(),
                TEST_TABLE_HANDLE,
                Optional.empty(),
                COLUMNS,
                ImmutableList.of(BIGINT, BIGINT),
                dynamicFilter,
                newSimpleAggregatedMemoryContext(),
                localBuildReady);
    }

    private void startAfterBuild(ListenableFuture<?> localBuildReady)
    {
        EndpointFactory<Source> factory = createFactory(DynamicFilter.EMPTY, localBuildReady);
        try (Source source = bind(factory).source()) {
            source.start(Optional.of(split()));
        }
        finally {
            factory.close();
        }
    }

    /**
     * Filters c1 > 15, applying the row filter to c0 first.
     */
    private static OperatorFactory filterC1AboveFifteen(DynamicFilter rowFilter)
    {
        DynamicPageFilter pageFilter = new DynamicPageFilter(PLANNER_CONTEXT, TEST_SESSION, SCAN.getAssignments(), LAYOUT, getDynamicRowFilterSelectivityThreshold(TEST_SESSION), true);
        ColumnarFilterCompiler compiler = new ColumnarFilterCompiler(PLANNER_CONTEXT, 0);
        return FilterOperator.createOperatorFactory(
                1,
                ID,
                new TestingFunctionResolution().getPageFunctionCompiler(),
                compiler,
                TEST_SESSION,
                Optional.of(comparison(GREATER_THAN, C1.toSymbolReference(), new Constant(BIGINT, 15L))),
                LAYOUT,
                Optional.of(new DynamicRowFilter(() -> pageFilter.createDynamicPageFilterEvaluator(compiler, rowFilter), 1)));
    }

    private DriverRun readOnePage(DynamicFilter scanFilter, DynamicFilter rowFilter)
    {
        provider.add(new ReaderPageSource()).addPage(createLongsBlock(1, 2), createLongsBlock(20, 30));
        EndpointFactory<Source> factory = createFactory(scanFilter, immediateVoidFuture());
        DriverRun run = readSplit(factory, filterC1AboveFifteen(rowFilter));
        factory.close();
        return run;
    }

    // the row filter runs in the filter after the scan, which reports what it selected
    // and the time of both its filters under the names of a stock page processor
    private void assertDynamicFilterApplied(DriverRun run, long selectedPositions)
    {
        assertThat(provider.predicates().getLast())
                .describedAs("connector predicate")
                .isEqualTo(PREDICATE);
        assertThat(run.scan().toOperatorStats().getDynamicFilterSplitsProcessed())
                .describedAs("dynamic filter splits")
                .isEqualTo(1);
        assertThat(run.filter().toOperatorStats().getMetrics().getMetrics())
                .describedAs("rows selected by dynamic filter")
                .containsKeys("Filter CPU time", DYNAMIC_FILTER_TIME, DYNAMIC_FILTER_OUTPUT_POSITIONS)
                .doesNotContainKey("Projection CPU time")
                .containsEntry(DYNAMIC_FILTER_OUTPUT_POSITIONS, new LongCount(selectedPositions));
    }

    private BoundScan bind(EndpointFactory<Source> factory)
    {
        ExecutionContext context = V2DriverHarness.executionContext(newDriver(), factory.operatorId(), factory.planNodeId(), factory.name(), control);
        return new BoundScan(factory.create(context), context.stats());
    }

    private record BoundScan(Source source, V2OperatorStats operator) {}

    // runs one split through the operators, with a synchronous driver control, and leaves the scan factory open
    private DriverRun readSplit(EndpointFactory<Source> factory, OperatorFactory... operators)
    {
        DriverContext driver = newDriver();
        List<Page> output = new ArrayList<>();
        EndpointFactory<Sink> sink = new EndpointFactory<>(operators.length + 1, ID, "sink", _ -> batch -> output.add(copy(batch)));
        Driver.run(driver, control, factory, ImmutableList.copyOf(operators), sink, Optional.of(split()), () -> {});
        sink.close();
        return new DriverRun(output, driver);
    }

    private record DriverRun(List<Page> output, DriverContext driver)
    {
        V2OperatorStats scan()
        {
            return driver.getV2Accounting().operators().getFirst();
        }

        V2OperatorStats filter()
        {
            return driver.getV2Accounting().operators().get(1);
        }
    }

    private static List<Page> drain(Source source)
    {
        List<Page> pages = new ArrayList<>();
        source.produce(batch -> withAcquired(batch, acquired -> pages.add(copy(acquired))));
        return pages;
    }

    private static List<Long> values(List<Page> pages, int channel)
    {
        ImmutableList.Builder<Long> values = ImmutableList.builder();
        for (Page page : pages) {
            for (int position = 0; position < page.getPositionCount(); position++) {
                values.add(BIGINT.getLong(page.getBlock(channel), position));
            }
        }
        return values.build();
    }

    private static void assertPhysicalInput(V2OperatorStats operator, ReaderPageSource pageSource, long positions)
    {
        OperatorStats stats = operator.toOperatorStats();
        assertThat(stats.getPhysicalInputDataSize().toBytes()).isPositive().isEqualTo(pageSource.getCompletedBytes());
        assertThat(stats.getPhysicalInputPositions()).isEqualTo(positions);
        assertThat(stats.getConnectorMetrics()).isEqualTo(pageSource.getMetrics());
    }

    private TopNScan startTopN(Arrival arrival, Delivery delivery, UnaryOperator<DecodingPageSource> configure)
    {
        DecodingPageSource pageSource = provider.add(configure.apply(new DecodingPageSource(3, TOP_N_PAGE_ROWS, TOP_N_PAGES)
                .reuseBuffers()
                .acceptSelections(delivery != Delivery.REFUSED)));
        DriverContext driver = newDriver();
        List<Long> memory = new ArrayList<>();
        List<Integer> copies = new ArrayList<>();
        List<Long> rows = new ArrayList<>();
        Operator observe = (input, output) -> {
            memory.add(topNMemory(driver));
            Batch counted = input.append(positions -> {
                copies.add(positions.size());
                return input.select(positions).block(1);
            });
            if (delivery == Delivery.ORDINARY) {
                return output.emit(counted);
            }
            return output.emitFinal(counted);
        };
        OperatorFactory topN = TopNOperator.createOperatorFactory(
                2,
                ID,
                nCopies(4, BIGINT),
                ImmutableList.of(0),
                TOP_N,
                ORDERING.compilePageOrdering(ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(arrival.order)));
        Sink sink = input -> {
            Block keys = input.block(0);
            for (int position = 0; position < input.positionCount(); position++) {
                long row = row(keys, position);
                rows.add(row);
                assertThat(BIGINT.getLong(input.block(1), position)).isEqualTo(value(row, 1));
                assertThat(BIGINT.getLong(input.block(2), position)).isEqualTo(value(row, 2));
                assertThat(BIGINT.getLong(input.block(3), position)).isEqualTo(value(row, 1));
            }
            return true;
        };
        TestingExchangeDriver run = submit(driver, createFactory(3), sink, ImmutableList.of(new OperatorFactory(1, ID, "observe", _ -> observe), topN));
        return new TopNScan(pageSource, run, rows, copies, memory);
    }

    private static Map<Integer, Long> perColumn(long keys, long payload)
    {
        return ImmutableMap.of(0, keys, 1, payload, 2, payload);
    }

    // counts by column: the filtered key, the other keys, then the payload unless it is zero
    private static Map<Integer, Long> keysAndPayload(int keys, long filtered, long otherKeys, long payload)
    {
        ImmutableMap.Builder<Integer, Long> counts = ImmutableMap.builder();
        counts.put(0, filtered);
        for (int column = 1; column < keys; column++) {
            counts.put(column, otherKeys);
        }
        if (payload > 0) {
            counts.put(keys, payload);
        }
        return counts.buildOrThrow();
    }

    // Counts the views among the keys of the pages and their separate arrays
    // of ids, and measures the keys counting each shared part once. Keeps no
    // reference to any of them.
    private static void observeKeyViews(List<Page> pages, int keys, Map<String, Long> observed)
    {
        List<Block> blocks = new ArrayList<>();
        Set<int[]> idArrays = newIdentityHashSet();
        Set<Object> parts = newIdentityHashSet();
        long[] partBytes = new long[1];
        long views = 0;
        for (Page page : pages) {
            for (int channel = 0; channel < keys; channel++) {
                Block block = page.getBlock(channel);
                if (blocks.stream().anyMatch(seen -> seen == block)) {
                    continue;
                }
                blocks.add(block);
                block.retainedBytesForEachPart((part, size) -> {
                    if (parts.add(part)) {
                        partBytes[0] += size;
                    }
                });
                if (block instanceof DictionaryBlock view) {
                    views++;
                    idArrays.add(view.getRawIds());
                }
            }
        }
        observed.put("views.count", views);
        observed.put("views.idArrays", (long) idArrays.size());
        observed.put("views.partBytes", partBytes[0]);
    }

    // the methods of TopN on the stack of the calling thread, innermost first
    private static List<String> topNFrames()
    {
        List<String> methods = new ArrayList<>();
        StackWalker.getInstance().forEach(frame -> {
            if (frame.getClassName().equals(TopNOperator.class.getName())) {
                methods.add(frame.getMethodName());
            }
        });
        return methods;
    }

    private static long topNMemory(DriverContext driver)
    {
        return driver.getV2Accounting().operators().get(2).operatorMemory().usedBytesOpaque();
    }

    /**
     * The rows TopN returns, the rows it copies from each page, and its memory
     * before each page.
     */
    private record TopNScan(DecodingPageSource pageSource, TestingExchangeDriver run, List<Long> rows, List<Integer> copies, List<Long> memory)
    {
        long peak()
        {
            return run.driver().getOperatorStats().get(2).getPeakUserMemoryReservation().toBytes();
        }
    }

    private static long scanMemory(DriverContext driver)
    {
        return driver.getV2Accounting().operators().getFirst().operatorMemory().usedBytesOpaque();
    }

    private static long columnBytes(int positions)
    {
        return new LongArrayBlock(positions, Optional.empty(), new long[positions]).getRetainedSizeInBytes();
    }

    private static void awaitDone(TestingExchangeDriver run)
            throws Exception
    {
        if (!run.done().isDone()) {
            run.owner().get(10, SECONDS).cancel();
        }
        try {
            run.done().get(10, SECONDS);
        }
        catch (Exception _) {
            // the outcome is asserted by the caller
        }
    }

    // the future an operator waits on for memory
    private static String memoryFuture(DriverContext driver, int operator)
    {
        return driver.getV2Accounting().operators().get(operator).memoryBlockedFuture().isDone() ? "done" : "blocked";
    }

    private EndpointFactory<Source> createFactory(int columns)
    {
        List<ColumnHandle> handles = IntStream.range(0, columns)
                .mapToObj(column -> (ColumnHandle) new TestingColumnHandle("c" + column))
                .collect(toImmutableList());
        return TableScanBatchSource.createOperatorFactory(
                0,
                SCAN_ID,
                (_, _) -> provider.newProvider(),
                TEST_TABLE_HANDLE,
                Optional.empty(),
                handles,
                nCopies(columns, BIGINT),
                DynamicFilter.EMPTY,
                newSimpleAggregatedMemoryContext());
    }

    private DriverContext newDriver()
    {
        return newDriver(task);
    }

    private static DriverContext newDriver(TaskContext task)
    {
        return task.addPipelineContext(0, true, true, false).addDriverContext();
    }

    private TestingExchangeDriver submit(DriverContext driver, EndpointFactory<Source> scan, Sink sink, Operator... operators)
    {
        ImmutableList.Builder<OperatorFactory> factories = ImmutableList.builder();
        int id = 1;
        for (Operator operator : operators) {
            factories.add(new OperatorFactory(id++, ID, "transform", _ -> operator));
        }
        return submit(driver, scan, sink, factories.build());
    }

    private TestingExchangeDriver submit(DriverContext driver, EndpointFactory<Source> scan, Sink sink, List<OperatorFactory> operators)
    {
        EndpointFactory<Sink> output = new EndpointFactory<>(operators.size() + 1, ID, "sink", _ -> sink);
        return TestingExchangeDriver.submit(scheduler, driver, scan, operators, output, Optional.of(split()), () -> {
            scan.close();
            output.close();
        });
    }

    /**
     * Passes the first rows through a final selection, then stops.
     */
    private static Operator limit(int count)
    {
        return new Operator()
        {
            private int remaining = count;

            @Override
            public long inputDemand(long downstream)
            {
                return Math.min(remaining, downstream);
            }

            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                int rows = Math.min(remaining, input.positionCount());
                remaining -= rows;
                return output.emitFinal(input.select(positionsRange(0, rows))) && remaining > 0;
            }
        };
    }

    private static SelectedPositions matching(Block block, LongPredicate rowPredicate)
    {
        int[] positions = new int[block.getPositionCount()];
        int count = 0;
        for (int position = 0; position < block.getPositionCount(); position++) {
            if (rowPredicate.test(row(block, position))) {
                positions[count++] = position;
            }
        }
        return positionsList(positions, 0, count);
    }

    private static long row(Block block, int position)
    {
        return BIGINT.getLong(block, position) / ROW;
    }

    private static long value(long row, int column)
    {
        return row * ROW + column;
    }

    private static Split split()
    {
        return new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit());
    }

    private static class CountingPageSourceProvider
            implements PageSourceProvider
    {
        private final Queue<ConnectorPageSource> pageSources = new ArrayDeque<>();
        private final List<DynamicFilter> dynamicFilters = new ArrayList<>();
        private final List<TupleDomain<ColumnHandle>> predicates = new ArrayList<>();
        private int references;

        public <T extends ConnectorPageSource> T add(T pageSource)
        {
            pageSources.add(pageSource);
            return pageSource;
        }

        public int references()
        {
            return references;
        }

        // a newly created provider holds one reference
        public PageSourceProvider newProvider()
        {
            references++;
            return this;
        }

        public List<DynamicFilter> dynamicFilters()
        {
            return dynamicFilters;
        }

        // the predicate each page source was created with
        public List<TupleDomain<ColumnHandle>> predicates()
        {
            return predicates;
        }

        @Override
        public ConnectorPageSource createPageSource(
                Session session,
                Split split,
                TableHandle table,
                Optional<ConnectorTableCredentials> tableCredentials,
                List<ColumnHandle> columns,
                DynamicFilter dynamicFilter,
                MemoryContext memoryContext)
        {
            dynamicFilters.add(dynamicFilter);
            predicates.add(dynamicFilter.getCurrentPredicate());
            ConnectorPageSource pageSource = pageSources.remove();
            if (pageSource instanceof DecodingPageSource decoding) {
                decoding.bindMemory(memoryContext);
            }
            return pageSource;
        }

        @Override
        public void retain()
        {
            references++;
        }

        @Override
        public void release()
        {
            checkState(references > 0, "released too often");
            references--;
        }
    }

    /**
     * Like a columnar file reader, decodes a column of the current page when
     * it is first read, and only for the rows of the page's selection. A read
     * from a page the reader has advanced past fails. With reused buffers,
     * each page decodes into the blocks of the previous one.
     */
    private static class DecodingPageSource
            implements ConnectorPageSource
    {
        private final int pageRows;
        private final int pages;
        private final long[] decodedPositions;
        private final long[] reads;
        private final long[][] buffers;
        private final Map<Integer, CompletableFuture<?>> waits = new HashMap<>();
        private UnaryOperator<RuntimeException> waitFailureTranslator = identity();
        private final List<Integer> selections = new ArrayList<>();
        private final List<Integer> decodeOrder = new ArrayList<>();
        private boolean acceptSelections;
        private boolean reuseBuffers;
        private int hookedColumn = -1;
        @Nullable
        private Runnable beforeDecoding;
        private boolean waitForMemory;
        private MemoryContext memory = MemoryContext.NO_LIMIT;
        private long chargedBytes;
        @Nullable
        private RuntimeException cleanupFailure;
        private int varcharColumn = -1;
        private int failingColumn = -1;
        private long failingRow;
        private int pagesRead;
        @Nullable
        private DecodingPage current;
        private long completedBytes;
        private int closeCalls;
        private boolean eof;
        private boolean closed;

        public DecodingPageSource(int columns, int pageRows, int pages)
        {
            this.pageRows = pageRows;
            this.pages = pages;
            this.decodedPositions = new long[columns];
            this.reads = new long[columns];
            this.buffers = new long[columns][];
        }

        public DecodingPageSource acceptSelections(boolean acceptSelections)
        {
            this.acceptSelections = acceptSelections;
            return this;
        }

        public DecodingPageSource reuseBuffers()
        {
            reuseBuffers = true;
            return this;
        }

        // runs once, just before the column is first decoded
        public DecodingPageSource beforeDecoding(int column, Runnable action)
        {
            hookedColumn = column;
            beforeDecoding = action;
            return this;
        }

        // like a file reader that knows the size of a read, charges it and waits for memory before decoding
        public DecodingPageSource waitForMemoryBeforeDecoding()
        {
            waitForMemory = true;
            return this;
        }

        // like a cleanup that fails while the reader unwinds a failed wait
        public void failCleanup(RuntimeException failure)
        {
            cleanupFailure = failure;
        }

        public void bindMemory(MemoryContext memory)
        {
            this.memory = memory;
        }

        // like a connector bug, decodes the column as varchar whatever its declared type
        public DecodingPageSource readAsVarchar(int column)
        {
            varcharColumn = column;
            return this;
        }

        // like a corrupt value, fails whenever the row is decoded in this column
        public DecodingPageSource failDecoding(int column, long row)
        {
            failingColumn = column;
            failingRow = row;
            return this;
        }

        public void blockBeforePage(int page, CompletableFuture<?> ready)
        {
            waits.put(page, ready);
        }

        public void translateWaitFailure(UnaryOperator<RuntimeException> translator)
        {
            waitFailureTranslator = translator;
        }

        public int pagesRead()
        {
            return pagesRead;
        }

        // sizes of the selections offered to the reader
        public List<Integer> selections()
        {
            return selections;
        }

        // rows decoded by each column that was read
        public Map<Integer, Long> decodedPositions()
        {
            return nonZero(decodedPositions);
        }

        // block requests for each column, including those served without decoding
        public Map<Integer, Long> reads()
        {
            return nonZero(reads);
        }

        // the column of each decode, in order
        public List<Integer> decodeOrder()
        {
            return ImmutableList.copyOf(decodeOrder);
        }

        private static Map<Integer, Long> nonZero(long[] counts)
        {
            ImmutableMap.Builder<Integer, Long> result = ImmutableMap.builder();
            for (int column = 0; column < counts.length; column++) {
                if (counts[column] > 0) {
                    result.put(column, counts[column]);
                }
            }
            return result.buildOrThrow();
        }

        public int closeCalls()
        {
            return closeCalls;
        }

        @Override
        public boolean isFinished()
        {
            return closed || eof || pagesRead == pages;
        }

        @Override
        public CompletableFuture<?> isBlocked()
        {
            return waits.getOrDefault(pagesRead, NOT_BLOCKED);
        }

        @Override
        public SourcePage getNextSourcePage()
        {
            CompletableFuture<?> wait = waits.get(pagesRead);
            if (wait != null) {
                try {
                    getFutureValue(wait);
                }
                catch (NoSuchElementException _) {
                    eof = true;
                    return null;
                }
                catch (RuntimeException e) {
                    throw waitFailureTranslator.apply(e);
                }
            }
            current = new DecodingPage(this, pagesRead * pageRows, decodedPositions.length);
            pagesRead++;
            return current;
        }

        private void checkCurrent(DecodingPage page)
        {
            checkState(page == current, "Reader advanced past page");
        }

        private Block decode(DecodingPage page, int column, int[] rows)
        {
            if (column == hookedColumn && beforeDecoding != null) {
                Runnable action = beforeDecoding;
                beforeDecoding = null;
                action.run();
            }
            if (waitForMemory) {
                long bytes = sizeOfLongArray(rows.length);
                memory.setBytes(chargedBytes + bytes);
                try {
                    memory.waitForMemory();
                }
                catch (RuntimeException e) {
                    memory.setBytes(chargedBytes);
                    TrinoException failure = new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to read column " + column, e);
                    if (cleanupFailure != null) {
                        failure.addSuppressed(cleanupFailure);
                    }
                    throw failure;
                }
                chargedBytes += bytes;
            }
            decodedPositions[column] += rows.length;
            decodeOrder.add(column);
            if (column == failingColumn) {
                for (int row : rows) {
                    if (page.firstRow() + row == failingRow) {
                        throw new RuntimeException("cannot decode row %s of column %s".formatted(failingRow, column));
                    }
                }
            }
            Block block;
            if (column == varcharColumn) {
                BlockBuilder builder = VARCHAR.createBlockBuilder(null, rows.length);
                for (int row : rows) {
                    VARCHAR.writeString(builder, String.valueOf(value(page.firstRow() + row, column)));
                }
                block = builder.build();
            }
            else {
                long[] values;
                if (reuseBuffers) {
                    if (buffers[column] == null) {
                        buffers[column] = new long[pageRows];
                    }
                    values = buffers[column];
                }
                else {
                    values = new long[rows.length];
                }
                for (int position = 0; position < rows.length; position++) {
                    values[position] = value(page.firstRow() + rows[position], column);
                }
                block = new LongArrayBlock(rows.length, Optional.empty(), values);
            }
            completedBytes += block.getSizeInBytes();
            return block;
        }

        private boolean trySelect(int size)
        {
            selections.add(size);
            return acceptSelections;
        }

        @Override
        public long getCompletedBytes()
        {
            return completedBytes;
        }

        @Override
        public long getReadTimeNanos()
        {
            return 0;
        }

        @Override
        public void close()
        {
            closeCalls++;
            closed = true;
            current = null;
            chargedBytes = 0;
            memory.setBytes(0);
        }
    }

    private static class DecodingPage
            implements SourcePage
    {
        private final DecodingPageSource reader;
        private final int firstRow;
        private final Block[] blocks;
        // rows of the selection, relative to the first row
        private int[] rows;

        public DecodingPage(DecodingPageSource reader, int firstRow, int columns)
        {
            this.reader = reader;
            this.firstRow = firstRow;
            this.blocks = new Block[columns];
            this.rows = IntStream.range(0, reader.pageRows).toArray();
        }

        public int firstRow()
        {
            return firstRow;
        }

        @Override
        public int getPositionCount()
        {
            return rows.length;
        }

        @Override
        public long getSizeInBytes()
        {
            return Arrays.stream(blocks)
                    .filter(Objects::nonNull)
                    .mapToLong(Block::getSizeInBytes)
                    .sum();
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return Arrays.stream(blocks)
                    .filter(Objects::nonNull)
                    .mapToLong(Block::getRetainedSizeInBytes)
                    .sum();
        }

        @Override
        public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
        {
            for (Block block : blocks) {
                if (block != null) {
                    block.retainedBytesForEachPart(consumer);
                }
            }
        }

        @Override
        public int getChannelCount()
        {
            return blocks.length;
        }

        @Override
        public Block getBlock(int channel)
        {
            // like Parquet, even a loaded block is invalid once the reader advances
            reader.checkCurrent(this);
            reader.reads[channel]++;
            if (blocks[channel] == null) {
                blocks[channel] = reader.decode(this, channel, rows);
            }
            return blocks[channel];
        }

        @Override
        public Page getPage()
        {
            for (int channel = 0; channel < blocks.length; channel++) {
                getBlock(channel);
            }
            return new Page(rows.length, blocks.clone());
        }

        @Override
        public boolean trySelectPositions(int[] positions, int offset, int size)
        {
            reader.checkCurrent(this);
            if (!reader.trySelect(size)) {
                return false;
            }
            selectPositions(positions, offset, size);
            return true;
        }

        @Override
        public void selectPositions(int[] positions, int offset, int size)
        {
            int[] selected = new int[size];
            for (int i = 0; i < size; i++) {
                selected[i] = rows[positions[offset + i]];
            }
            rows = selected;
            for (int channel = 0; channel < blocks.length; channel++) {
                if (blocks[channel] != null) {
                    blocks[channel] = blocks[channel].copyPositions(positions, offset, size);
                }
            }
        }
    }

    /**
     * Returns the pages it was given, and can wait before a page. Its final
     * sample and close can fail.
     */
    private static class ReaderPageSource
            implements ConnectorPageSource
    {
        private final List<TestingSourcePage> pages = new ArrayList<>();
        private final Map<Integer, CompletableFuture<?>> waits = new HashMap<>();
        private int nextPage;
        private boolean closed;
        private int closeCalls;
        private boolean failSamplesAndClose;

        public TestingSourcePage addPage(Block... blocks)
        {
            TestingSourcePage page = new TestingSourcePage(blocks[0].getPositionCount(), blocks);
            pages.add(page);
            return page;
        }

        public void blockBeforeNextPage(CompletableFuture<?> ready)
        {
            waits.put(pages.size(), ready);
        }

        public void failSamplesAndClose()
        {
            failSamplesAndClose = true;
        }

        public int closeCalls()
        {
            return closeCalls;
        }

        @Override
        public boolean isFinished()
        {
            return closed || nextPage == pages.size();
        }

        @Override
        public CompletableFuture<?> isBlocked()
        {
            return waits.getOrDefault(nextPage, NOT_BLOCKED);
        }

        @Override
        public SourcePage getNextSourcePage()
        {
            CompletableFuture<?> wait = waits.get(nextPage);
            if (wait != null) {
                getFutureValue(wait);
            }
            return pages.get(nextPage++);
        }

        @Override
        public long getCompletedBytes()
        {
            checkState(!failSamplesAndClose, "sample failed");
            return pages.subList(0, nextPage).stream()
                    .mapToLong(SourcePage::getSizeInBytes)
                    .sum();
        }

        @Override
        public long getReadTimeNanos()
        {
            return 0;
        }

        @Override
        public Metrics getMetrics()
        {
            return new Metrics(ImmutableMap.of("pages", new LongCount(nextPage)));
        }

        @Override
        public void close()
        {
            closeCalls++;
            closed = true;
            checkState(!failSamplesAndClose, "close failed");
        }
    }

    private static class TestingDriverControl
            implements DriverControl
    {
        private final Map<BlockedReason, Runnable> onWait = new EnumMap<>(BlockedReason.class);
        private final Map<BlockedReason, Integer> waits = new EnumMap<>(BlockedReason.class);

        public void onWait(BlockedReason reason, Runnable onWait)
        {
            this.onWait.put(reason, onWait);
        }

        public int waits(BlockedReason reason)
        {
            return waits.getOrDefault(reason, 0);
        }

        @Override
        public void checkpoint() {}

        @Override
        public void await(ListenableFuture<?> future, BlockedReason reason)
        {
            // like the scheduler, only a pending future blocks, but a done one still reports its failure
            if (!future.isDone()) {
                waits.merge(reason, 1, Integer::sum);
                onWait.getOrDefault(reason, () -> {
                    throw new AssertionError("Unexpected %s wait".formatted(reason));
                }).run();
            }
            getFutureValue(future);
        }

        @Override
        public void observe(ListenableFuture<?> future)
        {
            throw new AssertionError("unexpected observation");
        }
    }
}
