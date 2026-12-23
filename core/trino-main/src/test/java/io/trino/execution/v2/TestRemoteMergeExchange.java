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

import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.trino.FeaturesConfig.DataIntegrityVerification;
import io.trino.exchange.DirectExchangeInput;
import io.trino.exchange.SpoolingExchangeInput;
import io.trino.execution.StageId;
import io.trino.execution.TaskFailureListener;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode;
import io.trino.execution.v2.memory.DynamicQueryBudget.OwnerHandle;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.ReclaimPriority;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.memory.MemoryPool;
import io.trino.memory.QueryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.Split;
import io.trino.operator.DirectExchangeClient;
import io.trino.operator.DirectExchangeClient.FetchGate;
import io.trino.operator.DirectExchangeClientSupplier;
import io.trino.operator.DriverContext;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.ExchangeCreditController;
import io.trino.operator.PipelineContext;
import io.trino.operator.RetryPolicy;
import io.trino.operator.StreamingDirectExchangeBuffer;
import io.trino.operator.TaskContext;
import io.trino.operator.TestingExchangeHttpClientHandler;
import io.trino.operator.TestingTaskBuffer;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.exchange.ExchangeId;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.split.RemoteSplit;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SequencePageBuilder.createSequencePage;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.cache.SafeCaches.buildNonEvictableCacheWithWeakInvalidateAll;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.operator.ExchangeOperator.REMOTE_CATALOG_HANDLE;
import static io.trino.operator.PageAssertions.assertSameDataInOrder;
import static io.trino.operator.RetryPolicy.NONE;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.util.Ciphers.createRandomAesEncryptionKey;
import static io.trino.util.Ciphers.serializeAesEncryptionKey;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
@Timeout(30)
public class TestRemoteMergeExchange
{
    private static final PlanNodeId SOURCE_ID = new PlanNodeId("merge");
    private static final TaskId FIRST = new TaskId(new StageId("query", 1), 0, 0);
    private static final TaskId SECOND = new TaskId(new StageId("query", 1), 1, 0);
    private static final TaskId EMPTY = new TaskId(new StageId("query", 1), 2, 0);
    private static final List<Type> TYPES = ImmutableList.of(VARCHAR, BIGINT);
    private static final PagesSerdeFactory SERDE = createTestingPagesSerdeFactory(LZ4);
    private static final OrderingCompiler ORDERING = new OrderingCompiler(new TypeOperators());

    private record Stream(StreamingDirectExchangeBuffer buffer, LocalMemoryContext memory, TaskFailureListener failure) {}

    private final ExecutorService httpExecutor = newFixedThreadPool(2, daemonThreadsNamed("test-remote-merge-http-%s"));
    private final ScheduledExecutorService executor = newScheduledThreadPool(2, daemonThreadsNamed("test-remote-merge-%s"));
    private final FairScheduler scheduler = FairScheduler.newInstance(1);
    // Direct exchange remains unencrypted even if a key is present for external storage.
    private final TaskContext task = v2TaskContext(directExecutor(), executor, TEST_SESSION.withExchangeEncryption(serializeAesEncryptionKey(createRandomAesEncryptionKey())));
    private final PipelineContext pipeline = task.addPipelineContext(0, true, true, false);
    private final LoadingCache<TaskId, TestingTaskBuffer> upstream = buildNonEvictableCacheWithWeakInvalidateAll(
            CacheBuilder.newBuilder(), CacheLoader.from(TestingTaskBuffer::new));
    private final TestingExchangeHttpClientHandler handler = new TestingExchangeHttpClientHandler(upstream, SERDE);
    private final AtomicInteger gets = new AtomicInteger();
    private final TestingHttpClient http = new TestingHttpClient(request -> {
        if (request.getMethod().equals("GET")) {
            gets.incrementAndGet();
        }
        return handler.handle(request);
    }, httpExecutor);
    private final List<Stream> streams = new ArrayList<>();
    private final DirectExchangeClientSupplier clients = (_, _, _, memory, failure, retry) -> {
        assertThat(retry).isEqualTo(NONE);
        // A single response exhausts this stream's credit.
        var buffer = new StreamingDirectExchangeBuffer(executor, DataSize.ofBytes(1));
        streams.add(new Stream(buffer, memory, failure));
        return new DirectExchangeClient(
                "localhost",
                DataIntegrityVerification.ABORT,
                buffer,
                DataSize.of(2, MEGABYTE),
                DataSize.of(4, MEGABYTE),
                3,
                new Duration(10, SECONDS),
                false,
                http,
                executor,
                memory,
                executor,
                failure);
    };
    private final RemoteMergeExchange exchange = new RemoteMergeExchange(
            task,
            SOURCE_ID,
            clients,
            SERDE,
            TYPES,
            ORDERING.compilePageWithPositionComparator(TYPES, ImmutableList.of(0, 1), ImmutableList.of(DESC_NULLS_LAST, ASC_NULLS_LAST)));
    private final EndpointFactory<Source> factory = exchange.source(0);

    @AfterEach
    public void tearDown()
    {
        factory.close();
        scheduler.close();
        // Drain HTTP requests while DELETE responses can still schedule callbacks.
        httpExecutor.close();
        http.close();
        executor.close();
    }

    @Test
    public void testWaitForAllStreamsAndTheirHeads()
            throws Exception
    {
        upstream.getUnchecked(FIRST).addPages(rowPagesBuilder(TYPES)
                .row("O", 2)
                .row("O", 4)
                .pageBreak()
                .row("F", 1)
                .row(null, 3)
                .build(), true);
        exchange.addSplit(split(FIRST));
        assertBuffered(1);
        List<Page> pages = new ArrayList<>();
        var reader = read(TestingBatches.collectPages(pages));
        reader.assertBlocked(SOURCE);
        var source = reader.driver().getV2Accounting().operators().getFirst();
        assertThat(source.toOperatorStats().getInternalNetworkInputPositions()).isZero();

        // The factory has closed, but the reader must still admit both late locations.
        upstream.getUnchecked(EMPTY).addPages(ImmutableList.of(), true);
        exchange.addSplit(split(EMPTY));
        exchange.addSplit(split(SECOND));
        exchange.noMoreSplits();
        assertThat(streams).hasSize(3);
        assertEventually(() -> assertThat(source.toOperatorStats().getInternalNetworkInputPositions()).isEqualTo(2));
        reader.assertBlocked(SOURCE);
        assertThat(source.toOperatorStats().getOutputPositions()).isZero();

        upstream.getUnchecked(SECOND).addPages(rowPagesBuilder(TYPES)
                .row("P", 1)
                .row("O", 2)
                .row("O", null)
                .pageBreak()
                .row("F", 2)
                .row(null, 1)
                .build(), true);
        reader.awaitSuccess();
        assertSameDataInOrder(TYPES, pages, rowPagesBuilder(TYPES)
                .row("P", 1)
                .row("O", 2)
                .row("O", 2)
                .row("O", 4)
                .row("O", null)
                .row("F", 1)
                .row("F", 2)
                .row(null, 1)
                .row(null, 3)
                .build());
        assertThat(source.toOperatorStats().getInternalNetworkInputPositions()).isEqualTo(9);
        assertThat(task.getAbandonedRemoteSources()).isEmpty();
        assertReleased();
    }

    private enum Outcome
    {
        DRAIN,
        STOP,
        CANCEL,
        FAIL,
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    public void testCreditAndCleanup(Outcome outcome)
            throws Exception
    {
        // This stream alone could fill an output page. Its first row still loses to the delayed head.
        int rows = 100_000;
        Page large = new Page(
                RunLengthEncodedBlock.create(VARCHAR, utf8Slice("O"), rows),
                createSequencePage(ImmutableList.of(BIGINT), rows).getBlock(0));
        Page next = rowPagesBuilder(TYPES).row("O", rows).buildPage();
        Page last = rowPagesBuilder(TYPES).row("O", rows + 1).buildPage();
        upstream.getUnchecked(FIRST).addPages(ImmutableList.of(large, next, last), true);
        exchange.addSplit(split(FIRST));
        exchange.addSplit(split(SECOND));
        exchange.noMoreSplits();
        assertBuffered(1);

        var credit = SettableFuture.<Void>create();
        List<Page> pages = new ArrayList<>();
        var output = new EndpointFactory<Sink>(1, SOURCE_ID, "output", context -> batch -> {
            pages.add(batch.stablePage());
            context.await(credit, OUTPUT);
            return outcome != Outcome.STOP;
        });
        var reader = read(output);
        reader.assertBlocked(SOURCE);
        assertThat(reader.driver().getOperatorStats().getLast().getInputPositions()).isZero();
        Page smaller = rowPagesBuilder(TYPES).row("P", 1).buildPage();
        upstream.getUnchecked(SECOND).addPage(smaller, true);
        reader.assertBlocked(OUTPUT);
        // The merge consumed the next head, returning one credit. The third page remains queued.
        Stream first = streams.getFirst();
        assertEventually(() -> {
            assertThat(first.buffer().getBufferedPageCount()).isOne();
            assertThat(first.memory().getBytes()).isEqualTo(first.buffer().getRetainedSizeInBytes()).isPositive();
            long retained = reader.driver().getMemoryUsage();
            assertThat(retained).isGreaterThan(large.getSizeInBytes());
            assertThat(task.getMemoryReservation().toBytes()).isEqualTo(first.memory().getBytes() + retained);
            assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isEqualTo(first.memory().getBytes() + retained);
        });
        scheduler.submit(scheduler.createGroup("peer"), 0, _ -> {}).get(10, SECONDS);
        switch (outcome) {
            case DRAIN -> {
                credit.set(null);
                reader.awaitSuccess();
                assertSameDataInOrder(TYPES, pages, ImmutableList.of(smaller, large, next, last));
            }
            case STOP -> {
                credit.set(null);
                reader.awaitSuccess();
                assertThat(pages).hasSize(1);
                assertThat(VARCHAR.getSlice(pages.getFirst().getBlock(0), 0).toStringUtf8()).isEqualTo("P");
            }
            case CANCEL -> cancel(reader);
            case FAIL -> {
                var failure = new IllegalStateException("failed while waiting for output");
                first.failure().onTaskFailed(FIRST, failure);
                assertThatThrownBy(() -> reader.done().get(10, SECONDS)).cause().isSameAs(failure);
            }
        }
        credit.set(null);
        assertThat(reader.driver().getMemoryUsage()).isZero();
        assertReleased();
    }

    @Test
    public void testLateClientFailureAfterSourceClose()
            throws Exception
    {
        upstream.getUnchecked(FIRST).addPage(rowPagesBuilder(TYPES).row("O", 1).buildPage(), true);
        exchange.addSplit(split(FIRST));
        exchange.noMoreSplits();
        var credit = SettableFuture.<Void>create();
        var reader = read(new EndpointFactory<>(1, SOURCE_ID, "output", context -> new Sink()
        {
            @Override
            public boolean emit(Batch batch)
            {
                return true;
            }

            @Override
            public void finish()
            {
                context.await(credit, OUTPUT);
            }
        }));
        // The driver releases its input before finishing downstream.
        reader.assertBlocked(OUTPUT);
        assertReleased();
        streams.getFirst().failure().onTaskFailed(FIRST, new IllegalStateException("late callback"));
        credit.set(null);
        reader.awaitSuccess();
    }

    @Test
    public void testFailureIsNotEndOfInput()
            throws Exception
    {
        exchange.addSplit(split(FIRST));
        exchange.noMoreSplits();
        var reader = read(_ -> {
            throw new AssertionError("Unexpected page");
        });
        reader.assertBlocked(SOURCE);
        var failure = new IllegalStateException("stream failed");
        streams.getFirst().buffer().taskFailed(FIRST, failure);
        assertThatThrownBy(() -> reader.done().get(10, SECONDS)).cause().isSameAs(failure);
        assertThat(reader.driver().getMemoryUsage()).isZero();
        assertReleased();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testCloseBeforeAllSplits(boolean bindReader)
            throws Exception
    {
        upstream.getUnchecked(FIRST).addPage(rowPagesBuilder(TYPES).row("F", 1).buildPage(), true);
        upstream.getUnchecked(SECOND).addPage(rowPagesBuilder(TYPES).row("O", 2).buildPage(), true);
        exchange.addSplit(split(FIRST));
        exchange.addSplit(split(SECOND));
        assertBuffered(2);
        if (bindReader) {
            var reader = read(_ -> true);
            reader.assertBlocked(SOURCE);
            cancel(reader);
        }
        else {
            factory.close();
        }
        assertThat(task.getAbandonedRemoteSources()).containsExactly(SOURCE_ID);
        exchange.addSplit(split(EMPTY));
        exchange.noMoreSplits();
        assertThat(streams).hasSize(2);
        assertReleased();
    }

    @Test
    public void testReaderKeepsCreditBudgetAfterFactoryCloses()
            throws Exception
    {
        // the clients of the merge share one credit controller, whose budget the reader keeps after the factory that bound it
        // closes, until the reader closes, when the credit its closing clients release goes to no other client
        ExchangeCreditController creditController = ExchangeCreditController.createOrdered(DataSize.of(1, MEGABYTE).toBytes());
        List<Optional<ExchangeCreditController>> passedControllers = new ArrayList<>();
        DirectExchangeClientSupplier mergeClients = new DirectExchangeClientSupplier()
        {
            @Override
            public DirectExchangeClient get(QueryId queryId, ExchangeId exchangeId, Span parentSpan, LocalMemoryContext memoryContext, TaskFailureListener taskFailureListener, RetryPolicy retryPolicy)
            {
                throw new UnsupportedOperationException("a merge passes its credit controller");
            }

            @Override
            public Optional<ExchangeCreditController> createMergeCreditController()
            {
                return Optional.of(creditController);
            }

            @Override
            public DirectExchangeClient get(
                    QueryId queryId,
                    ExchangeId exchangeId,
                    Span parentSpan,
                    LocalMemoryContext memoryContext,
                    TaskFailureListener taskFailureListener,
                    RetryPolicy retryPolicy,
                    Optional<ExchangeCreditController> mergeCreditController)
            {
                passedControllers.add(mergeCreditController);
                return clients.get(queryId, exchangeId, parentSpan, memoryContext, taskFailureListener, retryPolicy);
            }
        };
        RemoteMergeExchange merge = new RemoteMergeExchange(
                task,
                SOURCE_ID,
                mergeClients,
                SERDE,
                TYPES,
                ORDERING.compilePageWithPositionComparator(TYPES, ImmutableList.of(0, 1), ImmutableList.of(DESC_NULLS_LAST, ASC_NULLS_LAST)));
        EndpointFactory<Source> mergeFactory = merge.source(0);
        Page page = rowPagesBuilder(TYPES).row("O", 1).buildPage();
        upstream.getUnchecked(FIRST).addPage(page, true);
        merge.addSplit(split(FIRST));
        assertThat(passedControllers).containsExactly(Optional.of(creditController));

        List<Page> pages = new ArrayList<>();
        var reader = read(pipeline.addDriverContext(), mergeFactory, new EndpointFactory<>(1, SOURCE_ID, "output", _ -> TestingBatches.collectPages(pages)));
        reader.assertBlocked(SOURCE);
        // the factory closed once it bound the reader, and the credit of a page announced now is still granted
        assertThat(grantsCredit(creditController)).isTrue();

        merge.noMoreSplits();
        reader.awaitSuccess();
        assertSameDataInOrder(TYPES, pages, ImmutableList.of(page));
        assertThat(grantsCredit(creditController)).isFalse();
        assertReleased();
    }

    @Test
    public void testNoStreams()
            throws Exception
    {
        var reader = read(_ -> {
            throw new AssertionError("Unexpected page");
        });
        reader.assertBlocked(SOURCE);
        exchange.noMoreSplits();
        reader.awaitSuccess();
        assertThat(streams).isEmpty();
        assertThat(task.getAbandonedRemoteSources()).isEmpty();
        assertReleased();
    }

    @Test
    public void testOnlyOneReaderCanOwnTheStreams()
            throws Exception
    {
        var firstOutput = new EndpointFactory<Sink>(1, SOURCE_ID, "first", _ -> _ -> true);
        var reader = TestingExchangeDriver.submit(scheduler, pipeline.addDriverContext(), factory, firstOutput, firstOutput::close);
        reader.assertBlocked(SOURCE);
        try (var secondOutput = new EndpointFactory<Sink>(1, SOURCE_ID, "second", _ -> _ -> true)) {
            var second = read(secondOutput);
            assertThatThrownBy(() -> second.done().get(10, SECONDS)).cause().hasMessage("Remote merge requires exactly one reader");
        }
        factory.close();
        exchange.noMoreSplits();
        reader.awaitSuccess();
        assertReleased();
    }

    @Test
    public void testRejectUnsupportedAndDuplicateInputs()
    {
        assertThatThrownBy(() -> exchange.addSplit(new Split(REMOTE_CATALOG_HANDLE, new RemoteSplit(new SpoolingExchangeInput(ImmutableList.of(), Optional.empty())))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(streams).isEmpty();
        exchange.addSplit(split(FIRST));
        assertThatThrownBy(() -> exchange.addSplit(split(FIRST))).isInstanceOf(IllegalArgumentException.class);
        exchange.noMoreSplits();
        assertThatThrownBy(() -> exchange.addSplit(split(SECOND))).isInstanceOf(IllegalStateException.class);
        factory.close();
        assertThat(streams).hasSize(1);
        assertReleased();
    }

    @Test
    public void testFetchGateWiringFromQueryBudget()
            throws Exception
    {
        TaskContext v2Task = budgetedTask();
        DynamicQueryBudget budget = v2Task.getQueryContext().getDynamicQueryBudget().orElseThrow();
        budget.setBudget(0, ReclaimPriority.EVACUATION);

        StreamingDirectExchangeBuffer gatedBuffer = new StreamingDirectExchangeBuffer(executor, DataSize.of(1, MEGABYTE));
        RemoteMergeExchange gatedMerge = new RemoteMergeExchange(
                v2Task,
                new PlanNodeId("gated-merge"),
                (_, _, _, memory, failure, _) -> new DirectExchangeClient(
                        "localhost",
                        DataIntegrityVerification.ABORT,
                        gatedBuffer,
                        DataSize.of(1, MEGABYTE),
                        DataSize.of(2, MEGABYTE),
                        1,
                        new Duration(10, SECONDS),
                        false,
                        http,
                        executor,
                        memory,
                        executor,
                        failure),
                SERDE,
                TYPES,
                ORDERING.compilePageWithPositionComparator(TYPES, ImmutableList.of(0, 1), ImmutableList.of(ASC_NULLS_LAST, DESC_NULLS_LAST)));
        EndpointFactory<Source> gatedFactory = gatedMerge.source(10);
        try {
            upstream.getUnchecked(FIRST).addPage(rowPagesBuilder(TYPES).row("A", 1).buildPage(), true);
            gatedMerge.addSplit(split(FIRST));
            gatedMerge.noMoreSplits();
            executor.submit(() -> {}).get(10, SECONDS);
            assertThat(gets).hasValue(0);

            budget.setBudget(DataSize.of(1, MEGABYTE).toBytes(), ReclaimPriority.ROUTINE);
            assertEventually(() -> assertThat(gatedBuffer.getBufferedPageCount()).isEqualTo(1));
            assertThat(gets.get()).isGreaterThanOrEqualTo(1);
        }
        finally {
            gatedFactory.close();
        }
        assertThat(v2Task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    private enum GateState
    {
        CLOSED,
        OVER_BUDGET_NO_OWNER,
        OVER_BUDGET_RECLAIMING,
        PAUSED,
    }

    @ParameterizedTest
    @EnumSource(GateState.class)
    public void testClosedGateFetchesNothingAndMergeResumes(GateState state)
            throws Exception
    {
        TaskContext v2Task = budgetedTask();
        DynamicQueryBudget budget = v2Task.getQueryContext().getDynamicQueryBudget().orElseThrow();
        AtomicBoolean open = new AtomicBoolean(true);
        SettableFuture<Void> reopened = SettableFuture.create();
        AtomicInteger gateWaits = new AtomicInteger();
        FetchGate gate = RemoteExchange.fetchGateForTask(v2Task);
        if (state == GateState.CLOSED) {
            // The gate closes on its own while the query stays within its budget.
            gate = new FetchGate()
            {
                @Override
                public boolean isOpen()
                {
                    return open.get();
                }

                @Override
                public ListenableFuture<Void> whenOpen()
                {
                    gateWaits.incrementAndGet();
                    return reopened;
                }
            };
        }
        RemoteMergeExchange merge = new RemoteMergeExchange(v2Task, SOURCE_ID, clients, SERDE, TYPES, ORDERING.compilePageWithPositionComparator(ImmutableList.of(BIGINT), ImmutableList.of(1), ImmutableList.of(ASC_NULLS_LAST)), gate);
        // Each stream buffers its first page, which sorts before everything left upstream.
        upstream.getUnchecked(FIRST).addPages(rowPagesBuilder(TYPES).row("A", 1).row("A", 3).pageBreak().row("A", 5).row("A", 7).build(), true);
        upstream.getUnchecked(SECOND).addPages(rowPagesBuilder(TYPES).row("A", 2).row("A", 4).pageBreak().row("A", 6).row("A", 8).build(), true);
        merge.addSplit(split(FIRST));
        merge.addSplit(split(SECOND));
        merge.noMoreSplits();
        assertBuffered(v2Task, 2);
        int fetched = gets.get();
        List<Long> buffered = streams.stream().map(stream -> stream.memory().getBytes()).collect(toImmutableList());

        LocalMemoryContext ownerMemory = v2Task.aggregateUserMemoryContext().newLocalMemoryContext("owner");
        AtomicLong reclaimable = new AtomicLong();
        OwnerHandle owner = null;
        switch (state) {
            case CLOSED -> open.set(false);
            case OVER_BUDGET_NO_OWNER -> {
                // Only the exchange's own buffers, which nothing can reclaim, hold the query over budget.
                budget.setBudget(1, ReclaimPriority.EVACUATION);
                assertThat(budget.usedBytes()).isGreaterThan(budget.budgetBytes());
                assertThat(budget.isPausedOrOverBudget()).isFalse();
            }
            case OVER_BUDGET_RECLAIMING -> {
                reclaimable.set(DataSize.of(64, KILOBYTE).toBytes());
                ownerMemory.setBytes(reclaimable.get());
                SettableFuture<Void> reclaimSignaled = SettableFuture.create();
                owner = budget.registerOwner(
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
                // As a controller shrink does, ask the owner for everything it holds.
                budget.setBudget(budget.usedBytes() - reclaimable.get(), ReclaimPriority.EVACUATION);
                reclaimSignaled.get(10, SECONDS);
                assertThat(budget.isPaused()).isFalse();
                assertThat(budget.isPausedOrOverBudget()).isTrue();
            }
            case PAUSED -> budget.setBudget(0, ReclaimPriority.EVACUATION);
        }

        List<Page> pages = new ArrayList<>();
        var reader = read(v2Task.addPipelineContext(0, true, true, false).addDriverContext(), merge.source(0), new EndpointFactory<>(1, SOURCE_ID, "output", _ -> TestingBatches.collectPages(pages)));
        switch (state) {
            case CLOSED -> {
                // The merge reads every buffered page, then waits on the gate for the pages left upstream.
                reader.assertBlocked(SOURCE);
                assertThat(reader.driver().getV2Accounting().operators().getFirst().toOperatorStats().getInternalNetworkInputPositions()).isEqualTo(4);
                assertThat(streams).allSatisfy(stream -> {
                    assertThat(stream.buffer().getRetainedSizeInBytes()).isZero();
                    assertThat(stream.memory().getBytes()).isZero();
                });
                // Each stream's client waits on the gate instead of fetching.
                assertEventually(() -> assertThat(gateWaits).hasValue(streams.size()));
                assertThat(gets).hasValue(fetched);
            }
            // The gate stays open, and the merge's growth is granted.
            case OVER_BUDGET_NO_OWNER -> {}
            case OVER_BUDGET_RECLAIMING, PAUSED -> {
                // The merge waits for memory before it reads a buffered page.
                reader.assertBlocked(MEMORY);
                assertThat(streams).allSatisfy(stream -> assertThat(stream.buffer().getBufferedPageCount()).isOne());
                assertThat(streams.stream().map(stream -> stream.memory().getBytes())).containsExactlyElementsOf(buffered);
                assertThat(pages).isEmpty();
                assertThat(gets).hasValue(fetched);
            }
        }

        switch (state) {
            case CLOSED -> {
                open.set(true);
                reopened.set(null);
            }
            case OVER_BUDGET_NO_OWNER -> {}
            case OVER_BUDGET_RECLAIMING -> {
                // The exchange's own memory keeps the query over budget, but nothing is left to reclaim, so the round ends.
                long freed = reclaimable.getAndSet(0);
                ownerMemory.setBytes(0);
                owner.reclaimFinished(freed);
            }
            // The controller lifts a pause once nothing is left to reclaim.
            case PAUSED -> assertThat(budget.liftPause()).isPositive();
        }
        reader.awaitSuccess();
        assertSameDataInOrder(TYPES, pages, rowPagesBuilder(TYPES).row("A", 1).row("A", 2).row("A", 3).row("A", 4).row("A", 5).row("A", 6).row("A", 7).row("A", 8).build());
        assertThat(gets.get()).isGreaterThan(fetched);
        ownerMemory.close();
        if (owner != null) {
            owner.close();
        }
        assertReleased(v2Task);
    }

    private TestingExchangeDriver read(Sink sink)
    {
        return read(new EndpointFactory<>(1, SOURCE_ID, "output", _ -> sink));
    }

    private TestingExchangeDriver read(EndpointFactory<Sink> output)
    {
        return read(pipeline.addDriverContext(), factory, output);
    }

    private TestingExchangeDriver read(DriverContext driver, EndpointFactory<Source> source, EndpointFactory<Sink> output)
    {
        return TestingExchangeDriver.submit(scheduler, driver, source, output, () -> {
            source.close();
            output.close();
        });
    }

    private static void cancel(TestingExchangeDriver reader)
            throws Exception
    {
        reader.owner().get(10, SECONDS).cancel();
        assertThatThrownBy(() -> reader.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
        assertThat(reader.driver().getMemoryUsage()).isZero();
    }

    private void assertBuffered(int count)
    {
        assertBuffered(task, count);
    }

    private void assertBuffered(TaskContext taskContext, int count)
    {
        assertEventually(() -> {
            long bytes = 0;
            for (Stream stream : streams) {
                assertThat(stream.memory().getBytes()).isEqualTo(stream.buffer().getRetainedSizeInBytes());
                bytes += stream.memory().getBytes();
            }
            assertThat(streams.stream().mapToInt(stream -> stream.buffer().getBufferedPageCount()).sum()).isEqualTo(count);
            assertThat(taskContext.getMemoryReservation().toBytes()).isEqualTo(bytes).isPositive();
        });
    }

    private void assertReleased()
    {
        assertReleased(task);
    }

    private void assertReleased(TaskContext taskContext)
    {
        for (Stream stream : streams) {
            assertThat(stream.buffer().getBufferedPageCount()).isZero();
            assertThat(stream.buffer().getRetainedSizeInBytes()).isZero();
            assertThat(stream.memory().getBytes()).isZero();
        }
        assertThat(taskContext.getMemoryReservation().toBytes()).isZero();
        assertThat(taskContext.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    private TaskContext budgetedTask()
    {
        QueryContext queryContext = new QueryContext(
                new QueryId("merge_gate"),
                DataSize.of(1, MEGABYTE),
                new MemoryPool(DataSize.of(2, MEGABYTE)),
                new TestingGcMonitor(),
                directExecutor(),
                DriverYieldScanner.NOOP,
                executor,
                DataSize.of(10, MEGABYTE),
                new SpillSpaceTracker(DataSize.of(10, MEGABYTE)),
                new MaintenanceHeadroom(DataSize.of(1, MEGABYTE).toBytes()));
        return queryContext.addV2TaskContext(
                new TaskStateMachine(new TaskId(new StageId("merge_gate", 0), 0, 0), directExecutor()),
                ImmutableMap.of(),
                TEST_SESSION,
                () -> {},
                true,
                true,
                BudgetMode.SPILL_AT_BUDGET);
    }

    /**
     * Whether a stream that announces its first page is granted credit for it, which a merge does whenever its budget is not zero.
     */
    private static boolean grantsCredit(ExchangeCreditController creditController)
    {
        AtomicLong grantedBytes = new AtomicLong();
        ExchangeCreditController.Stream stream = creditController.createStream(grantedBytes::set);
        stream.start();
        stream.pageReady(1);
        stream.finished();
        return grantedBytes.get() > 0;
    }

    private static Split split(TaskId id)
    {
        return new Split(REMOTE_CATALOG_HANDLE, new RemoteSplit(new DirectExchangeInput(id, "http://localhost/" + id, "node-instance")));
    }
}
