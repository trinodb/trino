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
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.memory.DriverMemoryLease;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.V2TaskMemory;
import io.trino.memory.MemoryPool;
import io.trino.memory.QueryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.Split;
import io.trino.operator.DriverContext;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.PipelineContext;
import io.trino.operator.TaskContext;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.FAIL_AT_BUDGET;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.SPILL_AT_BUDGET;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

public final class V2DriverHarness
        implements AutoCloseable
{
    private static final PlanNodeId SOURCE_ID = new PlanNodeId("source");
    private static final PlanNodeId SINK_ID = new PlanNodeId("sink");
    private static final DriverControl SYNC_CONTROL = new DriverControl()
    {
        @Override
        public void checkpoint() {}

        @Override
        public void await(ListenableFuture<?> future, BlockedReason reason)
        {
            getDone(future);
        }

        @Override
        public void observe(ListenableFuture<?> future)
        {
            throw new AssertionError("unexpected observation");
        }
    };

    private final ScheduledExecutorService executor;
    private final FairScheduler scheduler;
    private final TaskContext task;
    private int nextPipeline;

    private V2DriverHarness(DataSize pool, Session session, int threads)
    {
        executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-v2-harness-%s"));
        scheduler = FairScheduler.newInstance(threads);
        task = v2TaskContext(directExecutor(), executor, requireNonNull(session, "session is null"), requireNonNull(pool, "pool is null"));
    }

    public static TaskContext v2TaskContext(Executor notificationExecutor, ScheduledExecutorService scheduledExecutor, Session session)
    {
        return v2TaskContext(notificationExecutor, scheduledExecutor, session, DataSize.of(1, GIGABYTE));
    }

    public static TaskContext v2TaskContext(Executor notificationExecutor, ScheduledExecutorService scheduledExecutor, Session session, DataSize poolSize)
    {
        return v2TaskContext(
                notificationExecutor,
                scheduledExecutor,
                session,
                DataSize.ofBytes(Math.max(DataSize.of(256, MEGABYTE).toBytes(), poolSize.toBytes())),
                poolSize);
    }

    public static TaskContext v2TaskContext(Executor notificationExecutor, ScheduledExecutorService scheduledExecutor, Session session, DataSize queryMaxMemory, DataSize poolSize)
    {
        return v2TaskContext(
                notificationExecutor,
                scheduledExecutor,
                session,
                new TaskStateMachine(new TaskId(new StageId("test_query", 0), 0, 0), notificationExecutor),
                queryMaxMemory,
                poolSize);
    }

    public static TaskContext v2TaskContext(Executor notificationExecutor, ScheduledExecutorService scheduledExecutor, Session session, TaskStateMachine taskStateMachine)
    {
        return v2TaskContext(
                notificationExecutor,
                scheduledExecutor,
                session,
                taskStateMachine,
                DataSize.of(256, MEGABYTE),
                DataSize.of(1, GIGABYTE));
    }

    public static TaskContext v2TaskContext(
            Executor notificationExecutor,
            ScheduledExecutorService scheduledExecutor,
            Session session,
            TaskStateMachine taskStateMachine,
            DataSize queryMaxMemory,
            DataSize poolSize)
    {
        QueryContext query = new QueryContext(
                taskStateMachine.getTaskId().queryId(),
                queryMaxMemory,
                new MemoryPool(poolSize),
                0L,
                new TestingGcMonitor(),
                notificationExecutor,
                DriverYieldScanner.NOOP,
                scheduledExecutor,
                DataSize.of(1, GIGABYTE),
                new SpillSpaceTracker(DataSize.of(1, GIGABYTE)));
        TaskContext task = query.addV2TaskContext(taskStateMachine, ImmutableMap.of(), session, () -> {}, true, true, FAIL_AT_BUDGET);
        V2TaskMemory exact = new V2TaskMemory(taskStateMachine.getTaskId(), query.getDynamicQueryBudget().orElseThrow(), 0L);
        taskStateMachine.addStateChangeListener(state -> {
            if (state.isDone()) {
                exact.close();
            }
        });
        if (taskStateMachine.getState().isDone()) {
            exact.close();
        }
        task.attachV2TaskMemory(exact);
        return task;
    }

    public static ExecutionContext executionContext(DriverContext driver, int operatorId, PlanNodeId planNodeId, String operatorType, DriverControl control)
    {
        V2DriverAccounting accounting = driver.getV2Accounting();
        if (accounting == null) {
            V2TaskMemory taskMemory = requireNonNull(driver.getPipelineContext().getTaskContext().getV2TaskMemory(), "V2 task is missing attached V2TaskMemory");
            DriverMemoryLease lease = taskMemory.newDriverLease(control::isHoldingHeadroom);
            accounting = new V2DriverAccounting(driver, lease);
            driver.setV2Accounting(accounting);
            control.bindMemoryLease(lease);
        }
        V2OperatorStats stats = accounting.addOperator(operatorId, planNodeId, Optional.empty(), operatorType);
        return new ExecutionContext(driver, stats, control);
    }

    public static ExecutionContext executionContext(DriverContext driver, DriverControl control)
    {
        return executionContext(driver, 0, new PlanNodeId("test"), "test", control);
    }

    public static ExecutionContext executionContext(DriverContext driver)
    {
        return executionContext(driver, SYNC_CONTROL);
    }

    public static void closeLeaseAfterRelease(ExecutionContext context)
    {
        closeLeaseAfterRelease(context.memoryLease());
    }

    public static void closeLeaseAfterRelease(DriverMemoryLease lease)
    {
        assertThat(lease.driverUsedBytesOpaque()).isZero();
        lease.close();
    }

    public static V2DriverHarness create()
    {
        return create(DataSize.of(32, MEGABYTE));
    }

    public static V2DriverHarness create(DataSize pool)
    {
        return create(pool, TEST_SESSION);
    }

    public static V2DriverHarness create(DataSize pool, Session session)
    {
        return create(pool, session, 1);
    }

    public static V2DriverHarness create(DataSize pool, Session session, int threads)
    {
        return new V2DriverHarness(pool, session, threads);
    }

    public TaskContext task()
    {
        return task;
    }

    /// A V2 task of its own query that spills at `budget`, as a worker binds
    /// one when the session enables spill. The query has its own pool.
    public TaskContext budgetedTask(DataSize budget, DataSize pool, MaintenanceHeadroom headroom, SpillSpaceTracker spillSpace)
    {
        QueryContext query = new QueryContext(
                new QueryId("budgeted"),
                budget,
                new MemoryPool(pool),
                new TestingGcMonitor(),
                directExecutor(),
                DriverYieldScanner.NOOP,
                executor,
                DataSize.of(1, GIGABYTE),
                spillSpace,
                headroom);
        TaskStateMachine state = new TaskStateMachine(new TaskId(new StageId("budgeted", 0), 0, 0), directExecutor());
        return query.addV2TaskContext(state, ImmutableMap.of(), task.getSession(), () -> {}, true, true, SPILL_AT_BUDGET);
    }

    public FairScheduler scheduler()
    {
        return scheduler;
    }

    public MemoryPool memoryPool()
    {
        return task.getQueryContext().getMemoryPool();
    }

    public PipelineContext pipeline(boolean input, boolean output)
    {
        return task.addPipelineContext(nextPipeline++, input, output, false);
    }

    public DriverContext newDriver()
    {
        return pipeline(true, true).addDriverContext();
    }

    public static EndpointFactory<Source> values(List<Page> pages)
    {
        return ValuesSource.createOperatorFactory(0, SOURCE_ID, pages);
    }

    public static EndpointFactory<Source> source(Function<ExecutionContext, Source> factory)
    {
        return new EndpointFactory<>(0, SOURCE_ID, "source", factory);
    }

    public static EndpointFactory<Source> batches(TestingBatchSource source)
    {
        return source.factory(0);
    }

    public static EndpointFactory<Sink> sink(int id, Function<ExecutionContext, Sink> factory)
    {
        return new EndpointFactory<>(id, SINK_ID, "sink", factory);
    }

    public static EndpointFactory<Sink> collect(int id, List<Page> into)
    {
        return new EndpointFactory<>(id, SINK_ID, "collect", _ -> batch -> into.add(TestingBatches.copy(batch)));
    }

    public static GatedSink gatedSink(int id)
    {
        return new GatedSink(id);
    }

    /// Streams of `streams` drivers that one consumer merges on the BIGINT
    /// `keyChannel`. Each stream buffers up to `capacity` pages charged to its
    /// driver's query, as an output buffer or local exchange does.
    public static MergedStreams mergedStreams(int id, int streams, int capacity, int keyChannel)
    {
        return new MergedStreams(id, streams, capacity, keyChannel);
    }

    public static OperatorFactory operator(int id, Function<ExecutionContext, Operator> factory)
    {
        return new OperatorFactory(id, new PlanNodeId("node_" + id), "test", factory);
    }

    public static DriverControl syncControl()
    {
        return SYNC_CONTROL;
    }

    public TestingExchangeDriver submit(EndpointFactory<Source> source, List<OperatorFactory> operators, EndpointFactory<Sink> sink)
    {
        return submit(newDriver(), source, operators, sink, Optional.empty());
    }

    public TestingExchangeDriver submit(DriverContext driver, EndpointFactory<Source> source, List<OperatorFactory> operators, EndpointFactory<Sink> sink, Optional<Split> split)
    {
        return TestingExchangeDriver.submit(scheduler, driver, source, operators, sink, split, () -> {
            source.close();
            sink.close();
        });
    }

    public TestingExchangeDriver submit(List<Page> pages, List<OperatorFactory> operators, Function<ExecutionContext, Sink> createSink)
    {
        EndpointFactory<Source> source = values(pages);
        return submit(source, operators, sink(sinkId(source, operators), createSink));
    }

    public TestingExchangeDriver submit(Function<ExecutionContext, Source> createSource, Function<ExecutionContext, Sink> createSink, Operator... operators)
    {
        var factories = ImmutableList.<OperatorFactory>builder();
        for (int i = 0; i < operators.length; i++) {
            Operator op = operators[i];
            factories.add(operator(i + 1, _ -> op));
        }
        return submit(source(createSource), factories.build(), sink(operators.length + 1, createSink));
    }

    public List<Page> run(List<Page> input, OperatorFactory... operators)
            throws Exception
    {
        List<Page> output = new ArrayList<>();
        List<OperatorFactory> list = ImmutableList.copyOf(operators);
        EndpointFactory<Source> source = values(input);
        submit(source, list, collect(sinkId(source, list), output)).awaitSuccess();
        return output;
    }

    static int sinkId(EndpointFactory<Source> source, List<OperatorFactory> operators)
    {
        int max = source.operatorId();
        for (OperatorFactory operator : operators) {
            max = Math.max(max, operator.operatorId());
        }
        return max + 1;
    }

    public void runPeer(Runnable check)
            throws Exception
    {
        scheduler.submit(scheduler.createGroup("peer"), 0, _ -> check.run()).get(10, SECONDS);
    }

    public void assertReservation(long bytes)
    {
        assertThat(task.getMemoryReservation().toBytes()).isEqualTo(bytes);
        assertThat(memoryPool().getReservedBytes()).isEqualTo(bytes);
    }

    @Override
    public void close()
    {
        scheduler.close();
        executor.shutdownNow();
        assertReservation(0);
    }

    /// One consumer reads every stream at once, as a local merge does: it
    /// takes the head with the smallest key only while every unfinished
    /// stream has one, so a stream that produces nothing stalls the rest.
    /// A driver waits while its buffer is full, and its pages stay charged
    /// until the consumer takes them.
    public static final class MergedStreams
            implements AutoCloseable
    {
        private final int id;
        private final int capacity;
        private final int keyChannel;
        private final List<Stream> streams;
        private final AtomicInteger bound = new AtomicInteger();
        private final Thread consumer;

        private MergedStreams(int id, int streams, int capacity, int keyChannel)
        {
            this.id = id;
            this.capacity = capacity;
            this.keyChannel = keyChannel;
            this.streams = IntStream.range(0, streams).mapToObj(_ -> new Stream()).collect(toImmutableList());
            consumer = Thread.ofPlatform().daemon().name("test-merged-streams").start(this::consume);
        }

        public EndpointFactory<Sink> factory()
        {
            return new EndpointFactory<>(id, SINK_ID, "merged", context -> {
                Stream stream = streams.get(bound.getAndIncrement());
                LocalMemoryContext memory = context.newLocalMemoryContext("BufferedPages");
                return new Sink()
                {
                    @Override
                    public boolean emit(Batch batch)
                    {
                        Page stable = batch.stablePage();
                        if (stable != null) {
                            return offer(stable);
                        }
                        return context.emitCopy(this::offer, batch);
                    }

                    private boolean offer(Page page)
                    {
                        ListenableFuture<Void> space = stream.add(page);
                        charge();
                        while (!space.isDone()) {
                            context.await(space, OUTPUT);
                            charge();
                            space = stream.space();
                        }
                        return true;
                    }

                    @Override
                    public void finish()
                    {
                        while (true) {
                            ListenableFuture<Void> drained = stream.drained();
                            charge();
                            if (drained.isDone()) {
                                return;
                            }
                            context.await(drained, OUTPUT);
                        }
                    }

                    private void charge()
                    {
                        memory.setBytes(stream.bytes());
                        context.waitForMemory();
                    }

                    @Override
                    public void close()
                    {
                        stream.finish();
                        memory.close();
                    }
                };
            });
        }

        /// The pages the consumer took from the stream of the `index`-th driver to bind.
        public List<Page> taken(int index)
        {
            synchronized (this) {
                return ImmutableList.copyOf(streams.get(index).taken);
            }
        }

        private void consume()
        {
            while (true) {
                List<SettableFuture<Void>> wake = new ArrayList<>();
                synchronized (this) {
                    Stream next = null;
                    boolean waiting = false;
                    for (Stream stream : streams) {
                        if (stream.pages.isEmpty()) {
                            waiting |= !stream.finished;
                            continue;
                        }
                        if (next == null || key(stream.pages.peek()) < key(next.pages.peek())) {
                            next = stream;
                        }
                    }
                    if (waiting) {
                        try {
                            wait();
                        }
                        catch (InterruptedException _) {
                            return;
                        }
                        continue;
                    }
                    if (next == null) {
                        return;
                    }
                    next.take(wake);
                }
                wake.forEach(future -> future.set(null));
            }
        }

        private long key(Page page)
        {
            return BIGINT.getLong(page.getBlock(keyChannel), 0);
        }

        @Override
        public void close()
                throws InterruptedException
        {
            consumer.interrupt();
            consumer.join();
        }

        private final class Stream
        {
            private final ArrayDeque<Page> pages = new ArrayDeque<>();
            private final List<Page> taken = new ArrayList<>();
            private long bytes;
            private boolean finished;
            private SettableFuture<Void> space = SettableFuture.create();
            private SettableFuture<Void> drained = SettableFuture.create();

            private ListenableFuture<Void> add(Page page)
            {
                synchronized (MergedStreams.this) {
                    pages.add(page);
                    bytes += page.getRetainedSizeInBytes();
                    MergedStreams.this.notifyAll();
                    return space();
                }
            }

            private ListenableFuture<Void> space()
            {
                synchronized (MergedStreams.this) {
                    if (pages.size() < capacity) {
                        return immediateVoidFuture();
                    }
                    if (space.isDone()) {
                        space = SettableFuture.create();
                    }
                    return space;
                }
            }

            private ListenableFuture<Void> drained()
            {
                synchronized (MergedStreams.this) {
                    if (pages.isEmpty()) {
                        return immediateVoidFuture();
                    }
                    if (drained.isDone()) {
                        drained = SettableFuture.create();
                    }
                    return drained;
                }
            }

            private long bytes()
            {
                synchronized (MergedStreams.this) {
                    return bytes;
                }
            }

            private void take(List<SettableFuture<Void>> wake)
            {
                Page page = pages.poll();
                bytes -= page.getRetainedSizeInBytes();
                taken.add(page);
                wake.add(space);
                if (pages.isEmpty()) {
                    wake.add(drained);
                }
            }

            private void finish()
            {
                synchronized (MergedStreams.this) {
                    finished = true;
                    MergedStreams.this.notifyAll();
                }
            }
        }
    }

    public static final class GatedSink
    {
        private final int id;
        private final SettableFuture<Void> credit = SettableFuture.create();
        private final AtomicReference<Page> pending = new AtomicReference<>();
        private final List<Page> delivered = new ArrayList<>();
        private final AtomicBoolean finished = new AtomicBoolean();
        private final AtomicLong bytesAtClose = new AtomicLong(-1);
        private boolean stopOnEmit;

        private GatedSink(int id)
        {
            this.id = id;
        }

        public GatedSink stopOnEmit(boolean stopOnEmit)
        {
            this.stopOnEmit = stopOnEmit;
            return this;
        }

        public SettableFuture<Void> credit()
        {
            return credit;
        }

        @Nullable
        public Page pending()
        {
            return pending.get();
        }

        public List<Page> delivered()
        {
            return delivered;
        }

        public boolean finished()
        {
            return finished.get();
        }

        public long bytesAtClose()
        {
            return bytesAtClose.get();
        }

        public EndpointFactory<Sink> factory(MemoryPool pool)
        {
            return new EndpointFactory<>(id, SINK_ID, "gated", context -> new Sink()
            {
                @Override
                public boolean emit(Batch batch)
                {
                    Page stable = batch.stablePage();
                    if (stable != null) {
                        pending.set(stable);
                        delivered.add(stable);
                        context.await(credit, OUTPUT);
                        return !stopOnEmit;
                    }
                    return context.emitCopy(page -> {
                        pending.set(page);
                        delivered.add(page);
                        context.await(credit, OUTPUT);
                        return !stopOnEmit;
                    }, batch);
                }

                @Override
                public void finish()
                {
                    finished.set(true);
                }

                @Override
                public void close()
                {
                    bytesAtClose.set(pool.getReservedBytes());
                }
            });
        }
    }
}
