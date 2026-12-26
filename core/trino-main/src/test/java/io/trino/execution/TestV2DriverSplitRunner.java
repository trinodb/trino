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
package io.trino.execution;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.opentelemetry.api.trace.Span;
import io.trino.connector.CatalogServiceProvider;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.SqlTaskExecution.DriverAndTaskTerminationTracker;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.Batch;
import io.trino.execution.v2.EndpointFactory;
import io.trino.execution.v2.LimitOperator;
import io.trino.execution.v2.LocalExchangeEndpoints;
import io.trino.execution.v2.Operator;
import io.trino.execution.v2.OperatorFactory;
import io.trino.execution.v2.OperatorOutput;
import io.trino.execution.v2.PipelinePlan;
import io.trino.execution.v2.SemiJoin;
import io.trino.execution.v2.Sink;
import io.trino.execution.v2.Source;
import io.trino.execution.v2.TaskOutputEndpoints;
import io.trino.execution.v2.V2DriverHarness;
import io.trino.execution.v2.V2OperatorStats;
import io.trino.execution.v2.scheduler.DriverScheduler;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.ChannelSet.ChannelSetBuilder;
import io.trino.operator.DriverContext;
import io.trino.operator.DriverStats;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.OperatorStats;
import io.trino.operator.PipelineStats;
import io.trino.operator.TaskContext;
import io.trino.operator.exchange.LocalExchange;
import io.trino.operator.output.TestPagePartitioner.TestOutputBuffer;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.type.BlockTypeOperators;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.base.Throwables.getRootCause;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SOURCE_DISTRIBUTION;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.function.Function.identity;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
@Timeout(30)
final class TestV2DriverSplitRunner
{
    private static final PlanNodeId NODE = new PlanNodeId("values");
    private static final Symbol FIRST = new Symbol(BIGINT, "first");
    private static final Symbol SECOND = new Symbol(BIGINT, "second");
    private static final PlanFragment OUTPUT_FRAGMENT = new PlanFragment(
            new PlanFragmentId("fragment"),
            new ValuesNode(NODE, ImmutableList.of(FIRST, SECOND)),
            ImmutableSet.of(FIRST, SECOND),
            SOURCE_DISTRIBUTION,
            OptionalInt.empty(),
            ImmutableList.of(),
            new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), ImmutableList.of(SECOND, FIRST, SECOND)),
            OptionalInt.empty(),
            StatsAndCosts.empty(),
            ImmutableList.of(),
            ImmutableMap.of());
    private static final Page PAGE = new Page(createLongSequenceBlock(10, 12), createLongSequenceBlock(20, 22));

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor();
    private final FairScheduler scheduler = FairScheduler.newInstance(1);
    private final TaskStateMachine state = new TaskStateMachine(new TaskId(new StageId("test_query", 0), 0, 0), executor);
    private final DriverAndTaskTerminationTracker termination = new DriverAndTaskTerminationTracker(state);
    private final TaskContext task = V2DriverHarness.v2TaskContext(
            executor,
            executor,
            TEST_SESSION,
            state,
            DataSize.of(256, MEGABYTE),
            DataSize.of(1, MEGABYTE));
    private final DriverContext driver = task
            .addPipelineContext(0, true, true, false)
            .addDriverContext();

    private final SettableFuture<Void> credit = SettableFuture.create();
    private final CountDownLatch blocked = new CountDownLatch(1);
    private final AtomicInteger sourceReads = new AtomicInteger();
    private final AtomicInteger sourceCloses = new AtomicInteger();
    private final AtomicInteger sinkBindings = new AtomicInteger();
    private final AtomicInteger sinkCloses = new AtomicInteger();
    private final AtomicInteger publications = new AtomicInteger();
    private final AtomicInteger unblocks = new AtomicInteger();

    @AfterEach
    void tearDown()
    {
        scheduler.close();
        executor.shutdownNow();
    }

    @Test
    void testOutputAccounting()
            throws Exception
    {
        credit.set(null);
        V2DriverSplitRunner split = split(ImmutableList.of(PAGE, PAGE), 2, false);
        submit(split, false).get(10, SECONDS);

        DriverStats stats = driver.getDriverStats();
        List<OperatorStats> operators = stats.getOperatorStats();
        OperatorStats limit = operators.stream().filter(operator -> operator.getOperatorType().equals("LimitOperator")).findFirst().orElseThrow();
        OperatorStats sink = operators.stream().filter(operator -> operator.getOperatorType().equals("TaskOutputSink")).findFirst().orElseThrow();
        assertThat(limit.getOutputDataSize().toBytes()).isEqualTo(PAGE.getSizeInBytes());
        assertThat(sink.getOutputDataSize().toBytes()).isEqualTo(PAGE.getColumns(1, 0, 1).getSizeInBytes())
                .isGreaterThan(limit.getOutputDataSize().toBytes());
        assertThat(stats.getOutputDataSize()).isEqualTo(sink.getOutputDataSize());
        assertThat(stats.getOutputPositions()).isEqualTo(sink.getOutputPositions()).isEqualTo(2);
        assertThat(operators).extracting(OperatorStats::getOperatorType).containsExactly("TestSource", "LimitOperator", "TaskOutputSink");
        assertThat(sourceReads).hasValue(1);
        assertThat(publications).hasValue(1);
        assertReleased(split);
    }

    @Test
    void testEmptyInput()
            throws Exception
    {
        credit.set(null);
        V2DriverSplitRunner split = split(ImmutableList.of(), 2, false);
        submit(split, false).get(10, SECONDS);
        assertThat(publications).hasValue(0);
        assertReleased(split);
    }

    @Test
    void testZeroLimit()
            throws Exception
    {
        credit.set(null);
        V2DriverSplitRunner split = split(ImmutableList.of(PAGE), 0, false);
        submit(split, false).get(10, SECONDS);
        assertThat(sourceReads).hasValue(0);
        assertThat(publications).hasValue(0);
        assertReleased(split);
    }

    @Test
    void testSinkBindingFailure()
            throws Exception
    {
        V2DriverSplitRunner split = split(ImmutableList.of(PAGE), 2, true);
        var future = submit(split, false);
        assertThat(getRootCause(recordedFailure(future))).hasMessage("sink creation failed");
        assertThat(driver.getV2Accounting().operators()).extracting(V2OperatorStats::operatorType)
                .containsExactly("TestSource", "LimitOperator", "TaskOutputSink");
        assertThat(driver.getMemoryUsage()).isZero();
        assertThat(termination.getLiveCreatedDrivers()).isZero();
        assertThat(sourceReads).hasValue(0);
        assertThat(sourceCloses).hasValue(1);
        assertThat(sinkBindings).hasValue(1);
        assertThat(sinkCloses).hasValue(0);
        assertThat(publications).hasValue(0);
    }

    @Test
    void testCleanupFailureAfterCancelWhileBinding()
            throws Exception
    {
        // The task ignores the cancel that stops the binding, but not that the bound source then fails to close
        var failure = new IllegalStateException("source close failed");
        V2DriverSplitRunner split = split(new EndpointFactory<>(4, NODE, "TestSource", _ -> {
            state.cancel();
            return new Source()
            {
                @Override
                public void produce(OperatorOutput output)
                {
                    throw new AssertionError("unexpected read");
                }

                @Override
                public void close()
                {
                    throw failure;
                }
            };
        }), 2, false);
        assertThat(recordedFailure(submit(split, false)))
                .isInstanceOf(CancellationException.class)
                .hasSuppressedException(failure);
        assertThat(driver.getMemoryUsage()).isZero();
        assertThat(termination.getLiveCreatedDrivers()).isZero();
    }

    @Test
    void testCloseBeforeControlPublication()
            throws Exception
    {
        V2DriverSplitRunner split = split(ImmutableList.of(PAGE), 2, false);
        var future = submit(split, true);
        assertThat(getRootCause(recordedFailure(future))).isInstanceOf(CancellationException.class);
        assertThat(driver.getV2Accounting()).isNull();
        assertThat(driver.getMemoryUsage()).isZero();
        assertThat(termination.getLiveCreatedDrivers()).isZero();
        assertThat(publications).hasValue(0);
        assertThat(split.isFinished()).isTrue();
    }

    @Test
    void testCloseWhileBindingOperators()
            throws Exception
    {
        // The source's endpoint closes its own split, so the driver sees the cancel before it binds the next operator
        AtomicReference<V2DriverSplitRunner> runner = new AtomicReference<>();
        EndpointFactory<Source> pages = source(ImmutableList.of(PAGE), immediateVoidFuture());
        V2DriverSplitRunner split = split(new EndpointFactory<>(4, NODE, "TestSource", context -> {
            runner.get().close();
            return pages.create(context);
        }), 2, false);
        runner.set(split);
        var future = submit(split, false);
        assertThat(getRootCause(recordedFailure(future))).isInstanceOf(CancellationException.class);
        assertThat(driver.getV2Accounting().operators()).extracting(V2OperatorStats::operatorType).containsExactly("TestSource");
        PipelineStats pipeline = driver.getPipelineContext().getPipelineStats();
        assertThat(pipeline.getCompletedDrivers()).isZero();
        assertThat(pipeline.getOperatorSummaries()).singleElement().satisfies(source -> {
            assertThat(source.getOperatorType()).isEqualTo("TestSource");
            assertThat(source.getInputPositions()).isZero();
            assertThat(source.getOutputPositions()).isZero();
        });
        assertThat(driver.getMemoryUsage()).isZero();
        assertThat(termination.getLiveCreatedDrivers()).isZero();
        assertThat(sourceReads).hasValue(0);
        assertThat(sourceCloses).hasValue(1);
        assertThat(sinkBindings).hasValue(0);
        assertThat(publications).hasValue(0);
    }

    @Test
    void testCloseWhileWaitingForOutput()
            throws Exception
    {
        V2DriverSplitRunner split = split(ImmutableList.of(PAGE), 2, false);
        var future = submit(split, false);
        assertThat(blocked.await(10, SECONDS)).isTrue();
        // A peer must acquire the only slot before we cancel the blocked split.
        scheduler.submit(scheduler.createGroup("peer"), 0, _ -> {}).get(10, SECONDS);
        assertThat(future.isDone()).isFalse();
        assertThat(driver.getMemoryUsage()).isPositive();
        split.close();
        split.close();
        assertThat(getRootCause(recordedFailure(future))).isInstanceOf(CancellationException.class);
        assertThat(credit.isDone()).isFalse();
        assertThat(unblocks).hasValue(1);
        credit.set(null);
        assertThat(unblocks).hasValue(1);
        assertThat(publications).hasValue(0);
        assertReleased(split);
    }

    private enum SetGrant
    {
        // the empty set, before the split reads input
        INITIAL(BIGINT, createLongSequenceBlock(0, 0)),
        // larger tables, while adding distinct fixed-width keys
        TABLE(BIGINT, createLongSequenceBlock(0, 1024)),
        // a new variable-width chunk, while adding one key that grows no table
        CHUNK(VARCHAR, createStringsBlock("x".repeat(1024))),
        // the size the same key settles to after the page, which adds the grown list of chunks
        PAGE_END(VARCHAR, createStringsBlock("x".repeat(1024)));

        private final Type type;
        private final Block keys;

        SetGrant(Type type, Block keys)
        {
            this.type = type;
            this.keys = keys;
        }
    }

    @ParameterizedTest
    @EnumSource(SetGrant.class)
    void testSetPublicationWaitsForMemory(SetGrant grant)
            throws Exception
    {
        assertSetPublicationWaitsForMemory(grant, false);
    }

    @ParameterizedTest
    @EnumSource(SetGrant.class)
    void testCancelSetBuildWaitingForMemory(SetGrant grant)
            throws Exception
    {
        assertSetPublicationWaitsForMemory(grant, true);
    }

    private void assertSetPublicationWaitsForMemory(SetGrant grant, boolean cancel)
            throws Exception
    {
        SetCharges charges = setCharges(grant.type, grant.keys);
        long granted = switch (grant) {
            case INITIAL -> 0;
            case TABLE, CHUNK -> charges.initial();
            case PAGE_END -> charges.withinPage().get(charges.withinPage().size() - 2);
        };
        long awaited = switch (grant) {
            case INITIAL -> charges.initial();
            case TABLE, CHUNK -> charges.withinPage().getFirst();
            case PAGE_END -> charges.settled();
        };
        assertThat(awaited).isGreaterThan(granted);

        boolean empty = grant.keys.getPositionCount() == 0;
        var source = source(empty ? ImmutableList.of() : ImmutableList.of(new Page(grant.keys)), immediateVoidFuture());
        var join = new SemiJoin(grant.type, new TypeOperators());
        var sink = join.buildFactory(1, NODE, 0);
        PipelinePlan pipeline = new PipelinePlan.Builder().build(0, true, false, Optional.empty(), source, sink, OptionalInt.of(1));
        var split = new V2DriverSplitRunner(pipeline, driver, Span.getInvalid(), null, termination, pipeline::noMoreDrivers);
        var pool = task.getQueryContext().getMemoryPool();
        var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("other");
        try {
            // The pool grants the charge before the awaited one, and runs out partway into the awaited one.
            pressure.setBytes(pool.getMaxBytes() - granted - (awaited - granted) / 2);
            var future = submit(split, false, MEMORY);
            future.addListener(blocked::countDown, directExecutor());
            assertThat(blocked.await(10, SECONDS)).isTrue();
            scheduler.submit(scheduler.createGroup("peer"), 0, _ -> {}).get(10, SECONDS);
            assertThat(pool.getFreeBytes()).isNegative();
            assertThat(task.getMemoryReservation().toBytes() - pressure.getBytes()).isEqualTo(awaited);
            assertThat(sourceReads).hasValue(empty ? 0 : 1);
            assertThat(driver.getOperatorStats().getLast().getOutputDataSize().toBytes()).isZero();
            assertThat(future.isDone()).isFalse();
            assertThat(sourceCloses).hasValue(0);
            if (cancel) {
                split.close();
                assertThat(getRootCause(recordedFailure(future))).isInstanceOf(CancellationException.class);
                assertThat(driver.getOperatorStats().getLast().getOutputDataSize().toBytes()).isZero();
                assertThat(task.getMemoryReservation().toBytes()).isEqualTo(pressure.getBytes());
            }
            else {
                pressure.setBytes(0);
                future.get(10, SECONDS);
                DriverStats stats = driver.getDriverStats();
                assertThat(stats.getOutputPositions()).isEqualTo(grant.keys.getPositionCount());
                assertThat(pool.getReservedBytes()).isEqualTo(stats.getOutputDataSize().toBytes()).isEqualTo(charges.settled());
            }
        }
        finally {
            join.noMoreProbes();
            pressure.close();
        }
        assertThat(sourceCloses).hasValue(1);
        assertThat(unblocks).hasValue(1);
        assertThat(split.isFinished()).isTrue();
        assertThat(termination.getLiveCreatedDrivers()).isZero();
        assertThat(pool.getReservedBytes()).isZero();
    }

    private record SetCharges(long initial, List<Long> withinPage, long settled) {}

    // a set builder's charges for one page of keys
    private static SetCharges setCharges(Type type, Block keys)
    {
        LocalMemoryContext memory = newSimpleAggregatedMemoryContext().newLocalMemoryContext("set");
        List<Long> withinPage = new ArrayList<>();
        var builder = new ChannelSetBuilder(type, new TypeOperators(), memory, _ -> withinPage.add(memory.getBytes()));
        long initial = withinPage.removeFirst();
        builder.addAll(keys);
        return new SetCharges(initial, withinPage, memory.getBytes());
    }

    private enum ExchangeStop
    {
        BLOCKED_SOURCE,
        BLOCKED_OPERATOR,
        INPUT_FAILURE,
        CLOSE_FAILURE,
    }

    @ParameterizedTest
    @EnumSource(ExchangeStop.class)
    void testExchangeReaderStopsBlockedProducer(ExchangeStop stop)
            throws Exception
    {
        var compiler = new NullSafeHashCompiler(new TypeOperators());
        var exchange = new LocalExchange(
                new PartitionFunctionProvider(compiler, CatalogServiceProvider.fail()),
                TEST_SESSION,
                1,
                SINGLE_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(),
                ImmutableList.of(),
                DataSize.of(1, MEGABYTE),
                newSimpleAggregatedMemoryContext(),
                compiler,
                DataSize.of(1, MEGABYTE),
                () -> 0L);
        var reader = exchange.getNextSource();
        var dependency = SettableFuture.<Void>create();
        var failure = new IllegalStateException("failed while stopping");
        boolean blockedOperator = stop == ExchangeStop.BLOCKED_OPERATOR;
        var source = source(ImmutableList.of(PAGE), blockedOperator ? immediateVoidFuture() : dependency);
        var sink = LocalExchangeEndpoints.sink(1, NODE, exchange, identity());
        var builder = new PipelinePlan.Builder();
        var closes = new AtomicInteger();
        builder.add(new OperatorFactory(7, NODE, "Buffer", context -> new Operator()
        {
            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                assertThat(blockedOperator).isTrue();
                context.localMemoryContext().setBytes(PAGE.getRetainedSizeInBytes());
                context.await(dependency, OPERATOR);
                throw new AssertionError("unexpected resume");
            }

            @Override
            public void finish(OperatorOutput output)
            {
                throw new AssertionError("downstream stop is not end of input");
            }

            @Override
            public void close()
            {
                closes.incrementAndGet();
                if (stop == ExchangeStop.CLOSE_FAILURE) {
                    throw failure;
                }
            }
        }));
        PipelinePlan pipeline = builder.build(0, true, false, Optional.empty(), source, sink, OptionalInt.of(1));
        var split = new V2DriverSplitRunner(pipeline, driver, Span.getInvalid(), null, termination, pipeline::noMoreDrivers);
        var future = submit(split, false, blockedOperator ? OPERATOR : SOURCE);
        assertThat(blocked.await(10, SECONDS)).isTrue();
        // Own the only slot until both the stop and any racing failure are visible.
        scheduler.submit(scheduler.createGroup("reader"), 0, _ -> {
            if (blockedOperator) {
                assertThat(driver.getMemoryUsage()).isPositive();
            }
            reader.close();
            if (stop == ExchangeStop.INPUT_FAILURE) {
                dependency.setException(failure);
            }
        }).get(10, SECONDS);

        switch (stop) {
            case BLOCKED_SOURCE, BLOCKED_OPERATOR -> future.get(10, SECONDS);
            case INPUT_FAILURE -> assertThat(recordedFailure(future)).isSameAs(failure);
            case CLOSE_FAILURE -> assertThat(recordedFailure(future)).hasSuppressedException(failure);
        }
        assertThat(dependency.isDone()).isEqualTo(stop == ExchangeStop.INPUT_FAILURE);
        assertThat(sourceReads).hasValue(blockedOperator ? 1 : 0);
        assertThat(unblocks).hasValue(1);
        assertThat(sourceCloses).hasValue(1);
        assertThat(closes).hasValue(1);
        assertThat(split.isFinished()).isTrue();
        assertThat(termination.getLiveCreatedDrivers()).isZero();
        assertThat(driver.getMemoryUsage()).isZero();
    }

    private ListenableFuture<Void> submit(V2DriverSplitRunner split, boolean closeBeforePublication)
    {
        return submit(split, closeBeforePublication, OUTPUT);
    }

    private ListenableFuture<Void> submit(V2DriverSplitRunner split, boolean closeBeforePublication, SplitRunner.BlockedReason expected)
    {
        return scheduler.submit(scheduler.createGroup("query"), 0, schedulerContext -> split.run(context -> {
            var control = new DriverScheduler(context, schedulerContext, reason -> {
                assertThat(reason).isEqualTo(expected);
                blocked.countDown();
                return unblocks::incrementAndGet;
            }, _ -> {});
            if (closeBeforePublication) {
                split.close();
            }
            return control;
        }));
    }

    // A failed split records its failure with the task and completes, so the task holds the only report
    private Throwable recordedFailure(ListenableFuture<Void> future)
            throws Exception
    {
        future.get(10, SECONDS);
        assertThat(state.getFailureCauses()).hasSize(1);
        return state.getFailureCauses().peek();
    }

    private void assertReleased(V2DriverSplitRunner split)
    {
        assertThat(split.isFinished()).isTrue();
        assertThat(sourceCloses).hasValue(1);
        assertThat(sinkBindings).hasValue(1);
        assertThat(sinkCloses).hasValue(1);
        assertThat(termination.getLiveCreatedDrivers()).isZero();
        assertThat(driver.getMemoryUsage()).isZero();
    }

    private EndpointFactory<Source> source(List<Page> pages, ListenableFuture<Void> input)
    {
        return new EndpointFactory<>(4, NODE, "TestSource", context -> new Source()
        {
            private final Iterator<Page> iterator = pages.iterator();

            @Override
            public void produce(OperatorOutput output)
            {
                while (true) {
                    context.await(input, SOURCE);
                    if (!iterator.hasNext()) {
                        return;
                    }
                    sourceReads.incrementAndGet();
                    if (!output.emitPage(iterator.next())) {
                        return;
                    }
                    context.checkpoint();
                }
            }

            @Override
            public void close()
            {
                sourceCloses.incrementAndGet();
            }
        });
    }

    private V2DriverSplitRunner split(List<Page> pages, long limit, boolean failSink)
    {
        return split(source(pages, immediateVoidFuture()), limit, failSink);
    }

    private V2DriverSplitRunner split(EndpointFactory<Source> source, long limit, boolean failSink)
    {
        var buffer = new TestOutputBuffer()
        {
            @Override
            public ListenableFuture<Void> isFull()
            {
                return credit;
            }

            @Override
            public void enqueue(List<Slice> pages)
            {
                publications.incrementAndGet();
            }
        };
        var types = new TypeOperators();
        var outputs = new TaskOutputEndpoints(
                new PartitionFunctionProvider(new NullSafeHashCompiler(types), CatalogServiceProvider.fail()),
                new BlockTypeOperators(types),
                TESTING_BLOCK_ENCODING_SERDE,
                new TaskManagerConfig());
        var output = outputs.sink(1, task, OUTPUT_FRAGMENT, page -> page.getColumns(1, 0, 1), ImmutableList.of(1, 0, 1), createTestingPagesSerdeFactory(), buffer);
        var sink = new EndpointFactory<Sink>(1, NODE, output.name(), context -> {
            sinkBindings.incrementAndGet();
            context.localMemoryContext().setBytes(100);
            if (failSink) {
                throw new IllegalStateException("sink creation failed");
            }
            Sink endpoint = output.create(context);
            return new Sink()
            {
                @Override
                public void start()
                {
                    endpoint.start();
                }

                @Override
                public boolean emit(Batch input)
                {
                    return endpoint.emit(input);
                }

                @Override
                public void flush()
                {
                    endpoint.flush();
                }

                @Override
                public void finish()
                {
                    endpoint.finish();
                }

                @Override
                public void close()
                {
                    sinkCloses.incrementAndGet();
                    endpoint.close();
                }
            };
        }, output::close);
        var builder = new PipelinePlan.Builder();
        builder.add(new OperatorFactory(7, NODE, "LimitOperator", context -> {
            context.localMemoryContext().setBytes(100);
            return new LimitOperator(limit);
        }));
        PipelinePlan pipeline = builder.build(0, true, true, Optional.empty(), source, sink, OptionalInt.of(1));
        return new V2DriverSplitRunner(pipeline, driver, Span.getInvalid(), null, termination, pipeline::noMoreDrivers);
    }
}
