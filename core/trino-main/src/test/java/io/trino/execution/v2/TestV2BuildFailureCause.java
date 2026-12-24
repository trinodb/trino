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
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.DataSize;
import io.opentelemetry.api.trace.Span;
import io.trino.connector.CatalogServiceProvider;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.ExecutionFailureInfo;
import io.trino.execution.SplitAssignment;
import io.trino.execution.SqlTaskExecution;
import io.trino.execution.TaskId;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.buffer.OutputBufferStateMachine;
import io.trino.execution.buffer.PartitionedOutputBuffer;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.executor.dedicated.ThreadPerDriverTaskExecutor;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.TaskContext;
import io.trino.operator.exchange.LocalExchange;
import io.trino.plugin.base.util.Lazy;
import io.trino.plugin.base.util.UncheckedCloseable;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.FixedPageSource;
import io.trino.spi.predicate.Domain;
import io.trino.spi.type.TypeOperators;
import io.trino.split.PageSourceProvider;
import io.trino.sql.DynamicFilters.Descriptor;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.TableScanNode;
import jakarta.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

import static io.airlift.tracing.Tracing.noopTracer;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.TaskTestUtils.PLAN_FRAGMENT;
import static io.trino.execution.TaskTestUtils.SPLIT;
import static io.trino.execution.TaskTestUtils.SYMBOL;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.execution.v2.TestingHashJoins.hashJoin;
import static io.trino.execution.v2.TestingHashJoins.probeFactory;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.spi.StandardErrorCode.DIVISION_BY_ZERO;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.util.EmbedVersion.testingVersionEmbedder;
import static io.trino.util.Failures.toFailures;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.function.Function.identity;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
@Timeout(30)
final class TestV2BuildFailureCause
{
    private static final PlanNodeId JOIN = new PlanNodeId("join");
    private static final int PROBE_PIPELINE = 2;
    private static final TableScanNode PROBE = (TableScanNode) PLAN_FRAGMENT.getRoot();
    private static final DynamicFilterId FILTER = new DynamicFilterId("keys");
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final NullSafeHashCompiler HASH_COMPILER = new NullSafeHashCompiler(TYPE_OPERATORS);
    private static final FlatHashStrategyCompiler STRATEGY_COMPILER = new FlatHashStrategyCompiler(TYPE_OPERATORS, HASH_COMPILER);
    private static final Page ROW = new Page(createLongsBlock(7));

    private enum V2Waiter
    {
        HASH_PROBE,
        HASH_BATCH_SCAN,
        CROSS_PROBE,
        CROSS_BATCH_SCAN,
        SEMI_PROBE,
        SEMI_BATCH_SCAN,
    }

    private final ScheduledExecutorService notifications = newSingleThreadScheduledExecutor();
    private final TaskStateMachine state = new TaskStateMachine(TaskId.valueOf("test_query.0.1.0"), notifications);
    private final TaskContext task = v2TaskContext(notifications, notifications, TEST_SESSION, state);
    private final PartitionedOutputBuffer buffer = new PartitionedOutputBuffer(
            0,
            new OutputBufferStateMachine(task.getTaskId(), notifications),
            PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(new OutputBufferId(0), 0).withNoMoreBufferIds(),
            DataSize.of(1, MEGABYTE),
            Lazy.from(() -> task.aggregateUserMemoryContext().newLocalMemoryContext("output")),
            notifications);

    private ThreadPerDriverTaskExecutor v2Executor;

    @AfterEach
    void tearDown()
    {
        state.cancel();
        buffer.destroy();
        if (v2Executor != null) {
            v2Executor.stop();
        }
        notifications.shutdownNow();
    }

    private record JoinFixture(EndpointFactory<Sink> buildSink, PipelinePlan probe, @Nullable ListenableFuture<Void> buildReady, boolean scanWaiter) {}

    @ParameterizedTest
    @EnumSource(V2Waiter.class)
    void testBuildFailureReportedBeforeParkedWaiterCancellation(V2Waiter waiter)
    {
        var releaseBuild = SettableFuture.<Void>create();
        var buildParked = new CountDownLatch(1);
        var probeUnwound = new AtomicBoolean();
        var probeOpens = new AtomicInteger();

        JoinFixture fixture = switch (waiter) {
            case HASH_PROBE -> {
                var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT), 0, ImmutableList.of(0));
                yield new JoinFixture(join.buildFactory(2, JOIN), probePipeline(probeFactory(join, 1, JOIN, 0, ImmutableList.of(0)), join::noMoreProbes), join.localBuildReady(), false);
            }
            case HASH_BATCH_SCAN -> {
                var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT), 0, ImmutableList.of(), localCollector());
                yield new JoinFixture(
                        join.buildFactory(2, JOIN),
                        scanProbePipeline(join.localBuildReady(), probeFactory(join, 1, JOIN, 0, ImmutableList.of(0)), join::noMoreProbes, probeOpens),
                        join.localBuildReady(),
                        true);
            }
            case CROSS_PROBE -> {
                var join = new NestedLoopJoin();
                yield new JoinFixture(join.buildFactory(2, JOIN, ImmutableList.of(0)), probePipeline(join.probeFactory(1, JOIN, ImmutableList.of(0), ImmutableList.of(0)), join::noMoreProbes), join.localBuildReady(), false);
            }
            case CROSS_BATCH_SCAN -> {
                var join = new NestedLoopJoin(localCollector());
                yield new JoinFixture(
                        join.buildFactory(2, JOIN, ImmutableList.of(0)),
                        scanProbePipeline(join.localBuildReady(), join.probeFactory(1, JOIN, ImmutableList.of(0), ImmutableList.of(0)), join::noMoreProbes, probeOpens),
                        join.localBuildReady(),
                        true);
            }
            case SEMI_PROBE -> {
                var join = new SemiJoin(BIGINT, TYPE_OPERATORS);
                yield new JoinFixture(join.buildFactory(2, JOIN, 0), probePipeline(join.probeFactory(1, JOIN, 0), join::noMoreProbes), null, false);
            }
            case SEMI_BATCH_SCAN -> {
                var join = new SemiJoin(BIGINT, TYPE_OPERATORS, localCollector());
                yield new JoinFixture(
                        join.buildFactory(2, JOIN, 0),
                        scanProbePipeline(join.localBuildReady(), join.probeFactory(1, JOIN, 0), join::noMoreProbes, probeOpens),
                        join.localBuildReady(),
                        true);
            }
        };

        var build = buildPipeline(fixture.buildSink(), releaseBuild, buildParked, fixture.buildReady(), probeUnwound);
        runV2Task(
                ImmutableList.of(build, fixture.probe()),
                fixture.scanWaiter() ? ImmutableList.of(PROBE.getId()) : ImmutableList.of(),
                fixture.scanWaiter() ? PROBE.getId() : null,
                buildParked,
                2);

        TrinoException failure = new TrinoException(DIVISION_BY_ZERO, waiter + " build failed");
        releaseBuild.setException(failure);

        assertBuildFailureFirst(failure, probeUnwound);
        if (fixture.buildReady() != null) {
            assertThat(fixture.buildReady().isCancelled()).isTrue();
        }
        if (fixture.scanWaiter()) {
            assertThat(probeOpens).hasValue(0);
        }
    }

    @Test
    void testLocalExchangeBuildWriterFailureDoesNotPublishBuild()
    {
        var gather = new LocalExchange(
                new PartitionFunctionProvider(HASH_COMPILER, CatalogServiceProvider.fail()),
                task.getSession(),
                1,
                SINGLE_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(),
                ImmutableList.of(),
                DataSize.of(1, MEGABYTE),
                task.aggregateUserMemoryContext(),
                HASH_COMPILER,
                DataSize.of(32, MEGABYTE),
                () -> task.getMemoryReservation().toBytes());
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT), 0, ImmutableList.of(0));
        var releaseBuild = SettableFuture.<Void>create();
        var buildParked = new CountDownLatch(1);
        var probeUnwound = new AtomicBoolean();
        var writer = buildPipeline(LocalExchangeEndpoints.sink(2, JOIN, gather, identity()), releaseBuild, buildParked, join.localBuildReady(), probeUnwound);
        var reader = new PipelinePlan.Builder().build(1, false, false, Optional.empty(), LocalExchangeEndpoints.source(0, JOIN, gather), join.buildFactory(1, JOIN), OptionalInt.of(1));
        var probe = probePipeline(probeFactory(join, 1, JOIN, 0, ImmutableList.of(0)), join::noMoreProbes);

        runV2Task(ImmutableList.of(writer, reader, probe), ImmutableList.of(), null, buildParked, 3);

        TrinoException failure = new TrinoException(DIVISION_BY_ZERO, "exchange build writer failed");
        releaseBuild.setException(failure);

        assertBuildFailureFirst(failure, probeUnwound);
        assertThat(join.localBuildReady().isCancelled()).isTrue();
    }

    @Test
    void testBuildSourceCloseFailureReportedFirst()
    {
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT), 0, ImmutableList.of(0));
        var releaseBuild = SettableFuture.<Void>create();
        var buildParked = new CountDownLatch(1);
        var probeUnwound = new AtomicBoolean();
        TrinoException failure = new TrinoException(DIVISION_BY_ZERO, "source close failed");
        var source = new EndpointFactory<Source>(0, new PlanNodeId("build_source"), "FailingCloseSource", context -> new Source()
        {
            @Override
            public void produce(OperatorOutput output)
            {
                buildParked.countDown();
                context.await(releaseBuild, OPERATOR);
            }

            @Override
            public void close()
            {
                throw failure;
            }
        });
        var builder = new PipelinePlan.Builder();
        builder.add(new OperatorFactory(1, JOIN, "WaitInClose", _ -> new Operator()
        {
            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                return output.emit(input);
            }

            @Override
            public void close()
            {
                awaitProbeUnwound(join.localBuildReady(), probeUnwound);
            }
        }));
        var build = builder.build(0, true, false, Optional.empty(), source, join.buildFactory(2, JOIN), OptionalInt.of(1));
        var probe = probePipeline(probeFactory(join, 1, JOIN, 0, ImmutableList.of(0)), join::noMoreProbes);

        runV2Task(ImmutableList.of(build, probe), ImmutableList.of(), null, buildParked, 2);
        releaseBuild.set(null);

        assertBuildFailureFirst(failure, probeUnwound);
        assertThat(join.localBuildReady().isCancelled()).isTrue();
    }

    @Test
    void testDownstreamFinishedDoesNotFailTask()
    {
        var join = hashJoin(STRATEGY_COMPILER, 1, ImmutableList.of(BIGINT), 0, ImmutableList.of(0), localCollector());
        var buildParked = new CountDownLatch(1);
        var releaseProbe = SettableFuture.<Void>create();
        var build = buildPipeline(join.buildFactory(2, JOIN), SettableFuture.create(), buildParked, null, null);
        var emptyProbeSource = new EndpointFactory<Source>(0, new PlanNodeId("probe_values"), "DelayedEmptyProbe", context -> _ -> context.await(releaseProbe, OPERATOR));
        var output = new EndpointFactory<Sink>(2, new PlanNodeId("sink"), "NullSink", _ -> _ -> true);
        var probeBuilder = new PipelinePlan.Builder();
        probeBuilder.addProbe(probeFactory(join, 1, JOIN, 0, ImmutableList.of(0)), join::noMoreProbes);
        var probe = probeBuilder.build(2, true, true, Optional.empty(), emptyProbeSource, output, OptionalInt.of(1));

        runV2Task(ImmutableList.of(build, probe), ImmutableList.of(), null, buildParked, 2);
        releaseProbe.set(null);

        assertEventually(() -> assertThat(state.getState() == TaskState.FLUSHING || state.getState().isDone()).isTrue());
        assertThat(state.getState()).isEqualTo(TaskState.FLUSHING);
        buffer.destroy();
        assertEventually(() -> {
            assertThat(state.getState().isDone()).isTrue();
            assertThat(v2Executor.getTasks()).isZero();
            assertThat(v2Executor.getBlockedSplits()).isZero();
            assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
        });
        assertThat(state.getState()).isEqualTo(TaskState.FINISHED);
        assertThat(state.getFailureCauses()).isEmpty();
        assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsEntry(FILTER, Domain.none(BIGINT));
    }

    private Optional<JoinDomainCollector> localCollector()
    {
        return JoinDomainCollector.create(task, new DynamicFilterConfig(), TYPE_OPERATORS, ImmutableMap.of(FILTER, 0), ImmutableList.of(BIGINT), ImmutableSet.of(FILTER), false, true);
    }

    private void runV2Task(List<PipelinePlan> pipelines, List<PlanNodeId> sourceOrder, @Nullable PlanNodeId probeSplitSource, CountDownLatch buildParked, int expectedBlocked)
    {
        // Two runnable slots so the probe wakes and unwinds immediately while the build is inside close().
        v2Executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), FairScheduler.newInstance(2), 2, 2, 2);
        v2Executor.start();
        var execution = new SqlTaskExecution(state, task, Span.getInvalid(), buffer, pipelines, sourceOrder, v2Executor, noopTracer(), notifications);
        execution.start();
        if (probeSplitSource != null) {
            execution.addSplitAssignments(ImmutableList.of(new SplitAssignment(probeSplitSource, ImmutableSet.of(SPLIT), true)));
        }
        assertEventually(() -> {
            assertThat(buildParked.getCount()).isZero();
            assertThat(v2Executor.getBlockedSplits()).isEqualTo(expectedBlocked);
        });
    }

    private PipelinePlan buildPipeline(
            EndpointFactory<Sink> sink,
            SettableFuture<Void> releaseBuild,
            CountDownLatch buildParked,
            @Nullable ListenableFuture<Void> buildReady,
            @Nullable AtomicBoolean probeUnwound)
    {
        var builder = new PipelinePlan.Builder();
        builder.add(new OperatorFactory(1, JOIN, "DelayFailBuild", context -> new Operator()
        {
            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                buildParked.countDown();
                context.await(releaseBuild, OPERATOR);
                return output.emit(input);
            }

            @Override
            public void close()
            {
                if (probeUnwound != null) {
                    awaitProbeUnwound(buildReady, probeUnwound);
                }
            }
        }));
        return builder.build(0, true, false, Optional.empty(), ValuesSource.createOperatorFactory(0, new PlanNodeId("build_values"), ImmutableList.of(ROW)), sink, OptionalInt.of(1));
    }

    private void awaitProbeUnwound(@Nullable ListenableFuture<Void> buildReady, AtomicBoolean probeUnwound)
    {
        // Runs inside OperatorChain.close(), after sink.close() has cancelled the build future
        // or finished the local exchange. Wait until the woken probe or scan unwinds its driver
        // without failing it, so the race window is pinned deterministically.
        long deadline = System.nanoTime() + SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (completedProbeDrivers() > 0) {
                probeUnwound.set(true);
                return;
            }
            if (buildReady != null && buildReady.isDone() && !buildReady.isCancelled()) {
                return;
            }
            LockSupport.parkNanos(MILLISECONDS.toNanos(1));
        }
    }

    private int completedProbeDrivers()
    {
        return task.getPipelineContexts().stream()
                .filter(pipeline -> pipeline.getPipelineId() == PROBE_PIPELINE)
                .mapToInt(pipeline -> pipeline.getPipelineStats().getCompletedDrivers())
                .sum();
    }

    private PipelinePlan probePipeline(OperatorFactory probeOperator, UncheckedCloseable noMoreProbes)
    {
        var builder = new PipelinePlan.Builder();
        builder.addProbe(probeOperator, noMoreProbes);
        return builder.build(
                PROBE_PIPELINE,
                true,
                true,
                Optional.empty(),
                ValuesSource.createOperatorFactory(0, new PlanNodeId("probe_values"), ImmutableList.of(ROW)),
                new EndpointFactory<>(2, new PlanNodeId("sink"), "NullSink", _ -> _ -> true),
                OptionalInt.of(1));
    }

    private PipelinePlan scanProbePipeline(ListenableFuture<Void> buildReady, OperatorFactory probeOperator, UncheckedCloseable noMoreProbes, AtomicInteger probeOpens)
    {
        var filter = ScanDynamicFilters.create(task, PROBE, ImmutableList.of(new Descriptor(FILTER, SYMBOL.toSymbolReference())), PLANNER_CONTEXT);
        PageSourceProvider provider = (_, _, _, _, _, _, memory) -> {
            probeOpens.incrementAndGet();
            return new FixedPageSource(ImmutableList.of(ROW), memory);
        };
        EndpointFactory<Source> source = TableScanBatchSource.createOperatorFactory(0, PROBE.getId(), (_, _) -> provider, PROBE.getTable(), Optional.empty(), ImmutableList.copyOf(PROBE.getAssignments().values()), ImmutableList.of(BIGINT), filter, task.aggregateUserMemoryContext(), buildReady);
        var builder = new PipelinePlan.Builder();
        builder.addProbe(probeOperator, noMoreProbes);
        return builder.build(PROBE_PIPELINE, true, true, Optional.of(PROBE.getId()), source, new EndpointFactory<>(2, new PlanNodeId("sink"), "NullSink", _ -> _ -> true), OptionalInt.empty());
    }

    private void assertBuildFailureFirst(TrinoException expected, AtomicBoolean probeUnwound)
    {
        assertEventually(() -> {
            assertThat(state.getState().isDone()).isTrue();
            assertThat(v2Executor.getTasks()).isZero();
            assertThat(v2Executor.getBlockedSplits()).isZero();
            assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
        });
        assertThat(probeUnwound).isTrue();
        assertThat(state.getState()).isEqualTo(TaskState.FAILED);
        assertThat(state.getFailureCauses()).containsExactly(expected);
        List<ExecutionFailureInfo> failures = toFailures(state.getFailureCauses());
        assertThat(failures).isNotEmpty();
        assertThat(failures.getFirst().errorCode()).isEqualTo(expected.getErrorCode());
        assertThat(failures.getFirst().message()).isEqualTo(expected.getMessage());
    }
}
