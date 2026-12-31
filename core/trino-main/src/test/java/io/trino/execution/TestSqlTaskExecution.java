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

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.trino.execution.buffer.BufferResult;
import io.trino.execution.buffer.BufferState;
import io.trino.execution.buffer.OutputBuffer;
import io.trino.execution.buffer.OutputBufferStateMachine;
import io.trino.execution.buffer.PartitionedOutputBuffer;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.executor.TaskExecutor;
import io.trino.execution.executor.dedicated.ThreadPerDriverTaskExecutor;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.executor.timesharing.TimeSharingTaskExecutor;
import io.trino.execution.v2.EndpointFactory;
import io.trino.execution.v2.OperatorOutput;
import io.trino.execution.v2.PipelinePlan;
import io.trino.execution.v2.RemoteSplitReceiver;
import io.trino.execution.v2.Sink;
import io.trino.execution.v2.Source;
import io.trino.memory.MemoryPool;
import io.trino.memory.QueryContext;
import io.trino.memory.context.SimpleLocalMemoryContext;
import io.trino.metadata.Split;
import io.trino.operator.DriverContext;
import io.trino.operator.DriverFactory;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.OperatorContext;
import io.trino.operator.SourceOperator;
import io.trino.operator.SourceOperatorFactory;
import io.trino.operator.TaskContext;
import io.trino.operator.output.TaskOutputOperator.TaskOutputOperatorFactory;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.sql.planner.LocalExecutionPlanner.LocalExecutionPlan;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayDeque;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Queue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.Threads.threadsNamed;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createStringSequenceBlock;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.TaskState.CANCELED;
import static io.trino.execution.TaskState.CANCELING;
import static io.trino.execution.TaskState.FAILED;
import static io.trino.execution.TaskState.FINISHED;
import static io.trino.execution.TaskState.FLUSHING;
import static io.trino.execution.TaskState.RUNNING;
import static io.trino.execution.TaskTestUtils.TABLE_SCAN_NODE_ID;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPagePositionCount;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.FAIL_AT_BUDGET;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.util.EmbedVersion.testingVersionEmbedder;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

public class TestSqlTaskExecution
{
    private static final OutputBufferId OUTPUT_BUFFER_ID = new OutputBufferId(0);
    private static final Duration ASSERT_WAIT_TIMEOUT = new Duration(1, HOURS);
    public static final TaskId TASK_ID = new TaskId(new StageId("query", 0), 0, 0);

    @Test
    public void testSimple()
            throws Exception
    {
        ScheduledExecutorService taskNotificationExecutor = newScheduledThreadPool(10, threadsNamed("task-notification-%s"));
        ScheduledExecutorService driverTimeoutExecutor = newScheduledThreadPool(2, threadsNamed("driver-timeout-%s"));
        TaskExecutor taskExecutor = new TimeSharingTaskExecutor(5, 10, 3, 4, Ticker.systemTicker());

        taskExecutor.start();
        try {
            TaskStateMachine taskStateMachine = new TaskStateMachine(TASK_ID, taskNotificationExecutor);
            PartitionedOutputBuffer outputBuffer = newTestingOutputBuffer(taskNotificationExecutor);
            OutputBufferConsumer outputBufferConsumer = new OutputBufferConsumer(outputBuffer, OUTPUT_BUFFER_ID);

            //
            // test initialization: simple task with 1 pipeline
            //
            // pipeline 0  ... pipeline id
            // partitioned ... partitioned/unpartitioned pipeline
            //
            // TaskOutput
            //      |
            //    Scan
            //
            TestingScanOperatorFactory testingScanOperatorFactory = new TestingScanOperatorFactory(0, TABLE_SCAN_NODE_ID);
            LocalExecutionPlan localExecutionPlan = new LocalExecutionPlan(
                    ImmutableList.of(newScanToTaskOutputPipeline(0, testingScanOperatorFactory, outputBuffer)),
                    ImmutableList.of(TABLE_SCAN_NODE_ID));
            TaskContext taskContext = newTestingTaskContext(taskNotificationExecutor, driverTimeoutExecutor, taskStateMachine);
            SqlTaskExecution sqlTaskExecution = new SqlTaskExecution(
                    taskStateMachine,
                    taskContext,
                    Span.getInvalid(),
                    outputBuffer,
                    localExecutionPlan.getDriverFactories(),
                    localExecutionPlan.getPartitionedSourceOrder(),
                    taskExecutor,
                    noopTracer(),
                    taskNotificationExecutor);
            sqlTaskExecution.start();

            //
            // test body
            assertThat(taskStateMachine.getState()).isEqualTo(RUNNING);

            // add assignment for pipeline
            try {
                // add a splitAssignments with a larger split sequence ID and a different plan node ID
                PlanNodeId tableScanNodeId = new PlanNodeId("tableScan1");
                sqlTaskExecution.addSplitAssignments(ImmutableList.of(new SplitAssignment(
                        tableScanNodeId,
                        ImmutableSet.of(newScheduledSplit(3, tableScanNodeId, 400000, 400)),
                        false)));
            }
            catch (NullPointerException e) {
                // this is expected since there is no pipeline for this
                // the purpose of this splitAssignment is setting maxAcknowledgedSplitByPlanNode in SqlTaskExecution with the larger split sequence ID
            }
            // the split below shouldn't be skipped even though its sequence ID is smaller than the sequence ID of the previous split because they have different plan node IDs
            sqlTaskExecution.addSplitAssignments(ImmutableList.of(new SplitAssignment(
                    TABLE_SCAN_NODE_ID,
                    ImmutableSet.of(
                            newScheduledSplit(0, TABLE_SCAN_NODE_ID, 100000, 123)),
                    false)));
            // assert that partial task result is produced
            outputBufferConsumer.consume(123, ASSERT_WAIT_TIMEOUT);

            // pause operator execution to make sure that
            // * operatorFactory will be closed even though operator can't execute
            // * completedDriverGroups will NOT include the newly scheduled driver group while pause is in place
            testingScanOperatorFactory.getPauser().pause();
            // add assignment for pipeline, mark as no more splits
            sqlTaskExecution.addSplitAssignments(ImmutableList.of(new SplitAssignment(
                    TABLE_SCAN_NODE_ID,
                    ImmutableSet.of(
                            newScheduledSplit(1, TABLE_SCAN_NODE_ID, 200000, 300),
                            newScheduledSplit(2, TABLE_SCAN_NODE_ID, 300000, 200)),
                    true)));
            // assert that pipeline will have no more drivers
            waitUntilEquals(testingScanOperatorFactory::isOverallNoMoreOperators, true, ASSERT_WAIT_TIMEOUT);
            // resume operator execution
            testingScanOperatorFactory.getPauser().resume();
            // assert that task result is produced
            outputBufferConsumer.consume(300 + 200, ASSERT_WAIT_TIMEOUT);
            outputBufferConsumer.assertBufferComplete(ASSERT_WAIT_TIMEOUT);

            assertThat(taskStateMachine.getStateChange(RUNNING).get(10, SECONDS)).isEqualTo(FLUSHING);
            outputBufferConsumer.abort(); // complete the task by calling abort on it
            assertThat(taskStateMachine.getStateChange(FLUSHING).get(10, SECONDS)).isEqualTo(FINISHED);
        }
        finally {
            taskExecutor.stop();
            taskNotificationExecutor.shutdownNow();
            driverTimeoutExecutor.shutdown();
        }
    }

    @Test
    public void testCancelBeforeFirstSplitWithFactoryFailure()
            throws Exception
    {
        var taskExecutor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), FairScheduler.newInstance(1), 1, Integer.MAX_VALUE, 1);
        taskExecutor.start();
        try (var executor = newSingleThreadScheduledExecutor()) {
            var state = new TaskStateMachine(TASK_ID, executor);
            var task = newTestingV2TaskContext(executor, executor, state);
            var buffer = newTestingOutputBuffer(executor);
            var memory = task.aggregateUserMemoryContext().newLocalMemoryContext("second");
            try {
                memory.setBytes(1024);
                var first = waitingForSplit(0, () -> {
                    throw new IllegalStateException("factory close failed");
                });
                var second = waitingForSplit(1, memory::close);
                var execution = new SqlTaskExecution(
                        state,
                        task,
                        Span.getInvalid(),
                        buffer,
                        ImmutableList.of(first, second),
                        ImmutableList.of(first.getSourceId().orElseThrow(), second.getSourceId().orElseThrow()),
                        taskExecutor,
                        noopTracer(),
                        executor);
                execution.start();

                // No driver will trigger another termination check. Observe the state
                // after the cancellation listener has run on the sole notification thread.
                state.cancel();
                TaskState afterCancellation = executor.submit(state::getState).get(10, SECONDS);
                assertThat(first.isNoMoreDrivers()).isTrue();
                long reserved = task.getQueryContext().getMemoryPool().getReservedBytes();
                assertThat(afterCancellation)
                        .describedAs("Second factory closed: %s, pool bytes: %s", second.isNoMoreDrivers(), reserved)
                        .isEqualTo(TaskState.CANCELED);
                assertThat(second.isNoMoreDrivers()).isTrue();
                assertThat(reserved).isZero();
            }
            finally {
                memory.close();
                buffer.destroy();
            }
        }
        finally {
            taskExecutor.stop();
        }
    }

    private static PipelinePlan waitingForSplit(int pipelineId, Runnable onClose)
    {
        var id = new PlanNodeId("scan" + pipelineId);
        var source = new EndpointFactory<Source>(0, id, "Scan", _ -> _ -> {}, onClose);
        var sink = new EndpointFactory<Sink>(1, id, "Output", _ -> _ -> true);
        return new PipelinePlan.Builder().build(pipelineId, true, true, Optional.of(id), source, sink, OptionalInt.empty());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDriverFailureIsTheOnlyFailureCause(boolean error)
            throws Exception
    {
        var taskExecutor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), FairScheduler.newInstance(1), 1, Integer.MAX_VALUE, 1);
        taskExecutor.start();
        try (var executor = newScheduledThreadPool(2)) {
            var state = new TaskStateMachine(TASK_ID, executor);
            var task = newTestingV2TaskContext(executor, executor, state);
            var buffer = newTestingOutputBuffer(executor);
            try {
                // One driver waits for input that never arrives; the failure must cancel it, not add its cancellation
                var waiting = SettableFuture.<Void>create();
                var waitingSource = new EndpointFactory<Source>(0, new PlanNodeId("waiting"), "Scan", context -> _ -> {
                    waiting.set(null);
                    context.await(SettableFuture.create(), SOURCE);
                    throw new AssertionError("Unexpected page");
                });
                // An Error propagates from the split instead of being recorded by the driver; either way the task holds it once
                Throwable failure = error ? new Error("scan failed") : new IllegalStateException("scan failed");
                var failingSource = new EndpointFactory<Source>(0, new PlanNodeId("failing"), "Scan", context -> _ -> {
                    context.await(waiting, SOURCE);
                    throwIfUnchecked(failure);
                });
                var execution = new SqlTaskExecution(
                        state,
                        task,
                        Span.getInvalid(),
                        buffer,
                        ImmutableList.of(taskPipeline(0, waitingSource), taskPipeline(1, failingSource)),
                        ImmutableList.of(),
                        taskExecutor,
                        noopTracer(),
                        executor);
                execution.start();

                assertEventually(() -> assertThat(state.getState()).isEqualTo(FAILED));
                assertThat(state.getFailureCauses()).containsExactly(failure);
            }
            finally {
                buffer.destroy();
            }
        }
        finally {
            taskExecutor.stop();
        }
    }

    private static PipelinePlan taskPipeline(int pipelineId, EndpointFactory<Source> source)
    {
        var sink = new EndpointFactory<Sink>(1, source.planNodeId(), "Output", _ -> _ -> {
            throw new AssertionError("Unexpected output");
        });
        return new PipelinePlan.Builder().build(pipelineId, true, true, Optional.empty(), source, sink, OptionalInt.empty());
    }

    /// Termination closes the factories of a pipeline while its drivers may still be binding
    @Test
    public void testBindingFailureAfterCancelIsNotAFailureCause()
            throws Exception
    {
        var taskExecutor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), FairScheduler.newInstance(1), 1, Integer.MAX_VALUE, 1);
        taskExecutor.start();
        try (var executor = newScheduledThreadPool(2)) {
            var state = new TaskStateMachine(TASK_ID, executor);
            var task = newTestingV2TaskContext(executor, executor, state);
            var buffer = newTestingOutputBuffer(executor);
            try {
                var binding = new CountDownLatch(1);
                var canceled = new CountDownLatch(1);
                var source = new EndpointFactory<Source>(0, new PlanNodeId("scan"), "Scan", _ -> {
                    binding.countDown();
                    awaitUninterruptibly(canceled);
                    throw new IllegalStateException("factory is closed");
                });
                var execution = new SqlTaskExecution(
                        state,
                        task,
                        Span.getInvalid(),
                        buffer,
                        ImmutableList.of(taskPipeline(0, source)),
                        ImmutableList.of(),
                        taskExecutor,
                        noopTracer(),
                        executor);
                execution.start();
                assertThat(binding.await(10, SECONDS)).isTrue();
                state.cancel();
                canceled.countDown();

                assertEventually(() -> assertThat(state.getState()).isEqualTo(CANCELED));
                assertThat(state.getFailureCauses()).isEmpty();
            }
            finally {
                buffer.destroy();
            }
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    public void testPipelinesFinish()
            throws Exception
    {
        var spans = InMemorySpanExporter.create();
        var tracerProvider = SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(spans)).build();
        Tracer tracer = tracerProvider.get("test");
        var taskExecutor = new ThreadPerDriverTaskExecutor(tracer, testingVersionEmbedder(), FairScheduler.newInstance(2), 2, Integer.MAX_VALUE, 2);
        taskExecutor.start();
        try (tracerProvider;
                var executor = newScheduledThreadPool(2)) {
            var state = new TaskStateMachine(TASK_ID, executor);
            var task = newTestingV2TaskContext(executor, executor, state);
            var buffer = newTestingOutputBuffer(executor);
            var scanned = new CopyOnWriteArrayList<Long>();
            var scan = new EndpointFactory<Source>(0, TABLE_SCAN_NODE_ID, "Scan", context -> new Source()
            {
                private TestingSplit split;

                @Override
                public void start(Optional<Split> split)
                {
                    this.split = (TestingSplit) split.orElseThrow().getConnectorSplit();
                }

                @Override
                public void produce(OperatorOutput output)
                {
                    tracer.spanBuilder("read").startSpan().end();
                    context.emitOwned(output, new Page(createLongSequenceBlock(split.begin(), split.end())));
                }
            });
            var generated = new CopyOnWriteArrayList<Long>();
            var valuesId = new PlanNodeId("values");
            var values = new EndpointFactory<Source>(0, valuesId, "Values", context -> output -> context.emitOwned(output, new Page(createLongSequenceBlock(0, 3))));
            var execution = new SqlTaskExecution(
                    state,
                    task,
                    Span.getInvalid(),
                    buffer,
                    ImmutableList.of(
                            new PipelinePlan.Builder().build(0, true, true, Optional.of(TABLE_SCAN_NODE_ID), scan, collectingSink(TABLE_SCAN_NODE_ID, scanned), OptionalInt.empty()),
                            new PipelinePlan.Builder().build(1, true, true, Optional.empty(), values, collectingSink(valuesId, generated), OptionalInt.empty())),
                    ImmutableList.of(TABLE_SCAN_NODE_ID),
                    taskExecutor,
                    tracer,
                    executor);
            execution.start();
            execution.addSplitAssignments(ImmutableList.of(new SplitAssignment(
                    TABLE_SCAN_NODE_ID,
                    ImmutableSet.of(newScheduledSplit(0, TABLE_SCAN_NODE_ID, 10, 2), newScheduledSplit(1, TABLE_SCAN_NODE_ID, 20, 2)),
                    true)));

            assertEventually(() -> assertThat(state.getState()).isEqualTo(FLUSHING));
            new OutputBufferConsumer(buffer, OUTPUT_BUFFER_ID).abort();
            assertEventually(() -> assertThat(state.getState()).isEqualTo(FINISHED));
            assertThat(scanned).containsExactlyInAnyOrder(10L, 11L, 20L, 21L);
            assertThat(generated).containsExactly(0L, 1L, 2L);
            assertThat(task.getTaskStats().completedDrivers()).isEqualTo(3);
            assertThat(task.getTaskStats().processedInputPositions()).isEqualTo(7);
            assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();

            // A span created by a read belongs to the split that reads
            assertEventually(() -> assertThat(spans.getFinishedSpanItems()).extracting(SpanData::getName).filteredOn("process"::equals).hasSize(3));
            List<String> processing = spans.getFinishedSpanItems().stream()
                    .filter(span -> span.getName().equals("process"))
                    .map(SpanData::getSpanId)
                    .toList();
            assertThat(spans.getFinishedSpanItems()).filteredOn(span -> span.getName().equals("read"))
                    .hasSize(2)
                    .allSatisfy(span -> assertThat(processing).contains(span.getParentSpanId()));
        }
        finally {
            taskExecutor.stop();
        }
    }

    private static EndpointFactory<Sink> collectingSink(PlanNodeId id, List<Long> rows)
    {
        return new EndpointFactory<>(1, id, "Output", _ -> batch -> {
            for (int position = 0; position < batch.positionCount(); position++) {
                rows.add(BIGINT.getLong(batch.block(0), position));
            }
            return true;
        });
    }

    @Test
    public void testRemoteSplitDelivery()
            throws Exception
    {
        var taskExecutor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), FairScheduler.newInstance(1), 1, Integer.MAX_VALUE, 1);
        taskExecutor.start();
        try (var executor = newScheduledThreadPool(2);
                var callers = newVirtualThreadPerTaskExecutor()) {
            var state = new TaskStateMachine(TASK_ID, executor);
            var task = newTestingV2TaskContext(executor, executor, state);
            var buffer = newTestingOutputBuffer(executor);
            var sourceId = new PlanNodeId("remote");
            var first = newScheduledSplit(0, sourceId, 1, 1);
            var second = newScheduledSplit(1, sourceId, 2, 1);
            var last = newScheduledSplit(2, sourceId, 3, 1);
            var started = new CountDownLatch(1);
            var pauser = new Pauser();
            pauser.pause();
            var received = new CopyOnWriteArrayList<Integer>();
            var builder = new PipelinePlan.Builder();
            builder.remoteSplitReceiver(new RemoteSplitReceiver()
            {
                @Override
                public void addSplit(Split split)
                {
                    if (split == second.split()) {
                        started.countDown();
                        pauser.await();
                    }
                    received.add(((TestingSplit) split.getConnectorSplit()).begin());
                }

                @Override
                public void noMoreSplits()
                {
                    received.add(-1);
                }
            });
            var input = SettableFuture.<Void>create();
            var source = new EndpointFactory<Source>(0, sourceId, "Reader", context -> _ -> {
                context.await(input, SOURCE);
                throw new AssertionError("Unexpected page");
            });
            var sink = new EndpointFactory<Sink>(1, sourceId, "Output", _ -> _ -> {
                throw new AssertionError("Unexpected output");
            });
            var pipeline = builder.build(0, true, true, Optional.of(sourceId), source, sink, OptionalInt.of(2));
            var callbacks = new CountDownLatch(2);
            var execution = new SqlTaskExecution(state, task, Span.getInvalid(), buffer, ImmutableList.of(pipeline), ImmutableList.of(), taskExecutor, noopTracer(), callback -> executor.execute(() -> {
                callback.run();
                callbacks.countDown();
            }));
            try {
                // Locations may arrive before binding or after all readers have been created.
                execution.addSplitAssignments(ImmutableList.of(new SplitAssignment(sourceId, ImmutableSet.of(first), false)));
                assertThat(received).containsExactly(1);
                execution.start();
                assertEventually(() -> assertThat(pipeline.isNoMoreDrivers()).isTrue());

                var delivery = callers.submit(() -> execution.addSplitAssignments(ImmutableList.of(new SplitAssignment(sourceId, ImmutableSet.of(first, second), false))));
                assertThat(started.await(10, SECONDS)).isTrue();
                var terminal = new SplitAssignment(sourceId, ImmutableSet.of(second, last), true);
                var finish = callers.submit(() -> execution.addSplitAssignments(ImmutableList.of(terminal)));
                // The task can accept the final update, but the receiver must not see it yet.
                assertEventually(() -> assertThat(execution.getNoMoreSplits()).containsExactly(sourceId));
                assertThat(received).containsExactly(1);
                pauser.resume();
                delivery.get(10, SECONDS);
                finish.get(10, SECONDS);
                execution.addSplitAssignments(ImmutableList.of(terminal));
                assertThat(received).containsExactly(1, 2, 3, -1);
            }
            finally {
                pauser.resume();
                state.cancel();
                buffer.destroy();
                assertEventually(() -> assertThat(state.getState()).isEqualTo(TaskState.CANCELED));
                // Driver destruction can complete termination just before the split futures complete.
                assertThat(callbacks.await(10, SECONDS)).isTrue();
                assertThat(input.isDone()).isFalse();
                assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
            }
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    public void testDrainedSplitQueueReportedUntilAllSourcesClose()
            throws Exception
    {
        ScheduledExecutorService taskNotificationExecutor = newScheduledThreadPool(10, threadsNamed("task-notification-%s"));
        ScheduledExecutorService driverTimeoutExecutor = newScheduledThreadPool(2, threadsNamed("driver-timeout-%s"));
        TaskExecutor taskExecutor = new TimeSharingTaskExecutor(5, 10, 3, 4, Ticker.systemTicker());

        taskExecutor.start();
        try {
            TaskStateMachine taskStateMachine = new TaskStateMachine(TASK_ID, taskNotificationExecutor);
            PartitionedOutputBuffer outputBuffer = newTestingOutputBuffer(taskNotificationExecutor);
            OutputBufferConsumer outputBufferConsumer = new OutputBufferConsumer(outputBuffer, OUTPUT_BUFFER_ID);

            //
            // two partitioned pipelines, like a union of two tables, whose sources the coordinator schedules one after the other
            //
            PlanNodeId firstScanNodeId = new PlanNodeId("firstScan");
            TestingScanOperatorFactory firstScanOperatorFactory = new TestingScanOperatorFactory(0, firstScanNodeId);
            TestingScanOperatorFactory secondScanOperatorFactory = new TestingScanOperatorFactory(0, TABLE_SCAN_NODE_ID);
            LocalExecutionPlan localExecutionPlan = new LocalExecutionPlan(
                    ImmutableList.of(
                            newScanToTaskOutputPipeline(0, firstScanOperatorFactory, outputBuffer),
                            newScanToTaskOutputPipeline(1, secondScanOperatorFactory, outputBuffer)),
                    ImmutableList.of(firstScanNodeId, TABLE_SCAN_NODE_ID));
            AtomicInteger statusChanges = new AtomicInteger();
            TaskContext taskContext = newTestingTaskContext(taskNotificationExecutor, driverTimeoutExecutor, taskStateMachine, statusChanges::incrementAndGet);
            SqlTaskExecution sqlTaskExecution = new SqlTaskExecution(
                    taskStateMachine,
                    taskContext,
                    Span.getInvalid(),
                    outputBuffer,
                    localExecutionPlan.getDriverFactories(),
                    localExecutionPlan.getPartitionedSourceOrder(),
                    taskExecutor,
                    noopTracer(),
                    taskNotificationExecutor);
            sqlTaskExecution.start();

            // the second source is still open, so starting the first source's last split reports the drained queue, once for both splits
            sqlTaskExecution.addSplitAssignments(ImmutableList.of(new SplitAssignment(
                    firstScanNodeId,
                    ImmutableSet.of(
                            newScheduledSplit(0, firstScanNodeId, 0, 100),
                            newScheduledSplit(1, firstScanNodeId, 100, 100)),
                    true)));
            outputBufferConsumer.consume(200, ASSERT_WAIT_TIMEOUT);
            assertThat(statusChanges.get()).isEqualTo(1);

            // with every source closed, the coordinator has no splits left to send, so the drain is not reported
            sqlTaskExecution.addSplitAssignments(ImmutableList.of(new SplitAssignment(
                    TABLE_SCAN_NODE_ID,
                    ImmutableSet.of(newScheduledSplit(0, TABLE_SCAN_NODE_ID, 100, 200)),
                    true)));
            outputBufferConsumer.consume(200, ASSERT_WAIT_TIMEOUT);
            assertThat(statusChanges.get()).isEqualTo(1);
        }
        finally {
            taskExecutor.stop();
            taskNotificationExecutor.shutdownNow();
            driverTimeoutExecutor.shutdown();
        }
    }

    @Test
    public void testTerminationCompletesWhenClosingPipelineFails()
    {
        ScheduledExecutorService driverExecutor = newScheduledThreadPool(1, threadsNamed("driver-%s"));
        TaskExecutor taskExecutor = new TimeSharingTaskExecutor(5, 10, 3, 4, Ticker.systemTicker());
        try {
            // run every notification inline, so the test controls the order of events
            TaskStateMachine taskStateMachine = new TaskStateMachine(TASK_ID, directExecutor());
            PartitionedOutputBuffer outputBuffer = newTestingOutputBuffer(directExecutor());

            //
            // two partitioned pipelines, and closing the scan of the first one fails
            //
            PlanNodeId failingScanNodeId = new PlanNodeId("failingScan");
            AtomicInteger failingCloseCalls = new AtomicInteger();
            TestingScanOperatorFactory failingScanOperatorFactory = new TestingScanOperatorFactory(0, failingScanNodeId)
            {
                @Override
                public void noMoreOperators()
                {
                    failingCloseCalls.incrementAndGet();
                    throw new RuntimeException("failed to close pipeline");
                }
            };
            AtomicBoolean failingPipelineOutputClosed = new AtomicBoolean();
            TaskOutputOperatorFactory failingPipelineOutputOperatorFactory = new TaskOutputOperatorFactory(1, failingScanNodeId, outputBuffer, Function.identity(), createTestingPagesSerdeFactory())
            {
                @Override
                public void noMoreOperators()
                {
                    failingPipelineOutputClosed.set(true);
                }
            };
            TestingScanOperatorFactory testingScanOperatorFactory = new TestingScanOperatorFactory(0, TABLE_SCAN_NODE_ID);
            LocalExecutionPlan localExecutionPlan = new LocalExecutionPlan(
                    ImmutableList.of(
                            new DriverFactory(0, true, true, ImmutableList.of(failingScanOperatorFactory, failingPipelineOutputOperatorFactory), OptionalInt.empty()),
                            newScanToTaskOutputPipeline(1, testingScanOperatorFactory, outputBuffer)),
                    ImmutableList.of(failingScanNodeId, TABLE_SCAN_NODE_ID));
            TaskContext taskContext = newTestingTaskContext(directExecutor(), driverExecutor, taskStateMachine);
            startTaskExecution(taskStateMachine, taskContext, outputBuffer, localExecutionPlan, taskExecutor);

            // the consumer closes the output, like a downstream limit, but both pipelines are still open, so the task keeps running
            outputBuffer.destroy(OUTPUT_BUFFER_ID);
            assertThat(taskStateMachine.getState()).isEqualTo(RUNNING);

            // the finished output buffer already checked for completion, and no splits were added, so no driver is live;
            // only pipeline cleanup can complete termination
            taskStateMachine.cancel();

            assertThat(taskStateMachine.getState()).isEqualTo(CANCELED);
            assertThat(testingScanOperatorFactory.isOverallNoMoreOperators()).isTrue();
            // the operators after the failing one in its pipeline are still closed
            assertThat(failingPipelineOutputClosed.get()).isTrue();
            // a pipeline is closed only once, even when closing it fails
            assertThat(failingCloseCalls.get()).isEqualTo(1);
        }
        finally {
            taskExecutor.stop();
            driverExecutor.shutdownNow();
        }
    }

    @Test
    public void testTerminationCompletesAfterPipelinesClose()
    {
        for (CancelPoint cancelPoint : CancelPoint.values()) {
            testTerminationCompletesAfterPipelinesClose(cancelPoint);
        }
    }

    private void testTerminationCompletesAfterPipelinesClose(CancelPoint cancelPoint)
    {
        ScheduledExecutorService driverExecutor = newScheduledThreadPool(1, threadsNamed("driver-%s"));
        TaskExecutor taskExecutor = new TimeSharingTaskExecutor(5, 10, 3, 4, Ticker.systemTicker());
        try {
            // run every notification inline, so the test controls the order of events; for a cancel before start, queue them
            // instead, so the execution learns of the cancel only after start, as when the notification thread runs it late
            Queue<Runnable> notifications = new ArrayDeque<>();
            Executor notificationExecutor = cancelPoint == CancelPoint.BEFORE_START ? notifications::add : directExecutor();
            TaskStateMachine taskStateMachine = new TaskStateMachine(TASK_ID, notificationExecutor);
            PartitionedOutputBuffer outputBuffer = newTestingOutputBuffer(directExecutor());

            //
            // TaskOutput
            //      |
            //    Scan
            //
            TestingScanOperatorFactory testingScanOperatorFactory = new TestingScanOperatorFactory(0, TABLE_SCAN_NODE_ID);
            LocalExecutionPlan localExecutionPlan = new LocalExecutionPlan(
                    ImmutableList.of(newScanToTaskOutputPipeline(0, testingScanOperatorFactory, outputBuffer)),
                    ImmutableList.of(TABLE_SCAN_NODE_ID));

            // like SqlTask, destroy the output buffer when termination starts, and record the final state of the pipeline when the task is done
            AtomicBoolean pipelineClosedWhenDone = new AtomicBoolean();
            taskStateMachine.addStateChangeListener(state -> {
                if (state.isTerminating()) {
                    outputBuffer.destroy();
                }
                else if (state.isDone()) {
                    pipelineClosedWhenDone.set(testingScanOperatorFactory.isOverallNoMoreOperators());
                }
            });

            TaskContext taskContext = newTestingTaskContext(directExecutor(), driverExecutor, taskStateMachine);
            if (cancelPoint == CancelPoint.BEFORE_EXECUTION_CREATED) {
                // like a cancel that lands while SqlTask plans the task, so the execution closes the pipeline as it is created
                taskStateMachine.cancel();
            }
            SqlTaskExecution sqlTaskExecution = new SqlTaskExecution(
                    taskStateMachine,
                    taskContext,
                    Span.getInvalid(),
                    outputBuffer,
                    localExecutionPlan.getDriverFactories(),
                    localExecutionPlan.getPartitionedSourceOrder(),
                    taskExecutor,
                    noopTracer(),
                    directExecutor());
            if (cancelPoint == CancelPoint.BEFORE_START) {
                // like a cancel that lands between SqlTask creating and starting the execution
                taskStateMachine.cancel();
            }
            sqlTaskExecution.start();
            if (cancelPoint == CancelPoint.AFTER_START) {
                // no splits were added, so no driver is live, and the destroyed output buffer checks for termination before the pipeline is closed
                taskStateMachine.cancel();
            }

            if (cancelPoint == CancelPoint.BEFORE_START) {
                // start leaves completing termination to pipeline cleanup, which runs when the execution is notified of the cancel
                assertThat(taskStateMachine.getState()).isEqualTo(CANCELING);
                while (!notifications.isEmpty()) {
                    notifications.poll().run();
                }
            }

            assertThat(taskStateMachine.getState()).isEqualTo(CANCELED);
            assertThat(pipelineClosedWhenDone.get()).isTrue();
        }
        finally {
            taskExecutor.stop();
            driverExecutor.shutdownNow();
        }
    }

    private enum CancelPoint
    {
        BEFORE_EXECUTION_CREATED,
        BEFORE_START,
        AFTER_START,
    }

    private static DriverFactory newScanToTaskOutputPipeline(int pipelineId, TestingScanOperatorFactory scanOperatorFactory, OutputBuffer outputBuffer)
    {
        TaskOutputOperatorFactory taskOutputOperatorFactory = new TaskOutputOperatorFactory(
                1,
                scanOperatorFactory.getSourceId(),
                outputBuffer,
                Function.identity(),
                createTestingPagesSerdeFactory());
        return new DriverFactory(
                pipelineId,
                true,
                true,
                ImmutableList.of(scanOperatorFactory, taskOutputOperatorFactory),
                OptionalInt.empty());
    }

    private static void startTaskExecution(TaskStateMachine taskStateMachine, TaskContext taskContext, OutputBuffer outputBuffer, LocalExecutionPlan localExecutionPlan, TaskExecutor taskExecutor)
    {
        SqlTaskExecution sqlTaskExecution = new SqlTaskExecution(
                taskStateMachine,
                taskContext,
                Span.getInvalid(),
                outputBuffer,
                localExecutionPlan.getDriverFactories(),
                localExecutionPlan.getPartitionedSourceOrder(),
                taskExecutor,
                noopTracer(),
                directExecutor());
        sqlTaskExecution.start();
    }

    private TaskContext newTestingTaskContext(Executor taskNotificationExecutor, ScheduledExecutorService driverTimeoutExecutor, TaskStateMachine taskStateMachine)
    {
        return newTestingTaskContext(taskNotificationExecutor, driverTimeoutExecutor, taskStateMachine, () -> {});
    }

    private TaskContext newTestingTaskContext(Executor taskNotificationExecutor, ScheduledExecutorService driverTimeoutExecutor, TaskStateMachine taskStateMachine, Runnable notifyStatusChanged)
    {
        return newTestingQueryContext(taskNotificationExecutor, driverTimeoutExecutor)
                .addTaskContext(taskStateMachine, ImmutableMap.of(), TEST_SESSION, notifyStatusChanged, false, false);
    }

    private TaskContext newTestingV2TaskContext(Executor taskNotificationExecutor, ScheduledExecutorService driverTimeoutExecutor, TaskStateMachine taskStateMachine)
    {
        return newTestingQueryContext(taskNotificationExecutor, driverTimeoutExecutor)
                .addV2TaskContext(taskStateMachine, ImmutableMap.of(), TEST_SESSION, () -> {}, false, false, FAIL_AT_BUDGET);
    }

    private QueryContext newTestingQueryContext(Executor taskNotificationExecutor, ScheduledExecutorService driverTimeoutExecutor)
    {
        return new QueryContext(
                new QueryId("queryid"),
                DataSize.of(1, MEGABYTE),
                new MemoryPool(DataSize.of(1, GIGABYTE)),
                new TestingGcMonitor(),
                taskNotificationExecutor,
                DriverYieldScanner.NOOP,
                driverTimeoutExecutor,
                DataSize.of(1, MEGABYTE),
                new SpillSpaceTracker(DataSize.of(1, GIGABYTE)));
    }

    private PartitionedOutputBuffer newTestingOutputBuffer(Executor taskNotificationExecutor)
    {
        return new PartitionedOutputBuffer(
                TASK_ID.attemptId(),
                new OutputBufferStateMachine(TASK_ID, taskNotificationExecutor),
                PipelinedOutputBuffers.createInitial(PARTITIONED)
                        .withBuffer(OUTPUT_BUFFER_ID, 0)
                        .withNoMoreBufferIds(),
                DataSize.of(1, MEGABYTE),
                Lazy.from(() -> new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test")),
                taskNotificationExecutor);
    }

    private <T> void waitUntilEquals(Supplier<T> actualSupplier, T expected, Duration timeout)
    {
        long nanoUntil = System.nanoTime() + timeout.toMillis() * 1_000_000;
        while (System.nanoTime() - nanoUntil < 0) {
            if (expected.equals(actualSupplier.get())) {
                return;
            }
            try {
                Thread.sleep(10);
            }
            catch (InterruptedException e) {
                // do nothing
            }
        }
        assertThat(actualSupplier.get()).isEqualTo(expected);
    }

    private static class OutputBufferConsumer
    {
        private final OutputBuffer outputBuffer;
        private final OutputBufferId outputBufferId;
        private int sequenceId;
        private int surplusPositions;
        private boolean bufferComplete;

        public OutputBufferConsumer(OutputBuffer outputBuffer, OutputBufferId outputBufferId)
        {
            this.outputBuffer = outputBuffer;
            this.outputBufferId = outputBufferId;
        }

        public void consume(int positions, Duration timeout)
                throws ExecutionException, InterruptedException, TimeoutException
        {
            long nanoUntil = System.nanoTime() + timeout.toMillis() * 1_000_000;
            surplusPositions -= positions;
            while (surplusPositions < 0) {
                assertThat(bufferComplete)
                        .describedAs("bufferComplete is set before enough positions are consumed")
                        .isFalse();
                BufferResult results = outputBuffer.get(outputBufferId, sequenceId, DataSize.of(1, MEGABYTE)).get(nanoUntil - System.nanoTime(), TimeUnit.NANOSECONDS);
                bufferComplete = results.bufferComplete();
                for (Slice serializedPage : results.serializedPages()) {
                    surplusPositions += getSerializedPagePositionCount(serializedPage);
                }
                sequenceId += results.serializedPages().size();
            }
        }

        public void assertBufferComplete(Duration timeout)
                throws InterruptedException, ExecutionException, TimeoutException
        {
            assertThat(surplusPositions).isEqualTo(0);
            long nanoUntil = System.nanoTime() + timeout.toMillis() * 1_000_000;
            while (!bufferComplete) {
                BufferResult results = outputBuffer.get(outputBufferId, sequenceId, DataSize.of(1, MEGABYTE)).get(nanoUntil - System.nanoTime(), TimeUnit.NANOSECONDS);
                bufferComplete = results.bufferComplete();
                for (Slice serializedPage : results.serializedPages()) {
                    assertThat(getSerializedPagePositionCount(serializedPage)).isEqualTo(0);
                }
                sequenceId += results.serializedPages().size();
            }
        }

        public void abort()
        {
            outputBuffer.destroy(outputBufferId);
            assertThat(outputBuffer.getInfo().state()).isEqualTo(BufferState.FINISHED);
        }
    }

    private ScheduledSplit newScheduledSplit(int sequenceId, PlanNodeId planNodeId, int begin, int count)
    {
        return new ScheduledSplit(sequenceId, planNodeId, new Split(TEST_CATALOG_HANDLE, new TestingSplit(begin, begin + count)));
    }

    public static class Pauser
    {
        private volatile SettableFuture<Void> future = SettableFuture.create();

        public Pauser()
        {
            future.set(null);
        }

        public void pause()
        {
            if (!future.isDone()) {
                return;
            }
            future = SettableFuture.create();
        }

        public void resume()
        {
            if (future.isDone()) {
                return;
            }
            future.set(null);
        }

        public void await()
        {
            try {
                future.get();
            }
            catch (Throwable e) {
                throw new RuntimeException(e);
            }
        }
    }

    public static class TestingScanOperatorFactory
            implements SourceOperatorFactory
    {
        private final int operatorId;
        private final PlanNodeId sourceId;
        private final Pauser pauser = new Pauser();

        private boolean overallNoMoreOperators;

        public TestingScanOperatorFactory(
                int operatorId,
                PlanNodeId sourceId)
        {
            this.operatorId = operatorId;
            this.sourceId = requireNonNull(sourceId, "sourceId is null");
        }

        @Override
        public PlanNodeId getSourceId()
        {
            return sourceId;
        }

        @Override
        public SourceOperator createOperator(DriverContext driverContext)
        {
            checkState(!overallNoMoreOperators, "noMoreOperators() has been called");
            OperatorContext operatorContext = driverContext.addOperatorContext(operatorId, sourceId, TestingScanOperator.class.getSimpleName());
            return new TestingScanOperator(operatorContext, sourceId);
        }

        @Override
        public void noMoreOperators()
        {
            overallNoMoreOperators = true;
        }

        public boolean isOverallNoMoreOperators()
        {
            return overallNoMoreOperators;
        }

        public Pauser getPauser()
        {
            return pauser;
        }

        public class TestingScanOperator
                implements SourceOperator
        {
            private final OperatorContext operatorContext;
            private final PlanNodeId planNodeId;

            private final SettableFuture<Void> blocked = SettableFuture.create();

            private TestingSplit split;

            private boolean finished;

            public TestingScanOperator(
                    OperatorContext operatorContext,
                    PlanNodeId planNodeId)
            {
                this.operatorContext = requireNonNull(operatorContext, "operatorContext is null");
                this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
            }

            @Override
            public OperatorContext getOperatorContext()
            {
                return operatorContext;
            }

            @Override
            public PlanNodeId getSourceId()
            {
                return planNodeId;
            }

            @Override
            public void addSplit(Split split)
            {
                requireNonNull(split, "split is null");
                checkState(this.split == null, "Table scan split already set");

                if (finished) {
                    return;
                }

                this.split = (TestingSplit) split.getConnectorSplit();
                blocked.set(null);
            }

            @Override
            public void noMoreSplits()
            {
                if (split == null) {
                    finish();
                }
                blocked.set(null);
            }

            @Override
            public void close()
            {
                finish();
            }

            @Override
            public void finish()
            {
                finished = true;
            }

            @Override
            public boolean isFinished()
            {
                return finished;
            }

            @Override
            public ListenableFuture<Void> isBlocked()
            {
                return blocked;
            }

            @Override
            public boolean needsInput()
            {
                return false;
            }

            @Override
            public void addInput(Page page)
            {
                throw new UnsupportedOperationException(getClass().getName() + " cannot take input");
            }

            @Override
            public Page getOutput()
            {
                if (split == null) {
                    return null;
                }

                pauser.await();
                Page result = new Page(createStringSequenceBlock(split.begin(), split.end()));
                finish();
                return result;
            }
        }
    }

    public record TestingSplit(int begin, int end)
            implements ConnectorSplit
    {
        private static final int INSTANCE_SIZE = instanceSize(TestingSplit.class);

        @Override
        public long getRetainedSizeInBytes()
        {
            return INSTANCE_SIZE;
        }
    }
}
