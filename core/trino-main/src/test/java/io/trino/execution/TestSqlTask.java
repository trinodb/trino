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
import com.google.common.util.concurrent.ForwardingExecutorService;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.configuration.secrets.SecretsResolver;
import io.airlift.stats.CounterStat;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.tracing.Tracing;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.trino.exchange.ExchangeManagerConfig;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.DynamicFiltersCollector.VersionedDynamicFilterDomains;
import io.trino.execution.buffer.BufferResult;
import io.trino.execution.buffer.BufferState;
import io.trino.execution.buffer.OutputBufferSpill;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.buffer.TestingSpillSegmentStore;
import io.trino.execution.executor.TaskExecutor;
import io.trino.execution.executor.dedicated.ThreadPerDriverTaskExecutor;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.executor.timesharing.TimeSharingTaskExecutor;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.SharedMemoryAccount;
import io.trino.memory.MemoryPool;
import io.trino.memory.NodeMemoryConfig.V2BudgetMode;
import io.trino.memory.QueryContext;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.PipelineContext;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.operator.TaskContext;
import io.trino.operator.TaskRuntimeConstraintManager;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.QueryId;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.Domain;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.sql.planner.LocalExecutionPlanner;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import io.trino.sql.planner.runtimeconstraint.ProducerBindingId;
import io.trino.sql.planner.runtimeconstraint.ProducerGroupId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintContributionBatch;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshotReference;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintUpdateBatch;
import io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilterBuilder;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.URI;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.Threads.threadsNamed;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.DynamicFiltersCollector.INITIAL_DYNAMIC_FILTERS_VERSION;
import static io.trino.execution.SqlTask.createSqlTask;
import static io.trino.execution.TaskStatus.STARTING_VERSION;
import static io.trino.execution.TaskTestUtils.DYNAMIC_FILTER_SOURCE_ID;
import static io.trino.execution.TaskTestUtils.EMPTY_SPLIT_ASSIGNMENTS;
import static io.trino.execution.TaskTestUtils.PLAN_FRAGMENT;
import static io.trino.execution.TaskTestUtils.PLAN_FRAGMENT_WITH_DYNAMIC_FILTER_SOURCE;
import static io.trino.execution.TaskTestUtils.SPLIT;
import static io.trino.execution.TaskTestUtils.TABLE_SCAN_NODE_ID;
import static io.trino.execution.TaskTestUtils.createTestingPlanner;
import static io.trino.execution.TaskTestUtils.updateTask;
import static io.trino.execution.TestingV2Tasks.v2SessionPropertyManager;
import static io.trino.execution.buffer.OutputBufferInfo.SPILLED_SEGMENTS_METRIC_NAME;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPagePositionCount;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.BROADCAST;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.execution.v2.TestingV2LocalExecutionPlanner.createTestingV2Planner;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.CLOSED;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.FINAL;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.BLOCK_BYTES;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.util.EmbedVersion.testingVersionEmbedder;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestSqlTask
{
    public static final OutputBufferId OUT = new OutputBufferId(0);

    private TaskExecutor taskExecutor;
    private TaskExecutor v2TaskExecutor;
    private ScheduledExecutorService taskNotificationExecutor;
    private ScheduledExecutorService driverTimeoutExecutor;
    private SqlTaskExecutionFactory sqlTaskExecutionFactory;
    private SqlTaskExecutionFactory v2SqlTaskExecutionFactory;

    private final AtomicInteger nextTaskId = new AtomicInteger();

    @BeforeAll
    public void setUp()
    {
        taskExecutor = new TimeSharingTaskExecutor(8, 16, 3, 4, Ticker.systemTicker());
        taskExecutor.start();
        v2TaskExecutor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), FairScheduler.newInstance(4), 1, Integer.MAX_VALUE, 4);
        v2TaskExecutor.start();

        taskNotificationExecutor = newScheduledThreadPool(10, threadsNamed("task-notification-%s"));
        driverTimeoutExecutor = newScheduledThreadPool(2, threadsNamed("driver-timeout-%s"));
        LocalExecutionPlanner planner = createTestingPlanner();

        sqlTaskExecutionFactory = new SqlTaskExecutionFactory(
                taskNotificationExecutor,
                taskExecutor,
                planner,
                Optional.empty(),
                noopTracer(),
                new TaskManagerConfig(),
                false,
                V2BudgetMode.FIXED,
                () -> {});
        v2SqlTaskExecutionFactory = new SqlTaskExecutionFactory(
                taskNotificationExecutor,
                v2TaskExecutor,
                planner,
                Optional.of(createTestingV2Planner()),
                noopTracer(),
                new TaskManagerConfig(),
                false,
                V2BudgetMode.FIXED,
                () -> {});
    }

    @AfterAll
    public void destroy()
    {
        taskExecutor.stop();
        taskExecutor = null;
        v2TaskExecutor.stop();
        v2TaskExecutor = null;
        taskNotificationExecutor.shutdownNow();
        driverTimeoutExecutor.shutdown();
        sqlTaskExecutionFactory = null;
        v2SqlTaskExecutionFactory = null;
    }

    @Test
    @Timeout(30)
    public void testEmptyQuery()
            throws Exception
    {
        SqlTask sqlTask = createInitialTask();

        TaskInfo taskInfo = sqlTask.updateTask(
                Optional.of(new TaskInitialization(TEST_SESSION, Span.getInvalid(), PLAN_FRAGMENT, ImmutableMap.of())),
                ImmutableList.of(),
                Optional.of(PipelinedOutputBuffers.createInitial(PARTITIONED)
                        .withNoMoreBufferIds()),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                false);
        assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.RUNNING);
        assertThat(taskInfo.taskStatus().version()).isEqualTo(STARTING_VERSION);

        taskInfo = sqlTask.getTaskInfo();
        assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.RUNNING);
        assertThat(taskInfo.taskStatus().version()).isEqualTo(STARTING_VERSION);

        taskInfo = sqlTask.updateTask(
                Optional.of(new TaskInitialization(TEST_SESSION, Span.getInvalid(), PLAN_FRAGMENT, ImmutableMap.of())),
                ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(), true)),
                Optional.of(PipelinedOutputBuffers.createInitial(PARTITIONED)
                        .withNoMoreBufferIds()),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                false);
        assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FINISHED);

        taskInfo = sqlTask.getTaskInfo(STARTING_VERSION).get();
        assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FINISHED);
    }

    @Test
    @Timeout(30)
    public void testSimpleQuery()
            throws Exception
    {
        SqlTask sqlTask = createInitialTask();

        assertThat(sqlTask.getTaskStatus().state()).isEqualTo(TaskState.RUNNING);
        assertThat(sqlTask.getTaskStatus().version()).isEqualTo(STARTING_VERSION);
        sqlTask.updateTask(
                Optional.of(new TaskInitialization(TEST_SESSION, Span.getInvalid(), PLAN_FRAGMENT, ImmutableMap.of())),
                ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(SPLIT), true)),
                Optional.of(PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds()),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                false);

        TaskInfo taskInfo = sqlTask.getTaskInfo(STARTING_VERSION).get();
        assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FLUSHING);
        assertThat(taskInfo.taskStatus().version()).isEqualTo(STARTING_VERSION + 1);

        // completed future should be returned immediately when old caller's version is used
        assertThat(sqlTask.getTaskInfo(STARTING_VERSION).isDone()).isTrue();

        BufferResult results = sqlTask.getTaskResults(OUT, 0, DataSize.of(1, MEGABYTE)).get();
        assertThat(results.bufferComplete()).isFalse();
        assertThat(results.serializedPages()).hasSize(1);
        assertThat(getSerializedPagePositionCount(results.serializedPages().get(0))).isEqualTo(1);

        for (boolean moreResults = true; moreResults; moreResults = !results.bufferComplete()) {
            results = sqlTask.getTaskResults(OUT, results.token() + results.serializedPages().size(), DataSize.of(1, MEGABYTE)).get();
        }
        assertThat(results.serializedPages()).isEmpty();

        // complete the task by calling destroy on it
        sqlTask.destroyTaskResults(OUT);
        TaskInfo info = sqlTask.getTaskInfo();
        assertThat(info.outputBuffers().state()).isEqualTo(BufferState.FINISHED);

        taskInfo = sqlTask.getTaskInfo(info.taskStatus().version()).get();
        assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FINISHED);

        // completed future should be returned immediately when task is finished
        assertThat(sqlTask.getTaskInfo(STARTING_VERSION + 100).isDone()).isTrue();

        taskInfo = sqlTask.getTaskInfo();
        assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FINISHED);
    }

    @Test
    @Timeout(30)
    public void testFinishedTaskKeepsRuntimeConstraintContributionsUntilFetched()
            throws Exception
    {
        SqlTask sqlTask = createInitialTask();
        OutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(PARTITIONED).withNoMoreBufferIds();
        sqlTask.updateTask(Optional.of(new TaskInitialization(TEST_SESSION, Span.getInvalid(), PLAN_FRAGMENT, ImmutableMap.of())), ImmutableList.of(), Optional.of(outputBuffers), ImmutableMap.of(), Optional.empty(), false, ImmutableList.of(), Optional.empty(), 0, false);
        TaskContext taskContext = sqlTask.getTaskContext().orElseThrow();
        // a task creates no manager until it exchanges a runtime constraint
        assertThat(taskContext.getRuntimeConstraintManagerIfCreated()).isEmpty();
        assertThat(sqlTask.getTaskStatus().runtimeConstraintContributionsSequence()).isZero();
        TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();

        // the task fetches the payload of the coordinator's snapshot of a constraint it consumes, and acknowledges the
        // snapshot in its status
        RuntimeConstraintId constraintId = new RuntimeConstraintId("constraint");
        manager.registerConsumer(constraintId);
        RuntimeConstraintUpdateBatch updates = new RuntimeConstraintUpdateBatch(
                CURRENT_FORMAT_VERSION,
                1,
                manager.getGeneration(),
                ImmutableList.of(RuntimeConstraintSnapshotReference.finalSnapshot(constraintId, manager.getGeneration(), 1, URI.create("http://coordinator/v1/runtimeconstraint/query/constraint/1"), 1024)));
        // the task's output consumes no constraint, so it rejects the coordinator's request, and reports that it did
        RuntimeConstraintRequest request = RuntimeConstraintRequest.bloomFilter(new PlanNodeId("join"), ImmutableList.of(0));
        TaskInfo taskInfo = sqlTask.updateTask(Optional.of(new TaskInitialization(TEST_SESSION, Span.getInvalid(), PLAN_FRAGMENT, ImmutableMap.of())), ImmutableList.of(), Optional.of(outputBuffers), ImmutableMap.of(), Optional.empty(), false, ImmutableList.of(request), Optional.of(updates), 0, false);
        assertThat(taskInfo.runtimeConstraintWiringReport().rejectedOutputRequests()).containsExactly(request);
        assertThat(taskInfo.taskStatus().runtimeConstraintUpdateAcknowledgement()).isEqualTo(1);
        assertThat(manager.getSnapshot(constraintId).orElseThrow().state()).isEqualTo(FINAL);

        PartitionedBloomPayload contribution = bloomFilter(11);
        assertThat(manager.addContribution(new ProducerGroupId("join"), new ProducerBindingId("join"), contribution, OptionalLong.empty())).isTrue();
        assertThat(sqlTask.getTaskStatus().runtimeConstraintContributionsSequence()).isEqualTo(1);

        // close the sources, which finishes the task
        taskInfo = sqlTask.updateTask(
                Optional.of(new TaskInitialization(TEST_SESSION, Span.getInvalid(), PLAN_FRAGMENT, ImmutableMap.of())),
                ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(), true)),
                Optional.of(outputBuffers),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                false);
        assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FINISHED);
        // the task releases its execution once it holds the final task info
        assertEventually(new Duration(10, SECONDS), () -> assertThat(sqlTask.getTaskContext()).isEmpty());
        TaskStatus finalStatus = sqlTask.getTaskStatus();
        assertThat(finalStatus.runtimeConstraintContributionsSequence()).isEqualTo(1);
        assertThat(finalStatus.runtimeConstraintUpdateAcknowledgement()).isEqualTo(1);

        // the finished task released the snapshot, but keeps the contribution until the coordinator fetches it
        assertThat(manager.getSnapshot(constraintId).orElseThrow().state()).isEqualTo(CLOSED);
        assertThat(manager.getRetainedBytes()).isEqualTo(contribution.getRetainedSizeInBytes());
        RuntimeConstraintContributionBatch batch = sqlTask.acknowledgeAndGetRuntimeConstraintContributions(0);
        assertThat(batch.sequence()).isEqualTo(1);
        assertThat(batch.contributions()).singleElement().satisfies(fetched -> assertThat(fetched.payload()).isEqualTo(contribution));
        sqlTask.acknowledgeAndGetRuntimeConstraintContributions(1);
        assertThat(manager.getRetainedBytes()).isZero();
    }

    @Test
    public void testCancel()
    {
        SqlTask sqlTask = createInitialTask();

        TaskInfo taskInfo = sqlTask.updateTask(
                Optional.of(new TaskInitialization(TEST_SESSION, Span.getInvalid(), PLAN_FRAGMENT, ImmutableMap.of())),
                ImmutableList.of(),
                Optional.of(PipelinedOutputBuffers.createInitial(PARTITIONED)
                        .withBuffer(OUT, 0)
                        .withNoMoreBufferIds()),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                false);
        assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.RUNNING);
        assertThat(taskInfo.stats().endTime()).isNull();
        TaskRuntimeConstraintManager manager = sqlTask.getTaskContext().orElseThrow().getRuntimeConstraintManager();
        assertThat(manager.addContribution(new ProducerGroupId("join"), new ProducerBindingId("join"), bloomFilter(11), OptionalLong.empty())).isTrue();

        taskInfo = sqlTask.getTaskInfo();
        assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.RUNNING);
        assertThat(taskInfo.stats().endTime()).isNull();

        // a consumer that stops early closes the output before the task has finished its work
        sqlTask.destroyTaskResults(OUT);
        taskInfo = sqlTask.getTaskInfo();
        assertThat(taskInfo.outputBuffers().state()).isEqualTo(BufferState.FINISHED);
        assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.RUNNING);

        taskInfo = sqlTask.cancel();
        // This call can race and report either cancelling or cancelled
        assertThat(taskInfo.taskStatus().state().isTerminatingOrDone()).isTrue();
        // Task cancellation completes asynchronously, but should transition to cancelled quickly
        int attempts = 1;
        while (!taskInfo.taskStatus().state().isDone() && attempts < 3) {
            taskInfo = Futures.getUnchecked(sqlTask.getTaskInfo(taskInfo.taskStatus().version()));
            attempts++;
        }
        assertThat(taskInfo.taskStatus().state())
                .describedAs("Failed to see CANCELED after " + attempts + " attempts")
                .isEqualTo(TaskState.CANCELED);
        assertThat(taskInfo.stats().endTime()).isNotNull();

        taskInfo = sqlTask.getTaskInfo();
        assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.CANCELED);
        assertThat(taskInfo.stats().endTime()).isNotNull();
        // nothing reads the contributions of a task that did not finish, so it releases them without waiting for a fetch
        assertEventually(new Duration(10, SECONDS), () -> assertThat(manager.getRetainedBytes()).isZero());
        assertThat(sqlTask.acknowledgeAndGetRuntimeConstraintContributions(0).contributions()).isEmpty();
    }

    @Test
    @Timeout(30)
    public void testCancelAfterOutputClosed()
            throws Exception
    {
        try (ExecutorService notificationExecutor = newSingleThreadExecutor(threadsNamed("task-notification-stalled-%s"))) {
            SqlTask sqlTask = createInitialTask(notificationExecutor);
            // with no more splits and none assigned, the task finishes its work during the update and waits for its consumer
            OutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds();
            TaskInfo taskInfo = updateTask(sqlTask, ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(), true)), outputBuffers);
            assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FLUSHING);

            // hold the notification thread, so the buffer listener that would finish the task stays queued
            CountDownLatch notificationsStalled = new CountDownLatch(1);
            CountDownLatch releaseNotifications = new CountDownLatch(1);
            notificationExecutor.execute(() -> {
                notificationsStalled.countDown();
                awaitUninterruptibly(releaseNotifications);
            });
            try {
                notificationsStalled.await();
                // the consumer closes the output, and the coordinator cancels the task before the buffer listener runs
                sqlTask.destroyTaskResults(OUT);
                taskInfo = sqlTask.getTaskInfo();
                assertThat(taskInfo.outputBuffers().state()).isEqualTo(BufferState.FINISHED);
                assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FLUSHING);
                assertThat(sqlTask.cancel().taskStatus().state()).isEqualTo(TaskState.FINISHED);
            }
            finally {
                releaseNotifications.countDown();
            }
        }
    }

    @Test
    @Timeout(30)
    public void testAbort()
            throws Exception
    {
        SqlTask sqlTask = createInitialTask();

        assertThat(sqlTask.getTaskStatus().state()).isEqualTo(TaskState.RUNNING);
        assertThat(sqlTask.getTaskStatus().version()).isEqualTo(STARTING_VERSION);
        sqlTask.updateTask(
                Optional.of(new TaskInitialization(TEST_SESSION, Span.getInvalid(), PLAN_FRAGMENT, ImmutableMap.of())),
                ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(SPLIT), true)),
                Optional.of(PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds()),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                false);

        TaskInfo taskInfo = sqlTask.getTaskInfo(STARTING_VERSION).get();
        assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FLUSHING);
        assertThat(taskInfo.taskStatus().version()).isEqualTo(STARTING_VERSION + 1);

        sqlTask.destroyTaskResults(OUT);

        taskInfo = sqlTask.getTaskInfo(taskInfo.taskStatus().version()).get();
        assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FINISHED);

        taskInfo = sqlTask.getTaskInfo();
        assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FINISHED);
    }

    @Test
    public void testBufferCloseOnFinish()
            throws Exception
    {
        SqlTask sqlTask = createInitialTask();

        OutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds();
        updateTask(sqlTask, EMPTY_SPLIT_ASSIGNMENTS, outputBuffers);

        ListenableFuture<BufferResult> bufferResult = sqlTask.getTaskResults(OUT, 0, DataSize.of(1, MEGABYTE));
        assertThat(bufferResult.isDone()).isFalse();

        // close the sources (no splits will ever be added)
        updateTask(sqlTask, ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(), true)), outputBuffers);

        // finish the task by calling abort on it
        sqlTask.destroyTaskResults(OUT);

        // buffer will be closed by cancel event (wait for event to fire)
        bufferResult.get(1, SECONDS);

        // verify the buffer is closed
        bufferResult = sqlTask.getTaskResults(OUT, 0, DataSize.of(1, MEGABYTE));
        assertThat(bufferResult.isDone()).isTrue();
        assertThat(bufferResult.get().bufferComplete()).isTrue();
    }

    @Test
    public void testBufferCloseOnCancel()
            throws Exception
    {
        SqlTask sqlTask = createInitialTask();

        updateTask(sqlTask, EMPTY_SPLIT_ASSIGNMENTS, PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds());

        ListenableFuture<BufferResult> bufferResult = sqlTask.getTaskResults(OUT, 0, DataSize.of(1, MEGABYTE));
        assertThat(bufferResult.isDone()).isFalse();

        sqlTask.cancel();
        assertThat(sqlTask.getTaskInfo().taskStatus().state().isTerminatingOrDone()).isTrue();

        // buffer future will complete, the event is async so wait a bit for event to propagate
        bufferResult.get(1, SECONDS);

        bufferResult = sqlTask.getTaskResults(OUT, 0, DataSize.of(1, MEGABYTE));
        assertThat(bufferResult.isDone()).isTrue();
        assertThat(bufferResult.get().bufferComplete()).isTrue();
    }

    @Test
    @Timeout(30)
    public void testBufferNotCloseOnFail()
            throws Exception
    {
        SqlTask sqlTask = createInitialTask();

        updateTask(sqlTask, EMPTY_SPLIT_ASSIGNMENTS, PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds());

        ListenableFuture<BufferResult> bufferResult = sqlTask.getTaskResults(OUT, 0, DataSize.of(1, MEGABYTE));
        assertThat(bufferResult.isDone()).isFalse();

        long taskStatusVersion = sqlTask.getTaskInfo().taskStatus().version();
        sqlTask.failed(new Exception("test"));
        // This call can race and return either FAILED or FAILING
        TaskInfo taskInfo = sqlTask.getTaskInfo(taskStatusVersion).get();
        assertThat(taskInfo.taskStatus().state().isTerminatingOrDone()).isTrue();

        // This call should resolve to FAILED if the prior call did not
        taskStatusVersion = taskInfo.taskStatus().version();
        assertThat(sqlTask.getTaskInfo(taskStatusVersion).get().taskStatus().state()).isEqualTo(TaskState.FAILED);

        // buffer will not be closed by fail event.  event is async so wait a bit for event to fire
        assertThatThrownBy(() -> bufferResult.get(1, SECONDS))
                .isInstanceOf(TimeoutException.class)
                .hasMessageContaining("Waited 1 seconds");
        assertThat(sqlTask.getTaskResults(OUT, 0, DataSize.of(1, MEGABYTE)).isDone()).isFalse();
    }

    @Test
    @Timeout(30)
    public void testDynamicFilters()
            throws Exception
    {
        SqlTask sqlTask = createInitialTask();
        sqlTask.updateTask(
                Optional.of(new TaskInitialization(TEST_SESSION, Span.getInvalid(), PLAN_FRAGMENT_WITH_DYNAMIC_FILTER_SOURCE, ImmutableMap.of())),
                EMPTY_SPLIT_ASSIGNMENTS,
                Optional.of(PipelinedOutputBuffers.createInitial(PARTITIONED)
                        .withBuffer(OUT, 0)
                        .withNoMoreBufferIds()),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                false);

        assertThat(sqlTask.getTaskStatus().dynamicFiltersVersion()).isEqualTo(INITIAL_DYNAMIC_FILTERS_VERSION);

        TaskContext taskContext = sqlTask.getQueryContext().getTaskContextByTaskId(sqlTask.getTaskId());

        ListenableFuture<?> future = sqlTask.getTaskStatus(STARTING_VERSION);
        assertThat(future.isDone()).isFalse();

        // make sure future gets unblocked when dynamic filters version is updated
        taskContext.updateDomains(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, Domain.none(BIGINT)));
        assertThat(sqlTask.getTaskStatus().version()).isEqualTo(STARTING_VERSION + 1);
        assertThat(sqlTask.getTaskStatus().dynamicFiltersVersion()).isEqualTo(INITIAL_DYNAMIC_FILTERS_VERSION + 1);
        future.get();
    }

    @Test
    @Timeout(30)
    public void testDynamicFilterFetchAfterTaskDone()
            throws Exception
    {
        SqlTask sqlTask = createInitialTask();
        OutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds();
        sqlTask.updateTask(
                Optional.of(new TaskInitialization(TEST_SESSION, Span.getInvalid(), PLAN_FRAGMENT_WITH_DYNAMIC_FILTER_SOURCE, ImmutableMap.of())),
                ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(), false)),
                Optional.of(outputBuffers),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                false);

        assertThat(sqlTask.getTaskStatus().dynamicFiltersVersion()).isEqualTo(INITIAL_DYNAMIC_FILTERS_VERSION);

        // close the sources (no splits will ever be added)
        updateTask(sqlTask, ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(), true)), outputBuffers);

        // complete the task by calling destroy on it
        sqlTask.destroyTaskResults(OUT);
        TaskInfo info = sqlTask.getTaskInfo();
        assertThat(info.outputBuffers().state()).isEqualTo(BufferState.FINISHED);

        assertEventually(new Duration(10, SECONDS), () -> {
            TaskStatus status = sqlTask.getTaskStatus(info.taskStatus().version()).get();
            assertThat(status.state()).isEqualTo(TaskState.FINISHED);
            assertThat(status.dynamicFiltersVersion()).isEqualTo(INITIAL_DYNAMIC_FILTERS_VERSION + 1);
        });
        VersionedDynamicFilterDomains versionedDynamicFilters = sqlTask.acknowledgeAndGetNewDynamicFilterDomains(INITIAL_DYNAMIC_FILTERS_VERSION);
        assertThat(versionedDynamicFilters.getVersion()).isEqualTo(INITIAL_DYNAMIC_FILTERS_VERSION + 1);
        assertThat(versionedDynamicFilters.getDynamicFilterDomains()).isEqualTo(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, Domain.none(BIGINT)));
    }

    @ParameterizedTest
    @EnumSource(value = TaskState.class, names = {"ABORTING", "CANCELING", "FAILING"})
    @Timeout(30)
    public void testTerminatingTaskReportsNoDynamicFilter(TaskState terminatingState)
            throws Exception
    {
        SqlTask sqlTask = createInitialTask();
        sqlTask.updateTask(
                Optional.of(new TaskInitialization(TEST_SESSION, Span.getInvalid(), PLAN_FRAGMENT_WITH_DYNAMIC_FILTER_SOURCE, ImmutableMap.of())),
                // no split, so the task terminates before any driver of the dynamic filter source exists
                ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(), false)),
                Optional.of(PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds()),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                false);
        // runs after the task execution's listener for the same state, which closes the dynamic filter source
        SettableFuture<Void> terminatingStateNotified = SettableFuture.create();
        sqlTask.addStateChangeListener(state -> {
            if (state == terminatingState) {
                terminatingStateNotified.set(null);
            }
        });

        switch (terminatingState) {
            case ABORTING -> sqlTask.abort();
            case CANCELING -> sqlTask.cancel();
            case FAILING -> sqlTask.failed(new Exception("test"));
            default -> throw new IllegalArgumentException("Unexpected terminating state: " + terminatingState);
        }
        terminatingStateNotified.get();

        TaskContext taskContext = sqlTask.getQueryContext().getTaskContextByTaskId(sqlTask.getTaskId());
        assertThat(taskContext.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
        assertThat(sqlTask.getTaskStatus().dynamicFiltersVersion()).isEqualTo(INITIAL_DYNAMIC_FILTERS_VERSION);
    }

    enum CleanupCase
    {
        CANCEL_BEFORE_EXECUTION(TaskState.CANCELING, TaskState.CANCELED, BufferState.FINISHED),
        // the execution completes termination while the terminating notification's cleanup is gated, so the done notification must wait for that cleanup
        CANCEL_DURING_CREATION(TaskState.CANCELED, TaskState.CANCELED, BufferState.FINISHED),
        // the same with a V2 execution, whose task memory the done notification closes after that cleanup
        CANCEL_V2_DURING_CREATION(TaskState.CANCELED, TaskState.CANCELED, BufferState.FINISHED),
        FAIL_BEFORE_EXECUTION(TaskState.FAILING, TaskState.FAILED, BufferState.ABORTED),
        ABORT_BEFORE_EXECUTION(TaskState.ABORTING, TaskState.ABORTED, BufferState.ABORTED);

        final TaskState stateWhileGated;
        final TaskState terminalState;
        final BufferState bufferState;

        CleanupCase(TaskState stateWhileGated, TaskState terminalState, BufferState bufferState)
        {
            this.stateWhileGated = stateWhileGated;
            this.terminalState = terminalState;
            this.bufferState = bufferState;
        }
    }

    @ParameterizedTest
    @EnumSource(CleanupCase.class)
    @Timeout(30)
    public void testTaskCompletesAfterOutputBufferCleanup(CleanupCase testCase)
            throws Exception
    {
        CountDownLatch cleanupEntered = new CountDownLatch(1);
        CountDownLatch releaseCleanup = new CountDownLatch(1);
        try {
            SettableFuture<BufferState> bufferStateAtOnDone = SettableFuture.create();
            AtomicReference<SqlTask> taskRef = new AtomicReference<>();
            SqlTask sqlTask = createInitialTask(
                    testCase == CleanupCase.CANCEL_V2_DURING_CREATION ? v2SqlTaskExecutionFactory : sqlTaskExecutionFactory,
                    taskNotificationExecutor,
                    _ -> {
                        // cancel during execution creation, and create the execution only once the terminating notification is gated in cleanup
                        taskRef.get().cancel();
                        assertThat(awaitUninterruptibly(cleanupEntered, 10, SECONDS)).isTrue();
                    },
                    task -> bufferStateAtOnDone.set(task.getTaskInfo().outputBuffers().state()));
            taskRef.set(sqlTask);

            // cleanup completes a pending read inline, so this listener holds the cleanup open
            sqlTask.getTaskResults(OUT, 0, DataSize.of(1, MEGABYTE)).addListener(() -> {
                cleanupEntered.countDown();
                awaitUninterruptibly(releaseCleanup);
            }, directExecutor());

            OutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds();
            switch (testCase) {
                case CANCEL_BEFORE_EXECUTION -> sqlTask.cancel();
                case CANCEL_DURING_CREATION -> updateTask(sqlTask, EMPTY_SPLIT_ASSIGNMENTS, outputBuffers);
                case CANCEL_V2_DURING_CREATION -> updateV2TestTask(sqlTask, ImmutableList.of());
                case FAIL_BEFORE_EXECUTION -> sqlTask.failed(new Exception("test"));
                case ABORT_BEFORE_EXECUTION -> sqlTask.abort();
            }
            assertThat(cleanupEntered.await(10, SECONDS)).isTrue();
            // the task's state while its output buffer cleanup is gated
            assertThat(sqlTask.getTaskInfo().taskStatus().state()).isEqualTo(testCase.stateWhileGated);
            // the output buffer is already terminal, but onDone must not run until its cleanup finishes; wait a bit so a done notification that skipped the wait would be seen
            assertThatThrownBy(() -> bufferStateAtOnDone.get(1, SECONDS))
                    .isInstanceOf(TimeoutException.class);
            if (testCase == CleanupCase.CANCEL_V2_DURING_CREATION) {
                // V2 task memory is still open, and closing it must release this reservation
                reserveV2TaskMemory(sqlTask);
            }
            releaseCleanup.countDown();

            assertThat(bufferStateAtOnDone.get(10, SECONDS)).isEqualTo(testCase.bufferState);
            TaskInfo finalInfo = sqlTask.getTaskInfo();
            assertThat(finalInfo.taskStatus().state()).isEqualTo(testCase.terminalState);
            assertThat(finalInfo.stats().userMemoryReservation().toBytes()).isZero();
            assertThat(sqlTask.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
            // getTaskInfo reads the current state again, but a late update returns the stored final info, which must hold the terminal state too
            assertThat(updateTask(sqlTask, EMPTY_SPLIT_ASSIGNMENTS, outputBuffers).taskStatus().state()).isEqualTo(testCase.terminalState);
        }
        finally {
            releaseCleanup.countDown();
        }
    }

    @ParameterizedTest
    @EnumSource(value = TaskState.class, names = {"ABORTING", "CANCELING", "FAILING"})
    @Timeout(30)
    public void testTaskTerminatedDuringCreationReportsPipelines(TaskState terminatingState)
    {
        AtomicReference<SqlTask> taskRef = new AtomicReference<>();
        List<TaskInfo> taskInfos = new CopyOnWriteArrayList<>();
        // The task submits its notifications as it changes state, so this reads the task right after each change
        ExecutorService notificationExecutor = new ForwardingExecutorService()
        {
            @Override
            protected ExecutorService delegate()
            {
                return taskNotificationExecutor;
            }

            @Override
            public void execute(Runnable command)
            {
                if (taskRef.get() != null) {
                    taskInfos.add(taskRef.get().getTaskInfo());
                }
                super.execute(command);
            }
        };
        SqlTask sqlTask = createInitialTask(
                notificationExecutor,
                _ -> {
                    switch (terminatingState) {
                        case ABORTING -> taskRef.get().abort();
                        case CANCELING -> taskRef.get().cancel();
                        case FAILING -> taskRef.get().failed(new Exception("test"));
                        default -> throw new IllegalArgumentException("Unexpected terminating state: " + terminatingState);
                    }
                },
                _ -> {});
        taskRef.set(sqlTask);

        updateTask(sqlTask, EMPTY_SPLIT_ASSIGNMENTS, PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds());
        assertEventually(new Duration(10, SECONDS), () -> assertThat(sqlTask.getTaskInfo().taskStatus().state().isDone()).isTrue());
        taskInfos.add(sqlTask.getTaskInfo());
        // the coordinator keeps the first info of a done task, so each one must have the pipelines
        assertThat(taskInfos)
                .filteredOn(taskInfo -> taskInfo.taskStatus().state().isDone())
                .isNotEmpty()
                .allSatisfy(taskInfo -> assertThat(taskInfo.stats().pipelines()).isNotEmpty());
    }

    @Test
    @Timeout(30)
    public void testTaskCompletesAfterFailedOutputBufferCleanup()
            throws Exception
    {
        SettableFuture<TaskState> stateAtOnDone = SettableFuture.create();
        SqlTask sqlTask = createInitialTask(taskNotificationExecutor, _ -> {}, task -> stateAtOnDone.set(task.getTaskInfo().taskStatus().state()));
        // cleanup completes a pending read inline, so an error thrown by this listener fails the cleanup
        sqlTask.getTaskResults(OUT, 0, DataSize.of(1, MEGABYTE)).addListener(() -> {
            throw new AssertionError("cleanup failure");
        }, directExecutor());
        sqlTask.cancel();
        assertThat(stateAtOnDone.get(10, SECONDS)).isEqualTo(TaskState.CANCELED);
    }

    @Test
    @Timeout(30)
    public void testSummarizedTaskInfoRunningAndDone()
            throws Exception
    {
        SqlTask sqlTask = createInitialTask();

        // Uninitialized running task
        TaskInfo initialSummarized = sqlTask.getTaskInfo(true);
        TaskInfo initialExpected = sqlTask.getTaskInfo(false).summarize();
        assertThat(initialSummarized.taskStatus().state()).isEqualTo(TaskState.RUNNING);
        assertThat(initialSummarized.stats().pipelines()).isEmpty();
        assertThat(initialSummarized.outputBuffers()).isEqualTo(initialExpected.outputBuffers());

        // Update with summarize=true while running
        OutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds();
        TaskInfo runningSummarized = sqlTask.updateTask(
                Optional.of(new TaskInitialization(TEST_SESSION, Span.getInvalid(), PLAN_FRAGMENT, ImmutableMap.of())),
                ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(SPLIT), false)),
                Optional.of(outputBuffers),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                true);
        assertThat(runningSummarized.taskStatus().state()).isEqualTo(TaskState.RUNNING);
        assertThat(runningSummarized.stats().pipelines()).isEmpty();
        assertThat(runningSummarized.outputBuffers().pipelinedBufferStates()).isEmpty();
        assertThat(runningSummarized.outputBuffers().utilization()).isEmpty();
        assertThat(runningSummarized.outputBuffers().spoolingOutputStats()).isEmpty();
        assertThat(runningSummarized.outputBuffers().metrics()).isEmpty();

        // Register a counting pipeline metrics supplier to prove running summarized polls skip the full build
        TaskContext taskContext = sqlTask.getQueryContext().getTaskContextByTaskId(sqlTask.getTaskId());
        PipelineContext pipelineContext = taskContext.getPipelineContexts().getFirst();
        AtomicInteger metricsSupplierCalls = new AtomicInteger();
        pipelineContext.setPipelineOperatorMetricsSupplier(0, () -> new Metrics(ImmutableMap.of("calls", new LongCount(metricsSupplierCalls.incrementAndGet()))));

        assertThat(sqlTask.getTaskInfo(true).stats().pipelines()).isEmpty();
        assertThat(metricsSupplierCalls.get()).isZero();
        assertThat(sqlTask.getTaskInfo(false).stats().pipelines()).isNotEmpty();
        assertThat(metricsSupplierCalls.get()).isEqualTo(1);

        // Complete the split assignment so task transitions to FLUSHING (still not done)
        sqlTask.updateTask(
                Optional.of(new TaskInitialization(TEST_SESSION, Span.getInvalid(), PLAN_FRAGMENT, ImmutableMap.of())),
                ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(), true)),
                Optional.of(outputBuffers),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                true);

        // Starting the split may also report its drained split queue while the task is still running
        TaskInfo flushingSummarized = sqlTask.getTaskInfo(STARTING_VERSION, true).get();
        while (flushingSummarized.taskStatus().state() == TaskState.RUNNING) {
            flushingSummarized = sqlTask.getTaskInfo(flushingSummarized.taskStatus().version(), true).get();
        }
        assertThat(flushingSummarized.taskStatus().state()).isEqualTo(TaskState.FLUSHING);
        assertThat(flushingSummarized.stats().pipelines()).isEmpty();
        assertThat(flushingSummarized.stats().totalDrivers()).isGreaterThan(0);
        assertThat(flushingSummarized.stats().completedDrivers()).isGreaterThan(0);
        assertThat(flushingSummarized.outputBuffers().pipelinedBufferStates()).isEmpty();
        assertThat(flushingSummarized.outputBuffers().utilization()).isEmpty();
        assertThat(flushingSummarized.outputBuffers().metrics()).isEmpty();
        assertThat(metricsSupplierCalls.get()).isEqualTo(1);

        // Destroy output to finish the task, then verify TaskInfo.summarize() final semantics are preserved
        sqlTask.destroyTaskResults(OUT);
        // The FLUSHING info may carry the version of the drained split queue report, so the next version can still be FLUSHING
        TaskInfo finishedSummarized = sqlTask.getTaskInfo(flushingSummarized.taskStatus().version(), true).get();
        while (finishedSummarized.taskStatus().state() == TaskState.FLUSHING) {
            finishedSummarized = sqlTask.getTaskInfo(finishedSummarized.taskStatus().version(), true).get();
        }
        assertThat(finishedSummarized.taskStatus().state()).isEqualTo(TaskState.FINISHED);
        TaskInfo finishedExpected = sqlTask.getTaskInfo(false).summarize();
        assertThat(finishedSummarized.stats().pipelines()).isNotEmpty();
        assertThat(finishedSummarized.stats().pipelines()).allSatisfy(pipeline -> assertThat(pipeline.getDrivers()).isEmpty());
        assertThat(finishedSummarized.outputBuffers().pipelinedBufferStates()).isEmpty();
        assertThat(finishedSummarized.outputBuffers().utilization()).isPresent();
        assertThat(finishedSummarized.outputBuffers().metrics()).isPresent();
        assertThat(finishedSummarized.outputBuffers().type()).isEqualTo(finishedExpected.outputBuffers().type());
        assertThat(finishedSummarized.outputBuffers().state()).isEqualTo(finishedExpected.outputBuffers().state());
        assertThat(finishedSummarized.stats().pipelines().size()).isEqualTo(finishedExpected.stats().pipelines().size());

        // Updating an already finished task with summarize=true must still return final summarized TaskInfo
        TaskInfo updateAfterDoneSummarized = sqlTask.updateTask(
                Optional.of(new TaskInitialization(TEST_SESSION, Span.getInvalid(), PLAN_FRAGMENT, ImmutableMap.of())),
                ImmutableList.of(),
                Optional.of(outputBuffers),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                true);
        assertThat(updateAfterDoneSummarized.taskStatus().state()).isEqualTo(TaskState.FINISHED);
        assertThat(updateAfterDoneSummarized.stats().pipelines()).isNotEmpty();
        assertThat(updateAfterDoneSummarized.stats().pipelines()).allSatisfy(pipeline -> assertThat(pipeline.getDrivers()).isEmpty());
        assertThat(updateAfterDoneSummarized.outputBuffers().pipelinedBufferStates()).isEmpty();
        assertThat(updateAfterDoneSummarized.outputBuffers().utilization()).isPresent();
        assertThat(updateAfterDoneSummarized.outputBuffers().metrics()).isPresent();
    }

    @Test
    @Timeout(30)
    public void testSummarizedCancelAbortAndFail()
    {
        OutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds();

        SqlTask canceledTask = createInitialTask();
        updateTask(canceledTask, EMPTY_SPLIT_ASSIGNMENTS, outputBuffers);
        TaskInfo cancelSummarized = canceledTask.cancel(true);
        assertThat(cancelSummarized.taskStatus().state().isTerminatingOrDone()).isTrue();
        assertThat(cancelSummarized.outputBuffers().pipelinedBufferStates()).isEmpty();

        SqlTask abortedTask = createInitialTask();
        updateTask(abortedTask, EMPTY_SPLIT_ASSIGNMENTS, outputBuffers);
        TaskInfo abortSummarized = abortedTask.abort(true);
        assertThat(abortSummarized.taskStatus().state().isTerminatingOrDone()).isTrue();
        assertThat(abortSummarized.outputBuffers().pipelinedBufferStates()).isEmpty();

        SqlTask failedTask = createInitialTask();
        updateTask(failedTask, EMPTY_SPLIT_ASSIGNMENTS, outputBuffers);
        TaskInfo failSummarized = failedTask.failed(new Exception("test failure"), true);
        assertThat(failSummarized.taskStatus().state().isTerminatingOrDone()).isTrue();
        assertThat(failSummarized.outputBuffers().pipelinedBufferStates()).isEmpty();

        // Missing initialization after installing output buffers throws in updateTask and exercises failed(e, summarize)
        SqlTask failedOnUpdateTask = createInitialTask();
        TaskInfo failedOnUpdate = failedOnUpdateTask.updateTask(
                Optional.empty(),
                ImmutableList.of(),
                Optional.of(outputBuffers),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                true);
        assertThat(failedOnUpdate.taskStatus().state().isTerminatingOrDone()).isTrue();
        assertThat(failedOnUpdate.outputBuffers().type()).isEqualTo("PARTITIONED");
        assertThat(failedOnUpdate.outputBuffers().pipelinedBufferStates()).isEmpty();
    }

    // Neither case needs the gate of CANCEL_V2_DURING_CREATION, because neither can complete while the cleanup still runs. A task whose
    // execution already exists completes termination only after the failing notification has cleaned up the buffer, and a task finishes
    // only after its buffer is destroyed. A pending read could not gate the failure anyway: aborting leaves it pending once output buffers are set.
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @Timeout(30)
    public void testV2TaskMemoryClosedBeforeCompletion(boolean fail)
            throws Exception
    {
        SettableFuture<TaskInfo> infoAtOnDone = SettableFuture.create();
        SqlTask sqlTask = createInitialTask(v2SqlTaskExecutionFactory, taskNotificationExecutor, _ -> {}, task -> infoAtOnDone.set(task.getTaskInfo()));

        updateV2TestTask(sqlTask, ImmutableList.of());
        reserveV2TaskMemory(sqlTask);

        if (fail) {
            sqlTask.failed(new Exception("test"));
        }
        else {
            updateV2TestTask(sqlTask, ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(), true)));
            sqlTask.destroyTaskResults(OUT);
        }

        TaskInfo finalInfo = infoAtOnDone.get(10, SECONDS);
        assertThat(finalInfo.taskStatus().state()).isEqualTo(fail ? TaskState.FAILED : TaskState.FINISHED);
        assertThat(finalInfo.outputBuffers().state()).isEqualTo(fail ? BufferState.ABORTED : BufferState.FINISHED);
        // closing V2 task memory releases the execution's shared memory before final task info is frozen
        assertThat(finalInfo.stats().userMemoryReservation().toBytes()).isZero();
        assertThat(sqlTask.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    private static void reserveV2TaskMemory(SqlTask sqlTask)
    {
        SharedMemoryAccount shared = sqlTask.getQueryContext().getTaskContextByTaskId(sqlTask.getTaskId()).getV2TaskMemory().newSharedAccount("SharedHolder");
        assertThat(shared.setBytes(64 * 1024).isDone()).isTrue();
        assertThat(sqlTask.getTaskInfo().stats().userMemoryReservation().toBytes()).isEqualTo(64 * 1024);
    }

    private static void updateV2TestTask(SqlTask sqlTask, List<SplitAssignment> splitAssignments)
    {
        sqlTask.updateTask(
                Optional.of(new TaskInitialization(testSessionBuilder(v2SessionPropertyManager()).setSystemProperty(V2_EXECUTION_ENABLED, "true").build(), Span.getInvalid(), PLAN_FRAGMENT, ImmutableMap.of())),
                splitAssignments,
                Optional.of(PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUT, 0).withNoMoreBufferIds()),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                false);
    }

    /// Every payload a test references is the filter of raw hash 13.
    private static ListenableFuture<RuntimeConstraintPayload> loadRuntimeConstraintPayload(RuntimeConstraintSnapshotReference reference)
    {
        return immediateFuture(bloomFilter(13));
    }

    private static PartitionedBloomPayload bloomFilter(long rawHash)
    {
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(BLOCK_BYTES);
        builder.insert(new long[] {rawHash}, 1);
        return PartitionedBloomPayload.ofPartition(1, ImmutableList.of(BIGINT), 0, builder.build());
    }

    /// Lost output fails the task with the cause, also after the drivers have ended, and while more splits are expected.
    @ParameterizedTest
    @CsvSource({
            "true, true",
            "true, false",
            "false, true",
            "false, false",
    })
    @Timeout(30)
    public void testOutputSpillFailure(boolean failWrite, boolean noMoreSplits)
            throws Exception
    {
        TestingSpillSegmentStore store = new TestingSpillSegmentStore();
        if (failWrite) {
            store.holdWrites();
        }
        store.holdReads();
        SqlTask sqlTask = createInitialTask(
                sqlTaskExecutionFactory,
                taskNotificationExecutor,
                _ -> {},
                _ -> {},
                // less than any page, so every page is spilled
                DataSize.ofBytes(1),
                Optional.of(new OutputBufferSpill(store, _ -> {}, Optional::empty, MaintenanceHeadroom.NONE, DataSize.of(1, MEGABYTE), DataSize.of(1, MEGABYTE))));
        updateTask(
                sqlTask,
                ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(SPLIT), noMoreSplits)),
                PipelinedOutputBuffers.createInitial(PARTITIONED)
                        .withBuffer(OUT, 0)
                        .withBuffer(new OutputBufferId(1), 0)
                        .withNoMoreBufferIds()
                        .withNoBlockOnFull());
        assertEventually(new Duration(10, SECONDS), () -> {
            assertThat(store.writes()).isEqualTo(1);
            TaskInfo taskInfo = sqlTask.getTaskInfo();
            assertThat(taskInfo.taskStatus().state()).isEqualTo(noMoreSplits ? TaskState.FLUSHING : TaskState.RUNNING);
            // The output is read from memory until its write has ended.
            assertThat(taskInfo.outputBuffers().metrics().orElseThrow().getMetrics())
                    .containsEntry(SPILLED_SEGMENTS_METRIC_NAME, new LongCount(failWrite ? 0 : 1));
        });

        RuntimeException failure = new RuntimeException("disk is broken");
        ListenableFuture<BufferResult> result = sqlTask.getTaskResults(OUT, 0, DataSize.of(1, MEGABYTE));
        if (failWrite) {
            assertThat(result.isDone()).isTrue();
            store.failWrite(failure);
        }
        else {
            assertThat(result.isDone()).isFalse();
            store.failRead(failure);
        }
        TaskStatus taskStatus = sqlTask.getTaskStatus();
        while (!taskStatus.state().isDone()) {
            taskStatus = sqlTask.getTaskInfo(taskStatus.version()).get().taskStatus();
        }
        assertThat(taskStatus.state()).isEqualTo(TaskState.FAILED);
        assertThat(taskStatus.failures()).singleElement()
                .satisfies(info -> assertThat(info.message()).isEqualTo("disk is broken"));
        // The client must not see the end of the output.
        assertThat(result.isDone()).isEqualTo(failWrite);
    }

    @Test
    @Timeout(30)
    public void testUpdateWithoutInitializationAddsSplitsAndOutputBuffers()
            throws Exception
    {
        SqlTask sqlTask = createInitialTask();
        PipelinedOutputBuffers initialBuffers = PipelinedOutputBuffers.createInitial(BROADCAST).withBuffer(OUT, 0);

        TaskInfo taskInfo = sqlTask.updateTask(
                Optional.of(new TaskInitialization(TEST_SESSION, Span.getInvalid(), PLAN_FRAGMENT, ImmutableMap.of())),
                ImmutableList.of(),
                Optional.of(initialBuffers),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                false);
        assertThat(taskInfo.needsPlan()).isFalse();
        assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.RUNNING);
        assertThat(taskInfo.taskStatus().outputBufferStatus().outputBuffersVersion()).hasValue(initialBuffers.getVersion());

        // an update can carry only newer output buffers
        PipelinedOutputBuffers sealedBuffers = initialBuffers.withNoMoreBufferIds();
        taskInfo = sqlTask.updateTask(
                Optional.empty(),
                ImmutableList.of(),
                Optional.of(sealedBuffers),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                false);
        assertThat(taskInfo.needsPlan()).isFalse();
        assertThat(taskInfo.taskStatus().outputBufferStatus().outputBuffersVersion()).hasValue(sealedBuffers.getVersion());

        // or only splits
        taskInfo = sqlTask.updateTask(
                Optional.empty(),
                ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(SPLIT), true)),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                false);
        assertThat(taskInfo.needsPlan()).isFalse();

        taskInfo = sqlTask.getTaskInfo(STARTING_VERSION).get();
        while (taskInfo.taskStatus().state() == TaskState.RUNNING) {
            taskInfo = sqlTask.getTaskInfo(taskInfo.taskStatus().version()).get();
        }
        assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FLUSHING);

        BufferResult results = sqlTask.getTaskResults(OUT, 0, DataSize.of(1, MEGABYTE)).get();
        assertThat(results.serializedPages()).hasSize(1);
        assertThat(getSerializedPagePositionCount(results.serializedPages().getFirst())).isEqualTo(1);

        sqlTask.destroyTaskResults(OUT);
        taskInfo = sqlTask.getTaskInfo(taskInfo.taskStatus().version()).get();
        while (taskInfo.taskStatus().state() == TaskState.FLUSHING) {
            taskInfo = sqlTask.getTaskInfo(taskInfo.taskStatus().version()).get();
        }
        assertThat(taskInfo.taskStatus().state()).isEqualTo(TaskState.FINISHED);
    }

    private SqlTask createInitialTask()
    {
        return createInitialTask(taskNotificationExecutor);
    }

    private SqlTask createInitialTask(ExecutorService notificationExecutor)
    {
        return createInitialTask(notificationExecutor, _ -> {}, _ -> {});
    }

    private SqlTask createInitialTask(
            ExecutorService notificationExecutor,
            Consumer<PlanFragment> onPlan,
            Consumer<SqlTask> onDone)
    {
        return createInitialTask(sqlTaskExecutionFactory, notificationExecutor, onPlan, onDone);
    }

    private SqlTask createInitialTask(
            SqlTaskExecutionFactory factory,
            ExecutorService notificationExecutor,
            Consumer<PlanFragment> onPlan,
            Consumer<SqlTask> onDone)
    {
        return createInitialTask(factory, notificationExecutor, onPlan, onDone, DataSize.of(32, MEGABYTE), Optional.empty());
    }

    private SqlTask createInitialTask(
            SqlTaskExecutionFactory factory,
            ExecutorService notificationExecutor,
            Consumer<PlanFragment> onPlan,
            Consumer<SqlTask> onDone,
            DataSize maxBufferSize,
            Optional<OutputBufferSpill> outputBufferSpill)
    {
        TaskId taskId = new TaskId(new StageId("query", 0), nextTaskId.incrementAndGet(), 0);
        URI location = URI.create("fake://task/" + taskId);

        QueryContext queryContext = new QueryContext(
                new QueryId("query"),
                DataSize.of(1, MEGABYTE),
                new MemoryPool(DataSize.of(1, GIGABYTE)),
                new TestingGcMonitor(),
                notificationExecutor,
                DriverYieldScanner.NOOP,
                driverTimeoutExecutor,
                DataSize.of(1, MEGABYTE),
                new SpillSpaceTracker(DataSize.of(1, GIGABYTE)));

        queryContext.addTaskContext(new TaskStateMachine(taskId, notificationExecutor), ImmutableMap.of(), testSessionBuilder().build(), () -> {}, false, false);

        return createSqlTask(
                taskId,
                location,
                "fake",
                queryContext,
                noopTracer(),
                factory,
                notificationExecutor,
                onPlan,
                onDone,
                maxBufferSize,
                DataSize.of(200, MEGABYTE),
                new ExchangeManagerRegistry(OpenTelemetry.noop(), Tracing.noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig()),
                TestSqlTask::loadRuntimeConstraintPayload,
                outputBufferSpill,
                new CounterStat());
    }
}
