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
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Multimap;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.DataSize;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.trino.Session;
import io.trino.connector.CatalogHandle;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.NodeTaskMap.PartitionedSplitCountTracker;
import io.trino.execution.StateMachine.StateChangeListener;
import io.trino.execution.TestingRemoteTaskFactory.TestingRemoteTask;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.scheduler.SplitSchedulerStats;
import io.trino.metadata.AbstractMockMetadata;
import io.trino.metadata.Metadata;
import io.trino.metadata.Split;
import io.trino.node.InternalNode;
import io.trino.node.TestingInternalNodeManager;
import io.trino.operator.RetryPolicy;
import io.trino.operator.TaskStats;
import io.trino.spi.NodeVersion;
import io.trino.spi.QueryId;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.testing.TestingSplit;
import io.trino.util.FinalizerService;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;

import java.net.URI;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.SqlStage.createSqlStage;
import static io.trino.execution.TaskTestUtils.PLAN_FRAGMENT;
import static io.trino.execution.TaskTestUtils.SPLIT;
import static io.trino.execution.TaskTestUtils.TABLE_SCAN_NODE_ID;
import static io.trino.execution.TestingRemoteTaskFactory.taskStats;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.ARBITRARY;
import static io.trino.metadata.AbstractMockMetadata.dummyMetadata;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SOURCE_DISTRIBUTION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.type.UnknownType.UNKNOWN;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Fail.fail;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestSqlStage
{
    private ExecutorService executor;
    private ScheduledExecutorService scheduledExecutor;

    @BeforeAll
    public void setUp()
    {
        executor = newFixedThreadPool(100, daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
        scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));
    }

    @AfterAll
    public void tearDown()
    {
        executor.shutdownNow();
        executor = null;
        scheduledExecutor.shutdownNow();
        scheduledExecutor = null;
    }

    @Test
    @Timeout(2 * 60)
    public void testFinalStageInfo()
            throws Exception
    {
        // run test a few times to catch any race conditions
        // this is not done with TestNG invocation count so there can be a global time limit on the test
        for (int iteration = 0; iteration < 10; iteration++) {
            testFinalStageInfoInternal();
        }
    }

    @Test
    public void testTableCredentialsAreLazilyResolved()
    {
        AtomicInteger callCount = new AtomicInteger();
        Metadata metadata = new AbstractMockMetadata()
        {
            @Override
            public Optional<ConnectorTableCredentials> getTableCredentials(Session s, CatalogHandle catalogHandle, ConnectorTableHandle tableHandle)
            {
                callCount.incrementAndGet();
                return Optional.empty();
            }
        };

        SqlStage stage = createSqlStage(
                metadata,
                new StageId(new QueryId("query"), 0),
                createScanPlanFragment(),
                ImmutableMap.of(),
                new MockRemoteTaskFactory(executor, scheduledExecutor),
                TEST_SESSION,
                true,
                new NodeTaskMap(new FinalizerService()),
                TestingInternalNodeManager.createDefault(),
                executor,
                noopTracer(),
                Span.getInvalid(),
                new SplitSchedulerStats(),
                (_, _) -> OptionalInt.empty());

        // Extraction does not run at stage construction
        assertThat(callCount).hasValue(0);

        // First createTask triggers extraction
        createTestTask(stage, 0);
        assertThat(callCount).hasValue(1);

        // Subsequent createTasks reuse the memoized result
        createTestTask(stage, 1);
        createTestTask(stage, 2);
        assertThat(callCount).hasValue(1);

        stage.finish();
    }

    @Test
    public void testTableCredentialsResolvedUnderStageSpan()
    {
        AtomicReference<SpanContext> credentialsSpanContext = new AtomicReference<>();
        Metadata metadata = new AbstractMockMetadata()
        {
            @Override
            public Optional<ConnectorTableCredentials> getTableCredentials(Session s, CatalogHandle catalogHandle, ConnectorTableHandle tableHandle)
            {
                credentialsSpanContext.set(Span.current().getSpanContext());
                return Optional.empty();
            }
        };

        SqlStage stage = createSqlStage(
                metadata,
                new StageId(new QueryId("query"), 0),
                createScanPlanFragment(),
                ImmutableMap.of(),
                new MockRemoteTaskFactory(executor, scheduledExecutor),
                TEST_SESSION,
                true,
                new NodeTaskMap(new FinalizerService()),
                TestingInternalNodeManager.createDefault(),
                executor,
                SdkTracerProvider.builder()
                        .addSpanProcessor(SimpleSpanProcessor.create(InMemorySpanExporter.create()))
                        .build()
                        .get("test"),
                Span.getInvalid(),
                new SplitSchedulerStats(),
                (_, _) -> OptionalInt.empty());

        createTestTask(stage, 0);
        assertThat(credentialsSpanContext.get()).isEqualTo(stage.getStageSpan().getSpanContext());

        stage.finish();
    }

    @Test
    public void testTableCredentialsSeeLateUpdate()
    {
        AtomicReference<Optional<ConnectorTableCredentials>> response = new AtomicReference<>(Optional.empty());
        Metadata metadata = new AbstractMockMetadata()
        {
            @Override
            public Optional<ConnectorTableCredentials> getTableCredentials(Session s, CatalogHandle catalogHandle, ConnectorTableHandle tableHandle)
            {
                return response.get();
            }
        };

        AtomicReference<Map<PlanNodeId, ConnectorTableCredentials>> capturedCredentials = new AtomicReference<>();
        RemoteTaskFactory capturingFactory = new RemoteTaskFactory()
        {
            private final RemoteTaskFactory delegate = new MockRemoteTaskFactory(executor, scheduledExecutor);

            @Override
            public RemoteTask createRemoteTask(
                    Session session,
                    Span stageSpan,
                    TaskId taskId,
                    InternalNode node,
                    boolean speculative,
                    PlanFragment fragment,
                    Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
                    Multimap<PlanNodeId, Split> initialSplits,
                    OutputBuffers outputBuffers,
                    PartitionedSplitCountTracker partitionedSplitCountTracker,
                    Set<DynamicFilterId> outboundDynamicFilterIds,
                    Optional<DataSize> estimatedMemory,
                    boolean summarizeTaskInfo)
            {
                capturedCredentials.set(tableCredentials);
                return delegate.createRemoteTask(session, stageSpan, taskId, node, speculative, fragment, tableCredentials, initialSplits, outputBuffers, partitionedSplitCountTracker, outboundDynamicFilterIds, estimatedMemory, summarizeTaskInfo);
            }
        };

        SqlStage stage = createSqlStage(
                metadata,
                new StageId(new QueryId("query"), 0),
                createScanPlanFragment(),
                ImmutableMap.of(),
                capturingFactory,
                TEST_SESSION,
                true,
                new NodeTaskMap(new FinalizerService()),
                TestingInternalNodeManager.createDefault(),
                executor,
                noopTracer(),
                Span.getInvalid(),
                new SplitSchedulerStats(),
                (_, _) -> OptionalInt.empty());

        // Simulate a split source populating credentials after stage construction but before first task creation.
        ConnectorTableCredentials credentials = new ConnectorTableCredentials() {};
        response.set(Optional.of(credentials));

        createTestTask(stage, 0);

        assertThat(capturedCredentials.get())
                .containsExactly(Map.entry(TABLE_SCAN_NODE_ID, credentials));

        stage.finish();
    }

    @Test
    public void testTaskIsCreatedOnCurrentNodeInstance()
    {
        InternalNode currentNode = new InternalNode("node", "current-instance", URI.create("http://node/"), NodeVersion.UNKNOWN, false);
        // the node was selected before the worker was restarted
        InternalNode staleNode = new InternalNode("node", "previous-instance", URI.create("http://node/"), NodeVersion.UNKNOWN, false);

        AtomicReference<InternalNode> taskNode = new AtomicReference<>();
        RemoteTaskFactory capturingFactory = new RemoteTaskFactory()
        {
            private final RemoteTaskFactory delegate = new MockRemoteTaskFactory(executor, scheduledExecutor);

            @Override
            public RemoteTask createRemoteTask(
                    Session session,
                    Span stageSpan,
                    TaskId taskId,
                    InternalNode node,
                    boolean speculative,
                    PlanFragment fragment,
                    Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
                    Multimap<PlanNodeId, Split> initialSplits,
                    OutputBuffers outputBuffers,
                    PartitionedSplitCountTracker partitionedSplitCountTracker,
                    Set<DynamicFilterId> outboundDynamicFilterIds,
                    Optional<DataSize> estimatedMemory,
                    boolean summarizeTaskInfo)
            {
                taskNode.set(node);
                return delegate.createRemoteTask(session, stageSpan, taskId, node, speculative, fragment, tableCredentials, initialSplits, outputBuffers, partitionedSplitCountTracker, outboundDynamicFilterIds, estimatedMemory, summarizeTaskInfo);
            }
        };

        NodeTaskMap nodeTaskMap = new NodeTaskMap(new FinalizerService());
        SqlStage stage = createSqlStage(
                dummyMetadata(),
                new StageId(new QueryId("query"), 0),
                createScanPlanFragment(),
                ImmutableMap.of(),
                capturingFactory,
                TEST_SESSION,
                true,
                nodeTaskMap,
                TestingInternalNodeManager.createDefault(currentNode),
                executor,
                noopTracer(),
                Span.getInvalid(),
                new SplitSchedulerStats(),
                (_, _) -> OptionalInt.empty());

        stage.createTask(
                staleNode,
                0,
                0,
                Optional.empty(),
                OptionalInt.empty(),
                PipelinedOutputBuffers.createInitial(ARBITRARY),
                ImmutableListMultimap.of(TABLE_SCAN_NODE_ID, SPLIT.split()),
                ImmutableSet.of(),
                Optional.empty(),
                false);

        assertThat(taskNode.get()).isEqualTo(currentNode);
        // splits are accounted to the node the node scheduler looks up
        assertThat(nodeTaskMap.getPartitionedSplitsOnNode(currentNode).getCount()).isEqualTo(1);
        assertThat(nodeTaskMap.getPartitionedSplitsOnNode(staleNode).getCount()).isEqualTo(0);

        stage.finish();
    }

    @Test
    public void testDataSizesMatchStageInfo()
    {
        Map<Integer, TaskStats> statsByPartition = ImmutableMap.of(
                0, taskStats(1_500, 300, 700),
                1, taskStats(2_500, 900, 1_100));

        TestingRemoteTaskFactory taskFactory = new TestingRemoteTaskFactory(taskId -> statsByPartition.get(taskId.partitionId()));

        SqlStage stage = createSqlStage(
                dummyMetadata(),
                new StageId(new QueryId("query"), 0),
                createScanPlanFragment(),
                ImmutableMap.of(),
                taskFactory,
                TEST_SESSION,
                true,
                new NodeTaskMap(new FinalizerService()),
                TestingInternalNodeManager.createDefault(),
                executor,
                noopTracer(),
                Span.getInvalid(),
                new SplitSchedulerStats(),
                (_, _) -> OptionalInt.empty());

        createTestTask(stage, 0);
        createTestTask(stage, 1);

        StageInfo stageInfo = stage.getStageInfo();
        assertThat(stage.getPhysicalInputDataSize())
                .isEqualTo(4_000)
                .isEqualTo(stageInfo.stageStats().getPhysicalInputDataSize().toBytes());
        assertThat(stage.getPhysicalWrittenDataSize())
                .isEqualTo(1_200)
                .isEqualTo(stageInfo.stageStats().getPhysicalWrittenDataSize().toBytes());
        assertThat(stage.getOutputDataSize())
                .isEqualTo(1_800)
                .isEqualTo(stageInfo.stageStats().getOutputDataSize().toBytes());

        stage.finish();
    }

    @Test
    public void testFinalStageInfoReportsNoTaskMemory()
    {
        DataSize taskMemory = DataSize.of(1, MEGABYTE);
        List<StateChangeListener<TaskStatus>> statusListeners = new ArrayList<>();
        List<StateChangeListener<TaskInfo>> finalTaskInfoListeners = new ArrayList<>();
        AtomicReference<RemoteTask> remoteTask = new AtomicReference<>();
        // the task reports a memory reservation, and its status and final info reach the stage only when the test delivers them
        RemoteTaskFactory memoryReportingFactory = new RemoteTaskFactory()
        {
            @Override
            public RemoteTask createRemoteTask(
                    Session session,
                    Span stageSpan,
                    TaskId taskId,
                    InternalNode node,
                    boolean speculative,
                    PlanFragment fragment,
                    Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
                    Multimap<PlanNodeId, Split> initialSplits,
                    OutputBuffers outputBuffers,
                    PartitionedSplitCountTracker partitionedSplitCountTracker,
                    Set<DynamicFilterId> outboundDynamicFilterIds,
                    Optional<DataSize> estimatedMemory,
                    boolean summarizeTaskInfo)
            {
                TestingRemoteTask task = new TestingRemoteTask(taskId, node.getNodeIdentifier(), fragment)
                {
                    @Override
                    public void addStateChangeListener(StateChangeListener<TaskStatus> stateChangeListener)
                    {
                        statusListeners.add(stateChangeListener);
                    }

                    @Override
                    public void addFinalTaskInfoListener(StateChangeListener<TaskInfo> stateChangeListener)
                    {
                        finalTaskInfoListeners.add(stateChangeListener);
                    }
                };
                task.setMemoryReservation(taskMemory);
                remoteTask.set(task);
                return task;
            }
        };

        SqlStage stage = createSqlStage(
                dummyMetadata(),
                new StageId(new QueryId("query"), 0),
                createScanPlanFragment(),
                ImmutableMap.of(),
                memoryReportingFactory,
                TEST_SESSION,
                true,
                new NodeTaskMap(new FinalizerService()),
                TestingInternalNodeManager.createDefault(),
                executor,
                noopTracer(),
                Span.getInvalid(),
                new SplitSchedulerStats(),
                (_, _) -> OptionalInt.empty());

        createTestTask(stage, 0);
        RemoteTask task = remoteTask.get();
        statusListeners.forEach(listener -> listener.stateChanged(task.getTaskStatus()));
        assertThat(stage.getUserMemoryReservation()).isEqualTo(taskMemory.toBytes());

        // cancels the task, whose done status has not reached the stage yet
        stage.finish();

        // a stage info taken before the done status is processed looks final
        StageInfo liveStageInfo = stage.getStageInfo();
        assertThat(liveStageInfo.isFinalStageInfo()).isTrue();
        assertThat(liveStageInfo.stageStats().getUserMemoryReservation().toBytes()).isZero();
        assertThat(liveStageInfo.stageStats().getTotalMemoryReservation().toBytes()).isZero();

        // the final task info can arrive before the done status, and freezes the stage info
        finalTaskInfoListeners.forEach(listener -> listener.stateChanged(task.getTaskInfo()));
        StageInfo finalStageInfo = stage.getStageInfo();
        assertThat(finalStageInfo.isFinalStageInfo()).isTrue();
        assertThat(finalStageInfo.stageStats().getUserMemoryReservation().toBytes()).isZero();
        assertThat(finalStageInfo.stageStats().getTotalMemoryReservation().toBytes()).isZero();

        // the done status arrives last and leaves the frozen stage info unchanged
        statusListeners.forEach(listener -> listener.stateChanged(task.getTaskStatus()));
        assertThat(stage.getStageInfo()).isSameAs(finalStageInfo);
    }

    @Test
    public void testTaskFragmentCarriesStagePartitionCount()
    {
        AtomicReference<PlanFragment> taskFragment = new AtomicReference<>();
        RemoteTaskFactory capturingFactory = new RemoteTaskFactory()
        {
            private final RemoteTaskFactory delegate = new MockRemoteTaskFactory(executor, scheduledExecutor);

            @Override
            public RemoteTask createRemoteTask(
                    Session session,
                    Span stageSpan,
                    TaskId taskId,
                    InternalNode node,
                    boolean speculative,
                    PlanFragment fragment,
                    Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
                    Multimap<PlanNodeId, Split> initialSplits,
                    OutputBuffers outputBuffers,
                    PartitionedSplitCountTracker partitionedSplitCountTracker,
                    Set<DynamicFilterId> outboundDynamicFilterIds,
                    Optional<DataSize> estimatedMemory,
                    boolean summarizeTaskInfo)
            {
                taskFragment.set(fragment);
                return delegate.createRemoteTask(session, stageSpan, taskId, node, speculative, fragment, tableCredentials, initialSplits, outputBuffers, partitionedSplitCountTracker, outboundDynamicFilterIds, estimatedMemory, summarizeTaskInfo);
            }
        };

        SqlStage stage = createSqlStage(
                dummyMetadata(),
                new StageId(new QueryId("query"), 0),
                createScanPlanFragment(),
                ImmutableMap.of(),
                capturingFactory,
                TEST_SESSION,
                true,
                new NodeTaskMap(new FinalizerService()),
                TestingInternalNodeManager.createDefault(),
                executor,
                noopTracer(),
                Span.getInvalid(),
                new SplitSchedulerStats(),
                (_, _) -> OptionalInt.empty());

        stage.createTask(
                new InternalNode("node", "node-instance", URI.create("http://node/"), NodeVersion.UNKNOWN, false),
                0,
                0,
                OptionalInt.of(7),
                Optional.empty(),
                OptionalInt.empty(),
                false,
                PipelinedOutputBuffers.createInitial(ARBITRARY),
                ImmutableListMultimap.of(TABLE_SCAN_NODE_ID, SPLIT.split()),
                ImmutableSet.of(),
                Optional.empty(),
                false);

        // only the coordinator knows how many tasks its stage has, so the task learns it from its fragment
        assertThat(taskFragment.get().getPartitionCount()).hasValue(7);
        assertThat(stage.getFragment().getPartitionCount()).isEmpty();

        stage.finish();
    }

    private void createTestTask(SqlStage stage, int partition)
    {
        InternalNode node = new InternalNode("node" + partition, "node" + partition + "-instance", URI.create("http://node/" + partition), NodeVersion.UNKNOWN, false);
        stage.createTask(
                node,
                partition,
                0,
                Optional.empty(),
                OptionalInt.empty(),
                PipelinedOutputBuffers.createInitial(ARBITRARY),
                ImmutableListMultimap.of(TABLE_SCAN_NODE_ID, SPLIT.split()),
                ImmutableSet.of(),
                Optional.empty(),
                false);
    }

    private void testFinalStageInfoInternal()
            throws Exception
    {
        NodeTaskMap nodeTaskMap = new NodeTaskMap(new FinalizerService());

        StageId stageId = new StageId(new QueryId("query"), 0);
        SqlStage stage = createSqlStage(
                dummyMetadata(),
                stageId,
                createExchangePlanFragment(),
                ImmutableMap.of(),
                new MockRemoteTaskFactory(executor, scheduledExecutor),
                TEST_SESSION,
                true,
                nodeTaskMap,
                TestingInternalNodeManager.createDefault(),
                executor,
                noopTracer(),
                Span.getInvalid(),
                new SplitSchedulerStats(),
                (_, _) -> OptionalInt.empty());

        // add listener that fetches stage info when the final status is available
        SettableFuture<StageInfo> finalStageInfo = SettableFuture.create();
        stage.addFinalStageInfoListener(finalStageInfo::set);

        // in a background thread add a ton of tasks
        CompletableFuture<Void> stopped = new CompletableFuture<>();
        CountDownLatch countDownLatch = new CountDownLatch(1000);
        List<MockRemoteTaskFactory.MockRemoteTask> createdTasks = Collections.synchronizedList(new ArrayList<>(2000));
        Future<?> addTasksTask = executor.submit(() -> {
            try {
                PlanNodeId planNodeId = stage.getFragment().getPartitionedSources().get(0);
                ImmutableListMultimap<PlanNodeId, Split> initialSplits = ImmutableListMultimap.of(planNodeId, new Split(TEST_CATALOG_HANDLE, new TestingSplit(true, ImmutableList.of())));
                for (int i = 0; i < 1_000_000; i++) {
                    if (Thread.interrupted()) {
                        return;
                    }
                    InternalNode node = new InternalNode(
                            "source" + i,
                            "source" + i + "-instance",
                            URI.create("http://10.0.0." + (i / 10_000) + ":" + (i % 10_000)),
                            NodeVersion.UNKNOWN,
                            false);
                    Optional<RemoteTask> created = stage.createTask(
                            node,
                            i,
                            0,
                            Optional.empty(),
                            OptionalInt.empty(),
                            PipelinedOutputBuffers.createInitial(ARBITRARY),
                            initialSplits,
                            ImmutableSet.of(),
                            Optional.empty(),
                            false);
                    if (created.isPresent()) {
                        if (created.get() instanceof MockRemoteTaskFactory.MockRemoteTask mockTask) {
                            mockTask.start();
                            mockTask.startSplits(1);
                            createdTasks.add(mockTask);
                            countDownLatch.countDown();
                        }
                        else {
                            fail("Expected an instance of MockRemoteTask");
                        }
                    }
                }
            }
            finally {
                while (countDownLatch.getCount() > 0) {
                    countDownLatch.countDown();
                }
                stopped.complete(null);
            }
        });

        // wait for some tasks to be created, and then abort the stage
        countDownLatch.await();
        stage.finish();
        assertThat(createdTasks.size() >= 1000).isTrue();

        StageInfo stageInfo = stage.getStageInfo();
        // stage should not report final info because all tasks have a running driver, but
        // all tasks should be cancelling
        for (TaskInfo info : stageInfo.tasks()) {
            // Tasks can race with the stage finish operation and be cancelled fully before
            // starting any splits running. These can report either cancelling or fully cancelled
            // depending on the timing of TaskInfo being created
            TaskState taskState = info.taskStatus().state();
            int runningSplits = info.taskStatus().runningPartitionedDrivers();
            if (runningSplits == 0) {
                assertThat(taskState == TaskState.CANCELING || taskState == TaskState.CANCELED)
                        .describedAs("unexpected task state: " + taskState)
                        .isTrue();
            }
            else {
                assertThat(taskState).isEqualTo(TaskState.CANCELING);
                assertThat(runningSplits > 0)
                        .describedAs("must be running splits to not be already canceled")
                        .isTrue();
            }
        }
        assertThat(finalStageInfo.isDone()).isFalse();

        // cancel the background thread adding tasks
        addTasksTask.cancel(true);
        // wait for the background thread to acknowledge having stopped new task creations
        // so that we know that all tasks are present in the createdTasks list
        stopped.join();

        // finishing all running splits on the task should trigger termination complete
        createdTasks.forEach(task -> {
            task.clearSplits();
            assertThat(task.getTaskStatus().state()).isEqualTo(TaskState.CANCELED);
        });

        // once the final stage info is available, verify that it is complete
        stageInfo = finalStageInfo.get(1, MINUTES);
        assertThat(stageInfo.tasks()).isNotEmpty();
        assertThat(stageInfo.isFinalStageInfo()).isTrue();
        assertThat(stage.getStageInfo()).isSameAs(stageInfo);
    }

    private static PlanFragment createExchangePlanFragment()
    {
        PlanNode planNode = new RemoteSourceNode(
                new PlanNodeId("exchange"),
                ImmutableList.of(new PlanFragmentId("source")),
                ImmutableList.of(new Symbol(UNKNOWN, "column")),
                Optional.empty(),
                REPARTITION,
                RetryPolicy.NONE);

        return new PlanFragment(
                new PlanFragmentId("exchange_fragment_id"),
                planNode,
                ImmutableSet.copyOf(planNode.getOutputSymbols()),
                SOURCE_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(planNode.getId()),
                new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), planNode.getOutputSymbols()),
                OptionalInt.empty(),
                StatsAndCosts.empty(),
                ImmutableList.of(),
                ImmutableMap.of());
    }

    private static PlanFragment createScanPlanFragment()
    {
        return PLAN_FRAGMENT.withOutputPartitioning(Optional.empty(), OptionalInt.empty(), false);
    }
}
