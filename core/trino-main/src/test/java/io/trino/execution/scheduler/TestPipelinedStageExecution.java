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
package io.trino.execution.scheduler;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableMultimap;
import com.google.common.collect.ImmutableSet;
import io.opentelemetry.api.trace.Span;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.MockRemoteTaskFactory;
import io.trino.execution.MockRemoteTaskFactory.MockRemoteTask;
import io.trino.execution.NodeTaskMap;
import io.trino.execution.SqlStage;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.PipelinedBufferInfo;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.node.InternalNode;
import io.trino.node.TestingInternalNodeManager;
import io.trino.operator.RetryPolicy;
import io.trino.spi.NodeVersion;
import io.trino.spi.QueryId;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.util.FinalizerService;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Consumer;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.scheduler.PipelinedStageExecution.createPipelinedStageExecution;
import static io.trino.execution.scheduler.StageExecution.State.FINISHED;
import static io.trino.metadata.AbstractMockMetadata.dummyMetadata;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
final class TestPipelinedStageExecution
{
    private static final QueryId QUERY_ID = new QueryId("query");
    private static final PlanFragmentId SHARED = new PlanFragmentId("shared");
    private static final PlanFragmentId BUILD = new PlanFragmentId("build");
    private static final PlanNodeId PROBE_SOURCE = new PlanNodeId("other_join_probe");
    private static final PlanNodeId BUILD_SOURCE = new PlanNodeId("other_join_build");
    private static final InternalNode NODE = new InternalNode("node", "node-instance", URI.create("http://127.0.0.1:11"), NodeVersion.UNKNOWN, false);

    private final ScheduledExecutorService scheduledExecutor = newScheduledThreadPool(1, daemonThreadsNamed("test-scheduled-%s"));
    private final MockRemoteTaskFactory remoteTaskFactory = new MockRemoteTaskFactory(directExecutor(), scheduledExecutor);
    private final FinalizerService finalizerService = new FinalizerService();

    @BeforeAll
    void setUp()
    {
        finalizerService.start();
    }

    @AfterAll
    void tearDown()
    {
        scheduledExecutor.shutdownNow();
        finalizerService.destroy();
    }

    @Test
    void testAbandonOutputBuffers()
    {
        // the shared fragment is read by both sides of the self join and by the probe side of the other join
        PlanFragment selfJoin = createJoinFragment("self_join", SHARED, SHARED);
        PlanFragment otherJoin = createJoinFragment("other_join", SHARED, BUILD);
        ExchangeConsumers exchangeConsumers = ExchangeConsumers.create(ImmutableList.of(selfJoin, otherJoin));
        PartitionedPipelinedOutputBufferManager sharedOutputBufferManager = new PartitionedPipelinedOutputBufferManager(FIXED_HASH_DISTRIBUTION, 2, 3);
        PartitionedPipelinedOutputBufferManager buildOutputBufferManager = new PartitionedPipelinedOutputBufferManager(FIXED_HASH_DISTRIBUTION, 2);
        PipelinedStageExecution stageExecution = createStageExecution(otherJoin, exchangeConsumers, sharedOutputBufferManager, buildOutputBufferManager);

        stageExecution.beginScheduling();
        var _ = stageExecution.scheduleTask(NODE, 0, ImmutableMultimap.of()).orElseThrow();
        MockRemoteTask task = (MockRemoteTask) stageExecution.scheduleTask(NODE, 1, ImmutableMultimap.of()).orElseThrow();
        MockRemoteTask sharedTask = createSourceTask(1);
        stageExecution.getTaskLifecycleListener().taskCreated(SHARED, sharedTask);
        stageExecution.getTaskLifecycleListener().taskCreated(BUILD, createSourceTask(2));

        task.abandonRemoteSources(ImmutableSet.of(PROBE_SOURCE, BUILD_SOURCE));

        // the task reads partition 1 as the third consumer of the shared fragment
        assertThat(sharedOutputBufferManager.getOutputBuffers().getAbandonedBufferIds()).containsExactly(new OutputBufferId(5));
        assertThat(buildOutputBufferManager.getOutputBuffers().getAbandonedBufferIds()).containsExactly(new OutputBufferId(1));
        // the source task destroys only the abandoned buffer, other consumers of partition 1 still read theirs
        assertThat(finishedBuffers(sharedTask)).containsExactly(new OutputBufferId(5));
    }

    @Test
    void testAbandonOutputBuffersOfSharedSourceAfterStageFinished()
    {
        PlanFragment selfJoin = createJoinFragment("self_join", SHARED, SHARED);
        PlanFragment otherJoin = createJoinFragment("other_join", SHARED, BUILD);
        ExchangeConsumers exchangeConsumers = ExchangeConsumers.create(ImmutableList.of(selfJoin, otherJoin));
        PartitionedPipelinedOutputBufferManager sharedOutputBufferManager = new PartitionedPipelinedOutputBufferManager(FIXED_HASH_DISTRIBUTION, 1, 3);
        PartitionedPipelinedOutputBufferManager buildOutputBufferManager = new PartitionedPipelinedOutputBufferManager(FIXED_HASH_DISTRIBUTION, 1);
        PipelinedStageExecution stageExecution = createStageExecution(otherJoin, exchangeConsumers, sharedOutputBufferManager, buildOutputBufferManager);

        stageExecution.beginScheduling();
        MockRemoteTask task = (MockRemoteTask) stageExecution.scheduleTask(NODE, 0, ImmutableMultimap.of()).orElseThrow();
        stageExecution.schedulingComplete();

        // the last task finishes after it stopped reading its sources early
        task.setAbandonedRemoteSources(ImmutableSet.of(PROBE_SOURCE, BUILD_SOURCE));
        stageExecution.getTaskLifecycleListener().noMoreTasks(SHARED);
        stageExecution.getTaskLifecycleListener().noMoreTasks(BUILD);
        assertThat(stageExecution.getState()).isEqualTo(FINISHED);

        // the shared source keeps running for its other consumers, the build source is cancelled
        assertThat(sharedOutputBufferManager.getOutputBuffers().getAbandonedBufferIds()).containsExactly(new OutputBufferId(2));
        assertThat(buildOutputBufferManager.getOutputBuffers().getAbandonedBufferIds()).isEmpty();
    }

    @Test
    void testCancelAbandonsBuffersOfSharedSource()
    {
        // the other join is the third consumer of each partition
        PartitionedPipelinedOutputBufferManager partitioned = new PartitionedPipelinedOutputBufferManager(FIXED_HASH_DISTRIBUTION, 2, 3);
        assertAbandonedBuffers(PipelinedStageExecution::cancel, partitioned, new OutputBufferId(2), new OutputBufferId(5));

        // only the buffer of the task that was created is known
        BroadcastPipelinedOutputBufferManager broadcast = new BroadcastPipelinedOutputBufferManager(3);
        broadcast.addOutputBuffer(new OutputBufferId(0));
        broadcast.addOutputBuffer(new OutputBufferId(1));
        assertAbandonedBuffers(PipelinedStageExecution::cancel, broadcast, new OutputBufferId(2));
    }

    @Test
    void testFailedStageKeepsBuffersOfSharedSource()
    {
        // a task takes the end of an abandoned buffer for the end of the output, and could finish as if it had read everything
        assertAbandonedBuffers(stage -> stage.fail(new RuntimeException("failed")), new PartitionedPipelinedOutputBufferManager(FIXED_HASH_DISTRIBUTION, 2, 3));
        assertAbandonedBuffers(PipelinedStageExecution::abort, new PartitionedPipelinedOutputBufferManager(FIXED_HASH_DISTRIBUTION, 2, 3));
    }

    private void assertAbandonedBuffers(Consumer<PipelinedStageExecution> endStage, PipelinedOutputBufferManager sharedOutputBufferManager, OutputBufferId... expected)
    {
        PlanFragment selfJoin = createJoinFragment("self_join", SHARED, SHARED);
        PlanFragment otherJoin = createJoinFragment("other_join", SHARED, BUILD);
        ExchangeConsumers exchangeConsumers = ExchangeConsumers.create(ImmutableList.of(selfJoin, otherJoin));
        PartitionedPipelinedOutputBufferManager buildOutputBufferManager = new PartitionedPipelinedOutputBufferManager(FIXED_HASH_DISTRIBUTION, 2);
        PipelinedStageExecution stageExecution = createStageExecution(otherJoin, exchangeConsumers, sharedOutputBufferManager, buildOutputBufferManager);

        // the stage ends before it has a task for the second partition
        stageExecution.beginScheduling();
        var _ = stageExecution.scheduleTask(NODE, 0, ImmutableMultimap.of()).orElseThrow();
        MockRemoteTask sourceTask = createSourceTask(1);
        stageExecution.getTaskLifecycleListener().taskCreated(SHARED, sourceTask);
        endStage.accept(stageExecution);

        assertThat(sharedOutputBufferManager.getOutputBuffers().getAbandonedBufferIds()).containsExactly(expected);
        assertThat(finishedBuffers(sourceTask)).containsExactly(expected);
        // the build source has no other consumer, so it ends too
        assertThat(buildOutputBufferManager.getOutputBuffers().getAbandonedBufferIds()).isEmpty();

        MockRemoteTask laterSourceTask = createSourceTask(1);
        stageExecution.getTaskLifecycleListener().taskCreated(SHARED, laterSourceTask);
        assertThat(finishedBuffers(laterSourceTask)).containsExactly(expected);
    }

    private static List<OutputBufferId> finishedBuffers(MockRemoteTask task)
    {
        return task.getTaskInfo().outputBuffers().pipelinedBufferStates().orElseThrow().stream()
                .filter(PipelinedBufferInfo::finished)
                .map(PipelinedBufferInfo::bufferId)
                .collect(toImmutableList());
    }

    private PipelinedStageExecution createStageExecution(
            PlanFragment fragment,
            ExchangeConsumers exchangeConsumers,
            PipelinedOutputBufferManager sharedOutputBufferManager,
            PipelinedOutputBufferManager buildOutputBufferManager)
    {
        TestingInternalNodeManager nodeManager = TestingInternalNodeManager.createDefault();
        SqlStage stage = SqlStage.createSqlStage(
                dummyMetadata(),
                new StageId(QUERY_ID, 0),
                fragment,
                ImmutableMap.of(),
                remoteTaskFactory,
                TEST_SESSION,
                true,
                new NodeTaskMap(finalizerService),
                nodeManager,
                directExecutor(),
                noopTracer(),
                Span.getInvalid(),
                new SplitSchedulerStats(),
                (_, _) -> OptionalInt.empty());
        Map<PlanFragmentId, PipelinedOutputBufferManager> outputBufferManagers = ImmutableMap.of(
                fragment.getId(), new PartitionedPipelinedOutputBufferManager(FIXED_HASH_DISTRIBUTION, 1),
                SHARED, sharedOutputBufferManager,
                BUILD, buildOutputBufferManager);
        return createPipelinedStageExecution(
                stage,
                outputBufferManagers,
                exchangeConsumers,
                StageCheckpoints.EMPTY,
                TaskLifecycleListener.NO_OP,
                nodeManager,
                directExecutor(),
                OptionalInt.empty(),
                new int[] {0},
                OptionalInt.empty(),
                false,
                0);
    }

    private MockRemoteTask createSourceTask(int stageId)
    {
        TaskId taskId = new TaskId(new StageId(QUERY_ID, stageId), 0, 0);
        return remoteTaskFactory.createTableScanTask(taskId, NODE, ImmutableList.of(), new NodeTaskMap(finalizerService).createPartitionedSplitCountTracker(NODE, taskId));
    }

    private static PlanFragment createJoinFragment(String name, PlanFragmentId probeFragmentId, PlanFragmentId buildFragmentId)
    {
        RemoteSourceNode probe = new RemoteSourceNode(new PlanNodeId(name + "_probe"), probeFragmentId, ImmutableList.of(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        RemoteSourceNode build = new RemoteSourceNode(new PlanNodeId(name + "_build"), buildFragmentId, ImmutableList.of(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        PlanNode join = new JoinNode(
                new PlanNodeId(name),
                INNER,
                probe,
                build,
                ImmutableList.of(),
                probe.getOutputSymbols(),
                build.getOutputSymbols(),
                false,
                Optional.empty(),
                Optional.of(PARTITIONED),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
        return new PlanFragment(
                new PlanFragmentId(name),
                join,
                ImmutableSet.of(),
                FIXED_HASH_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(),
                new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), join.getOutputSymbols()),
                OptionalInt.empty(),
                StatsAndCosts.empty(),
                ImmutableList.of(),
                ImmutableMap.of());
    }
}
