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
package io.trino.execution.scheduler.faulttolerant;

import com.google.common.collect.ImmutableMap;
import io.opentelemetry.api.trace.Span;
import io.trino.execution.NodeTaskMap;
import io.trino.execution.QueryInfo;
import io.trino.execution.QueryStateMachine;
import io.trino.execution.SqlStage;
import io.trino.execution.StageId;
import io.trino.execution.TestingRemoteTaskFactory;
import io.trino.execution.scheduler.SplitSchedulerStats;
import io.trino.execution.scheduler.faulttolerant.EventDrivenFaultTolerantQueryScheduler.StageRegistry;
import io.trino.node.InternalNode;
import io.trino.node.TestingInternalNodeManager;
import io.trino.operator.TaskStats;
import io.trino.spi.NodeVersion;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.SubPlan;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.util.FinalizerService;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.net.URI;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ExecutorService;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.SqlStage.createSqlStage;
import static io.trino.execution.TestingRemoteTaskFactory.taskStats;
import static io.trino.execution.scheduler.TestStageManager.createQueryStateMachine;
import static io.trino.execution.scheduler.TestStageManager.createTask;
import static io.trino.execution.scheduler.TestStageManager.createTwoStagePlan;
import static io.trino.metadata.AbstractMockMetadata.dummyMetadata;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestStageRegistry
{
    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));

    @AfterAll
    public void tearDown()
    {
        executor.shutdownNow();
    }

    @Test
    public void testOutputDataSizeBeforeRootStageIsCreated()
    {
        PlanFragmentId rootFragmentId = new PlanFragmentId("0");
        PlanFragmentId childFragmentId = new PlanFragmentId("1");
        SubPlan subPlan = createTwoStagePlan(rootFragmentId, childFragmentId);
        PlanFragment rootFragment = subPlan.getFragment();
        PlanFragment childFragment = subPlan.getChildren().getFirst().getFragment();

        Map<Integer, TaskStats> statsByStageId = ImmutableMap.of(
                0, taskStats(2_000, 1_000, 500),
                1, taskStats(10_000, 3_000, 50_000));

        TestingRemoteTaskFactory taskFactory = new TestingRemoteTaskFactory(taskId -> statsByStageId.get(taskId.stageId().id()));
        QueryStateMachine stateMachine = createQueryStateMachine(executor);
        StageRegistry stageRegistry = new StageRegistry(stateMachine, dummyMetadata(), subPlan);

        // Before any stages are created, all data size stats return 0
        assertThat(stageRegistry.getPhysicalInputDataSize()).isZero();
        assertThat(stageRegistry.getPhysicalWrittenDataSize()).isZero();
        assertThat(stageRegistry.getOutputDataSize()).isZero();

        InternalNode node = new InternalNode("node0", "node0-instance", URI.create("http://node/0"), NodeVersion.UNKNOWN, false);
        NodeTaskMap nodeTaskMap = new NodeTaskMap(new FinalizerService());
        TestingInternalNodeManager nodeManager = TestingInternalNodeManager.createDefault(node);

        // Add only the child stage first (root stage does not exist yet in StageRegistry)
        SqlStage childStage = createSqlStage(
                dummyMetadata(),
                StageId.create(stateMachine.getQueryId(), childFragmentId),
                childFragment,
                stageRegistry.getTables(childFragmentId),
                taskFactory,
                TEST_SESSION,
                true,
                nodeTaskMap,
                nodeManager,
                executor,
                noopTracer(),
                Span.getInvalid(),
                new SplitSchedulerStats(),
                (_, _) -> OptionalInt.empty());
        stageRegistry.add(childStage);
        createTask(childStage, node);

        QueryInfo queryInfoBeforeRoot = stateMachine.updateQueryInfo(Optional.of(stageRegistry.getStages()));
        assertThat(stageRegistry.getPhysicalInputDataSize())
                .isEqualTo(10_000)
                .isEqualTo(queryInfoBeforeRoot.getQueryStats().getPhysicalInputDataSize().toBytes());
        assertThat(stageRegistry.getPhysicalWrittenDataSize())
                .isEqualTo(3_000)
                .isEqualTo(queryInfoBeforeRoot.getQueryStats().getPhysicalWrittenDataSize().toBytes());
        assertThat(stageRegistry.getOutputDataSize())
                .isZero()
                .isEqualTo(queryInfoBeforeRoot.getQueryStats().getOutputDataSize().toBytes());

        // Now add the root stage and verify outputDataSize reflects only the root stage
        SqlStage rootStage = createSqlStage(
                dummyMetadata(),
                StageId.create(stateMachine.getQueryId(), rootFragmentId),
                rootFragment,
                stageRegistry.getTables(rootFragmentId),
                taskFactory,
                TEST_SESSION,
                true,
                nodeTaskMap,
                nodeManager,
                executor,
                noopTracer(),
                Span.getInvalid(),
                new SplitSchedulerStats(),
                (_, _) -> OptionalInt.empty());
        stageRegistry.add(rootStage);
        createTask(rootStage, node);

        QueryInfo queryInfoWithRoot = stateMachine.updateQueryInfo(Optional.of(stageRegistry.getStages()));
        assertThat(stageRegistry.getPhysicalInputDataSize())
                .isEqualTo(12_000)
                .isEqualTo(queryInfoWithRoot.getQueryStats().getPhysicalInputDataSize().toBytes());
        assertThat(stageRegistry.getPhysicalWrittenDataSize())
                .isEqualTo(4_000)
                .isEqualTo(queryInfoWithRoot.getQueryStats().getPhysicalWrittenDataSize().toBytes());
        assertThat(stageRegistry.getOutputDataSize())
                .isEqualTo(500)
                .isEqualTo(queryInfoWithRoot.getQueryStats().getOutputDataSize().toBytes());

        childStage.finish();
        rootStage.finish();
    }
}
