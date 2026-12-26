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
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.opentelemetry.api.trace.Span;
import io.trino.cost.StatsAndCosts;
import io.trino.exchange.ExchangeMetricsCollector;
import io.trino.execution.NodeTaskMap;
import io.trino.execution.QueryInfo;
import io.trino.execution.QueryStateMachine;
import io.trino.execution.SqlStage;
import io.trino.execution.StageInfo;
import io.trino.execution.StagesInfo;
import io.trino.execution.TestingRemoteTaskFactory;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.warnings.WarningCollector;
import io.trino.node.InternalNode;
import io.trino.node.TestingInternalNodeManager;
import io.trino.operator.RetryPolicy;
import io.trino.operator.TaskStats;
import io.trino.security.AllowAllAccessControl;
import io.trino.spi.NodeVersion;
import io.trino.spi.resourcegroups.ResourceGroupId;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.SubPlan;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.util.FinalizerService;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ExecutorService;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.TestingRemoteTaskFactory.taskStats;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.ARBITRARY;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.metadata.AbstractMockMetadata.dummyMetadata;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.transaction.InMemoryTransactionManager.createTestTransactionManager;
import static io.trino.type.UnknownType.UNKNOWN;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestStageManager
{
    private static final InternalNode NODE = new InternalNode("node0", "node0-instance", URI.create("http://node/0"), NodeVersion.UNKNOWN, false);

    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));

    @AfterAll
    public void tearDown()
    {
        executor.shutdownNow();
    }

    @Test
    public void testOutputDataSizeCountsOnlyRootStage()
    {
        PlanFragmentId rootFragmentId = new PlanFragmentId("0");
        PlanFragmentId childFragmentId = new PlanFragmentId("1");
        SubPlan subPlan = createTwoStagePlan(rootFragmentId, childFragmentId);

        // Child stage outputs 50,000 intermediate exchange bytes; root stage outputs only 500 query result bytes.
        Map<Integer, TaskStats> statsByStageId = ImmutableMap.of(
                0, taskStats(2_000, 1_000, 500),
                1, taskStats(10_000, 3_000, 50_000));

        TestingRemoteTaskFactory taskFactory = new TestingRemoteTaskFactory(taskId -> statsByStageId.get(taskId.stageId().id()));
        QueryStateMachine stateMachine = createQueryStateMachine(executor);

        StageManager stageManager = createStageManager(stateMachine, taskFactory, subPlan);

        createTask(stageManager.get(rootFragmentId), NODE);
        createTask(stageManager.get(childFragmentId), NODE);

        QueryInfo queryInfo = stateMachine.updateQueryInfo(Optional.of(stageManager.getStagesInfo()));

        // Physical input and physical written sum across all stages
        assertThat(stageManager.getPhysicalInputDataSize())
                .isEqualTo(12_000)
                .isEqualTo(queryInfo.getQueryStats().getPhysicalInputDataSize().toBytes());
        assertThat(stageManager.getPhysicalWrittenDataSize())
                .isEqualTo(4_000)
                .isEqualTo(queryInfo.getQueryStats().getPhysicalWrittenDataSize().toBytes());

        // Output data size must strictly reflect ONLY the root stage (not intermediate child exchange bytes)
        assertThat(stageManager.getOutputDataSize())
                .isEqualTo(500)
                .isEqualTo(queryInfo.getQueryStats().getOutputDataSize().toBytes());

        stageManager.finish();
    }

    @Test
    public void testPlanChangesOnlyBeforeTheEnd()
    {
        PlanFragmentId joinFragmentId = new PlanFragmentId("1");
        PlanFragmentId probeFragmentId = new PlanFragmentId("2");
        SubPlan plan = createTwoStagePlan(joinFragmentId, probeFragmentId);
        PlanFragment join = plan.getFragment();
        PlanFragment probe = getOnlyElement(plan.getChildren()).getFragment();
        // One stage with the id of the join, which replaces the join and the probe
        SubPlan changedPlan = getOnlyElement(createTwoStagePlan(new PlanFragmentId("0"), joinFragmentId).getChildren());

        TestingRemoteTaskFactory taskFactory = new TestingRemoteTaskFactory(_ -> taskStats(0, 0, 0));
        QueryStateMachine changedQuery = createQueryStateMachine(executor);
        changedQuery.transitionToStarting();
        StageManager changed = createStageManager(changedQuery, taskFactory, plan);
        assertThat(changed.changePlan(changedPlan, joinFragmentId, probeFragmentId)).isTrue();
        end(changedQuery, changed);
        assertFinalPlan(changedQuery, changed, changedPlan.getFragment());

        QueryStateMachine endedQuery = createQueryStateMachine(executor);
        endedQuery.transitionToStarting();
        StageManager ended = createStageManager(endedQuery, taskFactory, plan);
        end(endedQuery, ended);
        assertThat(ended.changePlan(changedPlan, joinFragmentId, probeFragmentId)).isFalse();
        assertFinalPlan(endedQuery, ended, join, probe);
    }

    private static void end(QueryStateMachine query, StageManager stageManager)
    {
        query.transitionToCanceled();
        stageManager.abort();
    }

    private static void assertFinalPlan(QueryStateMachine query, StageManager stageManager, PlanFragment... expected)
    {
        assertThat(plan(stageManager.getStagesInfo())).containsExactly(expected);
        assertEventually(() -> assertThat(query.getFinalQueryInfo()).isPresent());
        assertThat(plan(query.getFinalQueryInfo().flatMap(QueryInfo::getStages).orElseThrow())).containsExactly(expected);
    }

    private static List<PlanFragment> plan(StagesInfo stages)
    {
        return stages.getStages().stream()
                .map(StageInfo::plan)
                .toList();
    }

    private static StageManager createStageManager(QueryStateMachine stateMachine, TestingRemoteTaskFactory taskFactory, SubPlan subPlan)
    {
        return StageManager.create(
                stateMachine,
                dummyMetadata(),
                taskFactory,
                new NodeTaskMap(new FinalizerService()),
                TestingInternalNodeManager.createDefault(NODE),
                noopTracer(),
                Span.getInvalid(),
                new SplitSchedulerStats(),
                subPlan,
                true,
                (_, _) -> OptionalInt.empty());
    }

    public static SubPlan createTwoStagePlan(PlanFragmentId rootFragmentId, PlanFragmentId childFragmentId)
    {
        Symbol column = new Symbol(UNKNOWN, "column");
        PlanNode childNode = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(column), ImmutableList.of());
        PlanFragment childFragment = new PlanFragment(
                childFragmentId,
                childNode,
                ImmutableSet.of(column),
                SINGLE_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(),
                new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), ImmutableList.of(column)),
                OptionalInt.empty(),
                StatsAndCosts.empty(),
                ImmutableList.of(),
                ImmutableMap.of());

        PlanNode rootNode = new RemoteSourceNode(
                new PlanNodeId("exchange"),
                ImmutableList.of(childFragmentId),
                ImmutableList.of(column),
                Optional.empty(),
                REPARTITION,
                RetryPolicy.NONE);

        PlanFragment rootFragment = new PlanFragment(
                rootFragmentId,
                rootNode,
                ImmutableSet.copyOf(rootNode.getOutputSymbols()),
                SINGLE_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(),
                new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), rootNode.getOutputSymbols()),
                OptionalInt.empty(),
                StatsAndCosts.empty(),
                ImmutableList.of(),
                ImmutableMap.of());

        return new SubPlan(rootFragment, ImmutableList.of(new SubPlan(childFragment, ImmutableList.of())));
    }

    public static QueryStateMachine createQueryStateMachine(ExecutorService executor)
    {
        return QueryStateMachine.begin(
                Optional.empty(),
                "SELECT 1",
                Optional.empty(),
                TEST_SESSION,
                URI.create("fake://query"),
                new ResourceGroupId("test"),
                false,
                createTestTransactionManager(),
                new AllowAllAccessControl(),
                executor,
                dummyMetadata(),
                WarningCollector.NOOP,
                createPlanOptimizersStatsCollector(),
                new ExchangeMetricsCollector(ImmutableList::of, Duration.ofMillis(1)),
                Optional.empty(),
                false,
                Optional.empty(),
                NodeVersion.UNKNOWN);
    }

    public static void createTask(SqlStage stage, InternalNode node)
    {
        stage.createTask(
                node,
                0,
                0,
                Optional.empty(),
                OptionalInt.empty(),
                PipelinedOutputBuffers.createInitial(ARBITRARY),
                ImmutableListMultimap.of(),
                ImmutableSet.of(),
                Optional.empty(),
                false);
    }
}
