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
import com.google.common.collect.ImmutableSetMultimap;
import com.google.common.collect.SetMultimap;
import com.google.common.graph.Traverser;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.trino.Session;
import io.trino.execution.BasicStageInfo;
import io.trino.execution.BasicStageStats;
import io.trino.execution.BasicStagesInfo;
import io.trino.execution.NodeTaskMap;
import io.trino.execution.QueryStateMachine;
import io.trino.execution.RemoteTaskFactory;
import io.trino.execution.SqlStage;
import io.trino.execution.SqlStage.LocalExchangeBucketCountProvider;
import io.trino.execution.StageId;
import io.trino.execution.StageInfo;
import io.trino.execution.StagesInfo;
import io.trino.execution.TableInfo;
import io.trino.execution.TaskId;
import io.trino.metadata.Metadata;
import io.trino.node.InternalNodeManager;
import io.trino.spi.QueryId;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.SubPlan;
import io.trino.sql.planner.plan.PlanFragmentId;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.execution.BasicStageStats.aggregateBasicStageStats;
import static io.trino.execution.SqlStage.createSqlStage;
import static java.lang.Integer.parseInt;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

class StageManager
{
    private final QueryStateMachine queryStateMachine;
    private final Map<StageId, SqlStage> stages;
    private final List<SqlStage> coordinatorStagesInTopologicalOrder;
    private final List<SqlStage> distributedStagesInTopologicalOrder;
    private final StageId rootStageId;
    private final Map<StageId, Set<StageId>> children;
    private final SetMultimap<StageId, StageId> parents;

    static StageManager create(
            QueryStateMachine queryStateMachine,
            Metadata metadata,
            RemoteTaskFactory taskFactory,
            NodeTaskMap nodeTaskMap,
            InternalNodeManager nodeManager,
            Tracer tracer,
            Span schedulerSpan,
            SplitSchedulerStats schedulerStats,
            SubPlan planTree,
            boolean summarizeTaskInfo,
            LocalExchangeBucketCountProvider bucketCountProvider)
    {
        Session session = queryStateMachine.getSession();
        ImmutableMap.Builder<StageId, SqlStage> stages = ImmutableMap.builder();
        ImmutableList.Builder<SqlStage> coordinatorStagesInTopologicalOrder = ImmutableList.builder();
        ImmutableList.Builder<SqlStage> distributedStagesInTopologicalOrder = ImmutableList.builder();
        StageId rootStageId = null;
        ImmutableMap.Builder<StageId, Set<StageId>> children = ImmutableMap.builder();
        ImmutableSetMultimap.Builder<StageId, StageId> parents = ImmutableSetMultimap.builder();
        for (SubPlan planNode : getSubPlansInTopologicalOrder(planTree)) {
            PlanFragment fragment = planNode.getFragment();
            SqlStage stage = createSqlStage(
                    metadata,
                    getStageId(session.getQueryId(), fragment.getId()),
                    fragment,
                    TableInfo.extract(session, metadata, fragment),
                    taskFactory,
                    session,
                    summarizeTaskInfo,
                    nodeTaskMap,
                    nodeManager,
                    queryStateMachine.getStateMachineExecutor(),
                    tracer,
                    schedulerSpan,
                    schedulerStats,
                    bucketCountProvider);
            StageId stageId = stage.getStageId();
            stages.put(stageId, stage);
            if (fragment.getPartitioning().isCoordinatorOnly()) {
                // Coordinator stages are scheduled with no connector splits, so a split source here would be dropped and the stage would produce no rows.
                verify(fragment.getPartitionedSources().isEmpty(), "Coordinator only fragment %s has partitioned sources: %s", fragment.getId(), fragment.getPartitionedSources());
                coordinatorStagesInTopologicalOrder.add(stage);
            }
            else {
                distributedStagesInTopologicalOrder.add(stage);
            }
            if (rootStageId == null) {
                rootStageId = stageId;
            }
            Set<StageId> childStageIds = planNode.getChildren().stream()
                    .map(childStage -> getStageId(session.getQueryId(), childStage.getFragment().getId()))
                    .collect(toImmutableSet());
            children.put(stageId, childStageIds);
            childStageIds.forEach(child -> parents.put(child, stageId));
        }
        StageManager stageManager = new StageManager(
                queryStateMachine,
                stages.buildOrThrow(),
                coordinatorStagesInTopologicalOrder.build(),
                distributedStagesInTopologicalOrder.build(),
                rootStageId,
                children.buildOrThrow(),
                parents.build());
        stageManager.initialize();
        return stageManager;
    }

    private static List<SubPlan> getSubPlansInTopologicalOrder(SubPlan planTree)
    {
        List<SubPlan> subPlans = ImmutableList.copyOf(Traverser.forGraph(SubPlan::getChildren).breadthFirst(planTree));
        verify(subPlans.stream().map(subPlan -> subPlan.getFragment().getId()).distinct().count() == subPlans.size(), "Fragment has several sub plans");
        int edgeCount = subPlans.stream().mapToInt(subPlan -> subPlan.getChildren().size()).sum();
        if (edgeCount == subPlans.size() - 1) {
            // a tree
            return subPlans;
        }
        // Some fragments are shared by several consumers. Reverse depth first post order
        // places every consumer before the fragments it reads.
        return ImmutableList.copyOf(Traverser.forGraph(SubPlan::getChildren).depthFirstPostOrder(planTree)).reverse();
    }

    private static StageId getStageId(QueryId queryId, PlanFragmentId fragmentId)
    {
        // TODO: refactor fragment id to be based on an integer
        return new StageId(queryId, parseInt(fragmentId.toString()));
    }

    private StageManager(
            QueryStateMachine queryStateMachine,
            Map<StageId, SqlStage> stages,
            List<SqlStage> coordinatorStagesInTopologicalOrder,
            List<SqlStage> distributedStagesInTopologicalOrder,
            StageId rootStageId,
            Map<StageId, Set<StageId>> children,
            SetMultimap<StageId, StageId> parents)
    {
        this.queryStateMachine = requireNonNull(queryStateMachine, "queryStateMachine is null");
        this.stages = ImmutableMap.copyOf(requireNonNull(stages, "stages is null"));
        this.coordinatorStagesInTopologicalOrder = ImmutableList.copyOf(requireNonNull(coordinatorStagesInTopologicalOrder, "coordinatorStagesInTopologicalOrder is null"));
        this.distributedStagesInTopologicalOrder = ImmutableList.copyOf(requireNonNull(distributedStagesInTopologicalOrder, "distributedStagesInTopologicalOrder is null"));
        this.rootStageId = requireNonNull(rootStageId, "rootStageId is null");
        this.children = ImmutableMap.copyOf(requireNonNull(children, "children is null"));
        this.parents = ImmutableSetMultimap.copyOf(requireNonNull(parents, "parents is null"));
    }

    // this is a separate method to ensure that the `this` reference is not leaked during construction
    private void initialize()
    {
        for (SqlStage stage : stages.values()) {
            stage.addFinalStageInfoListener(_ -> queryStateMachine.updateFinalQueryInfo(() -> Optional.of(getStagesInfo())));
        }
    }

    public void finish()
    {
        stages.values().forEach(SqlStage::finish);
    }

    public void abort()
    {
        stages.values().forEach(SqlStage::abort);
    }

    public void failTaskRemotely(TaskId taskId, Throwable failureCause)
    {
        SqlStage sqlStage = requireNonNull(stages.get(taskId.stageId()), () -> "stage not found: %s" + taskId.stageId());
        sqlStage.failTaskRemotely(taskId, failureCause);
    }

    public List<SqlStage> getCoordinatorStagesInTopologicalOrder()
    {
        return coordinatorStagesInTopologicalOrder;
    }

    public List<SqlStage> getDistributedStagesInTopologicalOrder()
    {
        return distributedStagesInTopologicalOrder;
    }

    public SqlStage getOutputStage()
    {
        return stages.get(rootStageId);
    }

    public SqlStage get(PlanFragmentId fragmentId)
    {
        return get(getStageId(queryStateMachine.getQueryId(), fragmentId));
    }

    public SqlStage get(StageId stageId)
    {
        return requireNonNull(stages.get(stageId), () -> "stage not found: " + stageId);
    }

    public Set<SqlStage> getChildren(StageId stageId)
    {
        return children.get(stageId).stream()
                .map(this::get)
                .collect(toImmutableSet());
    }

    /**
     * Returns the stages consuming the output of the given stage. A stage whose fragment is shared
     * by several consumers has more than one parent.
     */
    public Set<SqlStage> getParents(StageId stageId)
    {
        return parents.get(stageId).stream()
                .map(this::get)
                .collect(toImmutableSet());
    }

    public BasicStageStats getBasicStageStats()
    {
        List<BasicStageStats> stageStats = stages.values().stream()
                .map(SqlStage::getBasicStageStats)
                .collect(toImmutableList());

        return aggregateBasicStageStats(stageStats);
    }

    public BasicStagesInfo getBasicStagesInfo()
    {
        return new BasicStagesInfo(
                rootStageId,
                stages.values().stream()
                        .map(sqlStage -> {
                            BasicStageInfo stageInfo = sqlStage.getBasicStageInfo();
                            List<StageId> childStages = ImmutableList.copyOf(children.get(stageInfo.getStageId()));
                            if (childStages.isEmpty()) {
                                return stageInfo;
                            }
                            return stageInfo.withSubStages(childStages);
                        })
                        .collect(toImmutableList()));
    }

    public StagesInfo getStagesInfo()
    {
        return new StagesInfo(
                rootStageId,
                stages.values().stream().map(sqlStage -> {
                    StageInfo stageInfo = sqlStage.getStageInfo();
                    List<StageId> childStages = ImmutableList.copyOf(children.get(stageInfo.stageId()));
                    if (childStages.isEmpty()) {
                        return stageInfo;
                    }
                    return stageInfo.withSubStages(childStages);
                }).collect(toImmutableList()));
    }

    public long getUserMemoryReservation()
    {
        return stages.values().stream()
                .mapToLong(SqlStage::getUserMemoryReservation)
                .sum();
    }

    public long getTotalMemoryReservation()
    {
        return stages.values().stream()
                .mapToLong(SqlStage::getTotalMemoryReservation)
                .sum();
    }

    public Duration getTotalCpuTime()
    {
        long millis = stages.values().stream()
                .mapToLong(stage -> stage.getTotalCpuTime().toMillis())
                .sum();
        return new Duration(millis, MILLISECONDS);
    }

    public long getPhysicalInputDataSize()
    {
        long bytes = 0;
        for (SqlStage stage : stages.values()) {
            bytes += stage.getPhysicalInputDataSize();
        }
        return bytes;
    }

    public long getPhysicalWrittenDataSize()
    {
        long bytes = 0;
        for (SqlStage stage : stages.values()) {
            bytes += stage.getPhysicalWrittenDataSize();
        }
        return bytes;
    }

    public long getOutputDataSize()
    {
        return getOutputStage().getOutputDataSize();
    }
}
