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
import com.google.errorprone.annotations.concurrent.GuardedBy;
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
import io.trino.execution.progress.StageProgress;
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
import java.util.function.Consumer;
import java.util.function.Function;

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
    private final Function<PlanFragment, SqlStage> stageFactory;
    // Written under the lock, which is never held while calling a stage
    private volatile StageTree tree;
    @GuardedBy("this")
    private boolean planFixed;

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
        Function<PlanFragment, SqlStage> stageFactory = fragment -> createSqlStage(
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
        StageManager stageManager = new StageManager(queryStateMachine, stageFactory, createStageTree(session.getQueryId(), planTree, stageFactory));
        stageManager.tree.stages().values().forEach(stageManager::initialize);
        return stageManager;
    }

    private static StageTree createStageTree(QueryId queryId, SubPlan planTree, Function<PlanFragment, SqlStage> stageFactory)
    {
        ImmutableMap.Builder<StageId, SqlStage> stages = ImmutableMap.builder();
        ImmutableMap.Builder<StageId, PlanFragment> fragments = ImmutableMap.builder();
        ImmutableList.Builder<SqlStage> coordinatorStagesInTopologicalOrder = ImmutableList.builder();
        ImmutableList.Builder<SqlStage> distributedStagesInTopologicalOrder = ImmutableList.builder();
        StageId rootStageId = null;
        ImmutableMap.Builder<StageId, Set<StageId>> children = ImmutableMap.builder();
        ImmutableSetMultimap.Builder<StageId, StageId> parents = ImmutableSetMultimap.builder();
        for (SubPlan planNode : getSubPlansInTopologicalOrder(planTree)) {
            PlanFragment fragment = planNode.getFragment();
            SqlStage stage = stageFactory.apply(fragment);
            StageId stageId = stage.getStageId();
            stages.put(stageId, stage);
            fragments.put(stageId, fragment);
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
                    .map(childStage -> getStageId(queryId, childStage.getFragment().getId()))
                    .collect(toImmutableSet());
            children.put(stageId, childStageIds);
            childStageIds.forEach(child -> parents.put(child, stageId));
        }
        return new StageTree(
                stages.buildOrThrow(),
                fragments.buildOrThrow(),
                coordinatorStagesInTopologicalOrder.build(),
                distributedStagesInTopologicalOrder.build(),
                rootStageId,
                children.buildOrThrow(),
                parents.build());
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
            Function<PlanFragment, SqlStage> stageFactory,
            StageTree tree)
    {
        this.queryStateMachine = requireNonNull(queryStateMachine, "queryStateMachine is null");
        this.stageFactory = requireNonNull(stageFactory, "stageFactory is null");
        this.tree = requireNonNull(tree, "tree is null");
    }

    // this is a separate method to ensure that the `this` reference is not leaked during construction
    private void initialize(SqlStage stage)
    {
        stage.addFinalStageInfoListener(_ -> queryStateMachine.updateFinalQueryInfo(() -> Optional.of(getStagesInfo())));
    }

    /**
     * Change to another plan with a new stage for one fragment, which also scans what a fragment that is gone did.
     * All other stages keep running, also when the new plan describes them differently. The stages the new plan does
     * not have must not have any tasks.
     *
     * @return false if the plan is not changed, because its stages are ending
     */
    public boolean changePlan(SubPlan plan, PlanFragmentId newStageFragmentId, PlanFragmentId removedFragmentId)
    {
        StageTree oldTree = tree;
        StageTree newTree = createStageTree(
                queryStateMachine.getQueryId(),
                plan,
                fragment -> fragment.getId().equals(newStageFragmentId) ? stageFactory.apply(fragment) : get(fragment.getId()));
        SqlStage newStage = newTree.stages().get(getStageId(queryStateMachine.getQueryId(), newStageFragmentId));
        boolean changed;
        synchronized (this) {
            changed = !planFixed;
            if (changed) {
                tree = newTree;
                queryStateMachine.moveInputs(removedFragmentId, newStageFragmentId);
            }
        }
        if (!changed) {
            newStage.abort();
            return false;
        }
        initialize(newStage);
        oldTree.stages().values().stream()
                .filter(stage -> !newTree.stages().containsValue(stage))
                .forEach(SqlStage::abort);
        return true;
    }

    /**
     * Keep the plan from changing anymore. Call this before ending any distributed stage, so that no stage is added
     * that nobody ends, and the final query info describes the plan whose stages ended.
     */
    public synchronized void fixPlan()
    {
        planFixed = true;
    }

    public void finish()
    {
        end(SqlStage::finish);
    }

    public void abort()
    {
        end(SqlStage::abort);
    }

    private void end(Consumer<SqlStage> end)
    {
        fixPlan();
        tree.stages().values().forEach(end);
    }

    public void failTaskRemotely(TaskId taskId, Throwable failureCause)
    {
        SqlStage sqlStage = requireNonNull(tree.stages().get(taskId.stageId()), () -> "stage not found: %s" + taskId.stageId());
        sqlStage.failTaskRemotely(taskId, failureCause);
    }

    public List<SqlStage> getCoordinatorStagesInTopologicalOrder()
    {
        return tree.coordinatorStagesInTopologicalOrder();
    }

    public List<SqlStage> getDistributedStagesInTopologicalOrder()
    {
        return tree.distributedStagesInTopologicalOrder();
    }

    public SqlStage getOutputStage()
    {
        StageTree tree = this.tree;
        return tree.stages().get(tree.rootStageId());
    }

    public SqlStage get(PlanFragmentId fragmentId)
    {
        return get(getStageId(queryStateMachine.getQueryId(), fragmentId));
    }

    public SqlStage get(StageId stageId)
    {
        return requireNonNull(tree.stages().get(stageId), () -> "stage not found: " + stageId);
    }

    public Set<SqlStage> getChildren(StageId stageId)
    {
        StageTree tree = this.tree;
        return tree.children().get(stageId).stream()
                .map(tree.stages()::get)
                .collect(toImmutableSet());
    }

    /**
     * Returns the stages consuming the output of the given stage. A stage whose fragment is shared
     * by several consumers has more than one parent.
     */
    public Set<SqlStage> getParents(StageId stageId)
    {
        StageTree tree = this.tree;
        return tree.parents().get(stageId).stream()
                .map(tree.stages()::get)
                .collect(toImmutableSet());
    }

    public BasicStageStats getBasicStageStats()
    {
        List<BasicStageStats> stageStats = tree.stages().values().stream()
                .map(SqlStage::getBasicStageStats)
                .collect(toImmutableList());

        return aggregateBasicStageStats(stageStats);
    }

    public List<StageProgress> getStageProgress(int attempt)
    {
        return tree.stages().values().stream()
                // stages on the coordinator run only once
                .map(stage -> stage.getStageProgress(taskAttempt -> taskAttempt == attempt || stage.getFragment().getPartitioning().isCoordinatorOnly()))
                .collect(toImmutableList());
    }

    public BasicStagesInfo getBasicStagesInfo()
    {
        StageTree tree = this.tree;
        return new BasicStagesInfo(
                tree.rootStageId(),
                tree.stages().values().stream()
                        .map(sqlStage -> {
                            BasicStageInfo stageInfo = sqlStage.getBasicStageInfo();
                            List<StageId> childStages = ImmutableList.copyOf(tree.children().get(stageInfo.getStageId()));
                            if (childStages.isEmpty()) {
                                return stageInfo;
                            }
                            return stageInfo.withSubStages(childStages);
                        })
                        .collect(toImmutableList()));
    }

    public StagesInfo getStagesInfo()
    {
        StageTree tree = this.tree;
        return new StagesInfo(
                tree.rootStageId(),
                tree.stages().values().stream().map(sqlStage -> {
                    StageInfo stageInfo = sqlStage.getStageInfo();
                    PlanFragment fragment = tree.fragments().get(stageInfo.stageId());
                    if (fragment != sqlStage.getFragment()) {
                        stageInfo = stageInfo.withPlan(fragment);
                    }
                    List<StageId> childStages = ImmutableList.copyOf(tree.children().get(stageInfo.stageId()));
                    if (childStages.isEmpty()) {
                        return stageInfo;
                    }
                    return stageInfo.withSubStages(childStages);
                }).collect(toImmutableList()));
    }

    public long getUserMemoryReservation()
    {
        return tree.stages().values().stream()
                .mapToLong(SqlStage::getUserMemoryReservation)
                .sum();
    }

    public long getTotalMemoryReservation()
    {
        return tree.stages().values().stream()
                .mapToLong(SqlStage::getTotalMemoryReservation)
                .sum();
    }

    public Duration getTotalCpuTime()
    {
        long millis = tree.stages().values().stream()
                .mapToLong(stage -> stage.getTotalCpuTime().toMillis())
                .sum();
        return new Duration(millis, MILLISECONDS);
    }

    public long getPhysicalInputDataSize()
    {
        long bytes = 0;
        for (SqlStage stage : tree.stages().values()) {
            bytes += stage.getPhysicalInputDataSize();
        }
        return bytes;
    }

    public long getPhysicalWrittenDataSize()
    {
        long bytes = 0;
        for (SqlStage stage : tree.stages().values()) {
            bytes += stage.getPhysicalWrittenDataSize();
        }
        return bytes;
    }

    public long getOutputDataSize()
    {
        return getOutputStage().getOutputDataSize();
    }

    /**
     * @param fragments the plan of each stage, which can differ from the one its tasks got if the plan changed since
     */
    private record StageTree(
            Map<StageId, SqlStage> stages,
            Map<StageId, PlanFragment> fragments,
            List<SqlStage> coordinatorStagesInTopologicalOrder,
            List<SqlStage> distributedStagesInTopologicalOrder,
            StageId rootStageId,
            Map<StageId, Set<StageId>> children,
            SetMultimap<StageId, StageId> parents)
    {
        private StageTree
        {
            stages = ImmutableMap.copyOf(stages);
            fragments = ImmutableMap.copyOf(fragments);
            coordinatorStagesInTopologicalOrder = ImmutableList.copyOf(coordinatorStagesInTopologicalOrder);
            distributedStagesInTopologicalOrder = ImmutableList.copyOf(distributedStagesInTopologicalOrder);
            requireNonNull(rootStageId, "rootStageId is null");
            children = ImmutableMap.copyOf(children);
            parents = ImmutableSetMultimap.copyOf(parents);
        }
    }
}
