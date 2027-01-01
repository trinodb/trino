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
import com.google.common.collect.Maps;
import io.airlift.units.DataSize;
import io.trino.operator.OperatorStats;
import io.trino.operator.TaskStats;
import io.trino.spi.eventlistener.StageGcStatistics;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.planprinter.HiddenRows;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Maps.uniqueIndex;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.execution.TaskInfo.createInitialTask;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.planprinter.HiddenRows.containsCut;
import static io.trino.sql.planner.planprinter.HiddenRows.isCut;
import static io.trino.sql.planner.planprinter.HiddenRows.typicalSize;
import static io.trino.sql.planner.planprinter.HiddenRows.withoutPlan;
import static io.trino.sql.planner.v2.analysis.SecurityBarriers.containsSecurityBarrier;

/**
 * Removes the numbers of hidden rows from the stages of a query with security barriers.
 * <p>
 * A stage with a barrier reads what comes out of the barrier, in a single split and task, because their number tells about the
 * size of the table. A stage that only a barrier reads has no rows at all. Both keep their time and memory, so that the query still
 * shows all of it. The operators of a running task are unknown, so a barrier has no rows until its stage is done.
 * <p>
 * The measured size of the visible rows depends on the hidden ones, with which they share batches and dictionaries, and so does
 * the size of every page above a barrier. So these stages have the typical size of their rows instead, and no details about their
 * operators and tasks.
 */
final class VisibleStages
{
    private static final DataSize NO_DATA = DataSize.ofBytes(0);

    private VisibleStages() {}

    static StagesInfo withoutHiddenRows(StagesInfo stages)
    {
        Map<PlanFragmentId, PlanFragment> visibleFragments = visibleFragments(stages);
        return new StagesInfo(
                stages.getOutputStageId(),
                stages.getStages().stream()
                        .map(stage -> withoutHiddenRows(stage, visibleFragments))
                        .collect(toImmutableList()));
    }

    private static Map<PlanFragmentId, PlanFragment> visibleFragments(StagesInfo stages)
    {
        List<PlanFragment> fragments = stages.getSubStagesDeepTopological(stages.getOutputStageId(), true).stream()
                .map(StageInfo::plan)
                .filter(Objects::nonNull)
                .collect(toImmutableList());
        if (fragments.stream().noneMatch(fragment -> containsSecurityBarrier(fragment.getRoot()))) {
            // The stage with the barrier is missing, so any of the others could be below it
            return ImmutableMap.of();
        }
        return uniqueIndex(HiddenRows.withoutHiddenRows(fragments), PlanFragment::getId);
    }

    private static StageInfo withoutHiddenRows(StageInfo stage, Map<PlanFragmentId, PlanFragment> visibleFragments)
    {
        PlanFragment plan = stage.plan();
        if (plan == null) {
            return hiddenStage(stage, null);
        }
        PlanFragment visiblePlan = visibleFragments.get(plan.getId());
        if (visiblePlan == null) {
            return hiddenStage(stage, withoutPlan(plan));
        }
        if (containsCut(visiblePlan.getRoot())) {
            return barrierStage(stage, visiblePlan);
        }
        StageStats stats = stage.stageStats();
        VisibleRows rows = new VisibleRows(
                stats.getPhysicalInputPositions(),
                stats.getPhysicalInputDataSize().toBytes(),
                stats.getInternalNetworkInputPositions(),
                stats.getOutputPositions());
        return visibleStage(stage, visiblePlan, stage.tables().keySet(), rows, Splits.of(stats));
    }

    private static StageInfo hiddenStage(StageInfo stage, @Nullable PlanFragment plan)
    {
        return visibleStage(stage, plan, ImmutableSet.of(), new VisibleRows(0, 0, 0, 0), Splits.single(stage.state()));
    }

    private static StageInfo barrierStage(StageInfo stage, PlanFragment visiblePlan)
    {
        Map<PlanNodeId, PlanNode> visibleNodes = uniqueIndex(
                searchFrom(visiblePlan.getRoot())
                        .recurseOnlyWhen(node -> !isCut(node))
                        .findAll(),
                PlanNode::getId);
        long physicalPositions = 0;
        long physicalBytes = 0;
        long networkPositions = 0;
        for (OperatorStats operator : stage.stageStats().getOperatorSummaries()) {
            PlanNode node = visibleNodes.get(operator.getPlanNodeId());
            if (node == null) {
                continue;
            }
            if (isCut(node)) {
                // The operator for the output of the stage can have the same plan node
                if (operator.getOperatorType().equals("SecurityBarrierOperator")) {
                    physicalPositions += operator.getOutputPositions();
                    physicalBytes += typicalSize(operator.getOutputPositions(), node.getOutputSymbols()).toBytes();
                }
                continue;
            }
            // Another table, or a fragment above its own barriers
            physicalPositions += operator.getPhysicalInputPositions();
            physicalBytes += operator.getPhysicalInputDataSize().toBytes();
            networkPositions += operator.getInternalNetworkInputPositions();
        }
        VisibleRows rows = new VisibleRows(physicalPositions, physicalBytes, networkPositions, stage.stageStats().getOutputPositions());
        return visibleStage(stage, visiblePlan, visibleNodes.keySet(), rows, Splits.single(stage.state()));
    }

    private static StageInfo visibleStage(StageInfo stage, @Nullable PlanFragment plan, Set<PlanNodeId> visibleNodes, VisibleRows rows, Splits splits)
    {
        // Only tell on which nodes the tasks are
        List<TaskInfo> tasks = stage.tasks().stream()
                .limit(splits.totalTasks())
                .map(task -> createInitialTask(
                        task.taskStatus().taskId(),
                        task.taskStatus().self(),
                        task.taskStatus().nodeId(),
                        false,
                        Optional.empty(),
                        new TaskStats(task.stats().createTime(), task.stats().endTime())))
                .collect(toImmutableList());
        return new StageInfo(
                stage.stageId(),
                stage.state(),
                plan,
                stage.coordinatorOnly(),
                stage.types(),
                visibleStats(stage.stageStats(), plan, rows, splits),
                tasks,
                stage.subStages(),
                Maps.filterKeys(stage.tables(), visibleNodes::contains),
                stage.failureCause());
    }

    private static StageStats visibleStats(StageStats stats, @Nullable PlanFragment plan, VisibleRows rows, Splits splits)
    {
        DataSize physicalSize = succinctBytes(rows.physicalBytes());
        DataSize networkSize = NO_DATA;
        DataSize outputSize = NO_DATA;
        if (plan != null) {
            networkSize = typicalSize(rows.networkPositions(), plan.getRemoteSourceNodes().stream()
                    .flatMap(remoteSource -> remoteSource.getOutputSymbols().stream())
                    .collect(toImmutableSet()));
            outputSize = typicalSize(rows.outputPositions(), plan.getRoot().getOutputSymbols());
        }
        StageGcStatistics gcInfo = stats.getGcInfo();
        return new StageStats(
                stats.getSchedulingComplete(),
                ImmutableMap.of(),
                ImmutableMap.of(),
                splits.totalTasks(),
                splits.runningTasks(),
                splits.completedTasks(),
                splits.failedTasks(),
                splits.total(),
                splits.queued(),
                splits.running(),
                splits.blocked(),
                splits.completed(),
                stats.getCumulativeUserMemory(),
                stats.getFailedCumulativeUserMemory(),
                stats.getUserMemoryReservation(),
                stats.getRevocableMemoryReservation(),
                stats.getTotalMemoryReservation(),
                stats.getPeakUserMemoryReservation(),
                stats.getPeakRevocableMemoryReservation(),
                NO_DATA,
                stats.getTotalScheduledTime(),
                stats.getFailedScheduledTime(),
                stats.getTotalCpuTime(),
                stats.getFailedCpuTime(),
                stats.getTotalBlockedTime(),
                stats.isFullyBlocked(),
                stats.getBlockedReasons(),
                physicalSize,
                NO_DATA,
                rows.physicalPositions(),
                0,
                stats.getPhysicalInputReadTime(),
                stats.getFailedPhysicalInputReadTime(),
                networkSize,
                NO_DATA,
                rows.networkPositions(),
                0,
                succinctBytes(physicalSize.toBytes() + networkSize.toBytes()),
                NO_DATA,
                rows.physicalPositions() + rows.networkPositions(),
                0,
                stats.getInputBlockedTime(),
                stats.getFailedInputBlockedTime(),
                NO_DATA,
                Optional.empty(),
                outputSize,
                NO_DATA,
                rows.outputPositions(),
                0,
                Metrics.EMPTY,
                stats.getOutputBlockedTime(),
                stats.getFailedOutputBlockedTime(),
                stats.getPhysicalWrittenDataSize(),
                stats.getFailedPhysicalWrittenDataSize(),
                new StageGcStatistics(gcInfo.getStageId(), splits.totalTasks(), 0, 0, 0, 0, 0),
                ImmutableList.of());
    }

    private record VisibleRows(long physicalPositions, long physicalBytes, long networkPositions, long outputPositions) {}

    private record Splits(int totalTasks, int runningTasks, int completedTasks, int failedTasks, int total, int queued, int running, int blocked, int completed)
    {
        private static Splits of(StageStats stats)
        {
            return new Splits(
                    stats.getTotalTasks(),
                    stats.getRunningTasks(),
                    stats.getCompletedTasks(),
                    stats.getFailedTasks(),
                    stats.getTotalDrivers(),
                    stats.getQueuedDrivers(),
                    stats.getRunningDrivers(),
                    stats.getBlockedDrivers(),
                    stats.getCompletedDrivers());
        }

        private static Splits single(StageState state)
        {
            if (state.isDone()) {
                return new Splits(1, 0, 1, 0, 1, 0, 0, 0, 1);
            }
            return new Splits(1, 1, 0, 0, 1, 0, 1, 0, 0);
        }
    }
}
