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
package io.trino.execution.progress;

import io.trino.execution.TaskState;
import io.trino.operator.TaskStats;

import java.util.Collection;

import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * What a stage did so far, summed up over its tasks.
 *
 * @param tasks the number of tasks that read the output of the sources
 * @param scheduled whether the splits below are all that the stage gets
 * @param done whether all rows are processed, even if another stage still has to read some of them
 * @param cpuNanos updated less often than the splits, like all rows, because workers send them with the task info
 * @param scannedRows rows read from tables
 * @param assignedSplitWeight the size of all splits of tables that are assigned to tasks so far
 * @param runningSplitWeight the size of splits of tables that are running now
 * @param queuedSplitWeight the size of splits of tables that are assigned, but not running yet
 * @param readRows rows read from other stages
 * @param outputRows counts a row once, even if every task of the next stage reads it
 * @param spilledBytes written to disk because of a lack of memory
 * @param taskFailed whether a task has failed, so that another one has to do its work
 */
public record StageProgress(
        int stageId,
        StageWorkPlan plan,
        int tasks,
        boolean scheduled,
        boolean done,
        long cpuNanos,
        long scannedRows,
        long assignedSplitWeight,
        long runningSplitWeight,
        long queuedSplitWeight,
        long readRows,
        long outputRows,
        long spilledBytes,
        boolean taskFailed)
{
    public StageProgress
    {
        requireNonNull(plan, "plan is null");
    }

    /**
     * @param allSplitsAssigned whether no task gets another split of a table
     * @param stageDone whether the stage has ended, for whatever reason
     */
    public static StageProgress create(int stageId, StageWorkPlan plan, boolean allSplitsAssigned, boolean stageDone, Collection<TaskProgress> tasks)
    {
        int countedTasks = 0;
        long cpuNanos = 0;
        long scannedRows = 0;
        long assignedSplitWeight = 0;
        long runningSplitWeight = 0;
        long queuedSplitWeight = 0;
        long readRows = 0;
        long outputRows = 0;
        long spilledBytes = 0;
        boolean taskFailed = false;
        // tasks can finish long before the stage, which waits for their final info
        boolean tasksDone = true;
        for (TaskProgress task : tasks) {
            TaskState state = task.state();
            tasksDone &= state.isDone() || state == TaskState.FLUSHING;
            if (state == TaskState.FAILED || state == TaskState.ABORTED) {
                // another attempt does the work of this task
                taskFailed |= state == TaskState.FAILED;
                continue;
            }
            countedTasks++;
            TaskStats stats = task.stats();
            cpuNanos += stats.totalCpuTime().roundTo(NANOSECONDS);
            spilledBytes += stats.spilledDataSize().toBytes();
            scannedRows += max(0, stats.processedInputPositions() - stats.internalNetworkInputPositions());
            readRows += stats.internalNetworkInputPositions();
            outputRows += stats.outputPositions();
            assignedSplitWeight += task.assignedSplitWeight();
            runningSplitWeight += task.runningSplitWeight();
            queuedSplitWeight += task.queuedSplitWeight();
        }
        boolean scheduled = allSplitsAssigned && !tasks.isEmpty();
        return new StageProgress(
                stageId,
                plan,
                countedTasks,
                scheduled || stageDone,
                (scheduled && tasksDone) || stageDone,
                cpuNanos,
                scannedRows,
                assignedSplitWeight,
                runningSplitWeight,
                queuedSplitWeight,
                readRows,
                outputRows,
                spilledBytes,
                taskFailed);
    }

    public static StageProgress notStarted(int stageId, StageWorkPlan plan)
    {
        return new StageProgress(stageId, plan, 0, false, false, 0, 0, 0, 0, 0, 0, 0, 0, false);
    }

    /**
     * @param assignedSplitWeight the size of all splits of tables that the task got so far
     * @param queuedSplitWeight includes splits that are not sent to the worker yet
     */
    public record TaskProgress(TaskState state, TaskStats stats, long assignedSplitWeight, long runningSplitWeight, long queuedSplitWeight)
    {
        public TaskProgress
        {
            requireNonNull(state, "state is null");
            requireNonNull(stats, "stats is null");
        }
    }
}
