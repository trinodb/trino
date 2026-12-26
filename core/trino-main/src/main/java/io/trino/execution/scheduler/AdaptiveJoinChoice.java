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

import io.airlift.units.DataSize;
import io.trino.execution.buffer.UndecidedOutputStatus;
import io.trino.sql.planner.plan.JoinNode.DistributionType;

import java.util.Collection;
import java.util.Optional;

import static io.trino.execution.scheduler.StageExecution.State.CANCELED;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;

/**
 * Chooses between broadcasting and partitioning the build side of a join from what the build stage produced so far.
 */
final class AdaptiveJoinChoice
{
    private AdaptiveJoinChoice() {}

    /**
     * Returns empty until the build stage has produced enough to choose. Read the state of the stage before the reports,
     * because the reports have to include every task of a stage that cannot add more.
     *
     * @param reports what each task of the build stage buffered, empty for a task that has not reported yet
     */
    static Optional<DistributionType> choose(DataSize broadcastLimit, StageExecution.State buildState, Collection<Optional<UndecidedOutputStatus>> reports)
    {
        if (buildState.isFailure()) {
            return Optional.empty();
        }
        // The tasks of a canceled stage never report the end of their input, and partitioning is always possible
        if (buildState == CANCELED) {
            return Optional.of(PARTITIONED);
        }

        long bufferedBytes = 0;
        boolean inputFinished = !buildState.canScheduleMoreTasks();
        for (Optional<UndecidedOutputStatus> report : reports) {
            if (report.isEmpty()) {
                inputFinished = false;
                continue;
            }
            UndecidedOutputStatus status = report.get();
            if (status.cannotBufferMore()) {
                return Optional.of(PARTITIONED);
            }
            bufferedBytes += status.bufferedSize().toBytes();
            inputFinished &= status.inputFinished();
        }
        if (bufferedBytes > broadcastLimit.toBytes()) {
            return Optional.of(PARTITIONED);
        }
        if (inputFinished) {
            return Optional.of(REPLICATED);
        }
        return Optional.empty();
    }
}
