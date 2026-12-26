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
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static io.trino.execution.scheduler.StageExecution.State.ABORTED;
import static io.trino.execution.scheduler.StageExecution.State.CANCELED;
import static io.trino.execution.scheduler.StageExecution.State.FAILED;
import static io.trino.execution.scheduler.StageExecution.State.RUNNING;
import static io.trino.execution.scheduler.StageExecution.State.SCHEDULED;
import static io.trino.execution.scheduler.StageExecution.State.SCHEDULING;
import static io.trino.execution.scheduler.StageExecution.State.SCHEDULING_SPLITS;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static org.assertj.core.api.Assertions.assertThat;

final class TestAdaptiveJoinChoice
{
    private static final DataSize LIMIT = DataSize.ofBytes(100);

    @Test
    void testChoice()
    {
        // Broadcasting needs the final size of every task
        assertChoice(REPLICATED, SCHEDULED, finished(60), finished(40));
        assertChoice(REPLICATED, RUNNING, finished(0));
        assertChoice(REPLICATED, SCHEDULING_SPLITS, finished(100));
        assertUndecided(SCHEDULING, finished(60), finished(40));
        assertUndecided(RUNNING, finished(60), running(40));
        assertUndecided(RUNNING, finished(60), Optional.empty());

        // Partitioning is possible at any time
        assertChoice(PARTITIONED, SCHEDULING, running(60), running(41));
        assertChoice(PARTITIONED, SCHEDULING, running(101), Optional.empty());
        assertChoice(PARTITIONED, RUNNING, finished(60), finished(41));
        assertChoice(PARTITIONED, SCHEDULING, running(0), outOfMemory(0));
        assertChoice(PARTITIONED, CANCELED, running(0));

        // A failed query chooses nothing
        assertUndecided(FAILED, finished(60), running(60));
        assertUndecided(ABORTED, finished(0));
    }

    private static Optional<UndecidedOutputStatus> running(long bytes)
    {
        return Optional.of(new UndecidedOutputStatus(DataSize.ofBytes(bytes), false, false));
    }

    private static Optional<UndecidedOutputStatus> finished(long bytes)
    {
        return Optional.of(new UndecidedOutputStatus(DataSize.ofBytes(bytes), true, false));
    }

    private static Optional<UndecidedOutputStatus> outOfMemory(long bytes)
    {
        return Optional.of(new UndecidedOutputStatus(DataSize.ofBytes(bytes), false, true));
    }

    @SafeVarargs
    private static void assertChoice(DistributionType expected, StageExecution.State buildState, Optional<UndecidedOutputStatus>... reports)
    {
        assertThat(AdaptiveJoinChoice.choose(LIMIT, buildState, List.of(reports))).contains(expected);
    }

    @SafeVarargs
    private static void assertUndecided(StageExecution.State buildState, Optional<UndecidedOutputStatus>... reports)
    {
        assertThat(AdaptiveJoinChoice.choose(LIMIT, buildState, List.of(reports))).isEmpty();
    }
}
