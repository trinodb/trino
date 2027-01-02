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

import com.google.common.collect.ImmutableList;
import io.trino.execution.TaskState;
import io.trino.execution.progress.StageProgress.TaskProgress;
import io.trino.operator.TaskStats;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.execution.TaskState.ABORTED;
import static io.trino.execution.TaskState.CANCELED;
import static io.trino.execution.TaskState.FAILED;
import static io.trino.execution.TaskState.FINISHED;
import static io.trino.execution.TaskState.FLUSHING;
import static io.trino.execution.TaskState.RUNNING;
import static java.time.Instant.EPOCH;
import static org.assertj.core.api.Assertions.assertThat;

final class TestStageProgress
{
    private static final StageWorkPlan PLAN = new StageWorkPlan(ImmutableList.of(), 0, 1, 0, false);

    @Test
    void testOnlyLostWorkIsNotCounted()
    {
        StageProgress progress = create(true, FINISHED, CANCELED, FAILED, ABORTED, RUNNING);
        assertThat(progress.tasks()).isEqualTo(3);
        assertThat(progress.assignedSplitWeight()).isEqualTo(300);
        assertThat(progress.taskFailed()).isTrue();
        assertThat(progress.done()).isFalse();
    }

    @Test
    void testDoneWhenAllTasksHaveProcessedTheirRows()
    {
        assertThat(create(true, FINISHED, FLUSHING).done()).isTrue();
        // more tasks or splits can come
        assertThat(create(false, FINISHED, FLUSHING).done()).isFalse();
        assertThat(create(true).done()).isFalse();
    }

    private static StageProgress create(boolean allSplitsAssigned, TaskState... states)
    {
        return StageProgress.create(0, PLAN, allSplitsAssigned, false, Arrays.stream(states)
                .map(state -> new TaskProgress(state, new TaskStats(EPOCH, null), 100, 0, 0))
                .collect(toImmutableList()));
    }
}
