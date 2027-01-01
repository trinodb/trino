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

import com.google.common.collect.ImmutableMap;
import io.trino.execution.buffer.CheckpointOutputBuffers;
import io.trino.sql.planner.plan.PlanFragmentId;

import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import static java.util.Objects.requireNonNull;

/**
 * The checkpoints that the tasks of one stage write and read.
 *
 * @param output where the tasks write their output, or empty if other tasks fetch it from them
 * @param inputs the complete checkpoints that the tasks read, by the fragment that has written them
 * @param writerCount the number of tasks that share an input if they write a table, and would otherwise start one after another
 */
record StageCheckpoints(Optional<CheckpointOutputBuffers> output, Map<PlanFragmentId, CheckpointInput> inputs, OptionalInt writerCount)
{
    static final StageCheckpoints EMPTY = new StageCheckpoints(Optional.empty(), ImmutableMap.of(), OptionalInt.empty());

    StageCheckpoints
    {
        requireNonNull(output, "output is null");
        inputs = ImmutableMap.copyOf(requireNonNull(inputs, "inputs is null"));
        requireNonNull(writerCount, "writerCount is null");
    }
}
