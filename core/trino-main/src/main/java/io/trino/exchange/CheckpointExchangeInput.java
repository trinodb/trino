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
package io.trino.exchange;

import com.google.common.collect.ImmutableList;
import io.trino.execution.TaskId;

import java.util.List;

import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static java.util.Objects.requireNonNull;

/**
 * What a task reads from a checkpoint.
 *
 * @param taskId the task that reads it
 */
public record CheckpointExchangeInput(TaskId taskId, List<CheckpointRange> ranges)
        implements ExchangeInput
{
    private static final int INSTANCE_SIZE = instanceSize(CheckpointExchangeInput.class);

    public CheckpointExchangeInput
    {
        requireNonNull(taskId, "taskId is null");
        ranges = ImmutableList.copyOf(ranges);
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE + estimatedSizeOf(ranges, CheckpointRange::retainedSizeInBytes);
    }
}
