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
package io.trino.execution.buffer;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Makes a task write its output to a checkpoint. It never changes, because tasks that read the checkpoint do not talk to the task.
 */
public class CheckpointOutputBuffers
        extends OutputBuffers
{
    private final int partitionCount;

    @JsonCreator
    public CheckpointOutputBuffers(@JsonProperty("partitionCount") int partitionCount)
    {
        super(0);
        checkArgument(partitionCount > 0, "partitionCount must be greater than zero");
        this.partitionCount = partitionCount;
    }

    @JsonProperty
    public int getPartitionCount()
    {
        return partitionCount;
    }

    @Override
    public void checkValidTransition(OutputBuffers newOutputBuffers)
    {
        requireNonNull(newOutputBuffers, "newOutputBuffers is null");
        checkArgument(
                newOutputBuffers instanceof CheckpointOutputBuffers checkpoint && checkpoint.getPartitionCount() == partitionCount,
                "Output buffers of a checkpoint cannot change to %s",
                newOutputBuffers);
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("partitionCount", partitionCount)
                .toString();
    }
}
