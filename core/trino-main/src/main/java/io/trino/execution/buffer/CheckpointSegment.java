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
import com.google.common.primitives.ImmutableLongArray;
import io.trino.exchange.CheckpointRange;
import io.trino.execution.v2.spill.SpillRunDescriptor;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * A part of a checkpoint in durable storage. It has the rows of all output partitions, one partition after the other. Like the
 * descriptor, it has the key that decrypts the rows, so only Trino nodes may see it.
 */
public final class CheckpointSegment
{
    private final SpillRunDescriptor descriptor;
    private final ImmutableLongArray partitionOffsets;

    /**
     * @param partitionOffsets where each output partition starts in the segment, and last where the segment ends
     */
    @JsonCreator
    public CheckpointSegment(
            @JsonProperty("descriptor") SpillRunDescriptor descriptor,
            @JsonProperty("partitionOffsets") List<Long> partitionOffsets)
    {
        this.descriptor = requireNonNull(descriptor, "descriptor is null");
        this.partitionOffsets = ImmutableLongArray.copyOf(partitionOffsets);
        checkArgument(partitionOffsets.size() > 1, "Segment has no partitions");
        checkArgument(partitionOffsets.getLast() == descriptor.diskBytes(), "Partitions do not end with the segment");
    }

    @JsonProperty
    public SpillRunDescriptor getDescriptor()
    {
        return descriptor;
    }

    @JsonProperty
    public List<Long> getPartitionOffsets()
    {
        return partitionOffsets.asList();
    }

    public int partitionCount()
    {
        return partitionOffsets.length() - 1;
    }

    /**
     * Returns where the rows of a partition are. There may be none.
     */
    public CheckpointRange partition(int partition)
    {
        long offset = partitionOffsets.get(partition);
        return new CheckpointRange(descriptor, offset, partitionOffsets.get(partition + 1) - offset);
    }

    public CheckpointRange allPartitions()
    {
        return new CheckpointRange(descriptor, 0, descriptor.diskBytes());
    }

    @Override
    public String toString()
    {
        return descriptor.toString();
    }
}
