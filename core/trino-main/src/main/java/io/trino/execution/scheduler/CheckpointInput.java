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

import io.trino.exchange.CheckpointRange;
import io.trino.execution.buffer.CheckpointSegment;

import java.util.List;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;

/**
 * What each task of a stage reads from a complete checkpoint.
 */
interface CheckpointInput
{
    List<CheckpointRange> ranges(int taskPartition);

    /**
     * Gives every task everything.
     */
    static CheckpointInput replicated(List<CheckpointSegment> segments)
    {
        List<CheckpointRange> ranges = segments.stream()
                .map(CheckpointSegment::allPartitions)
                .collect(toImmutableList());
        return _ -> ranges;
    }

    /**
     * Gives each task the output partition with its number.
     */
    static CheckpointInput partitioned(List<CheckpointSegment> segments, int taskCount)
    {
        checkArgument(segments.stream().allMatch(segment -> segment.partitionCount() <= taskCount), "No task reads some of the partitions");
        return taskPartition -> segments.stream()
                .filter(segment -> taskPartition < segment.partitionCount())
                .map(segment -> segment.partition(taskPartition))
                .filter(range -> range.length() > 0)
                .collect(toImmutableList());
    }

    /**
     * Splits a checkpoint whose rows can go to any task.
     */
    static CheckpointInput distributed(List<CheckpointSegment> segments, int taskCount)
    {
        return taskPartition -> IntStream.iterate(taskPartition, index -> index < segments.size(), index -> index + taskCount)
                .mapToObj(segments::get)
                .map(CheckpointSegment::allPartitions)
                .collect(toImmutableList());
    }
}
