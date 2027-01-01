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
package io.trino.operator.window;

import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.CoarseGrainLocalMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.PositionSearcher.PositionComparator;
import jakarta.annotation.Nullable;

import java.util.Arrays;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.memory.context.CoarseGrainLocalMemoryContext.DEFAULT_GRANULARITY;
import static io.trino.operator.PositionSearcher.findEndPosition;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/**
 * Finds peer groups of a partition by their number. All positions are relative to the partition start.
 * <p>
 * Keeps the end of every peer group up to the last requested one, which takes 4 bytes for each,
 * until it is closed. It has no memory cost before the first lookup by number.
 */
final class PeerGroupIndex
{
    // An index of this size is not reported, so that small partitions do not contend on the memory pool
    private static final int INITIAL_CAPACITY = 16;

    private final int partitionStart;
    private final int partitionEnd;
    private final PositionComparator peerGroupComparator;
    private final AggregatedMemoryContext aggregatedMemoryContext;

    @Nullable
    private LocalMemoryContext memoryContext;
    private int[] groupEnds = new int[0];
    private int groupCount;

    PeerGroupIndex(
            int partitionStart,
            int partitionEnd,
            PositionComparator peerGroupComparator,
            AggregatedMemoryContext aggregatedMemoryContext)
    {
        this.partitionStart = partitionStart;
        this.partitionEnd = partitionEnd;
        this.peerGroupComparator = requireNonNull(peerGroupComparator, "peerGroupComparator is null");
        this.aggregatedMemoryContext = requireNonNull(aggregatedMemoryContext, "aggregatedMemoryContext is null");
    }

    /**
     * Finds the last position of the peer group that starts at the given position, without using the index.
     */
    int findGroupEnd(int groupStart)
    {
        return findEndPosition(partitionStart + groupStart, partitionEnd, peerGroupComparator) - partitionStart - 1;
    }

    int getGroupStart(int group)
    {
        return group == 0 ? 0 : getGroupEnd(group - 1) + 1;
    }

    /**
     * Returns the last position of a peer group, which must exist.
     */
    int getGroupEnd(int group)
    {
        if (group >= groupCount) {
            ensureCapacity(group + 1);
            while (group >= groupCount) {
                int groupStart = groupCount == 0 ? 0 : groupEnds[groupCount - 1] + 1;
                checkState(groupStart < partitionEnd - partitionStart, "Peer group %s does not exist", group);
                groupEnds[groupCount] = findGroupEnd(groupStart);
                groupCount++;
            }
        }
        return groupEnds[group];
    }

    private void ensureCapacity(int capacity)
    {
        if (capacity <= groupEnds.length) {
            return;
        }
        int newCapacity = (int) min(partitionEnd - partitionStart, max(max(capacity, INITIAL_CAPACITY), 2L * groupEnds.length));
        if (newCapacity > INITIAL_CAPACITY) {
            if (memoryContext == null) {
                memoryContext = new CoarseGrainLocalMemoryContext(aggregatedMemoryContext.newLocalMemoryContext(PeerGroupIndex.class.getSimpleName()), DEFAULT_GRANULARITY);
            }
            memoryContext.setBytes(sizeOfIntArray(newCapacity));
            // an engine that does not support waiting here blocks the operator after the current output page
            aggregatedMemoryContext.waitForMemory();
        }
        groupEnds = Arrays.copyOf(groupEnds, newCapacity);
    }

    void close()
    {
        groupEnds = new int[0];
        groupCount = 0;
        if (memoryContext != null) {
            memoryContext.close();
            memoryContext = null;
        }
    }
}
