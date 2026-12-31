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
package io.trino.memory;

import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.spi.QueryId;
import io.trino.spi.memory.MemoryAllocation;
import io.trino.spi.memory.MemoryPoolInfo;
import org.weakref.jmx.Managed;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.function.Supplier;

import static com.google.common.base.MoreObjects.toStringHelper;

@ThreadSafe
public class ClusterMemoryPool
{
    @GuardedBy("this")
    private long totalDistributedBytes;

    @GuardedBy("this")
    private long reservedDistributedBytes;

    @GuardedBy("this")
    private long reservedRevocableDistributedBytes;

    @GuardedBy("this")
    private int nodes;

    @GuardedBy("this")
    private int blockedNodes;

    @GuardedBy("this")
    private int assignedQueries;

    // Does not include queries with zero memory usage
    @GuardedBy("this")
    private Map<QueryId, Long> queryMemoryReservations = ImmutableMap.of();

    @GuardedBy("this")
    private Supplier<Map<QueryId, List<MemoryAllocation>>> queryMemoryAllocations = ImmutableMap::of;

    public synchronized MemoryPoolInfo getInfo()
    {
        return new MemoryPoolInfo(
                totalDistributedBytes,
                reservedDistributedBytes,
                reservedRevocableDistributedBytes,
                queryMemoryReservations,
                queryMemoryAllocations.get(),
                // not providing per-task memory info for cluster-wide pool
                ImmutableMap.of(),
                ImmutableMap.of());
    }

    @Managed
    public synchronized long getTotalDistributedBytes()
    {
        return totalDistributedBytes;
    }

    @Managed
    public synchronized long getFreeDistributedBytes()
    {
        return totalDistributedBytes - reservedDistributedBytes - reservedRevocableDistributedBytes;
    }

    @Managed
    public synchronized long getReservedDistributedBytes()
    {
        return reservedDistributedBytes;
    }

    @Managed
    public synchronized long getReservedRevocableDistributedBytes()
    {
        return reservedRevocableDistributedBytes;
    }

    @Managed
    public synchronized int getNodes()
    {
        return nodes;
    }

    @Managed
    public synchronized int getBlockedNodes()
    {
        return blockedNodes;
    }

    @Managed
    public synchronized int getAssignedQueries()
    {
        return assignedQueries;
    }

    public synchronized Map<QueryId, Long> getQueryMemoryReservations()
    {
        return queryMemoryReservations;
    }

    public synchronized void update(List<MemoryInfo> memoryInfos, int assignedQueries)
    {
        nodes = 0;
        blockedNodes = 0;
        totalDistributedBytes = 0;
        reservedDistributedBytes = 0;
        reservedRevocableDistributedBytes = 0;
        this.assignedQueries = assignedQueries;

        Map<QueryId, MutableLong> reservations = new HashMap<>();
        List<Map<QueryId, List<MemoryAllocation>>> workerAllocations = new ArrayList<>();
        for (MemoryInfo info : memoryInfos) {
            MemoryPoolInfo poolInfo = info.getPool();
            nodes++;
            if (poolInfo.getFreeBytes() + poolInfo.getReservedRevocableBytes() <= 0) {
                blockedNodes++;
            }
            totalDistributedBytes += poolInfo.getMaxBytes();
            reservedDistributedBytes += poolInfo.getReservedBytes();
            reservedRevocableDistributedBytes += poolInfo.getReservedRevocableBytes();
            for (Entry<QueryId, Long> entry : poolInfo.getQueryMemoryReservations().entrySet()) {
                reservations.computeIfAbsent(entry.getKey(), _ -> new MutableLong()).value += entry.getValue();
            }
            Map<QueryId, List<MemoryAllocation>> allocations = poolInfo.getQueryMemoryAllocations();
            if (!allocations.isEmpty()) {
                workerAllocations.add(allocations);
            }
        }

        if (reservations.isEmpty()) {
            this.queryMemoryReservations = ImmutableMap.of();
        }
        else {
            ImmutableMap.Builder<QueryId, Long> reservationsBuilder = ImmutableMap.builderWithExpectedSize(reservations.size());
            for (Entry<QueryId, MutableLong> entry : reservations.entrySet()) {
                reservationsBuilder.put(entry.getKey(), entry.getValue().value);
            }
            this.queryMemoryReservations = reservationsBuilder.buildOrThrow();
        }

        if (workerAllocations.isEmpty()) {
            this.queryMemoryAllocations = ImmutableMap::of;
        }
        else {
            int expectedQueries = this.queryMemoryReservations.size();
            this.queryMemoryAllocations = Suppliers.memoize(() -> mergeQueryAllocations(workerAllocations, expectedQueries));
        }
    }

    private static Map<QueryId, List<MemoryAllocation>> mergeQueryAllocations(
            List<Map<QueryId, List<MemoryAllocation>>> workerAllocations,
            int expectedQueries)
    {
        Map<QueryId, Map<String, MutableLong>> aggregatedAllocations = HashMap.newHashMap(expectedQueries);
        for (Map<QueryId, List<MemoryAllocation>> allocationsByQuery : workerAllocations) {
            for (Entry<QueryId, List<MemoryAllocation>> entry : allocationsByQuery.entrySet()) {
                List<MemoryAllocation> allocations = entry.getValue();
                Map<String, MutableLong> tagAllocations = aggregatedAllocations.computeIfAbsent(
                        entry.getKey(),
                        _ -> HashMap.newHashMap(allocations.size()));
                for (MemoryAllocation allocation : allocations) {
                    tagAllocations.computeIfAbsent(allocation.tag(), _ -> new MutableLong()).value += allocation.allocation();
                }
            }
        }

        ImmutableMap.Builder<QueryId, List<MemoryAllocation>> allocationsBuilder = ImmutableMap.builderWithExpectedSize(aggregatedAllocations.size());
        for (Entry<QueryId, Map<String, MutableLong>> entry : aggregatedAllocations.entrySet()) {
            Map<String, MutableLong> tagAllocations = entry.getValue();
            ImmutableList.Builder<MemoryAllocation> queryAllocations = ImmutableList.builderWithExpectedSize(tagAllocations.size());
            for (Entry<String, MutableLong> tagEntry : tagAllocations.entrySet()) {
                queryAllocations.add(new MemoryAllocation(tagEntry.getKey(), tagEntry.getValue().value));
            }
            allocationsBuilder.put(entry.getKey(), queryAllocations.build());
        }
        return allocationsBuilder.buildOrThrow();
    }

    @Override
    public synchronized String toString()
    {
        return toStringHelper(this)
                .add("totalDistributedBytes", totalDistributedBytes)
                .add("freeDistributedBytes", getFreeDistributedBytes())
                .add("reservedDistributedBytes", reservedDistributedBytes)
                .add("reservedRevocableDistributedBytes", reservedRevocableDistributedBytes)
                .add("nodes", nodes)
                .add("blockedNodes", blockedNodes)
                .add("assignedQueries", assignedQueries)
                .add("queryMemoryReservations", queryMemoryReservations)
                .add("queryMemoryAllocations", queryMemoryAllocations.get())
                .toString();
    }

    private static final class MutableLong
    {
        public long value;
    }
}
