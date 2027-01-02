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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.spi.QueryId;
import io.trino.spi.memory.MemoryAllocation;
import io.trino.spi.memory.MemoryPoolInfo;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

public class TestClusterMemoryPool
{
    @Test
    public void testEmptyPool()
    {
        ClusterMemoryPool pool = new ClusterMemoryPool();
        assertThat(pool.getNodes()).isEqualTo(0);
        assertThat(pool.getBlockedNodes()).isEqualTo(0);
        assertThat(pool.getAssignedQueries()).isEqualTo(0);
        assertThat(pool.getTotalDistributedBytes()).isEqualTo(0);
        assertThat(pool.getReservedDistributedBytes()).isEqualTo(0);
        assertThat(pool.getReservedRevocableDistributedBytes()).isEqualTo(0);
        assertThat(pool.getFreeDistributedBytes()).isEqualTo(0);
        assertThat(pool.getQueryMemoryReservations()).isEmpty();

        MemoryPoolInfo info = pool.getInfo();
        assertThat(info.getMaxBytes()).isEqualTo(0);
        assertThat(info.getReservedBytes()).isEqualTo(0);
        assertThat(info.getReservedRevocableBytes()).isEqualTo(0);
        assertThat(info.getQueryMemoryReservations()).isEmpty();
        assertThat(info.getQueryMemoryAllocations()).isEmpty();

        pool.update(ImmutableList.of(), 0);
        assertThat(pool.getInfo().getQueryMemoryAllocations()).isEmpty();
        assertThat(pool.getQueryMemoryReservations()).isEmpty();
    }

    @Test
    public void testTagAggregationAcrossWorkers()
    {
        QueryId query1 = new QueryId("query_1");
        QueryId query2 = new QueryId("query_2");
        TaskId query1Task = new TaskId(new StageId(query1, 0), 0, 0);
        TaskId query2Task = new TaskId(new StageId(query2, 0), 0, 0);

        MemoryPool worker1Pool = new MemoryPool(DataSize.ofBytes(1_000));
        worker1Pool.reserve(query1Task, "HashAggregation", 300);
        worker1Pool.reserve(query1Task, "TableScan", 100);
        worker1Pool.reserve(query2Task, "Exchange", 200);
        worker1Pool.reserveRevocable(query1Task, 100);
        MemoryInfo worker1 = new MemoryInfo(8, 0.25, worker1Pool.getInfo(), false);

        // Blocked worker: freeBytes (1000 - 1000 - 50 = -50) + reservedRevocableBytes (50) <= 0
        MemoryPool worker2Pool = new MemoryPool(DataSize.ofBytes(1_000));
        worker2Pool.reserve(query1Task, "HashAggregation", 500);
        worker2Pool.reserve(query1Task, "Join", 200);
        worker2Pool.reserve(query2Task, "Exchange", 350);
        worker2Pool.free(query2Task, "FORCE_FREE", 50);
        worker2Pool.reserveRevocable(query1Task, 50);
        MemoryInfo worker2 = new MemoryInfo(8, 0.50, worker2Pool.getInfo(), false);

        ClusterMemoryPool pool = new ClusterMemoryPool();
        pool.update(ImmutableList.of(worker1, worker2), 2);

        assertThat(pool.getNodes()).isEqualTo(2);
        assertThat(pool.getBlockedNodes()).isEqualTo(1);
        assertThat(pool.getAssignedQueries()).isEqualTo(2);
        assertThat(pool.getTotalDistributedBytes()).isEqualTo(2_000);
        assertThat(pool.getReservedDistributedBytes()).isEqualTo(1_600);
        assertThat(pool.getReservedRevocableDistributedBytes()).isEqualTo(150);
        assertThat(pool.getFreeDistributedBytes()).isEqualTo(250);
        assertThat(pool.getQueryMemoryReservations()).containsExactlyInAnyOrderEntriesOf(ImmutableMap.of(
                query1, 1_100L,
                query2, 500L));

        // A worker that still reclaims memory is not blocked
        pool.update(ImmutableList.of(worker1, new MemoryInfo(8, 0.50, worker2Pool.getInfo(), true)), 2);
        assertThat(pool.getBlockedNodes()).isZero();

        MemoryPoolInfo info = pool.getInfo();
        assertThat(info.getMaxBytes()).isEqualTo(2_000);
        assertThat(info.getReservedBytes()).isEqualTo(1_600);
        assertThat(info.getReservedRevocableBytes()).isEqualTo(150);
        assertThat(info.getQueryMemoryReservations()).containsExactlyInAnyOrderEntriesOf(ImmutableMap.of(
                query1, 1_100L,
                query2, 500L));

        assertThat(info.getQueryMemoryAllocations().keySet()).containsExactlyInAnyOrder(query1, query2);
        assertThat(info.getQueryMemoryAllocations().get(query1)).containsExactlyInAnyOrder(
                new MemoryAllocation("HashAggregation", 800),
                new MemoryAllocation("TableScan", 100),
                new MemoryAllocation("Join", 200));
        assertThat(info.getQueryMemoryAllocations().get(query2)).containsExactlyInAnyOrder(
                new MemoryAllocation("Exchange", 550),
                new MemoryAllocation("FORCE_FREE", -50));
    }

    @Test
    public void testDefensiveCopyCachingAndWorkerDrop()
    {
        QueryId query1 = new QueryId("query_1");
        TaskId query1Task = new TaskId(new StageId(query1, 0), 0, 0);

        MemoryPool worker1Pool = new MemoryPool(DataSize.ofBytes(1_000));
        worker1Pool.reserve(query1Task, "Scan", 400);
        MemoryInfo worker1 = new MemoryInfo(4, 0.1, worker1Pool.getInfo(), false);

        MemoryPool worker2Pool = new MemoryPool(DataSize.ofBytes(1_000));
        worker2Pool.reserve(query1Task, "Scan", 600);
        MemoryInfo worker2 = new MemoryInfo(4, 0.1, worker2Pool.getInfo(), false);

        ClusterMemoryPool pool = new ClusterMemoryPool();
        List<MemoryInfo> mutableInput = new ArrayList<>(List.of(worker1, worker2));
        pool.update(mutableInput, 1);
        // Mutating caller's list after update() must not affect lazy getInfo()
        mutableInput.clear();

        MemoryPoolInfo firstInfo = pool.getInfo();
        MemoryPoolInfo secondInfo = pool.getInfo();
        assertThat(firstInfo.getQueryMemoryAllocations().get(query1)).containsExactly(new MemoryAllocation("Scan", 1_000));
        assertThat(secondInfo.getQueryMemoryAllocations().get(query1)).containsExactly(new MemoryAllocation("Scan", 1_000));
        assertThat(pool.toString()).contains("Scan");

        // Drop worker2
        pool.update(ImmutableList.of(worker1), 1);
        assertThat(pool.getNodes()).isEqualTo(1);
        assertThat(pool.getQueryMemoryReservations()).containsExactlyEntriesOf(ImmutableMap.of(query1, 400L));
        assertThat(pool.getInfo().getQueryMemoryAllocations().get(query1)).containsExactly(new MemoryAllocation("Scan", 400));

        // Drop all workers
        pool.update(ImmutableList.of(), 0);
        assertThat(pool.getNodes()).isEqualTo(0);
        assertThat(pool.getQueryMemoryReservations()).isEmpty();
        assertThat(pool.getInfo().getQueryMemoryAllocations()).isEmpty();
    }
}
