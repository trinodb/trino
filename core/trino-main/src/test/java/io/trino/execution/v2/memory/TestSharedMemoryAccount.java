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
package io.trino.execution.v2.memory;

import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.DataSize;
import io.trino.ExceededMemoryLimitException;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.v2.memory.V2OperatorMemory.Slot;
import io.trino.memory.MemoryPool;
import io.trino.memory.MemoryPoolListener;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.spi.QueryId;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;

import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.FAIL_AT_BUDGET;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.SPILL_AT_BUDGET;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestSharedMemoryAccount
{
    private static final QueryId QUERY_1 = new QueryId("shared_q1");
    private static final TaskId TASK_1 = new TaskId(new StageId(QUERY_1, 0), 0, 0);

    @Test
    void testConcurrentUpdatesTaskTrackingAndTaskTeardownCleanup()
            throws Exception
    {
        long cap = 64L * 1024 * 1024;
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(cap));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, cap, cap, SPILL_AT_BUDGET);
        V2TaskMemory taskMemory = new V2TaskMemory(TASK_1, budget);

        AggregatedMemoryContext sharedRoot = taskMemory.sharedAggregatedAdapter();
        AggregatedMemoryContext partitionerScope = sharedRoot.newAggregatedMemoryContext();
        LocalMemoryContext pointLocator = sharedRoot.newLocalMemoryContext("SpatialIndexBuilderSink");
        LocalMemoryContext partitioner = partitionerScope.newLocalMemoryContext("PagePartitioner");

        // Concurrent multi-thread addBytes on shared pointLocator account.
        int threads = 8;
        int iterations = 200;
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try {
            List<Future<Void>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                futures.add(executor.submit((Callable<Void>) () -> {
                    for (int i = 0; i < iterations; i++) {
                        pointLocator.addBytes(1024);
                    }
                    return null;
                }));
            }
            for (Future<Void> future : futures) {
                future.get();
            }
        }
        finally {
            executor.shutdownNow();
        }

        long expectedPointLocator = (long) threads * iterations * 1024;
        assertThat(pointLocator.getBytes()).isEqualTo(expectedPointLocator);
        assertThat(partitioner.trySetBytes(512 * 1024)).isTrue();
        assertThat(partitionerScope.getBytes()).isEqualTo(512 * 1024);
        assertThat(sharedRoot.getBytes()).isEqualTo(expectedPointLocator + 512 * 1024);
        assertThat(taskMemory.reservedBytes()).isEqualTo(expectedPointLocator + 512 * 1024);
        assertThat(pool.getQueryMemoryReservation(QUERY_1)).isEqualTo(expectedPointLocator + 512 * 1024);

        // Pool reservations stay untagged so tags are pulled on demand and counted once.
        assertThat(pool.getTaggedMemoryAllocations(QUERY_1)).isEqualTo(Map.of(
                "SpatialIndexBuilderSink", expectedPointLocator,
                "PagePartitioner", 512L * 1024));

        // Closing nested partitionerScope frees and detaches its child account cleanly.
        partitionerScope.close();
        assertThat(partitionerScope.getBytes()).isZero();
        assertThat(taskMemory.reservedBytes()).isEqualTo(expectedPointLocator);
        assertThat(pool.getQueryMemoryReservation(QUERY_1)).isEqualTo(expectedPointLocator);
        assertThat(taskMemory.peakReservedBytes()).isEqualTo(expectedPointLocator + 512 * 1024);

        // Closing taskMemory on task teardown closes any leaked direct or nested shared accounts.
        SharedMemoryAccount leaked = taskMemory.newSharedAccount("LeakedHashBuild");
        assertThat(leaked.setBytes(256 * 1024).isDone()).isTrue();
        assertThat(pool.getQueryMemoryReservation(QUERY_1)).isEqualTo(expectedPointLocator + 256 * 1024);

        taskMemory.close();
        taskMemory.close(); // idempotent
        // The owner can still release its bytes in several steps, but it cannot take more.
        assertThat(leaked.setBytes(128 * 1024).isDone()).isTrue();
        assertThat(leaked.addBytes(-64 * 1024).isDone()).isTrue();
        assertThatThrownBy(() -> leaked.setBytes(96 * 1024))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("SharedMemoryAccount is already closed");
        assertThat(leaked.setBytes(0).isDone()).isTrue();
        assertThat(leaked.getBytes()).isZero();
        assertThat(pointLocator.getBytes()).isZero();
        assertThat(taskMemory.reservedBytes()).isZero();
        assertThat(pool.getReservedBytes()).isZero();
        assertThat(pool.getTaggedMemoryAllocations(QUERY_1)).isEmpty();
    }

    @Test
    void testSharedAccountBurstTriggersCooperativePeerTrimAndPreservesStateOnOom()
            throws Exception
    {
        long cap = 16L * 1024 * 1024;
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(cap));
        AtomicLong poolPeak = new AtomicLong();
        pool.addListener(MemoryPoolListener.onMemoryReserved(reserved -> poolPeak.accumulateAndGet(reserved.getQueryMemoryReservation(QUERY_1), Math::max)));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, cap, cap, FAIL_AT_BUDGET);
        try (V2TaskMemory taskMemory = new V2TaskMemory(TASK_1, budget);
                DriverMemoryLease peer = taskMemory.newDriverLease(() -> false)) {
            V2OperatorMemory op = peer.newOperatorMemory();
            Slot slot = op.allocateSlot("Scan");
            peer.updateSlot(slot, 64 * 1024);
            long peerLeased = peer.leasedBytesOpaque();
            long peerSlack = peerLeased - 64 * 1024;
            assertThat(peerSlack).isGreaterThan(0);

            SharedMemoryAccount exchange = taskMemory.newSharedAccount("RemoteExchange");
            try {
                long initial = cap - peerLeased - (32 * 1024);
                assertThat(exchange.setBytes(initial).isDone()).isTrue();

                // Burst crosses cap by 32 KiB (covered by peerSlack): waits for cooperative trim without pushing the pool past cap.
                ListenableFuture<Void> wait = exchange.setBytes(initial + 64 * 1024);
                assertThat(wait.isDone()).isFalse();
                assertThat(exchange.getBytes()).isEqualTo(initial + 64 * 1024);

                peer.checkpointTrim();
                assertThat(wait.get()).isNull();
                assertThat(peer.leasedBytesOpaque()).isEqualTo(64 * 1024);
                assertThat(poolPeak.get()).isLessThanOrEqualTo(cap);

                // Genuine OOM leaves exchange bytes unchanged and reports prior allocation in Top Consumers.
                long beforeOom = exchange.getBytes();
                assertThatThrownBy(() -> exchange.setBytes(cap + 1024))
                        .isInstanceOf(ExceededMemoryLimitException.class)
                        .hasMessageContaining("Top Consumers:")
                        .hasMessageContaining("RemoteExchange=" + succinctBytes(beforeOom));
                assertThat(exchange.getBytes()).isEqualTo(beforeOom);
                assertThat(exchange.trySetBytes(cap + 1024)).isFalse();
                assertThat(exchange.getBytes()).isEqualTo(beforeOom);
            }
            finally {
                exchange.close();
            }
        }
        assertThat(pool.getReservedBytes()).isZero();
    }

    @Test
    void testTrySetBytesPublishesOnlyWhenReservingAndRollsBackOnPoolRefusal()
    {
        long cap = 1024 * 1024;
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(2 * cap));
        AtomicLong listenerTagBytes = new AtomicLong(-1);
        pool.addListener(MemoryPoolListener.onMemoryReserved(reserved ->
                listenerTagBytes.set(reserved.getTaggedMemoryAllocations(QUERY_1).getOrDefault("RemoteExchange", -1L))));

        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, cap, cap, FAIL_AT_BUDGET);
        AtomicLong publishedOnEntry = new AtomicLong(-1);
        LeaseGrantor spyGrantor = new ForwardingLeaseGrantor(budget)
        {
            @Override
            public boolean tryReserveShared(SharedMemoryAccount account, TaskId taskId, long targetBytes, long deltaBytes)
            {
                publishedOnEntry.set(account.usedBytesOpaque());
                return super.tryReserveShared(account, taskId, targetBytes, deltaBytes);
            }
        };

        TaskId peerTask = new TaskId(new StageId(new QueryId("peer_q"), 0), 0, 0);
        SharedMemoryAccount account = new SharedMemoryAccount(TASK_1, "RemoteExchange", spyGrantor, null, null);
        try {
            long initial = 512 * 1024;
            assertThat(account.trySetBytes(initial)).isTrue();
            assertThat(publishedOnEntry.get()).isZero();
            assertThat(listenerTagBytes.get()).isEqualTo(initial);

            // Budget refusal must not publish inflated tag bytes before or during tryReserveShared.
            assertThat(account.trySetBytes(2 * cap)).isFalse();
            assertThat(publishedOnEntry.get()).isEqualTo(initial);
            assertThat(account.usedBytesOpaque()).isEqualTo(initial);
            assertThat(pool.getTaggedMemoryAllocations(QUERY_1)).isEqualTo(Map.of("RemoteExchange", initial));

            // Accepted trySetBytes publishes before memoryPool.tryReserve so pool listeners see the new size.
            long grown = 768 * 1024;
            assertThat(account.trySetBytes(grown)).isTrue();
            assertThat(publishedOnEntry.get()).isEqualTo(initial);
            assertThat(listenerTagBytes.get()).isEqualTo(grown);

            // Pool refusal (within query budget, but worker pool is full) rolls back published bytes cleanly.
            long peerFill = pool.getFreeBytes();
            assertThat(pool.tryReserve(peerTask, "peer", peerFill)).isTrue();
            try {
                assertThat(account.trySetBytes(cap)).isFalse();
                assertThat(publishedOnEntry.get()).isEqualTo(grown);
                assertThat(account.usedBytesOpaque()).isEqualTo(grown);
                assertThat(account.peakBytesOpaque()).isEqualTo(grown);
                assertThat(pool.getTaggedMemoryAllocations(QUERY_1)).isEqualTo(Map.of("RemoteExchange", grown));
            }
            finally {
                pool.free(peerTask, "peer", peerFill);
            }
        }
        finally {
            account.close();
        }
        assertThat(pool.getReservedBytes()).isZero();
    }
}
