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

import com.google.common.base.VerifyException;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.DataSize;
import io.trino.ExceededMemoryLimitException;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.v2.memory.DynamicQueryBudget.LeaseGrant;
import io.trino.execution.v2.memory.DynamicQueryBudget.LeaseParticipant;
import io.trino.execution.v2.memory.V2OperatorMemory.Slot;
import io.trino.memory.MemoryPool;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.spi.QueryId;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;

import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.FAIL_AT_BUDGET;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.SPILL_AT_BUDGET;
import static io.trino.execution.v2.memory.DynamicQueryBudget.MAX_LEASE_BYTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestDriverMemoryLease
{
    private static final QueryId QUERY_1 = new QueryId("lease_q1");
    private static final TaskId TASK_1 = new TaskId(new StageId(QUERY_1, 0), 0, 0);

    @Test
    void testFastPathAbsorbsChurnAndPullsUntaggedPoolAllocations()
    {
        long cap = 64L * 1024 * 1024;
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(cap));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, cap, cap, SPILL_AT_BUDGET);
        CountingGrantor counting = new CountingGrantor(budget);
        V2TaskMemory taskMemory = new V2TaskMemory(TASK_1, counting);

        try (DriverMemoryLease lease = taskMemory.newDriverLease(() -> false)) {
            V2OperatorMemory op = lease.newOperatorMemory();
            Slot slot = op.allocateSlot("TableScan");

            // 200 full page alloc -> grow -> release-to-0 cycles within the lease hit the budget only once.
            for (int i = 0; i < 200; i++) {
                assertThat(lease.updateSlot(slot, 64 * 1024).isDone()).isTrue();
                assertThat(lease.updateSlot(slot, 256 * 1024).isDone()).isTrue();
                assertThat(lease.updateSlot(slot, 0).isDone()).isTrue();
            }
            assertThat(lease.updateSlot(slot, 128 * 1024).isDone()).isTrue();
            assertThat(counting.reserveLeaseCalls.get()).isEqualTo(1);
            assertThat(counting.freeLeaseCalls.get()).isZero();
            assertThat(op.usedBytesOpaque()).isEqualTo(128 * 1024);
            assertThat(op.peakBytesOpaque()).isEqualTo(256 * 1024);
            assertThat(lease.usedBytesOpaque()).isEqualTo(128 * 1024);
            assertThat(lease.peakUsedBytesOpaque()).isEqualTo(256 * 1024);
            assertThat(lease.leasedBytesOpaque()).isEqualTo(64 * 1024 + MAX_LEASE_BYTES);
            assertThat(taskMemory.reservedBytes()).isEqualTo(pool.getQueryMemoryReservation(QUERY_1));

            // Pool reservations stay untagged so tags are pulled on demand and counted once.
            Map<String, Long> tags = pool.getTaggedMemoryAllocations(QUERY_1);
            assertThat(tags.get("TableScan")).isEqualTo(128L * 1024);
            assertThat(tags.get(DriverMemoryLease.LEASE_SLACK_TAG))
                    .isEqualTo(lease.leasedBytesOpaque() - lease.usedBytesOpaque());
            assertThat(tags.values().stream().mapToLong(Long::longValue).sum())
                    .isEqualTo(pool.getQueryMemoryReservation(QUERY_1));

            // trimToExact drops slack to 0 and keeps taskMemory aligned with the pool.
            lease.trimToExact();
            assertThat(lease.leasedBytesOpaque()).isEqualTo(128 * 1024);
            assertThat(taskMemory.reservedBytes()).isEqualTo(128 * 1024);
            assertThat(pool.getQueryMemoryReservation(QUERY_1)).isEqualTo(128 * 1024);
            assertThat(pool.getTaggedMemoryAllocations(QUERY_1))
                    .isEqualTo(Map.of("TableScan", 128L * 1024));
        }

        assertThat(pool.getReservedBytes()).isZero();
        assertThat(taskMemory.reservedBytes()).isZero();
        assertThat(pool.getTaggedMemoryAllocations(QUERY_1)).isEmpty();
    }

    @Test
    void testTrimPublishesReducedLeaseBeforeFreeing()
    {
        long cap = 64L * 1024 * 1024;
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(cap));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, cap, cap, SPILL_AT_BUDGET);

        AtomicLong observedSlackInFreeLease = new AtomicLong(-1);
        AtomicInteger onTrimObservedCalls = new AtomicInteger();
        LeaseGrantor spy = new ForwardingLeaseGrantor(budget)
        {
            @Override
            public int freeLease(LeaseParticipant lease, TaskId taskId, long bytes)
            {
                // Reduced leasedBytes must already be published before freeing in the budget.
                observedSlackInFreeLease.set(lease.leasedBytesOpaque() - lease.usedBytesOpaque());
                return super.freeLease(lease, taskId, bytes);
            }

            @Override
            public int onTrimObserved(LeaseParticipant lease)
            {
                onTrimObservedCalls.incrementAndGet();
                return super.onTrimObserved(lease);
            }
        };

        try (DriverMemoryLease lease = new DriverMemoryLease(TASK_1, spy, null, () -> false)) {
            V2OperatorMemory op = lease.newOperatorMemory();
            Slot slot = op.allocateSlot("Filter");

            lease.updateSlot(slot, 64 * 1024);
            assertThat(lease.leasedBytesOpaque()).isGreaterThan(64 * 1024);

            // Park trim with slack > 0 publishes leased == used before freeLease runs.
            lease.trimToExact();
            assertThat(observedSlackInFreeLease.get()).isZero();

            // A parked lease that used up its cushion still syncs with the budget on trimToExact.
            lease.updateSlot(slot, 128 * 1024);
            long fullLeased = lease.leasedBytesOpaque();
            assertThat(fullLeased).isGreaterThan(128 * 1024);
            lease.updateSlot(slot, fullLeased);
            assertThat(lease.leasedBytesOpaque()).isEqualTo(lease.usedBytesOpaque());

            int beforePark = onTrimObservedCalls.get();
            lease.trimToExact();
            assertThat(onTrimObservedCalls.get()).isEqualTo(beforePark + 1);

            // A subsequent park with no exposed cushion and unchanged epoch skips the budget.
            lease.trimToExact();
            assertThat(onTrimObservedCalls.get()).isEqualTo(beforePark + 1);

            // An external trim-epoch bump while !slackExposed also refreshes lock-free without calling onTrimObserved.
            try (DriverMemoryLease peer = new DriverMemoryLease(TASK_1, budget, null, () -> false)) {
                Slot peerSlot = peer.newOperatorMemory().allocateSlot("Peer");
                peer.updateSlot(peerSlot, 64 * 1024);
                int epochBefore = budget.trimSignal().epochOpaque();
                budget.setBudget(0, ReclaimPriority.ROUTINE);
                assertThat(budget.trimSignal().epochOpaque()).isGreaterThan(epochBefore);
                budget.setBudget(cap, ReclaimPriority.ROUTINE);

                lease.checkpointTrim();
                lease.updateSlot(slot, slot.bytesOpaque());
                lease.trimToExact();
                assertThat(onTrimObservedCalls.get()).isEqualTo(beforePark + 1);
            }

            // Shrinking past the zero ceiling also publishes leased == used before freeLease runs.
            observedSlackInFreeLease.set(-1);
            lease.updateSlot(slot, 64 * 1024);
            assertThat(observedSlackInFreeLease.get()).isZero();
        }
        assertThat(pool.getReservedBytes()).isZero();
    }

    @Test
    void testCloseFreesLeaseBeforeUnregistering()
            throws Exception
    {
        // Peer holds idle cushion while waiter parks on peer trim in FAIL_AT_BUDGET.
        // Closing peer must free its leased bytes via closeLease before unregistering so
        // the waiter wakes instead of failing OOM against unreleased peer bytes.
        long cap = 16L * 1024 * 1024;
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(cap));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, cap, cap, FAIL_AT_BUDGET);
        V2TaskMemory taskMemory = new V2TaskMemory(TASK_1, budget);

        DriverMemoryLease peer = taskMemory.newDriverLease(() -> false);
        DriverMemoryLease waiter = taskMemory.newDriverLease(() -> false);
        try {
            V2OperatorMemory peerOp = peer.newOperatorMemory();
            Slot peerSlot = peerOp.allocateSlot("PeerOp");
            peer.updateSlot(peerSlot, 64 * 1024);
            long peerLeased = peer.leasedBytesOpaque();
            long peerSlack = peerLeased - 64 * 1024;
            assertThat(peerSlack).isGreaterThan(0);

            // Fill remaining cap minus 32 KiB so waiter's 64 KiB crosses cap by 32 KiB (<= peerSlack).
            long filler = cap - peerLeased - (32 * 1024);
            assertThat(budget.tryReserve(TASK_1, "filler", filler)).isTrue();

            V2OperatorMemory waiterOp = waiter.newOperatorMemory();
            Slot waiterSlot = waiterOp.allocateSlot("WaiterOp");
            ListenableFuture<Void> blocked = waiter.updateSlot(waiterSlot, 64 * 1024);
            assertThat(blocked.isDone()).isFalse();
            assertThat(waiterOp.isWaitingForMemory()).isTrue();

            peer.close();
            assertThat(blocked.get()).isNull();
            assertThat(waiterOp.isWaitingForMemory()).isFalse();
            assertThat(peer.usedBytesOpaque()).isZero();
            assertThat(peer.leasedBytesOpaque()).isZero();
            assertThat(peerOp.usedBytesOpaque()).isZero();
            assertThat(peerOp.activeSlotCount()).isZero();

            budget.free(TASK_1, "filler", filler);
        }
        finally {
            peer.close();
            waiter.close();
            taskMemory.close();
        }
        assertThat(pool.getReservedBytes()).isZero();
        assertThat(taskMemory.reservedBytes()).isZero();
    }

    @Test
    void testOutOfMemoryReportsLeaseTagsWithoutLocking()
    {
        long cap = 1024 * 1024;
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(cap));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, cap, cap, FAIL_AT_BUDGET);
        V2TaskMemory taskMemory = new V2TaskMemory(TASK_1, budget);

        try (DriverMemoryLease lease = taskMemory.newDriverLease(() -> false)) {
            V2OperatorMemory op = lease.newOperatorMemory();
            Slot slot = op.allocateSlot("HashAgg");
            lease.updateSlot(slot, 600 * 1024);

            // Tag collection takes no lock on the lease even when called under the budget monitor.
            Map<String, Long> snapshot = new HashMap<>()
            {
                @Override
                public Long merge(String key, Long value, BiFunction<? super Long, ? super Long, ? extends Long> remappingFunction)
                {
                    assertThat(Thread.holdsLock(lease)).isFalse();
                    return super.merge(key, value, remappingFunction);
                }
            };
            synchronized (budget) {
                lease.accumulateTags(snapshot);
            }
            assertThat(snapshot).containsEntry("HashAgg", 600L * 1024);

            // Genuine OOM reports HashAgg in Top Consumers and leaves slot/lease unchanged.
            assertThatThrownBy(() -> lease.updateSlot(slot, cap + 1024))
                    .isInstanceOf(ExceededMemoryLimitException.class)
                    .hasMessageContaining("Top Consumers:")
                    .hasMessageContaining("HashAgg");
            assertThat(slot.bytesOpaque()).isEqualTo(600 * 1024);
            assertThat(lease.usedBytesOpaque()).isEqualTo(600 * 1024);
        }
        assertThat(pool.getReservedBytes()).isZero();
    }

    @Test
    void testHeadroomGuardAndTryUpdateSlotExactFallback()
    {
        long cap = 4L * 1024 * 1024;
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(cap));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, cap, cap, SPILL_AT_BUDGET);
        AtomicBoolean holdingHeadroom = new AtomicBoolean();
        try (DriverMemoryLease lease = new DriverMemoryLease(TASK_1, budget, null, holdingHeadroom::get)) {
            V2OperatorMemory op = lease.newOperatorMemory();
            Slot slot = op.allocateSlot("Sort");
            assertThat(lease.tryUpdateSlot(slot, 512 * 1024)).isTrue();

            // Holding maintenance headroom forbids positive growth but permits shrink.
            holdingHeadroom.set(true);
            assertThatThrownBy(() -> lease.updateSlot(slot, 600 * 1024))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("headroom");
            assertThatThrownBy(() -> lease.tryUpdateSlot(slot, 600 * 1024))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("headroom");
            assertThat(lease.updateSlot(slot, 256 * 1024).isDone()).isTrue();
            holdingHeadroom.set(false);

            // tryUpdateSlot succeeds right up to exact remaining cap without cushion causing refusal.
            lease.trimToExact();
            long remaining = cap - lease.leasedBytesOpaque();
            assertThat(lease.tryUpdateSlot(slot, slot.bytesOpaque() + remaining)).isTrue();
            assertThat(lease.tryUpdateSlot(slot, slot.bytesOpaque() + 1)).isFalse();
            assertThat(slot.bytesOpaque()).isEqualTo(cap);
        }
        assertThat(pool.getReservedBytes()).isZero();
    }

    @Test
    void testNestedDriverAggregatedMemoryAdapterDetachesSlotsOver10kPartitions()
    {
        long cap = 64L * 1024 * 1024;
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(cap));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, cap, cap, SPILL_AT_BUDGET);
        V2TaskMemory taskMemory = new V2TaskMemory(TASK_1, budget);
        AtomicInteger waits = new AtomicInteger();

        try (DriverMemoryLease lease = taskMemory.newDriverLease(() -> false)) {
            V2OperatorMemory op = lease.newOperatorMemory();
            DriverAggregatedMemoryAdapter root = new DriverAggregatedMemoryAdapter(lease, op, waits::incrementAndGet);
            root.waitForMemory();
            assertThat(waits.get()).isEqualTo(1);

            for (int partition = 0; partition < 10_000; partition++) {
                AggregatedMemoryContext partitionScope = root.newAggregatedMemoryContext();
                LocalMemoryContext matcher = partitionScope.newLocalMemoryContext("Matcher");
                LocalMemoryContext agg = partitionScope.newLocalMemoryContext("MatchAggregation");
                matcher.setBytes(4096);
                agg.addBytes(8192);
                assertThat(partitionScope.getBytes()).isEqualTo(12_288);
                assertThat(root.getBytes()).isEqualTo(12_288);
                // Closing child scope zeroes and detaches its slots immediately.
                partitionScope.close();
                assertThat(root.getBytes()).isZero();
            }

            assertThat(root.childScopeCount()).isZero();
            assertThat(root.localChildCount()).isZero();
            assertThat(op.activeSlotCount()).isZero();
            assertThat(op.usedBytesOpaque()).isZero();
            assertThat(op.peakBytesOpaque()).isEqualTo(12_288);
            root.close();
        }
        assertThat(pool.getReservedBytes()).isZero();
        assertThat(taskMemory.reservedBytes()).isZero();
    }

    @Test
    void testOffThreadMutationFailsAssertion()
            throws Exception
    {
        long cap = 16L * 1024 * 1024;
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(cap));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, cap, cap, SPILL_AT_BUDGET);
        ExecutorService offThread = Executors.newSingleThreadExecutor();
        try (DriverMemoryLease lease = new DriverMemoryLease(TASK_1, budget)) {
            V2OperatorMemory op = lease.newOperatorMemory();
            Slot slot = op.allocateSlot("DriverOnly");
            DriverAggregatedMemoryAdapter aggregated = new DriverAggregatedMemoryAdapter(lease, op);
            // First mutation captures the owning driver thread.
            assertThat(lease.updateSlot(slot, 64 * 1024).isDone()).isTrue();

            assertThatThrownBy(() -> offThread.submit(() -> lease.updateSlot(slot, 128 * 1024)).get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(VerifyException.class);
            assertThatThrownBy(() -> offThread.submit(() -> lease.tryUpdateSlot(slot, 128 * 1024)).get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(VerifyException.class);
            assertThatThrownBy(() -> offThread.submit(lease::checkpointTrim).get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(VerifyException.class);
            assertThatThrownBy(() -> offThread.submit(lease::trimToExact).get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(VerifyException.class);
            assertThatThrownBy(() -> offThread.submit(() -> aggregated.newLocalMemoryContext("bad")).get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(VerifyException.class);
            assertThatThrownBy(() -> offThread.submit(lease::close).get())
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(VerifyException.class);

            aggregated.close();
        }
        finally {
            offThread.shutdownNow();
        }
        assertThat(pool.getReservedBytes()).isZero();
    }

    private static final class CountingGrantor
            extends ForwardingLeaseGrantor
    {
        final AtomicInteger reserveLeaseCalls = new AtomicInteger();
        final AtomicInteger freeLeaseCalls = new AtomicInteger();

        private CountingGrantor(LeaseGrantor delegate)
        {
            super(delegate);
        }

        @Override
        public LeaseGrant reserveLease(LeaseParticipant lease, TaskId taskId, long exactNeed, long desiredCushion)
        {
            reserveLeaseCalls.incrementAndGet();
            return super.reserveLease(lease, taskId, exactNeed, desiredCushion);
        }

        @Override
        public int freeLease(LeaseParticipant lease, TaskId taskId, long bytes)
        {
            freeLeaseCalls.incrementAndGet();
            return super.freeLease(lease, taskId, bytes);
        }
    }
}
