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
import io.trino.execution.v2.memory.DynamicQueryBudget.LeaseGrant;
import io.trino.execution.v2.memory.DynamicQueryBudget.LeaseParticipant;
import io.trino.execution.v2.memory.DynamicQueryBudget.OwnerHandle;
import io.trino.execution.v2.memory.V2OperatorMemory.Slot;
import io.trino.memory.MemoryPool;
import io.trino.memory.MemoryPoolListener;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.memory.context.MemoryReservationHandler;
import io.trino.spi.QueryId;
import io.trino.spi.UncheckedCloseable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.execution.v2.memory.DriverMemoryLease.LEASE_SLACK_TAG;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.FAIL_AT_BUDGET;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.SPILL_AT_BUDGET;
import static io.trino.execution.v2.memory.DynamicQueryBudget.MAX_ZERO_PROGRESS_ROUNDS;
import static io.trino.execution.v2.memory.ReclaimPriority.EVACUATION;
import static io.trino.execution.v2.memory.ReclaimPriority.ROUTINE;
import static io.trino.memory.context.AggregatedMemoryContext.newRootAggregatedMemoryContext;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestDynamicQueryBudget
{
    private static final QueryId QUERY_1 = new QueryId("q1");
    private static final QueryId QUERY_2 = new QueryId("q2");
    private static final TaskId TASK_1 = new TaskId(new StageId(QUERY_1, 0), 0, 0);
    private static final TaskId TASK_2 = new TaskId(new StageId(QUERY_1, 1), 0, 0);
    private static final TaskId PEER_TASK = new TaskId(new StageId(QUERY_2, 0), 0, 0);

    @Test
    void testTryReserveUnderOverBudgetAndPoolContention()
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(200));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 100, 100, SPILL_AT_BUDGET);

        assertThat(budget.mode()).isEqualTo(SPILL_AT_BUDGET);
        assertThat(budget.budgetBytes()).isEqualTo(100);
        assertThat(budget.hardCapBytes()).isEqualTo(100);
        assertThat(budget.usedBytes()).isEqualTo(0);

        assertThat(budget.tryReserve(TASK_1, "op", 60)).isTrue();
        assertThat(budget.usedBytes()).isEqualTo(60);

        // Over budget: leaves reservation untouched and returns false
        assertThat(budget.tryReserve(TASK_1, "op", 41)).isFalse();
        assertThat(budget.usedBytes()).isEqualTo(60);

        // Exact fit succeeds
        assertThat(budget.tryReserve(TASK_1, "op", 40)).isTrue();
        assertThat(budget.usedBytes()).isEqualTo(100);

        // Negative delta frees and returns true
        assertThat(budget.tryReserve(TASK_1, "op", -50)).isTrue();
        assertThat(budget.usedBytes()).isEqualTo(50);

        // Peer fills pool -> tryReserve returns false even under query budget
        assertThat(pool.tryReserve(PEER_TASK, "peer", 140)).isTrue();
        assertThat(budget.tryReserve(TASK_1, "op", 20)).isFalse();
        assertThat(budget.usedBytes()).isEqualTo(50);

        // Shrinking to 0 causes even zero-delta check to return false
        budget.setBudget(0, EVACUATION);
        assertThat(budget.tryReserve(TASK_1, "op", 0)).isFalse();
        assertThat(budget.tryReserve(TASK_1, "op", 1)).isFalse();

        // Unlimited budget handles large values without overflow
        pool.free(PEER_TASK, "peer", 140);
        budget.initializeLimits(Long.MAX_VALUE, Long.MAX_VALUE);
        assertThat(budget.tryReserve(TASK_1, "op", Long.MAX_VALUE)).isFalse();
        assertThat(budget.tryReserve(TASK_1, "op", 10)).isTrue();
        assertThat(budget.usedBytes()).isEqualTo(60);
    }

    @Test
    void testReserveOrWaitWakesLargestOwnerOutsideLockAndResumesOnFree()
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 100, 100, SPILL_AT_BUDGET);

        assertThat(budget.reserveOrWait(TASK_1, "smallOwner", 30).isDone()).isTrue();
        assertThat(budget.reserveOrWait(TASK_1, "largeOwner", 60).isDone()).isTrue();
        assertThat(budget.usedBytes()).isEqualTo(90);

        AtomicLong smallReclaimable = new AtomicLong(30);
        AtomicLong largeReclaimable = new AtomicLong(60);
        List<String> signals = new ArrayList<>();
        AtomicBoolean lockHeldInSignal = new AtomicBoolean(false);

        UncheckedCloseable smallReg = budget.registerOwner(
                new TestOwner(smallReclaimable),
                (target, priority) -> {
                    if (Thread.holdsLock(budget)) {
                        lockHeldInSignal.set(true);
                    }
                    signals.add("small:" + target + ":" + priority);
                });
        UncheckedCloseable largeReg = budget.registerOwner(
                new TestOwner(largeReclaimable),
                (target, priority) -> {
                    if (Thread.holdsLock(budget)) {
                        lockHeldInSignal.set(true);
                    }
                    signals.add("large:" + target + ":" + priority);
                });

        // Unspillable peer requests 40 -> total 130 > 100 -> signals largest owner for 30 at ROUTINE
        ListenableFuture<Void> waitFuture = budget.reserveOrWait(TASK_1, "scan", 40);
        assertThat(waitFuture.isDone()).isFalse();
        assertThat(budget.usedBytes()).isEqualTo(130);
        assertThat(budget.isPausedOrOverBudget()).isTrue();

        ListenableFuture<Void> growFuture = budget.whenAllowedToGrow();
        assertThat(growFuture.isDone()).isFalse();

        assertThat(lockHeldInSignal.get()).isFalse();
        assertThat(signals).containsExactly("large:30:ROUTINE");

        // Listeners must run outside the budget lock when free() completes the futures
        AtomicBoolean lockHeldOnWaitDone = new AtomicBoolean(true);
        AtomicBoolean lockHeldOnGrowDone = new AtomicBoolean(true);
        waitFuture.addListener(() -> lockHeldOnWaitDone.set(Thread.holdsLock(budget)), directExecutor());
        growFuture.addListener(() -> lockHeldOnGrowDone.set(Thread.holdsLock(budget)), directExecutor());

        // Large owner frees 40 -> used drops to 90 <= 100
        largeReclaimable.set(20);
        budget.free(TASK_1, "largeOwner", 40);

        assertThat(waitFuture.isDone()).isTrue();
        assertThat(growFuture.isDone()).isTrue();
        assertThat(lockHeldOnWaitDone.get()).isFalse();
        assertThat(lockHeldOnGrowDone.get()).isFalse();
        assertThat(budget.isPausedOrOverBudget()).isFalse();
        assertThat(budget.whenAllowedToGrow().isDone()).isTrue();

        smallReg.close();
        largeReg.close();
    }

    @Test
    void testReserveOrWaitFailsFastWithoutChargingPool()
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(1000));

        // FAIL_AT_BUDGET fails even if an owner claims reclaimable bytes
        DynamicQueryBudget failBudget = new DynamicQueryBudget(QUERY_1, pool, 100, 100, FAIL_AT_BUDGET);
        assertThat(failBudget.reserveOrWait(TASK_1, "agg", 80).isDone()).isTrue();
        UncheckedCloseable reg = failBudget.registerOwner(new TestOwner(new AtomicLong(80)), (_, _) -> {});

        assertThatThrownBy(() -> failBudget.reserveOrWait(TASK_1, "scan", 21))
                .isInstanceOf(ExceededMemoryLimitException.class)
                .hasMessageContaining("Allocated:")
                .hasMessageContaining("Delta:")
                .hasMessageContaining("Top Consumers:");
        assertThat(failBudget.usedBytes()).isEqualTo(80);
        reg.close();

        // SPILL_AT_BUDGET with zero reclaimable and exceeding hardCap also fails without charging pool
        MemoryPool pool2 = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget spillBudget = new DynamicQueryBudget(QUERY_1, pool2, 100, 100, SPILL_AT_BUDGET);
        assertThat(spillBudget.reserveOrWait(TASK_1, "unspillable", 80).isDone()).isTrue();

        assertThatThrownBy(() -> spillBudget.reserveOrWait(TASK_1, "unspillable", 25))
                .isInstanceOf(ExceededMemoryLimitException.class)
                .hasMessageContaining("Top Consumers:");
        assertThat(spillBudget.usedBytes()).isEqualTo(80);
    }

    @Test
    void testReserveOrWaitFourthCaseGrantsBelowHardCapWhenUnreclaimable()
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 200, 200, SPILL_AT_BUDGET);

        // Shrink budget below hardCap; hardCap must stay 200
        budget.setBudget(50, EVACUATION);
        assertThat(budget.budgetBytes()).isEqualTo(50);
        assertThat(budget.hardCapBytes()).isEqualTo(200);

        // With no reclaimable owners and used + delta <= hardCap, reserveOrWait grants immediately
        // and fetch gate stays open so exchanges can drain instead of hanging
        assertThat(budget.isPausedOrOverBudget()).isFalse();
        assertThat(budget.whenAllowedToGrow().isDone()).isTrue();
        assertThat(budget.reserveOrWait(TASK_1, "exchange", 120).isDone()).isTrue();
        assertThat(budget.usedBytes()).isEqualTo(120);
        assertThat(budget.isPausedOrOverBudget()).isFalse();

        // Exceeding hardCap (200) still fails cleanly without charging
        assertThatThrownBy(() -> budget.reserveOrWait(TASK_1, "exchange", 81))
                .isInstanceOf(ExceededMemoryLimitException.class);
        assertThat(budget.usedBytes()).isEqualTo(120);
    }

    @Test
    void testParkedWaiterFallsThroughPinnedOwnersAndFailsOnExhaustion()
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 100, 100, SPILL_AT_BUDGET);
        assertThat(budget.reserveOrWait(TASK_1, "agg1", 50).isDone()).isTrue();
        assertThat(budget.reserveOrWait(TASK_1, "agg2", 30).isDone()).isTrue();

        AtomicLong reclaimable1 = new AtomicLong(50);
        AtomicLong reclaimable2 = new AtomicLong(30);
        List<String> signals = new ArrayList<>();

        OwnerHandle reg1 = budget.registerOwner(
                new TestOwner(reclaimable1),
                (target, priority) -> signals.add("agg1:" + target + ":" + priority));
        OwnerHandle reg2 = budget.registerOwner(
                new TestOwner(reclaimable2),
                (target, priority) -> signals.add("agg2:" + target + ":" + priority));

        // Request 40 -> total 120 > hardCap 100 -> signals agg1 (largest, covers 20)
        ListenableFuture<Void> waitFuture = budget.reserveOrWait(TASK_1, "scan", 40);
        ListenableFuture<Void> growFuture = budget.whenAllowedToGrow();
        assertThat(waitFuture.isDone()).isFalse();
        assertThat(growFuture.isDone()).isFalse();
        assertThat(signals).containsExactly("agg1:20:ROUTINE");

        // agg1 becomes pinned before running reclaim and returns 0 without calling free()
        reclaimable1.set(0);
        reg1.reclaimFinished(0);

        // Budget falls through to unsignaled agg2 instead of hanging or failing prematurely
        assertThat(waitFuture.isDone()).isFalse();
        assertThat(signals).containsExactly("agg1:20:ROUTINE", "agg2:20:ROUTINE");

        // agg2 also becomes pinned and returns 0 -> no reclaimable left, used (120) > hardCap (100)
        reclaimable2.set(0);
        reg2.reclaimFinished(0);

        assertThat(waitFuture.isDone()).isTrue();
        assertThatThrownBy(waitFuture::get)
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(ExceededMemoryLimitException.class);
        // Growth gate never fails: completes so exchanges can drain
        assertThat(growFuture.isDone()).isTrue();
        assertThat(budget.isPausedOrOverBudget()).isFalse();

        reg1.close();
        reg2.close();
    }

    @Test
    void testParkedWaiterCompletesWhenReclaimExhaustsBelowHardCapAndFailsOnUnregisterAboveHardCap()
            throws Exception
    {
        // Case A: unregistering last owner above hardCap fails parked waiter
        MemoryPool poolA = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budgetA = new DynamicQueryBudget(QUERY_1, poolA, 100, 100, SPILL_AT_BUDGET);
        assertThat(budgetA.reserveOrWait(TASK_1, "agg", 70).isDone()).isTrue();
        UncheckedCloseable regA = budgetA.registerOwner(new TestOwner(new AtomicLong(70)), (_, _) -> {});

        ListenableFuture<Void> waitA = budgetA.reserveOrWait(TASK_1, "scan", 50);
        assertThat(waitA.isDone()).isFalse();
        regA.close();
        assertThat(waitA.isDone()).isTrue();
        assertThatThrownBy(waitA::get)
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(ExceededMemoryLimitException.class);

        // Case B: budget shrunk below hardCap; when last owner exhausts reclaimable while used <= hardCap,
        // parked waiter completes instead of failing or hanging
        MemoryPool poolB = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budgetB = new DynamicQueryBudget(QUERY_1, poolB, 200, 200, SPILL_AT_BUDGET);
        assertThat(budgetB.reserveOrWait(TASK_1, "agg", 80).isDone()).isTrue();
        AtomicLong reclaimableB = new AtomicLong(40);
        OwnerHandle regB = budgetB.registerOwner(new TestOwner(reclaimableB), (_, _) -> {});

        budgetB.setBudget(50, EVACUATION);
        ListenableFuture<Void> waitB = budgetB.reserveOrWait(TASK_1, "scan", 40);
        assertThat(waitB.isDone()).isFalse();
        assertThat(budgetB.usedBytes()).isEqualTo(120);

        reclaimableB.set(0);
        regB.reclaimFinished(0);
        assertThat(waitB.isDone()).isTrue();
        assertThat(waitB.get()).isNull();
        regB.close();
    }

    @Test
    void testDynamicSetBudgetShrinkToZeroAndGrowBack()
            throws Exception
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 200, 200, SPILL_AT_BUDGET);
        assertThat(budget.reserveOrWait(TASK_1, "agg", 120).isDone()).isTrue();

        AtomicLong reclaimable = new AtomicLong(120);
        List<String> signals = new ArrayList<>();
        OwnerHandle reg = budget.registerOwner(
                new TestOwner(reclaimable),
                (target, priority) -> signals.add(target + ":" + priority));

        // Shrink to 0: pauses query and asks owner to evacuate everything
        budget.setBudget(0, EVACUATION);
        assertThat(budget.isPaused()).isTrue();
        assertThat(budget.isPausedOrOverBudget()).isTrue();
        assertThat(budget.hardCapBytes()).isEqualTo(200);
        assertThat(signals).containsExactly("120:EVACUATION");

        ListenableFuture<Void> growFuture = budget.whenAllowedToGrow();
        assertThat(growFuture.isDone()).isFalse();

        // Owner evacuates all 120 bytes; query stays paused because budget == 0
        reclaimable.set(0);
        budget.free(TASK_1, "agg", 120);
        reg.reclaimFinished(120);
        assertThat(budget.usedBytes()).isEqualTo(0);
        assertThat(budget.isPaused()).isTrue();
        assertThat(budget.isPausedOrOverBudget()).isTrue();
        assertThat(growFuture.isDone()).isFalse();

        // Unspillable reservation within hardCap while paused at 0 charges and parks (does not throw)
        ListenableFuture<Void> parkedAtZero = budget.reserveOrWait(TASK_1, "exchange", 40);
        assertThat(parkedAtZero.isDone()).isFalse();
        assertThat(budget.usedBytes()).isEqualTo(40);

        // Grow budget back above used -> reopens gate and resumes parked waiter
        budget.setBudget(100, ROUTINE);
        assertThat(budget.isPaused()).isFalse();
        assertThat(budget.isPausedOrOverBudget()).isFalse();
        assertThat(growFuture.isDone()).isTrue();
        assertThat(parkedAtZero.isDone()).isTrue();
        assertThat(parkedAtZero.get()).isNull();

        reg.close();
    }

    @Test
    void testRaisingPausedBudgetBelowUsageResumesWaiterWhenNothingIsReclaimable()
            throws Exception
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 200, 200, SPILL_AT_BUDGET);
        try (OwnerHandle _ = budget.registerOwner(new TestOwner(new AtomicLong()), (_, _) -> {})) {
            budget.setBudget(0, EVACUATION);
            ListenableFuture<Void> parked = budget.reserveOrWait(TASK_1, "exchange", 100);
            assertThat(parked.isDone()).isFalse();

            budget.setBudget(50, ROUTINE);
            assertThat(parked.isDone()).isTrue();
            assertThat(parked.get()).isNull();
        }
    }

    @Test
    void testReserveOrWaitCombinesBudgetAndPoolWaitWithoutInversion()
            throws Exception
    {
        // Subcase 1: budget fails while pool is still full -> combined future fails immediately
        MemoryPool pool1 = new MemoryPool(DataSize.ofBytes(100));
        assertThat(pool1.reserve(PEER_TASK, "peer", 80).isDone()).isTrue();
        DynamicQueryBudget budget1 = new DynamicQueryBudget(QUERY_1, pool1, 50, 50, SPILL_AT_BUDGET);
        assertThat(budget1.reserveOrWait(TASK_1, "agg", 30).isDone()).isFalse(); // pool overcommitted (110 > 100)
        AtomicLong reclaimable1 = new AtomicLong(30);
        OwnerHandle reg1 = budget1.registerOwner(new TestOwner(reclaimable1), (_, _) -> {});

        ListenableFuture<Void> combinedFail = budget1.reserveOrWait(TASK_1, "scan", 40);
        assertThat(combinedFail.isDone()).isFalse();
        reclaimable1.set(0);
        reg1.reclaimFinished(0);
        // Pool is STILL full (150 > 100), yet combinedFail fails immediately with ExceededMemoryLimitException
        assertThat(combinedFail.isDone()).isTrue();
        assertThatThrownBy(combinedFail::get)
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(ExceededMemoryLimitException.class);
        reg1.close();

        // Subcase 2: budget clears while pool is still full -> combined waits for peer to free pool
        MemoryPool pool2 = new MemoryPool(DataSize.ofBytes(100));
        assertThat(pool2.reserve(PEER_TASK, "peer", 90).isDone()).isTrue();
        DynamicQueryBudget budget2 = new DynamicQueryBudget(QUERY_1, pool2, 50, 50, SPILL_AT_BUDGET);
        assertThat(budget2.reserveOrWait(TASK_1, "agg", 40).isDone()).isFalse();
        AtomicLong reclaimable2 = new AtomicLong(40);
        UncheckedCloseable reg2 = budget2.registerOwner(new TestOwner(reclaimable2), (_, _) -> {});

        ListenableFuture<Void> combinedWait = budget2.reserveOrWait(TASK_1, "scan", 20);
        assertThat(combinedWait.isDone()).isFalse();

        // Owner frees 40 -> query is now at 20 <= budget (50), but pool is at 110 > 100
        reclaimable2.set(0);
        budget2.free(TASK_1, "agg", 40);
        assertThat(combinedWait.isDone()).isFalse();

        // Peer frees 20 -> pool drops to 90 < 100 -> combined completes
        pool2.free(PEER_TASK, "peer", 20);
        assertThat(combinedWait.isDone()).isTrue();
        assertThat(combinedWait.get()).isNull();
        reg2.close();
    }

    @Test
    void testZeroDeltaReserveOrWaitNeverThrowsOrParks()
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(100));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 10, 10, FAIL_AT_BUDGET);
        budget.setBudget(0, EVACUATION);

        assertThat(budget.reserveOrWait(TASK_1, "emptyContext", 0).isDone()).isTrue();
        assertThat(budget.usedBytes()).isEqualTo(0);
    }

    @Test
    void testPinnedOwnerUnpinsAndIsReaskedWithoutDeadlock()
    {
        // Single-owner scenario: owner is pinned during shrink's reclaim pass, gate reopens,
        // owner unpins, and the next whenAllowedToGrow() must start a new round and signal it.
        MemoryPool pool1 = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget1 = new DynamicQueryBudget(QUERY_1, pool1, 100, 100, SPILL_AT_BUDGET);
        assertThat(budget1.reserveOrWait(TASK_1, "agg", 80).isDone()).isTrue();
        AtomicLong reclaimable = new AtomicLong(80);
        List<String> signals1 = new ArrayList<>();
        OwnerHandle reg = budget1.registerOwner(
                new TestOwner(reclaimable),
                (target, priority) -> signals1.add(target + ":" + priority));

        budget1.setBudget(50, EVACUATION);
        assertThat(signals1).containsExactly("30:EVACUATION");
        ListenableFuture<Void> gate1 = budget1.whenAllowedToGrow();
        assertThat(gate1.isDone()).isFalse();

        // Owner is momentarily pinned when its driver services the reclaim
        reclaimable.set(0);
        reg.reclaimFinished(0);
        assertThat(gate1.isDone()).isTrue();

        // Owner unpins; next whenAllowedToGrow() closes the gate and MUST signal owner again
        reclaimable.set(80);
        ListenableFuture<Void> gate2 = budget1.whenAllowedToGrow();
        assertThat(gate2.isDone()).isFalse();
        assertThat(signals1).containsExactly("30:EVACUATION", "30:EVACUATION");
        reg.close();

        // Two-owner scenario: A is pinned -> B signaled -> A unpins -> B is pinned -> must re-signal A
        MemoryPool pool2 = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget2 = new DynamicQueryBudget(QUERY_1, pool2, 100, 100, SPILL_AT_BUDGET);
        assertThat(budget2.reserveOrWait(TASK_1, "a", 50).isDone()).isTrue();
        assertThat(budget2.reserveOrWait(TASK_1, "b", 30).isDone()).isTrue();
        AtomicLong recA = new AtomicLong(50);
        AtomicLong recB = new AtomicLong(30);
        List<String> signals2 = new ArrayList<>();
        OwnerHandle regA = budget2.registerOwner(new TestOwner(recA), (t, _) -> signals2.add("a:" + t));
        OwnerHandle regB = budget2.registerOwner(new TestOwner(recB), (t, _) -> signals2.add("b:" + t));

        ListenableFuture<Void> parked = budget2.reserveOrWait(TASK_1, "scan", 40);
        assertThat(signals2).containsExactly("a:20");

        recA.set(0);
        regA.reclaimFinished(0);
        assertThat(signals2).containsExactly("a:20", "b:20");

        // A unpins before B finishes; B turns out to be pinned -> A must be asked in a fresh round
        recA.set(50);
        recB.set(0);
        regB.reclaimFinished(0);
        assertThat(parked.isDone()).isFalse();
        assertThat(signals2).containsExactly("a:20", "b:20", "a:20");

        // A spills 20 -> parked waiter completes
        recA.set(30);
        budget2.free(TASK_1, "a", 20);
        assertThat(parked.isDone()).isTrue();
        regA.close();
        regB.close();
    }

    @Test
    void testUnrelatedFreeDuringMomentaryPinDoesNotFailParkedWaiter()
            throws Exception
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 100, 100, SPILL_AT_BUDGET);
        assertThat(budget.reserveOrWait(TASK_1, "agg", 70).isDone()).isTrue();
        assertThat(budget.reserveOrWait(TASK_1, "scratch", 20).isDone()).isTrue();

        AtomicLong reclaimable = new AtomicLong(70);
        UncheckedCloseable reg = budget.registerOwner(new TestOwner(reclaimable), (_, _) -> {});

        // Unspillable requests 30 -> total 120 > hardCap 100 -> parks
        ListenableFuture<Void> parked = budget.reserveOrWait(TASK_1, "scan", 30);
        assertThat(parked.isDone()).isFalse();

        // Owner is momentarily pinned (borrowed batch), while an unrelated driver frees 10 bytes (total 110 > 100)
        reclaimable.set(0);
        budget.free(TASK_1, "scratch", 10);
        // Must NOT fail on unrelated free() during a momentary pin
        assertThat(parked.isDone()).isFalse();

        // Owner unpins and spills 20 bytes -> total 90 <= 100 -> parked completes cleanly
        reclaimable.set(70);
        budget.free(TASK_1, "agg", 20);
        assertThat(parked.isDone()).isTrue();
        assertThat(parked.get()).isNull();
        reg.close();
    }

    @Test
    void testHardCapRemainsCeilingWhenBudgetExceedsHardCap()
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 100, 100, SPILL_AT_BUDGET);

        // Raising budget above hardCap via setBudget must not bypass hardCap
        budget.setBudget(Long.MAX_VALUE, ROUTINE);
        assertThat(budget.budgetBytes()).isEqualTo(Long.MAX_VALUE);
        assertThat(budget.hardCapBytes()).isEqualTo(100);

        // The drivers of a final phase split half the lower of the budget and the hard cap
        assertThat(budget.finalPhaseShareBytes(1)).isEqualTo(50);
        assertThat(budget.finalPhaseShareBytes(4)).isEqualTo(12);

        assertThat(budget.tryReserve(TASK_1, "op", 80)).isTrue();
        assertThat(budget.tryReserve(TASK_1, "op", 21)).isFalse();
        assertThatThrownBy(() -> budget.reserveOrWait(TASK_1, "op", 21))
                .isInstanceOf(ExceededMemoryLimitException.class);
        assertThat(budget.usedBytes()).isEqualTo(80);

        // With a reclaimable owner, growth past hardCap still parks and signals even with budget = MAX_VALUE
        AtomicLong reclaimable = new AtomicLong(80);
        List<Long> targets = new ArrayList<>();
        UncheckedCloseable reg = budget.registerOwner(new TestOwner(reclaimable), (target, _) -> targets.add(target));
        ListenableFuture<Void> parked = budget.reserveOrWait(TASK_1, "scan", 30);
        assertThat(parked.isDone()).isFalse();
        assertThat(budget.isPausedOrOverBudget()).isTrue();
        assertThat(targets).containsExactly(10L);

        // Only initializeLimits raises hardCap
        budget.initializeLimits(200, 200);
        assertThat(parked.isDone()).isTrue();
        assertThat(budget.tryReserve(TASK_1, "op", 50)).isTrue();
        reg.close();
    }

    @Test
    void testMultiOwnerRoundWaitsForAllSignaledOwnersBeforeExhaustion()
            throws Exception
    {
        // Case 1: two owners spill concurrently; the first finishes short while the second is mid-spill (reporting 0).
        // Query must NOT fail until all signaled owners finish, and succeeds when the second frees enough.
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 100, 100, SPILL_AT_BUDGET);
        assertThat(budget.reserveOrWait(TASK_1, "sort1", 40).isDone()).isTrue();
        assertThat(budget.reserveOrWait(TASK_1, "sort2", 40).isDone()).isTrue();

        AtomicLong rec1 = new AtomicLong(40);
        AtomicLong rec2 = new AtomicLong(40);
        List<String> signals = new ArrayList<>();
        AtomicReference<Throwable> hookFailure = new AtomicReference<>();
        UncheckedCloseable hook = budget.registerTaskFailureHook(hookFailure::set);
        OwnerHandle reg1 = budget.registerOwner(new TestOwner(rec1), (t, _) -> signals.add("s1:" + t));
        OwnerHandle reg2 = budget.registerOwner(new TestOwner(rec2), (t, _) -> signals.add("s2:" + t));

        // Request 70 -> total 150 > hardCap 100 (target 50) -> signals BOTH owners.
        ListenableFuture<Void> parked = budget.reserveOrWait(TASK_1, "scan", 70);
        assertThat(parked.isDone()).isFalse();
        assertThat(signals).hasSize(2);
        assertThat(budget.hasOutstandingReclaim()).isTrue();

        // Both owners start spilling and report 0 reclaimable.
        rec1.set(0);
        rec2.set(0);
        // Gate stays closed while spills are in flight, and a concurrent over-cap reservation parks instead of throwing.
        assertThat(budget.isPausedOrOverBudget()).isTrue();
        ListenableFuture<Void> parked2 = budget.reserveOrWait(TASK_1, "scan2", 5);
        assertThat(parked2.isDone()).isFalse();

        // Owner 1 finishes short (freed 20, total still 135 > 100): must NOT fail because Owner 2 is still outstanding.
        budget.free(TASK_1, "sort1", 20);
        reg1.reclaimFinished(20);
        assertThat(parked.isDone()).isFalse();
        assertThat(parked2.isDone()).isFalse();
        assertThat(hookFailure.get()).isNull();
        assertThat(budget.hasOutstandingReclaim()).isTrue();

        // Owner 2 finishes and frees 40 -> total drops to 95 <= 100 -> parked waiters complete cleanly.
        budget.free(TASK_1, "sort2", 40);
        reg2.reclaimFinished(40);
        assertThat(budget.hasOutstandingReclaim()).isFalse();
        assertThat(parked.isDone()).isTrue();
        assertThat(parked.get()).isNull();
        assertThat(parked2.isDone()).isTrue();
        assertThat(parked2.get()).isNull();
        assertThat(hookFailure.get()).isNull();

        reg1.close();
        reg2.close();
        hook.close();

        // Case 2: if the second owner ALSO finishes short above hardCap, exhaustion fires once the round truly ends.
        MemoryPool pool2 = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget2 = new DynamicQueryBudget(QUERY_1, pool2, 100, 100, SPILL_AT_BUDGET);
        assertThat(budget2.reserveOrWait(TASK_1, "sort1", 40).isDone()).isTrue();
        assertThat(budget2.reserveOrWait(TASK_1, "sort2", 40).isDone()).isTrue();
        AtomicLong recA = new AtomicLong(40);
        AtomicLong recB = new AtomicLong(40);
        AtomicReference<Throwable> hookFailure2 = new AtomicReference<>();
        UncheckedCloseable hook2 = budget2.registerTaskFailureHook(hookFailure2::set);
        OwnerHandle regA = budget2.registerOwner(new TestOwner(recA), (_, _) -> {});
        OwnerHandle regB = budget2.registerOwner(new TestOwner(recB), (_, _) -> {});

        ListenableFuture<Void> failWait = budget2.reserveOrWait(TASK_1, "scan", 70);
        recA.set(0);
        recB.set(0);
        regA.reclaimFinished(0);
        assertThat(failWait.isDone()).isFalse();
        assertThat(hookFailure2.get()).isNull();

        regB.reclaimFinished(0);
        assertThat(budget2.hasOutstandingReclaim()).isFalse();
        assertThat(failWait.isDone()).isTrue();
        assertThatThrownBy(failWait::get)
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(ExceededMemoryLimitException.class);
        assertThat(hookFailure2.get()).isInstanceOf(ExceededMemoryLimitException.class);

        regA.close();
        regB.close();
        hook2.close();
    }

    @Test
    void testInitializeLimitsExhaustionInvokesTaskFailureHook()
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 200, 200, SPILL_AT_BUDGET);

        assertThat(budget.tryReserve(TASK_1, "op", 100)).isTrue();
        AtomicReference<Throwable> hookFailure = new AtomicReference<>();
        UncheckedCloseable hook = budget.registerTaskFailureHook(hookFailure::set);
        try {
            budget.initializeLimits(50, 50);
            assertThat(hookFailure.get()).isInstanceOf(ExceededMemoryLimitException.class);
        }
        finally {
            hook.close();
            budget.free(TASK_1, "op", 100);
        }
    }

    @Test
    void testSetBudgetIf()
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 800, 800, SPILL_AT_BUDGET);

        assertThat(budget.setBudgetIf(700, 300, ROUTINE)).isFalse();
        assertThat(budget.budgetBytes()).isEqualTo(800);
        assertThat(budget.setBudgetIf(800, 300, EVACUATION)).isTrue();
        assertThat(budget.budgetBytes()).isEqualTo(300);
    }

    @Test
    void testLiftPauseWakesWaitersAndRespectsGuards()
            throws Exception
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 500, 500, SPILL_AT_BUDGET);
        assertThat(budget.tryReserve(TASK_1, "op", 120)).isTrue();
        AtomicLong reclaimable = new AtomicLong(120);
        OwnerHandle reg = budget.registerOwner(new TestOwner(reclaimable), (_, _) -> {});

        // Non-zero budget does not lift.
        assertThat(budget.liftPause()).isZero();

        budget.setBudget(0, EVACUATION);
        ListenableFuture<Void> gate = budget.whenAllowedToGrow();
        ListenableFuture<Void> parked = budget.reserveOrWait(TASK_1, "probe", 30);
        assertThat(gate.isDone()).isFalse();
        assertThat(parked.isDone()).isFalse();

        // Outstanding reclaim blocks lift even if owner reports 0 reclaimable mid-spill.
        reclaimable.set(0);
        assertThat(budget.liftPause()).isZero();

        // Round ends with reclaimable > 0 still blocks lift.
        reg.reclaimFinished(0);
        reclaimable.set(50);
        assertThat(budget.liftPause()).isZero();

        // Round ended with nothing reclaimable lifts atomically to usedBytes (150) and wakes waiters.
        reclaimable.set(0);
        assertThat(budget.liftPause()).isEqualTo(150);
        assertThat(budget.budgetBytes()).isEqualTo(150);
        assertThat(gate.isDone()).isTrue();
        assertThat(parked.get()).isNull();

        // A paused query that holds nothing lifts to the smallest budget.
        budget.free(TASK_1, "op", 120);
        budget.free(TASK_1, "probe", 30);
        budget.setBudget(0, EVACUATION);
        assertThat(budget.liftPause()).isEqualTo(1);
        reg.close();

        // If a stock sibling pushes used > hardCap while paused at 0, liftPause clamps to hardCap and fails via exhaustion.
        TaskId stockSibling = new TaskId(new StageId(QUERY_1, 1), 0, 0);
        budget.setBudget(0, EVACUATION);
        pool.reserve(stockSibling, "stock", 600);
        AtomicReference<Throwable> hookFailure = new AtomicReference<>();
        try (UncheckedCloseable _ = budget.registerTaskFailureHook(hookFailure::set)) {
            assertThat(budget.liftPause()).isEqualTo(500);
            assertThat(budget.budgetBytes()).isEqualTo(500);
            assertThat(hookFailure.get()).isInstanceOf(ExceededMemoryLimitException.class);
        }
        finally {
            pool.free(stockSibling, "stock", 600);
        }
    }

    @Test
    void testBeginSpillKeepsOverCapWaitersParkedAndEndsRoundOnClose()
            throws Exception
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 100, 100, SPILL_AT_BUDGET);
        assertThat(budget.tryReserve(TASK_1, "sort", 80)).isTrue();

        // Active self-spill marks reclaim outstanding even with 0 registered/reclaimable owners,
        // so an over-cap peer parks and wakes once the spill frees memory.
        UncheckedCloseable spill = budget.beginSpill();
        assertThat(budget.hasOutstandingReclaim()).isTrue();
        ListenableFuture<Void> parked = budget.reserveOrWait(TASK_1, "scan", 50);
        assertThat(parked.isDone()).isFalse();

        budget.free(TASK_1, "sort", 80);
        assertThat(parked.get()).isNull();
        spill.close();
        spill.close(); // idempotent
        assertThat(budget.hasOutstandingReclaim()).isFalse();

        // If a self-spill closes without freeing enough and a peer owner has reclaimable bytes, signal that peer.
        assertThat(budget.tryReserve(TASK_1, "sort2", 40)).isTrue();
        AtomicLong peerReclaimable = new AtomicLong(40);
        List<Long> peerTargets = new ArrayList<>();
        OwnerHandle peerReg = budget.registerOwner(new TestOwner(peerReclaimable), (target, _) -> peerTargets.add(target));
        UncheckedCloseable shortSpill = budget.beginSpill();
        peerReclaimable.set(0);
        ListenableFuture<Void> peerParked = budget.reserveOrWait(TASK_1, "scan2", 30);
        assertThat(peerParked.isDone()).isFalse();
        peerReclaimable.set(40);
        shortSpill.close();
        assertThat(peerTargets).containsExactly(20L);
        budget.free(TASK_1, "sort2", 40);
        peerReclaimable.set(0);
        peerReg.reclaimFinished(40);
        assertThat(peerParked.get()).isNull();
        peerReg.close();

        // If a self-spill closes still above hardCap with nothing reclaimable, exhaustion fails waiters and hooks.
        AtomicReference<Throwable> hookFailure = new AtomicReference<>();
        try (UncheckedCloseable _ = budget.registerTaskFailureHook(hookFailure::set)) {
            UncheckedCloseable emptySpill = budget.beginSpill();
            ListenableFuture<Void> doomed = budget.reserveOrWait(TASK_1, "scan3", 50);
            assertThat(doomed.isDone()).isFalse();
            emptySpill.close();
            assertThat(budget.hasOutstandingReclaim()).isFalse();
            assertThatThrownBy(doomed::get)
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(ExceededMemoryLimitException.class);
            assertThat(hookFailure.get()).isInstanceOf(ExceededMemoryLimitException.class);
        }

        // Closing beginSpill() inside an active budget-signaled reclaim round must NOT end the round early.
        MemoryPool pool2 = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget reclaimBudget = new DynamicQueryBudget(QUERY_1, pool2, 100, 100, SPILL_AT_BUDGET);
        assertThat(reclaimBudget.tryReserve(TASK_1, "sort", 80)).isTrue();
        AtomicLong ownerReclaimable = new AtomicLong(80);
        OwnerHandle ownerReg = reclaimBudget.registerOwner(new TestOwner(ownerReclaimable), (_, _) -> {});
        ListenableFuture<Void> waiting = reclaimBudget.reserveOrWait(TASK_1, "scan", 50);
        assertThat(waiting.isDone()).isFalse();
        ownerReclaimable.set(0);
        try (UncheckedCloseable _ = reclaimBudget.beginSpill()) {
            assertThat(reclaimBudget.hasOutstandingReclaim()).isTrue();
        }
        assertThat(reclaimBudget.hasOutstandingReclaim()).isTrue();
        assertThat(waiting.isDone()).isFalse();
        ownerReg.reclaimFinished(0);
        assertThat(reclaimBudget.hasOutstandingReclaim()).isFalse();
        assertThatThrownBy(waiting::get)
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(ExceededMemoryLimitException.class);
        ownerReg.close();

        // FAIL_AT_BUDGET ignores beginSpill.
        DynamicQueryBudget failBudget = new DynamicQueryBudget(QUERY_1, pool, 100, 100, FAIL_AT_BUDGET);
        try (UncheckedCloseable _ = failBudget.beginSpill()) {
            assertThat(failBudget.hasOutstandingReclaim()).isFalse();
        }
    }

    @Test
    void testZeroProgressRoundsResolvesStalledOwnerWithinAndAboveHardCap()
            throws Exception
    {
        // Case 1: budget < used <= hardCap -> wakes waiters and opens gate after MAX_ZERO_PROGRESS_ROUNDS passes.
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 100, 200, SPILL_AT_BUDGET);
        assertThat(budget.tryReserve(TASK_1, "op", 80)).isTrue();
        AtomicLong reclaimable = new AtomicLong(80);
        List<Long> signals = new ArrayList<>();
        OwnerHandle reg = budget.registerOwner(new TestOwner(reclaimable), (target, _) -> signals.add(target));

        ListenableFuture<Void> parked = budget.reserveOrWait(TASK_1, "scan", 70);
        ListenableFuture<Void> gate = budget.whenAllowedToGrow();
        assertThat(parked.isDone()).isFalse();
        assertThat(gate.isDone()).isFalse();
        assertThat(signals).hasSize(1);

        for (int pass = 1; pass < MAX_ZERO_PROGRESS_ROUNDS; pass++) {
            reg.reclaimFinished(0);
            assertThat(parked.isDone()).isFalse();
            assertThat(gate.isDone()).isFalse();
            assertThat(signals).hasSize(pass + 1);
        }

        // The Nth zero-progress whole-round pass exhausts instead of signaling again.
        reg.reclaimFinished(0);
        assertThat(signals).hasSize(MAX_ZERO_PROGRESS_ROUNDS);
        assertThat(parked.isDone()).isTrue();
        assertThat(parked.get()).isNull();
        assertThat(gate.isDone()).isTrue();
        assertThat(gate.get()).isNull();
        assertThat(budget.reclaimableBytes()).isZero();
        assertThat(budget.isPausedOrOverBudget()).isFalse();
        assertThat(budget.whenAllowedToGrow().isDone()).isTrue();
        reg.close();

        // Case 2: used > hardCap -> fails waiter and invokes task failure hooks after MAX_ZERO_PROGRESS_ROUNDS passes.
        MemoryPool pool2 = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget overCapBudget = new DynamicQueryBudget(QUERY_1, pool2, 100, 100, SPILL_AT_BUDGET);
        assertThat(overCapBudget.tryReserve(TASK_1, "op", 80)).isTrue();
        AtomicLong reclaimable2 = new AtomicLong(80);
        List<Long> signals2 = new ArrayList<>();
        OwnerHandle reg2 = overCapBudget.registerOwner(new TestOwner(reclaimable2), (target, _) -> signals2.add(target));
        AtomicReference<Throwable> hookFailure = new AtomicReference<>();

        try (UncheckedCloseable _ = overCapBudget.registerTaskFailureHook(hookFailure::set)) {
            ListenableFuture<Void> failingWait = overCapBudget.reserveOrWait(TASK_1, "scan", 70);
            assertThat(failingWait.isDone()).isFalse();
            assertThat(signals2).hasSize(1);

            for (int pass = 1; pass < MAX_ZERO_PROGRESS_ROUNDS; pass++) {
                reg2.reclaimFinished(0);
                assertThat(failingWait.isDone()).isFalse();
                assertThat(hookFailure.get()).isNull();
                assertThat(signals2).hasSize(pass + 1);
            }

            reg2.reclaimFinished(0);
            assertThat(signals2).hasSize(MAX_ZERO_PROGRESS_ROUNDS);
            assertThatThrownBy(failingWait::get)
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(ExceededMemoryLimitException.class);
            assertThat(hookFailure.get()).isInstanceOf(ExceededMemoryLimitException.class);
            // Subsequent over-cap reservations fail immediately instead of spinning again.
            assertThatThrownBy(() -> overCapBudget.reserveOrWait(TASK_1, "scan2", 10))
                    .isInstanceOf(ExceededMemoryLimitException.class);
            assertThat(signals2).hasSize(MAX_ZERO_PROGRESS_ROUNDS);
        }
        reg2.close();

        // Case 3: owner claiming bytesFreed > 0 without freeing memory is still caught after MAX_ZERO_PROGRESS_ROUNDS passes.
        MemoryPool pool3 = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget lyingBudget = new DynamicQueryBudget(QUERY_1, pool3, 100, 100, SPILL_AT_BUDGET);
        assertThat(lyingBudget.tryReserve(TASK_1, "op", 80)).isTrue();
        AtomicLong reclaimable3 = new AtomicLong(80);
        List<Long> signals3 = new ArrayList<>();
        OwnerHandle reg3 = lyingBudget.registerOwner(new TestOwner(reclaimable3), (target, _) -> signals3.add(target));

        ListenableFuture<Void> lyingWait = lyingBudget.reserveOrWait(TASK_1, "scan", 70);
        assertThat(signals3).hasSize(1);
        for (int pass = 1; pass <= MAX_ZERO_PROGRESS_ROUNDS; pass++) {
            reg3.reclaimFinished(10);
        }
        assertThat(signals3).hasSize(MAX_ZERO_PROGRESS_ROUNDS);
        assertThatThrownBy(lyingWait::get)
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(ExceededMemoryLimitException.class);
        reg3.close();
    }

    @Test
    void testZeroProgressRoundsDoesNotCutOffSlowlyProgressingOwner()
            throws Exception
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 100, 100, SPILL_AT_BUDGET);
        assertThat(budget.tryReserve(TASK_1, "op", 80)).isTrue();
        AtomicLong reclaimable = new AtomicLong(80);
        List<Long> signals = new ArrayList<>();
        OwnerHandle reg = budget.registerOwner(new TestOwner(reclaimable), (target, _) -> signals.add(target));

        // Push 25 bytes over hardCap: requires 25 rounds at 1 byte/round (> MAX_ZERO_PROGRESS_ROUNDS).
        int steps = MAX_ZERO_PROGRESS_ROUNDS * 3 + 1;
        ListenableFuture<Void> parked = budget.reserveOrWait(TASK_1, "scan", 20 + steps);
        assertThat(parked.isDone()).isFalse();
        assertThat(signals).hasSize(1);

        for (int step = 1; step <= steps; step++) {
            assertThat(parked.isDone()).isFalse();
            budget.free(TASK_1, "op", 1);
            reclaimable.decrementAndGet();
            reg.reclaimFinished(1);
        }

        assertThat(parked.isDone()).isTrue();
        assertThat(parked.get()).isNull();
        assertThat(budget.usedBytes()).isEqualTo(100);
        assertThat(signals).hasSize(steps);
        reg.close();
    }

    @Test
    void testZeroProgressRoundsResetsOnProgressLimitsAndOwners()
            throws Exception
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 100, 200, SPILL_AT_BUDGET);
        assertThat(budget.tryReserve(TASK_1, "op", 80)).isTrue();
        AtomicLong reclaimable = new AtomicLong(80);
        List<Long> signals = new ArrayList<>();
        OwnerHandle reg = budget.registerOwner(new TestOwner(reclaimable), (target, _) -> signals.add(target));

        // Stall at budget 100, used 150.
        ListenableFuture<Void> parked = budget.reserveOrWait(TASK_1, "scan", 70);
        for (int pass = 0; pass < MAX_ZERO_PROGRESS_ROUNDS; pass++) {
            reg.reclaimFinished(0);
        }
        assertThat(parked.get()).isNull();
        assertThat(budget.reclaimableBytes()).isZero();
        int signalsAtStall = signals.size();

        // Empty self-spill and no-op setBudgetIf must NOT reset the stall.
        budget.beginSpill().close();
        assertThat(budget.reclaimableBytes()).isZero();
        assertThat(budget.setBudgetIf(100, 100, ROUTINE)).isTrue();
        assertThat(budget.reclaimableBytes()).isZero();
        assertThat(signals).hasSize(signalsAtStall);

        // Priority escalation resets the stall and signals again.
        assertThat(budget.setBudgetIf(100, 100, EVACUATION)).isTrue();
        assertThat(budget.reclaimableBytes()).isEqualTo(80);
        assertThat(signals).hasSize(signalsAtStall + 1);
        for (int pass = 0; pass < MAX_ZERO_PROGRESS_ROUNDS; pass++) {
            reg.reclaimFinished(0);
        }
        assertThat(budget.reclaimableBytes()).isZero();

        // Budget change resets the stall.
        budget.setBudget(90, ROUTINE);
        assertThat(budget.reclaimableBytes()).isEqualTo(80);
        for (int pass = 0; pass < MAX_ZERO_PROGRESS_ROUNDS; pass++) {
            reg.reclaimFinished(0);
        }
        assertThat(budget.reclaimableBytes()).isZero();

        // free() resets the stall.
        budget.free(TASK_1, "scan", 5);
        assertThat(budget.reclaimableBytes()).isEqualTo(80);

        // Stall again at budget 0, then verify liftPause() lifts cleanly while keeping the stalled
        // owner marked so a controller pass does not immediately re-evacuate it back to zero.
        budget.setBudget(0, EVACUATION);
        ListenableFuture<Void> pausedGate = budget.whenAllowedToGrow();
        assertThat(pausedGate.isDone()).isFalse();
        int beforePauseRounds = signals.size();
        for (int pass = 0; pass < MAX_ZERO_PROGRESS_ROUNDS; pass++) {
            reg.reclaimFinished(0);
        }
        assertThat(signals).hasSize(beforePauseRounds + MAX_ZERO_PROGRESS_ROUNDS - 1);
        assertThat(pausedGate.isDone()).isFalse();
        assertThat(budget.reclaimableBytes()).isZero();
        assertThat(budget.liftPause()).isEqualTo(145);
        assertThat(pausedGate.get()).isNull();
        assertThat(budget.reclaimableBytes()).isZero();

        // initializeLimits change resets the stall.
        budget.initializeLimits(100, 180);
        assertThat(budget.reclaimableBytes()).isEqualTo(80);

        // Stall again and verify registerOwner / unregisterOwner reset the stall.
        for (int pass = 0; pass < MAX_ZERO_PROGRESS_ROUNDS; pass++) {
            reg.reclaimFinished(0);
        }
        assertThat(budget.reclaimableBytes()).isZero();
        OwnerHandle peer = budget.registerOwner(new TestOwner(new AtomicLong(0)), (_, _) -> {});
        assertThat(budget.reclaimableBytes()).isEqualTo(80);
        budget.setBudget(95, ROUTINE);
        for (int pass = 0; pass < MAX_ZERO_PROGRESS_ROUNDS; pass++) {
            reg.reclaimFinished(0);
        }
        assertThat(budget.reclaimableBytes()).isZero();
        peer.close();
        assertThat(budget.reclaimableBytes()).isEqualTo(80);
        reg.close();
    }

    @Test
    void testPerOwnerStallDoesNotHideSecondOwnerTurningReclaimable()
            throws Exception
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 200, 200, SPILL_AT_BUDGET);
        assertThat(budget.tryReserve(TASK_1, "buggy", 30)).isTrue();
        assertThat(budget.tryReserve(TASK_1, "healthy", 120)).isTrue();

        AtomicLong buggyReclaimable = new AtomicLong(30);
        AtomicLong healthyReclaimable = new AtomicLong(0);
        List<Long> buggySignals = new ArrayList<>();
        List<Long> healthySignals = new ArrayList<>();
        OwnerHandle buggyReg = budget.registerOwner(new TestOwner(buggyReclaimable), (target, _) -> buggySignals.add(target));
        OwnerHandle healthyReg = budget.registerOwner(new TestOwner(healthyReclaimable), (target, _) -> healthySignals.add(target));

        // Shrink budget to 100 while healthy owner reports 0 (in use); buggy owner stalls across MAX_ZERO_PROGRESS_ROUNDS passes.
        budget.setBudget(100, ROUTINE);
        ListenableFuture<Void> gate = budget.whenAllowedToGrow();
        assertThat(gate.isDone()).isFalse();
        assertThat(buggySignals).hasSize(1);
        assertThat(healthySignals).isEmpty();
        for (int pass = 0; pass < MAX_ZERO_PROGRESS_ROUNDS; pass++) {
            buggyReg.reclaimFinished(0);
        }
        assertThat(gate.get()).isNull();
        assertThat(buggySignals).hasSize(MAX_ZERO_PROGRESS_ROUNDS);
        assertThat(healthySignals).isEmpty();
        assertThat(budget.reclaimableBytes()).isZero();

        // Healthy owner later turns reclaimable: must be visible, signalled, and keep over-cap reserve waiting instead of failing.
        healthyReclaimable.set(120);
        assertThat(budget.reclaimableBytes()).isEqualTo(120);

        ListenableFuture<Void> overCapWait = budget.reserveOrWait(TASK_1, "scan", 70);
        assertThat(overCapWait.isDone()).isFalse();
        assertThat(buggySignals).hasSize(MAX_ZERO_PROGRESS_ROUNDS);
        assertThat(healthySignals).containsExactly(120L);

        // Healthy owner frees its 120 bytes (used 220 -> 100 <= budget 100) -> overCapWait resolves cleanly.
        budget.free(TASK_1, "healthy", 120);
        healthyReclaimable.set(0);
        healthyReg.reclaimFinished(120);
        assertThat(overCapWait.get()).isNull();

        healthyReg.close();
        buggyReg.close();
    }

    @Test
    void testConcurrentReserveCreditsInFlightReclaimAndPreservesPriorityEscalation()
            throws Exception
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(1000));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 100, 100, SPILL_AT_BUDGET);
        assertThat(budget.tryReserve(TASK_1, "large", 60)).isTrue();
        assertThat(budget.tryReserve(TASK_1, "small", 30)).isTrue();

        AtomicLong largeReclaimable = new AtomicLong(60);
        AtomicLong smallReclaimable = new AtomicLong(30);
        List<String> signals = new ArrayList<>();
        try (OwnerHandle largeReg = budget.registerOwner(new TestOwner(largeReclaimable), (target, priority) -> signals.add("large:" + target + ":" + priority));
                OwnerHandle smallReg = budget.registerOwner(new TestOwner(smallReclaimable), (target, priority) -> signals.add("small:" + target + ":" + priority))) {
            // First over-budget reserve wakes only the largest owner; concurrent reserve and late registration stay covered.
            ListenableFuture<Void> wait1 = budget.reserveOrWait(TASK_1, "scan1", 20);
            ListenableFuture<Void> wait2 = budget.reserveOrWait(TASK_1, "scan2", 20);
            try (OwnerHandle tinyReg = budget.registerOwner(new TestOwner(new AtomicLong(5)), (target, priority) -> signals.add("tiny:" + target + ":" + priority))) {
                assertThat(signals).containsExactly("large:10:ROUTINE");

                // Excess beyond large's 60 bytes spills over to small in parallel.
                ListenableFuture<Void> wait3 = budget.reserveOrWait(TASK_1, "scan3", 50);
                assertThat(signals).containsExactly("large:10:ROUTINE", "small:20:ROUTINE");

                // Priority escalation still re-signals owners already reclaiming at ROUTINE.
                budget.setBudget(0, EVACUATION);
                assertThat(signals).containsExactly("large:10:ROUTINE", "small:20:ROUTINE", "large:60:EVACUATION", "small:30:EVACUATION", "tiny:5:EVACUATION");

                largeReclaimable.set(0);
                smallReclaimable.set(0);
                budget.free(TASK_1, "large", 60);
                budget.free(TASK_1, "small", 30);
                largeReg.reclaimFinished(60);
                smallReg.reclaimFinished(30);
                budget.setBudget(100, ROUTINE);
                assertThat(wait1.get()).isNull();
                assertThat(wait2.get()).isNull();
                assertThat(wait3.get()).isNull();
            }
        }
    }

    @Test
    void testTrimBeforeSpillAndInFlightReclaimComposition()
            throws Exception
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(10_000));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 1000, 1000, SPILL_AT_BUDGET);

        // Peer lease holds 200 bytes of idle slack (leased=300, used=100); two spillable owners hold 700.
        TestLease peer = new TestLease("peer");
        TestLease caller = new TestLease("caller");
        List<String> signals = new ArrayList<>();
        AtomicLong largeReclaimable = new AtomicLong(400);
        AtomicLong smallReclaimable = new AtomicLong(300);
        try (UncheckedCloseable _ = budget.registerLease(peer);
                UncheckedCloseable _ = budget.registerLease(caller);
                OwnerHandle largeReg = budget.registerOwner(new TestOwner(largeReclaimable), (t, p) -> signals.add("large:" + t + ":" + p));
                OwnerHandle smallReg = budget.registerOwner(new TestOwner(smallReclaimable), (t, p) -> signals.add("small:" + t + ":" + p))) {
            assertThat(budget.tryReserve(TASK_1, "owners", 700)).isTrue();
            peer.setLeasedAndUsed(300, 100);
            assertThat(pool.tryReserve(TASK_1, 300)).isTrue();
            assertThat(budget.usedBytes()).isEqualTo(1000);

            // Case 1 (pure trim): overshoot 150 <= peer slack 200 -> bumps TrimSignal, grants exactNeed (0 cushion),
            // dispatches ZERO disk signals, and suppresses immediate signal on late-registering owner.
            int epochBefore = budget.trimSignal().epochOpaque();
            LeaseGrant pureTrim = budget.reserveLease(caller, TASK_1, 150, 256);
            assertThat(pureTrim.grantedBytes()).isEqualTo(150);
            assertThat(pureTrim.blocked().isDone()).isFalse();
            assertThat(budget.trimSignal().epochOpaque()).isGreaterThan(epochBefore);
            try (OwnerHandle lateReg = budget.registerOwner(new TestOwner(new AtomicLong(50)), (t, p) -> signals.add("late:" + t + ":" + p))) {
                assertThat(signals).isEmpty();
            }

            // Peer trims its 200 slack -> used drops to 950 <= 1000 -> caller wakes with zero disk spills.
            peer.setLeasedAndUsed(100, 100);
            budget.freeLease(peer, TASK_1, 200);
            assertThat(pureTrim.blocked().get()).isNull();
            assertThat(signals).isEmpty();
            budget.freeLease(caller, TASK_1, 150);

            // Case 1b (pure-trim fallback to spill): peer consumes its own slack and calls onTrimObserved ->
            // pendingTrimLeases drains and falls through to signaling large for the uncovered 150.
            peer.setLeasedAndUsed(300, 100);
            assertThat(pool.tryReserve(TASK_1, 200)).isTrue();
            LeaseGrant fallback = budget.reserveLease(caller, TASK_1, 150, 0);
            assertThat(fallback.blocked().isDone()).isFalse();
            assertThat(signals).isEmpty();
            peer.setLeasedAndUsed(300, 300);
            budget.onTrimObserved(peer);
            assertThat(fallback.blocked().isDone()).isFalse();
            assertThat(signals).containsExactly("large:150:ROUTINE");
            largeReclaimable.set(250);
            budget.free(TASK_1, "owners", 150);
            largeReg.reclaimFinished(150);
            assertThat(fallback.blocked().get()).isNull();
            budget.freeLease(caller, TASK_1, 150);
            assertThat(budget.tryReserve(TASK_1, "owners", 150)).isTrue();
            largeReclaimable.set(400);
            signals.clear();
            peer.setLeasedAndUsed(100, 100);
            budget.freeLease(peer, TASK_1, 200);

            // Case 2 (combined trim + spill + in-flight reclaim credit + priority escalation):
            // Re-establish peer slack=100 at used=1000; overshoot 350 -> credits 100 pending trim and signals large for 250 only.
            peer.setLeasedAndUsed(200, 100);
            assertThat(pool.tryReserve(TASK_1, 200)).isTrue();
            LeaseGrant combined = budget.reserveLease(caller, TASK_1, 350, 256);
            assertThat(combined.grantedBytes()).isEqualTo(350);
            assertThat(combined.blocked().isDone()).isFalse();
            assertThat(signals).containsExactly("large:250:ROUTINE");

            // Concurrent +100 overshoot stays covered by 100 pending trim + 400 in-flight large -> small not signaled.
            ListenableFuture<Void> concurrent = budget.reserveOrWait(TASK_1, "concurrent", 100);
            assertThat(concurrent.isDone()).isFalse();
            assertThat(signals).containsExactly("large:250:ROUTINE");

            // Priority escalation still re-signals active in-flight owner at EVACUATION.
            budget.setBudget(0, EVACUATION);
            assertThat(signals).containsExactly("large:250:ROUTINE", "large:400:EVACUATION", "small:300:EVACUATION");

            peer.setLeasedAndUsed(100, 100);
            budget.freeLease(peer, TASK_1, 100);
            largeReclaimable.set(0);
            smallReclaimable.set(0);
            budget.free(TASK_1, "owners", 700);
            largeReg.reclaimFinished(400);
            smallReg.reclaimFinished(300);
            budget.setBudget(1000, ROUTINE);
            assertThat(combined.blocked().get()).isNull();
            assertThat(concurrent.get()).isNull();
            budget.freeLease(caller, TASK_1, 350);
            budget.free(TASK_1, "concurrent", 100);
            budget.closeLease(peer, TASK_1, 100);
        }
    }

    enum TrimDrainPath
    {
        FREE_LEASE_ON_PARK,
        ON_TRIM_OBSERVED_CONSUMED_SLACK,
        CLOSE_LEASE_ON_ABORT_UNWIND,
        UNREGISTER_ON_EXCEPTION_UNWIND,
        PEER_TRY_RESERVE_PAST_OWN_LEASE,
        PEER_RESERVE_PAST_OWN_LEASE,
    }

    @ParameterizedTest
    @EnumSource(TrimDrainPath.class)
    void testPendingTrimLeasesDrainsCleanlyOnEveryExitPath(TrimDrainPath path)
            throws Exception
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(10_000));
        AtomicLong poolPeak = trackQueryPeak(pool);
        // FAIL_AT_BUDGET isolates cooperative trim drain & failure without spill fallback.
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 1000, 1000, FAIL_AT_BUDGET);
        TestLease peer = new TestLease("peer");
        TestLease waiter = new TestLease("waiter");
        AtomicReference<Throwable> hookFailure = new AtomicReference<>();

        UncheckedCloseable peerReg = budget.registerLease(peer);
        UncheckedCloseable waiterReg = budget.registerLease(waiter);
        try (UncheckedCloseable _ = budget.registerTaskFailureHook(hookFailure::set)) {
            assertThat(pool.tryReserve(TASK_1, 600)).isTrue();
            peer.setLeasedAndUsed(300, 100);
            assertThat(pool.tryReserve(TASK_1, 300)).isTrue(); // used = 900, peer slack = 200

            // Waiter requests 150 -> total 1050 > 1000, but 1050 - 200 = 850 <= 1000 -> parks on peer trim.
            LeaseGrant grant = budget.reserveLease(waiter, TASK_1, 150, 128);
            assertThat(grant.grantedBytes()).isEqualTo(150);
            assertThat(grant.blocked().isDone()).isFalse();
            // Pin pending-trim gates while peer slack is being trimmed (setBudget passes allowExhaustion = true).
            budget.setBudget(1000, ROUTINE);
            assertThat(grant.blocked().isDone()).isFalse();
            assertThat(budget.isPausedOrOverBudget()).isTrue();
            ListenableFuture<Void> growth = budget.whenAllowedToGrow();
            assertThat(growth.isDone()).isFalse();

            switch (path) {
                case FREE_LEASE_ON_PARK -> {
                    peer.setLeasedAndUsed(100, 100);
                    budget.freeLease(peer, TASK_1, 200);
                    assertThat(grant.blocked().get()).isNull();
                    assertThat(growth.isDone()).isTrue();
                    assertThat(budget.isPausedOrOverBudget()).isFalse();
                    assertThat(hookFailure.get()).isNull();
                    budget.closeLease(peer, TASK_1, 100);
                }
                case ON_TRIM_OBSERVED_CONSUMED_SLACK -> {
                    // Peer consumed its own slack before checkpoint and reports 0 bytes to free.
                    peer.setLeasedAndUsed(300, 300);
                    budget.onTrimObserved(peer);
                    assertThat(grant.blocked().isDone()).isTrue();
                    assertThatThrownBy(grant.blocked()::get)
                            .isInstanceOf(ExecutionException.class)
                            .hasCauseInstanceOf(ExceededMemoryLimitException.class);
                    assertThat(hookFailure.get()).isInstanceOf(ExceededMemoryLimitException.class);
                    budget.closeLease(peer, TASK_1, 300);
                }
                case CLOSE_LEASE_ON_ABORT_UNWIND -> {
                    // Peer aborts/cancels and closes its entire lease, freeing its 300 bytes -> waiter wakes.
                    peer.setLeasedAndUsed(0, 0);
                    budget.closeLease(peer, TASK_1, 300);
                    assertThat(grant.blocked().get()).isNull();
                    assertThat(hookFailure.get()).isNull();
                }
                case UNREGISTER_ON_EXCEPTION_UNWIND -> {
                    // Registration handle closes on unwind without releasing bytes -> drains pendingTrimLeases and fails waiter.
                    peerReg.close();
                    assertThat(grant.blocked().isDone()).isTrue();
                    assertThatThrownBy(grant.blocked()::get)
                            .isInstanceOf(ExecutionException.class)
                            .hasCauseInstanceOf(ExceededMemoryLimitException.class);
                    assertThat(hookFailure.get()).isInstanceOf(ExceededMemoryLimitException.class);
                    pool.free(TASK_1, 300);
                }
                case PEER_TRY_RESERVE_PAST_OWN_LEASE -> {
                    // Peer consumes its slack and calls tryReserveLease -> removes itself, never deadlocks, fails waiter.
                    peer.setLeasedAndUsed(300, 300);
                    assertThat(budget.tryReserveLease(peer, TASK_1, 10, 64)).isNull();
                    assertThat(grant.blocked().isDone()).isTrue();
                    assertThatThrownBy(grant.blocked()::get)
                            .isInstanceOf(ExecutionException.class)
                            .hasCauseInstanceOf(ExceededMemoryLimitException.class);
                    assertThat(hookFailure.get()).isInstanceOf(ExceededMemoryLimitException.class);
                    budget.closeLease(peer, TASK_1, 300);
                }
                case PEER_RESERVE_PAST_OWN_LEASE -> {
                    // Peer consumes its slack and calls reserveLease -> removes itself, fails waiter, and throws without charging.
                    peer.setLeasedAndUsed(300, 300);
                    assertThatThrownBy(() -> budget.reserveLease(peer, TASK_1, 10, 64))
                            .isInstanceOf(ExceededMemoryLimitException.class);
                    assertThat(grant.blocked().isDone()).isTrue();
                    assertThatThrownBy(grant.blocked()::get)
                            .isInstanceOf(ExecutionException.class)
                            .hasCauseInstanceOf(ExceededMemoryLimitException.class);
                    assertThat(hookFailure.get()).isInstanceOf(ExceededMemoryLimitException.class);
                    budget.closeLease(peer, TASK_1, 300);
                }
            }
            budget.closeLease(waiter, TASK_1, 150);
            pool.free(TASK_1, 600);
            assertThat(poolPeak.get()).isLessThanOrEqualTo(1000);
            assertThat(pool.getReservedBytes()).isZero();
        }
        finally {
            peerReg.close();
            waiterReg.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCrossTaskTrimFlushesDeferredChargeToWaiterTask(boolean poolContended)
            throws Exception
    {
        try (DeferredTrimFixture f = new DeferredTrimFixture(poolContended ? 1000 : 10_000)) {
            if (poolContended) {
                assertThat(f.pool.reserve(PEER_TASK, "peerQuery", 200).isDone()).isTrue();
            }
            assertThat(f.pool.reserve(TASK_1, 600).isDone()).isTrue();
            f.peer.setLeasedAndUsed(300, 100);
            assertThat(f.pool.reserve(TASK_2, 300).isDone()).isEqualTo(!poolContended);

            LeaseGrant grant = f.budget.reserveLease(f.waiter, TASK_1, 150, 128);
            assertThat(grant.grantedBytes()).isEqualTo(150);
            assertThat(grant.blocked().isDone()).isFalse();
            assertThat(f.pool.getQueryMemoryReservation(QUERY_1)).isEqualTo(900);
            assertThat(f.budget.poolUsedBytes()).isEqualTo(900);
            assertThat(f.budget.usedBytes()).isEqualTo(1050);

            // A refused growth leaves the peer's slack in place, so the waiter still counts on it.
            assertThat(f.budget.tryReserveLease(f.peer, TASK_2, 300, 0)).isNull();
            assertThat(grant.blocked().isDone()).isFalse();

            // Peer trims 200 on TASK_2; deferred 150 flushes onto waiter's TASK_1.
            f.peer.setLeasedAndUsed(100, 100);
            f.budget.freeLease(f.peer, TASK_2, 200);
            assertThat(f.pool.getQueryMemoryReservation(QUERY_1)).isEqualTo(850);
            assertThat(f.pool.getTaskMemoryReservations().get(TASK_1)).isEqualTo(750);
            assertThat(f.budget.poolUsedBytes()).isEqualTo(850);
            assertThat(f.budget.usedBytes()).isEqualTo(850);
            if (poolContended) {
                assertThat(grant.blocked().isDone()).isFalse();
                f.pool.free(PEER_TASK, "peerQuery", 100);
            }
            assertThat(grant.blocked().isDone()).isTrue();
            assertThat(grant.blocked().get()).isNull();
            assertThat(f.poolPeak.get()).isLessThanOrEqualTo(1000);

            f.budget.closeLease(f.peer, TASK_2, 100);
            f.budget.closeLease(f.waiter, TASK_1, 150);
            f.budget.free(TASK_1, 600);
            if (poolContended) {
                f.pool.free(PEER_TASK, "peerQuery", 100);
            }
        }
    }

    @Test
    void testSameTaskTaggedNettingChainsPoolWait()
            throws Exception
    {
        // Netting deducts a free from held deferred bytes on the same task instead of freeing from the pool.
        try (DeferredTrimFixture f = new DeferredTrimFixture(1000)) {
            assertThat(f.pool.reserve(PEER_TASK, "peerQuery", 200).isDone()).isTrue();
            assertThat(f.pool.reserve(TASK_1, 600).isDone()).isTrue();
            f.peer.setLeasedAndUsed(300, 100);
            assertThat(f.pool.reserve(TASK_1, 300).isDone()).isFalse(); // total pool = 1100 > 1000

            ListenableFuture<Void> wait = f.budget.reserveOrWait(TASK_1, "op", 150);
            assertThat(wait.isDone()).isFalse();
            assertThat(f.poolPeak.get()).isEqualTo(900);

            // Partial tagged free nets 30 of 150 deferred; remaining 120 still exceeds cap (900 + 120 > 1000) and stays deferred.
            f.budget.free(TASK_1, "op", 30);
            assertThat(f.budget.poolUsedBytes()).isEqualTo(900);
            assertThat(f.budget.usedBytes()).isEqualTo(1020);
            assertThat(wait.isDone()).isFalse();

            // Remaining tagged free nets 120; pool is still overcommitted (1100 > 1000), so waiter chains behind pool wait.
            f.budget.free(TASK_1, "op", 120);
            assertThat(f.budget.poolUsedBytes()).isEqualTo(900);
            assertThat(f.budget.usedBytes()).isEqualTo(900);
            assertThat(wait.isDone()).isFalse();

            f.pool.free(PEER_TASK, "peerQuery", 200);
            assertThat(wait.isDone()).isTrue();
            assertThat(wait.get()).isNull();
            assertThat(f.poolPeak.get()).isLessThanOrEqualTo(1000);

            f.budget.closeLease(f.peer, TASK_1, 300);
            f.budget.free(TASK_1, 600);
        }
    }

    @Test
    void testClosingDeferredLeaseWithoutTaskPoolBytesAvoidsUnderflow()
    {
        try (DeferredTrimFixture f = new DeferredTrimFixture(10_000)) {
            assertThat(f.budget.tryReserve(TASK_2, "bg", 600)).isTrue();
            f.peer.setLeasedAndUsed(300, 100);
            assertThat(f.pool.tryReserve(TASK_2, 300)).isTrue();

            LeaseGrant grant = f.budget.reserveLease(f.waiter, TASK_1, 150, 0);
            assertThat(grant.blocked().isDone()).isFalse();
            assertThat(f.pool.getQueryMemoryReservation(QUERY_1)).isEqualTo(900);

            // Closing the waiter's lease while deferred nets its 150 without touching TASK_1's zero pool bytes.
            f.budget.closeLease(f.waiter, TASK_1, 150);
            assertThat(f.pool.getQueryMemoryReservation(QUERY_1)).isEqualTo(900);
            assertThat(f.budget.usedBytes()).isEqualTo(900);
            f.budget.closeLease(f.peer, TASK_2, 300);
            f.budget.free(TASK_2, "bg", 600);
        }
    }

    @Test
    void testClosingMemoryContextNetsDeferredReserve()
    {
        try (DeferredTrimFixture f = new DeferredTrimFixture(10_000)) {
            assertThat(f.budget.tryReserve(TASK_2, "bg", 600)).isTrue();
            f.peer.setLeasedAndUsed(300, 100);
            assertThat(f.pool.tryReserve(TASK_2, 300)).isTrue();

            AggregatedMemoryContext taskMemory = newTaskMemoryContext(f.budget, TASK_1);
            assertThat(taskMemory.newLocalMemoryContext("op").setBytes(150).isDone()).isFalse();
            assertThat(f.budget.usedBytes()).isEqualTo(1050);

            taskMemory.close();
            assertThat(f.budget.usedBytes()).isEqualTo(900);
            assertThat(f.budget.poolUsedBytes()).isEqualTo(900);
            f.budget.closeLease(f.peer, TASK_2, 300);
            f.budget.free(TASK_2, "bg", 600);
        }
    }

    @Test
    void testClosingSiblingContextsNetsAllDeferredReserves()
    {
        try (DeferredTrimFixture f = new DeferredTrimFixture(10_000)) {
            assertThat(f.budget.tryReserve(TASK_2, "bg", 600)).isTrue();
            f.peer.setLeasedAndUsed(300, 100);
            assertThat(f.pool.tryReserve(TASK_2, 300)).isTrue();

            AggregatedMemoryContext taskMemory = newTaskMemoryContext(f.budget, TASK_1);
            LocalMemoryContext first = taskMemory.newLocalMemoryContext("first");
            AggregatedMemoryContext second = taskMemory.newAggregatedMemoryContext();
            assertThat(first.setBytes(150).isDone()).isFalse();
            assertThat(second.newLocalMemoryContext("second").setBytes(150).isDone()).isFalse();
            assertThat(f.budget.usedBytes()).isEqualTo(1200);
            assertThat(f.budget.poolUsedBytes()).isEqualTo(900);

            // The aggregate frees under the close tag, which nets the first context's older entry
            second.close();
            assertThat(f.budget.usedBytes()).isEqualTo(1050);
            assertThat(f.budget.poolUsedBytes()).isEqualTo(900);

            // The first context nets the entry the aggregate left, because its task holds no pool bytes
            first.close();
            assertThat(f.budget.usedBytes()).isEqualTo(900);
            assertThat(f.budget.poolUsedBytes()).isEqualTo(900);

            taskMemory.close();
            f.budget.closeLease(f.peer, TASK_2, 300);
            f.budget.free(TASK_2, "bg", 600);
        }
    }

    @Test
    void testReservePastHardCapWaitsForTrimInProgress()
            throws Exception
    {
        try (DeferredTrimFixture f = new DeferredTrimFixture(10_000)) {
            assertThat(f.budget.tryReserve(TASK_1, "bg", 600)).isTrue();
            f.peer.setLeasedAndUsed(300, 100);
            assertThat(f.pool.tryReserve(TASK_2, 300)).isTrue();
            f.budget.setBudget(500, EVACUATION);

            // The peer hides its slack before it returns the bytes; a reservation in between must wait for them.
            f.peer.setLeasedAndUsed(100, 100);
            LeaseGrant grant = f.budget.reserveLease(f.waiter, TASK_1, 150, 0);
            assertThat(grant.blocked().isDone()).isFalse();

            f.budget.freeLease(f.peer, TASK_2, 200);
            assertThat(grant.blocked().get()).isNull();
            assertThat(f.budget.poolUsedBytes()).isEqualTo(850);

            f.budget.closeLease(f.waiter, TASK_1, 150);
            f.budget.closeLease(f.peer, TASK_2, 100);
            f.budget.free(TASK_1, "bg", 600);
        }
    }

    @Test
    void testCrossTaskHardCapExhaustionBlocksLiftPauseUntilPeerCloseFlushes()
    {
        try (DeferredTrimFixture f = new DeferredTrimFixture(10_000)) {
            assertThat(f.budget.tryReserve(TASK_1, "bg", 600)).isTrue();
            f.peer.setLeasedAndUsed(300, 100);
            assertThat(f.pool.tryReserve(TASK_2, 300)).isTrue();

            LeaseGrant grant = f.budget.reserveLease(f.waiter, TASK_1, 150, 0);
            assertThat(grant.blocked().isDone()).isFalse();

            f.peer.setLeasedAndUsed(300, 300);
            f.budget.onTrimObserved(f.peer);
            assertThat(grant.blocked().isDone()).isTrue();
            assertThatThrownBy(grant.blocked()::get)
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(ExceededMemoryLimitException.class)
                    .hasMessageContaining("Allocated: 900B, Delta: 150B");

            // While the failed waiter's entry is still deferred (with no pending trims), liftPause stays blocked.
            f.budget.setBudget(0, EVACUATION);
            assertThat(f.budget.liftPause()).isZero();

            // Peer's close frees room and flushes the failed waiter's 150 onto TASK_1 under cap, unblocking liftPause.
            f.budget.closeLease(f.peer, TASK_2, 300);
            assertThat(f.pool.getQueryMemoryReservation(QUERY_1)).isEqualTo(750);
            assertThat(f.pool.getTaskMemoryReservations().get(TASK_1)).isEqualTo(750);
            assertThat(f.budget.liftPause()).isEqualTo(750);
            assertThat(f.poolPeak.get()).isLessThanOrEqualTo(1000);

            f.budget.closeLease(f.waiter, TASK_1, 150);
            f.budget.free(TASK_1, "bg", 600);
        }
    }

    private static AtomicLong trackQueryPeak(MemoryPool pool)
    {
        AtomicLong peak = new AtomicLong();
        pool.addListener(MemoryPoolListener.onMemoryReserved(reserved -> peak.accumulateAndGet(reserved.getQueryMemoryReservation(QUERY_1), Math::max)));
        return peak;
    }

    private static AggregatedMemoryContext newTaskMemoryContext(DynamicQueryBudget budget, TaskId taskId)
    {
        return newRootAggregatedMemoryContext(
                new MemoryReservationHandler()
                {
                    @Override
                    public ListenableFuture<Void> reserveMemory(String allocationTag, long delta)
                    {
                        return budget.reserveOrWait(taskId, allocationTag, delta);
                    }

                    @Override
                    public boolean tryReserveMemory(String allocationTag, long delta)
                    {
                        return budget.tryReserve(taskId, allocationTag, delta);
                    }
                },
                0);
    }

    private static final class DeferredTrimFixture
            implements AutoCloseable
    {
        final MemoryPool pool;
        final AtomicLong poolPeak;
        final DynamicQueryBudget budget;
        final TestLease peer = new TestLease("peer");
        final TestLease waiter = new TestLease("waiter");
        private final UncheckedCloseable peerReg;
        private final UncheckedCloseable waiterReg;

        DeferredTrimFixture(long poolBytes)
        {
            this.pool = new MemoryPool(DataSize.ofBytes(poolBytes));
            this.poolPeak = trackQueryPeak(pool);
            this.budget = new DynamicQueryBudget(QUERY_1, pool, 1000, 1000, FAIL_AT_BUDGET);
            this.peerReg = budget.registerLease(peer);
            this.waiterReg = budget.registerLease(waiter);
        }

        @Override
        public void close()
        {
            peerReg.close();
            waiterReg.close();
            assertThat(pool.getReservedBytes()).isZero();
        }
    }

    @Test
    void testHeadroomScaledCushionFallbackAndZeroOverBudgetCushion()
            throws Exception
    {
        long cap = 64L * 1024 * 1024;
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(cap));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, cap, cap, SPILL_AT_BUDGET);
        TestLease lease = new TestLease("scan");
        TestLease peer = new TestLease("peer");
        try (UncheckedCloseable _ = budget.registerLease(lease);
                UncheckedCloseable _ = budget.registerLease(peer)) {
            // Ample headroom: grants exactNeed + MAX_LEASE_BYTES cushion.
            LeaseGrant ample = budget.reserveLease(lease, TASK_1, 16 * 1024, DynamicQueryBudget.MAX_LEASE_BYTES);
            assertThat(ample.blocked().isDone()).isTrue();
            assertThat(ample.grantedBytes()).isEqualTo(16 * 1024 + DynamicQueryBudget.MAX_LEASE_BYTES);
            lease.setLeasedAndUsed(ample.grantedBytes(), 16 * 1024);

            // Tight headroom (< 256 KiB with 4 active-driver floor): safeCushion drops to 0 without bumping TrimSignal on a succeeding under-limit grant.
            peer.setLeasedAndUsed(256 * 1024, 64 * 1024);
            assertThat(pool.tryReserve(TASK_1, 256 * 1024)).isTrue();
            long fill = cap - budget.usedBytes() - (128 * 1024);
            assertThat(budget.tryReserve(TASK_1, "bg", fill)).isTrue();
            int epochBefore = budget.trimSignal().epochOpaque();
            LeaseGrant tight = budget.tryReserveLease(lease, TASK_1, 32 * 1024, DynamicQueryBudget.MAX_LEASE_BYTES);
            assertThat(tight).isNotNull();
            assertThat(tight.grantedBytes()).isEqualTo(32 * 1024);
            assertThat(budget.trimSignal().epochOpaque()).isEqualTo(epochBefore);

            // tryReserveLease falls back to exactNeed when pool cannot cover cushion.
            long exactRemaining = pool.getFreeBytes();
            LeaseGrant exactFit = budget.tryReserveLease(lease, TASK_1, exactRemaining, DynamicQueryBudget.MAX_LEASE_BYTES);
            assertThat(exactFit).isNotNull();
            assertThat(exactFit.grantedBytes()).isEqualTo(exactRemaining);

            // Over-budget reserveLease must NEVER add cushion (zero overshoot amplification).
            LeaseGrant overCap = budget.reserveLease(lease, TASK_1, 64 * 1024, DynamicQueryBudget.MAX_LEASE_BYTES);
            assertThat(overCap.grantedBytes()).isEqualTo(64 * 1024);
            assertThat(overCap.blocked().isDone()).isFalse();

            // Peer trims its 192 KiB slack -> overCap completes cleanly.
            peer.setLeasedAndUsed(64 * 1024, 64 * 1024);
            budget.freeLease(peer, TASK_1, 192 * 1024);
            assertThat(overCap.blocked().get()).isNull();

            budget.closeLease(peer, TASK_1, 64 * 1024);
            budget.closeLease(lease, TASK_1, ample.grantedBytes() + tight.grantedBytes() + exactFit.grantedBytes() + overCap.grantedBytes());
            budget.free(TASK_1, "bg", fill);
        }
    }

    @Test
    void testOffDriverSharedAccountTrimWaitAndLockFreeOomTags()
            throws Exception
    {
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(10_000));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, 1000, 1000, FAIL_AT_BUDGET);
        TestLease peer = new TestLease("TableScan");
        SharedMemoryAccount shared = new SharedMemoryAccount(TASK_1, "RemoteExchange", budget, null, null);
        try (UncheckedCloseable _ = budget.registerLease(peer)) {
            assertThat(shared.trySetBytes(600)).isTrue();
            peer.setLeasedAndUsed(300, 100);
            assertThat(pool.tryReserve(TASK_1, 300)).isTrue();

            // Off-driver shared burst crosses hardCap by 50, covered by peer's 200 slack -> waits instead of throwing.
            ListenableFuture<Void> sharedWait = shared.setBytes(750);
            assertThat(sharedWait.isDone()).isFalse();

            peer.setLeasedAndUsed(100, 100);
            budget.freeLease(peer, TASK_1, 200);
            assertThat(sharedWait.isDone()).isTrue();
            assertThat(sharedWait.get()).isNull();
            assertThat(budget.usedBytes()).isEqualTo(850);

            // Genuine OOM fails fast without charging pool and formats Top Consumers from pull tag provider.
            assertThatThrownBy(() -> shared.setBytes(950))
                    .isInstanceOf(ExceededMemoryLimitException.class)
                    .hasMessageContaining("Top Consumers:")
                    .hasMessageContaining("RemoteExchange")
                    .hasMessageContaining("TableScan");
            assertThat(budget.usedBytes()).isEqualTo(850);
            assertThat(pool.getTaggedMemoryAllocations(QUERY_1))
                    .isEqualTo(Map.of("RemoteExchange", 750L, "TableScan", 100L));

            budget.closeLease(peer, TASK_1, 100);
        }
        finally {
            shared.close();
        }
        assertThat(pool.getReservedBytes()).isZero();
    }

    @Test
    void testChargedCushionCountsAsReclaimableBeforeLeasePublishes()
    {
        long cap = 8L * 1024 * 1024;
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(8 * cap));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, cap, cap, SPILL_AT_BUDGET);
        SharedMemoryAccount ballast = new SharedMemoryAccount(TASK_2, "Ballast", budget, null, null);
        // Inside the second grant the query holds both 320 KiB grants, 640 KiB; only the second
        // grant's 256 KiB cushion is reclaimable, so a ballast of cap - 384 KiB overshoots the cap
        // by exactly that cushion. No owner can spill, so one byte more fails the query.
        long ballastAtCushion = cap - 384 * 1024;
        AtomicInteger grants = new AtomicInteger();
        AtomicReference<ListenableFuture<Void>> ballastWait = new AtomicReference<>();
        LeaseGrantor racing = new ForwardingLeaseGrantor(budget)
        {
            @Override
            public LeaseGrant reserveLease(LeaseParticipant lease, TaskId taskId, long exactNeed, long desiredCushion)
            {
                LeaseGrant grant = super.reserveLease(lease, taskId, exactNeed, desiredCushion);
                if (grants.incrementAndGet() == 2) {
                    // The lease still publishes the first grant: 320 KiB leased, 128 KiB used, 192 KiB slack
                    assertThatThrownBy(() -> ballast.setBytes(ballastAtCushion + 1))
                            .isInstanceOf(ExceededMemoryLimitException.class);
                    ballastWait.set(ballast.setBytes(ballastAtCushion));
                }
                return grant;
            }
        };
        try (DriverMemoryLease lease = new DriverMemoryLease(TASK_1, racing, null, () -> false)) {
            Slot slot = lease.newOperatorMemory().allocateSlot("Probe");
            // First grant: 64 KiB plus a 256 KiB cushion, of which the lease then uses 64 KiB
            lease.updateSlot(slot, 64 * 1024);
            lease.updateSlot(slot, 128 * 1024);
            assertThat(lease.leasedBytesOpaque() - lease.usedBytesOpaque()).isEqualTo(192 * 1024);

            // Growing to 384 KiB needs 64 KiB past the lease, so the second grant adds another 256 KiB cushion
            lease.updateSlot(slot, 384 * 1024);
            assertThat(grants.get()).isEqualTo(2);
            assertThat(lease.leasedBytesOpaque() - lease.usedBytesOpaque()).isEqualTo(256 * 1024);
            assertThat(ballastWait.get().isDone()).isFalse();

            lease.checkpointTrim();
            assertThat(ballastWait.get().isDone()).isTrue();
            assertThat(budget.usedBytes()).isEqualTo(cap);
        }
        finally {
            ballast.close();
        }
        assertThat(pool.getReservedBytes()).isZero();
    }

    @Test
    void testParkedPeersDoNotShrinkCushion()
    {
        long cap = 8L * 1024 * 1024 * 1024;
        MemoryPool pool = new MemoryPool(DataSize.ofBytes(cap));
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_1, pool, cap, cap, FAIL_AT_BUDGET);
        TestLease active = new TestLease("active");
        List<TestLease> cushionedPeers = new ArrayList<>();
        List<UncheckedCloseable> registrations = new ArrayList<>();
        try {
            registrations.add(budget.registerLease(active));
            for (int i = 0; i < 128; i++) {
                registrations.add(budget.registerLease(new TestLease("parked-" + i)));
            }

            // One active peer holds cushion; 128 parked peers hold none.
            TestLease firstPeer = new TestLease("cushioned-0");
            registrations.add(budget.registerLease(firstPeer));
            LeaseGrant firstGrant = budget.reserveLease(firstPeer, TASK_1, 64 * 1024, DynamicQueryBudget.MAX_LEASE_BYTES);
            firstPeer.setLeasedAndUsed(firstGrant.grantedBytes(), 64 * 1024);
            cushionedPeers.add(firstPeer);

            // At 4 MiB headroom, parked peers must not collapse the cushion (4-driver floor -> 128 KiB cushion).
            long fillTo4MiB = cap - budget.usedBytes() - (4L * 1024 * 1024);
            assertThat(budget.tryReserve(TASK_1, "bg", fillTo4MiB)).isTrue();
            LeaseGrant withParked = budget.reserveLease(active, TASK_1, 64 * 1024, DynamicQueryBudget.MAX_LEASE_BYTES);
            assertThat(withParked.grantedBytes()).isEqualTo(64 * 1024 + 128 * 1024);
            budget.freeLease(active, TASK_1, withParked.grantedBytes());
            budget.free(TASK_1, "bg", fillTo4MiB);

            // With 32 active cushioned peers and 8 MiB headroom, the 4x / 16 KiB floor still grants cushion.
            for (int i = 1; i < 32; i++) {
                TestLease peer = new TestLease("cushioned-" + i);
                registrations.add(budget.registerLease(peer));
                LeaseGrant grant = budget.reserveLease(peer, TASK_1, 64 * 1024, DynamicQueryBudget.MAX_LEASE_BYTES);
                peer.setLeasedAndUsed(grant.grantedBytes(), 64 * 1024);
                cushionedPeers.add(peer);
            }
            long fillTo8MiB = cap - budget.usedBytes() - (8L * 1024 * 1024) - (64 * 1024);
            assertThat(budget.tryReserve(TASK_1, "bg", fillTo8MiB)).isTrue();
            LeaseGrant at32Drivers = budget.reserveLease(active, TASK_1, 64 * 1024, DynamicQueryBudget.MAX_LEASE_BYTES);
            assertThat(at32Drivers.grantedBytes()).isGreaterThan(64 * 1024);
            budget.freeLease(active, TASK_1, at32Drivers.grantedBytes());

            // Below the ~2 MiB cliff (1 MiB headroom at 32 active peers), under-limit reserveLease grants exact bytes without bumping trimEpoch.
            long fillTo1MiB = cap - budget.usedBytes() - (1024 * 1024);
            assertThat(budget.tryReserve(TASK_1, "bg", fillTo1MiB)).isTrue();
            int epochBefore = budget.trimSignal().epochOpaque();
            LeaseGrant exactReserve = budget.reserveLease(active, TASK_1, 64 * 1024, DynamicQueryBudget.MAX_LEASE_BYTES);
            assertThat(exactReserve.grantedBytes()).isEqualTo(64 * 1024);
            assertThat(budget.trimSignal().epochOpaque()).isEqualTo(epochBefore);

            budget.closeLease(active, TASK_1, exactReserve.grantedBytes());
            budget.free(TASK_1, "bg", fillTo8MiB + fillTo1MiB);
            cushionedPeers.forEach(peer -> budget.closeLease(peer, TASK_1, peer.leasedBytesOpaque()));
        }
        finally {
            registrations.forEach(UncheckedCloseable::close);
        }
        assertThat(pool.getReservedBytes()).isZero();
    }

    private static final class TestLease
            implements LeaseParticipant
    {
        private final String tag;
        private volatile long leasedBytes;
        private volatile long usedBytes;

        private TestLease(String tag)
        {
            this.tag = tag;
        }

        private void setLeasedAndUsed(long leasedBytes, long usedBytes)
        {
            this.leasedBytes = leasedBytes;
            this.usedBytes = usedBytes;
        }

        @Override
        public long leasedBytesOpaque()
        {
            return leasedBytes;
        }

        @Override
        public long usedBytesOpaque()
        {
            return usedBytes;
        }

        @Override
        public void accumulateTags(Map<String, Long> totals)
        {
            long used = usedBytes;
            if (used > 0) {
                totals.merge(tag, used, Long::sum);
            }
            long slack = leasedBytes - used;
            if (slack > 0) {
                totals.merge(LEASE_SLACK_TAG, slack, Long::sum);
            }
        }
    }

    private static final class TestOwner
            implements SpillableOwner
    {
        private final AtomicLong reclaimableBytes;

        private TestOwner(AtomicLong reclaimableBytes)
        {
            this.reclaimableBytes = reclaimableBytes;
        }

        @Override
        public long reclaimableBytes()
        {
            return reclaimableBytes.get();
        }

        @Override
        public long reclaim(long targetBytes)
        {
            return 0;
        }
    }
}
