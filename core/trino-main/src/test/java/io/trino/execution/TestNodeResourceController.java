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
package io.trino.execution;

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.configuration.secrets.SecretsResolver;
import io.airlift.stats.CounterStat;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.units.DataSize;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.exchange.ExchangeManagerConfig;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.NodeResourceController.ManagedQuery;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.executor.timesharing.TimeSharingTaskExecutor;
import io.trino.execution.v2.Batch;
import io.trino.execution.v2.Driver;
import io.trino.execution.v2.EndpointFactory;
import io.trino.execution.v2.Operator;
import io.trino.execution.v2.OperatorFactory;
import io.trino.execution.v2.OperatorMemory;
import io.trino.execution.v2.OperatorOutput;
import io.trino.execution.v2.Source;
import io.trino.execution.v2.TestingBlockedReason;
import io.trino.execution.v2.memory.DriverMemoryLease;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode;
import io.trino.execution.v2.memory.DynamicQueryBudget.OwnerHandle;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.ReclaimPriority;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.execution.v2.memory.V2OperatorMemory.Slot;
import io.trino.execution.v2.memory.V2TaskMemory;
import io.trino.execution.v2.scheduler.DriverScheduler;
import io.trino.memory.MemoryPool;
import io.trino.memory.NodeMemoryConfig;
import io.trino.memory.NodeMemoryConfig.V2PressureAction;
import io.trino.memory.QueryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.DriverContext;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.TaskContext;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spiller.SpillSpaceTracker;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.execution.NodeResourceController.MAX_RECLAIM_NANOS;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.SqlTask.createSqlTask;
import static io.trino.execution.TaskTestUtils.createTestingPlanner;
import static io.trino.execution.v2.TestingV2LocalExecutionPlanner.createTestingV2Planner;
import static io.trino.execution.v2.V2DriverHarness.operator;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.source;
import static io.trino.execution.v2.memory.DynamicQueryBudget.MAX_ZERO_PROGRESS_ROUNDS;
import static io.trino.execution.v2.memory.ReclaimPriority.EVACUATION;
import static io.trino.execution.v2.memory.ReclaimPriority.ROUTINE;
import static io.trino.spi.StandardErrorCode.CLUSTER_OUT_OF_MEMORY;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

@Timeout(30)
final class TestNodeResourceController
{
    private static final Page PAGE = new Page(createLongSequenceBlock(0, 4));

    @Test
    void testPeerInteractiveQueryEvacuatesAndResumesV2BatchQuery()
            throws Exception
    {
        long batchBudgetBytes = kib(800);
        long batchHoldBytes = kib(600);
        long residualBufferBytes = kib(16);
        long peerBytes = kib(600);

        try (Fixture fixture = new Fixture("e2e", kib(1000), kib(256));
                FairScheduler scheduler = FairScheduler.newInstance(1)) {
            QueryContext batchQuery = fixture.queryContext("batch", batchBudgetBytes);
            TaskStateMachine batchState = new TaskStateMachine(taskId("batch", 0), directExecutor());
            TaskContext batchTask = batchQuery.addV2TaskContext(batchState, ImmutableMap.of(), TEST_SESSION, () -> {}, true, true, BudgetMode.SPILL_AT_BUDGET);
            DynamicQueryBudget batchBudget = batchQuery.getDynamicQueryBudget().orElseThrow();
            DriverContext batchDriver = batchTask.addPipelineContext(0, true, true, false).addDriverContext();
            LocalMemoryContext outputBufferMemory = batchTask.aggregateUserMemoryContext().newLocalMemoryContext("LazyOutputBuffer");

            fixture.queries.add(new ManagedQuery(new QueryId("batch"), batchBudget, Instant.ofEpochSecond(10), batchState::failed));
            NodeResourceController controller = fixture.controller(V2PressureAction.EVACUATE, 0.80, 0.60);
            controller.start();
            try {
                SettableFuture<Void> secondBatchGate = SettableFuture.create();
                TestingBlockedReason blockedReason = new TestingBlockedReason();
                AtomicInteger batchesDelivered = new AtomicInteger();
                List<ReclaimPriority> reclaimPriorities = new CopyOnWriteArrayList<>();

                EndpointFactory<Source> sourceFactory = source(context -> output -> {
                    output.emitPage(PAGE);
                    context.await(secondBatchGate, SOURCE);
                    output.emitPage(PAGE);
                });
                OperatorFactory batchOperator = operator(1, context -> new Operator()
                {
                    private final OperatorMemory memory = OperatorMemory.create(context);
                    private final OperatorMemory.Allocation state = memory.allocate("state");
                    private volatile long reclaimable;

                    {
                        memory.registerOwner(new SpillableOwner()
                        {
                            @Override
                            public long reclaimableBytes()
                            {
                                return reclaimable;
                            }

                            @Override
                            public long reclaim(long targetBytes)
                            {
                                reclaimPriorities.add(context.control().reclaimPriority());
                                try (MaintenanceHeadroom.Ticket _ = memory.acquireHeadroom(kib(64), kib(128))) {
                                    long freed = reclaimable;
                                    reclaimable = 0;
                                    state.release();
                                    return freed;
                                }
                            }
                        });
                    }

                    @Override
                    public boolean process(Batch input, OperatorOutput output)
                    {
                        assertThat(state.tryReserve(batchHoldBytes)).isTrue();
                        reclaimable = batchHoldBytes;
                        batchesDelivered.incrementAndGet();
                        return output.emit(input);
                    }

                    @Override
                    public void finish(OperatorOutput output)
                    {
                        reclaimable = 0;
                        state.release();
                        memory.verifyReleased();
                    }

                    @Override
                    public void close()
                    {
                        reclaimable = 0;
                        memory.close();
                    }
                });

                outputBufferMemory.setBytes(residualBufferBytes);
                ListenableFuture<Void> batchDone = scheduler.submit(scheduler.createGroup("batch"), 0, slot -> {
                    try (var control = new DriverScheduler(batchDriver, slot, blockedReason::block, _ -> {})) {
                        Driver.run(batchDriver, control, sourceFactory, ImmutableList.of(batchOperator), sink(2, _ -> _ -> true), Optional.empty(), () -> {});
                    }
                });

                assertEventually(() -> {
                    assertThat(batchesDelivered).hasValue(1);
                    assertThat(blockedReason.get()).isEqualTo(SOURCE);
                    assertThat(batchBudget.usedBytes()).isEqualTo(batchHoldBytes + residualBufferBytes);
                });

                // Peer interactive query pushes pool negative -> batch evacuates to residualBufferBytes -> peer unblocks.
                // Holding the controller's executor keeps its pool listener and timer from evacuating before the peer is seen blocked.
                TaskId peerTaskId = taskId("peer", 0);
                SettableFuture<Void> releaseController = holdExecutor(fixture.executor);
                ListenableFuture<Void> peerBlocked = fixture.pool.reserve(peerTaskId, "interactive", peerBytes);
                assertThat(peerBlocked.isDone()).isFalse();
                releaseController.set(null);
                peerBlocked.get(10, SECONDS);
                assertEventually(() -> {
                    assertThat(batchBudget.budgetBytes()).isEqualTo(residualBufferBytes);
                    assertThat(batchBudget.usedBytes()).isEqualTo(residualBufferBytes);
                    assertThat(fixture.headroom.availableBytes()).isEqualTo(kib(256));
                });
                assertThat(reclaimPriorities).containsExactly(EVACUATION);

                // While peer holds pool >= low watermark (616 KiB >= 600 KiB), batch stays shrunk at residualBufferBytes.
                controller.reconcileNow();
                assertThat(batchBudget.budgetBytes()).isEqualTo(residualBufferBytes);

                // Peer frees -> controller restores batch budget -> second batch arrives and completes.
                fixture.pool.free(peerTaskId, "interactive", peerBytes);
                assertEventually(() -> assertThat(batchBudget.budgetBytes()).isEqualTo(batchBudgetBytes));

                secondBatchGate.set(null);
                batchDone.get(10, SECONDS);
                outputBufferMemory.close();

                assertThat(batchesDelivered).hasValue(2);
                assertThat(batchBudget.usedBytes()).isZero();
                assertThat(fixture.pool.getReservedBytes()).isZero();
                assertThat(fixture.headroom.availableBytes()).isEqualTo(kib(256));
            }
            finally {
                outputBufferMemory.close();
                controller.stop();
            }
        }
    }

    @Test
    void testInFlightSpillCreditPreventsOverEvacuationAndCapsAtRequestedReduction()
    {
        long limitBytes = kib(900);
        try (Fixture fixture = new Fixture("credit", kib(1000), kib(128))) {
            DynamicQueryBudget budget1 = fixture.spillableQuery("q1", limitBytes, 1, _ -> {});
            DynamicQueryBudget budget2 = fixture.spillableQuery("q2", limitBytes, 2, _ -> {});
            TaskId t1 = taskId("q1", 0);
            TaskId t2 = taskId("q2", 0);
            TaskId peer = taskId("peer", 0);

            long q1Bytes = kib(500);
            long q2Bytes = kib(300);
            assertThat(budget1.tryReserve(t1, "sort", q1Bytes)).isTrue();
            assertThat(budget2.tryReserve(t2, "agg", q2Bytes)).isTrue();
            fixture.pool.reserve(peer, "stock", kib(100));

            var owner1 = new SimpleOwner(q1Bytes);
            var owner2 = new SimpleOwner(q2Bytes);
            AtomicInteger owner1Signals = new AtomicInteger();
            try (OwnerHandle reg1 = budget1.registerOwner(owner1, (_, _) -> owner1Signals.incrementAndGet());
                    OwnerHandle reg2 = budget2.registerOwner(owner2, (_, _) -> {})) {
                NodeResourceController controller = fixture.controller(V2PressureAction.EVACUATE, 0.85, 0.65);

                // Pass 1: pool 900 KiB >= 850 KiB -> needs 250 KiB freed -> shrinks q1 to 250 KiB; q2 untouched.
                controller.reconcileNow();
                assertThat(budget1.budgetBytes()).isEqualTo(kib(250));
                assertThat(budget1.hasOutstandingReclaim()).isTrue();
                assertThat(budget2.budgetBytes()).isEqualTo(limitBytes);

                // Mid-spill (owner1 reports 0 reclaimable while holding 500 KiB): 250 KiB in-flight credit protects q2.
                owner1.reclaimable = 0;
                controller.reconcileNow();
                assertThat(budget1.budgetBytes()).isEqualTo(kib(250));
                assertThat(budget2.budgetBytes()).isEqualTo(limitBytes);

                // Round ends while owner1 is pinned, then owner1 unpins -> its credit protects q2, so it must be asked again.
                reg1.reclaimFinished(0);
                assertThat(owner1Signals).hasValue(1);
                owner1.reclaimable = q1Bytes;
                controller.reconcileNow();
                assertThat(owner1Signals).hasValue(2);
                assertThat(budget2.budgetBytes()).isEqualTo(limitBytes);

                // Round ends, and only 1 KiB is reclaimable when owner1 is asked again -> credit is 1 KiB, so q2 is shrunk for the rest.
                owner1.reclaimable = 0;
                reg1.reclaimFinished(0);
                owner1.reclaimable = kib(1);
                controller.reconcileNow();
                assertThat(owner1Signals).hasValue(3);
                assertThat(budget2.budgetBytes()).isEqualTo(kib(51));

                // Round ends with nothing freed -> credit drops to 0 and q2 is shrunk further.
                owner1.reclaimable = 0;
                reg1.reclaimFinished(0);
                controller.reconcileNow();
                assertThat(budget2.budgetBytes()).isEqualTo(kib(50));
                reg2.reclaimFinished(0);

                // Lifted victim with unspillable growth and its own open round must NOT block shrinking q2.
                budget1.free(t1, "sort", q1Bytes);
                budget2.free(t2, "agg", q2Bytes);
                fixture.pool.free(peer, "stock", kib(100));
                owner2.reclaimable = 0;
                // The first pass gives the room below the low watermark to q1, and the next restores q2.
                controller.reconcileNow();
                controller.reconcileNow();
                assertThat(budget2.budgetBytes()).isEqualTo(limitBytes);

                // Pause q1 to 0, end round with 200 KiB unreclaimable, and lift to 200 KiB (requestedReduction = 0).
                assertThat(budget1.tryReserve(t1, "pinned", kib(200))).isTrue();
                owner1.reclaimable = kib(200);
                fixture.pool.reserve(peer, "stock", kib(700));
                controller.reconcileNow();
                assertThat(budget1.budgetBytes()).isZero();
                owner1.reclaimable = 0;
                reg1.reclaimFinished(0);
                controller.reconcileNow();
                assertThat(budget1.budgetBytes()).isEqualTo(kib(200));

                // q1 grows 200 KiB unspillable + 50 KiB reclaimable (overApplied 250 KiB) and opens its own round.
                fixture.pool.free(peer, "stock", kib(550));
                assertThat(budget1.reserveOrWait(t1, "unspillable", kib(200)).isDone()).isTrue();
                assertThat(budget1.reserveOrWait(t1, "sort2", kib(50)).isDone()).isTrue();
                owner1.reclaimable = kib(50);
                budget1.whenAllowedToGrow();
                owner1.reclaimable = 0;
                assertThat(budget1.hasOutstandingReclaim()).isTrue();

                // Pool = 450 + 300 + 150 = 900 KiB >= 850 KiB: q1 credit is capped at 0, so q2 is shrunk immediately.
                assertThat(budget2.tryReserve(t2, "agg", q2Bytes)).isTrue();
                owner2.reclaimable = q2Bytes;
                controller.reconcileNow();
                assertThat(budget2.budgetBytes()).isEqualTo(kib(50));

                reg1.reclaimFinished(0);
                reg2.reclaimFinished(0);
                budget1.free(t1, "pinned", kib(200));
                budget1.free(t1, "unspillable", kib(200));
                budget1.free(t1, "sort2", kib(50));
                budget2.free(t2, "agg", q2Bytes);
                fixture.pool.free(peer, "stock", kib(150));
            }
            assertThat(fixture.pool.getReservedBytes()).isZero();
        }
    }

    @Test
    void testManagedZeroPauseWaitsForRoundLiftsWhenStuckAndResignalsOnUnpin()
    {
        long baseBudgetBytes = kib(800);
        long ownerBytes = kib(150);
        long probeChargeBytes = kib(50);
        long peerHoldBytes = kib(600);

        try (Fixture fixture = new Fixture("stuck", kib(1000), kib(128))) {
            AtomicReference<Throwable> failure = new AtomicReference<>();
            DynamicQueryBudget budget = fixture.spillableQuery("join_q", baseBudgetBytes, 1, failure::set);
            TaskId taskId = taskId("join_q", 0);
            assertThat(budget.tryReserve(taskId, "build1", ownerBytes)).isTrue();
            assertThat(budget.tryReserve(taskId, "build2", ownerBytes)).isTrue();

            List<ReclaimPriority> receivedPriorities = new ArrayList<>();
            var owner1 = new SimpleOwner(ownerBytes);
            var owner2 = new SimpleOwner(ownerBytes);
            try (OwnerHandle reg1 = budget.registerOwner(owner1, (_, priority) -> receivedPriorities.add(priority));
                    OwnerHandle reg2 = budget.registerOwner(owner2, (_, priority) -> receivedPriorities.add(priority))) {
                NodeResourceController controller = fixture.controller(V2PressureAction.EVACUATE, 0.80, 0.60);

                // Peer pushes pool to 900 KiB >= 800 KiB (bytesToFree = 300 KiB) -> shrinks join_q to 0.
                TaskId peerTask = taskId("peer", 0);
                fixture.pool.reserve(peerTask, "peer", peerHoldBytes);
                controller.reconcileNow();
                assertThat(budget.budgetBytes()).isZero();
                assertThat(receivedPriorities).containsExactly(EVACUATION, EVACUATION);
                ListenableFuture<Void> growthGate = budget.whenAllowedToGrow();

                // Owner 1 finishes short while owner 2 is still outstanding -> must NOT lift mid-round.
                owner1.reclaimable = 0;
                owner2.reclaimable = 0;
                reg1.reclaimFinished(0);
                controller.reconcileNow();
                assertThat(budget.budgetBytes()).isZero();
                assertThat(growthGate.isDone()).isFalse();
                assertThat(failure.get()).isNull();

                // Owner 2 finishes with 0 freed while a probe is parked; another peer exhausts the pool (freeBytes <= 0).
                // Controller lifts its own pause to usedBytes and never kills on the stuck-pause path.
                ListenableFuture<Void> probeWait = budget.reserveOrWait(taskId, "probe", probeChargeBytes);
                reg2.reclaimFinished(0);
                TaskId extraPeer = taskId("extra", 0);
                fixture.pool.reserve(extraPeer, "extra", kib(100));
                controller.reconcileNow();
                assertThat(failure.get()).isNull();
                assertThat(budget.budgetBytes()).isEqualTo(2 * ownerBytes + probeChargeBytes);
                assertThat(growthGate.isDone()).isTrue();
                assertThat(probeWait.isDone()).isTrue();

                // Peers finish -> budget restores to base.
                fixture.pool.free(peerTask, "peer", peerHoldBytes);
                fixture.pool.free(extraPeer, "extra", kib(100));
                controller.reconcileNow();
                assertThat(budget.budgetBytes()).isEqualTo(baseBudgetBytes);

                // Unpin after a managed budget-0 round ends -> controller re-signals instead of lifting.
                budget.free(taskId, "probe", probeChargeBytes);
                owner1.reclaimable = ownerBytes;
                owner2.reclaimable = ownerBytes;
                fixture.pool.reserve(peerTask, "peer", peerHoldBytes);
                controller.reconcileNow();
                assertThat(budget.budgetBytes()).isZero();
                int signalsAfterPause = receivedPriorities.size();
                owner1.reclaimable = 0;
                owner2.reclaimable = 0;
                reg1.reclaimFinished(0);
                reg2.reclaimFinished(0);
                owner1.reclaimable = ownerBytes;
                controller.reconcileNow();
                assertThat(budget.budgetBytes()).isZero();
                assertThat(receivedPriorities).hasSize(signalsAfterPause + 1);
                assertThat(receivedPriorities.getLast()).isEqualTo(EVACUATION);

                // The query spills everything while the peer keeps the pool at the low watermark -> it resumes rather than stalling.
                owner1.reclaimable = 0;
                budget.free(taskId, "build1", ownerBytes);
                budget.free(taskId, "build2", ownerBytes);
                reg1.reclaimFinished(ownerBytes);
                growthGate = budget.whenAllowedToGrow();
                assertThat(growthGate.isDone()).isFalse();
                controller.reconcileNow();
                assertThat(growthGate.isDone()).isTrue();
                fixture.pool.free(peerTask, "peer", peerHoldBytes);
            }
            assertThat(fixture.pool.getReservedBytes()).isZero();
        }
    }

    @ParameterizedTest
    @EnumSource(V2PressureAction.class)
    void testExternalZeroPauseIsUntouched(V2PressureAction action)
    {
        try (Fixture fixture = new Fixture("ext-zero", kib(1000), kib(128))) {
            AtomicReference<Throwable> failure = new AtomicReference<>();
            DynamicQueryBudget budget = fixture.spillableQuery("ext_q", kib(800), 1, failure::set);
            TaskId taskId = taskId("ext_q", 0);
            assertThat(budget.tryReserve(taskId, "build", kib(300))).isTrue();
            NodeResourceController controller = fixture.controller(action, 0.80, 0.60);

            budget.setBudget(0, ROUTINE);
            controller.reconcileNow();
            assertThat(budget.budgetBytes()).isZero();
            assertThat(failure.get()).isNull();

            budget.free(taskId, "build", kib(300));
            assertThat(fixture.pool.getReservedBytes()).isZero();
        }
    }

    @Test
    void testReclaimingMemory()
    {
        try (Fixture fixture = new Fixture("reclaiming", kib(1000), kib(128))) {
            DynamicQueryBudget budget = new DynamicQueryBudget(new QueryId("q"), fixture.pool, kib(1000), kib(1000), BudgetMode.SPILL_AT_BUDGET);
            fixture.queries.add(new ManagedQuery(new QueryId("q"), budget, Instant.ofEpochSecond(1), _ -> {}));
            NodeResourceController controller = fixture.controller(V2PressureAction.EVACUATE, 0.85, 0.65);
            TaskId task = taskId("q", 0);
            assertThat(budget.tryReserve(task, "agg", kib(900))).isTrue();
            var owner = new SimpleOwner(kib(900));
            try (OwnerHandle _ = budget.registerOwner(owner, (_, _) -> {})) {
                // An exhausted pool with something to spill counts only for a limited time
                fixture.pool.reserve(task, "other", kib(100));
                assertThat(controller.isReclaimingMemory(1)).isTrue();
                assertThat(fixture.controller(V2PressureAction.KILL, 0.85, 0.65).isReclaimingMemory(1)).isFalse();
                assertThat(controller.isReclaimingMemory(1 + MAX_RECLAIM_NANOS)).isTrue();
                assertThat(controller.isReclaimingMemory(2 + MAX_RECLAIM_NANOS)).isFalse();

                // Memory that was freed just now counts too
                fixture.pool.free(task, "other", kib(100));
                assertThat(controller.isReclaimingMemory(3 + MAX_RECLAIM_NANOS)).isTrue();

                // Free memory in between starts the time again
                fixture.pool.reserve(task, "other", kib(100));
                assertThat(controller.isReclaimingMemory(4 + MAX_RECLAIM_NANOS)).isTrue();

                owner.reclaimable = 0;
                assertThat(controller.isReclaimingMemory(5 + MAX_RECLAIM_NANOS)).isFalse();
                owner.reclaimable = kib(900);

                fixture.pool.free(task, "other", kib(100));
                controller.reconcileNow();
                fixture.pool.reserve(task, "other", kib(100));
                assertThat(controller.isReclaimingMemory(5 + 2 * MAX_RECLAIM_NANOS)).isTrue();
            }
        }
    }

    @Test
    void testElasticBudgetAppliesOnlyToSpillAtBudgetAndRaisesStockLimit()
    {
        long poolBytes = kib(1000);
        long fixedLimitBytes = kib(300);

        try (Fixture fixture = new Fixture("elastic", poolBytes, kib(128))) {
            QueryContext q1 = fixture.queryContext("q1", fixedLimitBytes);
            QueryContext q2 = fixture.queryContext("q2", fixedLimitBytes);
            TaskId t1 = taskId("q1", 0);
            TaskId t2 = taskId("q2", 0);
            q1.addV2TaskContext(new TaskStateMachine(t1, directExecutor()), ImmutableMap.of(), TEST_SESSION, () -> {}, true, true, BudgetMode.SPILL_AT_BUDGET, OptionalLong.of(poolBytes));
            q2.addV2TaskContext(new TaskStateMachine(t2, directExecutor()), ImmutableMap.of(), TEST_SESSION, () -> {}, true, true, BudgetMode.SPILL_AT_BUDGET, OptionalLong.of(poolBytes));

            DynamicQueryBudget budget1 = q1.getDynamicQueryBudget().orElseThrow();
            DynamicQueryBudget budget2 = q2.getDynamicQueryBudget().orElseThrow();
            assertThat(budget1.budgetBytes()).isEqualTo(poolBytes);
            assertThat(budget1.hardCapBytes()).isEqualTo(poolBytes);
            assertThat(q1.getMaxUserMemory()).isEqualTo(poolBytes);

            // Late initializeMemoryLimits keeps elastic pool limits.
            q1.initializeMemoryLimits(false, fixedLimitBytes);
            assertThat(budget1.budgetBytes()).isEqualTo(poolBytes);
            assertThat(q1.getMaxUserMemory()).isEqualTo(poolBytes);

            // Stock sibling of a mixed elastic query reserves past query.max-memory-per-node without OOM.
            TaskContext mixedStockTask = q1.addTaskContext(new TaskStateMachine(taskId("q1", 1), directExecutor()), ImmutableMap.of(), TEST_SESSION, () -> {}, true, true);
            LocalMemoryContext stockLocal = mixedStockTask.aggregateUserMemoryContext().newLocalMemoryContext("stock");
            long q1Bytes = kib(500);
            assertThat(budget1.tryReserve(t1, "sort", q1Bytes)).isTrue();
            assertThat(stockLocal.setBytes(kib(100)).isDone()).isTrue();
            stockLocal.close();

            // FAIL_AT_BUDGET + ELASTIC keeps query.max-memory-per-node.
            QueryContext noSpill = fixture.queryContext("nospill", fixedLimitBytes);
            noSpill.addV2TaskContext(new TaskStateMachine(taskId("nospill", 0), directExecutor()), ImmutableMap.of(), TEST_SESSION, () -> {}, true, true, BudgetMode.FAIL_AT_BUDGET, OptionalLong.of(poolBytes));
            assertThat(noSpill.getDynamicQueryBudget().orElseThrow().budgetBytes()).isEqualTo(fixedLimitBytes);
            assertThat(noSpill.getMaxUserMemory()).isEqualTo(fixedLimitBytes);

            // Contention shrinks largest elastic victim and restores when peer finishes.
            long q2Bytes = kib(400);
            assertThat(budget2.tryReserve(t2, "agg", q2Bytes)).isTrue();
            var owner1 = new SimpleOwner(q1Bytes);
            var owner2 = new SimpleOwner(q2Bytes);
            try (OwnerHandle reg1 = budget1.registerOwner(owner1, (_, _) -> {});
                    OwnerHandle _ = budget2.registerOwner(owner2, (_, _) -> {})) {
                fixture.queries.add(new ManagedQuery(new QueryId("q1"), budget1, Instant.ofEpochSecond(1), _ -> {}));
                fixture.queries.add(new ManagedQuery(new QueryId("q2"), budget2, Instant.ofEpochSecond(2), _ -> {}));
                NodeResourceController controller = fixture.controller(V2PressureAction.EVACUATE, 0.85, 0.65);

                controller.reconcileNow();
                assertThat(budget1.budgetBytes()).isEqualTo(kib(250));
                assertThat(budget2.budgetBytes()).isEqualTo(poolBytes);

                budget1.free(t1, "sort", kib(250));
                owner1.reclaimable = kib(250);
                reg1.reclaimFinished(kib(250));
                budget2.free(t2, "agg", q2Bytes);
                fixture.queries.remove(1);

                controller.reconcileNow();
                assertThat(budget1.budgetBytes()).isEqualTo(poolBytes);
                budget1.free(t1, "sort", kib(250));
            }
            assertThat(fixture.pool.getReservedBytes()).isZero();
        }
    }

    @Test
    void testKillModeChecksNodeLargestAndWaitsForPreviousVictim()
    {
        long poolBytes = kib(1000);
        try (Fixture fixture = new Fixture("kill", poolBytes, kib(128))) {
            AtomicReference<Throwable> mediumFailure = new AtomicReference<>();
            AtomicReference<Throwable> largeFailure = new AtomicReference<>();
            DynamicQueryBudget mediumBudget = fixture.spillableQuery("medium", poolBytes, 1, mediumFailure::set);
            DynamicQueryBudget largeBudget = fixture.spillableQuery("large", poolBytes, 2, largeFailure::set);
            TaskId mediumTask = taskId("medium", 0);
            TaskId largeTask = taskId("large", 0);
            NodeResourceController controller = fixture.controller(V2PressureAction.KILL, 0.80, 0.60);

            // At 90% full with freeBytes > 0, KILL mode leaves healthy queries alone.
            assertThat(mediumBudget.tryReserve(mediumTask, "op", kib(350))).isTrue();
            assertThat(largeBudget.tryReserve(largeTask, "op", kib(550))).isTrue();
            controller.reconcileNow();
            assertThat(mediumFailure.get()).isNull();
            assertThat(largeFailure.get()).isNull();

            // Stock query larger than every V2 query (700 KiB > 550 KiB): leave to coordinator's low-memory killer.
            TaskId bigStock = taskId("stock_hog", 0);
            fixture.pool.reserve(bigStock, "stock", kib(700));
            controller.reconcileNow();
            assertThat(mediumFailure.get()).isNull();
            assertThat(largeFailure.get()).isNull();
            fixture.pool.free(bigStock, "stock", kib(700));

            // V2 large (550 KiB) is node-largest and pool is exhausted -> kill large.
            TaskId peer = taskId("peer", 0);
            fixture.pool.reserve(peer, "peer", kib(500));
            controller.reconcileNow();
            assertThat(mediumFailure.get()).isNull();
            assertThat(largeFailure.get()).isInstanceOf(TrinoException.class);
            assertThat(((TrinoException) largeFailure.get()).getErrorCode()).isEqualTo(CLUSTER_OUT_OF_MEMORY.toErrorCode());

            // While large is still unwinding, KILL must not cascade to medium.
            largeBudget.free(largeTask, "op", kib(350));
            controller.reconcileNow();
            assertThat(mediumFailure.get()).isNull();

            // Once large finishes unwinding and medium becomes node-largest on an exhausted pool, KILL picks medium.
            largeBudget.free(largeTask, "op", kib(200));
            fixture.queries.remove(1);
            fixture.pool.free(peer, "peer", kib(500));
            TaskId peerA = taskId("peera", 0);
            TaskId peerB = taskId("peerb", 0);
            TaskId peerC = taskId("peerc", 0);
            fixture.pool.reserve(peerA, "p", kib(300));
            fixture.pool.reserve(peerB, "p", kib(300));
            fixture.pool.reserve(peerC, "p", kib(300));
            controller.reconcileNow();
            assertThat(mediumFailure.get()).isInstanceOf(TrinoException.class);
            assertThat(((TrinoException) mediumFailure.get()).getErrorCode()).isEqualTo(CLUSTER_OUT_OF_MEMORY.toErrorCode());

            mediumBudget.free(mediumTask, "op", kib(350));
            fixture.pool.free(peerA, "p", kib(300));
            fixture.pool.free(peerB, "p", kib(300));
            fixture.pool.free(peerC, "p", kib(300));
            assertThat(fixture.pool.getReservedBytes()).isZero();
        }
    }

    @Test
    void testKillModeIgnoresDeferredHardCapBytes()
    {
        // KILL mode compares V2 queries against maxNodeBytes using pool-only reservations, not deferred hard-cap bytes.
        long poolBytes = kib(10_240);
        try (Fixture fixture = new Fixture("kill_deferred", poolBytes, kib(1_024))) {
            AtomicReference<Throwable> v2Failure = new AtomicReference<>();
            long hardCap = kib(4_096);
            DynamicQueryBudget v2Budget = fixture.managedQuery("v2_deferred", hardCap, 1, BudgetMode.FAIL_AT_BUDGET, v2Failure::set);
            TaskId v2Task = taskId("v2_deferred", 0);
            NodeResourceController controller = fixture.controller(V2PressureAction.KILL, 0.80, 0.60);

            try (V2TaskMemory taskMemory = new V2TaskMemory(v2Task, v2Budget);
                    DriverMemoryLease peerLease = taskMemory.newDriverLease(() -> false)) {
                Slot slot = peerLease.newOperatorMemory().allocateSlot("Scan");
                peerLease.updateSlot(slot, kib(64));
                assertThat(peerLease.leasedBytesOpaque() - kib(64)).isGreaterThanOrEqualTo(kib(128));

                long fill = hardCap - v2Budget.poolUsedBytes() - kib(64);
                assertThat(v2Budget.tryReserve(v2Task, "op", fill)).isTrue();
                ListenableFuture<Void> deferred = v2Budget.reserveOrWait(v2Task, "burst", kib(128));
                assertThat(deferred.isDone()).isFalse();
                assertThat(v2Budget.poolUsedBytes()).isEqualTo(hardCap - kib(64));
                assertThat(v2Budget.usedBytes()).isEqualTo(hardCap + kib(64));

                // Stock peer holds 4 MiB in the pool (> V2's 3.94 MiB pool reservation, < V2's 4.06 MiB deferred-inclusive usedBytes).
                TaskId stockHog = taskId("stock_hog", 0);
                TaskId stockFiller = taskId("stock_filler", 0);
                fixture.pool.reserve(stockHog, "stock", hardCap);
                long remaining = fixture.pool.getFreeBytes();
                fixture.pool.reserve(stockFiller, "stock", remaining);
                assertThat(fixture.pool.getFreeBytes()).isZero();

                controller.reconcileNow();
                assertThat(v2Failure.get()).isNull();

                fixture.pool.free(stockFiller, "stock", remaining);
                fixture.pool.free(stockHog, "stock", hardCap);
                v2Budget.free(v2Task, "burst", kib(128));
                v2Budget.free(v2Task, "op", fill);
            }
            assertThat(fixture.pool.getReservedBytes()).isZero();
        }
    }

    @Test
    void testRestoreBudgetsIgnoresDeferredHardCapBytes()
    {
        // restoreBudgets computes peerUsed from pool-only reservations so deferred bytes do not hide a live stock peer.
        long poolBytes = kib(10_240);
        try (Fixture fixture = new Fixture("restore_deferred", poolBytes, kib(1_024))) {
            long hardCap = kib(6_144);
            DynamicQueryBudget v2Budget = fixture.spillableQuery("v2_restore", hardCap, 1, _ -> {});
            TaskId v2Task = taskId("v2_restore", 0);
            var owner = new SimpleOwner(kib(1_024));
            NodeResourceController controller = fixture.controller(V2PressureAction.EVACUATE, 0.80, 0.60);

            try (OwnerHandle ownerHandle = v2Budget.registerOwner(owner, (_, _) -> {});
                    V2TaskMemory taskMemory = new V2TaskMemory(v2Task, v2Budget);
                    DriverMemoryLease peerLease = taskMemory.newDriverLease(() -> false)) {
                Slot slot = peerLease.newOperatorMemory().allocateSlot("Scan");
                peerLease.updateSlot(slot, kib(64));
                assertThat(peerLease.leasedBytesOpaque() - kib(64)).isGreaterThanOrEqualTo(kib(256));

                long targetPoolUsed = kib(6_016);
                long fill = targetPoolUsed - v2Budget.poolUsedBytes();
                assertThat(v2Budget.tryReserve(v2Task, "op", fill)).isTrue();

                // Push pool past 80% (8 MiB) so controller shrinks v2Budget from 6 MiB.
                TaskId stockPeer = taskId("stock_peer", 0);
                fixture.pool.reserve(stockPeer, "stock", kib(3_072));
                controller.reconcileNow();
                long evacuatedBudget = v2Budget.budgetBytes();
                assertThat(evacuatedBudget).isLessThan(hardCap);

                // Drop stock peer to 192 KiB so poolUsed (6,208 KiB) sits between low (6 MiB) and high (8 MiB).
                fixture.pool.free(stockPeer, "stock", kib(2_880));
                assertThat(fixture.pool.getReservedBytes()).isEqualTo(kib(6_208));

                // Once reclaimable spill state and the in-flight round end, an over-hardCap burst covered by peer slack defers its pool charge:
                // V2 usedBytes (6,272 KiB) now exceeds poolUsed (6,208 KiB), while pool-only is 6,016 KiB.
                owner.reclaimable = 0;
                ownerHandle.reclaimFinished(0);
                ListenableFuture<Void> deferred = v2Budget.reserveOrWait(v2Task, "burst", kib(256));
                assertThat(deferred.isDone()).isFalse();
                assertThat(v2Budget.poolUsedBytes()).isEqualTo(targetPoolUsed);
                assertThat(v2Budget.usedBytes()).isEqualTo(targetPoolUsed + kib(256));

                controller.reconcileNow();
                assertThat(v2Budget.budgetBytes()).isEqualTo(evacuatedBudget);

                fixture.pool.free(stockPeer, "stock", kib(192));
                v2Budget.free(v2Task, "burst", kib(256));
                v2Budget.free(v2Task, "op", fill);
            }
            assertThat(fixture.pool.getReservedBytes()).isZero();
        }
    }

    @Test
    void testShrunkQueriesRegrowOnlyBelowLowWatermarkUntilTheyHaveNoTask()
    {
        try (Fixture fixture = new Fixture("restore", kib(1000), kib(128))) {
            DynamicQueryBudget budget1 = fixture.spillableQuery("q1", kib(800), 1, _ -> {});
            DynamicQueryBudget budget2 = fixture.spillableQuery("q2", kib(800), 2, _ -> {});
            TaskId t1 = taskId("q1", 0);
            TaskId t2 = taskId("q2", 0);
            assertThat(budget1.tryReserve(t1, "op", kib(500))).isTrue();
            assertThat(budget2.tryReserve(t2, "op", kib(400))).isTrue();
            var owner1 = new SimpleOwner(kib(200));
            var owner2 = new SimpleOwner(kib(100));
            try (OwnerHandle reg1 = budget1.registerOwner(owner1, (_, _) -> {});
                    OwnerHandle reg2 = budget2.registerOwner(owner2, (_, _) -> {})) {
                NodeResourceController controller = fixture.controller(V2PressureAction.EVACUATE, 0.80, 0.60);
                controller.reconcileNow();
                assertThat(budget1.budgetBytes()).isEqualTo(kib(300));
                assertThat(budget2.budgetBytes()).isEqualTo(kib(300));

                // Both spill and the pool reaches the low watermark, so neither may regrow into the other's room.
                owner1.reclaimable = 0;
                owner2.reclaimable = 0;
                budget1.free(t1, "op", kib(200));
                budget2.free(t2, "op", kib(100));
                reg1.reclaimFinished(kib(200));
                reg2.reclaimFinished(kib(100));
                controller.reconcileNow();
                assertThat(budget1.budgetBytes()).isEqualTo(kib(300));
                assertThat(budget2.budgetBytes()).isEqualTo(kib(300));

                // The pool drops 50 KiB below the low watermark, so only that much is given back.
                budget2.free(t2, "op", kib(50));
                controller.reconcileNow();
                assertThat(budget1.budgetBytes()).isEqualTo(kib(350));
                assertThat(budget2.budgetBytes()).isEqualTo(kib(300));

                // A query's next task on this worker must not start at the shrunk budget.
                fixture.queries.clear();
                controller.reconcileNow();
                assertThat(budget1.budgetBytes()).isEqualTo(kib(800));
                assertThat(budget2.budgetBytes()).isEqualTo(kib(800));
            }
            budget1.free(t1, "op", kib(300));
            budget2.free(t2, "op", kib(250));
            assertThat(fixture.pool.getReservedBytes()).isZero();
        }
    }

    @Test
    void testExternalManualSetBudgetIsNotOverwritten()
    {
        try (Fixture fixture = new Fixture("manual", kib(1000), kib(128))) {
            DynamicQueryBudget budget = fixture.spillableQuery("manual", kib(800), 1, _ -> {});
            TaskId taskId = taskId("manual", 0);
            assertThat(budget.tryReserve(taskId, "op", kib(500))).isTrue();
            var owner = new SimpleOwner(kib(500));
            try (OwnerHandle _ = budget.registerOwner(owner, (_, _) -> {})) {
                NodeResourceController controller = fixture.controller(V2PressureAction.EVACUATE, 0.80, 0.60);

                // Manual shrink on an idle pool is untouched.
                budget.setBudget(kib(128), EVACUATION);
                controller.reconcileNow();
                assertThat(budget.budgetBytes()).isEqualTo(kib(128));

                // Manual setBudget after controller shrink takes ownership and is not restored.
                budget.setBudget(kib(800), ROUTINE);
                TaskId peer = taskId("peer", 0);
                fixture.pool.reserve(peer, "peer", kib(400));
                controller.reconcileNow();
                assertThat(budget.budgetBytes()).isEqualTo(kib(200));

                budget.setBudget(kib(100), EVACUATION);
                fixture.pool.free(peer, "peer", kib(400));
                controller.reconcileNow();
                assertThat(budget.budgetBytes()).isEqualTo(kib(100));

                budget.free(taskId, "op", kib(500));
            }
            assertThat(fixture.pool.getReservedBytes()).isZero();
        }
    }

    @Test
    void testBindRacingWithEmptyReconcilePassDoesNotLeaveControllerDormant()
            throws Exception
    {
        try (Fixture fixture = new Fixture("bind-race", kib(1000), kib(128))) {
            DynamicQueryBudget budget = fixture.spillableBudget("q", kib(800));
            TaskId taskId = taskId("q", 0);
            assertThat(budget.tryReserve(taskId, "op", kib(500))).isTrue();
            TaskId peer = taskId("peer", 0);
            fixture.pool.reserve(peer, "peer", kib(400));

            AtomicBoolean injectedRace = new AtomicBoolean();
            var owner = new SimpleOwner(kib(500));
            try (OwnerHandle _ = budget.registerOwner(owner, (_, _) -> {})) {
                // First pass observes an empty snapshot while a concurrent bind publishes the query and bumps
                // bindGeneration before the pass clears hasActiveV2Queries. A later timer pass must still shrink it.
                Supplier<Collection<ManagedQuery>> racingSupplier = () -> {
                    if (injectedRace.compareAndSet(false, true)) {
                        fixture.queries.add(new ManagedQuery(new QueryId("q"), budget, Instant.ofEpochSecond(1), _ -> {}));
                        fixture.boundHook.get().run();
                        return List.of();
                    }
                    return fixture.queries;
                };
                SettableFuture<Void> releaseTimer = holdExecutor(fixture.executor);
                NodeResourceController controller = new NodeResourceController(
                        fixture.pool,
                        racingSupplier,
                        fixture.boundHook::set,
                        _ -> {},
                        fixture.executor,
                        V2PressureAction.EVACUATE,
                        200,
                        0.80,
                        0.60);
                controller.start();
                try {
                    controller.reconcileNow();
                    assertThat(injectedRace.get()).isTrue();
                    assertThat(budget.budgetBytes()).isEqualTo(kib(800));

                    releaseTimer.set(null);
                    assertEventually(() -> assertThat(budget.budgetBytes()).isEqualTo(kib(200)));
                }
                finally {
                    releaseTimer.set(null);
                    controller.stop();
                }
            }
            fixture.pool.free(peer, "peer", kib(400));
            budget.free(taskId, "op", kib(500));
            assertThat(fixture.pool.getReservedBytes()).isZero();
        }
    }

    @Test
    void testMemoryPoolListenerReconcilesAsynchronously()
            throws Exception
    {
        try (Fixture fixture = new Fixture("listener", kib(1000), kib(128))) {
            DynamicQueryBudget budget = fixture.spillableQuery("q", kib(800), 1, _ -> {});
            TaskId taskId = taskId("q", 0);
            assertThat(budget.tryReserve(taskId, "op", kib(500))).isTrue();

            AtomicInteger signalCount = new AtomicInteger();
            var owner = new SimpleOwner(kib(500));
            try (OwnerHandle _ = budget.registerOwner(owner, (_, _) -> signalCount.incrementAndGet())) {
                // Only the listener can shrink the budget, because the timer never fires within the test.
                NodeResourceController controller = fixture.controller(V2PressureAction.EVACUATE, HOURS.toMillis(1), 0.80, 0.60);
                controller.start();
                try {
                    SettableFuture<Void> blockExecutor = holdExecutor(fixture.executor);
                    TaskId peer = taskId("peer", 0);
                    fixture.pool.reserve(peer, "peer", kib(400));
                    assertThat(budget.budgetBytes()).isEqualTo(kib(800));
                    assertThat(signalCount).hasValue(0);

                    blockExecutor.set(null);
                    assertEventually(() -> {
                        assertThat(budget.budgetBytes()).isEqualTo(kib(200));
                        assertThat(signalCount).hasValue(1);
                    });

                    fixture.pool.free(peer, "peer", kib(400));
                    budget.free(taskId, "op", kib(500));
                }
                finally {
                    controller.stop();
                }
            }
            assertThat(fixture.pool.getReservedBytes()).isZero();
        }
    }

    @Test
    void testActiveV2QueriesGroupsTasksByQueryAndFailsAllTasks()
    {
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(1, 1, 1, 1, Ticker.systemTicker());
        taskExecutor.start();
        try (Fixture fixture = new Fixture("tasks", DataSize.of(100, MEGABYTE).toBytes(), DataSize.of(1, MEGABYTE).toBytes())) {
            SqlTaskExecutionFactory factory = new SqlTaskExecutionFactory(fixture.executor, taskExecutor, createTestingPlanner(), Optional.of(createTestingV2Planner()), noopTracer(), new TaskManagerConfig(), false, new NodeMemoryConfig(), () -> {});
            ExchangeManagerRegistry exchangeManagerRegistry = new ExchangeManagerRegistry(OpenTelemetry.noop(), noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig());

            QueryContext mixedQuery = fixture.queryContext("mixed", DataSize.of(10, MEGABYTE).toBytes());
            TaskId v2TaskId = taskId("mixed", 0);
            mixedQuery.addV2TaskContext(new TaskStateMachine(v2TaskId, directExecutor()), ImmutableMap.of(), TEST_SESSION, () -> {}, true, true, BudgetMode.SPILL_AT_BUDGET);

            SqlTask v2Task = newSqlTask(v2TaskId, mixedQuery, factory, fixture.executor, exchangeManagerRegistry);
            SqlTask stockSiblingTask = newSqlTask(taskId("mixed", 1), mixedQuery, factory, fixture.executor, exchangeManagerRegistry);
            SqlTask doneTask = newSqlTask(taskId("mixed", 2), mixedQuery, factory, fixture.executor, exchangeManagerRegistry);
            doneTask.cancel();
            // a task of the V2 control plane, which the worker runs without a SqlTask
            V2WorkerTask controlledTask = newV2WorkerTask(taskId("mixed", 3), mixedQuery, factory, fixture.executor, exchangeManagerRegistry);

            QueryContext stockOnlyQuery = fixture.queryContext("stock_only", DataSize.of(10, MEGABYTE).toBytes());
            SqlTask stockOnlyTask = newSqlTask(taskId("stock_only", 0), stockOnlyQuery, factory, fixture.executor, exchangeManagerRegistry);
            assertEventually(() -> assertThat(doneTask.getTaskState().isDone()).isTrue());

            ManagedQuery grouped = getOnlyElement(NodeResourceController.activeV2Queries(List.of(stockSiblingTask, doneTask, v2Task, stockOnlyTask), List.of(controlledTask)));
            assertThat(grouped.queryId()).isEqualTo(new QueryId("mixed"));
            assertThat(grouped.budget()).isSameAs(mixedQuery.getDynamicQueryBudget().orElseThrow());
            assertThat(grouped.createdTime()).isEqualTo(v2Task.getTaskCreatedTime());

            grouped.failQuery().accept(new TrinoException(CLUSTER_OUT_OF_MEMORY, "killed"));
            assertEventually(() -> {
                assertThat(v2Task.getTaskState().isTerminatingOrDone()).isTrue();
                assertThat(stockSiblingTask.getTaskState().isTerminatingOrDone()).isTrue();
                assertThat(controlledTask.getTaskState().isTerminatingOrDone()).isTrue();
            });
            assertThat(stockOnlyTask.getTaskState()).isEqualTo(TaskState.RUNNING);
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    void testEvacuationRecoversStalledOwnerViaLiftPause()
            throws Exception
    {
        try (Fixture fixture = new Fixture("stalled-evac", kib(1000), kib(256))) {
            DynamicQueryBudget victimBudget = fixture.spillableQuery("victim", kib(900), 10, _ -> {});
            assertThat(victimBudget.tryReserve(taskId("victim", 0), "op", kib(300))).isTrue();

            AtomicInteger signals = new AtomicInteger();
            OwnerHandle handle = victimBudget.registerOwner(
                    new SimpleOwner(kib(300)),
                    (_, _) -> signals.incrementAndGet());

            // Peer pushes pool to 900 KiB >= 800 KiB (bytesToFree = 300 KiB == victimUsed) -> shrinks victim to 0.
            fixture.pool.reserve(taskId("peer", 0), "peer", kib(600));

            NodeResourceController controller = fixture.controller(V2PressureAction.EVACUATE, 0.80, 0.60);
            controller.reconcileNow();
            assertThat(victimBudget.budgetBytes()).isZero();
            assertThat(signals.get()).isEqualTo(1);

            ListenableFuture<Void> gate = victimBudget.whenAllowedToGrow();
            assertThat(gate.isDone()).isFalse();

            // Buggy owner reports 300 KiB reclaimable but returns 0 every pass until the guard trips.
            for (int pass = 1; pass <= MAX_ZERO_PROGRESS_ROUNDS; pass++) {
                handle.reclaimFinished(0);
            }
            assertThat(signals.get()).isEqualTo(MAX_ZERO_PROGRESS_ROUNDS);
            assertThat(victimBudget.budgetBytes()).isZero();
            assertThat(victimBudget.reclaimableBytes()).isZero();

            // Next controller pass sees reclaimable == 0 and lifts the controller-made pause cleanly.
            controller.reconcileNow();
            assertThat(victimBudget.budgetBytes()).isEqualTo(kib(300));
            assertThat(gate.get(10, SECONDS)).isNull();
            assertThat(signals.get()).isEqualTo(MAX_ZERO_PROGRESS_ROUNDS);
            handle.close();
        }
    }

    private static long kib(long kibibytes)
    {
        return DataSize.of(kibibytes, KILOBYTE).toBytes();
    }

    private static TaskId taskId(String queryId, int stageId)
    {
        return new TaskId(new StageId(queryId, stageId), 0, 0);
    }

    private static SettableFuture<Void> holdExecutor(ScheduledExecutorService executor)
            throws Exception
    {
        SettableFuture<Void> release = SettableFuture.create();
        SettableFuture<Void> held = SettableFuture.create();
        executor.execute(() -> {
            held.set(null);
            try {
                release.get(10, SECONDS);
            }
            catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        held.get(10, SECONDS);
        return release;
    }

    private static SqlTask newSqlTask(
            TaskId taskId,
            QueryContext queryContext,
            SqlTaskExecutionFactory factory,
            ScheduledExecutorService executor,
            ExchangeManagerRegistry exchangeManagerRegistry)
    {
        return createSqlTask(
                taskId,
                URI.create("fake://task/" + taskId),
                "fake",
                queryContext,
                noopTracer(),
                factory,
                executor,
                _ -> {},
                _ -> {},
                DataSize.of(1, MEGABYTE),
                DataSize.of(1, MEGABYTE),
                exchangeManagerRegistry,
                _ -> immediateFailedFuture(new UnsupportedOperationException()),
                Optional.empty(),
                new CounterStat());
    }

    private static V2WorkerTask newV2WorkerTask(
            TaskId taskId,
            QueryContext queryContext,
            SqlTaskExecutionFactory factory,
            ScheduledExecutorService executor,
            ExchangeManagerRegistry exchangeManagerRegistry)
    {
        return V2WorkerTask.create(
                taskId,
                URI.create("fake://task/" + taskId),
                "fake",
                queryContext,
                noopTracer(),
                factory,
                executor,
                DataSize.of(1, MEGABYTE),
                DataSize.of(1, MEGABYTE),
                exchangeManagerRegistry,
                ImmutableSet.of(),
                new V2WorkerTask.Listener()
                {
                    @Override
                    public void statusChanged() {}

                    @Override
                    public void partitionedSplitFinished(long splitWeight) {}
                },
                _ -> {});
    }

    private static final class Fixture
            implements AutoCloseable
    {
        private final MemoryPool pool;
        private final MaintenanceHeadroom headroom;
        private final ScheduledExecutorService executor;
        private final List<ManagedQuery> queries = new CopyOnWriteArrayList<>();
        private final AtomicReference<Runnable> boundHook = new AtomicReference<>();

        private Fixture(String name, long poolBytes, long headroomBytes)
        {
            this.pool = new MemoryPool(DataSize.ofBytes(poolBytes));
            this.headroom = new MaintenanceHeadroom(headroomBytes);
            this.executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-node-ctrl-" + name + "-%s"));
        }

        private QueryContext queryContext(String queryId, long maxUserMemoryBytes)
        {
            return new QueryContext(
                    new QueryId(queryId),
                    DataSize.ofBytes(maxUserMemoryBytes),
                    pool,
                    new TestingGcMonitor(),
                    directExecutor(),
                    DriverYieldScanner.NOOP,
                    executor,
                    DataSize.of(10, MEGABYTE),
                    new SpillSpaceTracker(DataSize.of(10, MEGABYTE)),
                    headroom);
        }

        private DynamicQueryBudget spillableBudget(String queryId, long maxUserMemoryBytes)
        {
            return queryBudget(queryId, maxUserMemoryBytes, BudgetMode.SPILL_AT_BUDGET);
        }

        private DynamicQueryBudget queryBudget(String queryId, long maxUserMemoryBytes, BudgetMode mode)
        {
            QueryContext query = queryContext(queryId, maxUserMemoryBytes);
            query.addV2TaskContext(new TaskStateMachine(taskId(queryId, 0), directExecutor()), ImmutableMap.of(), TEST_SESSION, () -> {}, true, true, mode);
            return query.getDynamicQueryBudget().orElseThrow();
        }

        private DynamicQueryBudget spillableQuery(String queryId, long maxUserMemoryBytes, long createdEpochSecond, Consumer<Throwable> failQuery)
        {
            return managedQuery(queryId, maxUserMemoryBytes, createdEpochSecond, BudgetMode.SPILL_AT_BUDGET, failQuery);
        }

        private DynamicQueryBudget managedQuery(String queryId, long maxUserMemoryBytes, long createdEpochSecond, BudgetMode mode, Consumer<Throwable> failQuery)
        {
            DynamicQueryBudget budget = queryBudget(queryId, maxUserMemoryBytes, mode);
            queries.add(new ManagedQuery(new QueryId(queryId), budget, Instant.ofEpochSecond(createdEpochSecond), failQuery));
            return budget;
        }

        private NodeResourceController controller(V2PressureAction pressureAction, double highWatermark, double lowWatermark)
        {
            return controller(pressureAction, 200, highWatermark, lowWatermark);
        }

        private NodeResourceController controller(V2PressureAction pressureAction, long reconcileIntervalMillis, double highWatermark, double lowWatermark)
        {
            return new NodeResourceController(pool, () -> queries, boundHook::set, _ -> {}, executor, pressureAction, reconcileIntervalMillis, highWatermark, lowWatermark);
        }

        @Override
        public void close()
        {
            executor.shutdownNow();
        }
    }

    private static final class SimpleOwner
            implements SpillableOwner
    {
        private volatile long reclaimable;

        private SimpleOwner(long reclaimable)
        {
            this.reclaimable = reclaimable;
        }

        @Override
        public long reclaimableBytes()
        {
            return reclaimable;
        }

        @Override
        public long reclaim(long targetBytes)
        {
            return 0;
        }
    }
}
