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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.AbstractFuture;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.units.DataSize;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.ReclaimPriority;
import io.trino.execution.v2.scheduler.DriverScheduler;
import io.trino.execution.v2.scheduler.DriverScheduler.DownstreamFinishedException;
import io.trino.memory.MemoryPool;
import io.trino.memory.QueryContext;
import io.trino.operator.DriverContext;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.PipelineContext;
import io.trino.operator.TaskContext;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spiller.SpillSpaceTracker;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.v2.V2DriverHarness.operator;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.values;
import static io.trino.execution.v2.memory.ReclaimPriority.ROUTINE;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
final class TestOperatorMemory
{
    private static final long POOL = DataSize.of(1, MEGABYTE).toBytes();
    private static final int STATE_POSITIONS = 64 * 1024;
    private static final long STATE = sizeOfLongArray(STATE_POSITIONS);
    private static final List<Page> INPUT = ImmutableList.of(new Page(createLongSequenceBlock(0, 4)), new Page(createLongSequenceBlock(4, 8)));

    @Test
    void testAcquireHeadroomUnwindPreservesFailureAndClosesRacedTicket()
            throws Exception
    {
        long headroomBytes = DataSize.of(128, KILOBYTE).toBytes();
        MemoryPool pool = new MemoryPool(DataSize.of(2, MEGABYTE));
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(headroomBytes);
        ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-v2-headroom-b1-%s"));
        try (FairScheduler scheduler = FairScheduler.newInstance(1)) {
            QueryContext queryContext = new QueryContext(
                    new QueryId("headroom_b1"),
                    DataSize.of(512, KILOBYTE),
                    pool,
                    new TestingGcMonitor(),
                    directExecutor(),
                    DriverYieldScanner.NOOP,
                    executor,
                    DataSize.of(10, MEGABYTE),
                    new SpillSpaceTracker(DataSize.of(10, MEGABYTE)),
                    headroom);
            TaskContext task = queryContext.addV2TaskContext(
                    new TaskStateMachine(new TaskId(new StageId("headroom_b1", 0), 0, 0), directExecutor()),
                    ImmutableMap.of(),
                    TEST_SESSION,
                    () -> {},
                    true,
                    true,
                    BudgetMode.SPILL_AT_BUDGET);

            // B1: early downstream finish (e.g. LIMIT) while queued for real MaintenanceHeadroom
            // must preserve DownstreamFinishedException rather than replacing it with CancellationException.
            try (MaintenanceHeadroom.Ticket held = headroom.acquire(headroomBytes, headroomBytes, ROUTINE).resultNow()) {
                assertThat(held.bytes()).isEqualTo(headroomBytes);
                DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
                SettableFuture<Void> downstreamFinished = SettableFuture.create();
                AtomicReference<BlockedReason> blockedReason = new AtomicReference<>();

                OperatorFactory op = operator(1, context -> new Operator()
                {
                    private final OperatorMemory memory = OperatorMemory.create(context);

                    @Override
                    public boolean process(Batch input, OperatorOutput output)
                    {
                        try (MaintenanceHeadroom.Ticket _ = memory.acquireHeadroom(DataSize.of(32, KILOBYTE).toBytes(), DataSize.of(64, KILOBYTE).toBytes())) {
                            throw new AssertionError("expected downstream finish");
                        }
                    }

                    @Override
                    public void close()
                    {
                        memory.close();
                    }
                });

                ListenableFuture<Void> done = scheduler.submit(scheduler.createGroup("downstream-stop"), 0, slot -> {
                    try (var control = new DriverScheduler(driver, slot, reason -> {
                        blockedReason.set(reason);
                        return () -> blockedReason.set(null);
                    }, _ -> {})) {
                        control.stopWhen(downstreamFinished);
                        Driver.run(driver, control, values(INPUT), ImmutableList.of(op), sink(2, _ -> _ -> true), Optional.empty(), () -> {});
                    }
                });

                assertEventually(() -> assertThat(blockedReason.get()).isEqualTo(MEMORY));
                downstreamFinished.set(null);
                assertThatThrownBy(() -> done.get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
            }
            assertThat(headroom.availableBytes()).isEqualTo(headroomBytes);

            // B1 observed failure variant: queued acquireHeadroom unwind preserves observed failure and recovers headroom.
            try (MaintenanceHeadroom.Ticket _ = headroom.acquire(headroomBytes, headroomBytes, ROUTINE).resultNow()) {
                DriverContext driver = task.addPipelineContext(1, true, true, false).addDriverContext();
                SettableFuture<Void> observedFailure = SettableFuture.create();
                AtomicReference<BlockedReason> blockedReason = new AtomicReference<>();

                OperatorFactory op = operator(1, context -> new Operator()
                {
                    private final OperatorMemory memory = OperatorMemory.create(context);

                    @Override
                    public boolean process(Batch input, OperatorOutput output)
                    {
                        context.observe(observedFailure);
                        try (MaintenanceHeadroom.Ticket _ = memory.acquireHeadroom(DataSize.of(32, KILOBYTE).toBytes(), DataSize.of(64, KILOBYTE).toBytes())) {
                            throw new AssertionError("expected observed failure");
                        }
                    }

                    @Override
                    public void close()
                    {
                        memory.close();
                    }
                });

                ListenableFuture<Void> done = scheduler.submit(scheduler.createGroup("observed-fail"), 0, slot -> {
                    try (var control = new DriverScheduler(driver, slot, reason -> {
                        blockedReason.set(reason);
                        return () -> blockedReason.set(null);
                    }, _ -> {})) {
                        Driver.run(driver, control, values(INPUT), ImmutableList.of(op), sink(2, _ -> _ -> true), Optional.empty(), () -> {});
                    }
                });

                assertEventually(() -> assertThat(blockedReason.get()).isEqualTo(MEMORY));
                IllegalStateException boom = new IllegalStateException("observed peer failure");
                observedFailure.setException(boom);
                assertThatThrownBy(() -> done.get(10, SECONDS)).hasCause(boom);
            }
            assertThat(headroom.availableBytes()).isEqualTo(headroomBytes);

            // Lost-cancel race on an interrupted thread must still close the raced ticket without leaking headroom.
            AtomicInteger racedTicketCloses = new AtomicInteger();
            ListenableFuture<MaintenanceHeadroom.Ticket> racedGrant = new AbstractFuture<>()
            {
                @Override
                public boolean cancel(boolean mayInterruptIfRunning)
                {
                    // Simulate grant racing with cancel while the thread interrupt flag is set.
                    Thread.currentThread().interrupt();
                    set(new SimpleTicket(128, racedTicketCloses::incrementAndGet));
                    return false;
                }
            };
            SpillRuntime racedRuntime = new SpillRuntime()
            {
                @Override
                public long maxHeadroomTicketBytes()
                {
                    return 1024;
                }

                @Override
                public ListenableFuture<MaintenanceHeadroom.Ticket> acquireHeadroom(long minBytes, long preferredBytes, ReclaimPriority priority)
                {
                    return racedGrant;
                }
            };
            DriverContext racedDriver = task.addPipelineContext(2, true, true, false).addDriverContext();
            AtomicReference<BlockedReason> racedBlocked = new AtomicReference<>();
            SettableFuture<DriverScheduler> controlRef = SettableFuture.create();
            ListenableFuture<Void> racedDone = scheduler.submit(scheduler.createGroup("raced-grant"), 0, slot -> {
                try (var control = new DriverScheduler(racedDriver, slot, reason -> {
                    racedBlocked.set(reason);
                    return () -> racedBlocked.set(null);
                }, _ -> {})) {
                    controlRef.set(control);
                    OperatorFactory op = operator(1, context -> new Operator()
                    {
                        private final OperatorMemory memory = OperatorMemory.create(context);

                        @Override
                        public boolean process(Batch input, OperatorOutput output)
                        {
                            try (MaintenanceHeadroom.Ticket _ = memory.acquireHeadroom(64, 128)) {
                                throw new AssertionError("expected cancellation");
                            }
                        }

                        @Override
                        public void close()
                        {
                            memory.close();
                        }
                    });
                    try {
                        Driver.run(racedDriver, control, values(INPUT), ImmutableList.of(op), sink(2, _ -> _ -> true), Optional.empty(), () -> {}, _ -> {}, racedRuntime);
                    }
                    finally {
                        Thread.interrupted();
                    }
                }
            });
            assertEventually(() -> assertThat(racedBlocked.get()).isEqualTo(MEMORY));
            controlRef.get(10, SECONDS).cancel();
            assertThatThrownBy(() -> racedDone.get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
            assertThat(racedTicketCloses).hasValue(1);
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testTryReserveSwitchesByBudgetMode()
            throws Exception
    {
        for (boolean failAtBudget : new boolean[] {false, true}) {
            SpillRuntime runtime = new SpillRuntime()
            {
                @Override
                public boolean failAtBudget()
                {
                    return failAtBudget;
                }
            };
            try (var harness = V2DriverHarness.create(DataSize.ofBytes(POOL));
                    var pressure = MemoryPressureFixture.peerLeaving(harness.task(), STATE / 2)) {
                DriverContext driver = harness.newDriver();
                AtomicBoolean tryResult = new AtomicBoolean();
                AtomicLong bytesAfterCall = new AtomicLong(-1);
                AtomicReference<BlockedReason> blockedReason = new AtomicReference<>();

                OperatorFactory op = operator(1, context -> new Operator()
                {
                    private final OperatorMemory memory = OperatorMemory.create(context);
                    private final OperatorMemory.Allocation state = memory.allocate("state");

                    @Override
                    public boolean process(Batch input, OperatorOutput output)
                    {
                        assertThat(state.tryReserve(128)).isTrue();
                        tryResult.set(state.tryReserve(STATE));
                        bytesAfterCall.set(state.bytes());
                        return false;
                    }

                    @Override
                    public void close()
                    {
                        memory.close();
                    }
                });

                ListenableFuture<Void> done = harness.scheduler().submit(harness.scheduler().createGroup("try-mode"), 0, slot -> {
                    try (var control = new DriverScheduler(driver, slot, reason -> {
                        blockedReason.set(reason);
                        return () -> blockedReason.set(null);
                    }, _ -> {})) {
                        Driver.run(driver, control, values(INPUT), ImmutableList.of(op), sink(2, _ -> _ -> true), Optional.empty(), () -> {}, _ -> {}, runtime);
                    }
                });

                if (failAtBudget) {
                    assertEventually(() -> assertThat(blockedReason.get()).isEqualTo(MEMORY));
                    pressure.relieve();
                }
                done.get(10, SECONDS);
                pressure.relieve();
                assertThat(tryResult.get()).isEqualTo(failAtBudget);
                assertThat(bytesAfterCall.get()).isEqualTo(failAtBudget ? STATE : 128);
                assertReleased(driver, harness);
            }
        }
    }

    private record SimpleTicket(long bytes, Runnable onClose)
            implements MaintenanceHeadroom.Ticket
    {
        @Override
        public void close()
        {
            onClose.run();
        }
    }

    // A 64 MiB cap gives the driver a 64 KiB band, so it could hold the spill's freed state.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testSelfSpillReleasesMemoryBeforeEndingRound(boolean unwind)
            throws Exception
    {
        long budgetBytes = DataSize.of(64, MEGABYTE).toBytes();
        long ownerBytes = DataSize.of(48, KILOBYTE).toBytes();
        long peerBytes = budgetBytes - DataSize.of(16, KILOBYTE).toBytes();
        MemoryPool pool = new MemoryPool(DataSize.of(128, MEGABYTE));
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(64, KILOBYTE).toBytes());
        ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-self-spill-unwind-%s"));
        try (FairScheduler scheduler = FairScheduler.newInstance(1)) {
            QueryContext queryContext = new QueryContext(
                    new QueryId("self_spill_unwind"),
                    DataSize.ofBytes(budgetBytes),
                    pool,
                    new TestingGcMonitor(),
                    directExecutor(),
                    DriverYieldScanner.NOOP,
                    executor,
                    DataSize.of(10, MEGABYTE),
                    new SpillSpaceTracker(DataSize.of(10, MEGABYTE)),
                    headroom);
            TaskId taskId = new TaskId(new StageId("self_spill_unwind", 0), 0, 0);
            TaskStateMachine stateMachine = new TaskStateMachine(taskId, directExecutor());
            TaskContext taskContext = queryContext.addV2TaskContext(stateMachine, ImmutableMap.of(), TEST_SESSION, () -> {}, true, true, BudgetMode.SPILL_AT_BUDGET);
            DynamicQueryBudget budget = queryContext.getDynamicQueryBudget().orElseThrow();
            PipelineContext pipeline = taskContext.addPipelineContext(0, true, true, false);
            DriverContext driver = pipeline.addDriverContext(0);

            SettableFuture<Void> spillIo = SettableFuture.create();
            SettableFuture<Void> downstreamFinished = SettableFuture.create();
            CountDownLatch inSelfSpill = new CountDownLatch(1);
            AtomicReference<BlockedReason> blockedReason = new AtomicReference<>();

            OperatorFactory selfSpiller = operator(1, context -> new Operator()
            {
                private final OperatorMemory memory = OperatorMemory.create(context);
                private final OperatorMemory.Allocation state = memory.allocate("state");
                private boolean spilled;

                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    if (!spilled) {
                        spilled = true;
                        assertThat(state.tryReserve(ownerBytes)).isTrue();
                        memory.spill(() -> {
                            inSelfSpill.countDown();
                            context.awaitSpillIo(spillIo);
                            state.release();
                        });
                    }
                    return true;
                }

                @Override
                public void close()
                {
                    memory.close();
                }
            });

            ListenableFuture<Void> done = scheduler.submit(scheduler.createGroup("self-unwind"), 0, slot -> {
                try (var control = new DriverScheduler(driver, slot, reason -> {
                    blockedReason.set(reason);
                    return () -> blockedReason.set(null);
                }, _ -> {})) {
                    control.stopWhen(downstreamFinished);
                    try {
                        Driver.run(driver, control, values(INPUT), ImmutableList.of(selfSpiller), sink(2, _ -> _ -> true), Optional.empty(), () -> {});
                    }
                    catch (DownstreamFinishedException expected) {
                        // Matches V2DriverSplitRunner: downstream finished is a clean stop.
                    }
                }
            });

            assertThat(inSelfSpill.await(10, SECONDS)).isTrue();
            assertEventually(() -> assertThat(blockedReason.get()).isEqualTo(MEMORY));

            // Peer reserves over hardCap while self-spill is active -> parks instead of throwing.
            ListenableFuture<Void> peerWait = budget.reserveOrWait(taskId, "peer", peerBytes);
            assertThat(peerWait.isDone()).isFalse();

            if (unwind) {
                // Unwind mid-spill: OperatorMemory.spill defers closing the mark until OperatorMemory.close frees state.
                downstreamFinished.set(null);
            }
            else {
                spillIo.set(null);
            }
            done.get(10, SECONDS);

            assertThat(peerWait.get(10, SECONDS)).isNull();
            assertThat(stateMachine.getState()).isEqualTo(TaskState.RUNNING);
            assertThat(stateMachine.getFailureCauses()).isEmpty();
            assertThat(budget.hasOutstandingReclaim()).isFalse();

            budget.free(taskId, "peer", peerBytes);
            assertThat(budget.usedBytes()).isZero();
            assertThat(pool.getReservedBytes()).isZero();
        }
        finally {
            executor.shutdownNow();
        }
    }

    private static void assertReleased(DriverContext driver, V2DriverHarness harness)
    {
        assertThat(driver.getV2Accounting().operators()).allSatisfy(operator -> assertThat(operator.operatorMemory().usedBytesOpaque()).isZero());
        harness.assertReservation(0);
    }
}
