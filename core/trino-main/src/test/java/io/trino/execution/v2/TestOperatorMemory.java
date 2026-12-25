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
import io.trino.ExceededMemoryLimitException;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.OrderByOperator.SpillPlan;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.ReclaimPriority;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.execution.v2.scheduler.DriverScheduler;
import io.trino.execution.v2.scheduler.DriverScheduler.DownstreamFinishedException;
import io.trino.execution.v2.spill.SpillRunDescriptor;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunHints;
import io.trino.execution.v2.spill.SpillRunReader;
import io.trino.execution.v2.spill.SpillRunWriter;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.memory.MemoryPool;
import io.trino.memory.QueryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.DriverContext;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.PagesIndex;
import io.trino.operator.PagesIndexOrdering;
import io.trino.operator.PipelineContext;
import io.trino.operator.TaskContext;
import io.trino.plugin.base.metrics.DurationTiming;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.v2.ExecutionContext.MEMORY_BUDGET_WAIT_TIME_METRIC;
import static io.trino.execution.v2.ExecutionContext.SPILL_HEADROOM_WAIT_TIME_METRIC;
import static io.trino.execution.v2.ExecutionContext.SPILL_IO_WAIT_TIME_METRIC;
import static io.trino.execution.v2.V2DriverHarness.collect;
import static io.trino.execution.v2.V2DriverHarness.operator;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.source;
import static io.trino.execution.v2.V2DriverHarness.values;
import static io.trino.execution.v2.memory.ReclaimPriority.EVACUATION;
import static io.trino.execution.v2.memory.ReclaimPriority.ROUTINE;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Math.toIntExact;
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
    private static final long SCRATCH = DataSize.of(300, KILOBYTE).toBytes();
    private static final List<Page> INPUT = ImmutableList.of(new Page(createLongSequenceBlock(0, 4)), new Page(createLongSequenceBlock(4, 8)));

    @Test
    void testReserveBeforeGrowth()
            throws Exception
    {
        AtomicBoolean allocated = new AtomicBoolean();
        try (var harness = V2DriverHarness.create(DataSize.ofBytes(POOL));
                var pressure = MemoryPressureFixture.peerLeaving(harness.task(), STATE / 2)) {
            OperatorFactory builder = operator(1, context -> new Operator()
            {
                private final OperatorMemory memory = OperatorMemory.create(context);
                private final OperatorMemory.Allocation state = memory.allocate("state");
                private long[] values;

                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    if (values == null) {
                        state.reserve(STATE);
                        values = new long[STATE_POSITIONS];
                        allocated.set(true);
                        state.set(sizeOf(values));
                    }
                    return true;
                }

                @Override
                public void finish(OperatorOutput output)
                {
                    values = null;
                    state.release();
                    memory.verifyReleased();
                }

                @Override
                public void close()
                {
                    memory.close();
                }
            });

            TestingExchangeDriver run = harness.submit(INPUT, ImmutableList.of(builder), _ -> _ -> true);
            // The reservation is charged and waits before the state grows
            run.assertBlocked(MEMORY);
            assertThat(run.operatorBytes(1)).isEqualTo(STATE);
            assertThat(allocated).isFalse();

            pressure.relieve();
            run.awaitSuccess();
            assertThat(allocated).isTrue();
            assertReleased(run.driver(), harness);
        }
    }

    @Test
    void testPressureReleasesIdleState()
            throws Exception
    {
        AtomicInteger relieved = new AtomicInteger();
        AtomicInteger unregisteredRuns = new AtomicInteger();
        try (var harness = V2DriverHarness.create(DataSize.ofBytes(POOL))) {
            // The upstream operator grows on the second page. The downstream
            // operator returned from the first page and keeps optional state.
            OperatorFactory grower = operator(1, context -> new Grower(context, POOL - STATE / 2));
            OperatorFactory cache = operator(2, context -> new Operator()
            {
                private final OperatorMemory memory = OperatorMemory.create(context);
                private final OperatorMemory.Allocation cache = memory.allocate("cache");
                private long[] values;

                {
                    memory.onPressure(() -> {
                        if (values != null) {
                            values = null;
                            cache.release();
                            relieved.incrementAndGet();
                        }
                    });
                    OperatorMemory closed = OperatorMemory.create(context);
                    closed.onPressure(unregisteredRuns::incrementAndGet);
                    closed.close();
                }

                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    if (values == null && relieved.get() == 0) {
                        cache.reserve(STATE);
                        values = new long[STATE_POSITIONS];
                        cache.set(sizeOf(values));
                    }
                    return output.emit(input);
                }

                @Override
                public void finish(OperatorOutput output)
                {
                    values = null;
                    cache.release();
                    memory.verifyReleased();
                }

                @Override
                public void close()
                {
                    memory.close();
                }
            });

            List<Page> output = runWithoutMemoryWait(harness, INPUT, ImmutableList.of(grower, cache));
            assertThat(relieved).hasValue(1);
            assertThat(unregisteredRuns).hasValue(0);
            assertThat(output).hasSize(2);
        }
    }

    @Test
    void testPressureKeepsStateOfSuspendedEmit()
            throws Exception
    {
        AtomicInteger skipped = new AtomicInteger();
        AtomicInteger relieved = new AtomicInteger();
        AtomicLong chargedWhileBlocked = new AtomicLong();
        AtomicBoolean readsSucceeded = new AtomicBoolean();
        try (var harness = V2DriverHarness.create(DataSize.ofBytes(POOL));
                var pressure = MemoryPressureFixture.peerLeaving(harness.task(), STATE + DataSize.of(200, KILOBYTE).toBytes())) {
            // Publish a page that aliases the operator's state. The consumer
            // waits for memory while this operator is suspended in emit.
            OperatorFactory owner = operator(1, context -> new Operator()
            {
                private final OperatorMemory memory = OperatorMemory.create(context);
                private final OperatorMemory.Allocation state = memory.allocate("state");
                private long[] values;
                private boolean emitting;

                {
                    memory.onPressure(() -> {
                        if (emitting) {
                            skipped.incrementAndGet();
                            chargedWhileBlocked.set(state.bytes());
                            return;
                        }
                        if (values != null) {
                            values = null;
                            state.release();
                            relieved.incrementAndGet();
                        }
                    });
                }

                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    state.reserve(STATE);
                    values = LongStream.range(0, STATE_POSITIONS).toArray();
                    state.set(sizeOf(values));
                    emitting = true;
                    try {
                        return output.emitPage(new Page(new LongArrayBlock(values.length, Optional.empty(), values)));
                    }
                    finally {
                        emitting = false;
                    }
                }

                @Override
                public void finish(OperatorOutput output)
                {
                    values = null;
                    state.release();
                    memory.verifyReleased();
                }

                @Override
                public void close()
                {
                    memory.close();
                }
            });
            OperatorFactory reader = operator(2, context -> new Operator()
            {
                private final OperatorMemory memory = OperatorMemory.create(context);
                private final OperatorMemory.Allocation scratch = memory.allocate("scratch");

                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    scratch.reserve(SCRATCH);
                    LongArrayBlock block = (LongArrayBlock) input.block(0);
                    boolean ordered = block.getPositionCount() == STATE_POSITIONS;
                    for (int position = 0; position < block.getPositionCount(); position++) {
                        ordered &= block.getLong(position) == position;
                    }
                    readsSucceeded.set(ordered);
                    scratch.release();
                    return true;
                }

                @Override
                public void finish(OperatorOutput output)
                {
                    memory.verifyReleased();
                }

                @Override
                public void close()
                {
                    memory.close();
                }
            });

            TestingExchangeDriver run = harness.submit(ImmutableList.of(INPUT.getFirst()), ImmutableList.of(owner, reader), _ -> _ -> true);
            run.assertBlocked(MEMORY);
            assertThat(skipped).hasValue(1);
            assertThat(chargedWhileBlocked).hasValue(STATE);
            assertThat(run.operatorBytes(1)).isEqualTo(STATE);
            assertThat(run.operatorBytes(2)).isEqualTo(SCRATCH);

            pressure.relieve();
            run.awaitSuccess();
            assertThat(readsSucceeded).isTrue();
            assertThat(relieved).hasValue(0);
            assertReleased(run.driver(), harness);
        }
    }

    @Test
    void testDetachedSelectionOfLargeBacking()
            throws Exception
    {
        // Each page selects one row of a backing larger than half the pool.
        // The source charges the backing only while its page is active.
        int backingPositions = 512 * 1024;
        List<Page> input = ImmutableList.of(selection(backingPositions, 1000), selection(backingPositions, 2000));
        assertThat(input.getFirst().getRetainedSizeInBytes()).isGreaterThan(4 * POOL);

        AtomicLong peakCharge = new AtomicLong();
        List<Long> kept = new CopyOnWriteArrayList<>();
        try (var harness = V2DriverHarness.create(DataSize.ofBytes(6 * POOL))) {
            OperatorFactory keeper = operator(1, context -> new Operator()
            {
                private final OperatorMemory memory = OperatorMemory.create(context);
                private final OperatorMemory.Allocation state = memory.allocate("state");
                private final List<Block> values = new ArrayList<>();

                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    // Stands in for the framework's detaching copy of a borrowed batch
                    Block detached = input.block(0).copyRegion(0, input.positionCount());
                    state.reserve(state.bytes() + detached.getRetainedSizeInBytes());
                    values.add(detached);
                    state.set(values.stream().mapToLong(Block::getRetainedSizeInBytes).sum());
                    peakCharge.accumulateAndGet(memory.bytes(), Math::max);
                    return true;
                }

                @Override
                public void finish(OperatorOutput output)
                {
                    values.forEach(value -> kept.add(((LongArrayBlock) value).getLong(0)));
                    values.clear();
                    state.release();
                    memory.verifyReleased();
                }

                @Override
                public void close()
                {
                    memory.close();
                }
            });

            runWithoutMemoryWait(harness, input, ImmutableList.of(keeper));
            assertThat(kept).containsExactly(1000L, 2000L);
            assertThat(peakCharge.get()).isPositive().isLessThan(1024);
        }
    }

    @Test
    void testVerifyReleasedReportsLeak()
            throws Exception
    {
        try (var harness = V2DriverHarness.create(DataSize.ofBytes(POOL))) {
            OperatorFactory leaker = operator(1, context -> new Operator()
            {
                private final OperatorMemory memory = OperatorMemory.create(context);
                private final OperatorMemory.Allocation leak = memory.allocate("leak");
                private final OperatorMemory.Allocation balanced = memory.allocate("balanced");

                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    leak.set(1000);
                    balanced.reserve(2000);
                    balanced.set(1500);
                    return true;
                }

                @Override
                public void finish(OperatorOutput output)
                {
                    balanced.release();
                    memory.verifyReleased();
                }

                @Override
                public void close()
                {
                    memory.close();
                }
            });

            TestingExchangeDriver run = harness.submit(INPUT, ImmutableList.of(leaker), _ -> _ -> true);
            assertThatThrownBy(() -> run.done().get(10, SECONDS))
                    .hasRootCauseInstanceOf(IllegalStateException.class)
                    .hasRootCauseMessage("Operator memory is not released: [leak=1000]");
            assertReleased(run.driver(), harness);
        }
    }

    @Test
    void testCancelDuringReservation()
            throws Exception
    {
        AtomicBoolean allocated = new AtomicBoolean();
        try (var harness = V2DriverHarness.create(DataSize.ofBytes(POOL));
                var pressure = MemoryPressureFixture.peerLeaving(harness.task(), STATE / 2)) {
            OperatorFactory builder = operator(1, context -> new Operator()
            {
                private final OperatorMemory memory = OperatorMemory.create(context);
                private final OperatorMemory.Allocation state = memory.allocate("state");

                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    state.reserve(STATE);
                    allocated.set(true);
                    return true;
                }

                @Override
                public void close()
                {
                    memory.close();
                }
            });

            TestingExchangeDriver run = harness.submit(INPUT, ImmutableList.of(builder), _ -> _ -> true);
            run.assertBlocked(MEMORY);
            assertThat(run.operatorBytes(1)).isEqualTo(STATE);
            run.cancel();
            assertThat(allocated).isFalse();
            pressure.assertOnlyPressureReserved();
            pressure.relieve();
            assertReleased(run.driver(), harness);
        }
    }

    @Test
    void testCancelDuringCharge()
            throws Exception
    {
        AtomicLong chargedAfterFailure = new AtomicLong(-1);
        try (var harness = V2DriverHarness.create(DataSize.ofBytes(POOL));
                var pressure = MemoryPressureFixture.peerLeaving(harness.task(), STATE / 2)) {
            OperatorFactory builder = operator(1, context -> new Operator()
            {
                private final OperatorMemory memory = OperatorMemory.create(context);

                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    try (var _ = memory.charge(STATE)) {
                        return true;
                    }
                    catch (RuntimeException failure) {
                        // The caller never received the charge, so it cannot close it
                        chargedAfterFailure.set(memory.bytes());
                        throw failure;
                    }
                }

                @Override
                public void close()
                {
                    memory.close();
                }
            });

            TestingExchangeDriver run = harness.submit(INPUT, ImmutableList.of(builder), _ -> _ -> true);
            run.assertBlocked(MEMORY);
            assertThat(run.operatorBytes(1)).isEqualTo(STATE);
            run.cancel();
            assertThat(chargedAfterFailure).hasValue(0);
            pressure.relieve();
            assertReleased(run.driver(), harness);
        }
    }

    @Test
    void testPressureHookMustNotWait()
            throws Exception
    {
        try (var harness = V2DriverHarness.create(DataSize.ofBytes(POOL))) {
            OperatorFactory grower = operator(1, context -> new Grower(context, POOL - STATE / 2));
            OperatorFactory waiter = operator(2, context -> new Operator()
            {
                private final OperatorMemory memory = OperatorMemory.create(context);
                private final OperatorMemory.Allocation cache = memory.allocate("cache");

                {
                    memory.onPressure(() -> cache.reserve(cache.bytes() + 1));
                }

                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    cache.reserve(STATE);
                    return output.emit(input);
                }

                @Override
                public void close()
                {
                    memory.close();
                }
            });

            TestingExchangeDriver run = harness.submit(INPUT, ImmutableList.of(grower, waiter), _ -> _ -> true);
            assertThatThrownBy(() -> run.done().get(10, SECONDS))
                    .hasRootCauseInstanceOf(IllegalStateException.class)
                    .hasRootCauseMessage("A memory pressure hook must not wait");
            assertReleased(run.driver(), harness);
        }
    }

    @Test
    void testAcquireHeadroomEnforcesInvariantsAndRecordsWaitMetrics()
            throws Exception
    {
        SettableFuture<MaintenanceHeadroom.Ticket> headroomGrant = SettableFuture.create();
        SettableFuture<Void> spillIo = SettableFuture.create();
        SettableFuture<Void> sourceGate = SettableFuture.create();
        CountDownLatch enteringSpillIo = new CountDownLatch(1);
        List<ReclaimPriority> requestedPriorities = new CopyOnWriteArrayList<>();
        AtomicInteger ticketCloses = new AtomicInteger();
        AtomicReference<DynamicQueryBudget.ReclaimSignal> signalRef = new AtomicReference<>();

        SpillRuntime spillRuntime = new SpillRuntime()
        {
            @Override
            public boolean failAtBudget()
            {
                return false;
            }

            @Override
            public long maxHeadroomTicketBytes()
            {
                return 1024;
            }

            @Override
            public ListenableFuture<MaintenanceHeadroom.Ticket> acquireHeadroom(long minBytes, long preferredBytes, ReclaimPriority priority)
            {
                requestedPriorities.add(priority);
                if (priority == EVACUATION) {
                    return headroomGrant;
                }
                return immediateFuture(new SimpleTicket(preferredBytes, ticketCloses::incrementAndGet));
            }
        };

        DriverScheduler.ReclaimCoordinator coordinator = (_, signal) -> {
            signalRef.set(signal);
            return new DynamicQueryBudget.OwnerHandle()
            {
                @Override
                public void reclaimFinished(long bytesFreed) {}

                @Override
                public void close() {}
            };
        };

        // Normal exit: headroom invariants (N3/N5), priority forwarding, and wait metrics merged after operator.close().
        try (var harness = V2DriverHarness.create(DataSize.ofBytes(POOL))) {
            DriverContext driver = harness.newDriver();
            TestingBlockedReason blockedReason = new TestingBlockedReason();

            EndpointFactory<Source> source = V2DriverHarness.source(context -> output -> {
                output.emitFinal(Batch.stable(INPUT.getFirst()));
                context.await(sourceGate, SOURCE);
            });
            OperatorFactory op = operator(1, context -> new Operator()
            {
                private final OperatorMemory memory = OperatorMemory.create(context);
                private final OperatorMemory.Allocation state = memory.allocate("state");
                private boolean hasState;

                {
                    memory.registerOwner(new SpillableOwner()
                    {
                        @Override
                        public long reclaimableBytes()
                        {
                            return hasState ? state.bytes() : 0;
                        }

                        @Override
                        public long reclaim(long targetBytes)
                        {
                            long before = state.bytes();
                            // N5: waiting for query memory inside a reclaim must fail fast.
                            assertThatThrownBy(() -> context.await(immediateVoidFuture(), MEMORY)).isInstanceOf(IllegalStateException.class);
                            try (MaintenanceHeadroom.Ticket ticket = memory.acquireHeadroom(64, 512)) {
                                assertThat(ticket.bytes()).isEqualTo(512);
                                // Growing memory, nesting headroom, or non-IO awaits must fail while holding headroom.
                                assertThatThrownBy(() -> state.reserve(before + 1)).isInstanceOf(IllegalStateException.class);
                                assertThatThrownBy(() -> state.tryReserve(before + 1)).isInstanceOf(IllegalStateException.class);
                                assertThatThrownBy(() -> state.set(before + 1)).isInstanceOf(IllegalStateException.class);
                                assertThatThrownBy(() -> memory.charge(1)).isInstanceOf(IllegalStateException.class);
                                assertThatThrownBy(() -> memory.acquireHeadroom(64, 64)).isInstanceOf(IllegalStateException.class);
                                assertThatThrownBy(() -> context.await(immediateVoidFuture(), SOURCE)).isInstanceOf(IllegalStateException.class);

                                // N3: non-growing/non-waiting calls, spill IO, and shrinking/releasing are permitted under headroom.
                                try (OperatorMemory.Charge _ = memory.charge(0)) {
                                    state.reserve(before);
                                }
                                enteringSpillIo.countDown();
                                context.awaitSpillIo(spillIo);
                                state.set(before - 16);
                                state.release();
                                hasState = false;
                                // Closing a ticket twice must be idempotent.
                                ticket.close();
                            }
                            return before;
                        }
                    });
                }

                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    assertThat(state.tryReserve(128)).isTrue();
                    hasState = true;
                    // Emitting while holding a routine headroom ticket must fail.
                    try (MaintenanceHeadroom.Ticket _ = memory.acquireHeadroom(64, 128)) {
                        assertThatThrownBy(() -> output.emit(input)).isInstanceOf(IllegalStateException.class);
                        assertThatThrownBy(() -> output.emitFinal(input)).isInstanceOf(IllegalStateException.class);
                    }
                    return output.emit(input);
                }

                @Override
                public void finish(OperatorOutput output)
                {
                    state.release();
                    memory.verifyReleased();
                }

                @Override
                public void close()
                {
                    memory.close();
                    context.setLatestMetrics(new Metrics(ImmutableMap.of("Custom count", new LongCount(7))));
                }
            });
            EndpointFactory<Sink> sink = sink(2, _ -> _ -> true);

            ListenableFuture<Void> done = harness.scheduler().submit(harness.scheduler().createGroup("driver"), 0, slot -> {
                try (var control = new DriverScheduler(driver, slot, blockedReason::block, _ -> {}, coordinator)) {
                    Driver.run(driver, control, source, ImmutableList.of(op), sink, Optional.empty(), () -> {}, _ -> {}, spillRuntime);
                }
            });

            assertEventually(() -> assertThat(blockedReason.get()).isEqualTo(SOURCE));
            signalRef.get().request(128, EVACUATION);
            assertEventually(() -> assertThat(blockedReason.get()).isEqualTo(MEMORY));
            harness.runPeer(() -> {});

            headroomGrant.set(new SimpleTicket(512, ticketCloses::incrementAndGet));
            assertThat(enteringSpillIo.await(10, SECONDS)).isTrue();
            assertEventually(() -> assertThat(blockedReason.get()).isEqualTo(MEMORY));
            harness.runPeer(() -> {});

            spillIo.set(null);
            assertEventually(() -> assertThat(blockedReason.get()).isEqualTo(SOURCE));
            sourceGate.set(null);
            done.get(10, SECONDS);

            assertThat(requestedPriorities).containsExactly(ROUTINE, EVACUATION);
            assertThat(ticketCloses).hasValue(2);
            var metrics = driver.getOperatorStats().get(1).getMetrics().getMetrics();
            assertThat(metrics).containsKey("Custom count");
            assertThat(((LongCount) metrics.get("Custom count")).getTotal()).isEqualTo(7);
            assertThat(((DurationTiming) metrics.get(SPILL_HEADROOM_WAIT_TIME_METRIC)).getDuration().toNanos()).isPositive();
            assertThat(((DurationTiming) metrics.get(SPILL_IO_WAIT_TIME_METRIC)).getDuration().toNanos()).isPositive();
            assertThat(metrics).doesNotContainKey(MEMORY_BUDGET_WAIT_TIME_METRIC);
            assertReleased(driver, harness);
        }

        // Fast-path in-memory run with no parks must emit none of the three wait metrics.
        try (var harness = V2DriverHarness.create(DataSize.ofBytes(POOL))) {
            TestingExchangeDriver run = harness.submit(INPUT, ImmutableList.of(operator(1, _ -> (input, output) -> output.emit(input))), _ -> _ -> true);
            run.awaitSuccess();
            var metrics = run.driver().getOperatorStats().get(1).getMetrics().getMetrics();
            assertThat(metrics).doesNotContainKeys(MEMORY_BUDGET_WAIT_TIME_METRIC, SPILL_HEADROOM_WAIT_TIME_METRIC, SPILL_IO_WAIT_TIME_METRIC);
        }

        // Failed exit and cancelled exit both merge nonzero budget wait metrics on close.
        for (boolean cancelExit : new boolean[] {false, true}) {
            try (var harness = V2DriverHarness.create(DataSize.ofBytes(POOL));
                    var pressure = MemoryPressureFixture.peerLeaving(harness.task(), STATE / 2)) {
                OperatorFactory op = operator(1, context -> new Operator()
                {
                    private final OperatorMemory memory = OperatorMemory.create(context);
                    private final OperatorMemory.Allocation state = memory.allocate("state");

                    @Override
                    public boolean process(Batch input, OperatorOutput output)
                    {
                        state.reserve(STATE);
                        throw new IllegalStateException("operator failure after budget wait");
                    }

                    @Override
                    public void close()
                    {
                        memory.close();
                    }
                });

                TestingExchangeDriver run = harness.submit(INPUT, ImmutableList.of(op), _ -> _ -> true);
                run.assertBlocked(MEMORY);
                if (cancelExit) {
                    run.cancel();
                    assertThatThrownBy(() -> run.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                    pressure.relieve();
                }
                else {
                    pressure.relieve();
                    assertThatThrownBy(() -> run.done().get(10, SECONDS)).hasCauseInstanceOf(IllegalStateException.class);
                }
                var metrics = run.driver().getOperatorStats().get(1).getMetrics().getMetrics();
                assertThat(metrics).containsKey(MEMORY_BUDGET_WAIT_TIME_METRIC);
                assertThat(((DurationTiming) metrics.get(MEMORY_BUDGET_WAIT_TIME_METRIC)).getDuration().toNanos()).isPositive();
                assertReleased(run.driver(), harness);
            }
        }
    }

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
                TestingBlockedReason blockedReason = new TestingBlockedReason();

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
                    try (var control = new DriverScheduler(driver, slot, blockedReason::block, _ -> {})) {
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
                TestingBlockedReason blockedReason = new TestingBlockedReason();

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
                    try (var control = new DriverScheduler(driver, slot, blockedReason::block, _ -> {})) {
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
            TestingBlockedReason racedBlocked = new TestingBlockedReason();
            SettableFuture<DriverScheduler> controlRef = SettableFuture.create();
            ListenableFuture<Void> racedDone = scheduler.submit(scheduler.createGroup("raced-grant"), 0, slot -> {
                try (var control = new DriverScheduler(racedDriver, slot, racedBlocked::block, _ -> {})) {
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
                TestingBlockedReason blockedReason = new TestingBlockedReason();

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
                    try (var control = new DriverScheduler(driver, slot, blockedReason::block, _ -> {})) {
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

    /// Forwards its input and grows its state before forwarding the second page.
    private static final class Grower
            implements Operator
    {
        private final OperatorMemory memory;
        private final OperatorMemory.Allocation state;
        private final long bytes;
        private int pages;
        private byte[] storage;

        private Grower(ExecutionContext context, long bytes)
        {
            memory = OperatorMemory.create(context);
            state = memory.allocate("grower");
            this.bytes = bytes;
        }

        @Override
        public boolean process(Batch input, OperatorOutput output)
        {
            if (++pages == 2) {
                state.reserve(bytes);
                storage = new byte[(int) bytes];
                state.set(sizeOf(storage));
            }
            return output.emit(input);
        }

        @Override
        public void finish(OperatorOutput output)
        {
            storage = null;
            state.release();
            memory.verifyReleased();
        }

        @Override
        public void close()
        {
            memory.close();
        }
    }

    @Test
    void testEndToEndBudgetSelfReclaimAndLiveEvacuation()
            throws Exception
    {
        long budgetBytes = DataSize.of(512, KILOBYTE).toBytes();
        long headroomBytes = DataSize.of(256, KILOBYTE).toBytes();
        long ownerChunk = DataSize.of(384, KILOBYTE).toBytes();
        long sourceChunk = DataSize.of(256, KILOBYTE).toBytes();

        MemoryPool pool = new MemoryPool(DataSize.of(2, MEGABYTE));
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(headroomBytes);
        ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-v2-e2e-%s"));
        try (FairScheduler scheduler = FairScheduler.newInstance(1)) {
            QueryContext queryContext = new QueryContext(
                    new QueryId("e2e"),
                    DataSize.ofBytes(budgetBytes),
                    pool,
                    new TestingGcMonitor(),
                    directExecutor(),
                    DriverYieldScanner.NOOP,
                    executor,
                    DataSize.of(10, MEGABYTE),
                    new SpillSpaceTracker(DataSize.of(10, MEGABYTE)),
                    headroom);
            TaskStateMachine stateMachine = new TaskStateMachine(new TaskId(new StageId("e2e", 0), 0, 0), directExecutor());
            TaskContext task = queryContext.addV2TaskContext(stateMachine, ImmutableMap.of(), TEST_SESSION, () -> {}, true, true, BudgetMode.SPILL_AT_BUDGET);
            DynamicQueryBudget budget = queryContext.getDynamicQueryBudget().orElseThrow();
            var fetchGate = RemoteExchange.fetchGateForTask(task);
            assertThat(fetchGate).isNotNull();
            assertThat(fetchGate.isOpen()).isTrue();
            DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();

            SettableFuture<Void> spillIo = SettableFuture.create();
            SettableFuture<Void> thirdBatchGate = SettableFuture.create();
            TestingBlockedReason blockedReason = new TestingBlockedReason();
            AtomicInteger delivered = new AtomicInteger();
            List<ReclaimPriority> reclaimPriorities = new CopyOnWriteArrayList<>();
            AtomicLong observedMaxTicket = new AtomicLong();

            EndpointFactory<Source> sourceFactory = source(context -> output -> {
                LocalMemoryContext sourceMemory = context.localMemoryContext();
                // Batch 1: owner fills 384 KiB inside the 512 KiB budget.
                output.emit(Batch.stable(INPUT.get(0)));

                // Batch 2: unspillable 256 KiB charge exceeds 512 KiB (384 + 256 > 512), triggering
                // self-reclaim on the same 1-slot driver via real DynamicQueryBudget + DriverScheduler.
                sourceMemory.setBytes(sourceChunk);
                try {
                    context.waitForMemory();
                }
                finally {
                    sourceMemory.setBytes(0);
                }
                output.emit(Batch.stable(INPUT.get(1)));

                // Wait for batch 3 while owner again holds 384 KiB.
                context.await(thirdBatchGate, SOURCE);
                output.emit(Batch.stable(INPUT.get(0)));
            });

            OperatorFactory ownerFactory = operator(1, context -> new Operator()
            {
                private final OperatorMemory memory = OperatorMemory.create(context);
                private final OperatorMemory.Allocation state = memory.allocate("state");
                private volatile long reclaimable;
                private int reclaims;

                {
                    observedMaxTicket.set(memory.maxHeadroomTicketBytes());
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
                            try (MaintenanceHeadroom.Ticket ticket = memory.acquireHeadroom(DataSize.of(64, KILOBYTE).toBytes(), DataSize.of(128, KILOBYTE).toBytes())) {
                                assertThat(ticket.bytes()).isEqualTo(DataSize.of(128, KILOBYTE).toBytes());
                                if (++reclaims == 1) {
                                    context.awaitSpillIo(spillIo);
                                }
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
                    assertThat(state.tryReserve(ownerChunk)).isTrue();
                    reclaimable = ownerChunk;
                    delivered.incrementAndGet();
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

            ListenableFuture<Void> done = scheduler.submit(scheduler.createGroup("e2e"), 0, slot -> {
                try (var control = new DriverScheduler(driver, slot, blockedReason::block, _ -> {})) {
                    Driver.run(driver, control, sourceFactory, ImmutableList.of(ownerFactory), sink(2, _ -> _ -> true), Optional.empty(), () -> {});
                }
            });

            // Self-reclaim parks on spillIo (under MEMORY) holding a real headroom ticket.
            assertEventually(() -> {
                assertThat(blockedReason.get()).isEqualTo(MEMORY);
                assertThat(headroom.availableBytes()).isEqualTo(headroomBytes - DataSize.of(128, KILOBYTE).toBytes());
            });
            spillIo.set(null);

            // Batch 2 completes and driver parks waiting for batch 3 while holding 384 KiB.
            assertEventually(() -> {
                assertThat(delivered).hasValue(2);
                assertThat(blockedReason.get()).isEqualTo(SOURCE);
                assertThat(budget.usedBytes()).isEqualTo(ownerChunk);
            });

            // Live evacuation: shrink budget to 0 while driver is parked on SOURCE.
            budget.setBudget(0, EVACUATION);
            assertThat(fetchGate.isOpen()).isFalse();
            ListenableFuture<Void> gateReopened = fetchGate.whenOpen();
            assertThat(gateReopened.isDone()).isFalse();
            assertEventually(() -> {
                assertThat(budget.usedBytes()).isZero();
                assertThat(blockedReason.get()).isEqualTo(SOURCE);
            });
            assertThat(reclaimPriorities).last().isEqualTo(EVACUATION);
            assertThat(headroom.availableBytes()).isEqualTo(headroomBytes);

            // Grow budget back and release batch 3: gate reopens and driver finishes cleanly.
            budget.setBudget(budgetBytes, ROUTINE);
            assertThat(fetchGate.isOpen()).isTrue();
            assertThat(gateReopened.isDone()).isTrue();
            thirdBatchGate.set(null);
            done.get(10, SECONDS);

            assertThat(observedMaxTicket).hasValue(headroomBytes);
            assertThat(delivered).hasValue(3);
            assertThat(budget.usedBytes()).isZero();
            assertThat(pool.getReservedBytes()).isZero();
            assertThat(headroom.availableBytes()).isEqualTo(headroomBytes);
            // S2: self-reclaim ran in-frame without parking the source on the budget, so no double counting.
            var sourceMetrics = driver.getOperatorStats().get(0).getMetrics().getMetrics();
            assertThat(sourceMetrics).doesNotContainKey(MEMORY_BUDGET_WAIT_TIME_METRIC);
            var ownerMetrics = driver.getOperatorStats().get(1).getMetrics().getMetrics();
            assertThat(((DurationTiming) ownerMetrics.get(SPILL_IO_WAIT_TIME_METRIC)).getDuration().toNanos()).isPositive();
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testEndToEndBudgetExhaustionFailsParkedDriver()
            throws Exception
    {
        long capBytes = DataSize.of(256, KILOBYTE).toBytes();
        long ownerBytes = DataSize.of(200, KILOBYTE).toBytes();
        long sourceBytes = DataSize.of(100, KILOBYTE).toBytes();

        MemoryPool pool = new MemoryPool(DataSize.of(2, MEGABYTE));
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(64, KILOBYTE).toBytes());
        ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-v2-exhaust-%s"));
        try (FairScheduler scheduler = FairScheduler.newInstance(1)) {
            QueryContext queryContext = new QueryContext(
                    new QueryId("exhaust"),
                    DataSize.ofBytes(capBytes),
                    pool,
                    new TestingGcMonitor(),
                    directExecutor(),
                    DriverYieldScanner.NOOP,
                    executor,
                    DataSize.of(10, MEGABYTE),
                    new SpillSpaceTracker(DataSize.of(10, MEGABYTE)),
                    headroom);
            TaskStateMachine stateMachine = new TaskStateMachine(new TaskId(new StageId("exhaust", 0), 0, 0), directExecutor());
            TaskContext task = queryContext.addV2TaskContext(stateMachine, ImmutableMap.of(), TEST_SESSION, () -> {}, true, true, BudgetMode.SPILL_AT_BUDGET);
            TaskStateMachine finishedTask = new TaskStateMachine(new TaskId(new StageId("exhaust", 0), 1, 0), directExecutor());
            queryContext.addV2TaskContext(finishedTask, ImmutableMap.of(), TEST_SESSION, () -> {}, true, true, BudgetMode.SPILL_AT_BUDGET);
            finishedTask.finished();
            DynamicQueryBudget budget = queryContext.getDynamicQueryBudget().orElseThrow();
            DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
            AtomicReference<DriverScheduler> controlRef = new AtomicReference<>();
            // Mirror V2DriverSplitRunner: failing the task cancels its running drivers.
            stateMachine.addStateChangeListener(state -> {
                if (state.isTerminatingOrDone()) {
                    DriverScheduler control = controlRef.get();
                    if (control != null) {
                        control.cancel();
                    }
                }
            });

            EndpointFactory<Source> sourceFactory = source(context -> output -> {
                LocalMemoryContext sourceMemory = context.localMemoryContext();
                output.emit(Batch.stable(INPUT.get(0)));
                // Exceeds 256 KiB cap (200 + 100 > 256); owner becomes pinned and frees 0.
                sourceMemory.setBytes(sourceBytes);
                try {
                    context.waitForMemory();
                }
                finally {
                    sourceMemory.setBytes(0);
                }
                output.emit(Batch.stable(INPUT.get(1)));
            });

            OperatorFactory pinnedOwner = operator(1, context -> new Operator()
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
                            // Owner is now pinned and can free nothing; reclaimFinished(0) must fail the task.
                            reclaimable = 0;
                            return 0;
                        }
                    });
                }

                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    assertThat(state.tryReserve(ownerBytes)).isTrue();
                    reclaimable = ownerBytes;
                    return output.emit(input);
                }

                @Override
                public void close()
                {
                    reclaimable = 0;
                    memory.close();
                }
            });

            ListenableFuture<Void> done = scheduler.submit(scheduler.createGroup("exhaust"), 0, slot -> {
                try (var control = new DriverScheduler(driver, slot, _ -> () -> {}, _ -> {})) {
                    controlRef.set(control);
                    if (stateMachine.getState().isTerminatingOrDone()) {
                        control.cancel();
                    }
                    Driver.run(driver, control, sourceFactory, ImmutableList.of(pinnedOwner), sink(2, _ -> _ -> true), Optional.empty(), () -> {});
                }
            });

            assertThatThrownBy(() -> done.get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
            assertThat(stateMachine.getState()).isEqualTo(TaskState.FAILING);
            assertThat(stateMachine.getFailureCauses()).anySatisfy(cause -> assertThat(cause).isInstanceOf(ExceededMemoryLimitException.class));
            assertThat(finishedTask.getState()).isEqualTo(TaskState.FINISHED);
            assertThat(finishedTask.getFailureCauses()).isEmpty();
            assertThat(budget.usedBytes()).isZero();
            assertThat(pool.getReservedBytes()).isZero();
            assertThat(headroom.availableBytes()).isEqualTo(DataSize.of(64, KILOBYTE).toBytes());

            // Unawaited over-cap charge (e.g. exchange callback) also fails the V2 task on exhaustion.
            TaskId unawaitedTaskId = new TaskId(new StageId("exhaust", 1), 0, 0);
            TaskStateMachine unawaitedTask = new TaskStateMachine(unawaitedTaskId, directExecutor());
            queryContext.addV2TaskContext(unawaitedTask, ImmutableMap.of(), TEST_SESSION, () -> {}, true, true, BudgetMode.SPILL_AT_BUDGET);
            AtomicLong callbackReclaimable = new AtomicLong(ownerBytes);
            try (DynamicQueryBudget.OwnerHandle owner = budget.registerOwner(new SpillableOwner()
            {
                @Override
                public long reclaimableBytes()
                {
                    return callbackReclaimable.get();
                }

                @Override
                public long reclaim(long targetBytes)
                {
                    return 0;
                }
            }, (_, _) -> {})) {
                assertThat(budget.tryReserve(unawaitedTaskId, "state", ownerBytes)).isTrue();
                // Over-cap charge whose returned future nobody waits on.
                budget.reserveOrWait(unawaitedTaskId, "exchange-callback", sourceBytes);
                callbackReclaimable.set(0);
                owner.reclaimFinished(0);
                assertThat(unawaitedTask.getState()).isEqualTo(TaskState.FAILING);
                assertThat(unawaitedTask.getFailureCauses()).anySatisfy(cause -> assertThat(cause).isInstanceOf(ExceededMemoryLimitException.class));
                budget.free(unawaitedTaskId, "exchange-callback", sourceBytes);
                budget.free(unawaitedTaskId, "state", ownerBytes);
            }
            assertThat(budget.usedBytes()).isZero();
            assertThat(pool.getReservedBytes()).isZero();
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testDownstreamFinishedReclaimUnwindReleasesBeforeEndingRound()
            throws Exception
    {
        long budgetBytes = DataSize.of(128, KILOBYTE).toBytes();
        long ownerBytes = DataSize.of(96, KILOBYTE).toBytes();
        long peerBytes = DataSize.of(64, KILOBYTE).toBytes();
        MemoryPool pool = new MemoryPool(DataSize.of(256, KILOBYTE));
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(64, KILOBYTE).toBytes());
        ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-op-mem-unwind-%s"));
        try (FairScheduler scheduler = FairScheduler.newInstance(1)) {
            QueryContext queryContext = new QueryContext(
                    new QueryId("unwind_limit"),
                    DataSize.ofBytes(budgetBytes),
                    pool,
                    new TestingGcMonitor(),
                    directExecutor(),
                    DriverYieldScanner.NOOP,
                    executor,
                    DataSize.of(10, MEGABYTE),
                    new SpillSpaceTracker(DataSize.of(10, MEGABYTE)),
                    headroom);
            TaskId taskId = new TaskId(new StageId("unwind_limit", 0), 0, 0);
            TaskStateMachine stateMachine = new TaskStateMachine(taskId, directExecutor());
            TaskContext taskContext = queryContext.addV2TaskContext(stateMachine, ImmutableMap.of(), TEST_SESSION, () -> {}, true, true, BudgetMode.SPILL_AT_BUDGET);
            DynamicQueryBudget budget = queryContext.getDynamicQueryBudget().orElseThrow();
            DriverContext driver = taskContext.addPipelineContext(0, true, true, false).addDriverContext();

            SettableFuture<Void> sourceGate = SettableFuture.create();
            SettableFuture<Void> spillIo = SettableFuture.create();
            SettableFuture<Void> downstreamFinished = SettableFuture.create();
            CountDownLatch inReclaim = new CountDownLatch(1);
            TestingBlockedReason blockedReason = new TestingBlockedReason();

            EndpointFactory<Source> sourceFactory = source(context -> output -> {
                output.emitFinal(Batch.stable(INPUT.getFirst()));
                context.await(sourceGate, SOURCE);
            });
            OperatorFactory spillingOwner = operator(1, context -> new Operator()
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
                            // Owner reports 0 while spilling and unwinds with DownstreamFinishedException mid-spill.
                            reclaimable = 0;
                            inReclaim.countDown();
                            context.awaitSpillIo(spillIo);
                            return 0;
                        }
                    });
                }

                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    assertThat(state.tryReserve(ownerBytes)).isTrue();
                    reclaimable = ownerBytes;
                    return output.emit(input);
                }

                @Override
                public void close()
                {
                    reclaimable = 0;
                    memory.close();
                }
            });

            ListenableFuture<Void> done = scheduler.submit(scheduler.createGroup("unwind"), 0, slot -> {
                try (var control = new DriverScheduler(driver, slot, blockedReason::block, _ -> {})) {
                    control.stopWhen(downstreamFinished);
                    try {
                        Driver.run(driver, control, sourceFactory, ImmutableList.of(spillingOwner), sink(2, _ -> _ -> true), Optional.empty(), () -> {});
                    }
                    catch (DownstreamFinishedException expected) {
                        // Matches V2DriverSplitRunner: downstream finished is a clean stop.
                    }
                }
            });

            assertEventually(() -> {
                assertThat(budget.usedBytes()).isEqualTo(ownerBytes);
                assertThat(blockedReason.get()).isEqualTo(SOURCE);
            });

            // Peer reservation pushes query over hardCap (96 + 64 = 160 KiB > 128 KiB), parking and signaling the owner.
            ListenableFuture<Void> peerWait = budget.reserveOrWait(taskId, "peer", peerBytes);
            assertThat(peerWait.isDone()).isFalse();
            assertThat(inReclaim.await(10, SECONDS)).isTrue();
            assertEventually(() -> assertThat(blockedReason.get()).isEqualTo(MEMORY));

            // Downstream LIMIT finishes while owner is mid-spill (reclaimable == 0): unwind must NOT report
            // reclaimFinished(0), and close() must release ownerBytes before unregistering the owner.
            downstreamFinished.set(null);
            done.get(10, SECONDS);

            assertThat(peerWait.get(10, SECONDS)).isNull();
            assertThat(stateMachine.getState()).isEqualTo(TaskState.RUNNING);
            assertThat(stateMachine.getFailureCauses()).isEmpty();
            assertThat(budget.hasOutstandingReclaim()).isFalse();

            budget.free(taskId, "peer", peerBytes);
            assertThat(budget.usedBytes()).isZero();
            assertThat(pool.getReservedBytes()).isZero();
            assertThat(headroom.availableBytes()).isEqualTo(DataSize.of(64, KILOBYTE).toBytes());
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testPeerReservationWaitsDuringSelfTriggeredOrderBySpill()
            throws Exception
    {
        long budgetBytes = DataSize.of(3, MEGABYTE).toBytes();
        long peerBytes = DataSize.of(2, MEGABYTE).toBytes();
        long headroomBytes = DataSize.of(16, MEGABYTE).toBytes();
        MemoryPool pool = new MemoryPool(DataSize.of(64, MEGABYTE));
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(headroomBytes);
        ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-self-spill-%s"));
        try (FairScheduler scheduler = FairScheduler.newInstance(1)) {
            QueryContext queryContext = new QueryContext(
                    new QueryId("self_spill"),
                    DataSize.ofBytes(budgetBytes),
                    pool,
                    new TestingGcMonitor(),
                    directExecutor(),
                    DriverYieldScanner.NOOP,
                    executor,
                    DataSize.of(64, MEGABYTE),
                    new SpillSpaceTracker(DataSize.of(64, MEGABYTE)),
                    headroom);
            TaskId taskId = new TaskId(new StageId("self_spill", 0), 0, 0);
            TaskStateMachine stateMachine = new TaskStateMachine(taskId, directExecutor());
            TaskContext taskContext = queryContext.addV2TaskContext(stateMachine, ImmutableMap.of(), TEST_SESSION, () -> {}, true, true, BudgetMode.SPILL_AT_BUDGET);
            DynamicQueryBudget budget = queryContext.getDynamicQueryBudget().orElseThrow();
            DriverContext driver = taskContext.addPipelineContext(0, true, true, false).addDriverContext();

            CountDownLatch inSelfSpill = new CountDownLatch(1);
            SettableFuture<Void> resumeSpill = SettableFuture.create();
            AtomicBoolean pausedOnce = new AtomicBoolean();
            AtomicInteger nextRunId = new AtomicInteger();
            Map<String, List<Page>> storedRuns = new ConcurrentHashMap<>();
            SpillStorage gatingStorage = new SpillStorage()
            {
                @Override
                public long writerSerdeBufferBytes(long pageBytes)
                {
                    return 0;
                }

                @Override
                public long readerSerdeBufferBytes(long pageBytes)
                {
                    return 0;
                }

                @Override
                public SpillRunWriter createRun(List<Type> types, long bufferBytes, SpillRunHints hints, ExecutionContext context)
                {
                    if (pausedOnce.compareAndSet(false, true)) {
                        inSelfSpill.countDown();
                        context.awaitSpillIo(resumeSpill);
                    }
                    List<Page> pages = new ArrayList<>();
                    return new SpillRunWriter()
                    {
                        private long rows;
                        private long bytes;

                        @Override
                        public void append(Page page)
                        {
                            pages.add(page);
                            rows += page.getPositionCount();
                            bytes += page.getSizeInBytes();
                        }

                        @Override
                        public long writtenDiskBytes()
                        {
                            return bytes;
                        }

                        @Override
                        public SpillRunHandle seal()
                        {
                            String id = "run-" + nextRunId.incrementAndGet();
                            storedRuns.put(id, List.copyOf(pages));
                            return new SpillRunHandle(id, rows, bytes, bytes, toIntExact(bytes));
                        }

                        @Override
                        public void close() {}
                    };
                }

                @Override
                public SpillRunReader openRun(SpillRunHandle handle, List<Type> types, long bufferBytes, ExecutionContext context)
                {
                    Iterator<Page> iterator = storedRuns.getOrDefault(handle.id(), List.of()).iterator();
                    return new SpillRunReader()
                    {
                        @Override
                        public Page nextPage()
                        {
                            return iterator.hasNext() ? iterator.next() : null;
                        }

                        @Override
                        public long readDiskBytes()
                        {
                            return 0;
                        }

                        @Override
                        public void close() {}
                    };
                }

                @Override
                public SpillRunReader openRunRange(SpillRunHandle handle, List<Type> types, long offset, long length, long bufferBytes, ExecutionContext context)
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public void deleteRun(SpillRunHandle handle)
                {
                    storedRuns.remove(handle.id());
                }

                @Override
                public void deleteTaskRuns(TaskId taskId)
                {
                    storedRuns.clear();
                }

                @Override
                public boolean isRemote(SpillRunHandle handle)
                {
                    return false;
                }

                @Override
                public int maxRemoteMergeFanIn()
                {
                    return Integer.MAX_VALUE;
                }

                @Override
                public List<SpillRunDescriptor> publishRuns(List<SpillRunHandle> handles, ExecutionContext context)
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public SpillRunHandle attachRun(SpillRunDescriptor descriptor, List<Type> types, TaskId taskId, AttachMode mode)
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public void deleteQueryRuns(QueryId queryId, Collection<String> publishedRemoteKeys)
                {
                    throw new UnsupportedOperationException();
                }
            };

            List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
            OrderingCompiler compiler = new OrderingCompiler(new TypeOperators());
            PagesIndexOrdering ordering = compiler.compilePagesIndexOrdering(ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST));
            PageWithPositionComparator comparator = compiler.compilePageWithPositionComparator(ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST));
            OperatorFactory sort = OrderByOperator.createOperatorFactory(
                    1,
                    new PlanNodeId("sort"),
                    types,
                    ordering,
                    new PagesIndex.TestingFactory(false),
                    Optional.of(new SpillPlan(gatingStorage, () -> comparator, 2)));

            int pageCount = 30;
            int rowsPerPage = 1024;
            ImmutableList.Builder<Page> inputPages = ImmutableList.builder();
            for (int page = pageCount - 1; page >= 0; page--) {
                int base = page * rowsPerPage;
                Block keys = createLongSequenceBlock(base, base + rowsPerPage);
                Block payload = createStringsBlock(LongStream.range(base, base + rowsPerPage).mapToObj(i -> "%0100d".formatted(i)).collect(toImmutableList()));
                Page built = new Page(keys, payload);
                built.compact();
                inputPages.add(built);
            }

            List<Page> output = new CopyOnWriteArrayList<>();
            ListenableFuture<Void> done = scheduler.submit(scheduler.createGroup("self-spill"), 0, slot -> {
                try (var control = new DriverScheduler(driver, slot, _ -> () -> {}, _ -> {})) {
                    Driver.run(driver, control, values(inputPages.build()), ImmutableList.of(sort), collect(2, output), Optional.empty(), () -> {});
                }
            });

            // Wait until OrderByOperator triggers its own spillRows(false), reporting reclaimable == 0 while still holding its index.
            assertThat(inSelfSpill.await(10, SECONDS)).isTrue();
            assertThat(budget.usedBytes()).isGreaterThan(DataSize.of(2, MEGABYTE).toBytes());

            // A peer reserving over hardCap while OrderByOperator is mid self-spill must park and succeed once the spill frees memory.
            ListenableFuture<Void> peerWait = budget.reserveOrWait(taskId, "peer", peerBytes);
            assertThat(peerWait.isDone()).isFalse();

            resumeSpill.set(null);
            assertThat(peerWait.get(10, SECONDS)).isNull();
            budget.free(taskId, "peer", peerBytes);

            done.get(10, SECONDS);
            assertThat(stateMachine.getState()).isEqualTo(TaskState.RUNNING);
            assertThat(stateMachine.getFailureCauses()).isEmpty();
            assertThat(output.stream().mapToInt(Page::getPositionCount).sum()).isEqualTo(pageCount * rowsPerPage);
            assertThat(budget.hasOutstandingReclaim()).isFalse();
            assertThat(budget.usedBytes()).isZero();
            assertThat(pool.getReservedBytes()).isZero();
            assertThat(headroom.availableBytes()).isEqualTo(headroomBytes);
            assertThat(storedRuns).isEmpty();
        }
        finally {
            executor.shutdownNow();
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
            TestingBlockedReason blockedReason = new TestingBlockedReason();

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
                try (var control = new DriverScheduler(driver, slot, blockedReason::block, _ -> {})) {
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

    @Test
    @Timeout(15)
    void testStalledOwnerResolvesDriverInsteadOfLivelocking()
            throws Exception
    {
        long budgetBytes = DataSize.of(100, KILOBYTE).toBytes();
        long holdBytes = DataSize.of(80, KILOBYTE).toBytes();
        long peerBytes = DataSize.of(50, KILOBYTE).toBytes();

        ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("v2-stalled-owner-%s"));
        try (FairScheduler scheduler = FairScheduler.newInstance(2)) {
            MemoryPool pool = new MemoryPool(DataSize.of(10, MEGABYTE));
            QueryId queryId = new QueryId("stalled_owner_over_cap");
            TaskId taskId = new TaskId(new StageId(queryId, 0), 0, 0);
            QueryContext queryContext = new QueryContext(
                    queryId,
                    DataSize.ofBytes(budgetBytes),
                    pool,
                    new TestingGcMonitor(),
                    directExecutor(),
                    DriverYieldScanner.NOOP,
                    executor,
                    DataSize.of(10, MEGABYTE),
                    new SpillSpaceTracker(DataSize.of(10, MEGABYTE)),
                    new MaintenanceHeadroom(DataSize.of(2, MEGABYTE).toBytes()));
            TaskStateMachine stateMachine = new TaskStateMachine(taskId, directExecutor());
            TaskContext taskContext = queryContext.addV2TaskContext(stateMachine, ImmutableMap.of(), TEST_SESSION, () -> {}, true, true, BudgetMode.SPILL_AT_BUDGET);
            DynamicQueryBudget budget = queryContext.getDynamicQueryBudget().orElseThrow();
            DriverContext driver = taskContext.addPipelineContext(0, true, true, false).addDriverContext();

            CountDownLatch holding = new CountDownLatch(1);
            SettableFuture<Void> releaseSource = SettableFuture.create();
            AtomicInteger reclaimCalls = new AtomicInteger();

            EndpointFactory<Source> source = source(context -> output -> {
                output.emitPage(INPUT.getFirst());
                context.await(releaseSource, SOURCE);
            });
            OperatorFactory buggyOwner = operator(1, context -> new Operator()
            {
                private final OperatorMemory memory = OperatorMemory.create(context);
                private final OperatorMemory.Allocation state = memory.allocate("buggy");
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
                            reclaimCalls.incrementAndGet();
                            return 0;
                        }
                    });
                }

                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    state.reserve(holdBytes);
                    reclaimable = holdBytes;
                    holding.countDown();
                    return true;
                }

                @Override
                public void close()
                {
                    memory.close();
                }
            });

            ListenableFuture<Void> done = scheduler.submit(scheduler.createGroup("stalled-driver"), 0, slot -> {
                try (var control = new DriverScheduler(driver, slot, _ -> () -> {}, _ -> {})) {
                    Driver.run(driver, control, source, ImmutableList.of(buggyOwner), sink(2, _ -> _ -> true), Optional.empty(), () -> {});
                }
            });

            assertThat(holding.await(10, SECONDS)).isTrue();
            ListenableFuture<Void> peerWait = budget.reserveOrWait(taskId, "peer", peerBytes);
            // Must fail via exhaustion after 8 zero-progress rounds instead of spinning forever.
            assertThatThrownBy(() -> peerWait.get(10, SECONDS))
                    .hasCauseInstanceOf(ExceededMemoryLimitException.class);
            assertThat(reclaimCalls.get()).isEqualTo(8);
            // DynamicQueryBudget.applyResolution fails reserveWaitFuture before invoking taskFailureHooks.
            assertEventually(() -> assertThat(stateMachine.getFailureCauses())
                    .singleElement()
                    .isInstanceOf(ExceededMemoryLimitException.class));

            releaseSource.set(null);
            assertThatThrownBy(() -> done.get(10, SECONDS))
                    .hasCauseInstanceOf(CancellationException.class);
            budget.free(taskId, "peer", peerBytes);
            assertThat(budget.usedBytes()).isZero();
            assertThat(pool.getReservedBytes()).isZero();
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testCoarseAllocationSuppressesWithinStepUpdates()
    {
        try (V2DriverHarness harness = V2DriverHarness.create(DataSize.of(16, MEGABYTE), TEST_SESSION, 1);
                MemoryPressureFixture pressure = MemoryPressureFixture.on(harness.task())) {
            DriverContext driver = harness.newDriver();
            AtomicInteger reserves = new AtomicInteger();
            pressure.onReserve(_ -> reserves.incrementAndGet());

            ExecutionContext context = V2DriverHarness.executionContext(driver, 0, new PlanNodeId("coarse"), "coarse", new DriverControl()
            {
                @Override
                public void checkpoint() {}

                @Override
                public void await(ListenableFuture<?> future, BlockedReason reason) {}

                @Override
                public void observe(ListenableFuture<?> future) {}
            });
            try (OperatorMemory memory = OperatorMemory.create(context)) {
                OperatorMemory.Allocation coarse = memory.allocateCoarse("table", 65_536);
                assertThat(coarse.bytes()).isZero();

                // First growth rounds up to 64 KiB in a single parent reserve.
                coarse.reserve(1_000);
                assertThat(coarse.bytes()).isEqualTo(65_536);
                assertThat(memory.bytes()).isEqualTo(65_536);
                assertThat(reserves.get()).isEqualTo(1);

                // Subsequent reserve/set changes inside [1, 65_536] do not touch the parent memory context.
                for (int bytes = 2_000; bytes <= 65_536; bytes += 2_000) {
                    coarse.reserve(bytes);
                    coarse.set(bytes - 500);
                }
                assertThat(reserves.get()).isEqualTo(1);
                assertThat(coarse.bytes()).isEqualTo(65_536);

                // Crossing 64 KiB advances one step to 128 KiB.
                coarse.set(65_537);
                assertThat(coarse.bytes()).isEqualTo(131_072);
                assertThat(reserves.get()).isEqualTo(2);

                // Releasing returns exact zero and passes verifyReleased.
                coarse.release();
                assertThat(coarse.bytes()).isZero();
                assertThat(memory.bytes()).isZero();
                memory.verifyReleased();
            }
            V2DriverHarness.closeLeaseAfterRelease(context);
            assertReleased(driver, harness);
        }
    }

    @Test
    void testDriverLeaseAbsorbsChurnAndYieldsSlackToPeer()
            throws Exception
    {
        DataSize cap = DataSize.of(32, MEGABYTE);
        AtomicInteger taggedCalls = new AtomicInteger();
        AtomicInteger untaggedReserves = new AtomicInteger();
        MemoryPool pool = new CountingMemoryPool(cap, taggedCalls, untaggedReserves);
        ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("lease-32m-%s"));
        try (FairScheduler scheduler = FairScheduler.newInstance(2)) {
            QueryId queryId = new QueryId("lease_32m");
            QueryContext queryContext = new QueryContext(
                    queryId,
                    cap,
                    pool,
                    new TestingGcMonitor(),
                    directExecutor(),
                    DriverYieldScanner.NOOP,
                    executor,
                    DataSize.of(1, GIGABYTE),
                    new SpillSpaceTracker(DataSize.of(1, GIGABYTE)),
                    new MaintenanceHeadroom(DataSize.of(4, MEGABYTE).toBytes()));
            TaskStateMachine stateMachine = new TaskStateMachine(new TaskId(new StageId(queryId, 0), 0, 0), directExecutor());
            TaskContext task = queryContext.addV2TaskContext(stateMachine, ImmutableMap.of(), TEST_SESSION, () -> {}, true, true, BudgetMode.SPILL_AT_BUDGET);
            PipelineContext pipeline = task.addPipelineContext(0, true, true, false);
            DriverContext driver = pipeline.addDriverContext();

            long step = 16 * 1024;
            int batches = 120;
            AtomicLong midRunDriverStatsBytes = new AtomicLong();
            AtomicLong midRunPipelineStatsBytes = new AtomicLong();
            AtomicLong midRunOperatorStatsBytes = new AtomicLong();
            SettableFuture<Void> holdingSlack = SettableFuture.create();
            SettableFuture<Void> proceed = SettableFuture.create();
            var operatorFactory = new OperatorFactory(1, new PlanNodeId("lease_probe"), "LeaseProbe", context -> new Operator()
            {
                private final OperatorMemory memory = OperatorMemory.create(context);
                private final OperatorMemory.Allocation state = memory.allocate("LeaseProbeState");
                private int count;

                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    // Oscillate across 120 batches inside the 32 MiB query cap so the driver lease absorbs churn.
                    state.reserve(step * 4);
                    if (++count == 60) {
                        midRunDriverStatsBytes.set(driver.getDriverStats().getUserMemoryReservation().toBytes());
                        midRunPipelineStatsBytes.set(pipeline.getPipelineStats().getUserMemoryReservation().toBytes());
                        midRunOperatorStatsBytes.set(context.stats().toOperatorStats().getUserMemoryReservation().toBytes());
                    }
                    state.set(step);
                    if (count == batches) {
                        holdingSlack.set(null);
                        while (!proceed.isDone()) {
                            context.checkpoint();
                            Thread.onSpinWait();
                        }
                    }
                    return true;
                }

                @Override
                public void finish(OperatorOutput output)
                {
                    state.release();
                    memory.verifyReleased();
                }

                @Override
                public void close()
                {
                    memory.close();
                }
            });
            List<Page> pages = IntStream.range(0, batches).mapToObj(i -> new Page(createLongsBlock(i))).toList();
            TestingExchangeDriver run = TestingExchangeDriver.submit(
                    scheduler,
                    driver,
                    values(pages),
                    ImmutableList.of(operatorFactory),
                    sink(2, _ -> _ -> true),
                    () -> {});

            holdingSlack.get(10, SECONDS);
            // Peer reserves close to the 32 MiB cap, requiring cooperative trim of the running driver's lease slack.
            LocalMemoryContext peer = task.aggregateUserMemoryContext().newLocalMemoryContext("PeerBurst");
            long peerTarget = cap.toBytes() - (128 * 1024);
            ListenableFuture<Void> peerWait = peer.setBytes(peerTarget);
            peerWait.get(10, SECONDS);
            assertThat(pool.getReservedBytes()).isLessThanOrEqualTo(cap.toBytes());
            peer.setBytes(0);
            peer.close();
            proceed.set(null);
            run.awaitSuccess();

            assertThat(taggedCalls.get()).isZero();
            // A 32 MiB cap grants up to a 1 MiB cushion, so 120 x 64 KiB oscillations need only a handful of pool reserves.
            assertThat(untaggedReserves.get()).isGreaterThan(0).isLessThan(15);
            assertThat(midRunDriverStatsBytes.get()).isGreaterThanOrEqualTo(step * 4);
            assertThat(midRunPipelineStatsBytes.get()).isGreaterThanOrEqualTo(step * 4);
            assertThat(midRunOperatorStatsBytes.get()).isEqualTo(step * 4);
            assertThat(driver.getOperatorStats().get(1).getPeakUserMemoryReservation().toBytes()).isEqualTo(step * 4);
            assertThat(pool.getReservedBytes()).isZero();
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testHotPathAvoidsPoolTagChurnWhileOomReportsTags()
            throws Exception
    {
        DataSize cap = DataSize.of(8, MEGABYTE);
        AtomicInteger taggedCalls = new AtomicInteger();
        AtomicInteger untaggedReserves = new AtomicInteger();
        MemoryPool pool = new CountingMemoryPool(cap, taggedCalls, untaggedReserves);
        ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("untagged-oom-%s"));
        try (FairScheduler scheduler = FairScheduler.newInstance(1)) {
            QueryId queryId = new QueryId("untagged_oom");
            QueryContext queryContext = new QueryContext(
                    queryId,
                    cap,
                    pool,
                    new TestingGcMonitor(),
                    directExecutor(),
                    DriverYieldScanner.NOOP,
                    executor,
                    DataSize.of(1, GIGABYTE),
                    new SpillSpaceTracker(DataSize.of(1, GIGABYTE)),
                    new MaintenanceHeadroom(0));
            TaskStateMachine stateMachine = new TaskStateMachine(new TaskId(new StageId(queryId, 0), 0, 0), directExecutor());
            TaskContext task = queryContext.addV2TaskContext(stateMachine, ImmutableMap.of(), TEST_SESSION, () -> {}, true, true, BudgetMode.FAIL_AT_BUDGET);
            PipelineContext pipeline = task.addPipelineContext(0, true, true, false);
            DriverContext driver = pipeline.addDriverContext();

            long liveBytes = 2L * 1024 * 1024;
            AtomicReference<Map<String, Long>> liveTags = new AtomicReference<>();
            var operatorFactory = new OperatorFactory(1, new PlanNodeId("hash_agg"), "HashAgg", context -> new Operator()
            {
                private final OperatorMemory memory = OperatorMemory.create(context);
                private final OperatorMemory.Allocation state = memory.allocate("HashAggState");

                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    state.reserve(liveBytes);
                    liveTags.set(pool.getTaggedMemoryAllocations(queryId));
                    // Crossing the hard cap triggers OOM diagnostics pulled on demand from live leases.
                    state.reserve(cap.toBytes() + 1024);
                    return true;
                }

                @Override
                public void close()
                {
                    memory.close();
                }
            });
            TestingExchangeDriver run = TestingExchangeDriver.submit(
                    scheduler,
                    driver,
                    values(ImmutableList.of(new Page(createLongsBlock(1)))),
                    ImmutableList.of(operatorFactory),
                    sink(2, _ -> _ -> true),
                    () -> {});

            assertThatThrownBy(() -> run.done().get(10, SECONDS))
                    .hasCauseInstanceOf(ExceededMemoryLimitException.class)
                    .hasMessageContaining("Top Consumers:")
                    .hasMessageContaining("HashAggState");
            assertThat(taggedCalls.get()).isZero();
            assertThat(untaggedReserves.get()).isGreaterThan(0);
            assertThat(liveTags.get()).containsEntry("HashAggState", liveBytes);
            assertThat(pool.getReservedBytes()).isZero();
            assertThat(pool.getTaggedMemoryAllocations(queryId)).isEmpty();
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testV2DriverRequiresAttachedTaskMemory()
    {
        DataSize cap = DataSize.of(16, MEGABYTE);
        MemoryPool pool = new MemoryPool(cap);
        ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("require-task-mem-%s"));
        try {
            QueryId queryId = new QueryId("require_task_mem");
            QueryContext queryContext = new QueryContext(
                    queryId,
                    cap,
                    pool,
                    new TestingGcMonitor(),
                    directExecutor(),
                    DriverYieldScanner.NOOP,
                    executor,
                    DataSize.of(1, GIGABYTE),
                    new SpillSpaceTracker(DataSize.of(1, GIGABYTE)),
                    new MaintenanceHeadroom(0));
            TaskStateMachine stateMachine = new TaskStateMachine(new TaskId(new StageId(queryId, 0), 0, 0), directExecutor());
            TaskContext stockTask = queryContext.addTaskContext(stateMachine, ImmutableMap.of(), TEST_SESSION, () -> {}, true, true);
            DriverContext driver = stockTask.addPipelineContext(0, true, true, false).addDriverContext();

            assertThatThrownBy(() -> Driver.run(
                    driver,
                    V2DriverHarness.syncControl(),
                    values(ImmutableList.of()),
                    ImmutableList.of(),
                    sink(1, _ -> _ -> true),
                    Optional.empty(),
                    () -> {}))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("V2 task is missing attached V2TaskMemory");
        }
        finally {
            executor.shutdownNow();
        }
    }

    private static final class CountingMemoryPool
            extends MemoryPool
    {
        private final AtomicInteger taggedCalls;
        private final AtomicInteger untaggedReserves;

        private CountingMemoryPool(DataSize size, AtomicInteger taggedCalls, AtomicInteger untaggedReserves)
        {
            super(size);
            this.taggedCalls = taggedCalls;
            this.untaggedReserves = untaggedReserves;
        }

        @Override
        public ListenableFuture<Void> reserve(TaskId taskId, String allocationTag, long bytes)
        {
            taggedCalls.incrementAndGet();
            return super.reserve(taskId, allocationTag, bytes);
        }

        @Override
        public boolean tryReserve(TaskId taskId, String allocationTag, long bytes)
        {
            taggedCalls.incrementAndGet();
            return super.tryReserve(taskId, allocationTag, bytes);
        }

        @Override
        public void free(TaskId taskId, String allocationTag, long bytes)
        {
            taggedCalls.incrementAndGet();
            super.free(taskId, allocationTag, bytes);
        }

        @Override
        public ListenableFuture<Void> reserve(TaskId taskId, long bytes)
        {
            untaggedReserves.incrementAndGet();
            return super.reserve(taskId, bytes);
        }

        @Override
        public boolean tryReserve(TaskId taskId, long bytes)
        {
            untaggedReserves.incrementAndGet();
            return super.tryReserve(taskId, bytes);
        }
    }

    private static Page selection(int backingPositions, int position)
    {
        long[] values = LongStream.range(0, backingPositions).toArray();
        return new Page(new LongArrayBlock(backingPositions, Optional.empty(), values).getRegion(position, 1));
    }

    private static List<Page> runWithoutMemoryWait(V2DriverHarness harness, List<Page> input, List<OperatorFactory> operators)
            throws Exception
    {
        DriverContext driver = harness.newDriver();
        List<Page> output = new CopyOnWriteArrayList<>();
        var source = values(input);
        var sinkFactory = sink(operators.size() + 1, _ -> TestingBatches.collectPages(output));
        harness.scheduler().submit(harness.scheduler().createGroup("driver"), 0, slot -> {
            try (var control = new DriverScheduler(driver, slot, reason -> {
                assertThat(reason).isNotEqualTo(MEMORY);
                return () -> {};
            }, _ -> {})) {
                Driver.run(driver, control, source, operators, sinkFactory, Optional.empty(), () -> {});
            }
        }).get(10, SECONDS);
        assertReleased(driver, harness);
        return output;
    }

    private static void assertReleased(DriverContext driver, V2DriverHarness harness)
    {
        assertThat(driver.getV2Accounting().operators()).allSatisfy(operator -> assertThat(operator.operatorMemory().usedBytesOpaque()).isZero());
        harness.assertReservation(0);
    }
}
