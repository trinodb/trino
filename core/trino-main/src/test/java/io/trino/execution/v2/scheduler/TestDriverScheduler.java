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
package io.trino.execution.v2.scheduler;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.AbstractFuture;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.executor.TaskHandle;
import io.trino.execution.executor.dedicated.ThreadPerDriverTaskExecutor;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.executor.scheduler.Group;
import io.trino.execution.v2.Batch;
import io.trino.execution.v2.Driver;
import io.trino.execution.v2.DriverControl;
import io.trino.execution.v2.EndpointFactory;
import io.trino.execution.v2.ExecutionContext;
import io.trino.execution.v2.Operator;
import io.trino.execution.v2.OperatorFactory;
import io.trino.execution.v2.OperatorMemory;
import io.trino.execution.v2.OperatorOutput;
import io.trino.execution.v2.Sink;
import io.trino.execution.v2.Source;
import io.trino.execution.v2.TestingBlockedReason;
import io.trino.execution.v2.V2DriverAccounting;
import io.trino.execution.v2.V2DriverHarness;
import io.trino.execution.v2.V2OperatorStats;
import io.trino.execution.v2.memory.DriverMemoryLease;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.memory.MemoryPool;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.DriverContext;
import io.trino.operator.DriverStats;
import io.trino.operator.OperatorStats;
import io.trino.operator.PipelineContext;
import io.trino.operator.TaskContext;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.Page;
import io.trino.spi.StorageReads;
import io.trino.spi.UncheckedCloseable;
import io.trino.spi.connector.ConnectorPageSink;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.MoreFutures.toListenableFuture;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.executor.TestingTaskMemory.NO_TASK_MEMORY;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.FAIL_AT_BUDGET;
import static io.trino.execution.v2.memory.ReclaimPriority.EVACUATION;
import static io.trino.execution.v2.memory.ReclaimPriority.ROUTINE;
import static io.trino.operator.OperatorContext.CPU_TIME_DISTRIBUTION_METRIC;
import static io.trino.operator.OperatorContext.INPUT_ROWS_DISTRIBUTION_METRIC;
import static io.trino.operator.OperatorContext.SCHEDULED_TIME_DISTRIBUTION_METRIC;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.util.EmbedVersion.testingVersionEmbedder;
import static java.lang.Math.toIntExact;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

@Timeout(30)
public class TestDriverScheduler
{
    private static final long POOL_BYTES = 1024;
    private static final ThreadMXBean THREADS = ManagementFactory.getThreadMXBean();

    private final ScheduledExecutorService scheduledExecutor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-scheduler-%s"));
    private final TaskContext task = V2DriverHarness.v2TaskContext(directExecutor(), scheduledExecutor, testSessionBuilder().build(), DataSize.ofBytes(POOL_BYTES));
    private final DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
    private final FairScheduler scheduler = FairScheduler.newInstance(1);
    private final ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, 1, 1, true, DataSize.ofBytes(POOL_BYTES));
    private final TaskHandle handle = executor.addTask(task.getTaskId(), () -> 0, 1, new Duration(1, SECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

    @AfterEach
    public void tearDown()
    {
        executor.stop();
        scheduledExecutor.shutdownNow();
    }

    @Test
    public void testAppendFailureWakesDriverWaitingForMemory()
            throws Exception
    {
        TestingPageSink sink = new TestingPageSink();
        LocalMemoryContext pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        try {
            pressure.setBytes(1);
            ListenableFuture<Void> result = submit(new TestingSplit(sink::write));
            assertBlocked(MEMORY);
            assertThat(task.getQueryContext().getMemoryPool().getFreeBytes()).isZero();
            assertPeerProgress();

            RuntimeException failure = new RuntimeException("append failed");
            sink.append.completeExceptionally(failure);
            assertThatThrownBy(() -> result.get(10, SECONDS)).cause().isSameAs(failure);
            assertThat(sink.aborts).isOne();
            assertThat(sink.finishes).isZero();
            assertThat(sink.blockedAtAbort).isTrue();
            assertThat(task.getQueryContext().getUserMemoryReservation()).isOne();
        }
        finally {
            pressure.close();
        }
        assertReleased();
    }

    @Test
    public void testAppendSuccessDoesNotGrantMemory()
            throws Exception
    {
        TestingPageSink sink = new TestingPageSink();
        ListenableFuture<Void> result;
        DriverStats before;
        LocalMemoryContext pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        try {
            pressure.setBytes(1);
            result = submit(new TestingSplit(sink::write));
            assertBlocked(MEMORY);
            before = driver.getDriverStats();
            assertThat(before.getTotalCpuTime().roundTo(NANOSECONDS)).isPositive();
            assertThat(before.getTotalScheduledTime().roundTo(NANOSECONDS)).isPositive();

            sink.append.complete(null);
            assertPeerProgress();
            assertThat(result.isDone()).isFalse();
            assertThat(driver.getV2Accounting().operators().getFirst().memoryBlockedFuture().isDone()).isFalse();
            assertThat(driver.getMemoryUsage()).isEqualTo(sink.getMemoryUsage());
            assertThat(driver.getDriverStats().getTotalScheduledTime()).isEqualTo(before.getTotalScheduledTime());
            assertThat(driver.getDriverStats().getTotalCpuTime()).isEqualTo(before.getTotalCpuTime());
        }
        finally {
            pressure.close();
        }
        result.get(10, SECONDS);
        assertThat(sink.finishes).isOne();
        assertThat(sink.aborts).isZero();
        DriverStats after = driver.getDriverStats();
        assertThat(after.getTotalCpuTime().roundTo(NANOSECONDS)).isGreaterThan(before.getTotalCpuTime().roundTo(NANOSECONDS));
        assertThat(after.getTotalScheduledTime().roundTo(NANOSECONDS)).isGreaterThan(before.getTotalScheduledTime().roundTo(NANOSECONDS));
        assertThat(after.getTotalBlockedTime().roundTo(NANOSECONDS)).isPositive();
        assertThat(driver.getPipelineContext().getPipelineStats().getTotalCpuTime()).isEqualTo(after.getTotalCpuTime());
        assertReleased();
    }

    @ParameterizedTest
    @EnumSource(BlockedReason.class)
    public void testCancelWhileBlocked(BlockedReason reason)
            throws Exception
    {
        SettableFuture<Void> dependency = SettableFuture.create();
        SettableFuture<Void> append = SettableFuture.create();
        TestingSplit split = new TestingSplit(context -> {
            context.observe(append);
            context.await(dependency, reason);
            throw new AssertionError("resumed ordinary work");
        });
        ListenableFuture<Void> result = submit(split);
        assertBlocked(reason);
        split.close();
        split.close();
        assertThatThrownBy(() -> result.get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
        assertReleased();

        assertThat(append.setException(new RuntimeException("late failure"))).isTrue();
        assertThat(dependency.set(null)).isTrue();
        assertPeerProgress();
        assertReleased();
    }

    @Test
    public void testCancelledDriverLeavesRunningWorkCharged()
            throws Exception
    {
        InFlightWork work = new InFlightWork(task);
        CountDownLatch claimed = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        MemoryPool pool = task.getQueryContext().getMemoryPool();
        TaskId peer = new TaskId(new StageId("peer", 0), 0, 0);
        AtomicInteger lastValue = new AtomicInteger();
        TestingSplit split = new TestingSplit(context -> {
            context.localMemoryContext().setBytes(1);
            ListenableFuture<Void> write = work.<Void>trySubmit("spill", POOL_BYTES - 1, scheduledExecutor, () -> {
                Page page = new Page(createLongSequenceBlock(1, 24));
                assertThat(page.getRetainedSizeInBytes()).isLessThanOrEqualTo(POOL_BYTES - 1);
                claimed.countDown();
                release.await();
                lastValue.set(toIntExact(BIGINT.getLong(page.getBlock(0), page.getPositionCount() - 1)));
                return null;
            }).orElseThrow();
            try {
                context.await(write, OPERATOR);
                throw new AssertionError("published a cancelled write");
            }
            finally {
                write.cancel(false);
            }
        });

        try {
            ListenableFuture<Void> result = submit(split);
            assertThat(claimed.await(10, SECONDS)).isTrue();
            assertBlocked(OPERATOR);
            assertThat(pool.getFreeBytes()).isZero();
            assertPeerProgress();
            split.close();
            assertThatThrownBy(() -> result.get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);

            assertThat(driver.getMemoryUsage()).isZero();
            assertThat(pool.getTaskMemoryReservations()).containsOnlyKeys(task.getTaskId());
            assertThat(task.getQueryContext().getUserMemoryReservation()).isEqualTo(POOL_BYTES - 1);
            assertThat(work.helperCpuNanos()).hasValue(0);
            assertThat(pool.tryReserve(peer, "peer", 2)).isFalse();
            assertPeerProgress();
        }
        finally {
            release.countDown();
        }

        // Run behind the released worker on the same single-thread executor.
        scheduledExecutor.submit(() -> {}).get(10, SECONDS);
        assertThat(lastValue.get()).isEqualTo(23);
        assertThat(work.helperCpuNanos().orElseThrow()).isPositive();
        assertReleased();
        assertThat(pool.tryReserve(peer, "peer", POOL_BYTES)).isTrue();
        assertThat(pool.getFreeBytes()).isZero();
        pool.free(peer, "peer", POOL_BYTES);
        assertThat(pool.getFreeBytes()).isEqualTo(POOL_BYTES);
    }

    @Test
    public void testPauseAtCheckpointAndResumeFromWait()
            throws Exception
    {
        DriverGate gate = new DriverGate();
        InFlightWork work = new InFlightWork(task);
        BlockingQueue<Runnable> reads = new LinkedBlockingQueue<>();
        AtomicInteger outputs = new AtomicInteger();
        Page retained = new Page(createLongSequenceBlock(0, 7));
        long readBytes = POOL_BYTES - retained.getRetainedSizeInBytes();
        ListenableFuture<Void> first = submit(new TestingSplit(context -> {
            DriverControl control = gate.bind(context.control());
            context.localMemoryContext().setBytes(retained.getRetainedSizeInBytes());
            ListenableFuture<Integer> read = work.trySubmit("read", readBytes, reads::add, () -> 7).orElseThrow();
            control.await(read, SOURCE);
            outputs.addAndGet(retained.getPositionCount() + getFutureValue(read));
        }));
        assertBlocked(SOURCE);
        gate.pause();
        MemoryPool pool = task.getQueryContext().getMemoryPool();
        assertThat(pool.getFreeBytes()).isZero();
        reads.remove().run();
        assertBlocked(OPERATOR);

        DriverContext other = task.addPipelineContext(1, false, true, false).addDriverContext();
        TestingSplit second = new TestingSplit(other, context -> {
            gate.bind(context.control()).checkpoint();
            outputs.incrementAndGet();
        });
        ListenableFuture<Void> secondResult = executor.enqueueSplits(handle, true, ImmutableList.of(second)).getFirst();
        assertEventually(new Duration(10, SECONDS), () -> assertThat(executor.getBlockedSplits()).isEqualTo(2));
        assertPeerProgress();
        assertThat(outputs.get()).isZero();

        // Only the settled read has returned its bytes. The parked driver's page is still live.
        TaskId peer = new TaskId(new StageId("peer", 0), 0, 0);
        assertThat(driver.getMemoryUsage()).isEqualTo(retained.getRetainedSizeInBytes());
        assertThat(pool.tryReserve(peer, "peer", readBytes + 1)).isFalse();
        AtomicInteger peerRows = new AtomicInteger();
        scheduler.submit(scheduler.createGroup("reader"), 0, _ -> {
            assertThat(pool.tryReserve(peer, "peer", readBytes)).isTrue();
            try {
                assertThat(pool.getFreeBytes()).isZero();
                Page page = new Page(createLongSequenceBlock(0, 16));
                assertThat(page.getRetainedSizeInBytes()).isLessThanOrEqualTo(readBytes);
                peerRows.addAndGet(page.getPositionCount());
            }
            finally {
                pool.free(peer, "peer", readBytes);
            }
        }).get(10, SECONDS);
        assertThat(peerRows.get()).isEqualTo(16);

        gate.resume();
        first.get(10, SECONDS);
        secondResult.get(10, SECONDS);
        assertThat(outputs.get()).isEqualTo(15);
        assertReleased();
    }

    @Test
    public void testFailureWhilePaused()
    {
        DriverGate gate = new DriverGate();
        gate.pause();
        SettableFuture<Void> append = SettableFuture.create();
        ListenableFuture<Void> result = submit(new TestingSplit(context -> {
            DriverControl control = gate.bind(context.control());
            control.observe(append);
            control.checkpoint();
            throw new AssertionError("resumed while paused");
        }));
        assertBlocked(OPERATOR);
        RuntimeException failure = new RuntimeException("append failed");
        append.setException(failure);
        assertThatThrownBy(() -> result.get(10, SECONDS)).cause().isSameAs(failure);
        gate.resume();
        assertReleased();
    }

    @Test
    public void testRemoveTaskWhileBlocked()
    {
        SettableFuture<Void> dependency = SettableFuture.create();
        submit(new TestingSplit(context -> context.await(dependency, MEMORY)));
        assertBlocked(MEMORY);
        executor.removeTask(handle);
        assertEventually(new Duration(10, SECONDS), this::assertReleased);
        assertThat(dependency.set(null)).isTrue();
        assertReleased();
    }

    @Test
    public void testStorageReadAfterCancelledWait()
    {
        SettableFuture<Void> dependency = SettableFuture.create();
        AtomicInteger readsWhileCleaningUp = new AtomicInteger(-1);
        submit(new TestingSplit(context -> {
            try {
                context.await(dependency, MEMORY);
            }
            finally {
                try (StorageReads.Read _ = StorageReads.start(1)) {
                    readsWhileCleaningUp.set(executor.getStorageReads());
                }
            }
        }));
        assertBlocked(MEMORY);
        executor.removeTask(handle);
        assertEventually(new Duration(10, SECONDS), this::assertReleased);
        assertThat(readsWhileCleaningUp.get()).isZero();
        assertThat(executor.getStorageReads()).isZero();
    }

    @Test
    public void testCheckpointGivesUpSlotTakenBackByStorageRead()
            throws Exception
    {
        CountDownLatch readFinished = new CountDownLatch(1);
        CountDownLatch slotTakenBack = new CountDownLatch(1);
        CountDownLatch readerReleased = new CountDownLatch(1);
        CountDownLatch checkpointAllowed = new CountDownLatch(1);
        ListenableFuture<Void> reader = submit(new TestingSplit(_ -> {
            try (StorageReads.Read _ = StorageReads.start(1)) {
                awaitUninterruptibly(readFinished);
            }
            slotTakenBack.countDown();
            awaitUninterruptibly(readerReleased);
        }));
        try {
            assertEventually(new Duration(10, SECONDS), () -> assertThat(executor.getStorageReads()).isOne());

            DriverContext other = task.addPipelineContext(1, false, true, false).addDriverContext();
            ListenableFuture<Void> computing = executor.enqueueSplits(handle, true, ImmutableList.of(new TestingSplit(other, context -> {
                readFinished.countDown();
                awaitUninterruptibly(checkpointAllowed);
                context.checkpoint();
                assertThat(readerReleased.getCount())
                        .describedAs("Kept running beside the reader while another split waited")
                        .isZero();
            }))).getFirst();
            slotTakenBack.await();
            assertThat(executor.getConcurrencyControlAvailableSlots()).isEqualTo(-1);

            Group waitingGroup = scheduler.createGroup("waiting");
            ListenableFuture<Void> waiting = scheduler.submit(waitingGroup, 0, _ -> {});
            assertEventually(new Duration(10, SECONDS), () -> assertThat(scheduler.getTasks(waitingGroup)).containsExactly(0));

            checkpointAllowed.countDown();
            assertEventually(new Duration(10, SECONDS), () -> assertThat(executor.getConcurrencyControlAvailableSlots()).isZero());
            readerReleased.countDown();
            reader.get(10, SECONDS);
            computing.get(10, SECONDS);
            waiting.get(10, SECONDS);
        }
        finally {
            readFinished.countDown();
            checkpointAllowed.countDown();
            readerReleased.countDown();
        }
        assertReleased();
    }

    @Test
    public void testCancelAtCheckpoint()
    {
        ListenableFuture<Void> result = submit(new TestingSplit(context -> {
            context.checkpoint();
            ((DriverScheduler) context.control()).cancel();
            context.checkpoint();
            throw new AssertionError("continued after cancellation");
        }));
        assertThatThrownBy(() -> result.get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
        assertReleased();
    }

    @Test
    public void testFailureDuringRegistration()
    {
        RuntimeException failure = new RuntimeException("append failed");
        SettableFuture<Void> append = SettableFuture.create();
        ListenableFuture<Void> grant = new AbstractFuture<>()
        {
            @Override
            public void addListener(Runnable listener, Executor executor)
            {
                append.setException(failure);
                super.addListener(listener, executor);
            }
        };
        ListenableFuture<Void> result = submit(new TestingSplit(context -> {
            context.observe(append);
            context.await(grant, MEMORY);
        }));
        assertThatThrownBy(() -> result.get(10, SECONDS)).cause().isSameAs(failure);
        assertThat(grant.isDone()).isFalse();
        assertReleased();
    }

    @Test
    public void testCompletedFailure()
    {
        RuntimeException failure = new RuntimeException("failed before await");
        ListenableFuture<Void> result = submit(new TestingSplit(context -> context.await(immediateFailedFuture(failure), OPERATOR)));
        assertThatThrownBy(() -> result.get(10, SECONDS)).cause().isSameAs(failure);
        assertReleased();
    }

    @ParameterizedTest
    @EnumSource(BlockedReason.class)
    public void testReclaimWhileParkedOnAllWaitReasons(BlockedReason reason)
            throws Exception
    {
        SettableFuture<Void> dependency = SettableFuture.create();
        SettableFuture<Void> spillIo = SettableFuture.create();
        CountDownLatch inFirstReclaim = new CountDownLatch(1);
        CountDownLatch secondReclaimDone = new CountDownLatch(1);
        AtomicReference<Thread> driverThread = new AtomicReference<>();
        List<String> events = new CopyOnWriteArrayList<>();
        List<Long> finishedTotals = new CopyOnWriteArrayList<>();
        AtomicReference<DynamicQueryBudget.ReclaimSignal> signalRef = new AtomicReference<>();

        DriverScheduler.ReclaimCoordinator coordinator = (_, signal) -> {
            signalRef.set(signal);
            return new DynamicQueryBudget.OwnerHandle()
            {
                @Override
                public void reclaimFinished(long bytesFreed)
                {
                    finishedTotals.add(bytesFreed);
                }

                @Override
                public void close() {}
            };
        };

        TestingBlockedReason blockedReason = new TestingBlockedReason();
        ListenableFuture<Void> result = submitWithCoordinator(coordinator, blockedReason, context -> {
            driverThread.set(Thread.currentThread());
            AtomicInteger calls = new AtomicInteger();
            try (UncheckedCloseable _ = context.control().onReclaim(context.stats(), new SpillableOwner()
            {
                @Override
                public long reclaimableBytes()
                {
                    return 512;
                }

                @Override
                public long reclaim(long targetBytes)
                {
                    assertThat(Thread.currentThread()).isSameAs(driverThread.get());
                    int call = calls.incrementAndGet();
                    events.add("reclaim-" + call + ":" + targetBytes + ":" + context.control().reclaimPriority());
                    if (call == 1) {
                        inFirstReclaim.countDown();
                        // Nested maintenance wait inside reclaim must not re-enter reclaim and must release the slot.
                        context.awaitSpillIo(spillIo);
                        return 128;
                    }
                    secondReclaimDone.countDown();
                    return 64;
                }
            })) {
                context.await(dependency, reason);
                assertThat(context.control().reclaimPriority()).isEqualTo(ROUTINE);
            }
        });

        assertEventually(new Duration(10, SECONDS), () -> {
            assertThat(blockedReason.get()).isEqualTo(reason);
            assertThat(driver.isFullyBlocked()).isTrue();
        });
        assertPeerProgress();
        assertThat(signalRef.get()).isNotNull();

        // Wake the parked driver to reclaim at EVACUATION priority.
        signalRef.get().request(128, EVACUATION);
        assertThat(inFirstReclaim.await(10, SECONDS)).isTrue();
        assertEventually(new Duration(10, SECONDS), () -> {
            assertThat(blockedReason.get()).isEqualTo(MEMORY);
            assertThat(driver.isFullyBlocked()).isTrue();
        });
        assertPeerProgress();

        // A second request arriving while parked in spill IO must not re-enter reclaim or spuriously wake IO.
        signalRef.get().request(256, ROUTINE);
        assertPeerProgress();
        assertThat(events).containsExactly("reclaim-1:128:EVACUATION");

        // Completing spill IO finishes reclaim 1, notifies coordinator, services reclaim 2, then re-parks on dependency.
        spillIo.set(null);
        assertThat(secondReclaimDone.await(10, SECONDS)).isTrue();
        assertEventually(new Duration(10, SECONDS), () -> {
            assertThat(blockedReason.get()).isEqualTo(reason);
            assertThat(driver.isFullyBlocked()).isTrue();
        });
        assertPeerProgress();
        assertThat(events).containsExactly("reclaim-1:128:EVACUATION", "reclaim-2:256:ROUTINE");
        assertThat(finishedTotals).containsExactly(128L, 64L);
        assertThat(result.isDone()).isFalse();

        dependency.set(null);
        result.get(10, SECONDS);
        assertReleased();
    }

    @Test
    public void testMemoryWaitRunsPressureBeforeReclaimBeforeParking()
            throws Exception
    {
        List<String> events = new CopyOnWriteArrayList<>();
        List<Long> finishedTotals = new CopyOnWriteArrayList<>();
        AtomicInteger blockedCalls = new AtomicInteger();
        AtomicReference<DynamicQueryBudget.ReclaimSignal> signalRef = new AtomicReference<>();

        DriverScheduler.ReclaimCoordinator coordinator = (_, signal) -> {
            signalRef.set(signal);
            return new DynamicQueryBudget.OwnerHandle()
            {
                @Override
                public void reclaimFinished(long bytesFreed)
                {
                    finishedTotals.add(bytesFreed);
                }

                @Override
                public void close() {}
            };
        };

        ListenableFuture<Void> result = scheduler.submit(scheduler.createGroup("direct"), 0, slot -> {
            try (DriverScheduler control = new DriverScheduler(driver, slot, _ -> {
                blockedCalls.incrementAndGet();
                return () -> {};
            }, _ -> {}, coordinator);
                    DriverMemoryLease lease = task.getV2TaskMemory().newDriverLease(control::isHoldingHeadroom)) {
                V2DriverAccounting accounting = new V2DriverAccounting(driver, lease);
                driver.setV2Accounting(accounting);
                control.bindMemoryLease(lease);
                V2OperatorStats operator = accounting.addOperator(0, new PlanNodeId("writer"), Optional.empty(), "Writer");
                SettableFuture<Void> memoryWait = SettableFuture.create();
                try (UncheckedCloseable _ = control.onMemoryPressure(operator, () -> events.add("pressure"));
                        UncheckedCloseable _ = control.onReclaim(operator, new SpillableOwner()
                        {
                            @Override
                            public long reclaimableBytes()
                            {
                                return 0;
                            }

                            @Override
                            public long reclaim(long targetBytes)
                            {
                                events.add("reclaim:" + targetBytes);
                                memoryWait.set(null);
                                return 0;
                            }
                        })) {
                    // Simulate reserveOrWait signaling the same driver before context.waitForMemory().
                    signalRef.get().request(512, EVACUATION);
                    control.await(memoryWait, MEMORY);
                }
            }
            finally {
                driver.finished();
            }
        });

        result.get(10, SECONDS);
        assertThat(events).containsExactly("pressure", "reclaim:512");
        assertThat(finishedTotals).containsExactly(0L);
        assertThat(blockedCalls).hasValue(0);
        assertReleased();
    }

    /// A memory wait runs the pressure hook and a source wait the idle hook
    @ParameterizedTest
    @EnumSource(names = {"MEMORY", "SOURCE"})
    public void testHookCheckpointLeavesReclaimToTheWait(BlockedReason reason)
            throws Exception
    {
        List<String> events = new CopyOnWriteArrayList<>();
        AtomicReference<DynamicQueryBudget.ReclaimSignal> signalRef = new AtomicReference<>();
        ListenableFuture<Void> result = submitWithCoordinator((_, signal) -> {
            signalRef.set(signal);
            return null;
        }, new TestingBlockedReason(), context -> {
            DriverControl control = context.control();
            SettableFuture<Void> wait = SettableFuture.create();
            Runnable hook = () -> {
                signalRef.get().request(64, EVACUATION);
                control.checkpoint();
                events.add("hook");
            };
            try (UncheckedCloseable _ = control.onMemoryPressure(context.stats(), hook);
                    UncheckedCloseable _ = control.onIdle(context.stats(), new Duration(10, MILLISECONDS), hook);
                    UncheckedCloseable _ = control.onReclaim(context.stats(), new SpillableOwner()
                    {
                        @Override
                        public long reclaimableBytes()
                        {
                            return 64;
                        }

                        @Override
                        public long reclaim(long targetBytes)
                        {
                            context.awaitSpillIo(immediateVoidFuture());
                            events.add("reclaim");
                            wait.set(null);
                            return 64;
                        }
                    })) {
                context.await(wait, reason);
            }
        });

        result.get(10, SECONDS);
        assertThat(events).containsExactly("hook", "reclaim");
        assertReleased();
    }

    @Test
    public void testReadyInputProofWaitsForReclaim()
            throws Exception
    {
        List<String> events = new CopyOnWriteArrayList<>();
        SettableFuture<Void> proof = SettableFuture.create();
        AtomicReference<DynamicQueryBudget.ReclaimSignal> signalRef = new AtomicReference<>();
        EndpointFactory<Source> source = new EndpointFactory<>(0, new PlanNodeId("src"), "TestSource", context -> _ -> {
            signalRef.get().request(64, EVACUATION);
            context.checkpoint();
            throw new AssertionError("resumed source after proof");
        });
        OperatorFactory pruned = new OperatorFactory(1, new PlanNodeId("pruned"), "TestPruned", context -> {
            context.pruneInputWhen(proof);
            return (input, output) -> output.emit(input);
        });
        OperatorFactory spilling = new OperatorFactory(2, new PlanNodeId("spilling"), "TestSpilling", context -> new Operator()
        {
            private final OperatorMemory memory = OperatorMemory.create(context);

            {
                memory.registerOwner(new SpillableOwner()
                {
                    @Override
                    public long reclaimableBytes()
                    {
                        return 64;
                    }

                    @Override
                    public long reclaim(long targetBytes)
                    {
                        return memory.spill(() -> {
                            events.add("spill");
                            proof.set(null);
                            context.checkpoint();
                            context.awaitSpillIo(immediateVoidFuture());
                            events.add("spilled");
                            return 64;
                        });
                    }
                });
            }

            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                throw new AssertionError("unexpected input");
            }

            @Override
            public void finish(OperatorOutput output)
            {
                events.add("finish");
            }

            @Override
            public void close()
            {
                memory.close();
            }
        });
        EndpointFactory<Sink> sink = new EndpointFactory<>(3, new PlanNodeId("snk"), "TestSink", _ -> _ -> true);

        scheduler.submit(scheduler.createGroup("proof"), 0, slot -> {
            try (DriverScheduler control = new DriverScheduler(driver, slot, _ -> () -> {}, _ -> {}, (_, signal) -> {
                signalRef.set(signal);
                return null;
            })) {
                Driver.run(driver, control, source, ImmutableList.of(pruned, spilling), sink, Optional.empty(), () -> {});
            }
            finally {
                driver.finished();
            }
        }).get(10, SECONDS);

        // An unwound spill would stay pending and start again
        assertThat(events).containsExactly("spill", "spilled", "finish");
        assertReleased();
    }

    @Test
    public void testCheckpointYieldsAfterTheQuantum()
            throws Exception
    {
        CountDownLatch running = new CountDownLatch(1);
        AtomicBoolean peerRan = new AtomicBoolean();
        ListenableFuture<Void> result = submit(new TestingSplit(context -> {
            running.countDown();
            while (!peerRan.get()) {
                context.checkpoint();
            }
        }));
        assertThat(running.await(10, SECONDS)).isTrue();
        // The driver holds the only slot, so the peer runs only once it yields
        scheduler.submit(scheduler.createGroup("peer"), 0, _ -> peerRan.set(true)).get(10, SECONDS);
        result.get(10, SECONDS);
        assertReleased();
    }

    @Test
    public void testCheckpointServicesPendingReclaimAndUnregistersOnClose()
            throws Exception
    {
        List<String> events = new ArrayList<>();
        AtomicInteger unregistered = new AtomicInteger();
        AtomicLong finishedTotal = new AtomicLong(-1);
        AtomicReference<DynamicQueryBudget.ReclaimSignal> signalRef = new AtomicReference<>();

        DriverScheduler.ReclaimCoordinator coordinator = (_, signal) -> {
            signalRef.set(signal);
            return new DynamicQueryBudget.OwnerHandle()
            {
                @Override
                public void reclaimFinished(long bytesFreed)
                {
                    finishedTotal.set(bytesFreed);
                }

                @Override
                public void close()
                {
                    unregistered.incrementAndGet();
                }
            };
        };

        ListenableFuture<Void> result = submitWithCoordinator(coordinator, new TestingBlockedReason(), context -> {
            DriverControl control = context.control();
            try (UncheckedCloseable _ = control.onReclaim(context.stats(), new SpillableOwner()
            {
                @Override
                public long reclaimableBytes()
                {
                    return 64;
                }

                @Override
                public long reclaim(long targetBytes)
                {
                    events.add("reclaim:" + targetBytes);
                    return 64;
                }
            })) {
                try (UncheckedCloseable _ = control.enterHeadroom()) {
                    signalRef.get().request(64, EVACUATION);
                    // While holding headroom, checkpoint must defer reclaim.
                    control.checkpoint();
                    assertThat(events).isEmpty();
                }
                control.checkpoint();
                assertThat(events).containsExactly("reclaim:64");
            }
            assertThat(unregistered).hasValue(1);
            signalRef.get().request(64, EVACUATION);
            control.checkpoint();
            assertThat(events).containsExactly("reclaim:64");
        });

        result.get(10, SECONDS);
        assertThat(finishedTotal).hasValue(64L);
        assertReleased();
    }

    @Test
    public void testUnwoundReclaimPreservesPendingHooksAndSkipsFinishReport()
            throws Exception
    {
        List<String> events = new ArrayList<>();
        List<String> finishedReports = new ArrayList<>();
        List<DynamicQueryBudget.ReclaimSignal> signals = new ArrayList<>();
        AtomicInteger ownerIds = new AtomicInteger();
        AtomicBoolean failSecond = new AtomicBoolean(true);

        DriverScheduler.ReclaimCoordinator coordinator = (_, signal) -> {
            int id = ownerIds.incrementAndGet();
            signals.add(signal);
            return new DynamicQueryBudget.OwnerHandle()
            {
                @Override
                public void reclaimFinished(long bytesFreed)
                {
                    finishedReports.add("owner-" + id + ":" + bytesFreed);
                }

                @Override
                public void close() {}
            };
        };

        ListenableFuture<Void> result = submitWithCoordinator(coordinator, new TestingBlockedReason(), context -> {
            DriverControl control = context.control();
            try (UncheckedCloseable _ = control.onReclaim(context.stats(), new SpillableOwner()
            {
                @Override
                public long reclaimableBytes()
                {
                    return 32;
                }

                @Override
                public long reclaim(long targetBytes)
                {
                    events.add("first:" + targetBytes);
                    return 32;
                }
            });
                    UncheckedCloseable _ = control.onReclaim(context.stats(), new SpillableOwner()
                    {
                        @Override
                        public long reclaimableBytes()
                        {
                            return 64;
                        }

                        @Override
                        public long reclaim(long targetBytes)
                        {
                            if (failSecond.compareAndSet(true, false)) {
                                events.add("second-throw");
                                throw new IllegalStateException("unwound reclaim");
                            }
                            events.add("second:" + targetBytes);
                            return 64;
                        }
                    });
                    UncheckedCloseable _ = control.onReclaim(context.stats(), new SpillableOwner()
                    {
                        @Override
                        public long reclaimableBytes()
                        {
                            return 128;
                        }

                        @Override
                        public long reclaim(long targetBytes)
                        {
                            events.add("third:" + targetBytes);
                            return 128;
                        }
                    })) {
                signals.get(0).request(32, ROUTINE);
                signals.get(1).request(64, EVACUATION);
                signals.get(2).request(128, ROUTINE);

                assertThatThrownBy(control::checkpoint).isInstanceOf(IllegalStateException.class);
                // First owner returned normally and reports finished; unwound second owner keeps its request pending
                // without reporting finished, and unvisited third owner also stays pending.
                assertThat(finishedReports).containsExactly("owner-1:32");
                assertThat(events).containsExactly("first:32", "second-throw");

                control.checkpoint();
                assertThat(events).containsExactly("first:32", "second-throw", "second:64", "third:128");
                assertThat(finishedReports).containsExactly("owner-1:32", "owner-2:64", "owner-3:128");
            }
        });

        result.get(10, SECONDS);
        assertReleased();
    }

    @Test
    public void testInputPrunedDuringReclaimUnwindsAfterReclaim()
            throws Exception
    {
        AtomicReference<DynamicQueryBudget.ReclaimSignal> signalRef = new AtomicReference<>();
        AtomicLong finishedTotal = new AtomicLong(-1);
        DriverScheduler.ReclaimCoordinator coordinator = (_, signal) -> {
            signalRef.set(signal);
            return new DynamicQueryBudget.OwnerHandle()
            {
                @Override
                public void reclaimFinished(long bytesFreed)
                {
                    finishedTotal.set(bytesFreed);
                }

                @Override
                public void close() {}
            };
        };

        AtomicBoolean inputPruned = new AtomicBoolean();
        RuntimeException unwind = new RuntimeException("input pruned");
        DriverControl.WaitGuard guard = new DriverControl.WaitGuard()
        {
            @Override
            public void setWakeup(Runnable wakeup) {}

            @Override
            public void check(ListenableFuture<?> waiting)
            {
                if (inputPruned.get()) {
                    throw unwind;
                }
            }
        };
        ListenableFuture<Void> result = submitWithCoordinator(coordinator, new TestingBlockedReason(), context -> {
            DriverControl control = context.control();
            try (UncheckedCloseable _ = control.onReclaim(context.stats(), new SpillableOwner()
            {
                @Override
                public long reclaimableBytes()
                {
                    return 64;
                }

                @Override
                public long reclaim(long targetBytes)
                {
                    inputPruned.set(true);
                    // As a spill waits for headroom and IO
                    control.awaitMaintenance(immediateVoidFuture(), guard);
                    control.await(immediateVoidFuture(), OPERATOR, guard);
                    return 64;
                }
            })) {
                signalRef.get().request(64, EVACUATION);
                assertThatThrownBy(() -> control.await(SettableFuture.create(), SOURCE, guard)).isSameAs(unwind);
            }
        });

        result.get(10, SECONDS);
        assertThat(finishedTotal).hasValue(64L);
        assertReleased();
    }

    private ListenableFuture<Void> submitWithCoordinator(
            DriverScheduler.ReclaimCoordinator coordinator,
            TestingBlockedReason blockedReason,
            Consumer<ExecutionContext> work)
    {
        return scheduler.submit(scheduler.createGroup("reclaim"), 0, slot -> {
            try (DriverScheduler control = new DriverScheduler(driver, slot, blockedReason::block, _ -> {}, coordinator);
                    DriverMemoryLease lease = task.getV2TaskMemory().newDriverLease(control::isHoldingHeadroom)) {
                V2DriverAccounting accounting = new V2DriverAccounting(driver, lease);
                driver.setV2Accounting(accounting);
                control.bindMemoryLease(lease);
                V2OperatorStats stats = accounting.addOperator(0, new PlanNodeId("writer"), Optional.empty(), "Writer");
                work.accept(new ExecutionContext(driver, stats, control));
            }
            finally {
                driver.finished();
            }
        });
    }

    private ListenableFuture<Void> submit(TestingSplit split)
    {
        return executor.enqueueSplits(handle, false, ImmutableList.of(split)).getFirst();
    }

    private void assertBlocked(BlockedReason reason)
    {
        assertEventually(new Duration(10, SECONDS), () -> {
            assertThat(driver.isFullyBlocked()).isTrue();
            assertThat(executor.getBlockedSplits()).isOne();
            assertThat(executor.getInFlightLeafSplits()).isEqualTo(reason.isInFlight() ? 1 : 0);
            assertThat(executor.getConcurrencyControlAvailableSlots()).isOne();
        });
    }

    private void assertPeerProgress()
            throws Exception
    {
        AtomicInteger calls = new AtomicInteger();
        scheduler.submit(scheduler.createGroup("peer"), 0, _ -> {
            calls.incrementAndGet();
            assertThat(executor.getConcurrencyControlTotalSlots()).isOne();
            assertThat(executor.getConcurrencyControlAvailableSlots()).isZero();
        }).get(10, SECONDS);
        assertThat(calls.get()).isOne();
    }

    private void assertReleased()
    {
        assertThat(driver.isTerminatingOrDone()).isTrue();
        assertThat(driver.isFullyBlocked()).isFalse();
        assertThat(executor.getBlockedSplits()).isZero();
        assertThat(executor.getInFlightLeafSplits()).isZero();
        assertThat(executor.getConcurrencyControlAvailableSlots()).isOne();
        assertThat(task.getQueryContext().getUserMemoryReservation()).isZero();
    }

    @Test
    public void testOperatorTimingExcludesParkedTime()
            throws Exception
    {
        assumeThreadCpuTime();
        DriverContext timedDriver = task.addPipelineContext(1, true, true, false).addDriverContext();
        SettableFuture<Void> resume = SettableFuture.create();
        AtomicBoolean operatorRunning = new AtomicBoolean();
        EndpointFactory<Source> source = new EndpointFactory<>(0, new PlanNodeId("src"), "TestSource", _ -> output -> {
            burnCpu(2);
            output.emit(singleRowBatch());
        });
        OperatorFactory middle = new OperatorFactory(1, new PlanNodeId("mid"), "TestMiddle", context -> new Operator()
        {
            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                burnCpu(2);
                operatorRunning.set(true);
                context.await(resume, OPERATOR);
                burnCpu(2);
                return output.emit(input);
            }
        });
        EndpointFactory<Sink> sink = new EndpointFactory<>(2, new PlanNodeId("snk"), "TestSink", _ -> _ -> {
            burnCpu(2);
            return true;
        });

        ListenableFuture<Void> done = executor.enqueueSplits(handle, false, ImmutableList.of(new DriverSplit(timedDriver, source, middle, sink))).getFirst();
        assertEventually(new Duration(10, SECONDS), () -> {
            assertThat(operatorRunning.get()).isTrue();
            assertThat(timedDriver.isFullyBlocked()).isTrue();
        });
        // Park far longer than the operators run, so a stalled machine cannot blur the two
        Thread.sleep(500);
        resume.set(null);
        done.get(10, SECONDS);

        List<OperatorStats> stats = timedDriver.getDriverStats().getOperatorStats();
        assertThat(stats).hasSize(3);
        assertThat(stats).allSatisfy(operatorStats -> {
            long wallMillis = operatorStats.getAddInputWall().roundTo(MILLISECONDS)
                    + operatorStats.getGetOutputWall().roundTo(MILLISECONDS)
                    + operatorStats.getFinishWall().roundTo(MILLISECONDS);
            assertThat(wallMillis).isLessThan(250);
        });
        // The park splits the middle operator's only call into several intervals
        assertThat(stats).extracting(OperatorStats::getGetOutputCalls).containsExactly(1L, 0L, 0L);
        assertThat(stats).extracting(OperatorStats::getAddInputCalls).containsExactly(0L, 1L, 1L);
        assertThat(stats).extracting(OperatorStats::getFinishCalls).containsExactly(0L, 1L, 1L);
        assertThat(stats.get(0).getBlockedWall().roundTo(NANOSECONDS)).isZero();
        assertThat(stats.get(2).getBlockedWall().roundTo(NANOSECONDS)).isZero();
        OperatorStats middleStats = stats.get(1);
        assertThat(middleStats.getBlockedWall().roundTo(MILLISECONDS)).isGreaterThanOrEqualTo(450);
        assertThat(middleStats.getAddInputCpu().roundTo(NANOSECONDS)).isPositive();
        assertThat(timedDriver.getDriverStats().getTotalBlockedTime().roundTo(MILLISECONDS)).isGreaterThanOrEqualTo(450);
        assertThat((TDigestHistogram) middleStats.getMetrics().getMetrics().get(CPU_TIME_DISTRIBUTION_METRIC)).satisfies(histogram -> assertThat(histogram.getMin()).isPositive());
        assertThat((TDigestHistogram) middleStats.getMetrics().getMetrics().get(SCHEDULED_TIME_DISTRIBUTION_METRIC)).satisfies(histogram -> assertThat(histogram.getMin()).isPositive());
        assertThat(stats.get(0).getGetOutputCpu().roundTo(NANOSECONDS)).isPositive();
        assertThat(stats.get(2).getAddInputCpu().roundTo(NANOSECONDS)).isPositive();
    }

    @Test
    public void testOperatorTimingDisabledWhenFlagOff()
            throws Exception
    {
        assumeThreadCpuTime();
        TaskContext disabledTask = task.getQueryContext().addV2TaskContext(
                new TaskStateMachine(new TaskId(new StageId(task.getQueryContext().getQueryId(), 1), 0, 0), directExecutor()),
                ImmutableMap.of(),
                testSessionBuilder().build(),
                () -> {},
                false,
                true,
                FAIL_AT_BUDGET);
        DriverContext disabledDriver = disabledTask.addPipelineContext(0, true, true, false).addDriverContext();
        EndpointFactory<Source> source = new EndpointFactory<>(0, new PlanNodeId("src"), "TestSource", _ -> output -> {
            burnCpu(2);
            output.emit(singleRowBatch());
        });
        OperatorFactory middle = new OperatorFactory(1, new PlanNodeId("mid"), "TestMiddle", _ -> (input, output) -> {
            burnCpu(2);
            return output.emit(input);
        });
        EndpointFactory<Sink> sink = new EndpointFactory<>(2, new PlanNodeId("snk"), "TestSink", _ -> _ -> true);

        ListenableFuture<Void> done = executor.enqueueSplits(handle, false, ImmutableList.of(new DriverSplit(disabledDriver, source, middle, sink))).getFirst();
        done.get(10, SECONDS);

        assertThat(disabledDriver.getDriverStats().getTotalScheduledTime().roundTo(NANOSECONDS)).isPositive();
        assertThat(disabledDriver.getDriverStats().getTotalCpuTime().roundTo(NANOSECONDS)).isPositive();
        assertThat(disabledDriver.getDriverStats().getOperatorStats()).allSatisfy(operatorStats -> {
            assertThat(operatorStats.getGetOutputCalls() + operatorStats.getAddInputCalls()).isOne();
            assertThat(operatorStats.getAddInputWall().roundTo(NANOSECONDS)).isZero();
            assertThat(operatorStats.getAddInputCpu().roundTo(NANOSECONDS)).isZero();
            assertThat(operatorStats.getGetOutputWall().roundTo(NANOSECONDS)).isZero();
            assertThat(operatorStats.getGetOutputCpu().roundTo(NANOSECONDS)).isZero();
            assertThat(operatorStats.getFinishWall().roundTo(NANOSECONDS)).isZero();
            assertThat(operatorStats.getFinishCpu().roundTo(NANOSECONDS)).isZero();
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"reclaim", "reclaim_park", "pressure", "idle"})
    public void testHookTimeAttributedToOwner(String kind)
            throws Exception
    {
        assumeThreadCpuTime();
        AtomicReference<DynamicQueryBudget.ReclaimSignal> signalRef = new AtomicReference<>();
        SettableFuture<Void> wait = SettableFuture.create();
        Runnable finishWait = () -> {
            burnCpu(30);
            wait.set(null);
        };
        ListenableFuture<Void> done = submitWithCoordinator((_, signal) -> {
            signalRef.set(signal);
            return null;
        }, new TestingBlockedReason(), context -> {
            DriverControl control = context.control();
            V2OperatorStats owner = driver.getV2Accounting().addOperator(1, new PlanNodeId("owner"), Optional.empty(), "Owner");
            try (OperatorMemory ownerMemory = OperatorMemory.create(new ExecutionContext(driver, owner, control));
                    UncheckedCloseable _ = kind.equals("idle") ? control.onIdle(owner, new Duration(20, MILLISECONDS), finishWait) : () -> {}) {
                ownerMemory.onPressure(finishWait);
                control.switchOperator(context.stats(), DriverControl.TimingPhase.SOURCE);
                switch (kind) {
                    case "reclaim", "reclaim_park" -> {
                        ownerMemory.registerOwner(new SpillableOwner()
                        {
                            @Override
                            public long reclaimableBytes()
                            {
                                return 64;
                            }

                            @Override
                            public long reclaim(long targetBytes)
                            {
                                burnCpu(15);
                                if (kind.equals("reclaim_park")) {
                                    control.awaitMaintenance(wait, null);
                                }
                                burnCpu(15);
                                return 64;
                            }
                        });
                        signalRef.get().request(64, EVACUATION);
                        control.checkpoint();
                    }
                    case "pressure" -> control.await(wait, MEMORY);
                    case "idle" -> control.await(wait, SOURCE);
                }
                control.switchOperator(null, null);
            }
        });
        if (kind.equals("reclaim_park")) {
            assertEventually(new Duration(10, SECONDS), () -> assertThat(driver.isFullyBlocked()).isTrue());
            Thread.sleep(1000);
            wait.set(null);
        }
        done.get(10, SECONDS);
        DriverStats stats = driver.getDriverStats();
        long ownerCpu = stats.getOperatorStats().get(1).getAddInputCpu().roundTo(NANOSECONDS);
        long callerCpu = stats.getOperatorStats().get(0).getGetOutputCpu().roundTo(NANOSECONDS);
        assertThat(ownerCpu).isGreaterThanOrEqualTo(MILLISECONDS.toNanos(5)).isGreaterThan(callerCpu * 3);
        assertThat(ownerCpu + callerCpu).isLessThanOrEqualTo(stats.getTotalCpuTime().roundTo(NANOSECONDS));
        if (kind.equals("reclaim_park")) {
            assertThat(stats.getOperatorStats().get(1).getAddInputWall().roundTo(MILLISECONDS)).isLessThan(500);
            assertThat(stats.getTotalBlockedTime().roundTo(MILLISECONDS)).isGreaterThanOrEqualTo(950);
        }
    }

    @Test
    public void testV2DriverAllocatesNoOperatorContexts()
            throws Exception
    {
        assumeThreadCpuTime();
        DriverContext timedDriver = task.addPipelineContext(2, true, true, false).addDriverContext();
        Page inputPage = new Page(createLongSequenceBlock(0, 4));
        EndpointFactory<Source> source = new EndpointFactory<>(0, new PlanNodeId("src"), "TestSource", _ -> output -> {
            burnCpu(2);
            output.emitPage(inputPage);
        });
        OperatorFactory middle = new OperatorFactory(1, new PlanNodeId("mid"), "TestMiddle", _ -> (input, output) -> {
            burnCpu(2);
            return output.emit(input);
        });
        EndpointFactory<Sink> sink = new EndpointFactory<>(2, new PlanNodeId("snk"), "TestSink", _ -> _ -> {
            burnCpu(2);
            return true;
        });

        ListenableFuture<Void> done = executor.enqueueSplits(handle, false, ImmutableList.of(new DriverSplit(timedDriver, source, middle, sink))).getFirst();
        done.get(10, SECONDS);

        assertThat(timedDriver.getOperatorContexts()).isEmpty();
        List<OperatorStats> operatorStats = timedDriver.getDriverStats().getOperatorStats();
        assertThat(operatorStats).hasSize(3);
        assertThat(operatorStats).extracting(OperatorStats::getOperatorType)
                .containsExactly("TestSource", "TestMiddle", "TestSink");
        assertThat(operatorStats.get(0).getOutputPositions()).isEqualTo(4);
        assertThat(operatorStats.get(1).getInputPositions()).isEqualTo(4);
        assertThat(operatorStats.get(1).getOutputPositions()).isEqualTo(4);
        assertThat(operatorStats.get(1).getInputDataSize().toBytes()).isEqualTo(inputPage.getSizeInBytes());
        assertThat(operatorStats.get(1).getAddInputCpu().roundTo(NANOSECONDS)).isPositive();
        assertThat(operatorStats.get(0).getGetOutputCpu().roundTo(NANOSECONDS)).isPositive();
        assertThat(operatorStats.get(2).getAddInputCpu().roundTo(NANOSECONDS)).isPositive();
        assertThat((TDigestHistogram) operatorStats.get(1).getMetrics().getMetrics().get(INPUT_ROWS_DISTRIBUTION_METRIC))
                .satisfies(histogram -> assertThat(histogram.getMax()).isEqualTo(4.0));
        assertThat((TDigestHistogram) operatorStats.get(1).getMetrics().getMetrics().get(CPU_TIME_DISTRIBUTION_METRIC))
                .satisfies(histogram -> assertThat(histogram.getMin()).isPositive());
        assertThat((TDigestHistogram) operatorStats.get(1).getMetrics().getMetrics().get(SCHEDULED_TIME_DISTRIBUTION_METRIC))
                .satisfies(histogram -> assertThat(histogram.getMin()).isPositive());
        assertThat(operatorStats.get(1).getMetrics().getMetrics()).doesNotContainKey("CPU and scheduled time usage over time");
    }

    @Test
    public void testTeardownPreservesDriverAndPipelineStatsAfterLeaseClose()
            throws Exception
    {
        assumeThreadCpuTime();
        PipelineContext pipeline = task.addPipelineContext(3, true, true, false);
        DriverContext teardownDriver = pipeline.addDriverContext();
        long peakBytes = 512;
        Page inputPage = new Page(createLongSequenceBlock(0, 3));
        EndpointFactory<Source> source = new EndpointFactory<>(0, new PlanNodeId("src"), "TestSource", _ -> output -> {
            burnCpu(2);
            output.emitPage(inputPage);
        });
        OperatorFactory middle = new OperatorFactory(1, new PlanNodeId("mid"), "TestMiddle", context -> new Operator()
        {
            private final LocalMemoryContext memory = context.newLocalMemoryContext("midState");

            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                memory.setBytes(peakBytes);
                burnCpu(2);
                context.setLatestMetrics(new Metrics(ImmutableMap.of("Custom count", new LongCount(42))));
                return output.emit(input);
            }

            @Override
            public void close()
            {
                memory.close();
            }
        });
        EndpointFactory<Sink> sink = new EndpointFactory<>(2, new PlanNodeId("snk"), "TestSink", _ -> _ -> true);

        scheduler.submit(scheduler.createGroup("teardown"), 0, slot -> {
            try (DriverScheduler control = new DriverScheduler(teardownDriver, slot, _ -> () -> {}, _ -> {})) {
                Driver.run(teardownDriver, control, source, ImmutableList.of(middle), sink, Optional.empty(), () -> {
                    source.close();
                    sink.close();
                });
            }
        }).get(10, SECONDS);

        // Driver.run has already closed DriverMemoryLease; live usage is zero before DriverContext.finished().
        assertThat(teardownDriver.getMemoryUsage()).isZero();
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
        assertThat(teardownDriver.getOperatorContexts()).isEmpty();

        teardownDriver.finished();

        DriverStats driverStats = teardownDriver.getDriverStats();
        assertThat(driverStats.getOperatorStats()).hasSize(3);
        OperatorStats middleDriverStats = driverStats.getOperatorStats().get(1);
        assertThat(middleDriverStats.getPeakUserMemoryReservation().toBytes()).isEqualTo(peakBytes);
        assertThat(middleDriverStats.getUserMemoryReservation().toBytes()).isZero();
        assertThat(middleDriverStats.getAddInputCpu().roundTo(NANOSECONDS)).isPositive();
        assertThat(((LongCount) middleDriverStats.getMetrics().getMetrics().get("Custom count")).getTotal()).isEqualTo(42L);
        assertThat((TDigestHistogram) middleDriverStats.getMetrics().getMetrics().get(INPUT_ROWS_DISTRIBUTION_METRIC))
                .satisfies(histogram -> assertThat(histogram.getMax()).isEqualTo(3.0));
        assertThat((TDigestHistogram) middleDriverStats.getMetrics().getMetrics().get(CPU_TIME_DISTRIBUTION_METRIC))
                .satisfies(histogram -> assertThat(histogram.getMin()).isPositive());

        List<OperatorStats> pipelineSummaries = pipeline.getPipelineStats().getOperatorSummaries();
        assertThat(pipelineSummaries).hasSize(3);
        OperatorStats middlePipelineStats = pipelineSummaries.get(1);
        assertThat(middlePipelineStats.getPeakUserMemoryReservation().toBytes()).isEqualTo(peakBytes);
        assertThat(middlePipelineStats.getAddInputCpu().roundTo(NANOSECONDS)).isPositive();
        assertThat(((LongCount) middlePipelineStats.getMetrics().getMetrics().get("Custom count")).getTotal()).isEqualTo(42L);
        assertThat((TDigestHistogram) middlePipelineStats.getMetrics().getMetrics().get(INPUT_ROWS_DISTRIBUTION_METRIC))
                .satisfies(histogram -> assertThat(histogram.getMax()).isEqualTo(3.0));
    }

    private static Batch singleRowBatch()
    {
        return Batch.source(1, 0, _ -> false, _ -> {
            throw new AssertionError();
        });
    }

    private static void assumeThreadCpuTime()
    {
        assumeTrue(THREADS.isCurrentThreadCpuTimeSupported() && THREADS.getCurrentThreadCpuTime() >= 0, "Thread CPU time is unavailable");
    }

    // Spin on this thread's CPU time, so a loaded machine stretches the wall time rather than shortchanging the CPU an assertion needs
    private static void burnCpu(long millis)
    {
        long start = THREADS.getCurrentThreadCpuTime();
        long target = start + MILLISECONDS.toNanos(millis);
        long deadline = System.nanoTime() + SECONDS.toNanos(10);
        long used = start;
        while (used < target) {
            if (System.nanoTime() - deadline > 0) {
                throw new AssertionError("Thread got only %s ms of CPU in 10 s".formatted(NANOSECONDS.toMillis(used - start)));
            }
            used = THREADS.getCurrentThreadCpuTime();
        }
    }

    private static final class DriverSplit
            implements SynchronousSplitRunner
    {
        private final DriverContext driver;
        private final EndpointFactory<Source> source;
        private final OperatorFactory operator;
        private final EndpointFactory<Sink> sink;
        private volatile DriverScheduler control;

        private DriverSplit(DriverContext driver, EndpointFactory<Source> source, OperatorFactory operator, EndpointFactory<Sink> sink)
        {
            this.driver = driver;
            this.source = source;
            this.operator = operator;
            this.sink = sink;
        }

        @Override
        public void run(DriverScheduler.Factory schedulerFactory)
        {
            try (DriverScheduler scheduler = schedulerFactory.start(driver)) {
                control = scheduler;
                Driver.run(driver, scheduler, source, ImmutableList.of(operator), sink, Optional.empty(), () -> {});
            }
            finally {
                driver.finished();
            }
        }

        @Override
        public void close()
        {
            DriverScheduler current = control;
            if (current != null) {
                current.cancel();
            }
        }

        @Override
        public int getPipelineId()
        {
            return driver.getPipelineContext().getPipelineId();
        }

        @Override
        public Span getPipelineSpan()
        {
            return Span.getInvalid();
        }

        @Override
        public boolean isFinished()
        {
            return driver.isTerminatingOrDone();
        }

        @Override
        public String getInfo()
        {
            return "driver-timing";
        }
    }

    private final class TestingSplit
            implements SynchronousSplitRunner
    {
        private final DriverContext driver;
        private final Consumer<ExecutionContext> work;
        private volatile DriverScheduler control;

        public TestingSplit(Consumer<ExecutionContext> work)
        {
            this(TestDriverScheduler.this.driver, work);
        }

        public TestingSplit(DriverContext driver, Consumer<ExecutionContext> work)
        {
            this.driver = driver;
            this.work = work;
        }

        @Override
        public void run(DriverScheduler.Factory schedulerFactory)
        {
            try (DriverScheduler scheduler = schedulerFactory.start(driver);
                    DriverMemoryLease lease = driver.getPipelineContext().getTaskContext().getV2TaskMemory().newDriverLease(scheduler::isHoldingHeadroom)) {
                control = scheduler;
                V2DriverAccounting accounting = new V2DriverAccounting(driver, lease);
                driver.setV2Accounting(accounting);
                scheduler.bindMemoryLease(lease);
                V2OperatorStats stats = accounting.addOperator(0, new PlanNodeId("writer"), Optional.empty(), "Writer");
                work.accept(new ExecutionContext(driver, stats, scheduler));
            }
            finally {
                driver.finished();
            }
        }

        @Override
        public void close()
        {
            DriverScheduler current = control;
            if (current != null) {
                current.cancel();
            }
        }

        @Override
        public int getPipelineId()
        {
            return driver.getPipelineContext().getPipelineId();
        }

        @Override
        public Span getPipelineSpan()
        {
            return Span.getInvalid();
        }

        @Override
        public boolean isFinished()
        {
            return driver.isTerminatingOrDone();
        }

        @Override
        public String getInfo()
        {
            return "testing";
        }
    }

    private static final class TestingPageSink
            implements ConnectorPageSink
    {
        private final CompletableFuture<Void> append = new CompletableFuture<>();
        private int finishes;
        private int aborts;
        private boolean blockedAtAbort;

        public void write(ExecutionContext context)
        {
            try {
                ListenableFuture<?> credit = toListenableFuture(appendPage(new Page(1)));
                context.observe(credit);
                context.localMemoryContext().setBytes(getMemoryUsage());
                context.waitForMemory();
                context.await(toListenableFuture(finish()), OPERATOR);
                context.await(credit, OPERATOR);
            }
            catch (Throwable failure) {
                blockedAtAbort = !context.stats().memoryBlockedFuture().isDone();
                abort();
                throw failure;
            }
        }

        @Override
        public long getMemoryUsage()
        {
            return POOL_BYTES - 1;
        }

        @Override
        public CompletableFuture<?> appendPage(Page page)
        {
            return append;
        }

        @Override
        public CompletableFuture<Collection<Slice>> finish()
        {
            finishes++;
            return CompletableFuture.completedFuture(ImmutableList.of());
        }

        @Override
        public void abort()
        {
            aborts++;
        }
    }
}
