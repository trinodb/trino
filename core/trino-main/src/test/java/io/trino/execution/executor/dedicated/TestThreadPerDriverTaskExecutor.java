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
package io.trino.execution.executor.dedicated;

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.AbstractFuture;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.testing.TestingTicker;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.trino.execution.SplitRunner;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.executor.TaskHandle;
import io.trino.execution.executor.TaskMemory;
import io.trino.execution.executor.TestingTaskMemory;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.executor.scheduler.Group;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.Phaser;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.executor.TestingTaskMemory.NO_TASK_MEMORY;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.util.EmbedVersion.testingVersionEmbedder;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestThreadPerDriverTaskExecutor
{
    @Test
    @Timeout(30)
    public void testSlowSplitStartDoesNotBlockTaskManagement()
            throws Exception
    {
        // A worker under load takes a long time to create a thread. While a split is being started,
        // tasks must still be able to come and go, otherwise the worker cannot shed the load that
        // made thread creation slow in the first place.
        AtomicBoolean stallNextThread = new AtomicBoolean();
        CountDownLatch threadCreationStarted = new CountDownLatch(1);
        CountDownLatch releaseThreadCreation = new CountDownLatch(1);

        ThreadFactory threadFactory = runnable -> {
            if (stallNextThread.compareAndSet(true, false)) {
                threadCreationStarted.countDown();
                awaitUninterruptibly(releaseThreadCreation);
            }
            Thread thread = new Thread(runnable);
            thread.setDaemon(true);
            return thread;
        };

        FairScheduler scheduler = new FairScheduler(3, threadFactory, Ticker.systemTicker());
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, 1, Integer.MAX_VALUE);
        // Do not start the executor's periodic scheduler: the replacement below must be started by
        // the completion callback whose progress this test verifies.
        ExecutorService submitter = newSingleThreadExecutor(daemonThreadsNamed("submitter"));
        try {
            TaskHandle task = executor.addTask(new TaskId(new StageId("query", 1), 1, 1), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            TestFuture firstBlocked = new TestFuture();
            ListenableFuture<Void> firstDone = executor.enqueueSplits(
                            task,
                            false,
                            ImmutableList.of(new TestingSplitRunner(ImmutableList.of(
                                    _ -> firstBlocked,
                                    _ -> Futures.immediateVoidFuture()))))
                    .getFirst();
            firstBlocked.awaitListenerAdded();

            CountDownLatch replacementStarted = new CountDownLatch(1);
            ListenableFuture<Void> replacementDone = executor.enqueueSplits(
                            task,
                            false,
                            ImmutableList.of(new TestingSplitRunner(ImmutableList.of(_ -> {
                                replacementStarted.countDown();
                                return Futures.immediateVoidFuture();
                            }))))
                    .getFirst();

            TaskHandle stalledTask = executor.addTask(new TaskId(new StageId("query", 1), 2, 1), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            SplitRunner stalledSplit = new TestingSplitRunner(ImmutableList.of(_ -> Futures.immediateVoidFuture()));

            stallNextThread.set(true);
            Future<?> stalled = submitter.submit(() -> executor.enqueueSplits(stalledTask, false, ImmutableList.of(stalledSplit)));
            threadCreationStarted.await();

            // Registering, removing and completing a leaf split must not wait for the stalled
            // thread creation.
            TaskId otherTaskId = new TaskId(new StageId("query", 1), 3, 1);
            TaskHandle other = executor.addTask(otherTaskId, () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            executor.removeTask(other);
            firstBlocked.set(null);
            firstDone.get(10, TimeUnit.SECONDS);
            assertThat(replacementStarted.await(10, TimeUnit.SECONDS)).isTrue();
            replacementDone.get(10, TimeUnit.SECONDS);

            releaseThreadCreation.countDown();
            stalled.get();
        }
        finally {
            releaseThreadCreation.countDown();
            submitter.shutdownNow();
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testFailureToStartSplitRequeuesItsClaim()
            throws Exception
    {
        // Starting a split creates its thread, which an overloaded worker fails to do with
        // OutOfMemoryError. The leaf driver accounting has to survive that, otherwise the worker
        // permanently loses the capacity of every split it failed to start.
        AtomicBoolean failNextThread = new AtomicBoolean();
        ThreadFactory threadFactory = runnable -> {
            if (failNextThread.compareAndSet(true, false)) {
                throw new OutOfMemoryError("unable to create native thread");
            }
            Thread thread = new Thread(runnable);
            thread.setDaemon(true);
            return thread;
        };

        FairScheduler scheduler = new FairScheduler(2, threadFactory, Ticker.systemTicker());
        // no minimum guarantee and a global budget of one leaf driver, so that a leaked claim is
        // observable: it would leave targetGlobalLeafDrivers - runningLeafDrivers at zero and no
        // later split could be scheduled
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 0, Integer.MAX_VALUE, 1);
        // do not start the executor's background tasks, so that splits are only scheduled by the
        // explicit enqueueSplits calls below
        try {
            TaskId taskId = new TaskId(new StageId("query", 1), 1, 1);
            TaskEntry task = (TaskEntry) executor.addTask(taskId, () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

            // Queue the split without scheduling it, then fail its first start attempt.
            ListenableFuture<Void> done = task.enqueueLeafSplit(new TestingSplitRunner(ImmutableList.of(_ -> Futures.immediateVoidFuture())));

            failNextThread.set(true);
            executor.scheduleMoreLeafSplits();

            assertThat(done).isNotDone();
            assertThat(executor.getTotalRunningLeafSplits()).isEqualTo(0);
            assertThat(executor.getTotalRunningSplits()).isEqualTo(0);
            assertThat(executor.getTotalPendingLeafSplits()).isEqualTo(1);

            // A later pass retries the same split after thread capacity becomes available.
            executor.scheduleMoreLeafSplits();
            done.get();
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testFailureToStartSecondSplitPreservesStartedClaim()
            throws Exception
    {
        AtomicInteger threads = new AtomicInteger();
        ThreadFactory threadFactory = runnable -> {
            if (threads.incrementAndGet() == 2) {
                throw new OutOfMemoryError("unable to create native thread");
            }
            Thread thread = new Thread(runnable);
            thread.setDaemon(true);
            return thread;
        };

        FairScheduler scheduler = new FairScheduler(2, threadFactory, Ticker.systemTicker());
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, Integer.MAX_VALUE, 2);
        try {
            TaskEntry firstTask = (TaskEntry) executor.addTask(new TaskId(new StageId("query", 1), 1, 1), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            TaskEntry secondTask = (TaskEntry) executor.addTask(new TaskId(new StageId("query", 1), 2, 1), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            SettableFuture<Void> blocked = SettableFuture.create();
            CountDownLatch started = new CountDownLatch(1);
            ListenableFuture<Void> firstDone = firstTask.enqueueLeafSplit(new TestingSplitRunner(ImmutableList.of(_ -> {
                started.countDown();
                return blocked;
            }, _ -> Futures.immediateVoidFuture())));
            ListenableFuture<Void> secondDone = secondTask.enqueueLeafSplit(new TestingSplitRunner(ImmutableList.of(_ -> {
                started.countDown();
                return blocked;
            }, _ -> Futures.immediateVoidFuture())));

            executor.scheduleMoreLeafSplits();
            started.await();

            assertThat(executor.getTotalRunningLeafSplits()).isEqualTo(1);
            assertThat(executor.getTotalRunningSplits()).isEqualTo(1);
            assertThat(executor.getTotalPendingLeafSplits()).isEqualTo(1);

            blocked.set(null);
            executor.scheduleMoreLeafSplits();
            firstDone.get();
            secondDone.get();
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testStartRegistersResilientSchedulingTask()
            throws Exception
    {
        AtomicBoolean failNextThread = new AtomicBoolean(true);
        ThreadFactory threadFactory = runnable -> {
            if (failNextThread.compareAndSet(true, false)) {
                throw new OutOfMemoryError("unable to create native thread");
            }
            Thread thread = new Thread(runnable);
            thread.setDaemon(true);
            return thread;
        };

        FairScheduler scheduler = new FairScheduler(1, threadFactory, Ticker.systemTicker());
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 0, Integer.MAX_VALUE, 1);
        TaskEntry task = (TaskEntry) executor.addTask(new TaskId(new StageId("query", 1), 1, 1), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
        ListenableFuture<Void> done = task.enqueueLeafSplit(new TestingSplitRunner(ImmutableList.of(_ -> Futures.immediateVoidFuture())));

        executor.start();
        try {
            // The immediate pass fails. The wrapped fixed-delay task must remain registered so the
            // 100ms retry can start the split.
            done.get(10, TimeUnit.SECONDS);
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafCompletionSchedulesReplacementWhenCloseFails()
            throws Exception
    {
        FairScheduler scheduler = FairScheduler.newInstance(1);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, 1, 1);
        try {
            TaskEntry task = (TaskEntry) executor.addTask(new TaskId(new StageId("query", 1), 1, 1), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            ListenableFuture<Void> failingDone = task.enqueueLeafSplit(new CloseFailingSplitRunner());
            CountDownLatch replacementStarted = new CountDownLatch(1);
            ListenableFuture<Void> replacementDone = task.enqueueLeafSplit(new TestingSplitRunner(ImmutableList.of(_ -> {
                replacementStarted.countDown();
                return Futures.immediateVoidFuture();
            })));

            executor.scheduleMoreLeafSplits();

            failingDone.get(10, TimeUnit.SECONDS);
            assertThat(replacementStarted.await(10, TimeUnit.SECONDS)).isTrue();
            replacementDone.get(10, TimeUnit.SECONDS);
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafCompletionSchedulesAnotherTaskWhenTaskDrains()
            throws Exception
    {
        FairScheduler scheduler = FairScheduler.newInstance(1);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 0, 1, 1);
        try {
            TaskEntry firstTask = (TaskEntry) executor.addTask(new TaskId(new StageId("query", 1), 1, 1), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            TestFuture firstBlocked = new TestFuture();
            ListenableFuture<Void> firstDone = firstTask.enqueueLeafSplit(new TestingSplitRunner(ImmutableList.of(
                    _ -> firstBlocked,
                    _ -> Futures.immediateVoidFuture())));

            executor.scheduleMoreLeafSplits();
            firstBlocked.awaitListenerAdded();

            TaskEntry secondTask = (TaskEntry) executor.addTask(new TaskId(new StageId("query", 1), 2, 1), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            CountDownLatch secondStarted = new CountDownLatch(1);
            ListenableFuture<Void> secondDone = secondTask.enqueueLeafSplit(new TestingSplitRunner(ImmutableList.of(_ -> {
                secondStarted.countDown();
                return Futures.immediateVoidFuture();
            })));

            firstBlocked.set(null);
            firstDone.get(10, TimeUnit.SECONDS);
            assertThat(secondStarted.await(10, TimeUnit.SECONDS)).isTrue();
            secondDone.get(10, TimeUnit.SECONDS);
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafCompletionRotatesSlotsAcrossTasks()
            throws Exception
    {
        FairScheduler scheduler = FairScheduler.newInstance(2);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 0, 10, 1);
        try {
            TaskEntry firstTask = (TaskEntry) executor.addTask(new TaskId(new StageId("query", 1), 1, 1), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            TestFuture firstBlocked = new TestFuture();
            TestFuture secondBlocked = new TestFuture();
            CountDownLatch thirdStarted = new CountDownLatch(1);
            ListenableFuture<Void> firstDone = firstTask.enqueueLeafSplit(new TestingSplitRunner(ImmutableList.of(_ -> firstBlocked, _ -> immediateVoidFuture())));
            ListenableFuture<Void> secondDone = firstTask.enqueueLeafSplit(new TestingSplitRunner(ImmutableList.of(_ -> secondBlocked, _ -> immediateVoidFuture())));
            ListenableFuture<Void> thirdDone = firstTask.enqueueLeafSplit(new TestingSplitRunner(ImmutableList.of(_ -> {
                thirdStarted.countDown();
                return immediateVoidFuture();
            })));

            executor.scheduleMoreLeafSplits();
            firstBlocked.awaitListenerAdded();

            TaskEntry otherTask = (TaskEntry) executor.addTask(new TaskId(new StageId("query", 1), 2, 1), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            TestFuture otherBlocked = new TestFuture();
            CountDownLatch otherStarted = new CountDownLatch(1);
            ListenableFuture<Void> otherDone = otherTask.enqueueLeafSplit(new TestingSplitRunner(ImmutableList.of(
                    _ -> {
                        otherStarted.countDown();
                        return otherBlocked;
                    },
                    _ -> immediateVoidFuture())));

            firstBlocked.set(null);
            firstDone.get(10, TimeUnit.SECONDS);
            secondBlocked.awaitListenerAdded();

            secondBlocked.set(null);
            secondDone.get(10, TimeUnit.SECONDS);
            assertThat(otherStarted.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(thirdStarted.getCount()).isEqualTo(1);

            otherBlocked.set(null);
            otherDone.get(10, TimeUnit.SECONDS);
            thirdDone.get(10, TimeUnit.SECONDS);
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafCompletionRefillsTaskBelowMinimum()
            throws Exception
    {
        FairScheduler scheduler = FairScheduler.newInstance(2);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, 10, 1);
        try {
            TaskEntry otherTask = (TaskEntry) executor.addTask(new TaskId(new StageId("query", 1), 2, 1), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            TaskEntry task = (TaskEntry) executor.addTask(new TaskId(new StageId("query", 1), 1, 1), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            TestFuture firstBlocked = new TestFuture();
            ListenableFuture<Void> firstDone = task.enqueueLeafSplit(new TestingSplitRunner(ImmutableList.of(_ -> firstBlocked, _ -> immediateVoidFuture())));
            TestFuture secondBlocked = new TestFuture();
            ListenableFuture<Void> secondDone = task.enqueueLeafSplit(new TestingSplitRunner(ImmutableList.of(_ -> secondBlocked, _ -> immediateVoidFuture())));

            executor.scheduleMoreLeafSplits();
            firstBlocked.awaitListenerAdded();

            CountDownLatch otherStarted = new CountDownLatch(1);
            ListenableFuture<Void> otherDone = otherTask.enqueueLeafSplit(new TestingSplitRunner(ImmutableList.of(_ -> {
                otherStarted.countDown();
                return immediateVoidFuture();
            })));

            firstBlocked.set(null);
            firstDone.get(10, TimeUnit.SECONDS);
            secondBlocked.awaitListenerAdded();
            assertThat(otherStarted.getCount()).isEqualTo(1);

            secondBlocked.set(null);
            secondDone.get(10, TimeUnit.SECONDS);
            assertThat(otherStarted.await(10, TimeUnit.SECONDS)).isTrue();
            otherDone.get(10, TimeUnit.SECONDS);
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafCompletionPrefersUnparkedTask()
            throws Exception
    {
        FairScheduler scheduler = FairScheduler.newInstance(2);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 0, 10, 2);
        try {
            TaskEntry parkedTask = (TaskEntry) executor.addTask(new TaskId(new StageId("query", 1), 1, 1), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            executor.enqueueSplits(parkedTask, false, ImmutableList.of(new AdmissionSplit(BlockedReason.OPERATOR, false)));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(executor.getBlockedSplits()).isEqualTo(1));

            TaskEntry otherTask = (TaskEntry) executor.addTask(new TaskId(new StageId("query", 1), 2, 1), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            TestFuture firstBlocked = new TestFuture();
            ListenableFuture<Void> firstDone = otherTask.enqueueLeafSplit(new SourceBlockedSplitRunner(ImmutableList.of(_ -> firstBlocked, _ -> immediateVoidFuture())));
            executor.scheduleMoreLeafSplits();
            firstBlocked.awaitListenerAdded();

            AdmissionSplit parkedTaskQueuedSplit = new AdmissionSplit(BlockedReason.OPERATOR, false);
            executor.enqueueSplits(parkedTask, false, ImmutableList.of(parkedTaskQueuedSplit));
            TestFuture secondBlocked = new TestFuture();
            CountDownLatch secondStarted = new CountDownLatch(1);
            ListenableFuture<Void> secondDone = otherTask.enqueueLeafSplit(new SourceBlockedSplitRunner(ImmutableList.of(
                    _ -> {
                        secondStarted.countDown();
                        return secondBlocked;
                    },
                    _ -> immediateVoidFuture())));

            firstBlocked.set(null);
            firstDone.get(10, TimeUnit.SECONDS);
            assertThat(secondStarted.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(parkedTaskQueuedSplit.isStarted()).isFalse();

            secondBlocked.set(null);
            secondDone.get(10, TimeUnit.SECONDS);
            assertEventually(new Duration(10, SECONDS), () -> assertThat(parkedTaskQueuedSplit.isStarted()).isTrue());
            executor.removeTask(parkedTask);
            executor.removeTask(otherTask);
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(60)
    public void testLeafSplitsFinishingOnStartDoNotNestCompletions()
            throws Exception
    {
        FairScheduler scheduler = FairScheduler.newInstance(8);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, Integer.MAX_VALUE, 16);
        try {
            for (int i = 0; i < 1000; i++) {
                TaskHandle parkedTask = executor.addTask(new TaskId(new StageId("parked", 0), i, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
                executor.enqueueSplits(parkedTask, false, ImmutableList.of(new AdmissionSplit(BlockedReason.OPERATOR, false)));
            }
            assertEventually(new Duration(10, SECONDS), () -> assertThat(executor.getBlockedSplits()).isEqualTo(1000));

            AtomicInteger maxNesting = new AtomicInteger();
            TaskHandle task = executor.addTask(new TaskId(new StageId("short", 0), 0, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            List<SplitRunner> splits = IntStream.range(0, 20_000)
                    .mapToObj(_ -> (SplitRunner) new NestingRecordingSplitRunner(maxNesting))
                    .collect(toImmutableList());
            Futures.allAsList(executor.enqueueSplits(task, false, splits)).get(30, SECONDS);
            assertThat(maxNesting.get()).isBetween(1, 2);
        }
        finally {
            executor.stop();
        }
    }

    @Test
    public void testDestroyCompletesEveryLeafFutureWhenCloseFails()
            throws Exception
    {
        FairScheduler scheduler = FairScheduler.newInstance(1);
        TaskEntry task = new TaskEntry(
                new TaskId(new StageId("query", 1), 1, 1),
                scheduler,
                testingVersionEmbedder(),
                noopTracer(),
                1,
                new Duration(1, MILLISECONDS),
                () -> 0,
                (_, _, _) -> () -> {},
                () -> {},
                _ -> {},
                NO_TASK_MEMORY,
                _ -> Optional.empty());
        TestingSplitRunner failing = new CloseFailingSplitRunner();
        TestingSplitRunner pending = new TestingSplitRunner(ImmutableList.of(_ -> Futures.immediateVoidFuture()));
        ListenableFuture<Void> claimedDone = task.enqueueLeafSplit(failing);
        ListenableFuture<Void> pendingDone = task.enqueueLeafSplit(pending);
        task.claimLeafSplit();

        try {
            assertThatThrownBy(task::destroy)
                    .isInstanceOf(RuntimeException.class)
                    .hasMessage("close failed");

            claimedDone.get();
            pendingDone.get();
            assertThat(failing.isFinished()).isTrue();
            assertThat(pending.isFinished()).isTrue();

            TestingSplitRunner afterDestroy = new TestingSplitRunner(ImmutableList.of(_ -> Futures.immediateVoidFuture()));
            task.enqueueLeafSplit(afterDestroy).get();
            assertThat(afterDestroy.isFinished()).isTrue();
        }
        finally {
            scheduler.close();
        }
    }

    @Test
    public void testMaintenanceSurvivesFailure()
    {
        // scheduleWithFixedDelay stops rescheduling a task that throws, so the wrapper must swallow
        // the failure. It has to catch Error too: the failure an overloaded worker produces is
        // OutOfMemoryError from creating a split's thread.
        AtomicInteger runs = new AtomicInteger();
        Runnable task = ThreadPerDriverTaskExecutor.maintenance(
                () -> {
                    if (runs.incrementAndGet() == 1) {
                        throw new OutOfMemoryError("unable to create native thread");
                    }
                },
                "Error in test task");

        task.run();
        task.run();

        assertThat(runs.get()).isEqualTo(2);
    }

    @Test
    @Timeout(10)
    public void testCancellationWhileProcessing()
            throws ExecutionException, InterruptedException
    {
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(new TaskManagerConfig(), noopTracer(), testingVersionEmbedder());
        executor.start();
        try {
            TaskId taskId = new TaskId(new StageId("query", 1), 1, 1);
            TaskHandle task = executor.addTask(taskId, () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

            CountDownLatch started = new CountDownLatch(1);

            SplitRunner split = new TestingSplitRunner(ImmutableList.of(_ -> {
                started.countDown();
                try {
                    Thread.currentThread().join();
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }

                return Futures.immediateVoidFuture();
            }));

            ListenableFuture<Void> splitDone = executor.enqueueSplits(task, false, ImmutableList.of(split)).get(0);

            started.await();
            executor.removeTask(task);

            splitDone.get();
            assertThat(split.isFinished()).isTrue();
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(10)
    public void testSplitsAcrossPipelines()
            throws ExecutionException, InterruptedException
    {
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(new TaskManagerConfig(), noopTracer(), testingVersionEmbedder());
        executor.start();
        try {
            TaskId taskId = new TaskId(new StageId("query", 1), 1, 1);
            TaskHandle task = executor.addTask(taskId, () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

            // Splits from several pipelines are scheduled under distinct per-pipeline groups; all run.
            ImmutableList.Builder<SplitRunner> splits = ImmutableList.builder();
            for (int pipeline = 0; pipeline < 4; pipeline++) {
                for (int i = 0; i < 5; i++) {
                    splits.add(new TestingSplitRunner(pipeline, ImmutableList.of(_ -> Futures.immediateVoidFuture())));
                }
            }

            List<ListenableFuture<Void>> done = executor.enqueueSplits(task, false, splits.build());
            Futures.allAsList(done).get();

            assertThat(done).hasSize(20);
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(10)
    public void testConsumerDonatesToEveryProducerPipeline()
            throws ExecutionException, InterruptedException
    {
        int firstProducerPipeline = 1;
        int secondProducerPipeline = 2;
        int consumerPipeline = 3;

        FairScheduler scheduler = FairScheduler.newInstance(4);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 3, 10, 8);
        executor.start();
        try {
            TaskId taskId = new TaskId(new StageId("query", 1), 1, 1);
            TaskHandle task = executor.addTask(taskId, () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

            TestFuture input = new TestFuture();
            // A consumer of a local exchange fed by two pipelines, neither of which has scheduled a split
            SplitRunner consumer = new TestingSplitRunner(consumerPipeline, ImmutableList.of(firstProducerPipeline, secondProducerPipeline), List.of(), ImmutableList.of(
                    _ -> input,
                    _ -> Futures.immediateVoidFuture()));

            ListenableFuture<Void> consumerDone = executor.enqueueSplits(task, true, ImmutableList.of(consumer)).get(0);
            input.awaitListenerAdded();

            // the donation creates the producer groups, and it may run after the split registers its
            // first listener on the blocked future
            assertEventually(() -> {
                assertThat(executor.pipelineGroup(taskId, firstProducerPipeline)).isPresent();
                assertThat(executor.pipelineGroup(taskId, secondProducerPipeline)).isPresent();
            });
            Group firstProducer = executor.pipelineGroup(taskId, firstProducerPipeline).orElseThrow();
            Group secondProducer = executor.pipelineGroup(taskId, secondProducerPipeline).orElseThrow();
            assertEventually(() -> {
                assertThat(scheduler.pipelineBoostCount(firstProducer)).isEqualTo(1);
                assertThat(scheduler.pipelineBoostCount(secondProducer)).isEqualTo(1);
            });

            input.set(null);
            consumerDone.get();
            assertThat(scheduler.pipelineBoostCount(firstProducer)).isZero();
            assertThat(scheduler.pipelineBoostCount(secondProducer)).isZero();
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(10)
    public void testProbeDonatesToBuildPipeline()
            throws ExecutionException, InterruptedException
    {
        int buildPipeline = 1;
        int probePipeline = 2;

        FairScheduler scheduler = FairScheduler.newInstance(4);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 3, 10, 8);
        executor.start();
        try {
            TaskId taskId = new TaskId(new StageId("query", 1), 1, 1);
            TaskHandle task = executor.addTask(taskId, () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

            TestFuture buildGate = new TestFuture();
            TestFuture lookupSource = new TestFuture();

            // Build split: parks on a gate, so its pipeline group exists and is running.
            SplitRunner build = new TestingSplitRunner(buildPipeline, ImmutableList.of(
                    _ -> buildGate,
                    _ -> Futures.immediateVoidFuture()));
            // Probe split: blocks on the lookup source and names the build pipeline as its producer.
            SplitRunner probe = new TestingSplitRunner(probePipeline, ImmutableList.of(buildPipeline), List.of(), ImmutableList.of(
                    _ -> lookupSource,
                    _ -> Futures.immediateVoidFuture()));

            ListenableFuture<Void> buildDone = executor.enqueueSplits(task, true, ImmutableList.of(build)).get(0);
            buildGate.awaitListenerAdded();

            ListenableFuture<Void> probeDone = executor.enqueueSplits(task, true, ImmutableList.of(probe)).get(0);
            lookupSource.awaitListenerAdded();

            // The probe's block donated priority to the whole build pipeline.
            Group buildGroup = executor.pipelineGroup(taskId, buildPipeline).orElseThrow();
            assertEventually(() -> assertThat(scheduler.pipelineBoostCount(buildGroup)).isEqualTo(1));

            lookupSource.set(null);
            probeDone.get();
            assertThat(scheduler.pipelineBoostCount(buildGroup)).isZero();

            buildGate.set(null);
            buildDone.get();
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(10)
    public void testDonatesToCoLocatedProducerTask()
            throws ExecutionException, InterruptedException
    {
        FairScheduler scheduler = FairScheduler.newInstance(4);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 3, 10, 8);
        executor.start();
        try {
            TaskId producerId = new TaskId(new StageId("query", 1), 1, 1);
            TaskId consumerId = new TaskId(new StageId("query", 2), 1, 1);
            TaskHandle producer = executor.addTask(producerId, () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            TaskHandle consumer = executor.addTask(consumerId, () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

            TestFuture producerGate = new TestFuture();
            TestFuture consumerData = new TestFuture();

            // Producer task's split parks, so its task group exists and it stays alive to be boosted.
            SplitRunner producerSplit = new TestingSplitRunner(ImmutableList.of(
                    _ -> producerGate,
                    _ -> Futures.immediateVoidFuture()));
            // Consumer task's split blocks and names the co-located producer task.
            SplitRunner consumerSplit = new TestingSplitRunner(0, List.of(), List.of(producerId), ImmutableList.of(
                    _ -> consumerData,
                    _ -> Futures.immediateVoidFuture()));

            ListenableFuture<Void> producerDone = executor.enqueueSplits(producer, true, ImmutableList.of(producerSplit)).get(0);
            producerGate.awaitListenerAdded();

            ListenableFuture<Void> consumerDone = executor.enqueueSplits(consumer, true, ImmutableList.of(consumerSplit)).get(0);
            consumerData.awaitListenerAdded();

            // The consumer's block donated priority to the co-located producer task's group.
            Group producerGroup = executor.taskDonationGroup(producerId).orElseThrow();
            assertEventually(() -> assertThat(scheduler.pipelineBoostCount(producerGroup)).isEqualTo(1));

            consumerData.set(null);
            consumerDone.get();
            assertThat(scheduler.pipelineBoostCount(producerGroup)).isZero();

            producerGate.set(null);
            producerDone.get();
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(10)
    public void testBlocking()
            throws ExecutionException, InterruptedException
    {
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(new TaskManagerConfig(), noopTracer(), testingVersionEmbedder());
        executor.start();

        try {
            TaskId taskId = new TaskId(new StageId("query", 1), 1, 1);
            TaskHandle task = executor.addTask(taskId, () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

            TestFuture blocked = new TestFuture();

            SplitRunner split = new TestingSplitRunner(ImmutableList.of(
                    _ -> blocked,
                    _ -> Futures.immediateVoidFuture()));

            ListenableFuture<Void> splitDone = executor.enqueueSplits(task, false, ImmutableList.of(split)).get(0);

            blocked.awaitListenerAdded();
            blocked.set(null); // unblock the split

            splitDone.get();
            assertThat(split.isFinished()).isTrue();
        }
        finally {
            executor.stop();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(10)
    public void testSplitFailureFailsSplitFuture(boolean intermediate)
    {
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(new TaskManagerConfig(), noopTracer(), testingVersionEmbedder());
        executor.start();

        try {
            TaskId taskId = new TaskId(new StageId("query", 1), 1, 1);
            TaskHandle task = executor.addTask(taskId, () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

            ListenableFuture<Void> splitDone = executor.enqueueSplits(task, intermediate, ImmutableList.of(new PipelineSpanFailingSplitRunner())).get(0);

            assertThatThrownBy(splitDone::get)
                    .isInstanceOf(ExecutionException.class)
                    .hasRootCauseMessage("pipeline span failed");
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(10)
    public void testYielding()
            throws ExecutionException, InterruptedException
    {
        TestingTicker ticker = new TestingTicker();
        FairScheduler scheduler = new FairScheduler(1, "Runner-%d", ticker);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, Integer.MAX_VALUE, Integer.MAX_VALUE);
        executor.start();

        try {
            TaskId taskId = new TaskId(new StageId("query", 1), 1, 1);
            TaskHandle task = executor.addTask(taskId, () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

            Phaser phaser = new Phaser(2);
            SplitRunner split = new TestingSplitRunner(ImmutableList.of(
                    _ -> {
                        phaser.arriveAndAwaitAdvance(); // wait to start
                        phaser.arriveAndAwaitAdvance(); // wait to advance time
                        return Futures.immediateVoidFuture();
                    },
                    _ -> {
                        phaser.arriveAndAwaitAdvance();
                        return Futures.immediateVoidFuture();
                    }));

            ListenableFuture<Void> splitDone = executor.enqueueSplits(task, false, ImmutableList.of(split)).get(0);

            phaser.arriveAndAwaitAdvance(); // wait for split to start

            // cause the task to yield
            ticker.increment(FairScheduler.QUANTUM_NANOS * 2, TimeUnit.NANOSECONDS);
            phaser.arriveAndAwaitAdvance();

            // wait for reschedule
            assertThat(phaser.arriveAndAwaitAdvance()).isEqualTo(3); // wait for reschedule

            splitDone.get();
            assertThat(split.isFinished()).isTrue();
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafAdmissionSkipsParkedTask()
    {
        FairScheduler scheduler = FairScheduler.newInstance(4);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, 4, 1);
        // splits are scheduled only by enqueueSplits and by leaf splits that block on their source
        try {
            TaskHandle parkedTask = addLeafAdmissionTask(executor, "parked", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit parkedSplit = new AdmissionSplit(BlockedReason.OUTPUT, false);
            AdmissionSplit parkedTaskQueuedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
            executor.enqueueSplits(parkedTask, false, ImmutableList.of(parkedSplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(executor.getBlockedSplits()).isEqualTo(1));
            executor.enqueueSplits(parkedTask, false, ImmutableList.of(parkedTaskQueuedSplit));

            TaskHandle readingTask = addLeafAdmissionTask(executor, "reading", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit readingSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
            AdmissionSplit readingTaskQueuedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
            executor.enqueueSplits(readingTask, false, ImmutableList.of(readingSplit, readingTaskQueuedSplit));

            assertEventually(new Duration(10, SECONDS), () -> assertThat(executor.getBlockedSplits()).isEqualTo(3));
            assertThat(readingTaskQueuedSplit.isStarted()).isTrue();
            assertThat(parkedTaskQueuedSplit.isStarted()).isFalse();
            assertThat(executor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(1);
            assertThat(executor.getInFlightLeafSplits()).isEqualTo(2);
            executor.removeTask(parkedTask);
            executor.removeTask(readingTask);
            assertEventually(new Duration(10, SECONDS), () -> assertThat(executor.getBlockedSplits()).isEqualTo(0));
            assertThat(executor.getInFlightLeafSplits()).isEqualTo(0);
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafAdmissionStartsBuildScanBehindParkedProbe()
    {
        FairScheduler scheduler = FairScheduler.newInstance(4);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, 4, 1);
        // splits are scheduled only by enqueueSplits and by leaf splits that block on their source
        try {
            TaskHandle probeTask = addLeafAdmissionTask(executor, "probe", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit probeSplit = new AdmissionSplit(BlockedReason.OPERATOR, false);
            AdmissionSplit probeQueuedSplit = new AdmissionSplit(BlockedReason.OPERATOR, false);
            executor.enqueueSplits(probeTask, false, ImmutableList.of(probeSplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(executor.getBlockedSplits()).isEqualTo(1));
            executor.enqueueSplits(probeTask, false, ImmutableList.of(probeQueuedSplit));

            TaskHandle buildTask = addLeafAdmissionTask(executor, "build", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            List<AdmissionSplit> buildSplits = ImmutableList.of(
                    new AdmissionSplit(BlockedReason.SOURCE, true),
                    new AdmissionSplit(BlockedReason.SOURCE, true),
                    new AdmissionSplit(BlockedReason.SOURCE, true));
            executor.enqueueSplits(buildTask, false, buildSplits);

            assertEventually(new Duration(10, SECONDS), () -> assertThat(buildSplits).allMatch(AdmissionSplit::isStarted));
            assertThat(probeQueuedSplit.isStarted()).isFalse();
            assertThat(executor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(2);
            buildSplits.forEach(AdmissionSplit::release);
            executor.removeTask(probeTask);
            executor.removeTask(buildTask);
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafAdmissionWaitsForFreeSlot()
    {
        FairScheduler scheduler = FairScheduler.newInstance(2);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, 4, 1);
        // splits are scheduled only by enqueueSplits, by leaf splits that block on their source, and by explicit passes
        try {
            TaskHandle taskHandle = addLeafAdmissionTask(executor, "test", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit busySplit = new AdmissionSplit(BlockedReason.OUTPUT, true);
            executor.enqueueSplits(taskHandle, true, ImmutableList.of(busySplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(busySplit.isStarted()).isTrue());

            AdmissionSplit heldSplit = new AdmissionSplit(BlockedReason.SOURCE, true);
            AdmissionSplit queuedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
            executor.enqueueSplits(taskHandle, false, ImmutableList.of(heldSplit, queuedSplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(heldSplit.isStarted()).isTrue());

            AdmissionSplit intermediateSplit = new AdmissionSplit(BlockedReason.OUTPUT, true);
            executor.enqueueSplits(taskHandle, true, ImmutableList.of(intermediateSplit));
            heldSplit.release();

            assertEventually(new Duration(10, SECONDS), () -> assertThat(intermediateSplit.isStarted()).isTrue());
            assertThat(executor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(0);
            assertThat(queuedSplit.isStarted()).isFalse();

            intermediateSplit.release();
            assertEventually(new Duration(10, SECONDS), () -> assertThat(executor.getBlockedSplits()).isEqualTo(2));
            executor.scheduleMoreLeafSplits();
            assertEventually(new Duration(10, SECONDS), () -> assertThat(queuedSplit.isStarted()).isTrue());
            assertThat(executor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(1);
            busySplit.release();
            executor.removeTask(taskHandle);
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafCompletionAdmitsAboveMinDriversIntoIdleSlot()
    {
        FairScheduler scheduler = FairScheduler.newInstance(2);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, 4, 1);
        // splits are scheduled only by enqueueSplits, by leaf splits that block on their source, and by leaf completions
        CountDownLatch finishingSplitStarted = new CountDownLatch(1);
        CountDownLatch finishingSplitReleased = new CountDownLatch(1);
        try {
            TaskHandle taskHandle = addLeafAdmissionTask(executor, "test", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit busySplit = new AdmissionSplit(BlockedReason.OUTPUT, true);
            executor.enqueueSplits(taskHandle, true, ImmutableList.of(busySplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(busySplit.isStarted()).isTrue());

            TestingSplitRunner finishingSplit = new TestingSplitRunner(ImmutableList.of(_ -> {
                finishingSplitStarted.countDown();
                awaitUninterruptibly(finishingSplitReleased);
                return immediateVoidFuture();
            }));
            AdmissionSplit replacementSplit = new AdmissionSplit(BlockedReason.OUTPUT, true);
            AdmissionSplit admittedSplit = new AdmissionSplit(BlockedReason.SOURCE, true);
            executor.enqueueSplits(taskHandle, false, ImmutableList.of(finishingSplit, replacementSplit, admittedSplit));
            awaitUninterruptibly(finishingSplitStarted);
            assertThat(executor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(0);

            busySplit.release();
            assertEventually(new Duration(10, SECONDS), () -> assertThat(executor.getBlockedSplits()).isEqualTo(1));
            finishingSplitReleased.countDown();

            assertEventually(new Duration(10, SECONDS), () -> assertThat(replacementSplit.isStarted()).isTrue());
            assertEventually(new Duration(10, SECONDS), () -> assertThat(admittedSplit.isStarted()).isTrue());
            assertThat(executor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(1);
            replacementSplit.release();
            admittedSplit.release();
            executor.removeTask(taskHandle);
        }
        finally {
            finishingSplitReleased.countDown();
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafAdmissionRefusedWithoutEstimate()
    {
        FairScheduler scheduler = FairScheduler.newInstance(4);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, 4, 1);
        // splits are scheduled only by enqueueSplits and by leaf splits that block on their source
        try {
            TaskHandle taskHandle = addLeafAdmissionTask(executor, "test", new TestingTaskMemory(DataSize.ofBytes(0), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit queuedSplit = assertLeafAdmissionRefused(executor, taskHandle);
            assertThat(queuedSplit.isStarted()).isFalse();
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafAdmissionRefusedNearQueryMemoryLimit()
    {
        FairScheduler scheduler = FairScheduler.newInstance(4);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, 4, 1);
        // splits are scheduled only by enqueueSplits and by leaf splits that block on their source
        try {
            TaskHandle taskHandle = addLeafAdmissionTask(executor, "test", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(20, MEGABYTE), DataSize.of(100, MEGABYTE)));
            AdmissionSplit queuedSplit = assertLeafAdmissionRefused(executor, taskHandle);
            assertThat(queuedSplit.isStarted()).isFalse();
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafAdmissionRefusedAtInFlightCap()
    {
        FairScheduler scheduler = FairScheduler.newInstance(1);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, 4, 1);
        // splits are scheduled only by enqueueSplits and by leaf splits that block on their source
        try {
            TaskHandle taskHandle = addLeafAdmissionTask(executor, "test", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit blockedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
            AdmissionSplit queuedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
            executor.enqueueSplits(taskHandle, false, ImmutableList.of(blockedSplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(executor.getInFlightLeafSplits()).isEqualTo(1));
            executor.enqueueSplits(taskHandle, false, ImmutableList.of(queuedSplit));

            TaskHandle otherTask = addLeafAdmissionTask(executor, "other", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit otherSplit = new AdmissionSplit(BlockedReason.OUTPUT, false);
            executor.enqueueSplits(otherTask, false, ImmutableList.of(otherSplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(otherSplit.isStarted()).isTrue());

            assertThat(executor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(0);
            assertThat(queuedSplit.isStarted()).isFalse();
            executor.removeTask(taskHandle);
            executor.removeTask(otherTask);
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafAdmissionSamplesRunningSplits()
    {
        FairScheduler scheduler = FairScheduler.newInstance(4);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, 4, 1);
        // splits are scheduled only by enqueueSplits and by leaf splits that block on their source
        try {
            TaskHandle taskHandle = addLeafAdmissionTask(executor, "test", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit heldSplit = new AdmissionSplit(BlockedReason.SOURCE, true);
            executor.enqueueSplits(taskHandle, false, ImmutableList.of(heldSplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(heldSplit.isStarted()).isTrue());

            AdmissionSplit queuedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
            executor.enqueueSplits(taskHandle, false, ImmutableList.of(queuedSplit));

            assertEventually(new Duration(10, SECONDS), () -> assertThat(queuedSplit.isStarted()).isTrue());
            assertThat(executor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(1);
            heldSplit.release();
            executor.removeTask(taskHandle);
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafAdmissionDisabled()
    {
        FairScheduler scheduler = FairScheduler.newInstance(4);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, 4, 1, false);
        // splits are scheduled only by enqueueSplits, by leaf completions and by explicit passes
        CountDownLatch finishingSplitStarted = new CountDownLatch(1);
        CountDownLatch finishingSplitReleased = new CountDownLatch(1);
        try {
            TaskHandle taskHandle = addLeafAdmissionTask(executor, "test", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            TestingSplitRunner finishingSplit = new TestingSplitRunner(ImmutableList.of(_ -> {
                finishingSplitStarted.countDown();
                awaitUninterruptibly(finishingSplitReleased);
                return immediateVoidFuture();
            }));
            AdmissionSplit queuedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
            executor.enqueueSplits(taskHandle, false, ImmutableList.of(finishingSplit, queuedSplit));
            awaitUninterruptibly(finishingSplitStarted);
            executor.scheduleMoreLeafSplits();
            assertThat(executor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(0);
            assertThat(queuedSplit.isStarted()).isFalse();

            finishingSplitReleased.countDown();
            assertEventually(new Duration(10, SECONDS), () -> assertThat(queuedSplit.isStarted()).isTrue());
            assertThat(executor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(0);
            executor.removeTask(taskHandle);
        }
        finally {
            finishingSplitReleased.countDown();
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafAdmissionRotatesAcrossTasks()
    {
        FairScheduler scheduler = FairScheduler.newInstance(4);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, 4, 1);
        // splits are scheduled only by enqueueSplits and by explicit passes, and one scheduler slot frees per pass
        try {
            TaskHandle firstTask = addLeafAdmissionTask(executor, "first", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            TaskHandle secondTask = addLeafAdmissionTask(executor, "second", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            List<AdmissionSplit> busySplits = ImmutableList.of(
                    new AdmissionSplit(BlockedReason.OUTPUT, true),
                    new AdmissionSplit(BlockedReason.OUTPUT, true),
                    new AdmissionSplit(BlockedReason.OUTPUT, true));
            executor.enqueueSplits(firstTask, true, busySplits);
            assertEventually(new Duration(10, SECONDS), () -> assertThat(busySplits).allMatch(AdmissionSplit::isStarted));
            List<AdmissionSplit> firstTaskSplits = ImmutableList.of(
                    new AdmissionSplit(BlockedReason.SOURCE, true),
                    new AdmissionSplit(BlockedReason.SOURCE, true),
                    new AdmissionSplit(BlockedReason.SOURCE, true));
            List<AdmissionSplit> secondTaskSplits = ImmutableList.of(
                    new AdmissionSplit(BlockedReason.SOURCE, true),
                    new AdmissionSplit(BlockedReason.SOURCE, true),
                    new AdmissionSplit(BlockedReason.SOURCE, true));
            executor.enqueueSplits(firstTask, false, firstTaskSplits);
            executor.enqueueSplits(secondTask, false, secondTaskSplits);
            assertThat(executor.getTotalRunningLeafSplits()).isEqualTo(2);

            for (AdmissionSplit busySplit : busySplits) {
                int blockedSplits = executor.getBlockedSplits();
                busySplit.release();
                assertEventually(new Duration(10, SECONDS), () -> assertThat(executor.getBlockedSplits()).isEqualTo(blockedSplits + 1));
                executor.scheduleMoreLeafSplits();
            }

            assertEventually(new Duration(10, SECONDS), () -> assertThat(firstTaskSplits.get(1).isStarted()).isTrue());
            assertEventually(new Duration(10, SECONDS), () -> assertThat(secondTaskSplits.get(1).isStarted()).isTrue());
            assertThat(executor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(2);
            assertThat(firstTaskSplits.get(2).isStarted()).isFalse();
            assertThat(secondTaskSplits.get(2).isStarted()).isFalse();
            firstTaskSplits.forEach(AdmissionSplit::release);
            secondTaskSplits.forEach(AdmissionSplit::release);
            executor.removeTask(firstTask);
            executor.removeTask(secondTask);
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testTargetConcurrencyRiseStartsQueuedSplit()
    {
        FairScheduler scheduler = FairScheduler.newInstance(4);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, 4, 4);
        // no periodic passes run, so only the target concurrency rise can start the queued split
        CountDownLatch busySplitReleased = new CountDownLatch(1);
        try {
            TaskEntry task = (TaskEntry) executor.addTask(new TaskId(new StageId("query", 0), 0, 0), () -> 0, 1, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            TestingSplitRunner busySplit = new TestingSplitRunner(ImmutableList.of(
                    _ -> {
                        sleepUninterruptibly(5, MILLISECONDS);
                        return immediateVoidFuture();
                    },
                    _ -> {
                        awaitUninterruptibly(busySplitReleased);
                        return immediateVoidFuture();
                    }));
            AdmissionSplit queuedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
            executor.enqueueSplits(task, false, ImmutableList.of(busySplit, queuedSplit));

            assertEventually(new Duration(10, SECONDS), () -> assertThat(queuedSplit.isStarted()).isTrue());
            assertThat(task.targetConcurrency()).isGreaterThanOrEqualTo(2);
            assertThat(busySplit.isFinished()).isFalse();
            busySplitReleased.countDown();
            executor.removeTask(task);
        }
        finally {
            busySplitReleased.countDown();
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testTargetConcurrencyHoldsWhileOutputBlocks()
            throws InterruptedException
    {
        FairScheduler scheduler = FairScheduler.newInstance(4);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, 4, 4);
        executor.start();
        try {
            TaskEntry task = (TaskEntry) executor.addTask(new TaskId(new StageId("query", 0), 0, 0), () -> 1, 4, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            executor.enqueueSplits(task, false, ImmutableList.of(
                    new AdmissionSplit(BlockedReason.OUTPUT, false),
                    new AdmissionSplit(BlockedReason.OUTPUT, false),
                    new AdmissionSplit(BlockedReason.OUTPUT, false),
                    new AdmissionSplit(BlockedReason.OUTPUT, false)));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(executor.getBlockedSplits()).isEqualTo(4));

            MILLISECONDS.sleep(200);
            assertThat(task.targetConcurrency()).isEqualTo(4);
            executor.removeTask(task);
        }
        finally {
            executor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testTargetConcurrencyHoldsWhileSourceBlocks()
            throws InterruptedException
    {
        FairScheduler scheduler = FairScheduler.newInstance(4);
        ThreadPerDriverTaskExecutor executor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), scheduler, 1, 4, 4);
        executor.start();
        try {
            TaskEntry task = (TaskEntry) executor.addTask(new TaskId(new StageId("query", 0), 0, 0), () -> 0, 1, new Duration(100, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            AdmissionSplit queuedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
            executor.enqueueSplits(task, false, ImmutableList.of(new AdmissionSplit(BlockedReason.SOURCE, false), queuedSplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(executor.getBlockedSplits()).isEqualTo(1));

            MILLISECONDS.sleep(300);
            assertThat(task.targetConcurrency()).isEqualTo(1);
            assertThat(queuedSplit.isStarted()).isFalse();
            executor.removeTask(task);
        }
        finally {
            executor.stop();
        }
    }

    // Blocks a split of the task on its source and returns its queued split once another query's split is admitted.
    private static AdmissionSplit assertLeafAdmissionRefused(ThreadPerDriverTaskExecutor executor, TaskHandle taskHandle)
    {
        AdmissionSplit blockedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
        AdmissionSplit queuedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
        executor.enqueueSplits(taskHandle, false, ImmutableList.of(blockedSplit, queuedSplit));
        assertEventually(new Duration(10, SECONDS), () -> assertThat(executor.getBlockedSplits()).isEqualTo(1));

        TaskHandle otherTask = addLeafAdmissionTask(executor, "other", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
        AdmissionSplit otherQueuedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
        executor.enqueueSplits(otherTask, false, ImmutableList.of(new AdmissionSplit(BlockedReason.SOURCE, false), otherQueuedSplit));
        assertEventually(new Duration(10, SECONDS), () -> assertThat(otherQueuedSplit.isStarted()).isTrue());

        assertThat(executor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(1);
        executor.removeTask(taskHandle);
        executor.removeTask(otherTask);
        return queuedSplit;
    }

    private static TaskHandle addLeafAdmissionTask(ThreadPerDriverTaskExecutor executor, String queryId, TaskMemory taskMemory)
    {
        return executor.addTask(new TaskId(new StageId(queryId, 0), 0, 0), () -> 0, 4, new Duration(1, MILLISECONDS), OptionalInt.empty(), taskMemory);
    }

    private static class TestFuture
            extends AbstractFuture<Void>
    {
        private final CountDownLatch listenerAdded = new CountDownLatch(1);

        @Override
        public void addListener(Runnable listener, Executor executor)
        {
            super.addListener(listener, executor);
            listenerAdded.countDown();
        }

        @Override
        public boolean set(Void value)
        {
            return super.set(value);
        }

        public void awaitListenerAdded()
                throws InterruptedException
        {
            listenerAdded.await();
        }
    }

    private static class TestingSplitRunner
            implements SplitRunner
    {
        private final int pipelineId;
        private final List<Integer> blockedProducerPipelines;
        private final List<TaskId> blockedProducerTasks;
        private final List<Function<Duration, ListenableFuture<Void>>> invocations;
        private int invocation;
        private volatile boolean finished;
        private volatile Thread runnerThread;

        public TestingSplitRunner(List<Function<Duration, ListenableFuture<Void>>> invocations)
        {
            this(0, invocations);
        }

        public TestingSplitRunner(int pipelineId, List<Function<Duration, ListenableFuture<Void>>> invocations)
        {
            this(pipelineId, ImmutableList.of(), List.of(), invocations);
        }

        public TestingSplitRunner(int pipelineId, List<Integer> blockedProducerPipelines, List<TaskId> blockedProducerTasks, List<Function<Duration, ListenableFuture<Void>>> invocations)
        {
            this.pipelineId = pipelineId;
            this.blockedProducerPipelines = blockedProducerPipelines;
            this.blockedProducerTasks = blockedProducerTasks;
            this.invocations = invocations;
        }

        @Override
        public final int getPipelineId()
        {
            return pipelineId;
        }

        @Override
        public List<Integer> getBlockedProducerPipelines()
        {
            return blockedProducerPipelines;
        }

        @Override
        public List<TaskId> getBlockedProducerTasks()
        {
            return blockedProducerTasks;
        }

        @Override
        public Span getPipelineSpan()
        {
            return Span.getInvalid();
        }

        @Override
        public final boolean isFinished()
        {
            return finished;
        }

        @Override
        public final ListenableFuture<Void> processFor(Duration duration)
        {
            ListenableFuture<Void> blocked;

            runnerThread = Thread.currentThread();
            try {
                blocked = invocations.get(invocation).apply(duration);
            }
            finally {
                runnerThread = null;
            }

            invocation++;

            if (invocation == invocations.size()) {
                finished = true;
            }

            return blocked;
        }

        @Override
        public final String getInfo()
        {
            return "";
        }

        @Override
        public void close()
        {
            finished = true;

            Thread runnerThread = this.runnerThread;

            if (runnerThread != null) {
                runnerThread.interrupt();
            }
        }
    }

    private static class CloseFailingSplitRunner
            extends TestingSplitRunner
    {
        public CloseFailingSplitRunner()
        {
            super(ImmutableList.of(_ -> Futures.immediateVoidFuture()));
        }

        @Override
        public void close()
        {
            super.close();
            throw new RuntimeException("close failed");
        }
    }

    private static class PipelineSpanFailingSplitRunner
            extends TestingSplitRunner
    {
        public PipelineSpanFailingSplitRunner()
        {
            super(ImmutableList.of(_ -> Futures.immediateVoidFuture()));
        }

        @Override
        public Span getPipelineSpan()
        {
            throw new RuntimeException("pipeline span failed");
        }
    }

    private static class NestingRecordingSplitRunner
            extends TestingSplitRunner
    {
        private final AtomicInteger maxNesting;

        public NestingRecordingSplitRunner(AtomicInteger maxNesting)
        {
            super(ImmutableList.of(_ -> immediateVoidFuture()));
            this.maxNesting = requireNonNull(maxNesting, "maxNesting is null");
        }

        @Override
        public void close()
        {
            super.close();
            // Count the leaf split completions on this thread's stack.
            long nesting = StackWalker.getInstance().walk(frames -> frames
                    .filter(frame -> frame.getClassName().equals(TaskEntry.class.getName()) && frame.getMethodName().equals("finishLeafSplit"))
                    .count());
            maxNesting.accumulateAndGet(toIntExact(nesting), Math::max);
        }
    }

    private static class SourceBlockedSplitRunner
            extends TestingSplitRunner
    {
        public SourceBlockedSplitRunner(List<Function<Duration, ListenableFuture<Void>>> invocations)
        {
            super(invocations);
        }

        @Override
        public BlockedReason getBlockedReason()
        {
            return BlockedReason.SOURCE;
        }
    }

    private static class AdmissionSplit
            implements SplitRunner
    {
        private final BlockedReason blockedReason;
        private final SettableFuture<Void> released = SettableFuture.create();
        private final ListenableFuture<Void> blocked = SettableFuture.create();
        private volatile boolean started;
        private volatile boolean finished;

        private AdmissionSplit(BlockedReason blockedReason, boolean held)
        {
            this.blockedReason = blockedReason;
            if (!held) {
                released.set(null);
            }
        }

        @Override
        public int getPipelineId()
        {
            return 0;
        }

        @Override
        public Span getPipelineSpan()
        {
            return Span.getInvalid();
        }

        @Override
        public boolean isFinished()
        {
            return finished;
        }

        @Override
        public ListenableFuture<Void> processFor(Duration duration)
        {
            started = true;
            getFutureValue(released);
            return blocked;
        }

        @Override
        public BlockedReason getBlockedReason()
        {
            return blockedReason;
        }

        @Override
        public String getInfo()
        {
            return "admission split";
        }

        @Override
        public void close()
        {
            finished = true;
        }

        public boolean isStarted()
        {
            return started;
        }

        public void release()
        {
            released.set(null);
        }
    }
}
