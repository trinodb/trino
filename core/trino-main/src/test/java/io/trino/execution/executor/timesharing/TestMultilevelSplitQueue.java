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
package io.trino.execution.executor.timesharing;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.stats.CounterStat;
import io.airlift.stats.TimeStat;
import io.airlift.testing.TestingTicker;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.trino.execution.SplitRunner;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.OptionalInt;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.execution.executor.TestingTaskMemory.NO_TASK_MEMORY;
import static io.trino.execution.executor.timesharing.MultilevelSplitQueue.LEVEL_THRESHOLD_SECONDS;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestMultilevelSplitQueue
{
    @Test
    @Timeout(30)
    void testRemovedSplitIsNotTaken()
            throws Exception
    {
        MultilevelSplitQueue splitQueue = new MultilevelSplitQueue(2);
        TimeSharingTaskHandle taskHandle = createTaskHandle(splitQueue, "test0");
        PrioritizedSplitRunner removed = createSplit(taskHandle, 0);
        PrioritizedSplitRunner kept = createSplit(taskHandle, 1);

        splitQueue.offer(removed);
        splitQueue.removeAll(ImmutableList.of(removed));
        assertThat(splitQueue.size()).isZero();

        splitQueue.offer(kept);
        assertThat(splitQueue.take()).isSameAs(kept);
        assertThat(splitQueue.size()).isZero();
    }

    @Test
    @Timeout(30)
    void testRemoveSplitsOfDestroyedTask()
            throws Exception
    {
        MultilevelSplitQueue splitQueue = new MultilevelSplitQueue(2);
        TimeSharingTaskHandle destroyedTask = createTaskHandle(splitQueue, "test0");
        TimeSharingTaskHandle runningTask = createTaskHandle(splitQueue, "test1");
        PrioritizedSplitRunner taken = createSplit(destroyedTask, 0);
        PrioritizedSplitRunner waiting = createSplit(destroyedTask, 1);
        PrioritizedSplitRunner offered = createSplit(destroyedTask, 2);
        PrioritizedSplitRunner removed = createSplit(runningTask, 0);
        PrioritizedSplitRunner kept = createSplit(runningTask, 1);

        splitQueue.offer(taken);
        splitQueue.offer(waiting);
        assertThat(splitQueue.take()).isSameAs(taken);
        splitQueue.offer(offered);
        splitQueue.offer(removed);
        splitQueue.offer(kept);
        destroyedTask.destroy();
        splitQueue.removeAll(ImmutableList.of(taken, waiting, offered, removed));
        assertThat(splitQueue.size()).isEqualTo(1);

        assertThat(splitQueue.take()).isSameAs(kept);
        assertThat(splitQueue.size()).isZero();
    }

    @Test
    @Timeout(30)
    void testTakeWaitsPastPermitOfDiscardedSplit()
            throws Exception
    {
        MultilevelSplitQueue splitQueue = new MultilevelSplitQueue(2);
        TimeSharingTaskHandle destroyedTask = createTaskHandle(splitQueue, "test0");
        TimeSharingTaskHandle runningTask = createTaskHandle(splitQueue, "test1");
        PrioritizedSplitRunner discarded = createSplit(destroyedTask, 0);
        PrioritizedSplitRunner kept = createSplit(runningTask, 0);

        splitQueue.offer(discarded);
        destroyedTask.destroy();

        FutureTask<PrioritizedSplitRunner> take = new FutureTask<>(splitQueue::take);
        startBlockedTaker(take);

        splitQueue.offer(kept);
        assertThat(take.get()).isSameAs(kept);
        assertThat(splitQueue.size()).isZero();
    }

    @Test
    @Timeout(30)
    void testInterruptedTake()
            throws Exception
    {
        MultilevelSplitQueue splitQueue = new MultilevelSplitQueue(2);
        FutureTask<PrioritizedSplitRunner> take = new FutureTask<>(splitQueue::take);
        startBlockedTaker(take).interrupt();
        assertThatThrownBy(take::get).hasCauseInstanceOf(InterruptedException.class);
    }

    @Test
    @Timeout(30)
    void testTakeInterruptedWaitingForLock()
            throws Exception
    {
        MultilevelSplitQueue splitQueue = new MultilevelSplitQueue(2);
        AtomicReference<Runnable> onGetPriority = new AtomicReference<>();
        TimeSharingTaskHandle taskHandle = createTaskHandle(splitQueue, "test0", onGetPriority);
        PrioritizedSplitRunner first = createSplit(taskHandle, 0);
        PrioritizedSplitRunner second = createSplit(taskHandle, 1);
        splitQueue.offer(first);
        splitQueue.offer(second);

        // the first taker holds the lock while it reads the priority
        CountDownLatch releaseLock = new CountDownLatch(1);
        onGetPriority.set(() -> awaitUninterruptibly(releaseLock));
        FutureTask<PrioritizedSplitRunner> lockHolder = new FutureTask<>(splitQueue::take);
        startBlockedTaker(lockHolder);
        FutureTask<PrioritizedSplitRunner> interrupted = new FutureTask<>(splitQueue::take);
        startBlockedTaker(interrupted).interrupt();
        assertThatThrownBy(interrupted::get).hasCauseInstanceOf(InterruptedException.class);

        releaseLock.countDown();
        assertThat(ImmutableList.of(lockHolder.get(), splitQueue.take())).containsExactlyInAnyOrder(first, second);
    }

    @Test
    @Timeout(30)
    void testOfferWhileTakeDiscardsSplitWhoseLevelChanged()
            throws Exception
    {
        MultilevelSplitQueue splitQueue = new MultilevelSplitQueue(2);
        AtomicReference<Runnable> onGetPriority = new AtomicReference<>();
        TimeSharingTaskHandle destroyedTask = createTaskHandle(splitQueue, "test0", onGetPriority);
        TimeSharingTaskHandle runningTask = createTaskHandle(splitQueue, "test1");
        PrioritizedSplitRunner first = createSplit(runningTask, 0);
        PrioritizedSplitRunner discarded = createSplit(destroyedTask, 0);
        PrioritizedSplitRunner offeredDuringTake = createSplit(runningTask, 1);

        splitQueue.offer(first);
        splitQueue.offer(discarded);
        assertThat(splitQueue.take()).isSameAs(first);

        destroyedTask.addScheduledNanos(SECONDS.toNanos(LEVEL_THRESHOLD_SECONDS[1]));
        destroyedTask.destroy();
        // the take reads the priority after it drains the offered splits
        onGetPriority.set(() -> splitQueue.offer(offeredDuringTake));

        assertThat(splitQueue.take()).isSameAs(offeredDuringTake);
        assertThat(splitQueue.size()).isZero();
    }

    @Test
    @Timeout(30)
    void testTakeSplitWhoseLevelChanged()
            throws Exception
    {
        MultilevelSplitQueue splitQueue = new MultilevelSplitQueue(2);
        TimeSharingTaskHandle taskHandle = createTaskHandle(splitQueue, "test0");
        PrioritizedSplitRunner split = createSplit(taskHandle, 0);

        splitQueue.offer(split);
        taskHandle.addScheduledNanos(SECONDS.toNanos(LEVEL_THRESHOLD_SECONDS[1]));

        assertThat(splitQueue.take()).isSameAs(split);
        assertThat(split.getPriority().getLevel()).isEqualTo(1);
        assertThat(splitQueue.size()).isZero();
    }

    @Test
    @Timeout(60)
    void testConcurrentOfferAndTake()
            throws Exception
    {
        int threads = 4;
        int splitsPerThread = 5_000;
        MultilevelSplitQueue splitQueue = new MultilevelSplitQueue(2);
        TimeSharingTaskHandle runningTask = createTaskHandle(splitQueue, "test0");
        TimeSharingTaskHandle destroyedTask = createTaskHandle(splitQueue, "test1");
        List<PrioritizedSplitRunner> destroyedTaskSplits = new ArrayList<>();
        for (int split = 0; split < 2 * splitsPerThread; split++) {
            destroyedTaskSplits.add(createSplit(destroyedTask, split));
        }
        List<PrioritizedSplitRunner> offeredBeforeDestroy = destroyedTaskSplits.subList(0, splitsPerThread);
        List<PrioritizedSplitRunner> offeredAfterDestroy = destroyedTaskSplits.subList(splitsPerThread, 2 * splitsPerThread);
        Queue<PrioritizedSplitRunner> taken = new ConcurrentLinkedQueue<>();
        CountDownLatch runningTaskSplitsTaken = new CountDownLatch(threads * splitsPerThread);
        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-split-queue-%s"));
        List<Future<?>> futures = new ArrayList<>();
        try {
            for (int thread = 0; thread < threads; thread++) {
                int firstSplitId = thread * splitsPerThread;
                futures.add(executor.submit(() -> {
                    for (int split = 0; split < splitsPerThread; split++) {
                        splitQueue.offer(createSplit(runningTask, firstSplitId + split));
                    }
                }));
                futures.add(executor.submit(() -> {
                    try {
                        while (true) {
                            PrioritizedSplitRunner split = splitQueue.take();
                            taken.add(split);
                            if (split.getTaskHandle() == runningTask) {
                                runningTaskSplitsTaken.countDown();
                            }
                        }
                    }
                    catch (InterruptedException ignored) {
                        // the test stops takers by interrupting them
                    }
                }));
            }
            executor.submit(() -> {
                offeredBeforeDestroy.forEach(splitQueue::offer);
                destroyedTask.destroy();
                splitQueue.removeAll(destroyedTaskSplits);
                offeredAfterDestroy.forEach(splitQueue::offer);
            }).get();
            runningTaskSplitsTaken.await();
        }
        finally {
            executor.shutdownNow();
        }
        for (Future<?> future : futures) {
            future.get();
        }

        assertThat(taken).doesNotHaveDuplicates();
        assertThat(taken).filteredOn(split -> split.getTaskHandle() == runningTask).hasSize(threads * splitsPerThread);
        assertThat(taken).doesNotContainAnyElementsOf(offeredAfterDestroy);
        assertThat(splitQueue.size()).isZero();
    }

    private static Thread startBlockedTaker(FutureTask<PrioritizedSplitRunner> take)
            throws InterruptedException
    {
        Thread taker = new Thread(take, "test-split-queue-taker");
        taker.setDaemon(true);
        taker.start();
        // a take that returns early fails the caller's assertion on its result
        while (taker.getState() != Thread.State.WAITING && !take.isDone()) {
            Thread.sleep(10);
        }
        return taker;
    }

    private static TimeSharingTaskHandle createTaskHandle(MultilevelSplitQueue splitQueue, String queryId)
    {
        return new TimeSharingTaskHandle(new TaskId(new StageId(queryId, 0), 0, 0), splitQueue, () -> 1, 1, new Duration(1, SECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
    }

    private static TimeSharingTaskHandle createTaskHandle(MultilevelSplitQueue splitQueue, String queryId, AtomicReference<Runnable> onGetPriority)
    {
        return new TimeSharingTaskHandle(new TaskId(new StageId(queryId, 0), 0, 0), splitQueue, () -> 1, 1, new Duration(1, SECONDS), OptionalInt.empty(), NO_TASK_MEMORY)
        {
            @Override
            public Priority getPriority()
            {
                Runnable action = onGetPriority.getAndSet(null);
                if (action != null) {
                    action.run();
                }
                return super.getPriority();
            }
        };
    }

    private static PrioritizedSplitRunner createSplit(TimeSharingTaskHandle taskHandle, int splitId)
    {
        return new PrioritizedSplitRunner(
                taskHandle,
                splitId,
                true,
                new TestingSplitRunner(),
                Span.getInvalid(),
                noopTracer(),
                new TestingTicker(),
                new CounterStat(),
                new CounterStat(),
                new TimeStat(),
                new TimeStat());
    }

    private static class TestingSplitRunner
            implements SplitRunner
    {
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
            return false;
        }

        @Override
        public ListenableFuture<Void> processFor(Duration duration)
        {
            return immediateVoidFuture();
        }

        @Override
        public String getInfo()
        {
            return "testing split";
        }

        @Override
        public void close() {}
    }
}
