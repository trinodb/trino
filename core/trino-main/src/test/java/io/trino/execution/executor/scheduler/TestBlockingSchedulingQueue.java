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
package io.trino.execution.executor.scheduler;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static org.assertj.core.api.Assertions.assertThat;

public class TestBlockingSchedulingQueue
{
    @Test
    public void testStartsTasksWhileSlotsAreFree()
    {
        TestingDispatcher dispatcher = new TestingDispatcher(1);
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1, List::of);

        queue.startGroup("G1");
        queue.enqueue("G1", "T1", 1);
        queue.enqueue("G1", "T2", 2);
        assertThat(dispatcher.started()).containsExactly("T1");

        dispatcher.addSlot();
        queue.finish("G1", "T1", 1);
        assertThat(dispatcher.started()).containsExactly("T1", "T2");
        assertThat(queue.getTasks("G1")).containsExactly("T2");
        assertThat(dispatcher.rejected()).isEmpty();
        assertThat(dispatcher.freeSlots()).isEqualTo(0);
    }

    @Test
    public void testDispatchRequestStartsRunnableTask()
    {
        TestingDispatcher dispatcher = new TestingDispatcher(0);
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1, List::of);

        queue.startGroup("G1");
        queue.enqueue("G1", "T1", 1);
        assertThat(dispatcher.started()).isEmpty();

        dispatcher.addSlot();
        queue.dispatch();
        assertThat(dispatcher.started()).containsExactly("T1");
        assertThat(dispatcher.freeSlots()).isEqualTo(0);
    }

    @Test
    public void testRejectsTaskOfRemovedGroup()
    {
        TestingDispatcher dispatcher = new TestingDispatcher(1);
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1, List::of);

        queue.startGroup("G1");
        assertThat(queue.finishGroup("G1")).isEmpty();

        queue.enqueue("G1", "T1", 1);
        queue.block("G1", "T2", 1);
        queue.finish("G1", "T3", 1);
        assertThat(dispatcher.rejected()).containsExactly("T1", "T2");
        assertThat(dispatcher.started()).isEmpty();
        assertThat(queue.getTasks("G1")).isEmpty();
        assertThat(dispatcher.freeSlots()).isEqualTo(1);
    }

    @Test
    public void testBlockedTaskStartsAfterEnqueue()
    {
        TestingDispatcher dispatcher = new TestingDispatcher(1);
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1, List::of);

        queue.startGroup("G1");
        queue.enqueue("G1", "T1", 1);
        assertThat(dispatcher.started()).containsExactly("T1");

        dispatcher.addSlot();
        queue.block("G1", "T1", 1);
        assertThat(dispatcher.started()).containsExactly("T1");
        assertThat(queue.getTasks("G1")).containsExactly("T1");

        queue.enqueue("G1", "T1", 0);
        assertThat(dispatcher.started()).containsExactly("T1", "T1");
        assertThat(dispatcher.freeSlots()).isEqualTo(0);
    }

    @Test
    public void testFinishGroupGivesSlotToRemainingTask()
    {
        TestingDispatcher dispatcher = new TestingDispatcher(0);
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1, List::of);

        queue.startGroup("G1");
        queue.startGroup("G2");
        queue.enqueue("G1", "T1", 1);
        queue.enqueue("G2", "T2", 2);

        dispatcher.addSlot();
        assertThat(queue.finishGroup("G1")).containsExactly("T1");
        assertThat(dispatcher.started()).containsExactly("T2");
        assertThat(dispatcher.rejected()).isEmpty();
        assertThat(dispatcher.freeSlots()).isEqualTo(0);
    }

    @Test
    public void testDispatchesAgainWhenStartFails()
    {
        TestingDispatcher dispatcher = new TestingDispatcher(0);
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1, List::of);

        queue.startGroup("G1");
        queue.enqueue("G1", "T1", 1);
        queue.enqueue("G1", "T2", 2);

        dispatcher.cancel("T1");
        dispatcher.addSlot();
        queue.dispatch();
        assertThat(dispatcher.started()).containsExactly("T2");
        assertThat(dispatcher.freeSlots()).isEqualTo(0);
    }

    @Test
    public void testFinishAllRemovesGroups()
    {
        TestingDispatcher dispatcher = new TestingDispatcher(1);
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1, List::of);

        queue.startGroup("G1");
        queue.startGroup("G2");
        queue.enqueue("G1", "T1", 1);
        queue.enqueue("G2", "T2", 2);
        assertThat(dispatcher.started()).containsExactly("T1");

        assertThat(queue.finishAll()).containsExactlyInAnyOrder("T1", "T2");

        queue.enqueue("G1", "T3", 1);
        queue.block("G2", "T4", 1);
        assertThat(dispatcher.rejected()).containsExactly("T3", "T4");
        assertThat(dispatcher.started()).containsExactly("T1");
        assertThat(dispatcher.freeSlots()).isEqualTo(0);
    }

    @Test
    public void testFailedUpdateRejectsItsTask()
    {
        TestingDispatcher dispatcher = new TestingDispatcher(1);
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1, List::of);

        queue.startGroup("G1");
        queue.enqueue("G1", "T1", 1);
        dispatcher.addSlot();
        queue.block("G1", "T1", 1);

        // the group is already blocked
        queue.block("G1", "T2", 1);
        assertThat(dispatcher.rejected()).containsExactly("T2");

        queue.enqueue("G1", "T1", 0);
        assertThat(dispatcher.started()).containsExactly("T1", "T1");
        assertThat(dispatcher.freeSlots()).isEqualTo(0);
    }

    @Test
    public void testFailedStartRejectsItsTask()
    {
        TestingDispatcher dispatcher = new TestingDispatcher(0);
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1, List::of);

        queue.startGroup("G1");
        queue.enqueue("G1", "T1", 1);
        queue.enqueue("G1", "T2", 2);
        queue.enqueue("G1", "T3", 3);

        dispatcher.failStart("T1");
        dispatcher.addSlot();
        dispatcher.addSlot();
        queue.dispatch();
        assertThat(dispatcher.rejected()).containsExactly("T1");
        assertThat(dispatcher.started()).containsExactly("T2", "T3");
        assertThat(dispatcher.freeSlots()).isEqualTo(0);
    }

    @Test
    @Timeout(30)
    public void testReadAppliesPendingUpdates()
            throws Exception
    {
        int pendingUpdates = 200;
        CountDownLatch lockReleased = new CountDownLatch(1);
        CountDownLatch finishStart = new CountDownLatch(1);
        TestingDispatcher dispatcher = new TestingDispatcher(1)
        {
            @Override
            public boolean start(String task)
            {
                lockReleased.countDown();
                awaitUninterruptibly(finishStart);
                return super.start(task);
            }
        };
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1, List::of);
        queue.startGroup("G1");

        ExecutorService executor = newSingleThreadExecutor(daemonThreadsNamed("lock-holder"));
        try {
            dispatcher.holdLockOnNextReserve();
            Future<?> lockHolder = executor.submit(() -> queue.enqueue("G1", "T0", 0));
            dispatcher.awaitLockHeld();

            // the lock holder is the only thread that can apply these updates
            for (int task = 1; task <= pendingUpdates; task++) {
                queue.enqueue("G1", "T" + task, task);
            }
            dispatcher.releaseLock();
            lockReleased.await();

            List<String> expected = IntStream.rangeClosed(0, pendingUpdates)
                    .mapToObj(task -> "T" + task)
                    .collect(toImmutableList());
            assertEqualsIgnoreOrder(queue.getTasks("G1"), expected);

            finishStart.countDown();
            lockHolder.get();
            assertThat(dispatcher.started()).containsExactly("T0");
            assertThat(dispatcher.freeSlots()).isEqualTo(0);
        }
        finally {
            dispatcher.releaseLock();
            finishStart.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    @Timeout(30)
    public void testReadAppliesUpdatesPostedWhileItHoldsLock()
            throws Exception
    {
        TestingDispatcher dispatcher = new TestingDispatcher(0);
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1);
        queue.startGroup("G1");
        queue.enqueue("G1", "T1", 1);

        ExecutorService executor = newSingleThreadExecutor(daemonThreadsNamed("reader"));
        try {
            dispatcher.addSlot();
            dispatcher.holdLockOnNextReserve();
            Future<?> reader = executor.submit(() -> queue.getTasks("G1"));
            dispatcher.awaitLockHeld();

            // the reader is the only thread that can apply this update
            dispatcher.addSlot();
            queue.enqueue("G1", "T2", 2);
            dispatcher.releaseLock();
            reader.get();

            assertThat(dispatcher.started()).containsExactly("T1", "T2");
            assertThat(dispatcher.freeSlots()).isEqualTo(0);
        }
        finally {
            dispatcher.releaseLock();
            executor.shutdownNow();
        }
    }

    @Test
    @Timeout(30)
    public void testLockHolderAppliesAllPendingUpdates()
            throws Exception
    {
        int pendingUpdates = 200;
        TestingDispatcher dispatcher = new TestingDispatcher(1);
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1, List::of);
        queue.startGroup("G1");

        ExecutorService executor = newSingleThreadExecutor(daemonThreadsNamed("lock-holder"));
        try {
            dispatcher.holdLockOnNextReserve();
            Future<?> lockHolder = executor.submit(() -> queue.enqueue("G1", "T0", 0));
            dispatcher.awaitLockHeld();

            for (int task = 1; task <= pendingUpdates; task++) {
                dispatcher.addSlot();
                queue.enqueue("G1", "T" + task, task);
            }
            dispatcher.releaseLock();
            lockHolder.get();

            List<String> expected = IntStream.rangeClosed(0, pendingUpdates)
                    .mapToObj(task -> "T" + task)
                    .collect(toImmutableList());
            assertEqualsIgnoreOrder(dispatcher.started(), expected);
            assertThat(dispatcher.freeSlots()).isEqualTo(0);
        }
        finally {
            dispatcher.releaseLock();
            executor.shutdownNow();
        }
    }

    @Test
    @Timeout(30)
    public void testAppliesBlockEnqueueAndFinishInOneBatch()
            throws Exception
    {
        TestingDispatcher dispatcher = new TestingDispatcher(2);
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1, List::of);
        queue.startGroup("G1");
        queue.startGroup("G2");
        queue.enqueue("G1", "T1", 1);
        queue.enqueue("G2", "T2", 2);
        assertThat(dispatcher.started()).containsExactly("T1", "T2");

        ExecutorService executor = newSingleThreadExecutor(daemonThreadsNamed("lock-holder"));
        try {
            dispatcher.addSlot();
            dispatcher.holdLockOnNextReserve();
            Future<?> lockHolder = executor.submit(() -> queue.enqueue("G1", "T3", 3));
            dispatcher.awaitLockHeld();

            dispatcher.addSlot();
            queue.block("G1", "T1", 1);
            queue.enqueue("G1", "T1", 0);
            dispatcher.addSlot();
            queue.finish("G2", "T2", 1);
            dispatcher.releaseLock();
            lockHolder.get();

            assertThat(dispatcher.started()).containsExactly("T1", "T2", "T3", "T1");
            assertThat(queue.getTasks("G1")).containsExactlyInAnyOrder("T1", "T3");
            assertThat(queue.getTasks("G2")).isEmpty();
            assertThat(dispatcher.rejected()).isEmpty();
            assertThat(dispatcher.freeSlots()).isEqualTo(1);
        }
        finally {
            dispatcher.releaseLock();
            executor.shutdownNow();
        }
    }

    @Test
    @Timeout(60)
    public void testConcurrentPostersStartEveryTaskOnce()
            throws Exception
    {
        int posters = 8;
        int tasksPerPoster = 500;
        int slots = 2;
        LinkedBlockingQueue<String> running = new LinkedBlockingQueue<>();
        TestingDispatcher dispatcher = new TestingDispatcher(slots)
        {
            @Override
            public boolean start(String task)
            {
                boolean started = super.start(task);
                running.add(task);
                return started;
            }
        };
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1, List::of);

        ExecutorService executor = newFixedThreadPool(posters, daemonThreadsNamed("poster-%s"));
        try {
            CountDownLatch startPosting = new CountDownLatch(1);
            ImmutableList.Builder<Future<?>> futures = ImmutableList.builder();
            ImmutableList.Builder<String> expected = ImmutableList.builder();
            for (int poster = 0; poster < posters; poster++) {
                String group = "G" + poster;
                queue.startGroup(group);
                List<String> tasks = IntStream.range(0, tasksPerPoster)
                        .mapToObj(task -> group + "/T" + task)
                        .collect(toImmutableList());
                expected.addAll(tasks);
                futures.add(executor.submit(() -> {
                    awaitUninterruptibly(startPosting);
                    for (String task : tasks) {
                        queue.enqueue(group, task, 1);
                    }
                }));
            }
            startPosting.countDown();

            for (int finished = 0; finished < posters * tasksPerPoster; finished++) {
                String task = running.take();
                dispatcher.addSlot();
                queue.finish(task.substring(0, task.indexOf('/')), task, 1);
            }
            for (Future<?> future : futures.build()) {
                future.get();
            }

            assertEqualsIgnoreOrder(dispatcher.started(), expected.build());
            assertThat(dispatcher.rejected()).isEmpty();
            assertThat(dispatcher.freeSlots()).isEqualTo(slots);
        }
        finally {
            executor.shutdownNow();
        }
    }

    private static class TestingDispatcher
            implements BlockingSchedulingQueue.Dispatcher<String>
    {
        private final Semaphore freeSlots;
        private final Set<String> cancelled = ConcurrentHashMap.newKeySet();
        private final Set<String> failingStarts = ConcurrentHashMap.newKeySet();
        private final List<String> started = new CopyOnWriteArrayList<>();
        private final List<String> rejected = new CopyOnWriteArrayList<>();
        private final AtomicBoolean holdLockOnNextReserve = new AtomicBoolean();
        private final CountDownLatch lockHeld = new CountDownLatch(1);
        private final CountDownLatch releaseLock = new CountDownLatch(1);

        TestingDispatcher(int slots)
        {
            freeSlots = new Semaphore(slots);
        }

        void addSlot()
        {
            freeSlots.release();
        }

        int freeSlots()
        {
            return freeSlots.availablePermits();
        }

        void cancel(String task)
        {
            cancelled.add(task);
        }

        void failStart(String task)
        {
            failingStarts.add(task);
        }

        /// The next reservation that claims a slot waits under the queue lock for [#releaseLock].
        void holdLockOnNextReserve()
        {
            holdLockOnNextReserve.set(true);
        }

        void awaitLockHeld()
                throws InterruptedException
        {
            lockHeld.await();
        }

        void releaseLock()
        {
            releaseLock.countDown();
        }

        List<String> started()
        {
            return ImmutableList.copyOf(started);
        }

        List<String> rejected()
        {
            return ImmutableList.copyOf(rejected);
        }

        @Override
        public boolean tryReserve()
        {
            if (!freeSlots.tryAcquire()) {
                return false;
            }
            if (holdLockOnNextReserve.compareAndSet(true, false)) {
                lockHeld.countDown();
                awaitUninterruptibly(releaseLock);
            }
            return true;
        }

        @Override
        public boolean start(String task)
        {
            if (failingStarts.contains(task)) {
                freeSlots.release();
                throw new IllegalStateException("Failed to start " + task);
            }
            if (cancelled.contains(task)) {
                freeSlots.release();
                return false;
            }
            started.add(task);
            return true;
        }

        @Override
        public void reject(String task)
        {
            rejected.add(task);
        }
    }
}
