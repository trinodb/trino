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
import io.trino.execution.v2.memory.MaintenanceHeadroom.Ticket;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.util.concurrent.Futures.getDone;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.execution.v2.memory.ReclaimPriority.EVACUATION;
import static io.trino.execution.v2.memory.ReclaimPriority.ROUTINE;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestMaintenanceHeadroom
{
    @Test
    void testBoundedConcurrencyAndFifoSerialization()
            throws Exception
    {
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(64);
        assertThat(headroom.maxBytes()).isEqualTo(64);
        assertThat(headroom.maxTicketBytes()).isEqualTo(64);
        assertThat(headroom.availableBytes()).isEqualTo(64);

        ListenableFuture<Ticket> f1 = headroom.acquire(32, 32, ROUTINE);
        ListenableFuture<Ticket> f2 = headroom.acquire(32, 32, ROUTINE);
        ListenableFuture<Ticket> f3 = headroom.acquire(32, 32, ROUTINE);
        ListenableFuture<Ticket> f4 = headroom.acquire(32, 32, ROUTINE);

        assertThat(f1.isDone()).isTrue();
        assertThat(f2.isDone()).isTrue();
        assertThat(f3.isDone()).isFalse();
        assertThat(f4.isDone()).isFalse();
        assertThat(headroom.availableBytes()).isEqualTo(0);

        Ticket t1 = getDone(f1);
        Ticket t2 = getDone(f2);
        assertThat(t1.bytes()).isEqualTo(32);
        assertThat(t2.bytes()).isEqualTo(32);

        AtomicInteger wakes = new AtomicInteger();
        f3.addListener(wakes::incrementAndGet, directExecutor());

        t1.close();
        // Second close must be a no-op (no double release or extra wakeup)
        t1.close();
        assertThat(wakes.get()).isEqualTo(1);
        assertThat(f3.isDone()).isTrue();
        assertThat(f4.isDone()).isFalse();
        assertThat(headroom.availableBytes()).isEqualTo(0);

        t2.close();
        assertThat(f4.isDone()).isTrue();
        assertThat(headroom.availableBytes()).isEqualTo(0);

        getDone(f3).close();
        assertThat(headroom.availableBytes()).isEqualTo(32);
        getDone(f4).close();
        assertThat(headroom.availableBytes()).isEqualTo(64);
    }

    @Test
    void testPriorityOrderingAndHeadOfLineFairness()
            throws Exception
    {
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(64);
        Ticket initial = getDone(headroom.acquire(48, 48, ROUTINE));
        assertThat(headroom.availableBytes()).isEqualTo(16);

        // Large routine waiter blocks; smaller routine waiter must not jump ahead of it
        ListenableFuture<Ticket> routineLarge = headroom.acquire(32, 32, ROUTINE);
        ListenableFuture<Ticket> routineSmall = headroom.acquire(16, 16, ROUTINE);
        assertThat(routineLarge.isDone()).isFalse();
        assertThat(routineSmall.isDone()).isFalse();

        // Evacuation request that fits immediately bypasses queued routine waiters
        ListenableFuture<Ticket> urgentSmall = headroom.acquire(16, 16, EVACUATION);
        assertThat(urgentSmall.isDone()).isTrue();
        assertThat(headroom.availableBytes()).isEqualTo(0);
        getDone(urgentSmall).close();
        assertThat(headroom.availableBytes()).isEqualTo(16);

        // Queued evacuation waiters jump ahead of queued routine waiters (FIFO among evacuations)
        ListenableFuture<Ticket> evacuationFirst = headroom.acquire(48, 48, EVACUATION);
        ListenableFuture<Ticket> evacuationSecond = headroom.acquire(16, 16, EVACUATION);
        assertThat(evacuationFirst.isDone()).isFalse();
        // Same priority does not jump head-of-line evacuation waiter
        assertThat(evacuationSecond.isDone()).isFalse();

        initial.close();
        // Now 64 available: serves evacuationFirst (48) + evacuationSecond (16); routine stays queued
        assertThat(evacuationFirst.isDone()).isTrue();
        assertThat(evacuationSecond.isDone()).isTrue();
        assertThat(routineLarge.isDone()).isFalse();
        assertThat(routineSmall.isDone()).isFalse();

        getDone(evacuationFirst).close();
        // 48 available: serves routineLarge (32) + routineSmall (16)
        assertThat(routineLarge.isDone()).isTrue();
        assertThat(routineSmall.isDone()).isTrue();

        getDone(evacuationSecond).close();
        getDone(routineLarge).close();
        getDone(routineSmall).close();
        assertThat(headroom.availableBytes()).isEqualTo(64);
    }

    @Test
    void testAcquireRangeAdaptsToContentionAndMaxTicketCap()
            throws Exception
    {
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(100, 60);
        assertThat(headroom.maxBytes()).isEqualTo(100);
        assertThat(headroom.maxTicketBytes()).isEqualTo(60);

        // Idle: capped at maxTicketBytes (60)
        Ticket first = getDone(headroom.acquire(16, 80, ROUTINE));
        assertThat(first.bytes()).isEqualTo(60);
        assertThat(headroom.availableBytes()).isEqualTo(40);

        // Under contention: shrinks to availableBytes (40) within [16, 80]
        Ticket second = getDone(headroom.acquire(16, 80, ROUTINE));
        assertThat(second.bytes()).isEqualTo(40);
        assertThat(headroom.availableBytes()).isEqualTo(0);

        // Queued when availableBytes < minBytes
        ListenableFuture<Ticket> third = headroom.acquire(24, 50, ROUTINE);
        assertThat(third.isDone()).isFalse();

        second.close();
        assertThat(third.isDone()).isTrue();
        Ticket thirdTicket = getDone(third);
        assertThat(thirdTicket.bytes()).isEqualTo(40);
        assertThat(headroom.availableBytes()).isEqualTo(0);

        first.close();
        thirdTicket.close();
        assertThat(headroom.availableBytes()).isEqualTo(100);
    }

    @Test
    void testConcurrentCancelHeadAndAcquireDrainsBehindWaiter()
            throws Exception
    {
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(100);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            for (int iteration = 0; iteration < 200; iteration++) {
                // Holder stays open throughout: behind waiters must drain without waiting for holder.close()
                Ticket holder = getDone(headroom.acquire(50, 50, ROUTINE));
                ListenableFuture<Ticket> headWaiter = headroom.acquire(100, 100, ROUTINE);
                ListenableFuture<Ticket> behindWaiter = headroom.acquire(10, 10, ROUTINE);
                assertThat(headWaiter.isDone()).isFalse();
                assertThat(behindWaiter.isDone()).isFalse();

                CountDownLatch start = new CountDownLatch(1);
                Future<?> canceller = executor.submit(() -> {
                    awaitQuietly(start);
                    headWaiter.cancel(false);
                });
                Future<ListenableFuture<Ticket>> acquirer = executor.submit(() -> {
                    awaitQuietly(start);
                    return headroom.acquire(20, 20, ROUTINE);
                });

                start.countDown();
                canceller.get(5, SECONDS);
                ListenableFuture<Ticket> acquired = acquirer.get(5, SECONDS);

                // Both behindWaiter (10) and acquired (20) must complete from the 50 free bytes while holder is open
                Ticket behindTicket = behindWaiter.get(5, SECONDS);
                Ticket acquiredTicket = acquired.get(5, SECONDS);
                assertThat(behindTicket.bytes()).isEqualTo(10);
                assertThat(acquiredTicket.bytes()).isEqualTo(20);
                assertThat(headroom.availableBytes()).isEqualTo(20);

                behindTicket.close();
                acquiredTicket.close();
                holder.close();
                assertThat(headroom.availableBytes()).isEqualTo(100);
            }
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testCancelQueuedWaiterUnblocksSmallerWaiterBehindIt()
            throws Exception
    {
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(64);
        Ticket holder = getDone(headroom.acquire(40, 40, ROUTINE));
        assertThat(headroom.availableBytes()).isEqualTo(24);

        ListenableFuture<Ticket> bigWaiter = headroom.acquire(48, 48, ROUTINE);
        ListenableFuture<Ticket> smallWaiter = headroom.acquire(16, 16, ROUTINE);
        assertThat(bigWaiter.isDone()).isFalse();
        assertThat(smallWaiter.isDone()).isFalse();

        assertThat(bigWaiter.cancel(false)).isTrue();
        assertThat(smallWaiter.isDone()).isTrue();
        Ticket small = getDone(smallWaiter);
        assertThat(small.bytes()).isEqualTo(16);
        assertThat(headroom.availableBytes()).isEqualTo(8);

        small.close();
        holder.close();
        assertThat(headroom.availableBytes()).isEqualTo(64);
    }

    @Test
    void testGrantsCompleteOutsideHeadroomLock()
            throws Exception
    {
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(32);
        Ticket first = getDone(headroom.acquire(32, 32, ROUTINE));

        ListenableFuture<Ticket> second = headroom.acquire(32, 32, ROUTINE);
        ListenableFuture<Ticket> third = headroom.acquire(32, 32, ROUTINE);

        AtomicBoolean lockHeldInListener = new AtomicBoolean(true);
        AtomicReference<Throwable> listenerError = new AtomicReference<>();
        second.addListener(() -> {
            try {
                lockHeldInListener.set(Thread.holdsLock(headroom));
                // Re-entering close() synchronously from the grant listener must not deadlock
                getDone(second).close();
            }
            catch (Throwable t) {
                listenerError.set(t);
            }
        }, directExecutor());

        first.close();

        assertThat(listenerError.get()).isNull();
        assertThat(lockHeldInListener.get()).isFalse();
        assertThat(third.isDone()).isTrue();
        getDone(third).close();
        assertThat(headroom.availableBytes()).isEqualTo(32);
    }

    @Test
    void testCancelVsGrantRaceReturnsBytesWithZeroLeak()
            throws Exception
    {
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(64);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            for (int iteration = 0; iteration < 300; iteration++) {
                Ticket holder = getDone(headroom.acquire(64, 64, ROUTINE));
                List<ListenableFuture<Ticket>> waiters = new ArrayList<>(4);
                for (int i = 0; i < 4; i++) {
                    waiters.add(headroom.acquire(32, 32, i % 2 == 0 ? EVACUATION : ROUTINE));
                }

                CountDownLatch start = new CountDownLatch(1);
                Future<?> closer = executor.submit(() -> {
                    awaitQuietly(start);
                    holder.close();
                });
                Future<?> canceller = executor.submit(() -> {
                    awaitQuietly(start);
                    for (ListenableFuture<Ticket> waiter : waiters) {
                        if (!waiter.cancel(false)) {
                            // Cancellation lost the race: caller owns the granted ticket and must close it
                            try {
                                waiter.get().close();
                            }
                            catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        }
                    }
                });

                start.countDown();
                closer.get(5, SECONDS);
                canceller.get(5, SECONDS);

                assertThat(headroom.availableBytes()).isEqualTo(64);
            }
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testValidationAndDisabledHeadroom()
    {
        assertThat(MaintenanceHeadroom.NONE.maxBytes()).isEqualTo(0);
        assertThat(MaintenanceHeadroom.NONE.maxTicketBytes()).isEqualTo(0);
        assertThatThrownBy(() -> MaintenanceHeadroom.NONE.acquire(1, 1, ROUTINE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("exceeds maxTicketBytes");

        MaintenanceHeadroom headroom = new MaintenanceHeadroom(64, 32);
        assertThatThrownBy(() -> headroom.acquire(0, 16, ROUTINE))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> headroom.acquire(16, 8, ROUTINE))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> headroom.acquire(33, 33, ROUTINE))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new MaintenanceHeadroom(-1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new MaintenanceHeadroom(32, 64))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static void awaitQuietly(CountDownLatch latch)
    {
        try {
            latch.await();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }
}
