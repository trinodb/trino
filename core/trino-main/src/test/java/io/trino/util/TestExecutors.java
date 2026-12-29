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
package io.trino.util;

import io.opentelemetry.context.Context;
import io.opentelemetry.context.ContextKey;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static io.trino.util.Executors.runConcurrently;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestExecutors
{
    private static final ContextKey<String> KEY = ContextKey.named("test");

    @Test
    public void testRunConcurrently()
    {
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger maxInFlight = new AtomicInteger();
        AtomicInteger contextValues = new AtomicInteger();
        // each group of 4 tasks waits until all of them run, so the tasks only finish if 4 run at once
        CyclicBarrier allRunning = new CyclicBarrier(4);
        List<Runnable> tasks = IntStream.range(0, 20)
                .<Runnable>mapToObj(_ -> () -> {
                    maxInFlight.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
                    if ("value".equals(Context.current().get(KEY))) {
                        contextValues.incrementAndGet();
                    }
                    await(allRunning);
                    inFlight.decrementAndGet();
                })
                .toList();

        try (var _ = Context.current().with(KEY, "value").makeCurrent()) {
            runConcurrently(tasks, 4);
        }

        assertThat(maxInFlight.get()).isEqualTo(4);
        assertThat(inFlight.get()).isZero();
        assertThat(contextValues.get()).isEqualTo(20);
    }

    @Test
    @Timeout(10)
    public void testFailureStopsOtherTasks()
    {
        CountDownLatch blockedTasksStarted = new CountDownLatch(3);
        AtomicInteger interruptedTasks = new AtomicInteger();
        Runnable blockedTask = () -> {
            blockedTasksStarted.countDown();
            try {
                new CountDownLatch(1).await();
            }
            catch (InterruptedException _) {
                interruptedTasks.incrementAndGet();
            }
        };
        Runnable failingTask = () -> {
            try {
                blockedTasksStarted.await();
            }
            catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            throw new IllegalStateException("task failed");
        };
        AtomicInteger skippedTasks = new AtomicInteger();

        assertThatThrownBy(() -> runConcurrently(List.of(blockedTask, blockedTask, blockedTask, failingTask, skippedTasks::incrementAndGet), 4))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("task failed");
        // the call returns only once the blocked tasks have stopped
        assertThat(interruptedTasks.get()).isEqualTo(3);
        assertThat(skippedTasks.get()).isZero();
    }

    @Test
    @Timeout(10)
    public void testInterruptStopsTasks()
            throws Exception
    {
        CountDownLatch tasksStarted = new CountDownLatch(2);
        AtomicInteger interruptedTasks = new AtomicInteger();
        Runnable blockedTask = () -> {
            tasksStarted.countDown();
            try {
                new CountDownLatch(1).await();
            }
            catch (InterruptedException _) {
                interruptedTasks.incrementAndGet();
            }
        };
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicReference<Boolean> interruptFlag = new AtomicReference<>();
        Thread caller = new Thread(() -> {
            try {
                runConcurrently(List.of(blockedTask, blockedTask), 2);
            }
            catch (Throwable t) {
                failure.set(t);
            }
            interruptFlag.set(Thread.currentThread().isInterrupted());
        });
        caller.start();
        tasksStarted.await();
        caller.interrupt();
        caller.join();

        assertThat(failure.get())
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Interrupted");
        assertThat(interruptFlag.get()).isTrue();
        assertThat(interruptedTasks.get()).isEqualTo(2);
    }

    private static void await(CyclicBarrier barrier)
    {
        try {
            barrier.await(10, SECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
        catch (BrokenBarrierException | TimeoutException e) {
            throw new RuntimeException(e);
        }
    }
}
