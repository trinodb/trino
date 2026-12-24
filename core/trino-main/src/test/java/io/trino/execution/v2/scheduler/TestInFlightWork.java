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

import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.DataSize;
import io.trino.memory.MemoryPool;
import io.trino.operator.TaskContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestInFlightWork
{
    private static final long POOL_BYTES = 1024;

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-worker-%s"));
    private final TaskContext task = v2TaskContext(directExecutor(), executor, testSessionBuilder().build(), DataSize.ofBytes(POOL_BYTES));
    private final MemoryPool pool = task.getQueryContext().getMemoryPool();
    private final InFlightWork work = new InFlightWork(task);

    @AfterEach
    public void tearDown()
    {
        executor.shutdownNow();
        assertThat(pool.getFreeBytes()).isEqualTo(POOL_BYTES);
        assertThat(pool.getTaskMemoryReservations()).isEmpty();
    }

    @Test
    public void testCancellationBeforeClaim()
            throws Exception
    {
        Queue<Runnable> queue = new ArrayDeque<>();
        AtomicInteger calls = new AtomicInteger();
        ListenableFuture<Integer> first = work.trySubmit("write", POOL_BYTES, queue::add, calls::incrementAndGet).orElseThrow();
        assertThat(pool.getFreeBytes()).isZero();
        assertThat(work.trySubmit("read", 1, queue::add, calls::incrementAndGet)).isEmpty();
        assertThat(queue).hasSize(1);

        assertThat(first.cancel(false)).isTrue();
        assertThat(first.cancel(false)).isFalse();
        assertThat(pool.getFreeBytes()).isEqualTo(POOL_BYTES);

        ListenableFuture<Integer> next = work.trySubmit("read", POOL_BYTES, queue::add, calls::incrementAndGet).orElseThrow();
        queue.remove().run();
        assertThat(calls.get()).isZero();
        assertThat(pool.getFreeBytes()).isZero();
        queue.remove().run();
        assertThat(next.get(10, SECONDS)).isOne();
        assertThat(work.helperCpuNanos()).hasValue(0);
    }

    @Test
    public void testQueryLimit()
            throws Exception
    {
        task.getQueryContext().initializeMemoryLimits(false, 1);
        AtomicInteger calls = new AtomicInteger();
        assertThat(work.trySubmit("read", 2, directExecutor(), calls::incrementAndGet)).isEmpty();
        assertThat(work.trySubmit("read", 1, directExecutor(), calls::incrementAndGet).orElseThrow().get(10, SECONDS)).isOne();
    }

    @Test
    public void testRejectedSubmission()
    {
        RejectedExecutionException rejection = new RejectedExecutionException();
        assertThatThrownBy(() -> work.trySubmit("write", POOL_BYTES, _ -> {
            assertThat(pool.getFreeBytes()).isZero();
            throw rejection;
        }, () -> 1)).isSameAs(rejection);
        assertThat(work.helperCpuNanos()).hasValue(0);
    }

    @Test
    public void testWorkerFailure()
    {
        RuntimeException failure = new RuntimeException("read failed");
        ListenableFuture<?> result = work.trySubmit("read", POOL_BYTES, executor, () -> {
            assertThat(pool.getFreeBytes()).isZero();
            throw failure;
        }).orElseThrow();
        assertThatThrownBy(() -> result.get(10, SECONDS)).cause().isSameAs(failure);
        assertThat(work.helperCpuNanos().orElseThrow()).isPositive();
    }
}
