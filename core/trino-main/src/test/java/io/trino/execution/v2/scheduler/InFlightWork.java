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
import com.google.common.util.concurrent.ListenableFutureTask;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.TaskContext;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static java.util.Objects.requireNonNull;

/// Task-owned work that can outlive the driver which submitted it.
public final class InFlightWork
{
    private static final ThreadMXBean THREADS = ManagementFactory.getThreadMXBean();

    private final AggregatedMemoryContext memory;
    private final LongAdder helperCpuNanos = new LongAdder();
    private volatile boolean cpuTimeAvailable;

    public InFlightWork(TaskContext task)
    {
        memory = task.aggregateUserMemoryContext();
        cpuTimeAvailable = task.isCpuTimerEnabled() && THREADS.isCurrentThreadCpuTimeSupported();
    }

    /// Reserve before submission. An empty result means the caller still owns the work.
    /// The reservation covers working storage until the call returns. A result retaining
    /// storage beyond that point needs its own reservation.
    public <T> Optional<ListenableFuture<T>> trySubmit(String allocationTag, long bytes, Executor executor, Callable<T> action)
    {
        checkArgument(bytes >= 0, "bytes is negative");
        requireNonNull(executor, "executor is null");
        requireNonNull(action, "action is null");

        LocalMemoryContext reservation = memory.newLocalMemoryContext(allocationTag);
        if (!reservation.trySetBytes(bytes)) {
            reservation.close();
            return Optional.empty();
        }

        long submitter = Thread.currentThread().threadId();
        AtomicReference<Callable<T>> pending = new AtomicReference<>(action);
        ListenableFutureTask<T> result = ListenableFutureTask.create(() -> {
            Callable<T> claimed = pending.getAndSet(null);
            if (claimed == null) {
                throw new CancellationException();
            }
            try {
                return execute(claimed, submitter);
            }
            finally {
                reservation.close();
            }
        });
        // Cancelling a queued call detaches the action from the queue entry. After the
        // worker claims it, only that worker can release the reservation, even on cancel.
        result.addListener(() -> {
            if (pending.getAndSet(null) != null) {
                reservation.close();
            }
        }, directExecutor());
        try {
            executor.execute(result);
        }
        catch (RuntimeException | Error failure) {
            result.cancel(false);
            throw failure;
        }
        return Optional.of(result);
    }

    private <T> T execute(Callable<T> action, long submitter)
            throws Exception
    {
        // Inline execution is already charged to the driver.
        if (Thread.currentThread().threadId() == submitter || !cpuTimeAvailable) {
            return action.call();
        }
        long start = THREADS.getCurrentThreadCpuTime();
        try {
            return action.call();
        }
        finally {
            long end = THREADS.getCurrentThreadCpuTime();
            if (start < 0 || end < start) {
                cpuTimeAvailable = false;
            }
            else {
                helperCpuNanos.add(end - start);
            }
        }
    }

    /// Settled helper CPU, separate from driver statistics. A cancelled result can still
    /// have work running, and that CPU is charged here when the worker exits.
    public OptionalLong helperCpuNanos()
    {
        return cpuTimeAvailable ? OptionalLong.of(helperCpuNanos.sum()) : OptionalLong.empty();
    }
}
