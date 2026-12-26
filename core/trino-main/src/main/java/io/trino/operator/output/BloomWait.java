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
package io.trino.operator.output;

import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;

import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// The window in which a partitioned output holds its input back for the Bloom filter of the join it feeds.
///
/// Rows the output sends before the filter arrives pass unfiltered, so waiting saves the rows that would stream out while
/// the filter is still on its way. The price is that same time in wall time, so the window ends after a fixed timeout
/// from the output's first input page after binding. A task opens at most one window per output, which all its
/// operators share.
final class BloomWait
{
    private enum State
    {
        WAITING,
        RESOLVED,
        TIMED_OUT,
    }

    private final SettableFuture<Void> future = SettableFuture.create();
    private final AtomicReference<State> state = new AtomicReference<>(State.WAITING);
    private final AtomicBoolean timeoutClaimed = new AtomicBoolean();
    private final ScheduledFuture<?> timer;

    /// Opens the window. `resolved` is done once the filter's snapshot arrived, whatever it holds.
    BloomWait(ListenableFuture<Void> resolved, ScheduledExecutorService executor, long timeoutNanos)
    {
        requireNonNull(resolved, "resolved is null");
        requireNonNull(executor, "executor is null");
        if (resolved.isDone()) {
            end(State.RESOLVED);
            timer = null;
            return;
        }
        if (timeoutNanos <= 0) {
            end(State.TIMED_OUT);
            timer = null;
            return;
        }
        timer = executor.schedule(() -> end(State.TIMED_OUT), timeoutNanos, NANOSECONDS);
        // the listener of a resolved future runs at once, so the timer is cancelled whichever completes first
        resolved.addListener(
                () -> {
                    end(State.RESOLVED);
                    timer.cancel(false);
                },
                directExecutor());
    }

    private void end(State reason)
    {
        if (state.compareAndSet(State.WAITING, reason)) {
            future.set(null);
        }
    }

    /// Done when the output stops holding its input back.
    ListenableFuture<Void> future()
    {
        // every waiting operator of the task shares the window, so none can cancel it for the others
        return nonCancellationPropagating(future);
    }

    /// Whether the window ended before the filter arrived, for the first caller only, so a task counts the timeout of its
    /// window once however many operators waited in it.
    boolean claimTimeout()
    {
        return state.get() == State.TIMED_OUT && timeoutClaimed.compareAndSet(false, true);
    }

    /// Releases the window's timer. The output calls it once all its operators closed, whether or not the window ended.
    void cancel()
    {
        if (timer != null) {
            timer.cancel(false);
        }
    }
}
