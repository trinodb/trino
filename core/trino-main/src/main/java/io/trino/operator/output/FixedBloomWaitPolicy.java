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
import io.airlift.units.Duration;

import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// Waits for the filter up to a fixed timeout from the output's first input page after binding.
final class FixedBloomWaitPolicy
        implements BloomWaitPolicy
{
    private final long timeoutNanos;

    FixedBloomWaitPolicy(Duration timeout)
    {
        this.timeoutNanos = requireNonNull(timeout, "timeout is null").roundTo(NANOSECONDS);
    }

    @Override
    public BloomWait startWait(ListenableFuture<Void> resolved, ScheduledExecutorService executor)
    {
        requireNonNull(resolved, "resolved is null");
        requireNonNull(executor, "executor is null");
        return new FixedWait(resolved, executor, timeoutNanos);
    }

    private static final class FixedWait
            implements BloomWait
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

        private FixedWait(ListenableFuture<Void> resolved, ScheduledExecutorService executor, long timeoutNanos)
        {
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

        @Override
        public ListenableFuture<Void> future()
        {
            // every waiting operator of the task shares the window, so none can cancel it for the others
            return nonCancellationPropagating(future);
        }

        @Override
        public boolean isTimedOut()
        {
            return state.get() == State.TIMED_OUT;
        }

        @Override
        public boolean claimTimeout()
        {
            return isTimedOut() && timeoutClaimed.compareAndSet(false, true);
        }

        @Override
        public void cancel()
        {
            if (timer != null) {
                timer.cancel(false);
            }
        }
    }
}
