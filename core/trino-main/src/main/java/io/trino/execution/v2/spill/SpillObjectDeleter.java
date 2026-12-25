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
package io.trino.execution.v2.spill;

import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import io.trino.spi.spill.SpillObjectStore;
import jakarta.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// Deletes objects in the background, one batch at a time, so no operator waits
/// for a deletion or fails because of one. An object's charge is held until the
/// object is gone, or until this gives up on it and leaves it to the storage to
/// expire.
@ThreadSafe
final class SpillObjectDeleter
{
    private static final Logger log = Logger.get(SpillObjectDeleter.class);

    private static final int MAX_BATCH_SIZE = 1000;
    private static final int MAX_ATTEMPTS = 5;

    private final SpillObjectStore store;
    private final Executor executor;
    private final ScheduledExecutorService scheduler;

    @GuardedBy("this")
    private final Queue<Deletion> pending = new ArrayDeque<>();
    // Set while a batch is running or waits to be retried, so there is only ever one.
    @GuardedBy("this")
    private boolean running;
    // Present while waiting for the next retry.
    @GuardedBy("this")
    @Nullable
    private ScheduledFuture<?> retry;
    @GuardedBy("this")
    private boolean stopped;

    /// Deletes run on `executor`. `scheduler` only starts retries.
    SpillObjectDeleter(SpillObjectStore store, Executor executor, ScheduledExecutorService scheduler)
    {
        this.store = requireNonNull(store, "store is null");
        this.executor = requireNonNull(executor, "executor is null");
        this.scheduler = requireNonNull(scheduler, "scheduler is null");
    }

    /// Delete the object and then release its charge. The charge is null for an
    /// object that this worker does not pay for.
    void delete(String key, @Nullable RemoteSpillTracker.Charge charge)
    {
        requireNonNull(key, "key is null");
        Deletion deletion = new Deletion(key, charge, 0);
        boolean start = false;
        boolean accepted = false;
        synchronized (this) {
            if (!stopped) {
                accepted = true;
                pending.add(deletion);
                start = !running;
                running = true;
            }
        }
        if (!accepted) {
            abandon(ImmutableList.of(deletion), null);
        }
        else if (start) {
            startDeleting();
        }
    }

    /// Give the pending deletions until the timeout, without further retries.
    /// Later ones are not attempted.
    void stop(long timeoutMillis)
    {
        synchronized (this) {
            stopped = true;
        }
        retryNow();

        long deadlineNanos = System.nanoTime() + MILLISECONDS.toNanos(timeoutMillis);
        List<Deletion> abandoned;
        synchronized (this) {
            try {
                long remainingNanos = deadlineNanos - System.nanoTime();
                while (running && remainingNanos > 0) {
                    NANOSECONDS.timedWait(this, remainingNanos);
                    remainingNanos = deadlineNanos - System.nanoTime();
                }
            }
            catch (InterruptedException _) {
                Thread.currentThread().interrupt();
            }
            abandoned = ImmutableList.copyOf(pending);
            pending.clear();
        }
        abandon(abandoned, null);
    }

    /// Wait before trying again after this many failures in a row.
    static long retryDelayMillis(int failures)
    {
        return min(1000L << min(failures - 1, 10), 60_000);
    }

    /// Runs for the timer or for shutdown, whichever is first.
    private void retryNow()
    {
        synchronized (this) {
            if (retry == null) {
                return;
            }
            retry.cancel(false);
            retry = null;
        }
        startDeleting();
    }

    private void startDeleting()
    {
        try {
            executor.execute(this::deletePending);
        }
        catch (RejectedExecutionException e) {
            List<Deletion> abandoned;
            synchronized (this) {
                abandoned = ImmutableList.copyOf(pending);
                pending.clear();
                running = false;
                notifyAll();
            }
            abandon(abandoned, e);
        }
    }

    private void deletePending()
    {
        for (List<Deletion> batch = nextBatch(); !batch.isEmpty(); batch = nextBatch()) {
            try {
                store.deleteObjects(batch.stream().map(Deletion::key).collect(toImmutableList()));
            }
            catch (Throwable e) {
                if (retryLater(batch, e)) {
                    return;
                }
                continue;
            }
            batch.forEach(Deletion::releaseCharge);
        }
    }

    private synchronized List<Deletion> nextBatch()
    {
        ImmutableList.Builder<Deletion> batch = ImmutableList.builder();
        for (int i = 0; i < MAX_BATCH_SIZE && !pending.isEmpty(); i++) {
            batch.add(pending.remove());
        }
        List<Deletion> deletions = batch.build();
        if (deletions.isEmpty()) {
            running = false;
            notifyAll();
        }
        return deletions;
    }

    /// Returns whether a retry will continue with the pending deletions.
    private boolean retryLater(List<Deletion> batch, Throwable failure)
    {
        // Deletions of one batch may have failed a different number of times.
        ImmutableList.Builder<Deletion> abandoned = ImmutableList.builder();
        int failures = 1;
        boolean retrying = false;
        synchronized (this) {
            for (Deletion deletion : batch) {
                Deletion failed = new Deletion(deletion.key(), deletion.charge(), deletion.failures() + 1);
                if (stopped || failed.failures() >= MAX_ATTEMPTS) {
                    abandoned.add(failed);
                }
                else {
                    pending.add(failed);
                    failures = max(failures, failed.failures());
                }
            }
            if (!stopped && !pending.isEmpty()) {
                try {
                    retry = scheduler.schedule(this::retryNow, retryDelayMillis(failures), MILLISECONDS);
                    retrying = true;
                }
                catch (RejectedExecutionException _) {
                    // Shutting down, so use up the attempts now.
                }
            }
        }
        abandon(abandoned.build(), failure);
        return retrying;
    }

    private static void abandon(List<Deletion> deletions, @Nullable Throwable failure)
    {
        if (deletions.isEmpty()) {
            return;
        }
        log.warn(failure, "Left %s spill objects in remote storage, such as %s", deletions.size(), deletions.getFirst().key());
        deletions.forEach(Deletion::releaseCharge);
    }

    private record Deletion(String key, @Nullable RemoteSpillTracker.Charge charge, int failures)
    {
        private void releaseCharge()
        {
            if (charge != null) {
                charge.close();
            }
        }
    }
}
