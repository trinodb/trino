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

import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Tracer;
import io.trino.execution.SplitRunner;
import io.trino.execution.TaskId;
import io.trino.execution.executor.LeafSplitMemoryEstimate;
import io.trino.execution.executor.SplitConcurrencyController;
import io.trino.execution.executor.TaskHandle;
import io.trino.execution.executor.TaskMemory;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.executor.scheduler.Group;
import io.trino.execution.executor.scheduler.Schedulable;
import io.trino.execution.executor.scheduler.SchedulerContext;
import io.trino.spi.VersionEmbedder;
import jakarta.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.DoubleSupplier;
import java.util.function.Function;
import java.util.function.LongConsumer;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static java.util.Objects.requireNonNull;

class TaskEntry
        implements TaskHandle
{
    private final TaskId taskId;
    private final Group group;
    private final FairScheduler scheduler;
    private final VersionEmbedder versionEmbedder;
    private final Tracer tracer;
    private final DoubleSupplier utilization;
    private final SplitBlockedListener splitBlockedListener;
    private final Runnable targetConcurrencyIncreased;
    // Notified when the pending leaf split queue becomes non-empty.
    private final Consumer<TaskEntry> leafSplitsQueued;
    private final Function<TaskId, Optional<Group>> producerTaskGroup;
    private final AtomicInteger nextSplitId = new AtomicInteger();
    private final LeafSplitMemoryEstimate leafMemoryEstimate;
    // Leaf splits blocked on their output or on another operator.
    private final AtomicInteger parkedLeafSplits = new AtomicInteger();

    @GuardedBy("this")
    private final SplitConcurrencyController concurrency;

    // One scheduling group per pipeline, nested under the task group, so drivers are scheduled
    // fairly across pipelines and a pipeline can be donated priority as a whole.
    @GuardedBy("this")
    private final Map<Integer, Group> pipelineGroups = new HashMap<>();

    private volatile boolean destroyed;

    @GuardedBy("this")
    private final Deque<QueuedSplit> pending = new ArrayDeque<>();

    @GuardedBy("this")
    private final Set<SplitRunner> running = new HashSet<>();

    @GuardedBy("this")
    private final Set<QueuedSplit> runningLeafSplits = new HashSet<>();

    public TaskEntry(
            TaskId taskId,
            FairScheduler scheduler,
            VersionEmbedder versionEmbedder,
            Tracer tracer,
            int initialConcurrency,
            Duration concurrencyAdjustmentInterval,
            DoubleSupplier utilization,
            SplitBlockedListener splitBlockedListener,
            Runnable targetConcurrencyIncreased,
            Consumer<TaskEntry> leafSplitsQueued,
            TaskMemory taskMemory,
            Function<TaskId, Optional<Group>> producerTaskGroup)
    {
        this.taskId = requireNonNull(taskId, "taskId is null");
        this.scheduler = requireNonNull(scheduler, "scheduler is null");
        this.versionEmbedder = requireNonNull(versionEmbedder, "versionEmbedder is null");
        this.tracer = requireNonNull(tracer, "tracer is null");
        this.utilization = requireNonNull(utilization, "utilization is null");
        this.splitBlockedListener = requireNonNull(splitBlockedListener, "splitBlockedListener is null");
        this.targetConcurrencyIncreased = requireNonNull(targetConcurrencyIncreased, "targetConcurrencyIncreased is null");
        this.leafSplitsQueued = requireNonNull(leafSplitsQueued, "leafSplitsQueued is null");
        this.leafMemoryEstimate = new LeafSplitMemoryEstimate(taskMemory);
        this.producerTaskGroup = requireNonNull(producerTaskGroup, "producerTaskGroup is null");

        this.group = scheduler.createGroup(taskId.toString());
        this.concurrency = new SplitConcurrencyController(initialConcurrency, concurrencyAdjustmentInterval);
    }

    /// The scheduling group a consumer donates to when it depends on this task's output over an
    /// exchange, or empty once the task is being torn down (its group subtree is gone). Boosting the
    /// task group pulls every pipeline feeding this task's output ahead of fair order.
    public synchronized Optional<Group> donationGroup()
    {
        return destroyed ? Optional.empty() : Optional.of(group);
    }

    public TaskId taskId()
    {
        return taskId;
    }

    public void destroy()
    {
        List<SplitRunner> runningSplits;
        List<QueuedSplit> pendingSplits;
        List<QueuedSplit> claimedSplits;
        synchronized (this) {
            if (destroyed) {
                return;
            }

            destroyed = true;
            runningSplits = new ArrayList<>(running);
            pendingSplits = new ArrayList<>(pending);
            claimedSplits = new ArrayList<>(runningLeafSplits);
            running.clear();
            pending.clear();
            runningLeafSplits.clear();
        }

        // Complete futures before closing. Driver.close() can rethrow operator close failures, and
        // no such failure may strand another split or prevent its task from finishing.
        pendingSplits.forEach(split -> split.done().set(null));
        claimedSplits.forEach(split -> split.done().set(null));

        Throwable failure = null;
        try {
            scheduler.removeGroup(group);
        }
        catch (Throwable t) {
            failure = t;
        }

        for (SplitRunner split : runningSplits) {
            failure = closeSplit(split, failure);
        }
        for (QueuedSplit split : pendingSplits) {
            failure = closeSplit(split.split(), failure);
        }

        if (failure != null) {
            throwIfUnchecked(failure);
            throw new RuntimeException(failure);
        }
    }

    public ListenableFuture<Void> enqueueLeafSplit(SplitRunner split)
    {
        SettableFuture<Void> done = SettableFuture.create();
        boolean destroyed;
        boolean firstPending = false;
        synchronized (this) {
            destroyed = this.destroyed;
            if (!destroyed) {
                firstPending = pending.isEmpty();
                pending.addLast(new QueuedSplit(split, done));
            }
        }

        if (!destroyed) {
            if (firstPending) {
                leafSplitsQueued.accept(this);
            }
            return done;
        }

        // The task was removed concurrently with enqueueSplits. There is nobody left to claim the
        // split, so finish it immediately rather than leaving its future in a destroyed queue.
        done.set(null);
        split.close();
        return done;
    }

    /// Claim the next pending leaf split and account for it as running. The claimed split must be
    /// handed to [#startLeafSplit] to actually run; the two steps are separate so the caller can
    /// start the split without holding any lock.
    ///
    /// The task can be destroyed between claiming and starting. A production `SplitRunner`
    /// tolerates being started after close, and the scheduler rejects work for the removed group.
    ///
    /// @return null if no splits are pending or the task has been destroyed
    @Nullable
    public synchronized QueuedSplit claimLeafSplit()
    {
        if (destroyed) {
            return null;
        }

        QueuedSplit split = pending.poll();
        if (split == null) {
            return null;
        }

        runningLeafSplits.add(split);
        running.add(split.split());

        return split;
    }

    /// Start a split claimed via [#claimLeafSplit()]. Must be called without holding a lock.
    /// If this throws, the claim was not consumed and must be requeued via [#releaseLeafSplit].
    ///
    /// @return true if the split finished before this method returned. The split then skips the
    ///         done and target concurrency callbacks, and the caller accounts for it and schedules more
    ///         splits, so splits that finish on start do not nest completions in the caller's stack.
    public boolean startLeafSplit(QueuedSplit split, Consumer<TaskEntry> doneCallback)
    {
        AtomicLong scheduledNanos = new AtomicLong();
        LongConsumer quantumProcessed = nanos -> {
            scheduledNanos.addAndGet(nanos);
            splitProcessed(nanos);
        };
        // The first of this method and the completion listener to clear it hands the callbacks to the other.
        AtomicBoolean starting = new AtomicBoolean(true);
        ListenableFuture<Void> result = submit(split.split(), true, quantumProcessed);
        result.addListener(() -> {
            finishLeafSplit(split, result, scheduledNanos.get(), starting, doneCallback);
        }, directExecutor());
        return !starting.compareAndSet(true, false);
    }

    /// Requeue a claimed split that could not be started. Thread creation can fail temporarily on
    /// an overloaded worker, and the periodic scheduling pass will retry it after capacity clears.
    public void releaseLeafSplit(QueuedSplit split)
    {
        boolean destroyed;
        boolean firstPending = false;
        synchronized (this) {
            runningLeafSplits.remove(split);
            running.remove(split.split());
            destroyed = this.destroyed;
            if (!destroyed) {
                firstPending = pending.isEmpty();
                pending.addFirst(split);
            }
        }

        if (destroyed) {
            split.done().set(null);
        }
        else if (firstPending) {
            leafSplitsQueued.accept(this);
        }
    }

    private void finishLeafSplit(QueuedSplit split, ListenableFuture<Void> result, long scheduledNanos, AtomicBoolean starting, Consumer<TaskEntry> doneCallback)
    {
        boolean close;
        boolean targetIncreased;
        synchronized (this) {
            int previousTarget = concurrency.getTargetConcurrency();
            concurrency.splitFinished(scheduledNanos, utilization.getAsDouble(), runningLeafSplits.size());
            targetIncreased = concurrency.getTargetConcurrency() > previousTarget;
            runningLeafSplits.remove(split);
            close = running.remove(split.split());
        }

        // Complete the future and notify the executor even when Driver.close() fails.
        split.done().setFuture(result);
        try {
            if (close) {
                split.split().close();
            }
        }
        finally {
            // A split that finishes before startLeafSplit returns leaves the callbacks to its starter.
            if (!starting.compareAndSet(true, false)) {
                doneCallback.accept(this);
                if (targetIncreased) {
                    targetConcurrencyIncreased.run();
                }
            }
        }
    }

    // Adjusts the target concurrency by the thread time the task's splits consume.
    private void splitProcessed(long scheduledNanos)
    {
        boolean targetIncreased;
        synchronized (this) {
            int previousTarget = concurrency.getTargetConcurrency();
            concurrency.update(scheduledNanos, utilization.getAsDouble(), runningLeafSplits.size());
            targetIncreased = concurrency.getTargetConcurrency() > previousTarget;
        }
        if (targetIncreased) {
            targetConcurrencyIncreased.run();
        }
    }

    public ListenableFuture<Void> runSplit(SplitRunner split)
    {
        boolean destroyed;
        synchronized (this) {
            destroyed = this.destroyed;
            if (!destroyed) {
                running.add(split);
            }
        }

        if (destroyed) {
            SettableFuture<Void> done = SettableFuture.create();
            done.set(null);
            split.close();
            return done;
        }

        try {
            ListenableFuture<Void> done = submit(split, false, this::splitProcessed);
            done.addListener(() -> splitDone(split), directExecutor());
            return done;
        }
        catch (Throwable t) {
            try {
                splitDone(split);
            }
            catch (Throwable closeFailure) {
                t.addSuppressed(closeFailure);
            }
            throw t;
        }
    }

    /// Hand a split that is already accounted for in `running` to the scheduler. Must be called
    /// without holding a lock: the scheduler creates the thread that runs the split, which on a
    /// loaded worker is slow enough to stall every other operation on the lock.
    private ListenableFuture<Void> submit(SplitRunner split, boolean leaf, LongConsumer quantumProcessed)
    {
        int splitId = nextSplitId();
        return scheduler.submit(
                pipelineGroup(split.getPipelineId()),
                splitId,
                new VersionEmbedderBridge(versionEmbedder, new SplitProcessor(taskId, splitId, split, tracer, reason -> splitBlockedListener.splitBlocked(this, leaf, reason), quantumProcessed, this::pipelineGroupForDonation, producerTaskGroup)));
    }

    private synchronized Group pipelineGroup(int pipelineId)
    {
        return pipelineGroups.computeIfAbsent(pipelineId, id -> scheduler.createGroup(group, "pipeline-" + id));
    }

    /// The scheduling group of a pipeline that already has scheduled splits, or empty.
    public synchronized Optional<Group> pipelineGroupIfPresent(int pipelineId)
    {
        return Optional.ofNullable(pipelineGroups.get(pipelineId));
    }

    /// The scheduling group of the producer pipeline a blocked split donates priority to, creating it
    /// on demand if that pipeline has not scheduled a split yet — otherwise a probe that blocks before
    /// its build pipeline is scheduled would silently get no donation, the case where it matters most.
    /// Creating it early is harmless: an empty group is blocked, so it stays out of fair order until
    /// its splits arrive, at which point they inherit any boost already applied to the group. Empty
    /// once the task is being torn down, since its group subtree is gone.
    public synchronized Optional<Group> pipelineGroupForDonation(int pipelineId)
    {
        if (destroyed) {
            return Optional.empty();
        }
        return Optional.of(pipelineGroup(pipelineId));
    }

    private void splitDone(SplitRunner split)
    {
        boolean close;
        synchronized (this) {
            close = running.remove(split);
        }
        if (close) {
            split.close();
        }
    }

    private int nextSplitId()
    {
        return nextSplitId.incrementAndGet();
    }

    public synchronized int runningLeafSplits()
    {
        return runningLeafSplits.size();
    }

    @Override
    public boolean isDestroyed()
    {
        return destroyed;
    }

    public synchronized int pendingLeafSplitCount()
    {
        return pending.size();
    }

    public synchronized int totalRunningSplits()
    {
        return running.size();
    }

    public synchronized boolean hasPendingLeafSplits()
    {
        return !pending.isEmpty();
    }

    public synchronized int targetConcurrency()
    {
        return concurrency.getTargetConcurrency();
    }

    public LeafSplitMemoryEstimate getLeafMemoryEstimate()
    {
        return leafMemoryEstimate;
    }

    public void leafSplitParked()
    {
        parkedLeafSplits.incrementAndGet();
    }

    public void leafSplitUnparked()
    {
        parkedLeafSplits.decrementAndGet();
    }

    // A task with a leaf split waiting on its output or on another operator gains nothing from more leaf splits.
    public boolean isParked()
    {
        return parkedLeafSplits.get() > 0;
    }

    record QueuedSplit(SplitRunner split, SettableFuture<Void> done) {}

    private static Throwable closeSplit(SplitRunner split, @Nullable Throwable failure)
    {
        try {
            split.close();
        }
        catch (Throwable t) {
            if (failure == null) {
                return t;
            }
            failure.addSuppressed(t);
        }
        return failure;
    }

    private record VersionEmbedderBridge(VersionEmbedder versionEmbedder, Schedulable delegate)
            implements Schedulable
    {
        @Override
        public void run(SchedulerContext context)
        {
            Runnable adapter = () -> delegate.run(context);
            versionEmbedder.embedVersion(adapter).run();
        }
    }
}
