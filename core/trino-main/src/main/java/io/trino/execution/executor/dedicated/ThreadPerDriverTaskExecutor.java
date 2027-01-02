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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.collect.HashMultiset;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Multiset;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.google.inject.Inject;
import io.airlift.concurrent.ThreadPoolExecutorMBean;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Tracer;
import io.trino.execution.SplitRunner;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.TaskId;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.executor.LeafSplitAdmissionBudget;
import io.trino.execution.executor.RunningSplitInfo;
import io.trino.execution.executor.TaskExecutor;
import io.trino.execution.executor.TaskHandle;
import io.trino.execution.executor.TaskMemory;
import io.trino.execution.executor.dedicated.TaskEntry.QueuedSplit;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.spi.QueryId;
import io.trino.spi.VersionEmbedder;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.SequencedSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.DoubleSupplier;
import java.util.function.Predicate;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

@ThreadSafe
public class ThreadPerDriverTaskExecutor
        implements TaskExecutor
{
    private static final Logger LOG = Logger.get(ThreadPerDriverTaskExecutor.class);
    private static final long FAILURE_LOG_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);

    private final FairScheduler scheduler;
    private final Tracer tracer;
    private final VersionEmbedder versionEmbedder;
    private final Ticker ticker;
    private final Duration stuckSplitsWarningThreshold;
    private final int targetGlobalLeafDrivers;
    private final int minDriversPerTask;
    private final int maxDriversPerTask;
    private final boolean idleLeafSplitAdmissionEnabled;
    private final boolean queryFairLeafSplitsEnabled;
    private final ScheduledThreadPoolExecutor backgroundTasks = new ScheduledThreadPoolExecutor(2, daemonThreadsNamed("task-executor-scheduler-%s"));

    private final Map<TaskId, TaskEntry> tasks = new ConcurrentHashMap<>();
    private final Set<RunningSplitInfo> runningSplitInfos = ConcurrentHashMap.newKeySet();
    // Tasks with pending leaf splits, in the order they take turns for leaf splits above their guaranteed minimum. Scans drop tasks found drained.
    @GuardedBy("this")
    private final SequencedSet<TaskEntry> leafSplitRotation = new LinkedHashSet<>();

    private volatile boolean closed;

    // One occurrence of the query for each of its leaf drivers
    @GuardedBy("this")
    private final Multiset<QueryId> runningLeafDrivers = HashMultiset.create();

    private final AtomicBoolean schedulingLeafSplits = new AtomicBoolean();
    private final AtomicBoolean rescheduleLeafSplits = new AtomicBoolean();

    // Splits handed to the scheduler, including leaf splits claimed but not yet started.
    private final AtomicInteger runningSplits = new AtomicInteger();
    private final AtomicInteger blockedSplits = new AtomicInteger();
    // Leaf splits blocked on their source or on memory.
    private final AtomicInteger inFlightLeafSplits = new AtomicInteger();

    private final AtomicLong leafSplitsAdmittedAboveMinDrivers = new AtomicLong();

    // Do not inline this field to avoid creating lambdas that cannot be cached by JVM.
    private final Consumer<TaskEntry> leafSplitDoneCallback = this::leafSplitDone;
    private final Consumer<TaskEntry> leafSplitsQueuedCallback = this::leafSplitsQueued;
    private final Runnable intermediateSplitDone = runningSplits::decrementAndGet;
    private final SplitBlockedListener splitBlockedListener = this::splitBlocked;
    private final FailureLogger schedulingFailureLogger = new FailureLogger("Error scheduling leaf splits");
    private final Runnable scheduleMoreLeafSplitsQuietly = maintenance(this::scheduleMoreLeafSplits, schedulingFailureLogger);

    @Inject
    public ThreadPerDriverTaskExecutor(TaskManagerConfig config, Tracer tracer, VersionEmbedder versionEmbedder)
    {
        this(tracer,
                versionEmbedder,
                new FairScheduler(config.getMaxWorkerThreads(), "SplitRunner-%d", Ticker.systemTicker()),
                Ticker.systemTicker(),
                config.getInterruptStuckSplitTasksWarningThreshold(),
                config.getMinDriversPerTask(),
                config.getMaxDriversPerTask(),
                config.getMinDrivers(),
                config.isIdleLeafSplitAdmissionEnabled(),
                config.isQueryFairLeafSplitsEnabled());
    }

    @VisibleForTesting
    public ThreadPerDriverTaskExecutor(Tracer tracer, VersionEmbedder versionEmbedder, FairScheduler scheduler, int minDriversPerTask, int maxDriversPerTask, int targetGlobalLeafDrivers)
    {
        this(tracer, versionEmbedder, scheduler, minDriversPerTask, maxDriversPerTask, targetGlobalLeafDrivers, true);
    }

    @VisibleForTesting
    public ThreadPerDriverTaskExecutor(Tracer tracer, VersionEmbedder versionEmbedder, FairScheduler scheduler, int minDriversPerTask, int maxDriversPerTask, int targetGlobalLeafDrivers, boolean idleLeafSplitAdmissionEnabled)
    {
        this(tracer, versionEmbedder, scheduler, Ticker.systemTicker(), new Duration(10, TimeUnit.MINUTES), minDriversPerTask, maxDriversPerTask, targetGlobalLeafDrivers, idleLeafSplitAdmissionEnabled, false);
    }

    @VisibleForTesting
    public ThreadPerDriverTaskExecutor(
            Tracer tracer,
            VersionEmbedder versionEmbedder,
            FairScheduler scheduler,
            Ticker ticker,
            Duration stuckSplitsWarningThreshold,
            int minDriversPerTask,
            int maxDriversPerTask,
            int targetGlobalLeafDrivers,
            boolean idleLeafSplitAdmissionEnabled,
            boolean queryFairLeafSplitsEnabled)
    {
        this.scheduler = requireNonNull(scheduler, "scheduler is null");
        this.tracer = requireNonNull(tracer, "tracer is null");
        this.versionEmbedder = requireNonNull(versionEmbedder, "versionEmbedder is null");
        this.ticker = requireNonNull(ticker, "ticker is null");
        this.stuckSplitsWarningThreshold = requireNonNull(stuckSplitsWarningThreshold, "stuckSplitsWarningThreshold is null");
        this.minDriversPerTask = minDriversPerTask;
        this.maxDriversPerTask = maxDriversPerTask;
        this.targetGlobalLeafDrivers = targetGlobalLeafDrivers;
        this.idleLeafSplitAdmissionEnabled = idleLeafSplitAdmissionEnabled;
        this.queryFairLeafSplitsEnabled = queryFairLeafSplitsEnabled;
    }

    @PostConstruct
    @Override
    public synchronized void start()
    {
        backgroundTasks.scheduleWithFixedDelay(scheduleMoreLeafSplitsQuietly, 0, 100, TimeUnit.MILLISECONDS);
        backgroundTasks.scheduleWithFixedDelay(maintenance(this::logDiagnostics, "Error logging diagnostics"), 0, 30, TimeUnit.SECONDS);
    }

    @PreDestroy
    @Override
    public synchronized void stop()
    {
        if (closed) {
            return;
        }
        closed = true;

        Throwable failure = null;
        for (TaskEntry task : tasks.values()) {
            try {
                task.destroy();
            }
            catch (Throwable t) {
                failure = addFailure(failure, t);
            }
        }
        backgroundTasks.shutdownNow();
        try {
            scheduler.close();
        }
        catch (Throwable t) {
            failure = addFailure(failure, t);
        }

        if (failure != null) {
            throwIfUnchecked(failure);
            throw new RuntimeException(failure);
        }
    }

    @Override
    public synchronized TaskHandle addTask(
            TaskId taskId,
            DoubleSupplier utilizationSupplier,
            int initialSplitConcurrency,
            Duration splitConcurrencyAdjustFrequency,
            OptionalInt maxDriversPerTask,
            TaskMemory taskMemory)
    {
        checkArgument(!closed, "Executor is already closed");
        TaskEntry task = new TaskEntry(
                taskId,
                scheduler,
                versionEmbedder,
                tracer,
                ticker,
                runningSplitInfos,
                initialSplitConcurrency,
                splitConcurrencyAdjustFrequency,
                utilizationSupplier,
                splitBlockedListener,
                scheduleMoreLeafSplitsQuietly,
                leafSplitsQueuedCallback,
                taskMemory);
        tasks.put(taskId, task);
        return task;
    }

    @Override
    public void removeTask(TaskHandle handle)
    {
        TaskEntry entry = (TaskEntry) handle;
        tasks.remove(entry.taskId(), entry);
        entry.destroy();
    }

    @Override
    public List<ListenableFuture<Void>> enqueueSplits(TaskHandle handle, boolean intermediate, List<? extends SplitRunner> splits)
    {
        checkArgument(!closed, "Executor is already closed");

        TaskEntry entry = (TaskEntry) handle;

        List<ListenableFuture<Void>> futures = new ArrayList<>(splits.size());
        for (SplitRunner split : splits) {
            if (intermediate) {
                runningSplits.incrementAndGet();
                ListenableFuture<Void> done;
                try {
                    done = entry.runSplit(split);
                }
                catch (Throwable t) {
                    runningSplits.decrementAndGet();
                    throw t;
                }
                done.addListener(intermediateSplitDone, directExecutor());
                futures.add(done);
            }
            else {
                futures.add(entry.enqueueLeafSplit(split));
            }
        }

        scheduleMoreLeafSplitsQuietly.run();
        return futures;
    }

    private synchronized void leafSplitsQueued(TaskEntry task)
    {
        leafSplitRotation.add(task);
    }

    private void leafSplitDone(TaskEntry task)
    {
        runningSplits.decrementAndGet();
        List<ClaimedLeafSplit> claimed;
        synchronized (this) {
            runningLeafDrivers.remove(task.taskId().queryId());
            claimed = claimReplacementLeafSplits(task);
        }

        if (!claimed.isEmpty()) {
            startClaimedSplits(claimed);
            return;
        }

        // When the task drains, let another task use the freed slot immediately. This runs the
        // global pass once per task drain instead of once per split completion.
        if (!task.hasPendingLeafSplits()) {
            scheduleMoreLeafSplitsQuietly.run();
        }
    }

    // The finished task refills up to its guaranteed minimum. Slots above it go to the next task, see claimNextLeafSplit.
    // Idle scheduler slots then take splits above the target global leaf drivers.
    @GuardedBy("this")
    private List<ClaimedLeafSplit> claimReplacementLeafSplits(TaskEntry finishedTask)
    {
        if (closed) {
            return ImmutableList.of();
        }

        List<ClaimedLeafSplit> claimed = new ArrayList<>();
        if (finishedTask.runningLeafSplits() < minDriversPerTask) {
            claimLeafSplit(finishedTask, claimed);
        }
        while (runningLeafDrivers.size() < targetGlobalLeafDrivers) {
            if (!claimNextLeafSplit(claimed)) {
                break;
            }
        }
        if (runningLeafDrivers.size() >= targetGlobalLeafDrivers) {
            claimAboveMinDrivers(claimed);
        }
        return claimed;
    }

    // Claims a split from the next task below its target concurrency and moves that task to the back of the rotation.
    // The next task is the one with the fewest competing leaf drivers, and the first in rotation among equals.
    // Parked tasks take a slot only when no other task can, since their new drivers would wait too.
    @GuardedBy("this")
    private boolean claimNextLeafSplit(List<ClaimedLeafSplit> claimed)
    {
        while (true) {
            TaskEntry next = null;
            for (Iterator<TaskEntry> iterator = leafSplitRotation.iterator(); iterator.hasNext(); ) {
                TaskEntry task = iterator.next();
                // compared first, because the other checks lock the task
                if ((next != null && !isBefore(task, next)) || !isBelowTarget(task)) {
                    continue;
                }
                if (!task.hasPendingLeafSplits()) {
                    iterator.remove();
                    continue;
                }
                next = task;
                if (!next.isParked() && competingLeafDrivers(next) == 0) {
                    break;
                }
            }
            if (next == null) {
                return false;
            }
            if (claimLeafSplit(next, claimed)) {
                leafSplitRotation.addLast(next);
                return true;
            }
            // the task was destroyed after the checks above, so look for another one
            leafSplitRotation.remove(next);
        }
    }

    @GuardedBy("this")
    private boolean isBefore(TaskEntry task, TaskEntry other)
    {
        boolean otherParked = other.isParked();
        if (task.isParked() != otherParked) {
            return otherParked;
        }
        return competingLeafDrivers(task) < competingLeafDrivers(other);
    }

    // The leaf drivers that count against a task when it competes for a free one. Taking turns alone starts splits at the
    // same rate for all tasks, which leaves queries with short splits fewer drivers than those with long ones.
    // Always zero when queries do not share drivers evenly, so the first task in rotation goes next.
    @GuardedBy("this")
    private int competingLeafDrivers(TaskEntry task)
    {
        return queryFairLeafSplitsEnabled ? runningLeafDrivers.count(task.taskId().queryId()) : 0;
    }

    private Runnable splitBlocked(TaskEntry task, boolean leaf, BlockedReason reason)
    {
        if (!leaf) {
            blockedSplits.incrementAndGet();
            return blockedSplits::decrementAndGet;
        }

        boolean inFlight = reason.isInFlight();
        if (inFlight) {
            inFlightLeafSplits.incrementAndGet();
        }
        else {
            task.leafSplitParked();
        }
        blockedSplits.incrementAndGet();
        // a leaf split waiting on its source frees its scheduler slot for another split
        if (idleLeafSplitAdmissionEnabled && reason == BlockedReason.SOURCE && !isWorkFull(runnableSplits())) {
            scheduleMoreLeafSplitsQuietly.run();
        }

        return () -> {
            blockedSplits.decrementAndGet();
            if (inFlight) {
                inFlightLeafSplits.decrementAndGet();
            }
            else {
                task.leafSplitUnparked();
            }
        };
    }

    @VisibleForTesting
    void scheduleMoreLeafSplits()
    {
        rescheduleLeafSplits.set(true);
        boolean retry = true;
        while (true) {
            if (!schedulingLeafSplits.compareAndSet(false, true)) {
                return;
            }

            try {
                do {
                    rescheduleLeafSplits.set(false);
                    retry = startClaimedSplits(claimMoreLeafSplits());
                }
                while (retry && rescheduleLeafSplits.get());
            }
            finally {
                schedulingLeafSplits.set(false);
            }

            // Close the race where another caller requested a pass after the last flag check but
            // before the gate was released.
            if (!retry || !rescheduleLeafSplits.get()) {
                return;
            }
        }
    }

    private boolean startClaimedSplits(List<ClaimedLeafSplit> claimed)
    {
        // Start the splits outside all locks. Thread creation is slow on an overloaded worker.
        for (int i = 0; i < claimed.size(); i++) {
            ClaimedLeafSplit split = claimed.get(i);
            boolean finishedOnStart;
            try {
                finishedOnStart = split.task().startLeafSplit(split.split(), leafSplitDoneCallback);
            }
            catch (Throwable e) {
                // Claims before this one have listeners and remain running. Requeue this claim and
                // every unstarted claim behind it; the periodic pass retries them later.
                releaseClaims(claimed.subList(i, claimed.size()));
                schedulingFailureLogger.log(e);
                return false;
            }
            if (finishedOnStart) {
                leafSplitFinishedOnStart(split.task());
            }
        }
        return true;
    }

    // A scheduling pass refills the slot. Within a pass this only requests another iteration, so a
    // chain of splits that finish on start loops in the pass instead of nesting completions.
    private void leafSplitFinishedOnStart(TaskEntry task)
    {
        runningSplits.decrementAndGet();
        synchronized (this) {
            runningLeafDrivers.remove(task.taskId().queryId());
        }
        scheduleMoreLeafSplitsQuietly.run();
    }

    private void releaseClaims(List<ClaimedLeafSplit> claimed)
    {
        runningSplits.addAndGet(-claimed.size());
        synchronized (this) {
            for (ClaimedLeafSplit split : claimed) {
                runningLeafDrivers.remove(split.task().taskId().queryId());
            }
        }

        // Each task requeues at the head, so release in reverse to preserve claim order.
        for (int i = claimed.size() - 1; i >= 0; i--) {
            ClaimedLeafSplit split = claimed.get(i);
            split.task().releaseLeafSplit(split.split());
        }
    }

    private synchronized List<ClaimedLeafSplit> claimMoreLeafSplits()
    {
        if (closed) {
            return ImmutableList.of();
        }

        List<ClaimedLeafSplit> claimed = new ArrayList<>();

        // claim minimum guaranteed leaf drivers for each task
        for (Iterator<TaskEntry> iterator = leafSplitRotation.iterator(); iterator.hasNext(); ) {
            TaskEntry task = iterator.next();
            int target = max(0, minDriversPerTask - task.runningLeafSplits());
            for (int i = 0; i < target; i++) {
                if (!claimLeafSplit(task, claimed)) {
                    iterator.remove();
                    break;
                }
            }
        }

        // claim additional drivers up to the target global leaf drivers
        while (runningLeafDrivers.size() < targetGlobalLeafDrivers) {
            if (!claimNextLeafSplit(claimed)) {
                break;
            }
        }

        // the loop above stops below the target only when no task can take another split
        if (runningLeafDrivers.size() >= targetGlobalLeafDrivers) {
            claimAboveMinDrivers(claimed);
        }

        return claimed;
    }

    // Claims leaf splits above the target global leaf drivers while scheduler slots lack runnable splits and memory allows.
    @GuardedBy("this")
    private void claimAboveMinDrivers(List<ClaimedLeafSplit> claimed)
    {
        if (!idleLeafSplitAdmissionEnabled) {
            return;
        }
        int runnableSplits = runnableSplits();
        if (isWorkFull(runnableSplits)) {
            return;
        }
        LeafSplitAdmissionBudget budget = new LeafSplitAdmissionBudget();
        while (!isWorkFull(runnableSplits) && claimNextAboveMinDrivers(budget, claimed)) {
            leafSplitsAdmittedAboveMinDrivers.incrementAndGet();
            runnableSplits++;
        }
    }

    // Claims a split from the next unparked task that is below its target concurrency and fits the budget, and moves that task to the back of the rotation.
    // The next task is chosen as in claimNextLeafSplit.
    @GuardedBy("this")
    private boolean claimNextAboveMinDrivers(LeafSplitAdmissionBudget budget, List<ClaimedLeafSplit> claimed)
    {
        while (true) {
            TaskEntry next = null;
            long nextEstimate = 0;
            for (Iterator<TaskEntry> iterator = leafSplitRotation.iterator(); iterator.hasNext(); ) {
                TaskEntry task = iterator.next();
                // compared first, because the other checks lock the task
                if ((next != null && !isBefore(task, next)) || !isBelowTarget(task) || task.isParked()) {
                    continue;
                }
                if (!task.hasPendingLeafSplits()) {
                    iterator.remove();
                    continue;
                }
                long estimate = budget.admissibleEstimate(task.taskId(), task.getLeafMemoryEstimate(), task.runningLeafSplits(), System.nanoTime());
                if (estimate == 0) {
                    continue;
                }
                next = task;
                nextEstimate = estimate;
                if (competingLeafDrivers(next) == 0) {
                    break;
                }
            }
            if (next == null) {
                return false;
            }
            if (claimLeafSplit(next, claimed)) {
                budget.reserve(next.taskId(), nextEstimate);
                leafSplitRotation.addLast(next);
                return true;
            }
            // the task was destroyed after the checks above, so look for another one
            leafSplitRotation.remove(next);
        }
    }

    private boolean isBelowTarget(TaskEntry task)
    {
        return task.runningLeafSplits() < min(task.targetConcurrency(), maxDriversPerTask);
    }

    private int runnableSplits()
    {
        return max(0, runningSplits.get() - blockedSplits.get());
    }

    // Scheduler slots have a runnable split each, or enough leaf splits wait on their source or on memory.
    private boolean isWorkFull(int runnableSplits)
    {
        int totalSlots = scheduler.getConcurrencyControlTotalSlots();
        if (inFlightLeafSplits.get() >= totalSlots) {
            return true;
        }
        return runnableSplits >= totalSlots;
    }

    @GuardedBy("this")
    private boolean claimLeafSplit(TaskEntry task, List<ClaimedLeafSplit> claimed)
    {
        QueuedSplit split = task.claimLeafSplit();
        if (split == null) {
            return false;
        }

        runningLeafDrivers.add(task.taskId().queryId());
        runningSplits.incrementAndGet();
        claimed.add(new ClaimedLeafSplit(task, split));

        return true;
    }

    private record ClaimedLeafSplit(TaskEntry task, QueuedSplit split) {}

    /// Wrap a task so that a failure does not take its caller down with it.
    /// [ScheduledThreadPoolExecutor#scheduleWithFixedDelay] silently stops rescheduling a task
    /// that throws, which would leave the worker permanently without leaf split scheduling.
    /// Failures here are typically symptoms of an overloaded worker, such as being unable to
    /// create a thread, and it is expected to recover once load subsides.
    @VisibleForTesting
    static Runnable maintenance(Runnable task, String errorMessage)
    {
        return maintenance(task, new FailureLogger(errorMessage));
    }

    private static Runnable maintenance(Runnable task, FailureLogger failureLogger)
    {
        return () -> {
            try {
                task.run();
            }
            catch (Throwable e) {
                failureLogger.log(e);
            }
        };
    }

    private static Throwable addFailure(Throwable failure, Throwable newFailure)
    {
        if (failure == null) {
            return newFailure;
        }
        failure.addSuppressed(newFailure);
        return failure;
    }

    private static final class FailureLogger
    {
        private final String message;
        private final AtomicLong lastLogNanos = new AtomicLong(Long.MIN_VALUE);
        private final AtomicLong suppressedFailures = new AtomicLong();

        private FailureLogger(String message)
        {
            this.message = requireNonNull(message, "message is null");
        }

        public void log(Throwable failure)
        {
            long now = System.nanoTime();
            while (true) {
                long last = lastLogNanos.get();
                if (last != Long.MIN_VALUE && now - last < FAILURE_LOG_INTERVAL_NANOS) {
                    suppressedFailures.incrementAndGet();
                    return;
                }
                if (lastLogNanos.compareAndSet(last, now)) {
                    break;
                }
            }

            long suppressed = suppressedFailures.getAndSet(0);
            if (suppressed == 0) {
                LOG.warn(failure, "%s", message);
            }
            else {
                LOG.warn(failure, "%s (%s similar failures suppressed)", message, suppressed);
            }
        }
    }

    private void logDiagnostics()
    {
        if (LOG.isDebugEnabled()) {
            StringBuilder builder = new StringBuilder();
            builder.append("Queue:\n");
            builder.append(scheduler.diagnostics().indent(4));

            builder.append("Query tasks:\n");
            for (TaskEntry task : tasks.values()) {
                builder.append("%s: [total running = %s, leaf running = %s, leaf pending = %s, target concurrency = %s]\n".formatted(
                        task.taskId(),
                        task.totalRunningSplits(),
                        task.runningLeafSplits(),
                        task.pendingLeafSplitCount(),
                        task.targetConcurrency()).indent(4));
            }

            LOG.debug("\n%s", builder);
        }
    }

    @Override
    public String getMaxActiveSplitsInfo()
    {
        StringBuilder stackTrace = new StringBuilder();
        int maxActiveSplitCount = 0;
        String message = "%s splits have been continuously active for more than %s\n";
        for (RunningSplitInfo splitInfo : ImmutableList.sortedCopyOf(runningSplitInfos)) {
            Duration duration = Duration.succinctNanos(ticker.read() - splitInfo.getStartTime());
            if (duration.compareTo(stuckSplitsWarningThreshold) > 0) {
                maxActiveSplitCount++;
                stackTrace.append("\n");
                stackTrace.append("\"%s\" tid=%s\n".formatted(splitInfo.getThreadId(), splitInfo.getThread().threadId()));
                for (StackTraceElement traceElement : splitInfo.getThread().getStackTrace()) {
                    stackTrace.append("\tat ").append(traceElement).append("\n");
                }
            }
        }

        return message.formatted(maxActiveSplitCount, stuckSplitsWarningThreshold).concat(stackTrace.toString());
    }

    @Managed
    public long getRunAwaySplitCount()
    {
        int count = 0;
        for (RunningSplitInfo splitInfo : runningSplitInfos) {
            Duration duration = Duration.succinctNanos(ticker.read() - splitInfo.getStartTime());
            if (duration.compareTo(stuckSplitsWarningThreshold) > 0) {
                count++;
            }
        }
        return count;
    }

    @Override
    public Set<TaskId> getStuckSplitTaskIds(Duration processingDurationThreshold, Predicate<RunningSplitInfo> filter)
    {
        return runningSplitInfos.stream()
                .filter((RunningSplitInfo splitInfo) -> {
                    Duration splitProcessingDuration = Duration.succinctNanos(ticker.read() - splitInfo.getStartTime());
                    return splitProcessingDuration.compareTo(processingDurationThreshold) > 0;
                })
                .filter(filter)
                .map(RunningSplitInfo::getTaskId)
                .collect(toImmutableSet());
    }

    @Managed
    public int getTasks()
    {
        return tasks.size();
    }

    @Managed
    public int getTotalRunningSplits()
    {
        return tasks.values().stream()
                .mapToInt(TaskEntry::totalRunningSplits)
                .sum();
    }

    @Managed
    public int getTotalRunningLeafSplits()
    {
        return tasks.values().stream()
                .mapToInt(TaskEntry::runningLeafSplits)
                .sum();
    }

    @Managed
    public int getTotalPendingLeafSplits()
    {
        return tasks.values().stream()
                .mapToInt(TaskEntry::pendingLeafSplitCount)
                .sum();
    }

    @Managed
    public int getBlockedSplits()
    {
        return blockedSplits.get();
    }

    @Managed
    public int getInFlightLeafSplits()
    {
        return inFlightLeafSplits.get();
    }

    @Managed
    public long getLeafSplitsAdmittedAboveMinDrivers()
    {
        return leafSplitsAdmittedAboveMinDrivers.get();
    }

    @Managed(description = "Task executor")
    @Nested
    public ThreadPoolExecutorMBean getTaskExecutor()
    {
        return scheduler.getTaskExecutor();
    }

    @Managed
    public int getConcurrencyControlTotalSlots()
    {
        return scheduler.getConcurrencyControlTotalSlots();
    }

    @Managed
    public int getConcurrencyControlAvailableSlots()
    {
        return scheduler.getConcurrencyControlAvailableSlots();
    }
}
