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
package io.trino.execution.executor.timesharing;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.google.inject.Inject;
import io.airlift.concurrent.SetThreadName;
import io.airlift.concurrent.ThreadPoolExecutorMBean;
import io.airlift.log.Logger;
import io.airlift.stats.CounterStat;
import io.airlift.stats.DistributionStat;
import io.airlift.stats.TimeDistribution;
import io.airlift.stats.TimeStat;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.trino.execution.SplitRunner;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.TaskId;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.executor.LeafSplitAdmissionBudget;
import io.trino.execution.executor.RunningSplitInfo;
import io.trino.execution.executor.TaskExecutor;
import io.trino.execution.executor.TaskHandle;
import io.trino.execution.executor.TaskMemory;
import io.trino.spi.TrinoException;
import io.trino.spi.VersionEmbedder;
import io.trino.tracing.TrinoAttributes;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import jakarta.annotation.Nullable;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.OptionalInt;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.DoubleSupplier;
import java.util.function.Predicate;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.concurrent.Threads.threadsNamed;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.airlift.units.Duration.succinctNanos;
import static io.trino.execution.executor.timesharing.MultilevelSplitQueue.computeLevel;
import static io.trino.util.EmbedVersion.testingVersionEmbedder;
import static java.lang.Math.min;
import static java.lang.String.format;
import static java.lang.System.nanoTime;
import static java.util.Comparator.comparingLong;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

@ThreadSafe
public class TimeSharingTaskExecutor
        implements TaskExecutor
{
    private static final Logger log = Logger.get(TimeSharingTaskExecutor.class);
    private static final AtomicLong NEXT_RUNNER_ID = new AtomicLong();

    private final ExecutorService executor;
    private final ThreadPoolExecutorMBean executorMBean;

    private final int runnerThreads;
    private final int minimumNumberOfDrivers;
    private final int guaranteedNumberOfDriversPerTask;
    private final int maximumNumberOfDriversPerTask;
    private final boolean idleLeafSplitAdmissionEnabled;
    private final VersionEmbedder versionEmbedder;
    private final Tracer tracer;

    private final Ticker ticker;

    private final Duration stuckSplitsWarningThreshold;
    private final SortedSet<RunningSplitInfo> runningSplitInfos = new ConcurrentSkipListSet<>();

    @GuardedBy("this")
    private final Set<TimeSharingTaskHandle> tasks = new HashSet<>();

    @GuardedBy("this")
    private final NavigableSet<TimeSharingTaskHandle> tasksWithQueuedLeafSplits = new TreeSet<>(comparingLong(TimeSharingTaskHandle::getRoundRobinPosition));

    @GuardedBy("this")
    private long nextRoundRobinPosition;

    /**
     * All splits registered with the task executor.
     */
    @GuardedBy("this")
    private final Set<PrioritizedSplitRunner> allSplits = new HashSet<>();

    /**
     * Intermediate splits (i.e. splits that should not be queued).
     */
    @GuardedBy("this")
    private final Set<PrioritizedSplitRunner> intermediateSplits = new HashSet<>();

    /**
     * Splits waiting for a runner thread.
     */
    private final MultilevelSplitQueue waitingSplits;

    /**
     * Splits running on a thread.
     */
    private final Set<PrioritizedSplitRunner> runningSplits = ConcurrentHashMap.newKeySet();

    /**
     * Splits blocked by the driver.
     */
    private final Map<PrioritizedSplitRunner, Future<Void>> blockedSplits = new ConcurrentHashMap<>();

    /**
     * Leaf splits blocked on their source or on memory.
     */
    private final Set<PrioritizedSplitRunner> inFlightLeafSplits = ConcurrentHashMap.newKeySet();

    private final AtomicLongArray completedTasksPerLevel = new AtomicLongArray(5);
    private final AtomicLongArray completedSplitsPerLevel = new AtomicLongArray(5);

    private final TimeStat splitQueuedTime = new TimeStat(NANOSECONDS);
    private final TimeStat splitWallTime = new TimeStat(NANOSECONDS);

    private final TimeDistribution leafSplitWallTime = new TimeDistribution(MICROSECONDS);
    private final TimeDistribution intermediateSplitWallTime = new TimeDistribution(MICROSECONDS);

    private final TimeDistribution leafSplitScheduledTime = new TimeDistribution(MICROSECONDS);
    private final TimeDistribution intermediateSplitScheduledTime = new TimeDistribution(MICROSECONDS);

    private final TimeDistribution leafSplitWaitTime = new TimeDistribution(MICROSECONDS);
    private final TimeDistribution intermediateSplitWaitTime = new TimeDistribution(MICROSECONDS);

    private final TimeDistribution leafSplitCpuTime = new TimeDistribution(MICROSECONDS);
    private final TimeDistribution intermediateSplitCpuTime = new TimeDistribution(MICROSECONDS);

    // shared between SplitRunners
    private final CounterStat globalCpuTimeMicros = new CounterStat();
    private final CounterStat globalScheduledTimeMicros = new CounterStat();

    private final TimeStat blockedQuantaWallTime = new TimeStat(MICROSECONDS);
    private final TimeStat unblockedQuantaWallTime = new TimeStat(MICROSECONDS);

    private final AtomicLong leafSplitsAdmittedAboveMinDrivers = new AtomicLong();

    private final DistributionStat leafSplitsSize = new DistributionStat();
    @GuardedBy("this")
    private long lastLeafSplitsSizeRecordTime;
    @GuardedBy("this")
    private long lastLeafSplitsSize;

    private volatile boolean closed;

    @Inject
    public TimeSharingTaskExecutor(TaskManagerConfig config, VersionEmbedder versionEmbedder, Tracer tracer, MultilevelSplitQueue splitQueue)
    {
        this(config.getMaxWorkerThreads(),
                config.getMinDrivers(),
                config.getMinDriversPerTask(),
                config.getMaxDriversPerTask(),
                config.getInterruptStuckSplitTasksWarningThreshold(),
                versionEmbedder,
                tracer,
                splitQueue,
                Ticker.systemTicker(),
                config.isIdleLeafSplitAdmissionEnabled());
    }

    @VisibleForTesting
    public TimeSharingTaskExecutor(int runnerThreads, int minDrivers, int guaranteedNumberOfDriversPerTask, int maximumNumberOfDriversPerTask, Ticker ticker)
    {
        this(runnerThreads, minDrivers, guaranteedNumberOfDriversPerTask, maximumNumberOfDriversPerTask, new Duration(10, TimeUnit.MINUTES), testingVersionEmbedder(), noopTracer(), new MultilevelSplitQueue(2), ticker, true);
    }

    @VisibleForTesting
    public TimeSharingTaskExecutor(int runnerThreads, int minDrivers, int guaranteedNumberOfDriversPerTask, int maximumNumberOfDriversPerTask, MultilevelSplitQueue splitQueue, Ticker ticker)
    {
        this(runnerThreads, minDrivers, guaranteedNumberOfDriversPerTask, maximumNumberOfDriversPerTask, new Duration(10, TimeUnit.MINUTES), testingVersionEmbedder(), noopTracer(), splitQueue, ticker, true);
    }

    @VisibleForTesting
    public TimeSharingTaskExecutor(
            int runnerThreads,
            int minDrivers,
            int guaranteedNumberOfDriversPerTask,
            int maximumNumberOfDriversPerTask,
            Duration stuckSplitsWarningThreshold,
            VersionEmbedder versionEmbedder,
            Tracer tracer,
            MultilevelSplitQueue splitQueue,
            Ticker ticker,
            boolean idleLeafSplitAdmissionEnabled)
    {
        checkArgument(runnerThreads > 0, "runnerThreads must be at least 1");
        checkArgument(guaranteedNumberOfDriversPerTask > 0, "guaranteedNumberOfDriversPerTask must be at least 1");
        checkArgument(maximumNumberOfDriversPerTask > 0, "maximumNumberOfDriversPerTask must be at least 1");
        checkArgument(guaranteedNumberOfDriversPerTask <= maximumNumberOfDriversPerTask, "guaranteedNumberOfDriversPerTask cannot be greater than maximumNumberOfDriversPerTask");

        // we manage thread pool size directly, so create an unlimited pool
        this.executor = newCachedThreadPool(threadsNamed("task-processor-%s"));
        this.executorMBean = new ThreadPoolExecutorMBean((ThreadPoolExecutor) executor);
        this.runnerThreads = runnerThreads;
        this.versionEmbedder = requireNonNull(versionEmbedder, "versionEmbedder is null");
        this.tracer = requireNonNull(tracer, "tracer is null");

        this.ticker = requireNonNull(ticker, "ticker is null");
        this.stuckSplitsWarningThreshold = requireNonNull(stuckSplitsWarningThreshold, "stuckSplitsWarningThreshold is null");

        this.minimumNumberOfDrivers = minDrivers;
        this.guaranteedNumberOfDriversPerTask = guaranteedNumberOfDriversPerTask;
        this.maximumNumberOfDriversPerTask = maximumNumberOfDriversPerTask;
        this.idleLeafSplitAdmissionEnabled = idleLeafSplitAdmissionEnabled;
        this.waitingSplits = requireNonNull(splitQueue, "splitQueue is null");
        this.lastLeafSplitsSizeRecordTime = ticker.read();
    }

    @PostConstruct
    @Override
    public synchronized void start()
    {
        checkState(!closed, "TaskExecutor is closed");
        for (int i = 0; i < runnerThreads; i++) {
            addRunnerThread();
        }
    }

    @PreDestroy
    @Override
    public synchronized void stop()
    {
        closed = true;
        executor.shutdownNow();
    }

    @Override
    public synchronized String toString()
    {
        return toStringHelper(this)
                .add("runnerThreads", runnerThreads)
                .add("allSplits", allSplits.size())
                .add("intermediateSplits", intermediateSplits.size())
                .add("waitingSplits", waitingSplits.size())
                .add("runningSplits", runningSplits.size())
                .add("blockedSplits", blockedSplits.size())
                .toString();
    }

    private synchronized void addRunnerThread()
    {
        try {
            executor.execute(versionEmbedder.embedVersion(new TaskRunner()));
        }
        catch (RejectedExecutionException _) {
        }
    }

    @Override
    public synchronized TimeSharingTaskHandle addTask(
            TaskId taskId,
            DoubleSupplier utilizationSupplier,
            int initialSplitConcurrency,
            Duration splitConcurrencyAdjustFrequency,
            OptionalInt maxDriversPerTask,
            TaskMemory taskMemory)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(utilizationSupplier, "utilizationSupplier is null");
        checkArgument(maxDriversPerTask.isEmpty() || maxDriversPerTask.orElseThrow() <= maximumNumberOfDriversPerTask,
                "maxDriversPerTask cannot be greater than the configured value");

        log.debug("Task scheduled %s", taskId);

        TimeSharingTaskHandle taskHandle = new TimeSharingTaskHandle(taskId, waitingSplits, utilizationSupplier, initialSplitConcurrency, splitConcurrencyAdjustFrequency, maxDriversPerTask, taskMemory);

        taskHandle.setRoundRobinPosition(nextRoundRobinPosition++);
        tasks.add(taskHandle);
        return taskHandle;
    }

    @Override
    public void removeTask(TaskHandle taskHandle)
    {
        TimeSharingTaskHandle handle = (TimeSharingTaskHandle) taskHandle;
        try (SetThreadName _ = new SetThreadName("Task-" + handle.getTaskId())) {
            // Skip additional scheduling if the task was already destroyed
            if (!doRemoveTask(handle)) {
                return;
            }
        }

        // replace blocked splits that were terminated
        PendingUpdates pendingUpdates = new PendingUpdates();
        try {
            synchronized (this) {
                addNewEntrants(pendingUpdates);
                recordLeafSplitsSize(pendingUpdates);
            }
        }
        finally {
            pendingUpdates.flush();
        }
    }

    /**
     * Returns <code>true</code> if the task handle was destroyed and removed splits as a result that may need to be replaced. Otherwise,
     * if the {@link TimeSharingTaskHandle} was already destroyed or no splits were removed then this method returns <code>false</code> and no additional
     * splits need to be scheduled.
     */
    private boolean doRemoveTask(TimeSharingTaskHandle taskHandle)
    {
        List<PrioritizedSplitRunner> splits;
        PendingUpdates pendingUpdates = new PendingUpdates();
        try {
            synchronized (this) {
                tasks.remove(taskHandle);
                tasksWithQueuedLeafSplits.remove(taskHandle);

                // Task is already destroyed
                if (taskHandle.isDestroyed()) {
                    return false;
                }

                splits = taskHandle.destroy();
                // stop tracking splits (especially blocked splits which may never unblock)
                allSplits.removeAll(splits);
                intermediateSplits.removeAll(splits);
                blockedSplits.keySet().removeAll(splits);
                splits.forEach(inFlightLeafSplits::remove);
                waitingSplits.removeAll(splits);
                recordLeafSplitsSize(pendingUpdates);
            }
        }
        finally {
            pendingUpdates.flush();
        }

        // call destroy outside of synchronized block as it is expensive and doesn't need a lock on the task executor
        for (PrioritizedSplitRunner split : splits) {
            split.destroy();
        }

        // record completed stats
        long threadUsageNanos = taskHandle.getScheduledNanos();
        completedTasksPerLevel.incrementAndGet(computeLevel(threadUsageNanos));

        log.debug("Task finished or failed %s", taskHandle.getTaskId());
        return !splits.isEmpty();
    }

    @Override
    public List<ListenableFuture<Void>> enqueueSplits(TaskHandle taskHandle, boolean intermediate, List<? extends SplitRunner> taskSplits)
    {
        TimeSharingTaskHandle handle = (TimeSharingTaskHandle) taskHandle;
        List<PrioritizedSplitRunner> splitsToDestroy = new ArrayList<>();
        List<ListenableFuture<Void>> finishedFutures = new ArrayList<>(taskSplits.size());
        PendingUpdates pendingUpdates = new PendingUpdates();
        try {
            synchronized (this) {
                for (SplitRunner taskSplit : taskSplits) {
                    TaskId taskId = handle.getTaskId();
                    int splitId = handle.getNextSplitId();

                    Span splitSpan = tracer.spanBuilder(intermediate ? "split (intermediate)" : "split (leaf)")
                            .setParent(Context.current().with(taskSplit.getPipelineSpan()))
                            .setAttribute(TrinoAttributes.QUERY_ID, taskId.queryId().toString())
                            .setAttribute(TrinoAttributes.STAGE_ID, taskId.stageId().toString())
                            .setAttribute(TrinoAttributes.TASK_ID, taskId.toString())
                            .setAttribute(TrinoAttributes.PIPELINE_ID, taskId.stageId() + "-" + taskSplit.getPipelineId())
                            .setAttribute(TrinoAttributes.SPLIT_ID, taskId + "-" + splitId)
                            .startSpan();

                    PrioritizedSplitRunner prioritizedSplitRunner = new PrioritizedSplitRunner(
                            handle,
                            splitId,
                            !intermediate,
                            taskSplit,
                            splitSpan,
                            tracer,
                            ticker,
                            globalCpuTimeMicros,
                            globalScheduledTimeMicros,
                            blockedQuantaWallTime,
                            unblockedQuantaWallTime);

                    if (intermediate) {
                        // add the runner to the handle so it can be destroyed if the task is canceled
                        if (handle.recordIntermediateSplit(prioritizedSplitRunner)) {
                            // Note: we do not record queued time for intermediate splits
                            startIntermediateSplit(prioritizedSplitRunner, pendingUpdates);
                        }
                        else {
                            splitsToDestroy.add(prioritizedSplitRunner);
                        }
                    }
                    else {
                        // add this to the work queue for the task
                        if (handle.enqueueSplit(prioritizedSplitRunner)) {
                            tasksWithQueuedLeafSplits.add(handle);
                            // if task is under the limit for guaranteed splits, start one
                            scheduleTaskIfNecessary(handle, pendingUpdates);
                            // if globally we have more resources, start more
                            addNewEntrants(pendingUpdates);
                        }
                        else {
                            splitsToDestroy.add(prioritizedSplitRunner);
                        }
                    }

                    finishedFutures.add(prioritizedSplitRunner.getFinishedFuture());
                }
                recordLeafSplitsSize(pendingUpdates);
            }
        }
        finally {
            pendingUpdates.flush();
        }
        for (PrioritizedSplitRunner split : splitsToDestroy) {
            split.destroy();
        }
        return finishedFutures;
    }

    private void splitFinished(PrioritizedSplitRunner split)
    {
        completedSplitsPerLevel.incrementAndGet(split.getPriority().getLevel());
        long wallNanos = nanoTime() - split.getCreatedNanos();
        boolean intermediate;
        PendingUpdates pendingUpdates = new PendingUpdates();
        try {
            synchronized (this) {
                allSplits.remove(split);
                intermediate = intermediateSplits.remove(split);

                TimeSharingTaskHandle taskHandle = split.getTaskHandle();
                taskHandle.splitComplete(split);

                scheduleTaskIfNecessary(taskHandle, pendingUpdates);

                addNewEntrants(pendingUpdates);
                recordLeafSplitsSize(pendingUpdates);
            }
        }
        finally {
            pendingUpdates.flush();
        }
        // record wall time stats and call destroy outside the synchronized block;
        // the stat sinks are thread safe and this lock is heavily contended
        splitWallTime.add(succinctNanos(wallNanos));
        if (intermediate) {
            intermediateSplitWallTime.add(wallNanos);
            intermediateSplitScheduledTime.add(split.getScheduledNanos());
            intermediateSplitWaitTime.add(split.getWaitNanos());
            intermediateSplitCpuTime.add(split.getCpuTimeNanos());
        }
        else {
            leafSplitWallTime.add(wallNanos);
            leafSplitScheduledTime.add(split.getScheduledNanos());
            leafSplitWaitTime.add(split.getWaitNanos());
            leafSplitCpuTime.add(split.getCpuTimeNanos());
        }
        split.destroy();
    }

    private synchronized void scheduleTaskIfNecessary(TimeSharingTaskHandle taskHandle, PendingUpdates pendingUpdates)
    {
        // if task has less than the minimum guaranteed splits running,
        // immediately schedule new splits for this task.  This assures
        // that a task gets its fair amount of consideration (you have to
        // have splits to be considered for running on a thread).
        int splitsToSchedule = min(guaranteedNumberOfDriversPerTask, taskHandle.getMaxDriversPerTask().orElse(Integer.MAX_VALUE)) - taskHandle.getRunningLeafSplits();
        for (int i = 0; i < splitsToSchedule; ++i) {
            PrioritizedSplitRunner split = taskHandle.pollNextSplit();
            if (split == null) {
                // no more splits to schedule
                return;
            }
            if (!taskHandle.hasQueuedLeafSplits()) {
                tasksWithQueuedLeafSplits.remove(taskHandle);
            }

            pendingUpdates.recordSplitQueuedNanos(nanoTime() - split.getCreatedNanos());
            startSplit(split, pendingUpdates);
        }
        recordLeafSplitsSize(pendingUpdates);
    }

    private synchronized void addNewEntrants(PendingUpdates pendingUpdates)
    {
        // Ignore intermediate splits when checking minimumNumberOfDrivers.
        // Otherwise with (for example) minimumNumberOfDrivers = 100, 200 intermediate splits
        // and 100 leaf splits, depending on order of appearing splits, number of
        // simultaneously running splits may vary. If leaf splits start first, there will
        // be 300 running splits. If intermediate splits start first, there will be only
        // 200 running splits.
        int running = allSplits.size() - intermediateSplits.size();
        for (int i = 0; i < minimumNumberOfDrivers - running; i++) {
            PrioritizedSplitRunner split = pollNextSplitWorker();
            if (split == null) {
                break;
            }

            pendingUpdates.recordSplitQueuedNanos(nanoTime() - split.getCreatedNanos());
            startSplit(split, pendingUpdates);
        }
        admitAboveMinDrivers(pendingUpdates);
    }

    // Starts leaf splits above the minimum drivers while runner threads lack runnable splits and memory allows.
    @GuardedBy("this")
    private void admitAboveMinDrivers(PendingUpdates pendingUpdates)
    {
        if (!idleLeafSplitAdmissionEnabled) {
            return;
        }
        // the minimum drivers loop stops short only when no task has a split to start
        if (allSplits.size() - intermediateSplits.size() < minimumNumberOfDrivers) {
            return;
        }
        int runnableSplits = runnableSplits() + pendingUpdates.getSplitsToOfferCount();
        if (isWorkFull(runnableSplits)) {
            return;
        }
        LeafSplitAdmissionBudget budget = new LeafSplitAdmissionBudget();
        while (!isWorkFull(runnableSplits)) {
            PrioritizedSplitRunner split = pollAboveMinDrivers(budget);
            if (split == null) {
                return;
            }
            leafSplitsAdmittedAboveMinDrivers.incrementAndGet();
            pendingUpdates.recordSplitQueuedNanos(nanoTime() - split.getCreatedNanos());
            startSplit(split, pendingUpdates);
            runnableSplits++;
        }
    }

    // Reads only concurrent collections, so callers need not hold the executor lock.
    private int runnableSplits()
    {
        return waitingSplits.size() + runningSplits.size();
    }

    // Runner threads have a runnable split each, or enough leaf splits wait on their source or on memory.
    private boolean isWorkFull(int runnableSplits)
    {
        if (inFlightLeafSplits.size() >= runnerThreads) {
            return true;
        }
        return runnableSplits >= runnerThreads;
    }

    @GuardedBy("this")
    private PrioritizedSplitRunner pollAboveMinDrivers(LeafSplitAdmissionBudget budget)
    {
        for (TimeSharingTaskHandle task : tasksWithQueuedLeafSplits) {
            if (task.getRunningLeafSplits() >= min(task.getTargetConcurrency(), task.getMaxDriversPerTask().orElse(maximumNumberOfDriversPerTask))) {
                continue;
            }
            if (task.isParked()) {
                continue;
            }
            long estimate = budget.admissibleEstimate(task.getTaskId(), task.getLeafMemoryEstimate(), task.getRunningLeafSplits(), ticker.read());
            if (estimate == 0) {
                continue;
            }
            PrioritizedSplitRunner split = task.pollNextSplit();
            if (split != null) {
                budget.reserve(task.getTaskId(), estimate);
                moveToEnd(task);
                return split;
            }
        }
        return null;
    }

    private void startNewEntrants()
    {
        PendingUpdates pendingUpdates = new PendingUpdates();
        try {
            synchronized (this) {
                addNewEntrants(pendingUpdates);
                recordLeafSplitsSize(pendingUpdates);
            }
        }
        finally {
            pendingUpdates.flush();
        }
    }

    private synchronized void startIntermediateSplit(PrioritizedSplitRunner split, PendingUpdates pendingUpdates)
    {
        startSplit(split, pendingUpdates);
        intermediateSplits.add(split);
    }

    private synchronized void startSplit(PrioritizedSplitRunner split, PendingUpdates pendingUpdates)
    {
        allSplits.add(split);
        // deferred to PendingUpdates.flush(); the queue has its own lock that need not nest inside the executor lock
        pendingUpdates.offerSplit(split);
    }

    private synchronized PrioritizedSplitRunner pollNextSplitWorker()
    {
        // todo find a better algorithm for this
        // find the first task that produces a split, then move that task to the
        // end of the round-robin order
        for (TimeSharingTaskHandle task : tasksWithQueuedLeafSplits) {
            // skip tasks that are already running the configured max number of drivers
            if (task.getRunningLeafSplits() >= task.getMaxDriversPerTask().orElse(maximumNumberOfDriversPerTask)) {
                continue;
            }
            PrioritizedSplitRunner split = task.pollNextSplit();
            if (split != null) {
                moveToEnd(task);
                return split;
            }
        }
        return null;
    }

    // Modifies tasksWithQueuedLeafSplits, so a caller iterating that set must return after this call.
    @GuardedBy("this")
    private void moveToEnd(TimeSharingTaskHandle task)
    {
        tasksWithQueuedLeafSplits.remove(task);
        task.setRoundRobinPosition(nextRoundRobinPosition++);
        if (task.hasQueuedLeafSplits()) {
            tasksWithQueuedLeafSplits.add(task);
        }
    }

    private synchronized void recordLeafSplitsSize(PendingUpdates pendingUpdates)
    {
        long now = ticker.read();
        long timeDifference = now - this.lastLeafSplitsSizeRecordTime;
        if (timeDifference > 0) {
            pendingUpdates.recordLeafSplitsSizeSample(lastLeafSplitsSize, timeDifference);
            this.lastLeafSplitsSizeRecordTime = now;
        }
        // always record new lastLeafSplitsSize as it might have changed
        // even if timeDifference is 0
        this.lastLeafSplitsSize = allSplits.size() - intermediateSplits.size();
    }

    // Collects updates produced while holding the executor lock and applies them in flush()
    // after the lock is released: offers of started splits to the waiting queue, and
    // samples for the internally synchronized stat sinks.
    private class PendingUpdates
    {
        @Nullable
        private ArrayList<PrioritizedSplitRunner> splitsToOffer;
        @Nullable
        private LongArrayList splitQueuedNanos;
        // interleaved (leafSplitsCount, timeWeight) pairs
        @Nullable
        private LongArrayList leafSplitsSizeSamples;

        void offerSplit(PrioritizedSplitRunner split)
        {
            if (splitsToOffer == null) {
                splitsToOffer = new ArrayList<>();
            }
            splitsToOffer.add(split);
        }

        int getSplitsToOfferCount()
        {
            if (splitsToOffer == null) {
                return 0;
            }
            return splitsToOffer.size();
        }

        void recordSplitQueuedNanos(long queuedNanos)
        {
            if (splitQueuedNanos == null) {
                splitQueuedNanos = new LongArrayList();
            }
            splitQueuedNanos.add(queuedNanos);
        }

        void recordLeafSplitsSizeSample(long leafSplitsCount, long timeWeight)
        {
            if (leafSplitsSizeSamples == null) {
                leafSplitsSizeSamples = new LongArrayList();
            }
            leafSplitsSizeSamples.add(leafSplitsCount);
            leafSplitsSizeSamples.add(timeWeight);
        }

        @SuppressWarnings("checkstyle:IllegalToken")
        void flush()
        {
            assert !Thread.holdsLock(TimeSharingTaskExecutor.this) : "Cannot flush while holding the executor lock";
            if (splitQueuedNanos != null) {
                for (int i = 0; i < splitQueuedNanos.size(); i++) {
                    splitQueuedTime.add(succinctNanos(splitQueuedNanos.getLong(i)));
                }
                splitQueuedNanos = null;
            }
            if (leafSplitsSizeSamples != null) {
                for (int i = 0; i < leafSplitsSizeSamples.size(); i += 2) {
                    leafSplitsSize.add(leafSplitsSizeSamples.getLong(i), leafSplitsSizeSamples.getLong(i + 1));
                }
                leafSplitsSizeSamples = null;
            }
            if (splitsToOffer != null) {
                for (PrioritizedSplitRunner split : splitsToOffer) {
                    // best-effort; the wait queue drops a split whose task is removed after this check
                    if (!split.isDestroyed()) {
                        waitingSplits.offer(split);
                    }
                }
                splitsToOffer = null;
            }
        }
    }

    private class TaskRunner
            implements Runnable
    {
        private final long runnerId = NEXT_RUNNER_ID.getAndIncrement();

        @Override
        public void run()
        {
            try (SetThreadName runnerName = new SetThreadName("SplitRunner-" + runnerId)) {
                while (!closed && !Thread.currentThread().isInterrupted()) {
                    // select next worker
                    PrioritizedSplitRunner split;
                    try {
                        split = waitingSplits.take();
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }

                    String threadId = split.getTaskHandle().getTaskId() + "-" + split.getSplitId();
                    try (SetThreadName _ = new SetThreadName(threadId)) {
                        RunningSplitInfo splitInfo = new RunningSplitInfo(ticker.read(), threadId, Thread.currentThread(), split.getTaskHandle().getTaskId(), split::getInfo, split::reinterruptSplit);
                        runningSplitInfos.add(splitInfo);
                        runningSplits.add(split);

                        ListenableFuture<Void> blocked;
                        try {
                            blocked = split.process();
                        }
                        finally {
                            runningSplitInfos.remove(splitInfo);
                            runningSplits.remove(split);
                        }

                        if (split.isFinished()) {
                            if (log.isDebugEnabled()) {
                                log.debug("%s is finished", split.getInfo());
                            }
                            splitFinished(split);
                        }
                        else {
                            TimeSharingTaskHandle taskHandle = split.getTaskHandle();
                            // a higher target concurrency lets this task start another queued leaf split now
                            boolean admitNewSplits = taskHandle.pollTargetConcurrencyIncreased();
                            if (blocked.isDone()) {
                                waitingSplits.offer(split);
                            }
                            else {
                                if (split.isLeaf()) {
                                    BlockedReason reason = split.getBlockedReason();
                                    if (reason.isInFlight()) {
                                        inFlightLeafSplits.add(split);
                                        // removing the task clears its splits, so a split added after that would stay counted
                                        if (taskHandle.isDestroyed()) {
                                            inFlightLeafSplits.remove(split);
                                        }
                                    }
                                    else {
                                        taskHandle.leafSplitParked(split);
                                    }
                                    // a leaf split blocked on anything but memory leaves its runner thread free for another split
                                    if (idleLeafSplitAdmissionEnabled && reason != BlockedReason.MEMORY && !isWorkFull(runnableSplits())) {
                                        admitNewSplits = true;
                                    }
                                }
                                blockedSplits.put(split, blocked);
                                blocked.addListener(() -> {
                                    blockedSplits.remove(split);
                                    if (split.isLeaf()) {
                                        inFlightLeafSplits.remove(split);
                                        taskHandle.leafSplitUnparked(split);
                                    }
                                    // reset the level priority to prevent previously-blocked splits from starving existing splits
                                    split.resetLevelPriority();
                                    waitingSplits.offer(split);
                                }, executor);
                            }
                            if (admitNewSplits) {
                                startNewEntrants();
                            }
                        }
                    }
                    catch (Throwable t) {
                        // ignore random errors due to driver thread interruption
                        if (!split.isDestroyed()) {
                            if (t instanceof TrinoException trinoException) {
                                log.debug(t, "Error processing %s: %s: %s", split.getInfo(), trinoException.getErrorCode().getName(), trinoException.getMessage());
                            }
                            else {
                                log.debug(t, "Error processing %s", split.getInfo());
                            }
                        }
                        split.markFailed(t);
                        splitFinished(split);
                    }
                    finally {
                        // Clear the interrupted flag on the current thread, driver cancellation may have triggered an interrupt
                        if (Thread.interrupted()) {
                            if (closed) {
                                // reset interrupted flag if closed before interrupt
                                Thread.currentThread().interrupt();
                            }
                        }
                    }
                }
            }
            finally {
                // unless we have been closed, we need to replace this thread
                if (!closed) {
                    addRunnerThread();
                }
            }
        }
    }

    //
    // STATS
    //

    @Managed
    public synchronized int getTasks()
    {
        return tasks.size();
    }

    @VisibleForTesting
    synchronized int getTasksWithQueuedLeafSplitsCount()
    {
        return tasksWithQueuedLeafSplits.size();
    }

    @Managed
    public int getRunnerThreads()
    {
        return runnerThreads;
    }

    @Managed
    public int getMinimumNumberOfDrivers()
    {
        return minimumNumberOfDrivers;
    }

    @Managed
    public synchronized int getTotalSplits()
    {
        return allSplits.size();
    }

    @Managed
    public synchronized int getIntermediateSplits()
    {
        return intermediateSplits.size();
    }

    @Managed
    public int getWaitingSplits()
    {
        return waitingSplits.size();
    }

    @Managed
    @Nested
    public DistributionStat getLeafSplitsSize()
    {
        return leafSplitsSize;
    }

    @Managed
    public synchronized int getCurrentLeafSplitsSize()
    {
        return allSplits.size() - intermediateSplits.size();
    }

    @Managed
    public int getRunningSplits()
    {
        return runningSplits.size();
    }

    @Managed
    public int getBlockedSplits()
    {
        return blockedSplits.size();
    }

    @Managed
    public int getInFlightLeafSplits()
    {
        return inFlightLeafSplits.size();
    }

    @Managed
    public long getLeafSplitsAdmittedAboveMinDrivers()
    {
        return leafSplitsAdmittedAboveMinDrivers.get();
    }

    @Managed
    public long getCompletedTasksLevel0()
    {
        return completedTasksPerLevel.get(0);
    }

    @Managed
    public long getCompletedTasksLevel1()
    {
        return completedTasksPerLevel.get(1);
    }

    @Managed
    public long getCompletedTasksLevel2()
    {
        return completedTasksPerLevel.get(2);
    }

    @Managed
    public long getCompletedTasksLevel3()
    {
        return completedTasksPerLevel.get(3);
    }

    @Managed
    public long getCompletedTasksLevel4()
    {
        return completedTasksPerLevel.get(4);
    }

    @Managed
    public long getCompletedSplitsLevel0()
    {
        return completedSplitsPerLevel.get(0);
    }

    @Managed
    public long getCompletedSplitsLevel1()
    {
        return completedSplitsPerLevel.get(1);
    }

    @Managed
    public long getCompletedSplitsLevel2()
    {
        return completedSplitsPerLevel.get(2);
    }

    @Managed
    public long getCompletedSplitsLevel3()
    {
        return completedSplitsPerLevel.get(3);
    }

    @Managed
    public long getCompletedSplitsLevel4()
    {
        return completedSplitsPerLevel.get(4);
    }

    @Managed
    public long getRunningTasksLevel0()
    {
        return getRunningTasksForLevel(0);
    }

    @Managed
    public long getRunningTasksLevel1()
    {
        return getRunningTasksForLevel(1);
    }

    @Managed
    public long getRunningTasksLevel2()
    {
        return getRunningTasksForLevel(2);
    }

    @Managed
    public long getRunningTasksLevel3()
    {
        return getRunningTasksForLevel(3);
    }

    @Managed
    public long getRunningTasksLevel4()
    {
        return getRunningTasksForLevel(4);
    }

    @Managed
    @Nested
    public TimeStat getSplitQueuedTime()
    {
        return splitQueuedTime;
    }

    @Managed
    @Nested
    public TimeStat getSplitWallTime()
    {
        return splitWallTime;
    }

    @Managed
    @Nested
    public TimeStat getBlockedQuantaWallTime()
    {
        return blockedQuantaWallTime;
    }

    @Managed
    @Nested
    public TimeStat getUnblockedQuantaWallTime()
    {
        return unblockedQuantaWallTime;
    }

    @Managed
    @Nested
    public TimeDistribution getLeafSplitScheduledTime()
    {
        return leafSplitScheduledTime;
    }

    @Managed
    @Nested
    public TimeDistribution getIntermediateSplitScheduledTime()
    {
        return intermediateSplitScheduledTime;
    }

    @Managed
    @Nested
    public TimeDistribution getLeafSplitWallTime()
    {
        return leafSplitWallTime;
    }

    @Managed
    @Nested
    public TimeDistribution getIntermediateSplitWallTime()
    {
        return intermediateSplitWallTime;
    }

    @Managed
    @Nested
    public TimeDistribution getLeafSplitWaitTime()
    {
        return leafSplitWaitTime;
    }

    @Managed
    @Nested
    public TimeDistribution getIntermediateSplitWaitTime()
    {
        return intermediateSplitWaitTime;
    }

    @Managed
    @Nested
    public TimeDistribution getLeafSplitCpuTime()
    {
        return leafSplitCpuTime;
    }

    @Managed
    @Nested
    public TimeDistribution getIntermediateSplitCpuTime()
    {
        return intermediateSplitCpuTime;
    }

    @Managed
    @Nested
    public CounterStat getGlobalScheduledTimeMicros()
    {
        return globalScheduledTimeMicros;
    }

    @Managed
    @Nested
    public CounterStat getGlobalCpuTimeMicros()
    {
        return globalCpuTimeMicros;
    }

    private synchronized int getRunningTasksForLevel(int level)
    {
        int count = 0;
        for (TimeSharingTaskHandle task : tasks) {
            if (task.getPriority().getLevel() == level) {
                count++;
            }
        }
        return count;
    }

    @Override
    public String getMaxActiveSplitsInfo()
    {
        // Sample output:
        //
        // 2 splits have been continuously active for more than 600.00ms
        //
        // "20180907_054754_00000_88xi4.1.0-2" tid=99
        // at java.util.Formatter$FormatSpecifier.<init>(Formatter.java:2708)
        // at java.util.Formatter.parse(Formatter.java:2560)
        // at java.util.Formatter.format(Formatter.java:2501)
        // at ... (more lines of stacktrace)
        //
        // "20180907_054754_00000_88xi4.1.0-3" tid=106
        // at java.util.Formatter$FormatSpecifier.<init>(Formatter.java:2709)
        // at java.util.Formatter.parse(Formatter.java:2560)
        // at java.util.Formatter.format(Formatter.java:2501)
        // at ... (more line of stacktrace)
        StringBuilder stackTrace = new StringBuilder();
        int maxActiveSplitCount = 0;
        String message = "%s splits have been continuously active for more than %s\n";
        for (RunningSplitInfo splitInfo : runningSplitInfos) {
            Duration duration = Duration.succinctNanos(ticker.read() - splitInfo.getStartTime());
            if (duration.compareTo(stuckSplitsWarningThreshold) > 0) {
                maxActiveSplitCount++;
                stackTrace.append("\n");
                stackTrace.append(format("\"%s\" tid=%s", splitInfo.getThreadId(), splitInfo.getThread().threadId())).append("\n");
                for (StackTraceElement traceElement : splitInfo.getThread().getStackTrace()) {
                    stackTrace.append("\tat ").append(traceElement).append("\n");
                }
            }
        }

        return format(message, maxActiveSplitCount, stuckSplitsWarningThreshold).concat(stackTrace.toString());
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
                .filter(filter).map(RunningSplitInfo::getTaskId).collect(toImmutableSet());
    }

    @Managed(description = "Task processor executor")
    @Nested
    public ThreadPoolExecutorMBean getProcessorExecutor()
    {
        return executorMBean;
    }
}
