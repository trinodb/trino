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
package io.trino.operator;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.AtomicDouble;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.stats.GcMonitor;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.execution.DynamicFiltersCollector;
import io.trino.execution.DynamicFiltersCollector.VersionedDynamicFilterDomains;
import io.trino.execution.TaskId;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStateMachine;
import io.trino.memory.QueryContext;
import io.trino.memory.QueryContextVisitor;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.MemoryTrackingContext;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.predicate.Domain;
import io.trino.sql.planner.LocalDynamicFiltersCollector;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintContributionBatch;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintUpdateBatch;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.Iterables.transform;
import static io.airlift.units.DataSize.succinctBytes;
import static io.airlift.units.Duration.succinctDuration;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static java.lang.Math.max;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.stream.Collectors.toList;

@ThreadSafe
public class TaskContext
{
    private final QueryContext queryContext;
    private final TaskStateMachine taskStateMachine;
    private final Map<PlanNodeId, ConnectorTableCredentials> tableCredentials;
    private final GcMonitor gcMonitor;
    private final Executor notificationExecutor;
    private final ScheduledExecutorService yieldExecutor;
    private final ScheduledExecutorService timeoutExecutor;
    private final Session session;

    private final long createNanos = System.nanoTime();

    private final AtomicLong startNanos = new AtomicLong();
    private final AtomicLong startFullGcCount = new AtomicLong(-1);
    private final AtomicLong startFullGcTimeNanos = new AtomicLong(-1);
    private final AtomicLong endNanos = new AtomicLong();
    private final AtomicLong endFullGcCount = new AtomicLong(-1);
    private final AtomicLong endFullGcTimeNanos = new AtomicLong(-1);

    private final AtomicLong currentPeakUserMemoryReservation = new AtomicLong(0);

    private final AtomicReference<Instant> executionStartTime = new AtomicReference<>();
    private final AtomicReference<Instant> lastExecutionStartTime = new AtomicReference<>();
    private final AtomicReference<Instant> terminatingStartTime = new AtomicReference<>();

    private final List<PipelineContext> pipelineContexts = new CopyOnWriteArrayList<>();

    private final boolean perOperatorCpuTimerEnabled;
    private final boolean cpuTimerEnabled;

    private final Object cumulativeMemoryLock = new Object();
    private final AtomicDouble cumulativeUserMemory = new AtomicDouble(0.0);

    private final AtomicInteger maxWriterCount = new AtomicInteger(-1);

    @GuardedBy("cumulativeMemoryLock")
    private long lastUserMemoryReservation;

    @GuardedBy("cumulativeMemoryLock")
    private long lastTaskStatCallNanos;

    private final MemoryTrackingContext taskMemoryContext;
    private final DynamicFiltersCollector dynamicFiltersCollector;
    private final Runnable notifyStatusChanged;
    private final Set<PlanNodeId> abandonedRemoteSources = ConcurrentHashMap.newKeySet();
    private final LocalDynamicFiltersCollector localDynamicFiltersCollector;
    private final TaskRuntimeConstraintManager runtimeConstraintManager;

    public static TaskContext createTaskContext(
            QueryContext queryContext,
            TaskStateMachine taskStateMachine,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            GcMonitor gcMonitor,
            Executor notificationExecutor,
            ScheduledExecutorService yieldExecutor,
            ScheduledExecutorService timeoutExecutor,
            Session session,
            MemoryTrackingContext taskMemoryContext,
            Runnable notifyStatusChanged,
            boolean perOperatorCpuTimerEnabled,
            boolean cpuTimerEnabled)
    {
        TaskContext taskContext = new TaskContext(
                queryContext,
                taskStateMachine,
                tableCredentials,
                gcMonitor,
                notificationExecutor,
                yieldExecutor,
                timeoutExecutor,
                session,
                taskMemoryContext,
                notifyStatusChanged,
                perOperatorCpuTimerEnabled,
                cpuTimerEnabled);
        taskContext.initialize();
        return taskContext;
    }

    private TaskContext(
            QueryContext queryContext,
            TaskStateMachine taskStateMachine,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            GcMonitor gcMonitor,
            Executor notificationExecutor,
            ScheduledExecutorService yieldExecutor,
            ScheduledExecutorService timeoutExecutor,
            Session session,
            MemoryTrackingContext taskMemoryContext,
            Runnable notifyStatusChanged,
            boolean perOperatorCpuTimerEnabled,
            boolean cpuTimerEnabled)
    {
        this.taskStateMachine = requireNonNull(taskStateMachine, "taskStateMachine is null");
        this.tableCredentials = ImmutableMap.copyOf(tableCredentials);
        this.gcMonitor = requireNonNull(gcMonitor, "gcMonitor is null");
        this.queryContext = requireNonNull(queryContext, "queryContext is null");
        this.notificationExecutor = requireNonNull(notificationExecutor, "notificationExecutor is null");
        this.yieldExecutor = requireNonNull(yieldExecutor, "yieldExecutor is null");
        this.timeoutExecutor = requireNonNull(timeoutExecutor, "timeoutExecutor is null");
        this.session = session;
        this.taskMemoryContext = requireNonNull(taskMemoryContext, "taskMemoryContext is null");
        this.dynamicFiltersCollector = new DynamicFiltersCollector(notifyStatusChanged);
        this.notifyStatusChanged = requireNonNull(notifyStatusChanged, "notifyStatusChanged is null");
        this.localDynamicFiltersCollector = new LocalDynamicFiltersCollector(session);
        this.runtimeConstraintManager = new TaskRuntimeConstraintManager(
                taskStateMachine.getTaskId(),
                getRetryPolicy(session) == RetryPolicy.QUERY ? taskStateMachine.getTaskId().attemptId() : 0,
                taskMemoryContext.aggregateUserMemoryContext().newLocalMemoryContext(TaskRuntimeConstraintManager.class.getSimpleName()),
                notifyStatusChanged);
        this.perOperatorCpuTimerEnabled = perOperatorCpuTimerEnabled;
        this.cpuTimerEnabled = cpuTimerEnabled;
    }

    // the state change listener is added here in a separate initialize() method
    // instead of the constructor to prevent leaking the "this" reference to
    // another thread, which will cause unsafe publication of this instance.
    private void initialize()
    {
        taskStateMachine.addStateChangeListener(this::updateStatsIfDone);
    }

    public TaskId getTaskId()
    {
        return taskStateMachine.getTaskId();
    }

    public Optional<ConnectorTableCredentials> getTableCredentials(PlanNodeId planNodeId)
    {
        return Optional.ofNullable(tableCredentials.get(planNodeId));
    }

    public PipelineContext addPipelineContext(int pipelineId, boolean inputPipeline, boolean outputPipeline, boolean partitioned)
    {
        PipelineContext pipelineContext = new PipelineContext(
                pipelineId,
                this,
                notificationExecutor,
                yieldExecutor,
                timeoutExecutor,
                taskMemoryContext.newMemoryTrackingContext(),
                inputPipeline,
                outputPipeline,
                partitioned);
        pipelineContexts.add(pipelineContext);
        return pipelineContext;
    }

    public Session getSession()
    {
        return session;
    }

    public void start()
    {
        Instant now = Instant.now();
        executionStartTime.compareAndSet(null, now);
        startNanos.compareAndSet(0, System.nanoTime());
        startFullGcCount.compareAndSet(-1, gcMonitor.getMajorGcCount());
        startFullGcTimeNanos.compareAndSet(-1, gcMonitor.getMajorGcTime().roundTo(NANOSECONDS));

        // always update last execution start time
        lastExecutionStartTime.set(now);
    }

    private void updateStatsIfDone(TaskState newState)
    {
        if (newState.isTerminating()) {
            terminatingStartTime.compareAndSet(null, Instant.now());
        }
        else if (newState.isDone()) {
            runtimeConstraintManager.taskFinished();
            Instant now = Instant.now();
            long majorGcCount = gcMonitor.getMajorGcCount();
            long majorGcTime = gcMonitor.getMajorGcTime().roundTo(NANOSECONDS);

            long nanoTimeNow = System.nanoTime();

            // before setting the end times, make sure a start has been recorded
            executionStartTime.compareAndSet(null, now);
            startNanos.compareAndSet(0, nanoTimeNow);
            startFullGcCount.compareAndSet(-1, majorGcCount);
            startFullGcTimeNanos.compareAndSet(-1, majorGcTime);

            // Only update last start time, if the nothing was started
            lastExecutionStartTime.compareAndSet(null, now);

            endNanos.compareAndSet(0, nanoTimeNow);
            endFullGcCount.compareAndSet(-1, majorGcCount);
            endFullGcTimeNanos.compareAndSet(-1, majorGcTime);
        }
    }

    public void failed(Throwable cause)
    {
        taskStateMachine.failed(cause);
    }

    public boolean isTerminatingOrDone()
    {
        return taskStateMachine.getState().isTerminatingOrDone();
    }

    public TaskState getState()
    {
        return taskStateMachine.getState();
    }

    public DataSize getMemoryReservation()
    {
        return DataSize.ofBytes(taskMemoryContext.getUserMemory());
    }

    public DataSize getPeakMemoryReservation()
    {
        long userMemory = taskMemoryContext.getUserMemory();
        long currentPeakUserMemoryReservation = this.currentPeakUserMemoryReservation.get();
        if (userMemory > currentPeakUserMemoryReservation) {
            currentPeakUserMemoryReservation = this.currentPeakUserMemoryReservation.accumulateAndGet(userMemory, Math::max);
        }
        return DataSize.ofBytes(currentPeakUserMemoryReservation);
    }

    public DataSize getRevocableMemoryReservation()
    {
        return DataSize.ofBytes(taskMemoryContext.getRevocableMemory());
    }

    public List<PipelineContext> getPipelineContexts()
    {
        return pipelineContexts;
    }

    public synchronized ListenableFuture<Void> reserveSpill(long bytes)
    {
        checkArgument(bytes >= 0, "bytes is negative");
        return queryContext.reserveSpill(bytes);
    }

    public synchronized void freeSpill(long bytes)
    {
        checkArgument(bytes >= 0, "bytes is negative");
        queryContext.freeSpill(bytes);
    }

    public AggregatedMemoryContext aggregateUserMemoryContext()
    {
        return taskMemoryContext.aggregateUserMemoryContext();
    }

    public AggregatedMemoryContext newAggregateMemoryContext()
    {
        return aggregateUserMemoryContext().newAggregatedMemoryContext();
    }

    public boolean isPerOperatorCpuTimerEnabled()
    {
        return perOperatorCpuTimerEnabled;
    }

    public boolean isCpuTimerEnabled()
    {
        return cpuTimerEnabled;
    }

    public long getProcessedInputDataSize()
    {
        long total = 0;
        for (PipelineContext pipelineContext : pipelineContexts) {
            if (pipelineContext.isInputPipeline()) {
                total += pipelineContext.getProcessedInputDataSize();
            }
        }
        return total;
    }

    public long getInputPositions()
    {
        long total = 0;
        for (PipelineContext pipelineContext : pipelineContexts) {
            if (pipelineContext.isInputPipeline()) {
                total += pipelineContext.getInputPositions();
            }
        }
        return total;
    }

    public long getOutputDataSize()
    {
        long total = 0;
        for (PipelineContext pipelineContext : pipelineContexts) {
            if (pipelineContext.isOutputPipeline()) {
                total += pipelineContext.getOutputDataSize();
            }
        }
        return total;
    }

    public long getOutputPositions()
    {
        long total = 0;
        for (PipelineContext pipelineContext : pipelineContexts) {
            if (pipelineContext.isOutputPipeline()) {
                total += pipelineContext.getOutputPositions();
            }
        }
        return total;
    }

    public long getWriterInputDataSize()
    {
        // Avoid using stream api due to performance reasons
        long writerInputDataSize = 0;
        for (PipelineContext context : pipelineContexts) {
            writerInputDataSize += context.getWriterInputDataSize();
        }
        return writerInputDataSize;
    }

    public long getPhysicalWrittenDataSize()
    {
        // Avoid using stream api for performance reasons
        long physicalWrittenBytes = 0;
        for (PipelineContext context : pipelineContexts) {
            physicalWrittenBytes += context.getPhysicalWrittenDataSize();
        }
        return physicalWrittenBytes;
    }

    public void setMaxWriterCount(int maxWriterCount)
    {
        checkArgument(maxWriterCount > 0, "maxWriterCount must be > 0");

        int oldMaxWriterCount = this.maxWriterCount.getAndSet(maxWriterCount);
        checkArgument(oldMaxWriterCount == -1 || oldMaxWriterCount == maxWriterCount, "maxWriterCount already set to %s", oldMaxWriterCount);
    }

    public OptionalInt getMaxWriterCount()
    {
        int value = maxWriterCount.get();
        return value == -1 ? OptionalInt.empty() : OptionalInt.of(value);
    }

    public Duration getFullGcTime()
    {
        long startFullGcTimeNanos = this.startFullGcTimeNanos.get();
        if (startFullGcTimeNanos < 0) {
            return succinctDuration(0, MILLISECONDS);
        }

        long endFullGcTimeNanos = this.endFullGcTimeNanos.get();
        if (endFullGcTimeNanos < 0) {
            endFullGcTimeNanos = gcMonitor.getMajorGcTime().roundTo(NANOSECONDS);
        }
        return new Duration(max(0, endFullGcTimeNanos - startFullGcTimeNanos), NANOSECONDS);
    }

    public int getFullGcCount()
    {
        long startFullGcCount = this.startFullGcCount.get();
        if (startFullGcCount < 0) {
            return 0;
        }

        long endFullGcCount = this.endFullGcCount.get();
        if (endFullGcCount <= 0) {
            endFullGcCount = gcMonitor.getMajorGcCount();
        }
        return toIntExact(max(0, endFullGcCount - startFullGcCount));
    }

    public void updateDomains(Map<DynamicFilterId, Domain> dynamicFilterDomains)
    {
        dynamicFiltersCollector.updateDomains(dynamicFilterDomains);
    }

    /**
     * Records that the task stopped reading the remote source before it received all its locations,
     * so that the coordinator can tell the source tasks to destroy the output buffers this task will never read.
     */
    public void remoteSourceAbandoned(PlanNodeId remoteSourceId)
    {
        if (abandonedRemoteSources.add(requireNonNull(remoteSourceId, "remoteSourceId is null"))) {
            notifyStatusChanged.run();
        }
    }

    public Set<PlanNodeId> getAbandonedRemoteSources()
    {
        return ImmutableSet.copyOf(abandonedRemoteSources);
    }

    public long getDynamicFiltersVersion()
    {
        return dynamicFiltersCollector.getDynamicFiltersVersion();
    }

    public VersionedDynamicFilterDomains acknowledgeAndGetNewDynamicFilterDomains(long callersCurrentVersion)
    {
        return dynamicFiltersCollector.acknowledgeAndGetNewDomains(callersCurrentVersion);
    }

    public VersionedDynamicFilterDomains getCurrentDynamicFilterDomains()
    {
        return dynamicFiltersCollector.getCurrentDynamicFilterDomains();
    }

    public long getRuntimeConstraintContributionsSequence()
    {
        return runtimeConstraintManager.getContributionSequence();
    }

    public long getRuntimeConstraintUpdateAcknowledgement()
    {
        return runtimeConstraintManager.getUpdateAcknowledgement();
    }

    public RuntimeConstraintContributionBatch acknowledgeAndGetRuntimeConstraintContributions(long acknowledgedSequence)
    {
        return runtimeConstraintManager.acknowledgeContributionsAndGetBatch(acknowledgedSequence);
    }

    public void acknowledgeRuntimeConstraintContributions(long acknowledgedSequence)
    {
        runtimeConstraintManager.acknowledgeContributions(acknowledgedSequence);
    }

    public void addRuntimeConstraintUpdates(RuntimeConstraintUpdateBatch updates)
    {
        runtimeConstraintManager.applyUpdates(updates);
    }

    public TaskRuntimeConstraintManager getRuntimeConstraintManager()
    {
        return runtimeConstraintManager;
    }

    public void addRuntimeConstraintWiringRequests(List<RuntimeConstraintRequest> requests)
    {
        runtimeConstraintManager.addRuntimeConstraintWiringRequests(requests);
    }

    public TaskStats getTaskStats()
    {
        // check for end state to avoid callback ordering problems
        updateStatsIfDone(taskStateMachine.getState());

        List<PipelineStats> pipelineStats = ImmutableList.copyOf(transform(pipelineContexts, PipelineContext::getPipelineStats));

        long lastExecutionEndTime = 0;

        int totalDrivers = 0;
        int queuedDrivers = 0;
        int queuedPartitionedDrivers = 0;
        long queuedPartitionedSplitsWeight = 0;
        int runningDrivers = 0;
        int runningPartitionedDrivers = 0;
        long runningPartitionedSplitsWeight = 0;
        int blockedDrivers = 0;
        int completedDrivers = 0;

        long spilledDataSize = 0;

        long totalScheduledTime = 0;
        long totalCpuTime = 0;
        long totalBlockedTime = 0;

        long physicalInputDataSize = 0;
        long physicalInputPositions = 0;
        long physicalInputReadTime = 0;

        long internalNetworkInputDataSize = 0;
        long internalNetworkInputPositions = 0;

        long processedInputDataSize = 0;
        long processedInputPositions = 0;

        long inputBlockedTime = 0;

        long outputDataSize = 0;
        long outputPositions = 0;

        long outputBlockedTime = 0;

        long physicalWrittenDataSize = 0;

        boolean hasRunningPipelines = false;
        boolean runningPipelinesFullyBlocked = true;
        ImmutableSet.Builder<BlockedReason> blockedReasons = ImmutableSet.builder();

        for (PipelineStats pipeline : pipelineStats) {
            if (pipeline.getLastEndTime() != null) {
                lastExecutionEndTime = max(pipeline.getLastEndTime().toEpochMilli(), lastExecutionEndTime);
            }
            if (pipeline.getRunningDrivers() > 0 || pipeline.getRunningPartitionedDrivers() > 0 || pipeline.getBlockedDrivers() > 0) {
                // pipeline is running
                hasRunningPipelines = true;
                runningPipelinesFullyBlocked &= pipeline.isFullyBlocked();
                blockedReasons.addAll(pipeline.getBlockedReasons());
            }

            totalDrivers += pipeline.getTotalDrivers();
            queuedDrivers += pipeline.getQueuedDrivers();
            queuedPartitionedDrivers += pipeline.getQueuedPartitionedDrivers();
            queuedPartitionedSplitsWeight += pipeline.getQueuedPartitionedSplitsWeight();
            runningDrivers += pipeline.getRunningDrivers();
            runningPartitionedDrivers += pipeline.getRunningPartitionedDrivers();
            runningPartitionedSplitsWeight += pipeline.getRunningPartitionedSplitsWeight();
            blockedDrivers += pipeline.getBlockedDrivers();
            completedDrivers += pipeline.getCompletedDrivers();

            spilledDataSize += pipeline.getSpilledDataSize().toBytes();

            totalScheduledTime += pipeline.getTotalScheduledTime().roundTo(NANOSECONDS);
            totalCpuTime += pipeline.getTotalCpuTime().roundTo(NANOSECONDS);
            totalBlockedTime += pipeline.getTotalBlockedTime().roundTo(NANOSECONDS);

            if (pipeline.isInputPipeline()) {
                physicalInputDataSize += pipeline.getPhysicalInputDataSize().toBytes();
                physicalInputPositions += pipeline.getPhysicalInputPositions();
                physicalInputReadTime += pipeline.getPhysicalInputReadTime().roundTo(NANOSECONDS);

                internalNetworkInputDataSize += pipeline.getInternalNetworkInputDataSize().toBytes();
                internalNetworkInputPositions += pipeline.getInternalNetworkInputPositions();

                processedInputDataSize += pipeline.getProcessedInputDataSize().toBytes();
                processedInputPositions += pipeline.getProcessedInputPositions();

                inputBlockedTime += pipeline.getInputBlockedTime().roundTo(NANOSECONDS);
            }

            if (pipeline.isOutputPipeline()) {
                outputDataSize += pipeline.getOutputDataSize().toBytes();
                outputPositions += pipeline.getOutputPositions();

                outputBlockedTime += pipeline.getOutputBlockedTime().roundTo(NANOSECONDS);
            }

            physicalWrittenDataSize += pipeline.getPhysicalWrittenDataSize().toBytes();
        }

        long startNanos = this.startNanos.get();
        if (startNanos == 0) {
            startNanos = System.nanoTime();
        }
        Duration queuedTime = new Duration(startNanos - createNanos, NANOSECONDS);

        long endNanos = this.endNanos.get();
        Duration elapsedTime;
        if (endNanos >= startNanos) {
            elapsedTime = new Duration(endNanos - createNanos, NANOSECONDS);
        }
        else {
            elapsedTime = new Duration(System.nanoTime() - createNanos, NANOSECONDS);
        }

        int fullGcCount = getFullGcCount();
        Duration fullGcTime = getFullGcTime();

        long userMemory = taskMemoryContext.getUserMemory();

        synchronized (cumulativeMemoryLock) {
            long currentTimeNanos = System.nanoTime();

            if (lastTaskStatCallNanos != 0) {
                double sinceLastPeriodMillis = (currentTimeNanos - lastTaskStatCallNanos) / 1_000_000.0;
                long averageUserMemoryForLastPeriod = (userMemory + lastUserMemoryReservation) / 2;
                cumulativeUserMemory.addAndGet(averageUserMemoryForLastPeriod * sinceLastPeriodMillis);
            }

            lastTaskStatCallNanos = currentTimeNanos;
            lastUserMemoryReservation = userMemory;
        }

        boolean fullyBlocked = hasRunningPipelines && runningPipelinesFullyBlocked;

        return new TaskStats(
                taskStateMachine.getCreatedTime(),
                executionStartTime.get(),
                lastExecutionStartTime.get(),
                terminatingStartTime.get(),
                lastExecutionEndTime == 0 ? null : Instant.ofEpochMilli(lastExecutionEndTime),
                taskStateMachine.getEndTime(),
                elapsedTime.convertToMostSuccinctTimeUnit(),
                queuedTime.convertToMostSuccinctTimeUnit(),
                totalDrivers,
                queuedDrivers,
                queuedPartitionedDrivers,
                queuedPartitionedSplitsWeight,
                runningDrivers,
                runningPartitionedDrivers,
                runningPartitionedSplitsWeight,
                blockedDrivers,
                completedDrivers,
                cumulativeUserMemory.get(),
                succinctBytes(userMemory),
                getPeakMemoryReservation().succinct(),
                succinctBytes(taskMemoryContext.getRevocableMemory()),
                succinctBytes(spilledDataSize),
                new Duration(totalScheduledTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                new Duration(totalCpuTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                new Duration(totalBlockedTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                fullyBlocked && (runningDrivers > 0 || runningPartitionedDrivers > 0),
                blockedReasons.build(),
                succinctBytes(physicalInputDataSize),
                physicalInputPositions,
                new Duration(physicalInputReadTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                succinctBytes(internalNetworkInputDataSize),
                internalNetworkInputPositions,
                succinctBytes(processedInputDataSize),
                processedInputPositions,
                new Duration(inputBlockedTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                succinctBytes(outputDataSize),
                outputPositions,
                new Duration(outputBlockedTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                succinctBytes(getWriterInputDataSize()),
                succinctBytes(physicalWrittenDataSize),
                getMaxWriterCount(),
                fullGcCount,
                fullGcTime,
                pipelineStats);
    }

    public <C, R> R accept(QueryContextVisitor<C, R> visitor, C context)
    {
        return visitor.visitTaskContext(this, context);
    }

    public <C, R> List<R> acceptChildren(QueryContextVisitor<C, R> visitor, C context)
    {
        return pipelineContexts.stream()
                .map(pipelineContext -> pipelineContext.accept(visitor, context))
                .collect(toList());
    }

    @VisibleForTesting
    public synchronized MemoryTrackingContext getTaskMemoryContext()
    {
        return taskMemoryContext;
    }

    @VisibleForTesting
    public QueryContext getQueryContext()
    {
        return queryContext;
    }

    public DataSize getQueryMemoryReservation()
    {
        return DataSize.ofBytes(queryContext.getUserMemoryReservation());
    }

    public LocalDynamicFiltersCollector getLocalDynamicFiltersCollector()
    {
        return localDynamicFiltersCollector;
    }

    public void addDynamicFilter(Map<DynamicFilterId, Domain> dynamicFilterDomains)
    {
        localDynamicFiltersCollector.collectDynamicFilterDomains(dynamicFilterDomains);
    }

    public void sourceTaskFailed(TaskId taskId, Throwable failure)
    {
        taskStateMachine.sourceTaskFailed(taskId, failure);
    }
}
