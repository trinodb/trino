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
import io.trino.execution.JoinKeySalting;
import io.trino.execution.TaskId;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.v2.memory.V2TaskMemory;
import io.trino.memory.QueryContext;
import io.trino.memory.QueryContextVisitor;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.MemoryTrackingContext;
import io.trino.operator.output.HotKeyTracker;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.predicate.Domain;
import io.trino.sql.planner.LocalDynamicFiltersCollector;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintContributionBatch;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintUpdateBatch;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport;
import jakarta.annotation.Nullable;

import java.time.Instant;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.Iterables.transform;
import static io.airlift.units.DataSize.succinctBytes;
import static io.airlift.units.Duration.succinctDuration;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static io.trino.execution.DynamicFiltersCollector.MAX_TASK_DOMAINS_SERIALIZED_SIZE;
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
    private final DriverYieldScanner yieldScanner;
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
    @Nullable
    private volatile V2TaskMemory v2TaskMemory;
    private final DynamicFiltersCollector dynamicFiltersCollector;
    private final Runnable notifyStatusChanged;
    private final HotKeyTracker hotKeyTracker;
    private final Set<PlanNodeId> abandonedRemoteSources = ConcurrentHashMap.newKeySet();
    private volatile boolean noMorePartitionedSplits;
    private final AtomicBoolean outputBufferFull = new AtomicBoolean();
    private final Map<PlanNodeId, JoinKeySalting> joinKeySalting = new ConcurrentHashMap<>();

    // The collector is shared for dynamic filters collected from coordinator
    // as well as from local build-side of replicated joins. It is also shared
    // with multiple table scans (e.g. co-located joins).
    private final LocalDynamicFiltersCollector localDynamicFiltersCollector;
    private final Object runtimeConstraintManagerLock = new Object();
    // created when the task first exchanges a runtime constraint, so a task without one holds no manager
    private volatile TaskRuntimeConstraintManager runtimeConstraintManager;

    public static TaskContext createTaskContext(
            QueryContext queryContext,
            TaskStateMachine taskStateMachine,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            GcMonitor gcMonitor,
            Executor notificationExecutor,
            DriverYieldScanner yieldScanner,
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
                yieldScanner,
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
            DriverYieldScanner yieldScanner,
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
        this.yieldScanner = requireNonNull(yieldScanner, "yieldScanner is null");
        this.timeoutExecutor = requireNonNull(timeoutExecutor, "timeoutExecutor is null");
        this.session = session;
        this.taskMemoryContext = requireNonNull(taskMemoryContext, "taskMemoryContext is null");
        this.dynamicFiltersCollector = new DynamicFiltersCollector(notifyStatusChanged, MAX_TASK_DOMAINS_SERIALIZED_SIZE.toBytes());
        this.notifyStatusChanged = requireNonNull(notifyStatusChanged, "notifyStatusChanged is null");
        this.hotKeyTracker = new HotKeyTracker(notifyStatusChanged);
        this.localDynamicFiltersCollector = new LocalDynamicFiltersCollector(session);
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
                yieldScanner,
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
            getRuntimeConstraintManagerIfCreated().ifPresent(TaskRuntimeConstraintManager::taskFinished);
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

            for (PipelineContext pipelineContext : pipelineContexts) {
                pipelineContext.freezePipelineOperatorSuppliers();
            }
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
        return DataSize.ofBytes(getUserMemoryBytes());
    }

    public DataSize getPeakMemoryReservation()
    {
        long userMemory = getUserMemoryBytes();
        V2TaskMemory v2Memory = v2TaskMemory;
        if (v2Memory != null) {
            userMemory = max(userMemory, v2Memory.peakReservedBytes());
        }
        long currentPeakUserMemoryReservation = this.currentPeakUserMemoryReservation.get();
        if (userMemory > currentPeakUserMemoryReservation) {
            currentPeakUserMemoryReservation = this.currentPeakUserMemoryReservation.accumulateAndGet(userMemory, Math::max);
        }
        return DataSize.ofBytes(currentPeakUserMemoryReservation);
    }

    private long getUserMemoryBytes()
    {
        V2TaskMemory v2Memory = v2TaskMemory;
        return (v2Memory != null ? v2Memory.reservedBytes() : 0) + taskMemoryContext.getUserMemory();
    }

    public void attachV2TaskMemory(V2TaskMemory v2TaskMemory)
    {
        this.v2TaskMemory = requireNonNull(v2TaskMemory, "v2TaskMemory is null");
    }

    @Nullable
    public V2TaskMemory getV2TaskMemory()
    {
        return v2TaskMemory;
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
        V2TaskMemory v2Memory = v2TaskMemory;
        return v2Memory != null ? v2Memory.sharedAggregatedAdapter() : taskMemoryContext.aggregateUserMemoryContext();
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
        // A terminating task may have read only part of its input, and with task retries the coordinator keeps the first domain it gets
        if (isTerminatingOrDone()) {
            return;
        }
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

    /**
     * Records that every partitioned source of the task has received all its splits,
     * so the coordinator has no more splits to send when a split queue drains.
     */
    public void noMorePartitionedSplits()
    {
        noMorePartitionedSplits = true;
    }

    /**
     * Reports that a partitioned pipeline started its last queued split, so that the coordinator
     * learns the task has room for more splits without waiting for its next status poll.
     */
    public void partitionedSplitQueueDrained()
    {
        if (!noMorePartitionedSplits) {
            notifyStatusChanged.run();
        }
    }

    /**
     * Records that the task waits for room in its full output buffer for the first time, so that a coordinator
     * that starts the readers of a stage only once its output buffer fills learns of it from the task status.
     * Only the first fill matters, since the readers stay started.
     */
    public void outputBufferFull()
    {
        if (outputBufferFull.compareAndSet(false, true)) {
            notifyStatusChanged.run();
        }
    }

    public Set<PlanNodeId> getAbandonedRemoteSources()
    {
        return ImmutableSet.copyOf(abandonedRemoteSources);
    }

    /**
     * The hot keys of the task's output, shared by its partition functions.
     */
    public HotKeyTracker getHotKeyTracker()
    {
        return hotKeyTracker;
    }

    /**
     * Makes the salting of a join reachable for requests to this task.
     */
    public void registerJoinKeySalting(PlanNodeId joinId, JoinKeySalting salting)
    {
        checkState(joinKeySalting.putIfAbsent(joinId, salting) == null, "Salting of join %s is already registered", joinId);
    }

    /**
     * The salting of a join, or empty if its probe rows cannot be salted.
     */
    public Optional<JoinKeySalting> getJoinKeySalting(PlanNodeId joinId)
    {
        return Optional.ofNullable(joinKeySalting.get(joinId));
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

    /// Returns the task's runtime constraint manager, creating it on first use.
    public TaskRuntimeConstraintManager getRuntimeConstraintManager()
    {
        TaskRuntimeConstraintManager manager = runtimeConstraintManager;
        if (manager != null) {
            return manager;
        }
        synchronized (runtimeConstraintManagerLock) {
            if (runtimeConstraintManager == null) {
                runtimeConstraintManager = new TaskRuntimeConstraintManager(
                        taskStateMachine.getTaskId(),
                        getRuntimeConstraintGeneration(),
                        taskMemoryContext.aggregateUserMemoryContext().newLocalMemoryContext(TaskRuntimeConstraintManager.class.getSimpleName()),
                        notifyStatusChanged);
                // the state listener may have run before the manager existed
                if (taskStateMachine.getState().isDone()) {
                    runtimeConstraintManager.taskFinished();
                }
            }
            return runtimeConstraintManager;
        }
    }

    public Optional<TaskRuntimeConstraintManager> getRuntimeConstraintManagerIfCreated()
    {
        return Optional.ofNullable(runtimeConstraintManager);
    }

    public long getRuntimeConstraintContributionsSequence()
    {
        return getRuntimeConstraintManagerIfCreated().map(TaskRuntimeConstraintManager::getContributionSequence).orElse(0L);
    }

    public long getRuntimeConstraintUpdateAcknowledgement()
    {
        return getRuntimeConstraintManagerIfCreated().map(TaskRuntimeConstraintManager::getUpdateAcknowledgement).orElse(0L);
    }

    public RuntimeConstraintContributionBatch acknowledgeAndGetRuntimeConstraintContributions(long acknowledgedSequence)
    {
        return getRuntimeConstraintManagerIfCreated()
                .map(manager -> manager.acknowledgeContributionsAndGetBatch(acknowledgedSequence))
                .orElseGet(() -> RuntimeConstraintContributionBatch.empty(getRuntimeConstraintGeneration()));
    }

    public void acknowledgeRuntimeConstraintContributions(long acknowledgedSequence)
    {
        // contribution sequences start at 1, so the acknowledgement of a task update that fetched nothing releases nothing
        if (acknowledgedSequence == 0) {
            return;
        }
        getRuntimeConstraintManagerIfCreated().ifPresent(manager -> manager.acknowledgeContributions(acknowledgedSequence));
    }

    public void addRuntimeConstraintWiringRequests(List<RuntimeConstraintRequest> requests)
    {
        if (!requests.isEmpty()) {
            getRuntimeConstraintManager().addWiringRequests(requests);
        }
    }

    public RuntimeConstraintWiringReport getRuntimeConstraintWiringReport()
    {
        return getRuntimeConstraintManagerIfCreated()
                .map(TaskRuntimeConstraintManager::getWiringReport)
                .orElse(RuntimeConstraintWiringReport.EMPTY);
    }

    public void addRuntimeConstraintUpdates(RuntimeConstraintUpdateBatch updates, RuntimeConstraintPayloadLoader payloadLoader)
    {
        getRuntimeConstraintManager().applyUpdates(updates, payloadLoader);
    }

    private long getRuntimeConstraintGeneration()
    {
        // a retried query starts its tasks over in a new attempt, whose constraints must not mix with the previous attempt's
        return getRetryPolicy(session) == RetryPolicy.QUERY ? taskStateMachine.getTaskId().attemptId() : 0;
    }

    public TaskStats getTaskStats()
    {
        // check for end state to avoid callback ordering problems
        updateStatsIfDone(taskStateMachine.getState());

        List<PipelineStats> pipelineStats = ImmutableList.copyOf(transform(pipelineContexts, PipelineContext::getPipelineStats));

        TaskStatsAccumulator accumulator = new TaskStatsAccumulator();

        for (PipelineStats pipeline : pipelineStats) {
            if (pipeline.getLastEndTime() != null) {
                accumulator.lastExecutionEndTime = max(pipeline.getLastEndTime().toEpochMilli(), accumulator.lastExecutionEndTime);
            }
            if (pipeline.getRunningDrivers() > 0 || pipeline.getRunningPartitionedDrivers() > 0 || pipeline.getBlockedDrivers() > 0) {
                // pipeline is running
                accumulator.hasRunningPipelines = true;
                accumulator.runningPipelinesFullyBlocked &= pipeline.isFullyBlocked();
                accumulator.addBlockedReasons(pipeline.getBlockedReasons());
            }

            accumulator.totalDrivers += pipeline.getTotalDrivers();
            accumulator.queuedDrivers += pipeline.getQueuedDrivers();
            accumulator.queuedPartitionedDrivers += pipeline.getQueuedPartitionedDrivers();
            accumulator.queuedPartitionedSplitsWeight += pipeline.getQueuedPartitionedSplitsWeight();
            accumulator.runningDrivers += pipeline.getRunningDrivers();
            accumulator.runningPartitionedDrivers += pipeline.getRunningPartitionedDrivers();
            accumulator.runningPartitionedSplitsWeight += pipeline.getRunningPartitionedSplitsWeight();
            accumulator.blockedDrivers += pipeline.getBlockedDrivers();
            accumulator.completedDrivers += pipeline.getCompletedDrivers();

            accumulator.spilledDataSize += pipeline.getSpilledDataSize().toBytes();

            accumulator.totalScheduledTime += pipeline.getTotalScheduledTime().roundTo(NANOSECONDS);
            accumulator.totalCpuTime += pipeline.getTotalCpuTime().roundTo(NANOSECONDS);
            accumulator.totalBlockedTime += pipeline.getTotalBlockedTime().roundTo(NANOSECONDS);

            if (pipeline.isInputPipeline()) {
                accumulator.physicalInputDataSize += pipeline.getPhysicalInputDataSize().toBytes();
                accumulator.physicalInputPositions += pipeline.getPhysicalInputPositions();
                accumulator.physicalInputReadTime += pipeline.getPhysicalInputReadTime().roundTo(NANOSECONDS);

                accumulator.internalNetworkInputDataSize += pipeline.getInternalNetworkInputDataSize().toBytes();
                accumulator.internalNetworkInputPositions += pipeline.getInternalNetworkInputPositions();

                accumulator.processedInputDataSize += pipeline.getProcessedInputDataSize().toBytes();
                accumulator.processedInputPositions += pipeline.getProcessedInputPositions();

                accumulator.inputBlockedTime += pipeline.getInputBlockedTime().roundTo(NANOSECONDS);
            }

            if (pipeline.isOutputPipeline()) {
                accumulator.outputDataSize += pipeline.getOutputDataSize().toBytes();
                accumulator.outputPositions += pipeline.getOutputPositions();

                accumulator.outputBlockedTime += pipeline.getOutputBlockedTime().roundTo(NANOSECONDS);
            }

            accumulator.physicalWrittenDataSize += pipeline.getPhysicalWrittenDataSize().toBytes();
        }
        accumulator.writerInputDataSize = getWriterInputDataSize();

        return createTaskStats(accumulator, pipelineStats);
    }

    public TaskStats getSummarizedTaskStats()
    {
        // check for end state to avoid callback ordering problems
        updateStatsIfDone(taskStateMachine.getState());

        TaskStatsAccumulator accumulator = new TaskStatsAccumulator();
        for (PipelineContext pipelineContext : pipelineContexts) {
            pipelineContext.accumulateSummarizedStats(accumulator);
        }

        return createTaskStats(accumulator, ImmutableList.of());
    }

    private TaskStats createTaskStats(TaskStatsAccumulator accumulator, List<PipelineStats> pipelineStats)
    {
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

        long userMemory = getUserMemoryBytes();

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

        boolean fullyBlocked = accumulator.hasRunningPipelines && accumulator.runningPipelinesFullyBlocked;

        return new TaskStats(
                taskStateMachine.getCreatedTime(),
                executionStartTime.get(),
                lastExecutionStartTime.get(),
                terminatingStartTime.get(),
                accumulator.lastExecutionEndTime == 0 ? null : Instant.ofEpochMilli(accumulator.lastExecutionEndTime),
                taskStateMachine.getEndTime(),
                elapsedTime.convertToMostSuccinctTimeUnit(),
                queuedTime.convertToMostSuccinctTimeUnit(),
                accumulator.totalDrivers,
                accumulator.queuedDrivers,
                accumulator.queuedPartitionedDrivers,
                accumulator.queuedPartitionedSplitsWeight,
                accumulator.runningDrivers,
                accumulator.runningPartitionedDrivers,
                accumulator.runningPartitionedSplitsWeight,
                accumulator.blockedDrivers,
                accumulator.completedDrivers,
                cumulativeUserMemory.get(),
                succinctBytes(userMemory),
                getPeakMemoryReservation().succinct(),
                succinctBytes(taskMemoryContext.getRevocableMemory()),
                succinctBytes(accumulator.spilledDataSize),
                new Duration(accumulator.totalScheduledTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                new Duration(accumulator.totalCpuTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                new Duration(accumulator.totalBlockedTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                fullyBlocked && (accumulator.runningDrivers > 0 || accumulator.runningPartitionedDrivers > 0),
                accumulator.buildBlockedReasons(),
                succinctBytes(accumulator.physicalInputDataSize),
                accumulator.physicalInputPositions,
                new Duration(accumulator.physicalInputReadTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                succinctBytes(accumulator.internalNetworkInputDataSize),
                accumulator.internalNetworkInputPositions,
                succinctBytes(accumulator.processedInputDataSize),
                accumulator.processedInputPositions,
                new Duration(accumulator.inputBlockedTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                succinctBytes(accumulator.outputDataSize),
                accumulator.outputPositions,
                new Duration(accumulator.outputBlockedTime, NANOSECONDS).convertToMostSuccinctTimeUnit(),
                succinctBytes(accumulator.writerInputDataSize),
                succinctBytes(accumulator.physicalWrittenDataSize),
                getMaxWriterCount(),
                fullGcCount,
                fullGcTime,
                pipelineStats);
    }

    static final class TaskStatsAccumulator
    {
        long lastExecutionEndTime;

        int totalDrivers;
        int queuedDrivers;
        int queuedPartitionedDrivers;
        long queuedPartitionedSplitsWeight;
        int runningDrivers;
        int runningPartitionedDrivers;
        long runningPartitionedSplitsWeight;
        int blockedDrivers;
        int completedDrivers;

        long spilledDataSize;

        long totalScheduledTime;
        long totalCpuTime;
        long totalBlockedTime;

        long physicalInputDataSize;
        long physicalInputPositions;
        long physicalInputReadTime;

        long internalNetworkInputDataSize;
        long internalNetworkInputPositions;

        long processedInputDataSize;
        long processedInputPositions;

        long inputBlockedTime;

        long outputDataSize;
        long outputPositions;

        long outputBlockedTime;

        long writerInputDataSize;
        long physicalWrittenDataSize;

        boolean hasRunningPipelines;
        boolean runningPipelinesFullyBlocked = true;
        @Nullable
        private EnumSet<BlockedReason> blockedReasons;

        void addBlockedReason(BlockedReason reason)
        {
            if (blockedReasons == null) {
                blockedReasons = EnumSet.noneOf(BlockedReason.class);
            }
            blockedReasons.add(reason);
        }

        void addBlockedReasons(Set<BlockedReason> reasons)
        {
            if (reasons.isEmpty()) {
                return;
            }
            if (blockedReasons == null) {
                blockedReasons = EnumSet.noneOf(BlockedReason.class);
            }
            blockedReasons.addAll(reasons);
        }

        Set<BlockedReason> buildBlockedReasons()
        {
            if (blockedReasons == null) {
                return ImmutableSet.of();
            }
            return ImmutableSet.copyOf(blockedReasons);
        }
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
