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
package io.trino.execution;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.trino.Session;
import io.trino.connector.CatalogHandle;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.DynamicFiltersCollector.VersionedDynamicFilterDomains;
import io.trino.execution.StateMachine.StateChangeListener;
import io.trino.execution.buffer.BufferResult;
import io.trino.execution.buffer.BufferState;
import io.trino.execution.buffer.LazyOutputBuffer;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.v2.V2LocalExecutionPlanner.Prepared;
import io.trino.execution.v2.memory.V2TaskMemory;
import io.trino.memory.QueryContext;
import io.trino.operator.PipelineContext;
import io.trino.operator.PipelineStatus;
import io.trino.operator.TaskContext;
import io.trino.operator.TaskStats;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.predicate.Domain;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport;
import io.trino.tracing.TrinoAttributes;
import jakarta.annotation.Nullable;

import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.units.DataSize.succinctBytes;
import static io.airlift.units.Duration.succinctDuration;
import static io.trino.execution.DynamicFiltersCollector.INITIAL_DYNAMIC_FILTERS_VERSION;
import static io.trino.execution.DynamicFiltersCollector.INITIAL_DYNAMIC_FILTER_DOMAINS;
import static io.trino.execution.TaskState.ABORTING;
import static io.trino.execution.TaskState.CANCELING;
import static io.trino.execution.TaskState.FAILED;
import static io.trino.execution.TaskState.FAILING;
import static io.trino.execution.TaskState.FLUSHING;
import static io.trino.execution.TaskState.RUNNING;
import static io.trino.util.Failures.toFailures;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * A task of the V2 control plane. Only the control plane creates and removes it, so a status,
 * info or results lookup of an unknown task never creates one. It runs on V2 only, and publishes
 * its end only once its final info, statistics and dynamic filters are frozen, so whoever sees a
 * done task sees its final state.
 */
@ThreadSafe
public final class V2WorkerTask
{
    private static final Logger log = Logger.get(V2WorkerTask.class);

    /**
     * Called on the task notification executor. A listener reads the task again on each call.
     */
    public interface Listener
    {
        void statusChanged();

        void partitionedSplitFinished(long splitWeight);
    }

    private final TaskId taskId;
    private final long taskInstanceId;
    private final URI location;
    private final String nodeId;
    private final QueryContext queryContext;
    private final Tracer tracer;
    private final SqlTaskExecutionFactory executionFactory;
    private final Listener listener;
    private final Consumer<V2WorkerTask> onDone;
    private final TaskStateMachine taskStateMachine;
    private final LazyOutputBuffer outputBuffer;
    private final AtomicLong statusVersion = new AtomicLong(TaskStatus.STARTING_VERSION);
    private final AtomicReference<Instant> lastHeartbeat = new AtomicReference<>(Instant.now());
    private final AtomicReference<Span> taskSpan = new AtomicReference<>(Span.getInvalid());

    @GuardedBy("this")
    private Optional<String> traceToken = Optional.empty();
    private final Set<CatalogHandle> catalogs;
    @GuardedBy("this")
    private boolean started;
    // set once by start, unless the task terminated first, and cleared once the task is frozen
    private volatile V2TaskExecution execution;
    // a status read of a task that is not frozen holds this, so no reader gets the version of the final status
    private final Object statusLock = new Object();
    // set once, under the status lock
    private volatile Frozen frozen;
    private final Object outputBufferCleanupLock = new Object();
    @GuardedBy("outputBufferCleanupLock")
    private boolean outputBufferCleanedUp;

    public static V2WorkerTask create(
            TaskId taskId,
            URI location,
            String nodeId,
            QueryContext queryContext,
            Tracer tracer,
            SqlTaskExecutionFactory executionFactory,
            ExecutorService notificationExecutor,
            DataSize maxBufferSize,
            DataSize maxBroadcastBufferSize,
            ExchangeManagerRegistry exchangeManagerRegistry,
            Set<CatalogHandle> catalogs,
            Listener listener,
            Consumer<V2WorkerTask> onDone)
    {
        V2WorkerTask task = new V2WorkerTask(taskId, location, nodeId, queryContext, tracer, executionFactory, notificationExecutor, maxBufferSize, maxBroadcastBufferSize, exchangeManagerRegistry, catalogs, listener, onDone);
        task.taskStateMachine.addStateChangeListener(task::stateChanged);
        return task;
    }

    private V2WorkerTask(
            TaskId taskId,
            URI location,
            String nodeId,
            QueryContext queryContext,
            Tracer tracer,
            SqlTaskExecutionFactory executionFactory,
            ExecutorService notificationExecutor,
            DataSize maxBufferSize,
            DataSize maxBroadcastBufferSize,
            ExchangeManagerRegistry exchangeManagerRegistry,
            Set<CatalogHandle> catalogs,
            Listener listener,
            Consumer<V2WorkerTask> onDone)
    {
        this.taskId = requireNonNull(taskId, "taskId is null");
        this.catalogs = ImmutableSet.copyOf(requireNonNull(catalogs, "catalogs is null"));
        this.taskInstanceId = ThreadLocalRandom.current().nextLong();
        this.location = requireNonNull(location, "location is null");
        this.nodeId = requireNonNull(nodeId, "nodeId is null");
        this.queryContext = requireNonNull(queryContext, "queryContext is null");
        this.tracer = requireNonNull(tracer, "tracer is null");
        this.executionFactory = requireNonNull(executionFactory, "executionFactory is null");
        this.listener = requireNonNull(listener, "listener is null");
        this.onDone = requireNonNull(onDone, "onDone is null");
        this.taskStateMachine = new TaskStateMachine(taskId, notificationExecutor);
        this.outputBuffer = new LazyOutputBuffer(
                taskId,
                taskInstanceId,
                notificationExecutor,
                maxBufferSize,
                maxBroadcastBufferSize,
                // the task context that holds the memory context exists only once the task is bound
                Lazy.from(() -> queryContext.getTaskContextByTaskId(taskId).aggregateUserMemoryContext().newLocalMemoryContext(LazyOutputBuffer.class.getSimpleName())),
                this::notifyStatusChanged,
                exchangeManagerRegistry,
                Optional.empty(),
                _ -> {
                    throw new UnsupportedOperationException("These tasks do not write checkpoints");
                });
    }

    /**
     * Binds the prepared fragment and starts the task. A task that fails to bind reports the failure in its status.
     */
    public void start(
            Session session,
            Span stageSpan,
            Prepared prepared,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            List<SplitAssignment> splitAssignments,
            OutputBuffers outputBuffers,
            Map<DynamicFilterId, Domain> dynamicFilterDomains,
            Runnable onPlan)
    {
        // the drivers write to the real buffer, which must exist before any of them is created
        outputBuffer.setOutputBuffers(outputBuffers);
        synchronized (this) {
            checkState(!started, "Task %s already started", taskId);
            started = true;
            traceToken = session.getTraceToken();
            if (taskStateMachine.getState().isTerminatingOrDone()) {
                return;
            }
            taskSpan.set(tracer.spanBuilder("task")
                    .setParent(Context.current().with(stageSpan))
                    .setAttribute(TrinoAttributes.QUERY_ID, taskId.queryId().toString())
                    .setAttribute(TrinoAttributes.STAGE_ID, taskId.stageId().toString())
                    .setAttribute(TrinoAttributes.TASK_ID, taskId.toString())
                    .startSpan());
            try {
                // the task is not terminating, so the cleanup when it is done comes after this
                onPlan.run();
                // published before it starts, so from then on the execution decides when the termination of the task completes
                execution = executionFactory.createV2(session, taskSpan.get(), queryContext, taskStateMachine, outputBuffer, prepared, tableCredentials, this::notifyStatusChanged, listener::partitionedSplitFinished);
                execution.start();
            }
            catch (RuntimeException e) {
                taskStateMachine.failed(e);
                return;
            }
        }
        update(splitAssignments, Optional.empty(), dynamicFilterDomains);
        notifyStatusChanged();
    }

    public void update(List<SplitAssignment> splitAssignments, Optional<OutputBuffers> outputBuffers, Map<DynamicFilterId, Domain> dynamicFilterDomains)
    {
        outputBuffers.ifPresent(outputBuffer::setOutputBuffers);
        V2TaskExecution current = execution;
        if (current == null) {
            return;
        }
        if (!dynamicFilterDomains.isEmpty()) {
            current.getTaskContext().addDynamicFilter(dynamicFilterDomains);
        }
        if (!splitAssignments.isEmpty()) {
            current.addSplitAssignments(splitAssignments);
        }
    }

    public void cancel()
    {
        // the buffer can finish before its listener checks the task, so a task that did all its work is not canceled
        V2TaskExecution current = execution;
        if (current != null && outputBuffer.getState() == BufferState.FINISHED) {
            current.checkTaskCompletion();
        }
        taskStateMachine.cancel();
    }

    public void abort()
    {
        taskStateMachine.abort();
    }

    public void fail(Throwable cause)
    {
        taskStateMachine.failed(cause);
    }

    public TaskId getTaskId()
    {
        return taskId;
    }

    public TaskState getTaskState()
    {
        return taskStateMachine.getState();
    }

    public Instant getTaskCreatedTime()
    {
        return taskStateMachine.getCreatedTime();
    }

    @Nullable
    public Instant getTaskEndTime()
    {
        return taskStateMachine.getEndTime();
    }

    /**
     * Listener is always notified asynchronously, and may observe the states out of order.
     */
    public void addStateChangeListener(StateChangeListener<TaskState> stateChangeListener)
    {
        taskStateMachine.addStateChangeListener(stateChangeListener);
    }

    public void recordHeartbeat()
    {
        lastHeartbeat.set(Instant.now());
    }

    public Instant lastHeartbeat()
    {
        return lastHeartbeat.get();
    }

    public long getTaskInstanceId()
    {
        return taskInstanceId;
    }

    public synchronized Optional<String> getTraceToken()
    {
        return traceToken;
    }

    public Set<CatalogHandle> getCatalogs()
    {
        return catalogs;
    }

    public QueryContext getQueryContext()
    {
        return queryContext;
    }

    public SqlTaskIoTotals getIoTotals()
    {
        // read the execution first: the freeze publishes its frozen state before it drops the execution
        V2TaskExecution running = execution;
        Frozen current = frozen;
        if (current != null) {
            return current.ioTotals();
        }
        return running == null ? SqlTaskIoTotals.EMPTY : ioTotals(running.getTaskContext());
    }

    public TaskStatus getTaskStatus()
    {
        Frozen current = frozen;
        if (current != null) {
            return current.taskInfo().taskStatus();
        }
        synchronized (statusLock) {
            current = frozen;
            return current != null ? current.taskInfo().taskStatus() : createTaskStatus(execution, false);
        }
    }

    public TaskInfo getTaskInfo()
    {
        return getTaskInfo(false);
    }

    public TaskInfo getTaskInfo(boolean summarize)
    {
        Frozen current = frozen;
        if (current == null) {
            synchronized (statusLock) {
                current = frozen;
                if (current == null) {
                    return createTaskInfo(execution, false, summarize);
                }
            }
        }
        return summarize ? current.taskInfo().summarize() : current.taskInfo();
    }

    public VersionedDynamicFilterDomains acknowledgeAndGetNewDynamicFilterDomains(long callersVersion)
    {
        // read the execution first: the freeze publishes its frozen state before it drops the execution
        V2TaskExecution running = execution;
        Frozen current = frozen;
        if (current != null) {
            return current.dynamicFilterDomains();
        }
        return running == null ? INITIAL_DYNAMIC_FILTER_DOMAINS : running.getTaskContext().acknowledgeAndGetNewDynamicFilterDomains(callersVersion);
    }

    public ListenableFuture<BufferResult> getTaskResults(OutputBufferId bufferId, long startingSequenceId, DataSize maxSize)
    {
        requireNonNull(bufferId, "bufferId is null");
        checkArgument(maxSize.toBytes() > 0, "maxSize must be at least 1 byte");
        return outputBuffer.get(bufferId, startingSequenceId, maxSize);
    }

    public ListenableFuture<BufferResult> readAheadTaskResults(OutputBufferId bufferId, long readerId, long sequenceId, long maxBytes)
    {
        requireNonNull(bufferId, "bufferId is null");
        checkArgument(maxBytes > 0, "maxBytes must be at least 1 byte");
        return outputBuffer.readAhead(bufferId, readerId, sequenceId, maxBytes);
    }

    public void acknowledgeTaskResults(OutputBufferId bufferId, long sequenceId)
    {
        outputBuffer.acknowledge(requireNonNull(bufferId, "bufferId is null"), sequenceId);
    }

    public void destroyTaskResults(OutputBufferId bufferId)
    {
        outputBuffer.destroy(requireNonNull(bufferId, "bufferId is null"));
    }

    private void notifyStatusChanged()
    {
        statusVersion.incrementAndGet();
        listener.statusChanged();
    }

    private void stateChanged(TaskState state)
    {
        taskSpan.get().addEvent("task_state", Attributes.of(TrinoAttributes.EVENT_STATE, state.toString()));
        if (state.isTerminatingOrDone()) {
            // runs ahead of the final info, and ahead of termination when there is no execution
            cleanupOutputBuffer(state);
            if (state.isTerminating()) {
                synchronized (this) {
                    // an execution decides when its termination completes, and none can start once the task terminates
                    if (execution == null) {
                        taskStateMachine.terminationComplete();
                    }
                }
            }
            else if (state.isDone()) {
                freeze();
            }
        }
        if (state != RUNNING) {
            notifyStatusChanged();
        }
        if (state.isDone()) {
            taskSpan.get().end();
        }
    }

    private void cleanupOutputBuffer(TaskState state)
    {
        // Runs buffer code off the task lock. A later state waits for an earlier cleanup, so the final info and
        // the closing of the task memory come after it.
        synchronized (outputBufferCleanupLock) {
            if (outputBufferCleanedUp) {
                return;
            }
            outputBufferCleanedUp = true;
            try {
                switch (state) {
                    // closed buffers tell the readers that everything finished, so the buffers of a failed task are aborted
                    case FAILED, FAILING, ABORTED, ABORTING -> outputBuffer.abort();
                    case FINISHED, CANCELED, CANCELING -> outputBuffer.destroy();
                    case PLANNED, RUNNING, FLUSHING -> throw new IllegalStateException("Invalid state for output buffer destruction: " + state);
                }
            }
            catch (Throwable e) {
                log.warn(e, "Error cleaning up output buffer for task %s", taskId);
            }
        }
    }

    /**
     * Freezes the final state of a done task. Nothing of the task changes after this.
     */
    private void freeze()
    {
        V2TaskExecution done;
        synchronized (this) {
            if (frozen != null) {
                return;
            }
            done = execution;
        }
        if (done != null) {
            V2TaskMemory memory = done.getTaskContext().getV2TaskMemory();
            if (memory != null) {
                try {
                    memory.close();
                }
                catch (Exception e) {
                    log.warn(e, "Error closing V2 task memory for task %s", taskId);
                }
            }
        }
        synchronized (statusLock) {
            if (frozen != null) {
                return;
            }
            VersionedDynamicFilterDomains domains = done == null ? INITIAL_DYNAMIC_FILTER_DOMAINS : done.getTaskContext().getCurrentDynamicFilterDomains();
            // Readers of a task that is not frozen hold the lock, so each read a done state masked with a lower
            // version, and a reader that compares versions takes the final status as the newest
            statusVersion.incrementAndGet();
            frozen = new Frozen(
                    createTaskInfo(done, true, false),
                    done == null ? SqlTaskIoTotals.EMPTY : ioTotals(done.getTaskContext()),
                    domains);
        }
        synchronized (this) {
            // the final info holds all a reader needs, so the plan and the drivers of the task can go
            execution = null;
        }
        try {
            onDone.accept(this);
        }
        catch (RuntimeException e) {
            log.warn(e, "Error running task cleanup callback %s", taskId);
        }
    }

    private TaskStatus createTaskStatus(@Nullable V2TaskExecution running, boolean freezing)
    {
        // read the version first, so no update is lost: every update happens before the version moves
        long version = statusVersion.get();
        TaskState state = taskStateMachine.getState();
        if (state.isDone() && !freezing && frozen == null) {
            // the end of a task is published with its final info, and until then the task reports the state before its end
            state = switch (state) {
                case FINISHED -> FLUSHING;
                case FAILED -> FAILING;
                case CANCELED -> CANCELING;
                case ABORTED -> ABORTING;
                case PLANNED, RUNNING, FLUSHING, CANCELING, ABORTING, FAILING -> throw new IllegalStateException("Unexpected done state: " + state);
            };
        }
        List<ExecutionFailureInfo> failures = ImmutableList.of();
        if (state == FAILED || state == FAILING) {
            failures = toFailures(taskStateMachine.getFailureCauses());
        }

        int queuedPartitionedDrivers = 0;
        long queuedPartitionedSplitsWeight = 0;
        int runningPartitionedDrivers = 0;
        long runningPartitionedSplitsWeight = 0;
        long physicalWrittenBytes = 0;
        DataSize userMemory = DataSize.ofBytes(0);
        DataSize peakUserMemory = DataSize.ofBytes(0);
        DataSize revocableMemory = DataSize.ofBytes(0);
        DataSize outputDataSize = DataSize.ofBytes(0);
        DataSize writerInputDataSize = DataSize.ofBytes(0);
        OptionalInt writerCount = OptionalInt.empty();
        long fullGcCount = 0;
        Duration fullGcTime = succinctDuration(0, MILLISECONDS);
        long dynamicFiltersVersion = INITIAL_DYNAMIC_FILTERS_VERSION;
        Set<PlanNodeId> abandonedRemoteSources = ImmutableSet.of();
        if (running != null) {
            TaskContext taskContext = running.getTaskContext();
            for (PipelineContext pipelineContext : taskContext.getPipelineContexts()) {
                PipelineStatus pipelineStatus = pipelineContext.getPipelineStatus();
                queuedPartitionedDrivers += pipelineStatus.queuedPartitionedDrivers();
                queuedPartitionedSplitsWeight += pipelineStatus.queuedPartitionedSplitsWeight();
                runningPartitionedDrivers += pipelineStatus.runningPartitionedDrivers();
                runningPartitionedSplitsWeight += pipelineStatus.runningPartitionedSplitsWeight();
                physicalWrittenBytes += pipelineContext.getPhysicalWrittenDataSize();
            }
            userMemory = taskContext.getMemoryReservation();
            peakUserMemory = taskContext.getPeakMemoryReservation();
            revocableMemory = taskContext.getRevocableMemoryReservation();
            outputDataSize = DataSize.ofBytes(taskContext.getOutputDataSize());
            writerInputDataSize = succinctBytes(taskContext.getWriterInputDataSize());
            writerCount = taskContext.getMaxWriterCount();
            fullGcCount = taskContext.getFullGcCount();
            fullGcTime = taskContext.getFullGcTime();
            dynamicFiltersVersion = taskContext.getDynamicFiltersVersion();
            abandonedRemoteSources = taskContext.getAbandonedRemoteSources();
        }
        return new TaskStatus(
                taskId,
                taskInstanceId,
                version,
                state,
                location,
                nodeId,
                false,
                failures,
                queuedPartitionedDrivers,
                runningPartitionedDrivers,
                outputBuffer.getStatus(),
                outputDataSize,
                writerInputDataSize,
                succinctBytes(physicalWrittenBytes),
                writerCount,
                userMemory,
                peakUserMemory,
                revocableMemory,
                fullGcCount,
                fullGcTime,
                dynamicFiltersVersion,
                queuedPartitionedSplitsWeight,
                runningPartitionedSplitsWeight,
                // a task of the control plane exchanges no runtime constraints
                0,
                0,
                abandonedRemoteSources,
                // the control plane salts no output keys, so its fragments ask for no report
                Optional.empty(),
                // The control plane rejects adaptive joins, so every output type is known
                Optional.empty());
    }

    private TaskInfo createTaskInfo(@Nullable V2TaskExecution running, boolean freezing, boolean summarize)
    {
        // the status first, so a done state never comes with stale statistics
        TaskStatus status = createTaskStatus(running, freezing);
        // as for other tasks, a running task builds only the scalar statistics, and a done one summarizes its full info
        boolean summarizeRunning = summarize && !status.state().isDone();
        TaskStats stats;
        if (running != null) {
            TaskContext taskContext = running.getTaskContext();
            stats = summarizeRunning ? taskContext.getSummarizedTaskStats() : taskContext.getTaskStats();
        }
        else {
            Instant endTime = taskStateMachine.getState().isDone() ? Instant.now() : null;
            stats = new TaskStats(taskStateMachine.getCreatedTime(), endTime);
        }
        Set<PlanNodeId> noMoreSplits = running == null ? ImmutableSet.of() : running.getNoMoreSplits();
        TaskInfo taskInfo = new TaskInfo(status, lastHeartbeat.get(), summarizeRunning ? outputBuffer.getSummarizedInfo() : outputBuffer.getInfo(), noMoreSplits, stats, Optional.empty(), false, RuntimeConstraintWiringReport.EMPTY);
        return summarize && !summarizeRunning ? taskInfo.summarize() : taskInfo;
    }

    private static SqlTaskIoTotals ioTotals(TaskContext taskContext)
    {
        return new SqlTaskIoTotals(taskContext.getProcessedInputDataSize(), taskContext.getInputPositions(), taskContext.getOutputDataSize(), taskContext.getOutputPositions());
    }

    @Override
    public String toString()
    {
        return taskId.toString();
    }

    private record Frozen(TaskInfo taskInfo, SqlTaskIoTotals ioTotals, VersionedDynamicFilterDomains dynamicFilterDomains)
    {
        private Frozen
        {
            requireNonNull(taskInfo, "taskInfo is null");
            requireNonNull(ioTotals, "ioTotals is null");
            requireNonNull(dynamicFilterDomains, "dynamicFilterDomains is null");
        }
    }
}
