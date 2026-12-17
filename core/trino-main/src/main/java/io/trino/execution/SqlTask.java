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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.concurrent.SetThreadName;
import io.airlift.log.Logger;
import io.airlift.stats.CounterStat;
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
import io.trino.execution.buffer.LazyOutputBuffer;
import io.trino.execution.buffer.OutputBuffer;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.memory.QueryContext;
import io.trino.operator.PipelineContext;
import io.trino.operator.PipelineStatus;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.operator.TaskContext;
import io.trino.operator.TaskRuntimeConstraintManager;
import io.trino.operator.TaskStats;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.predicate.Domain;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintContributionBatch;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintUpdateBatch;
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
import java.util.SplittableRandom;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.units.DataSize.succinctBytes;
import static io.airlift.units.Duration.succinctDuration;
import static io.trino.execution.DynamicFiltersCollector.INITIAL_DYNAMIC_FILTERS_VERSION;
import static io.trino.execution.DynamicFiltersCollector.INITIAL_DYNAMIC_FILTER_DOMAINS;
import static io.trino.execution.TaskState.FAILED;
import static io.trino.execution.TaskState.FAILING;
import static io.trino.execution.TaskState.FINISHED;
import static io.trino.execution.TaskState.RUNNING;
import static io.trino.util.Failures.toFailures;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

public class SqlTask
{
    private static final Logger log = Logger.get(SqlTask.class);

    // Root PRNG used only to derive independent per-thread generators.
    // Splitting creates statistically independent streams without contention.
    private static final SplittableRandom RANDOM = new SplittableRandom();

    // Each thread gets its own SplittableRandom instance derived from the root.
    // This avoids synchronization, eliminates false sharing, and ensures
    // high-throughput, thread-safe random number generation on hot paths.
    private static final ThreadLocal<SplittableRandom> RANDOM_THREAD_LOCAL = ThreadLocal.withInitial(RANDOM::split);

    private final TaskId taskId;
    private final long taskInstanceId;
    private final URI location;
    private final String nodeId;
    private final AtomicBoolean speculative = new AtomicBoolean(false);
    private final TaskStateMachine taskStateMachine;
    private final OutputBuffer outputBuffer;
    private final QueryContext queryContext;
    private final Tracer tracer;

    private final SqlTaskExecutionFactory sqlTaskExecutionFactory;
    private final Consumer<PlanFragment> onPlan;
    private final Executor taskNotificationExecutor;

    private final AtomicReference<Instant> lastHeartbeat = new AtomicReference<>(Instant.now());
    private final AtomicLong taskStatusVersion = new AtomicLong(TaskStatus.STARTING_VERSION);
    private final FutureStateChange<?> taskStatusVersionChange = new FutureStateChange<>();
    // Must be synchronized when updating the current task holder reference, but not when only reading the current reference value
    private final Object taskHolderLock = new Object();
    @GuardedBy("taskHolderLock")
    private final AtomicReference<TaskHolder> taskHolderReference = new AtomicReference<>(new TaskHolder());
    private final AtomicBoolean needsPlan = new AtomicBoolean(true);
    private final AtomicReference<Span> taskSpan = new AtomicReference<>(Span.getInvalid());
    private final AtomicReference<String> traceToken = new AtomicReference<>();
    private final AtomicReference<Set<CatalogHandle>> catalogs = new AtomicReference<>();
    private final AtomicBoolean catalogsLoaded = new AtomicBoolean(false);

    public static SqlTask createSqlTask(
            TaskId taskId,
            URI location,
            String nodeId,
            QueryContext queryContext,
            Tracer tracer,
            SqlTaskExecutionFactory sqlTaskExecutionFactory,
            ExecutorService taskNotificationExecutor,
            Consumer<PlanFragment> onPlan,
            Consumer<SqlTask> onDone,
            DataSize maxBufferSize,
            DataSize maxBroadcastBufferSize,
            ExchangeManagerRegistry exchangeManagerRegistry,
            CounterStat failedTasks)
    {
        SqlTask sqlTask = new SqlTask(taskId, location, nodeId, queryContext, tracer, sqlTaskExecutionFactory, taskNotificationExecutor, onPlan, maxBufferSize, maxBroadcastBufferSize, exchangeManagerRegistry);
        sqlTask.initialize(onDone, failedTasks);
        return sqlTask;
    }

    private SqlTask(
            TaskId taskId,
            URI location,
            String nodeId,
            QueryContext queryContext,
            Tracer tracer,
            SqlTaskExecutionFactory sqlTaskExecutionFactory,
            ExecutorService taskNotificationExecutor,
            Consumer<PlanFragment> onPlan,
            DataSize maxBufferSize,
            DataSize maxBroadcastBufferSize,
            ExchangeManagerRegistry exchangeManagerRegistry)
    {
        this.taskId = requireNonNull(taskId, "taskId is null");
        this.onPlan = requireNonNull(onPlan, "onPlan is null");
        this.taskInstanceId = RANDOM_THREAD_LOCAL.get().nextLong();
        this.location = requireNonNull(location, "location is null");
        this.nodeId = requireNonNull(nodeId, "nodeId is null");
        this.queryContext = requireNonNull(queryContext, "queryContext is null");
        this.tracer = requireNonNull(tracer, "tracer is null");
        this.sqlTaskExecutionFactory = requireNonNull(sqlTaskExecutionFactory, "sqlTaskExecutionFactory is null");
        this.taskNotificationExecutor = requireNonNull(taskNotificationExecutor, "taskNotificationExecutor is null");
        requireNonNull(maxBufferSize, "maxBufferSize is null");

        outputBuffer = new LazyOutputBuffer(
                taskId,
                taskInstanceId,
                taskNotificationExecutor,
                maxBufferSize,
                maxBroadcastBufferSize,
                // Pass a memory context supplier instead of a memory context to the output buffer,
                // because we haven't created the task context that holds the memory context yet.
                Lazy.from(() -> queryContext.getTaskContextByTaskId(taskId).aggregateUserMemoryContext().newLocalMemoryContext(LazyOutputBuffer.class.getSimpleName())),
                this::notifyStatusChanged,
                exchangeManagerRegistry);
        taskStateMachine = new TaskStateMachine(taskId, taskNotificationExecutor);
    }

    // this is a separate method to ensure that the `this` reference is not leaked during construction
    private void initialize(Consumer<SqlTask> onDone, CounterStat failedTasks)
    {
        requireNonNull(onDone, "onDone is null");
        requireNonNull(failedTasks, "failedTasks is null");

        AtomicBoolean outputBufferCleanedUp = new AtomicBoolean();
        taskStateMachine.addStateChangeListener(newState -> {
            taskSpan.get().addEvent("task_state", Attributes.of(
                    TrinoAttributes.EVENT_STATE, newState.toString()));

            if (newState.isTerminatingOrDone()) {
                if (newState.isTerminating()) {
                    // This section must be synchronized to lock out any threads that might be attempting to create a SqlTaskExecution
                    synchronized (taskHolderLock) {
                        // If a SqlTaskExecution exists, it decides when termination is complete. Otherwise, we can mark termination completed immediately
                        if (taskHolderReference.get().getTaskExecution() == null) {
                            taskStateMachine.terminationComplete();
                        }
                    }
                }
                else if (newState.isDone()) {
                    // Update failed tasks counter
                    if (newState == FAILED) {
                        failedTasks.update(1);
                    }
                    // store final task info
                    boolean finished = false;
                    synchronized (taskHolderLock) {
                        TaskHolder taskHolder = taskHolderReference.get();
                        if (!taskHolder.isFinished()) {
                            TaskRuntimeConstraintManager runtimeConstraintManager = taskHolder.finishRuntimeConstraintManager();
                            TaskHolder newHolder = new TaskHolder(
                                    createTaskInfo(taskHolder),
                                    taskHolder.getIoTotals(),
                                    runtimeConstraintManager,
                                    taskHolder.getDynamicFilterDomains(),
                                    taskHolder.getAbandonedRemoteSources());
                            checkState(taskHolderReference.compareAndSet(taskHolder, newHolder), "unsynchronized concurrent task holder update");
                            finished = true;
                        }
                    }
                    // Successfully set the final task info, cleanup the output buffer and call the completion handler
                    if (finished) {
                        try {
                            onDone.accept(this);
                        }
                        catch (Exception e) {
                            log.warn(e, "Error running task cleanup callback %s", SqlTask.this.taskId);
                        }
                    }
                }
                // make sure buffers are cleaned up
                if (outputBufferCleanedUp.compareAndSet(false, true)) {
                    switch (newState) {
                        // don't close buffers for a failed query
                        // closed buffers signal to upstream tasks that everything finished cleanly
                        case FAILED, FAILING, ABORTED, ABORTING -> outputBuffer.abort();
                        case FINISHED, CANCELED, CANCELING -> outputBuffer.destroy();
                        default -> throw new IllegalStateException(format("Invalid state for output buffer destruction: %s", newState));
                    }
                }
            }

            // notify that task state changed (apart from initial RUNNING state notification)
            if (newState != RUNNING) {
                notifyStatusChanged();
            }

            if (newState.isDone()) {
                taskSpan.get().end();
            }
        });
    }

    public SqlTaskIoTotals getIoTotals()
    {
        return taskHolderReference.get().getIoTotals();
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

    public TaskId getTaskId()
    {
        return taskStateMachine.getTaskId();
    }

    public long getTaskInstanceId()
    {
        return taskInstanceId;
    }

    public void recordHeartbeat()
    {
        lastHeartbeat.set(Instant.now());
    }

    public Instant lastHeartbeat()
    {
        return lastHeartbeat.get();
    }

    public TaskInfo getTaskInfo()
    {
        try (SetThreadName _ = new SetThreadName("Task-" + taskId)) {
            return createTaskInfo(taskHolderReference.get());
        }
    }

    public TaskStatus getTaskStatus()
    {
        try (SetThreadName _ = new SetThreadName("Task-" + taskId)) {
            return createTaskStatus(taskHolderReference.get());
        }
    }

    public Optional<Set<CatalogHandle>> getCatalogs()
    {
        return Optional.ofNullable(catalogs.get());
    }

    public void setCatalogs(Set<CatalogHandle> catalogs)
    {
        requireNonNull(catalogs, "catalogs is null");
        this.catalogs.compareAndSet(null, requireNonNull(catalogs, "catalogs is null"));
    }

    public boolean catalogsLoaded()
    {
        return catalogsLoaded.get();
    }

    public void setCatalogsLoaded()
    {
        catalogsLoaded.set(true);
    }

    public VersionedDynamicFilterDomains acknowledgeAndGetNewDynamicFilterDomains(long callersDynamicFiltersVersion)
    {
        return taskHolderReference.get().acknowledgeAndGetNewDynamicFilterDomains(callersDynamicFiltersVersion);
    }

    public RuntimeConstraintContributionBatch acknowledgeAndGetRuntimeConstraintContributions(long callersRuntimeConstraintSequence)
    {
        return taskHolderReference.get().acknowledgeAndGetRuntimeConstraintContributions(callersRuntimeConstraintSequence);
    }

    private synchronized void notifyStatusChanged()
    {
        taskStatusVersion.incrementAndGet();
        taskStatusVersionChange.complete(null, taskNotificationExecutor);
    }

    private TaskStatus createTaskStatus(TaskHolder taskHolder)
    {
        // Obtain task status version before building actual TaskStatus object.
        // This way any task updates won't be lost since all updates happen
        // before version number is increased.
        long versionNumber = taskStatusVersion.get();

        TaskState state = taskStateMachine.getState();
        List<ExecutionFailureInfo> failures = ImmutableList.of();
        if (state == FAILED || state == FAILING) {
            failures = toFailures(taskStateMachine.getFailureCauses());
        }

        int queuedPartitionedDrivers = 0;
        long queuedPartitionedSplitsWeight = 0L;
        int runningPartitionedDrivers = 0;
        long runningPartitionedSplitsWeight = 0L;
        DataSize outputDataSize = DataSize.ofBytes(0);
        DataSize writerInputDataSize = DataSize.ofBytes(0);
        DataSize physicalWrittenDataSize = DataSize.ofBytes(0);
        OptionalInt writerCount = OptionalInt.empty();
        DataSize userMemoryReservation = DataSize.ofBytes(0);
        DataSize peakUserMemoryReservation = DataSize.ofBytes(0);
        DataSize revocableMemoryReservation = DataSize.ofBytes(0);
        long fullGcCount = 0;
        Duration fullGcTime = succinctDuration(0, MILLISECONDS);
        long dynamicFiltersVersion = INITIAL_DYNAMIC_FILTERS_VERSION;
        long runtimeConstraintContributionsSequence = 0;
        long runtimeConstraintUpdateAcknowledgement = 0;
        if (taskHolder.getFinalTaskInfo() != null) {
            TaskInfo taskInfo = taskHolder.getFinalTaskInfo();
            TaskStats taskStats = taskInfo.stats();
            queuedPartitionedDrivers = taskStats.queuedPartitionedDrivers();
            queuedPartitionedSplitsWeight = taskStats.queuedPartitionedSplitsWeight();
            runningPartitionedDrivers = taskStats.runningPartitionedDrivers();
            runningPartitionedSplitsWeight = taskStats.runningPartitionedSplitsWeight();
            writerInputDataSize = taskStats.writerInputDataSize();
            physicalWrittenDataSize = taskStats.physicalWrittenDataSize();
            writerCount = taskStats.maxWriterCount();
            userMemoryReservation = taskStats.userMemoryReservation();
            peakUserMemoryReservation = taskStats.peakUserMemoryReservation();
            revocableMemoryReservation = taskStats.revocableMemoryReservation();
            outputDataSize = taskStats.outputDataSize();
            fullGcCount = taskStats.fullGcCount();
            fullGcTime = taskStats.fullGcTime();
            dynamicFiltersVersion = taskHolder.getDynamicFiltersVersion();
            runtimeConstraintContributionsSequence = taskHolder.getRuntimeConstraintContributionsSequence();
            runtimeConstraintUpdateAcknowledgement = taskInfo.taskStatus().runtimeConstraintUpdateAcknowledgement();
        }
        else if (taskHolder.getTaskExecution() != null) {
            long physicalWrittenBytes = 0;
            TaskContext taskContext = taskHolder.getTaskExecution().getTaskContext();
            for (PipelineContext pipelineContext : taskContext.getPipelineContexts()) {
                PipelineStatus pipelineStatus = pipelineContext.getPipelineStatus();
                queuedPartitionedDrivers += pipelineStatus.queuedPartitionedDrivers();
                queuedPartitionedSplitsWeight += pipelineStatus.queuedPartitionedSplitsWeight();
                runningPartitionedDrivers += pipelineStatus.runningPartitionedDrivers();
                runningPartitionedSplitsWeight += pipelineStatus.runningPartitionedSplitsWeight();
                physicalWrittenBytes += pipelineContext.getPhysicalWrittenDataSize();
            }
            writerInputDataSize = succinctBytes(taskContext.getWriterInputDataSize());
            physicalWrittenDataSize = succinctBytes(physicalWrittenBytes);
            writerCount = taskContext.getMaxWriterCount();
            userMemoryReservation = taskContext.getMemoryReservation();
            peakUserMemoryReservation = taskContext.getPeakMemoryReservation();
            revocableMemoryReservation = taskContext.getRevocableMemoryReservation();
            outputDataSize = DataSize.ofBytes(taskContext.getOutputDataSize());
            fullGcCount = taskContext.getFullGcCount();
            fullGcTime = taskContext.getFullGcTime();
            dynamicFiltersVersion = taskContext.getDynamicFiltersVersion();
            runtimeConstraintContributionsSequence = taskContext.getRuntimeConstraintContributionsSequence();
            runtimeConstraintUpdateAcknowledgement = taskContext.getRuntimeConstraintUpdateAcknowledgement();
        }
        else if (state == FINISHED) {
            // if task FINISHED successfully but taskHolder is not yet updated with SqlTaskExecution or FinalTaskInfo
            // we are masking the state and return RUNNING. This is important so coordinator would not consider incomplete
            // task information (e.g. missing a final runtime constraint sequence).
            // This covers only short time window between call to SqlTaskExecution.start() and updating taskHolder reference in tryCreateSqlTaskExecution,
            // so it will not add any noticable delays.
            state = RUNNING;
        }

        return new TaskStatus(
                taskStateMachine.getTaskId(),
                taskInstanceId,
                versionNumber,
                state,
                location,
                nodeId,
                speculative.get(),
                failures,
                queuedPartitionedDrivers,
                runningPartitionedDrivers,
                outputBuffer.getStatus(),
                outputDataSize,
                writerInputDataSize,
                physicalWrittenDataSize,
                writerCount,
                userMemoryReservation,
                peakUserMemoryReservation,
                revocableMemoryReservation,
                fullGcCount,
                fullGcTime,
                runtimeConstraintContributionsSequence,
                runtimeConstraintUpdateAcknowledgement,
                queuedPartitionedSplitsWeight,
                runningPartitionedSplitsWeight,
                dynamicFiltersVersion,
                taskHolder.getAbandonedRemoteSources());
    }

    private TaskStats getTaskStats(TaskHolder taskHolder)
    {
        TaskInfo finalTaskInfo = taskHolder.getFinalTaskInfo();
        if (finalTaskInfo != null) {
            return finalTaskInfo.stats();
        }
        SqlTaskExecution taskExecution = taskHolder.getTaskExecution();
        if (taskExecution != null) {
            return taskExecution.getTaskContext().getTaskStats();
        }
        // if the task completed without creation, set end time
        Instant endTime = taskStateMachine.getState().isDone() ? Instant.now() : null;
        return new TaskStats(taskStateMachine.getCreatedTime(), endTime);
    }

    private static Set<PlanNodeId> getNoMoreSplits(TaskHolder taskHolder)
    {
        TaskInfo finalTaskInfo = taskHolder.getFinalTaskInfo();
        if (finalTaskInfo != null) {
            return finalTaskInfo.noMoreSplits();
        }
        SqlTaskExecution taskExecution = taskHolder.getTaskExecution();
        if (taskExecution != null) {
            return taskExecution.getNoMoreSplits();
        }
        return ImmutableSet.of();
    }

    private TaskInfo createTaskInfo(TaskHolder taskHolder)
    {
        // create task status first to prevent potentially seeing incomplete stats for a done task state
        TaskStatus taskStatus = createTaskStatus(taskHolder);
        TaskStats taskStats = getTaskStats(taskHolder);
        Set<PlanNodeId> noMoreSplits = getNoMoreSplits(taskHolder);

        return new TaskInfo(
                taskStatus,
                lastHeartbeat.get(),
                outputBuffer.getInfo(),
                noMoreSplits,
                taskStats,
                Optional.empty(),
                needsPlan.get(),
                getRuntimeConstraintWiringReport(taskHolder));
    }

    private static RuntimeConstraintWiringReport getRuntimeConstraintWiringReport(TaskHolder taskHolder)
    {
        if (taskHolder.getFinalTaskInfo() != null) {
            return taskHolder.getFinalTaskInfo().runtimeConstraintWiringReport();
        }
        if (taskHolder.getTaskExecution() != null) {
            return taskHolder.getTaskExecution().getRuntimeConstraintWiringReport();
        }
        return RuntimeConstraintWiringReport.EMPTY;
    }

    public synchronized ListenableFuture<TaskStatus> getTaskStatus(long callersCurrentVersion)
    {
        if (callersCurrentVersion < taskStatusVersion.get() || taskHolderReference.get().isFinished()) {
            // return immediately if caller has older task status version or final task info is available
            return immediateFuture(getTaskStatus());
        }

        // At this point taskHolderReference.get().isFinished() might become true. However notifyStatusChanged()
        // is synchronized therefore notification for new listener won't be lost.
        return Futures.transform(taskStatusVersionChange.createNewListener(), _ -> getTaskStatus(), directExecutor());
    }

    public synchronized ListenableFuture<TaskInfo> getTaskInfo(long callersCurrentVersion)
    {
        if (callersCurrentVersion < taskStatusVersion.get() || taskHolderReference.get().isFinished()) {
            // return immediately if caller has older task status version or final task info is available
            return immediateFuture(getTaskInfo());
        }

        // At this point taskHolderReference.get().isFinished() might become true. However notifyStatusChanged()
        // is synchronized therefore notification for new listener won't be lost.
        return Futures.transform(taskStatusVersionChange.createNewListener(), _ -> getTaskInfo(), directExecutor());
    }

    public TaskInfo updateTask(
            Session session,
            Span stageSpan,
            Optional<PlanFragment> fragment,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            List<SplitAssignment> splitAssignments,
            OutputBuffers outputBuffers,
            Map<DynamicFilterId, Domain> dynamicFilterDomains,
            boolean speculative)
    {
        return updateTask(session, stageSpan, fragment, tableCredentials, splitAssignments, outputBuffers, dynamicFilterDomains, speculative, ImmutableList.of(), Optional.empty(), 0);
    }

    public TaskInfo updateTask(
            Session session,
            Span stageSpan,
            Optional<PlanFragment> fragment,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            List<SplitAssignment> splitAssignments,
            OutputBuffers outputBuffers,
            Optional<RuntimeConstraintUpdateBatch> runtimeConstraintUpdates,
            long runtimeConstraintContributionAcknowledgement,
            boolean speculative)
    {
        return updateTask(session, stageSpan, fragment, tableCredentials, splitAssignments, outputBuffers, ImmutableList.of(), runtimeConstraintUpdates, runtimeConstraintContributionAcknowledgement, speculative);
    }

    public TaskInfo updateTask(
            Session session,
            Span stageSpan,
            Optional<PlanFragment> fragment,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            List<SplitAssignment> splitAssignments,
            OutputBuffers outputBuffers,
            List<RuntimeConstraintRequest> runtimeConstraintWiringRequests,
            Optional<RuntimeConstraintUpdateBatch> runtimeConstraintUpdates,
            long runtimeConstraintContributionAcknowledgement,
            boolean speculative)
    {
        return updateTask(session, stageSpan, fragment, tableCredentials, splitAssignments, outputBuffers, ImmutableMap.of(), speculative, runtimeConstraintWiringRequests, runtimeConstraintUpdates, runtimeConstraintContributionAcknowledgement);
    }

    public TaskInfo updateTask(
            Session session,
            Span stageSpan,
            Optional<PlanFragment> fragment,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            List<SplitAssignment> splitAssignments,
            OutputBuffers outputBuffers,
            Map<DynamicFilterId, Domain> dynamicFilterDomains,
            boolean speculative,
            List<RuntimeConstraintRequest> runtimeConstraintWiringRequests,
            Optional<RuntimeConstraintUpdateBatch> runtimeConstraintUpdates,
            long runtimeConstraintContributionAcknowledgement)
    {
        try {
            // trace token must be set first to make sure failure injection for getTaskResults requests works as expected
            session.getTraceToken().ifPresent(traceToken::set);

            // The LazyOutput buffer does not support write methods, so the actual
            // output buffer must be established before drivers are created (e.g.
            // a VALUES query).
            outputBuffer.setOutputBuffers(outputBuffers);

            // is task already complete?
            TaskHolder taskHolder = taskHolderReference.get();
            if (taskHolder.isFinished()) {
                return taskHolder.getFinalTaskInfo();
            }

            SqlTaskExecution taskExecution = taskHolder.getTaskExecution();
            if (taskExecution == null) {
                checkState(fragment.isPresent(), "fragment must be present");
                taskExecution = tryCreateSqlTaskExecution(session, stageSpan, fragment.get(), tableCredentials, runtimeConstraintWiringRequests);
            }
            // taskExecution can still be null if the creation was skipped
            if (taskExecution != null) {
                TaskContext taskContext = taskExecution.getTaskContext();
                taskContext.addDynamicFilter(dynamicFilterDomains);
                taskContext.addRuntimeConstraintWiringRequests(runtimeConstraintWiringRequests);
                runtimeConstraintUpdates.ifPresent(taskContext::addRuntimeConstraintUpdates);
                taskContext.acknowledgeRuntimeConstraintContributions(runtimeConstraintContributionAcknowledgement);
                taskExecution.addSplitAssignments(splitAssignments);
            }

            // update speculative flag
            this.speculative.set(speculative);
        }
        catch (Error e) {
            failed(e);
            throw e;
        }
        catch (RuntimeException e) {
            return failed(e);
        }

        return getTaskInfo();
    }

    @Nullable
    private SqlTaskExecution tryCreateSqlTaskExecution(Session session, Span stageSpan, PlanFragment fragment, Map<PlanNodeId, ConnectorTableCredentials> tableCredentials, List<RuntimeConstraintRequest> runtimeConstraintWiringRequests)
    {
        SqlTaskExecution execution;
        synchronized (taskHolderLock) {
            // Recheck holder for task execution after acquiring the lock
            TaskHolder taskHolder = taskHolderReference.get();
            if (taskHolder.isFinished()) {
                return null;
            }
            execution = taskHolder.getTaskExecution();
            if (execution != null) {
                return execution;
            }

            // Don't create SqlTaskExecution once termination has started
            if (taskStateMachine.getState().isTerminatingOrDone()) {
                return null;
            }

            taskSpan.set(tracer.spanBuilder("task")
                    .setParent(Context.current().with(stageSpan))
                    .setAttribute(TrinoAttributes.QUERY_ID, taskId.queryId().toString())
                    .setAttribute(TrinoAttributes.STAGE_ID, taskId.stageId().toString())
                    .setAttribute(TrinoAttributes.TASK_ID, taskId.toString())
                    .startSpan());

            // onPlan never runs after onDone, and repeated calls are safe because registration is idempotent
            onPlan.accept(fragment);
            execution = sqlTaskExecutionFactory.create(
                    session,
                    taskSpan.get(),
                    queryContext,
                    taskStateMachine,
                    outputBuffer,
                    fragment,
                    tableCredentials,
                    this::notifyStatusChanged);
            needsPlan.set(false);
            execution.getTaskContext().addRuntimeConstraintWiringRequests(runtimeConstraintWiringRequests);
            execution.start();
            // this must happen after taskExecution.start(), otherwise it could become visible to a
            // concurrent update without being fully initialized
            checkState(taskHolderReference.compareAndSet(taskHolder, new TaskHolder(execution)), "unsynchronized concurrent task holder update");
        }
        if (taskStateMachine.getState() == FINISHED) {
            // Bump task status version as otherwise it could not be observed by coordinator due to
            // status masking logic in createTaskStatus for case when neither SqlExecution nor
            // FinalTaskInfo is set in TaskHolder.
            notifyStatusChanged();
        }
        return execution;
    }

    public ListenableFuture<BufferResult> getTaskResults(PipelinedOutputBuffers.OutputBufferId bufferId, long startingSequenceId, DataSize maxSize)
    {
        requireNonNull(bufferId, "bufferId is null");
        checkArgument(maxSize.toBytes() > 0, "maxSize must be at least 1 byte");

        return outputBuffer.get(bufferId, startingSequenceId, maxSize);
    }

    public void acknowledgeTaskResults(PipelinedOutputBuffers.OutputBufferId bufferId, long sequenceId)
    {
        requireNonNull(bufferId, "bufferId is null");

        outputBuffer.acknowledge(bufferId, sequenceId);
    }

    public TaskInfo destroyTaskResults(PipelinedOutputBuffers.OutputBufferId bufferId)
    {
        requireNonNull(bufferId, "bufferId is null");

        log.debug("Aborting task %s output %s", taskId, bufferId);
        outputBuffer.destroy(bufferId);

        return getTaskInfo();
    }

    public TaskInfo failed(Throwable cause)
    {
        requireNonNull(cause, "cause is null");

        taskStateMachine.failed(cause);
        return getTaskInfo();
    }

    public TaskInfo cancel()
    {
        taskStateMachine.cancel();
        return getTaskInfo();
    }

    public TaskInfo abort()
    {
        taskStateMachine.abort();
        return getTaskInfo();
    }

    @Override
    public String toString()
    {
        return taskId.toString();
    }

    private static final class TaskHolder
    {
        private final SqlTaskExecution taskExecution;
        private final TaskInfo finalTaskInfo;
        private final SqlTaskIoTotals finalIoTotals;
        private final VersionedDynamicFilterDomains finalDynamicFilterDomains;
        private final Set<PlanNodeId> finalAbandonedRemoteSources;
        private final TaskRuntimeConstraintManager runtimeConstraintManager;

        private TaskHolder()
        {
            this.taskExecution = null;
            this.finalTaskInfo = null;
            this.finalIoTotals = null;
            this.finalDynamicFilterDomains = null;
            this.finalAbandonedRemoteSources = null;
            this.runtimeConstraintManager = null;
        }

        private TaskHolder(SqlTaskExecution taskExecution)
        {
            this.taskExecution = requireNonNull(taskExecution, "taskExecution is null");
            this.finalTaskInfo = null;
            this.finalIoTotals = null;
            this.finalDynamicFilterDomains = null;
            this.finalAbandonedRemoteSources = null;
            this.runtimeConstraintManager = null;
        }

        private TaskHolder(
                TaskInfo finalTaskInfo,
                SqlTaskIoTotals finalIoTotals,
                TaskRuntimeConstraintManager runtimeConstraintManager,
                VersionedDynamicFilterDomains finalDynamicFilterDomains,
                Set<PlanNodeId> finalAbandonedRemoteSources)
        {
            this.taskExecution = null;
            this.finalTaskInfo = requireNonNull(finalTaskInfo, "finalTaskInfo is null");
            this.finalIoTotals = requireNonNull(finalIoTotals, "finalIoTotals is null");
            this.finalDynamicFilterDomains = requireNonNull(finalDynamicFilterDomains, "finalDynamicFilterDomains is null");
            this.finalAbandonedRemoteSources = ImmutableSet.copyOf(finalAbandonedRemoteSources);
            this.runtimeConstraintManager = runtimeConstraintManager;
        }

        public Set<PlanNodeId> getAbandonedRemoteSources()
        {
            if (finalAbandonedRemoteSources != null) {
                return finalAbandonedRemoteSources;
            }
            if (taskExecution == null) {
                return ImmutableSet.of();
            }
            return taskExecution.getTaskContext().getAbandonedRemoteSources();
        }

        public boolean isFinished()
        {
            return finalTaskInfo != null;
        }

        @Nullable
        public SqlTaskExecution getTaskExecution()
        {
            return taskExecution;
        }

        @Nullable
        public TaskInfo getFinalTaskInfo()
        {
            return finalTaskInfo;
        }

        public SqlTaskIoTotals getIoTotals()
        {
            // if we are finished, return the final IoTotals
            if (finalIoTotals != null) {
                return finalIoTotals;
            }
            // if we haven't started yet, return an empty IoTotals
            if (taskExecution == null) {
                return SqlTaskIoTotals.EMPTY;
            }
            // get IoTotals from the current task execution
            TaskContext taskContext = taskExecution.getTaskContext();
            return new SqlTaskIoTotals(taskContext.getProcessedInputDataSize(), taskContext.getInputPositions(), taskContext.getOutputDataSize(), taskContext.getOutputPositions());
        }

        public VersionedDynamicFilterDomains acknowledgeAndGetNewDynamicFilterDomains(long callersSummaryVersion)
        {
            // if we are finished, return the final VersionedDynamicFilterDomains
            if (finalDynamicFilterDomains != null) {
                return finalDynamicFilterDomains;
            }
            // if we haven't started yet, return an empty VersionedDynamicFilterDomains
            if (taskExecution == null) {
                return INITIAL_DYNAMIC_FILTER_DOMAINS;
            }
            // get VersionedDynamicFilterDomains from the current task execution
            TaskContext taskContext = taskExecution.getTaskContext();
            return taskContext.acknowledgeAndGetNewDynamicFilterDomains(callersSummaryVersion);
        }

        public long getDynamicFiltersVersion()
        {
            // if we are finished, return the version of the final VersionedDynamicFilterDomains
            if (finalDynamicFilterDomains != null) {
                return finalDynamicFilterDomains.getVersion();
            }
            requireNonNull(taskExecution, "taskExecution is null");
            return taskExecution.getTaskContext().getDynamicFiltersVersion();
        }

        public VersionedDynamicFilterDomains getDynamicFilterDomains()
        {
            verify(finalDynamicFilterDomains == null, "finalDynamicFilterDomains has already been set");
            // Task was aborted or failed before taskExecution was created, return an empty VersionedDynamicFilterDomains
            if (taskExecution == null) {
                return INITIAL_DYNAMIC_FILTER_DOMAINS;
            }
            // get VersionedDynamicFilterDomains from the current task execution
            return taskExecution.getTaskContext().getCurrentDynamicFilterDomains();
        }

        public RuntimeConstraintContributionBatch acknowledgeAndGetRuntimeConstraintContributions(long callersRuntimeConstraintSequence)
        {
            if (finalTaskInfo != null) {
                return runtimeConstraintManager == null
                        ? RuntimeConstraintContributionBatch.empty(0)
                        : runtimeConstraintManager.acknowledgeContributionsAndGetBatch(callersRuntimeConstraintSequence);
            }
            if (taskExecution == null) {
                return RuntimeConstraintContributionBatch.empty(0);
            }
            return taskExecution.getTaskContext().acknowledgeAndGetRuntimeConstraintContributions(callersRuntimeConstraintSequence);
        }

        public long getRuntimeConstraintContributionsSequence()
        {
            if (finalTaskInfo != null) {
                return runtimeConstraintManager == null ? 0 : runtimeConstraintManager.getContributionSequence();
            }
            requireNonNull(taskExecution, "taskExecution is null");
            return taskExecution.getTaskContext().getRuntimeConstraintContributionsSequence();
        }

        @Nullable
        public TaskRuntimeConstraintManager finishRuntimeConstraintManager()
        {
            if (taskExecution == null) {
                return null;
            }
            TaskRuntimeConstraintManager manager = taskExecution.getTaskContext().getRuntimeConstraintManager();
            manager.taskFinished();
            return manager;
        }

        public void closeRuntimeConstraintManager()
        {
            if (runtimeConstraintManager != null) {
                runtimeConstraintManager.close();
            }
            else if (taskExecution != null) {
                taskExecution.getTaskContext().getRuntimeConstraintManager().close();
            }
        }
    }

    /**
     * Listener is always notified asynchronously using a dedicated notification thread pool so, care should
     * be taken to avoid leaking {@code this} when adding a listener in a constructor. Additionally, it is
     * possible notifications are observed out of order due to the asynchronous execution.
     */
    public void addStateChangeListener(StateChangeListener<TaskState> stateChangeListener)
    {
        taskStateMachine.addStateChangeListener(stateChangeListener);
    }

    public void addSourceTaskFailureListener(TaskFailureListener listener)
    {
        taskStateMachine.addSourceTaskFailureListener(listener);
    }

    public QueryContext getQueryContext()
    {
        return queryContext;
    }

    public Optional<TaskContext> getTaskContext()
    {
        SqlTaskExecution taskExecution = taskHolderReference.get().getTaskExecution();
        if (taskExecution == null) {
            return Optional.empty();
        }
        return Optional.of(taskExecution.getTaskContext());
    }

    public Optional<String> getTraceToken()
    {
        return Optional.ofNullable(traceToken.get());
    }

    public void destroy()
    {
        synchronized (taskHolderLock) {
            taskHolderReference.get().closeRuntimeConstraintManager();
        }
    }
}
