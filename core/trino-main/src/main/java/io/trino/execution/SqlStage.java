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
import com.google.common.collect.Multimap;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.trino.Session;
import io.trino.execution.StateMachine.StateChangeListener;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.execution.progress.StageProgress;
import io.trino.execution.progress.StageProgress.TaskProgress;
import io.trino.execution.progress.StageWorkPlan;
import io.trino.execution.scheduler.SplitSchedulerStats;
import io.trino.metadata.Metadata;
import io.trino.metadata.Split;
import io.trino.node.InternalNode;
import io.trino.node.InternalNodeManager;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.ConnectorTableCredentialsVisitor;
import io.trino.sql.planner.LocalExchangePartitionRewriter;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.SimplePlanRewriter;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.IntPredicate;
import java.util.function.Supplier;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Suppliers.memoize;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.server.DynamicFilterService.getOutboundDynamicFilters;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;

/**
 * This class is merely a container used by coordinator to track tasks for a single stage.
 * <p>
 * It is designed to keep track of execution statistics for tasks from the same stage as well
 * as aggregating them and providing a final stage info when the stage execution is completed.
 * <p>
 * This class doesn't imply anything about the nature of execution. It is not responsible
 * for scheduling tasks in a certain order, gang scheduling or any other execution primitives.
 */
@ThreadSafe
public final class SqlStage
{
    private final Session session;
    private final StageStateMachine stateMachine;
    private final Supplier<Map<PlanNodeId, ConnectorTableCredentials>> tableCredentialsProvider;
    private final RemoteTaskFactory remoteTaskFactory;
    private final NodeTaskMap nodeTaskMap;
    private final InternalNodeManager nodeManager;
    private final boolean summarizeTaskInfo;

    private final Set<DynamicFilterId> outboundDynamicFilterIds;
    private final LocalExchangeBucketCountProvider bucketCountProvider;

    private final Supplier<StageWorkPlan> workPlan = memoize(() -> StageWorkPlan.create(getFragment()));
    private volatile boolean allSplitsAssigned;
    private volatile OptionalInt canceledAttempt = OptionalInt.empty();
    private final Map<TaskId, RemoteTask> tasks = new ConcurrentHashMap<>();
    @GuardedBy("this")
    private final Set<TaskId> allTasks = new HashSet<>();
    @GuardedBy("this")
    private final Set<TaskId> finishedTasks = new HashSet<>();
    @GuardedBy("this")
    private final Set<TaskId> tasksWithFinalInfo = new HashSet<>();

    public static SqlStage createSqlStage(
            Metadata metadata,
            StageId stageId,
            PlanFragment fragment,
            Map<PlanNodeId, TableInfo> tables,
            RemoteTaskFactory remoteTaskFactory,
            Session session,
            boolean summarizeTaskInfo,
            NodeTaskMap nodeTaskMap,
            InternalNodeManager nodeManager,
            Executor stateMachineExecutor,
            Tracer tracer,
            Span schedulerSpan,
            SplitSchedulerStats schedulerStats,
            LocalExchangeBucketCountProvider bucketCountProvider)
    {
        requireNonNull(stageId, "stageId is null");
        requireNonNull(fragment, "fragment is null");
        checkArgument(fragment.getOutputPartitioningScheme().getBucketToPartition().isEmpty(), "bucket to partition is not expected to be set at this point");
        requireNonNull(tables, "tables is null");
        requireNonNull(remoteTaskFactory, "remoteTaskFactory is null");
        requireNonNull(session, "session is null");
        requireNonNull(nodeTaskMap, "nodeTaskMap is null");
        requireNonNull(nodeManager, "nodeManager is null");
        requireNonNull(stateMachineExecutor, "stateMachineExecutor is null");
        requireNonNull(tracer, "tracer is null");
        requireNonNull(schedulerStats, "schedulerStats is null");

        StageStateMachine stateMachine = new StageStateMachine(
                stageId,
                fragment,
                tables,
                stateMachineExecutor,
                tracer,
                schedulerSpan,
                schedulerStats);

        Context context = Context.current().with(stateMachine.getStageSpan());
        SqlStage sqlStage = new SqlStage(
                session,
                stateMachine,
                remoteTaskFactory,
                nodeTaskMap,
                nodeManager,
                summarizeTaskInfo,
                bucketCountProvider,
                memoize(context.wrapSupplier(() -> extractTableCredentials(session, metadata, fragment))::get));
        sqlStage.initialize();
        return sqlStage;
    }

    private SqlStage(
            Session session,
            StageStateMachine stateMachine,
            RemoteTaskFactory remoteTaskFactory,
            NodeTaskMap nodeTaskMap,
            InternalNodeManager nodeManager,
            boolean summarizeTaskInfo,
            LocalExchangeBucketCountProvider bucketCountProvider,
            Supplier<Map<PlanNodeId, ConnectorTableCredentials>> tableCredentialsProvider)
    {
        this.session = requireNonNull(session, "session is null");
        this.stateMachine = stateMachine;
        this.remoteTaskFactory = requireNonNull(remoteTaskFactory, "remoteTaskFactory is null");
        this.nodeTaskMap = requireNonNull(nodeTaskMap, "nodeTaskMap is null");
        this.nodeManager = requireNonNull(nodeManager, "nodeManager is null");
        this.summarizeTaskInfo = summarizeTaskInfo;
        this.bucketCountProvider = requireNonNull(bucketCountProvider, "bucketCountProvider is null");

        this.outboundDynamicFilterIds = getOutboundDynamicFilters(stateMachine.getFragment());
        this.tableCredentialsProvider = requireNonNull(tableCredentialsProvider, "tableCredentialsProvider is null");
    }

    private static Map<PlanNodeId, ConnectorTableCredentials> extractTableCredentials(Session session, Metadata metadata, PlanFragment fragment)
    {
        ImmutableMap.Builder<PlanNodeId, ConnectorTableCredentials> tableCredentialsBuilder = ImmutableMap.builder();
        ConnectorTableCredentialsVisitor visitor = new ConnectorTableCredentialsVisitor(session, metadata, tableCredentialsBuilder);
        fragment.getRoot().accept(visitor, null);
        return tableCredentialsBuilder.buildOrThrow();
    }

    // this is a separate method to ensure that the `this` reference is not leaked during construction
    private void initialize()
    {
        stateMachine.addStateChangeListener(_ -> checkAllTaskFinal());
    }

    public StageId getStageId()
    {
        return stateMachine.getStageId();
    }

    public Span getStageSpan()
    {
        return stateMachine.getStageSpan();
    }

    public StageState getState()
    {
        return stateMachine.getState();
    }

    public synchronized void finish()
    {
        if (stateMachine.transitionToFinished()) {
            tasks.values().forEach(RemoteTask::cancel);
        }
    }

    public synchronized void abort()
    {
        if (stateMachine.transitionToAborted()) {
            tasks.values().forEach(RemoteTask::abort);
        }
    }

    public synchronized void fail(Throwable throwable)
    {
        requireNonNull(throwable, "throwable is null");
        if (stateMachine.transitionToFailed(throwable)) {
            tasks.values().forEach(RemoteTask::abort);
        }
    }

    public void failTaskRemotely(TaskId taskId, Throwable failureCause)
    {
        RemoteTask task = requireNonNull(tasks.get(taskId), () -> "task not found: " + taskId);
        task.failRemotely(failureCause);
    }

    /**
     * Add a listener for the final stage info.  This notification is guaranteed to be fired only once.
     * Listener is always notified asynchronously using a dedicated notification thread pool so, care should
     * be taken to avoid leaking {@code this} when adding a listener in a constructor. Additionally, it is
     * possible notifications are observed out of order due to the asynchronous execution.
     */
    public void addFinalStageInfoListener(StateChangeListener<StageInfo> stateChangeListener)
    {
        stateMachine.addFinalStageInfoListener(stateChangeListener);
    }

    public PlanFragment getFragment()
    {
        return stateMachine.getFragment();
    }

    public long getUserMemoryReservation()
    {
        return stateMachine.getUserMemoryReservation();
    }

    public long getTotalMemoryReservation()
    {
        return stateMachine.getTotalMemoryReservation();
    }

    public Duration getTotalCpuTime()
    {
        long millis = tasks.values().stream()
                .mapToLong(task -> task.getTaskInfo().stats().totalCpuTime().toMillis())
                .sum();
        return new Duration(millis, TimeUnit.MILLISECONDS);
    }

    public long getPhysicalInputDataSize()
    {
        long bytes = 0;
        for (RemoteTask task : tasks.values()) {
            bytes += task.getTaskInfo().stats().physicalInputDataSize().toBytes();
        }
        return bytes;
    }

    public long getPhysicalWrittenDataSize()
    {
        long bytes = 0;
        for (RemoteTask task : tasks.values()) {
            bytes += task.getTaskInfo().stats().physicalWrittenDataSize().toBytes();
        }
        return bytes;
    }

    public long getOutputDataSize()
    {
        long bytes = 0;
        for (RemoteTask task : tasks.values()) {
            bytes += task.getTaskInfo().stats().outputDataSize().toBytes();
        }
        return bytes;
    }

    /**
     * Called when no task of this stage gets another split of a table
     */
    public void setAllSplitsAssigned()
    {
        allSplitsAssigned = true;
    }

    /**
     * Called when nobody needs the rest of the output of this stage, which ends only together with the query
     *
     * @param attempt the attempt to run the query, because the next one starts this stage again
     */
    public void setCanceled(int attempt)
    {
        canceledAttempt = OptionalInt.of(attempt);
    }

    /**
     * @param attemptFilter the attempts of tasks whose work counts, which excludes earlier attempts to run the query
     */
    public StageProgress getStageProgress(IntPredicate attemptFilter)
    {
        OptionalInt canceledAttempt = this.canceledAttempt;
        boolean canceled = canceledAttempt.isPresent() && attemptFilter.test(canceledAttempt.orElseThrow());
        ImmutableList.Builder<TaskProgress> taskProgress = ImmutableList.builder();
        for (Entry<TaskId, RemoteTask> entry : tasks.entrySet()) {
            if (!attemptFilter.test(entry.getKey().attemptId())) {
                continue;
            }
            RemoteTask task = entry.getValue();
            TaskStatus status = task.getTaskStatus();
            long runningSplitWeight = status.runningPartitionedSplitsWeight();
            taskProgress.add(new TaskProgress(
                    status.state(),
                    task.getTaskInfo().stats(),
                    task.getAssignedPartitionedSplitsWeight(),
                    runningSplitWeight,
                    max(0, task.getPartitionedSplitsInfo().getWeightSum() - runningSplitWeight)));
        }
        return StageProgress.create(stateMachine.getStageId().id(), workPlan.get(), allSplitsAssigned, canceled || stateMachine.getState().isDone(), taskProgress.build());
    }

    public BasicStageStats getBasicStageStats()
    {
        return stateMachine.getBasicStageStats(this::getAllTaskInfo);
    }

    public StageInfo getStageInfo()
    {
        return stateMachine.getStageInfo(this::getAllTaskInfo);
    }

    public BasicStageInfo getBasicStageInfo()
    {
        return stateMachine.getBasicStageInfo(this::getAllTaskInfo);
    }

    private Iterable<TaskInfo> getAllTaskInfo()
    {
        return tasks.values().stream()
                .map(RemoteTask::getTaskInfo)
                .collect(toImmutableList());
    }

    public synchronized Optional<RemoteTask> createTask(
            InternalNode node,
            int partition,
            int attempt,
            Optional<int[]> bucketToPartition,
            OptionalInt skewedBucketCount,
            OutputBuffers outputBuffers,
            Multimap<PlanNodeId, Split> splits,
            Set<PlanNodeId> noMoreSplits,
            Optional<DataSize> estimatedMemory,
            boolean speculative)
    {
        return createTask(node, partition, attempt, OptionalInt.empty(), bucketToPartition, skewedBucketCount, false, outputBuffers, splits, noMoreSplits, estimatedMemory, speculative);
    }

    /// Creates a task whose fragment carries `partitionCount`, the number of partitions of the stage's input exchanges,
    /// when it is present.
    public synchronized Optional<RemoteTask> createTask(
            InternalNode node,
            int partition,
            int attempt,
            OptionalInt partitionCount,
            Optional<int[]> bucketToPartition,
            OptionalInt skewedBucketCount,
            boolean sampleOutputKeys,
            OutputBuffers outputBuffers,
            Multimap<PlanNodeId, Split> splits,
            Set<PlanNodeId> noMoreSplits,
            Optional<DataSize> estimatedMemory,
            boolean speculative)
    {
        if (stateMachine.getState().isDone()) {
            return Optional.empty();
        }
        TaskId taskId = new TaskId(stateMachine.getStageId(), partition, attempt);
        checkArgument(!tasks.containsKey(taskId), "A task with id %s already exists", taskId);

        allSplitsAssigned = false;
        stateMachine.transitionToScheduling();

        // The node may have been selected long before the task is created, and the worker may have been restarted since.
        // Nothing was sent to the previous instance yet, so the task can be created on the current one.
        InternalNode currentNode = nodeManager.getCurrentInstance(node);

        // set partitioning information on coordinator side
        PlanFragment fragment = stateMachine.getFragment();
        fragment = fragment.withOutputPartitioning(bucketToPartition, skewedBucketCount, sampleOutputKeys);
        if (partitionCount.isPresent()) {
            fragment = fragment.withPartitionCount(partitionCount);
        }
        PlanNode newRoot = fragment.getRoot();
        LocalExchangePartitionRewriter rewriter = new LocalExchangePartitionRewriter(handle -> bucketCountProvider.getBucketCount(session, handle));
        newRoot = SimplePlanRewriter.rewriteWith(rewriter, newRoot);
        fragment = fragment.withRoot(newRoot);

        RemoteTask task = remoteTaskFactory.createRemoteTask(
                session,
                stateMachine.getStageSpan(),
                taskId,
                currentNode,
                speculative,
                fragment,
                tableCredentialsProvider.get(),
                splits,
                outputBuffers,
                nodeTaskMap.createPartitionedSplitCountTracker(currentNode, taskId),
                outboundDynamicFilterIds,
                estimatedMemory,
                summarizeTaskInfo);

        noMoreSplits.forEach(task::noMoreSplits);

        tasks.put(taskId, task);
        allTasks.add(taskId);
        nodeTaskMap.addTask(currentNode, task);

        task.addStateChangeListener(this::updateTaskStatus);
        task.addStateChangeListener(new MemoryUsageListener());
        task.addFinalTaskInfoListener(this::updateFinalTaskInfo);

        return Optional.of(task);
    }

    public void recordSplitSourceMetrics(PlanNodeId nodeId, Metrics metrics, long start)
    {
        stateMachine.recordSplitSourceMetrics(nodeId, metrics, start);
    }

    private void updateTaskStatus(TaskStatus status)
    {
        boolean isDone = status.state().isDone();
        if (!isDone && stateMachine.getState() == StageState.RUNNING) {
            return;
        }
        synchronized (this) {
            if (isDone) {
                finishedTasks.add(status.taskId());
            }
            if (finishedTasks.size() == allTasks.size()) {
                stateMachine.transitionToPending();
            }
            else {
                stateMachine.transitionToRunning();
            }
        }
    }

    private synchronized void updateFinalTaskInfo(TaskInfo finalTaskInfo)
    {
        tasksWithFinalInfo.add(finalTaskInfo.taskStatus().taskId());
        checkAllTaskFinal();
    }

    private void checkAllTaskFinal()
    {
        if (!stateMachine.getState().isDone()) {
            return;
        }
        synchronized (this) {
            if (tasksWithFinalInfo.size() == allTasks.size()) {
                List<TaskInfo> finalTaskInfos = tasks.values().stream()
                        .map(RemoteTask::getTaskInfo)
                        .collect(toImmutableList());
                stateMachine.setAllTasksFinal(finalTaskInfos);
            }
        }
    }

    @Override
    // for debugging
    public synchronized String toString()
    {
        return toStringHelper(this)
                .add("stateMachine", stateMachine)
                .add("summarizeTaskInfo", summarizeTaskInfo)
                .add("outboundDynamicFilterIds", outboundDynamicFilterIds)
                .add("tasks", tasks)
                .add("allTasks", allTasks)
                .add("finishedTasks", finishedTasks)
                .add("tasksWithFinalInfo", tasksWithFinalInfo)
                .toString();
    }

    private class MemoryUsageListener
            implements StateChangeListener<TaskStatus>
    {
        private long previousUserMemory;
        private long previousRevocableMemory;
        private boolean finalUsageReported;

        @Override
        public synchronized void stateChanged(TaskStatus taskStatus)
        {
            if (finalUsageReported) {
                return;
            }
            long currentUserMemory = taskStatus.memoryReservation().toBytes();
            long currentRevocableMemory = taskStatus.revocableMemoryReservation().toBytes();
            long deltaUserMemoryInBytes = currentUserMemory - previousUserMemory;
            long deltaRevocableMemoryInBytes = currentRevocableMemory - previousRevocableMemory;
            long deltaTotalMemoryInBytes = (currentUserMemory + currentRevocableMemory) - (previousUserMemory + previousRevocableMemory);
            previousUserMemory = currentUserMemory;
            previousRevocableMemory = currentRevocableMemory;
            stateMachine.updateMemoryUsage(deltaUserMemoryInBytes, deltaRevocableMemoryInBytes, deltaTotalMemoryInBytes);

            if (taskStatus.state().isDone()) {
                // if task is finished perform final memory update to 0
                stateMachine.updateMemoryUsage(-currentUserMemory, -currentRevocableMemory, -(currentUserMemory + currentRevocableMemory));
                previousUserMemory = 0;
                previousRevocableMemory = 0;
                finalUsageReported = true;
            }
        }
    }

    public interface LocalExchangeBucketCountProvider
    {
        OptionalInt getBucketCount(Session session, PartitioningHandle partitioning);
    }
}
