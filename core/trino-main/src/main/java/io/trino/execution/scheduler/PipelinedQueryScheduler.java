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
package io.trino.execution.scheduler;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.VerifyException;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableMultimap;
import com.google.common.collect.Sets;
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.concurrent.SetThreadName;
import io.airlift.log.Logger;
import io.airlift.stats.TimeStat;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.trino.Session;
import io.trino.connector.CatalogHandle;
import io.trino.exchange.DirectExchangeInput;
import io.trino.execution.AdaptiveJoinPlan;
import io.trino.execution.BasicStageStats;
import io.trino.execution.BasicStagesInfo;
import io.trino.execution.ExecutionFailureInfo;
import io.trino.execution.NodeTaskMap;
import io.trino.execution.QueryState;
import io.trino.execution.QueryStateMachine;
import io.trino.execution.RemoteTask;
import io.trino.execution.RemoteTaskFactory;
import io.trino.execution.SqlStage;
import io.trino.execution.SqlTaskManager;
import io.trino.execution.StageId;
import io.trino.execution.StagesInfo;
import io.trino.execution.StateMachine;
import io.trino.execution.StateMachine.StateChangeListener;
import io.trino.execution.TableExecuteContextManager;
import io.trino.execution.TaskFailureListener;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStatus;
import io.trino.execution.buffer.CheckpointOutputBuffers;
import io.trino.execution.buffer.CheckpointSegment;
import io.trino.execution.scheduler.CheckpointRegions.Region;
import io.trino.execution.scheduler.policy.ExecutionPolicy;
import io.trino.execution.scheduler.policy.ExecutionSchedule;
import io.trino.execution.scheduler.policy.StagesScheduleResult;
import io.trino.execution.v2.spill.SpillSegmentStore;
import io.trino.metadata.Metadata;
import io.trino.node.InternalNode;
import io.trino.node.InternalNodeManager;
import io.trino.operator.RetryPolicy;
import io.trino.server.DynamicFilterService;
import io.trino.server.RuntimeConstraintService;
import io.trino.spi.ErrorCode;
import io.trino.spi.HostAddress;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.split.SplitSource;
import io.trino.sql.planner.NodePartitionMap;
import io.trino.sql.planner.NodePartitionMap.BucketToPartition;
import io.trino.sql.planner.NodePartitioningManager;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.SplitSourceFactory;
import io.trino.sql.planner.SubPlan;
import io.trino.sql.planner.SystemPartitioningHandle;
import io.trino.sql.planner.optimizations.PlanNodeSearcher;
import io.trino.sql.planner.plan.JoinNode.DistributionType;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.tracing.TrinoAttributes;

import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getFirst;
import static com.google.common.collect.Iterables.getLast;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.Futures.addCallback;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.tryGetFutureValue;
import static io.airlift.concurrent.MoreFutures.whenAnyComplete;
import static io.airlift.http.client.HttpUriBuilder.uriBuilderFrom;
import static io.trino.SystemSessionProperties.getMaxHashPartitionCount;
import static io.trino.SystemSessionProperties.getMaxWriterTaskCount;
import static io.trino.SystemSessionProperties.getQueryRetryAttempts;
import static io.trino.SystemSessionProperties.getRetryDelayScaleFactor;
import static io.trino.SystemSessionProperties.getRetryInitialDelay;
import static io.trino.SystemSessionProperties.getRetryMaxDelay;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static io.trino.SystemSessionProperties.getWriterScalingMinDataProcessed;
import static io.trino.execution.QueryState.STARTING;
import static io.trino.execution.scheduler.CheckpointRegions.ROOT_REGION_ID;
import static io.trino.execution.scheduler.CheckpointRegions.writesCheckpoint;
import static io.trino.execution.scheduler.PipelinedStageExecution.createPipelinedStageExecution;
import static io.trino.execution.scheduler.SourcePartitionedScheduler.newSourcePartitionedSchedulerAsStageScheduler;
import static io.trino.execution.scheduler.StageExecution.State.ABORTED;
import static io.trino.execution.scheduler.StageExecution.State.CANCELED;
import static io.trino.execution.scheduler.StageExecution.State.FAILED;
import static io.trino.execution.scheduler.StageExecution.State.FINISHED;
import static io.trino.execution.scheduler.StageExecution.State.FLUSHING;
import static io.trino.execution.scheduler.StageExecution.State.RUNNING;
import static io.trino.execution.scheduler.StageExecution.State.SCHEDULED;
import static io.trino.operator.RetryPolicy.NONE;
import static io.trino.operator.RetryPolicy.QUERY;
import static io.trino.operator.output.SkewedPartitionRebalancer.getSkewedBucketCount;
import static io.trino.spi.ErrorType.EXTERNAL;
import static io.trino.spi.ErrorType.INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.CLUSTER_OUT_OF_MEMORY;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.NO_NODES_AVAILABLE;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_FAILED;
import static io.trino.spi.StandardErrorCode.USER_CANCELED;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_BROADCAST_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SOURCE_DISTRIBUTION;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.util.Failures.checkCondition;
import static io.trino.util.Failures.toFailure;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.pow;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.toCollection;

public class PipelinedQueryScheduler
        implements QueryScheduler
{
    private static final Logger log = Logger.get(PipelinedQueryScheduler.class);

    private static final BucketToPartition SINGLE_PARTITION = new BucketToPartition(new int[1], false);

    private final QueryStateMachine queryStateMachine;
    private final NodePartitioningManager nodePartitioningManager;
    private final NodeScheduler nodeScheduler;
    private final int splitBatchSize;
    private final ExecutorService executor;
    private final ScheduledExecutorService schedulerExecutor;
    private final InternalNodeManager nodeManager;
    private final ExecutionPolicy executionPolicy;
    private final SplitSchedulerStats schedulerStats;
    private final DynamicFilterService dynamicFilterService;
    private final RuntimeConstraintService runtimeConstraintService;
    private final TableExecuteContextManager tableExecuteContextManager;
    private final SplitSourceFactory splitSourceFactory;

    private final Optional<AdaptiveJoinPlan> adaptiveJoinPlan;
    private final StageManager stageManager;
    private final CoordinatorStagesScheduler coordinatorStagesScheduler;

    private final RetryPolicy retryPolicy;
    private final int maxQueryRetryAttempts;
    // Workers that stopped responding. Later attempts avoid them, because it takes a while until they are no longer active.
    private final Set<HostAddress> failedHosts = ConcurrentHashMap.newKeySet();
    private final Duration retryInitialDelay;
    private final Duration retryMaxDelay;
    private final double retryDelayScaleFactor;
    private final Span schedulerSpan;

    @GuardedBy("this")
    private boolean started;

    // All distributed stages are in one region, unless the plan has checkpoints. The first region is the one that the coordinator reads from.
    private final List<RegionExecution> regions;
    // Empty without checkpoints
    private final Optional<CheckpointObjects> checkpointObjects;
    // The partition count of a checkpoint is the same for the tasks that write it and for those that read it, whenever they start
    private final Map<PartitioningKey, Integer> checkpointPartitionCounts = new ConcurrentHashMap<>();

    public PipelinedQueryScheduler(
            QueryStateMachine queryStateMachine,
            SubPlan plan,
            Optional<AdaptiveJoinPlan> adaptiveJoinPlan,
            NodePartitioningManager nodePartitioningManager,
            NodeScheduler nodeScheduler,
            RemoteTaskFactory remoteTaskFactory,
            boolean summarizeTaskInfo,
            int splitBatchSize,
            ExecutorService queryExecutor,
            ScheduledExecutorService schedulerExecutor,
            InternalNodeManager nodeManager,
            NodeTaskMap nodeTaskMap,
            ExecutionPolicy executionPolicy,
            Tracer tracer,
            SplitSchedulerStats schedulerStats,
            DynamicFilterService dynamicFilterService,
            RuntimeConstraintService runtimeConstraintService,
            TableExecuteContextManager tableExecuteContextManager,
            Metadata metadata,
            SplitSourceFactory splitSourceFactory,
            SqlTaskManager coordinatorTaskManager,
            Supplier<SpillSegmentStore> checkpointStore)
    {
        this.queryStateMachine = requireNonNull(queryStateMachine, "queryStateMachine is null");
        this.nodePartitioningManager = requireNonNull(nodePartitioningManager, "nodePartitioningManager is null");
        this.nodeScheduler = requireNonNull(nodeScheduler, "nodeScheduler is null");
        this.splitBatchSize = splitBatchSize;
        this.executor = requireNonNull(queryExecutor, "queryExecutor is null");
        this.schedulerExecutor = requireNonNull(schedulerExecutor, "schedulerExecutor is null");
        this.nodeManager = requireNonNull(nodeManager, "nodeManager is null");
        this.executionPolicy = requireNonNull(executionPolicy, "executionPolicy is null");
        this.schedulerStats = requireNonNull(schedulerStats, "schedulerStats is null");
        this.dynamicFilterService = requireNonNull(dynamicFilterService, "dynamicFilterService is null");
        this.runtimeConstraintService = requireNonNull(runtimeConstraintService, "runtimeConstraintService is null");
        this.tableExecuteContextManager = requireNonNull(tableExecuteContextManager, "tableExecuteContextManager is null");
        this.splitSourceFactory = requireNonNull(splitSourceFactory, "splitSourceFactory is null");
        this.schedulerSpan = tracer.spanBuilder("scheduler")
                .setParent(Context.current().with(queryStateMachine.getSession().getQuerySpan()))
                .setAttribute(TrinoAttributes.QUERY_ID, queryStateMachine.getQueryId().toString())
                .startSpan();

        this.adaptiveJoinPlan = requireNonNull(adaptiveJoinPlan, "adaptiveJoinPlan is null");
        // An adaptive join looks like the partitioned plan until its stages choose
        stageManager = StageManager.create(
                queryStateMachine,
                metadata,
                remoteTaskFactory,
                nodeTaskMap,
                nodeManager,
                tracer,
                schedulerSpan,
                schedulerStats,
                adaptiveJoinPlan.map(AdaptiveJoinPlan::partitionedPlan).orElse(plan),
                summarizeTaskInfo,
                nodePartitioningManager::getBucketCount);

        retryPolicy = getRetryPolicy(queryStateMachine.getSession());
        verify(retryPolicy == NONE || retryPolicy == QUERY, "unexpected retry policy: %s", retryPolicy);
        verify(retryPolicy == NONE || adaptiveJoinPlan.isEmpty(), "an adaptive join changes the plan, so a query retry cannot run it");

        regions = CheckpointRegions.create(plan.getAllFragments()).regions().stream()
                .map(RegionExecution::new)
                .collect(toImmutableList());
        if (regions.size() > 1) {
            verify(retryPolicy == QUERY, "checkpoints are only for query retries");
            checkpointObjects = Optional.of(new CheckpointObjects(checkpointStore.get()));
        }
        else {
            checkpointObjects = Optional.empty();
        }

        coordinatorStagesScheduler = CoordinatorStagesScheduler.create(
                queryStateMachine,
                nodeScheduler,
                stageManager,
                nodeManager,
                rootRegion().scheduler,
                coordinatorTaskManager);

        maxQueryRetryAttempts = getQueryRetryAttempts(queryStateMachine.getSession());
        retryInitialDelay = getRetryInitialDelay(queryStateMachine.getSession());
        retryMaxDelay = getRetryMaxDelay(queryStateMachine.getSession());
        retryDelayScaleFactor = getRetryDelayScaleFactor(queryStateMachine.getSession());
    }

    @Override
    public synchronized void start()
    {
        if (started) {
            return;
        }
        started = true;

        // when query is done or any time a stage completes, attempt to transition query to "final query info ready"
        // registered before the done check so a query that fails while starting still gets final query info
        queryStateMachine.addStateChangeListener(state -> {
            if (!state.isDone()) {
                return;
            }

            List<DistributedStagesScheduler> distributedStagesSchedulers;
            // synchronize to wait on distributed scheduler creation if it is currently in process
            synchronized (this) {
                distributedStagesSchedulers = getDistributedStagesSchedulers();
            }

            if (state == QueryState.FINISHED) {
                coordinatorStagesScheduler.cancel();
                distributedStagesSchedulers.forEach(DistributedStagesScheduler::cancel);
                stageManager.finish();
            }
            else if (state == QueryState.FAILED) {
                coordinatorStagesScheduler.abort();
                distributedStagesSchedulers.forEach(DistributedStagesScheduler::abort);
                stageManager.abort();
            }
            checkpointObjects.ifPresent(CheckpointObjects::close);
            schedulerSpan.end();

            queryStateMachine.updateQueryInfo(Optional.of(getStagesInfo()));
        });

        if (queryStateMachine.isDone()) {
            return;
        }

        List<Runnable> startableRegions = prepareReadyRegions();
        coordinatorStagesScheduler.schedule();
        startableRegions.forEach(Runnable::run);
    }

    private RegionExecution rootRegion()
    {
        return regions.get(ROOT_REGION_ID);
    }

    private List<DistributedStagesScheduler> getDistributedStagesSchedulers()
    {
        return regions.stream()
                .map(region -> region.scheduler.get())
                .filter(Objects::nonNull)
                .collect(toImmutableList());
    }

    private List<SqlStage> getDistributedStages(RegionExecution region)
    {
        List<SqlStage> stages = stageManager.getDistributedStagesInTopologicalOrder();
        if (regions.size() == 1) {
            // an adaptive join changes the fragments
            return stages;
        }
        return stages.stream()
                .filter(stage -> region.region.fragments().contains(stage.getFragment().getId()))
                .collect(toImmutableList());
    }

    /**
     * Creates the schedulers of the regions that have not started, and whose checkpoints are complete.
     *
     * @return what starts the schedulers
     */
    private synchronized List<Runnable> prepareReadyRegions()
    {
        ImmutableList.Builder<Runnable> result = ImmutableList.builder();
        for (RegionExecution region : regions) {
            if (region.scheduler.get() == null && region.region.checkpoints().values().stream().allMatch(regionId -> regions.get(regionId).checkpoint.isPresent())) {
                createDistributedStagesScheduler(region)
                        .ifPresent(scheduler -> result.add(() -> startScheduling(region, scheduler)));
            }
        }
        return result.build();
    }

    private synchronized void startScheduling(RegionExecution region, DistributedStagesScheduler scheduler)
    {
        region.schedulingTask = executor.submit(scheduler::schedule, null);
    }

    private synchronized Optional<DistributedStagesScheduler> createDistributedStagesScheduler(RegionExecution region)
    {
        int attempt = region.currentAttempt.get();
        verify(attempt == 0 || retryPolicy == RetryPolicy.QUERY, "unexpected attempt %s for retry policy %s", attempt, retryPolicy);
        if (queryStateMachine.isDone()) {
            return Optional.empty();
        }
        Optional<CheckpointCollector> checkpointCollector = checkpointObjects
                .filter(_ -> region != rootRegion())
                .map(CheckpointCollector::new);
        RegionAttempt regionAttempt = new RegionAttempt(
                attempt,
                getDistributedStages(region),
                region.region.checkpoints().entrySet().stream()
                        .collect(toImmutableMap(Entry::getKey, entry -> regions.get(entry.getValue()).checkpoint.orElseThrow())),
                checkpointCollector.map(TaskLifecycleListener.class::cast),
                checkpointPartitionCounts);
        NodeScheduler nodeScheduler = this.nodeScheduler;
        NodePartitioningManager nodePartitioningManager = this.nodePartitioningManager;
        if (!failedHosts.isEmpty()) {
            nodeScheduler = nodeScheduler.withoutHosts(failedHosts);
            nodePartitioningManager = nodePartitioningManager.withNodeScheduler(nodeScheduler);
        }
        DistributedStagesScheduler distributedStagesScheduler = switch (retryPolicy) {
            case QUERY, NONE -> {
                if (attempt > 0) {
                    dynamicFilterService.registerRegionRetry(queryStateMachine.getQueryId(), region.region.id(), attempt);
                }
                yield DistributedStagesScheduler.create(
                        queryStateMachine,
                        schedulerStats,
                        nodeScheduler,
                        nodePartitioningManager,
                        stageManager,
                        coordinatorStagesScheduler,
                        executionPolicy,
                        nodeManager,
                        schedulerExecutor,
                        splitSourceFactory,
                        splitBatchSize,
                        dynamicFilterService,
                        runtimeConstraintService,
                        tableExecuteContextManager,
                        adaptiveJoinPlan.map(AdaptiveJoinStages::new),
                        schedulerSpan,
                        retryPolicy,
                        regionAttempt);
            }
            default -> throw new IllegalArgumentException("Unexpected retry policy: " + retryPolicy);
        };

        region.scheduler.set(distributedStagesScheduler);
        distributedStagesScheduler.addStateChangeListener(state -> {
            if (queryStateMachine.getQueryState() == QueryState.STARTING && (state == DistributedStagesSchedulerState.RUNNING || state.isDone())) {
                queryStateMachine.transitionToRunning();
            }

            if (state.isDone()) {
                stageManager.fixPlan();
            }

            if (state == DistributedStagesSchedulerState.FAILED) {
                StageFailureInfo stageFailureInfo = distributedStagesScheduler.getFailureCause()
                        .orElseGet(() -> new StageFailureInfo(toFailure(new VerifyException("distributedStagesScheduler failed but failure cause is not present")), Optional.empty()));
                retryOrFail(region, stageFailureInfo);
            }

            if (checkpointCollector.isPresent()) {
                if (state == DistributedStagesSchedulerState.FINISHED) {
                    completeCheckpoint(region, distributedStagesScheduler, checkpointCollector.orElseThrow());
                }
                return;
            }

            if (state.isDone() && !state.isFailure()) {
                getDistributedStages(region).forEach(SqlStage::finish);
            }

            if (stageManager.getCoordinatorStagesInTopologicalOrder().isEmpty()) {
                // if there are no coordinator stages (e.g., simple select query) and the distributed stages are finished, do the query transitioning
                // otherwise defer query transitioning to the coordinator stages
                if (state == DistributedStagesSchedulerState.FINISHED) {
                    queryStateMachine.transitionToFinishing();
                }
                else if (state == DistributedStagesSchedulerState.CANCELED) {
                    // output stage was canceled
                    queryStateMachine.transitionToCanceled();
                }
            }
        });
        return Optional.of(distributedStagesScheduler);
    }

    /**
     * Makes the output of a region available to the regions that read it. Until now nobody knows about it, so if anything is missing,
     * the region can still run again.
     */
    private void completeCheckpoint(RegionExecution region, DistributedStagesScheduler scheduler, CheckpointCollector collector)
    {
        if (scheduler.isCheckpointCanceled()) {
            // Only a user cancels this stage, and it did not write everything
            retryOrFail(region, new StageFailureInfo(toFailure(new TrinoException(USER_CANCELED, "The stage that writes a checkpoint was canceled")), Optional.empty()));
            return;
        }
        addCallback(
                collector.collect(),
                new FutureCallback<>()
                {
                    @Override
                    public void onSuccess(List<CheckpointSegment> segments)
                    {
                        try {
                            synchronized (PipelinedQueryScheduler.this) {
                                region.checkpoint = Optional.of(segments);
                                getDistributedStages(region).forEach(SqlStage::finish);
                                prepareReadyRegions().forEach(Runnable::run);
                            }
                        }
                        catch (Throwable t) {
                            queryStateMachine.transitionToFailed(t);
                        }
                    }

                    @Override
                    public void onFailure(Throwable failure)
                    {
                        retryOrFail(region, new StageFailureInfo(toFailure(failure), Optional.empty()));
                    }
                },
                executor);
    }

    private void retryOrFail(RegionExecution region, StageFailureInfo stageFailureInfo)
    {
        ExecutionFailureInfo failureInfo = stageFailureInfo.getFailureInfo();
        updateFailedHosts(region, failureInfo);
        int attempt = region.currentAttempt.get();
        if (retryPolicy == RetryPolicy.QUERY && attempt - region.attemptsWithoutRequiredWorker.get() < maxQueryRetryAttempts && isRetryableErrorCode(failureInfo.errorCode())) {
            if (regions.size() > 1) {
                log.info("Query %s runs the stages %s again after attempt %s failed: %s", queryStateMachine.getQueryId(), region.region.fragments(), attempt, failureInfo.message());
            }
            long delayInMillis = min(retryInitialDelay.toMillis() * ((long) pow(retryDelayScaleFactor, attempt)), retryMaxDelay.toMillis());
            region.currentAttempt.incrementAndGet();
            scheduleRetryWithDelay(region, delayInMillis);
            return;
        }
        stageManager.getDistributedStagesInTopologicalOrder().forEach(stage -> {
            if (stageFailureInfo.getFailedStageId().isPresent() && stageFailureInfo.getFailedStageId().get().equals(stage.getStageId())) {
                stage.fail(failureInfo.toException());
            }
            else {
                stage.abort();
            }
        });
        queryStateMachine.transitionToFailed(failureInfo.toException());
    }

    private void updateFailedHosts(RegionExecution region, ExecutionFailureInfo failureInfo)
    {
        if (failureInfo.remoteHost() != null) {
            failedHosts.add(failureInfo.remoteHost());
        }
        else if (NO_NODES_AVAILABLE.toErrorCode().equals(failureInfo.errorCode()) && !failedHosts.isEmpty()) {
            // Some splits can only run on certain nodes. The worker they need may be one that is avoided and is responding again.
            failedHosts.clear();
            region.attemptsWithoutRequiredWorker.incrementAndGet();
        }
    }

    private static boolean isRetryableErrorCode(ErrorCode errorCode)
    {
        if (errorCode == null) {
            return true;
        }

        if (errorCode.isFatal()) {
            return false;
        }
        return errorCode.getType() == INTERNAL_ERROR
                || errorCode.getType() == EXTERNAL
                || errorCode.getCode() == CLUSTER_OUT_OF_MEMORY.toErrorCode().getCode();
    }

    private void scheduleRetryWithDelay(RegionExecution region, long delayInMillis)
    {
        try {
            schedulerExecutor.schedule(() -> {
                try {
                    executor.execute(() -> scheduleRetry(region));
                }
                catch (Throwable t) {
                    queryStateMachine.transitionToFailed(t);
                }
            }, delayInMillis, MILLISECONDS);
        }
        catch (Throwable t) {
            queryStateMachine.transitionToFailed(t);
        }
    }

    private synchronized void scheduleRetry(RegionExecution region)
    {
        try {
            checkState(region.schedulingTask != null, "schedulingTask is expected to be set");

            // give current scheduler some time to terminate, usually it is expected to be done right away
            region.schedulingTask.get(5, MINUTES);

            createDistributedStagesScheduler(region).ifPresent(scheduler -> startScheduling(region, scheduler));
        }
        catch (Throwable t) {
            queryStateMachine.transitionToFailed(t);
        }
    }

    @Override
    public synchronized void cancelStage(StageId stageId)
    {
        try (SetThreadName _ = new SetThreadName("Query-" + queryStateMachine.getQueryId())) {
            coordinatorStagesScheduler.cancelStage(stageId);
            getDistributedStagesSchedulers().forEach(scheduler -> scheduler.cancelStage(stageId));
            if (regions.stream()
                    .filter(region -> !region.region.checkpoints().isEmpty() && region.scheduler.get() == null)
                    .flatMap(region -> getDistributedStages(region).stream())
                    .anyMatch(stage -> stage.getStageId().equals(stageId))) {
                // The stage waits for a checkpoint, and nothing reads that one without it
                queryStateMachine.transitionToCanceled();
            }
        }
    }

    @Override
    public void failTask(TaskId taskId, Throwable failureCause)
    {
        try (SetThreadName _ = new SetThreadName("Query-" + queryStateMachine.getQueryId())) {
            stageManager.failTaskRemotely(taskId, failureCause);
        }
    }

    @Override
    public BasicStageStats getBasicStageStats()
    {
        return stageManager.getBasicStageStats();
    }

    @Override
    public BasicStagesInfo getBasicStagesInfo()
    {
        return stageManager.getBasicStagesInfo();
    }

    @Override
    public StagesInfo getStagesInfo()
    {
        return stageManager.getStagesInfo();
    }

    @Override
    public long getUserMemoryReservation()
    {
        return stageManager.getUserMemoryReservation();
    }

    @Override
    public long getTotalMemoryReservation()
    {
        return stageManager.getTotalMemoryReservation();
    }

    @Override
    public Duration getTotalCpuTime()
    {
        return stageManager.getTotalCpuTime();
    }

    @Override
    public long getPhysicalInputDataSize()
    {
        return stageManager.getPhysicalInputDataSize();
    }

    @Override
    public long getPhysicalWrittenDataSize()
    {
        return stageManager.getPhysicalWrittenDataSize();
    }

    @Override
    public long getOutputDataSize()
    {
        return stageManager.getOutputDataSize();
    }

    /**
     * One of the {@link CheckpointRegions} and what has become of it.
     */
    private static class RegionExecution
    {
        private final Region region;
        // the scheduler of the last attempt, or null before the first one
        private final AtomicReference<DistributedStagesScheduler> scheduler = new AtomicReference<>();
        private final AtomicInteger currentAttempt = new AtomicInteger();
        // the attempts that do not count, because they failed only for lack of a worker that they avoided
        private final AtomicInteger attemptsWithoutRequiredWorker = new AtomicInteger();
        // guarded by the lock of the query scheduler, like the checkpoint
        private Future<Void> schedulingTask;
        // what the region has written, once all of it is stored
        private Optional<List<CheckpointSegment>> checkpoint = Optional.empty();

        private RegionExecution(Region region)
        {
            this.region = requireNonNull(region, "region is null");
        }
    }

    /**
     * @param stages the stages to run, in topological order
     * @param checkpoints the checkpoints that they read, by the fragment that has written them
     * @param checkpointListener learns about the tasks that write a checkpoint, or is empty if the coordinator reads the output
     * @param checkpointPartitionCounts the partition counts that the query has used so far, which must not change
     */
    private record RegionAttempt(
            int attempt,
            List<SqlStage> stages,
            Map<PlanFragmentId, List<CheckpointSegment>> checkpoints,
            Optional<TaskLifecycleListener> checkpointListener,
            Map<PartitioningKey, Integer> checkpointPartitionCounts)
    {
        private RegionAttempt
        {
            stages = ImmutableList.copyOf(stages);
            checkpoints = ImmutableMap.copyOf(checkpoints);
            requireNonNull(checkpointListener, "checkpointListener is null");
            requireNonNull(checkpointPartitionCounts, "checkpointPartitionCounts is null");
        }

        private boolean queryHasCheckpoints()
        {
            return checkpointListener.isPresent() || !checkpoints.isEmpty();
        }
    }

    private static class QueryOutputTaskLifecycleListener
            implements TaskLifecycleListener
    {
        private final QueryStateMachine queryStateMachine;

        private QueryOutputTaskLifecycleListener(QueryStateMachine queryStateMachine)
        {
            this.queryStateMachine = requireNonNull(queryStateMachine, "queryStateMachine is null");
        }

        @Override
        public void taskCreated(PlanFragmentId fragmentId, RemoteTask task)
        {
            URI taskUri = uriBuilderFrom(task.getTaskStatus().self())
                    .appendPath("results")
                    .appendPath("0").build();
            DirectExchangeInput input = new DirectExchangeInput(task.getTaskId(), taskUri.toString(), task.getNodeInstanceId());
            queryStateMachine.updateInputsForQueryResults(ImmutableList.of(input), false);
        }

        @Override
        public void noMoreTasks(PlanFragmentId fragmentId)
        {
            queryStateMachine.updateInputsForQueryResults(ImmutableList.of(), true);
        }
    }

    /**
     * Scheduler for stages that must be executed on coordinator.
     * <p>
     * Scheduling for coordinator only stages must be represented as a separate entity to
     * ensure the coordinator stages/tasks are never restarted in an event of a failure.
     * <p>
     * Coordinator only tasks cannot be restarted due to the nature of operations
     * they perform. For example commit operations for DML statements are performed as a
     * coordinator only task (via {@link io.trino.operator.TableFinishOperator}). Today it is
     * not required for a commit operation to be side effect free and idempotent what makes it
     * impossible to safely retry.
     */
    private static class CoordinatorStagesScheduler
    {
        private final QueryStateMachine queryStateMachine;
        private final NodeScheduler nodeScheduler;
        private final Map<PlanFragmentId, PipelinedOutputBufferManager> outputBuffersForStagesConsumedByCoordinator;
        private final Map<PlanFragmentId, BucketToPartition> bucketToPartitionForStagesConsumedByCoordinator;
        private final TaskLifecycleListener taskLifecycleListener;
        private final StageManager stageManager;
        private final List<StageExecution> stageExecutions;
        private final AtomicReference<DistributedStagesScheduler> distributedStagesScheduler;
        private final SqlTaskManager coordinatorTaskManager;

        private final AtomicBoolean scheduled = new AtomicBoolean();

        public static CoordinatorStagesScheduler create(
                QueryStateMachine queryStateMachine,
                NodeScheduler nodeScheduler,
                StageManager stageManager,
                InternalNodeManager nodeManager,
                AtomicReference<DistributedStagesScheduler> distributedStagesScheduler,
                SqlTaskManager coordinatorTaskManager)
        {
            Map<PlanFragmentId, PipelinedOutputBufferManager> outputBuffersForStagesConsumedByCoordinator = createOutputBuffersForStagesConsumedByCoordinator(stageManager);
            Map<PlanFragmentId, BucketToPartition> bucketToPartitionForStagesConsumedByCoordinator = createBucketToPartitionForStagesConsumedByCoordinator(stageManager);

            TaskLifecycleListener taskLifecycleListener = new QueryOutputTaskLifecycleListener(queryStateMachine);
            // create executions
            ImmutableList.Builder<StageExecution> stageExecutions = ImmutableList.builder();
            for (SqlStage stage : stageManager.getCoordinatorStagesInTopologicalOrder()) {
                StageExecution stageExecution = createPipelinedStageExecution(
                        stage,
                        outputBuffersForStagesConsumedByCoordinator,
                        taskLifecycleListener,
                        nodeManager,
                        queryStateMachine.getStateMachineExecutor(),
                        OptionalInt.empty(),
                        bucketToPartitionForStagesConsumedByCoordinator.get(stage.getFragment().getId()).bucketToPartition(),
                        OptionalInt.empty(),
                        false,
                        0);
                stageExecutions.add(stageExecution);
                taskLifecycleListener = stageExecution.getTaskLifecycleListener();
            }

            CoordinatorStagesScheduler coordinatorStagesScheduler = new CoordinatorStagesScheduler(
                    queryStateMachine,
                    nodeScheduler,
                    outputBuffersForStagesConsumedByCoordinator,
                    bucketToPartitionForStagesConsumedByCoordinator,
                    taskLifecycleListener,
                    stageManager,
                    stageExecutions.build(),
                    distributedStagesScheduler,
                    coordinatorTaskManager);
            coordinatorStagesScheduler.initialize();

            return coordinatorStagesScheduler;
        }

        private static Map<PlanFragmentId, PipelinedOutputBufferManager> createOutputBuffersForStagesConsumedByCoordinator(StageManager stageManager)
        {
            ImmutableMap.Builder<PlanFragmentId, PipelinedOutputBufferManager> result = ImmutableMap.builder();

            // create output buffer for output stage
            SqlStage outputStage = stageManager.getOutputStage();
            result.put(outputStage.getFragment().getId(), createSingleStreamOutputBuffer(outputStage));

            // create output buffers for stages consumed by coordinator
            for (SqlStage coordinatorStage : stageManager.getCoordinatorStagesInTopologicalOrder()) {
                for (SqlStage childStage : stageManager.getChildren(coordinatorStage.getStageId())) {
                    PlanFragmentId childFragmentId = childStage.getFragment().getId();
                    long consumerCount = coordinatorStage.getFragment().getRemoteSourceNodes().stream()
                            .filter(remoteSource -> remoteSource.getSourceFragmentIds().contains(childFragmentId))
                            .count();
                    checkState(consumerCount == 1, "Fragment %s consumed by the coordinator must have a single consumer", childFragmentId);
                    result.put(childFragmentId, createSingleStreamOutputBuffer(childStage));
                }
            }

            return result.buildOrThrow();
        }

        private static PipelinedOutputBufferManager createSingleStreamOutputBuffer(SqlStage stage)
        {
            PartitioningHandle partitioningHandle = stage.getFragment().getOutputPartitioningScheme().getPartitioning().getHandle();
            checkArgument(partitioningHandle.isSingleNode(), "partitioning is expected to be single node: %s", partitioningHandle);
            return new PartitionedPipelinedOutputBufferManager(partitioningHandle, 1);
        }

        private static Map<PlanFragmentId, BucketToPartition> createBucketToPartitionForStagesConsumedByCoordinator(StageManager stageManager)
        {
            ImmutableMap.Builder<PlanFragmentId, BucketToPartition> result = ImmutableMap.builder();

            SqlStage outputStage = stageManager.getOutputStage();
            result.put(outputStage.getFragment().getId(), SINGLE_PARTITION);

            for (SqlStage coordinatorStage : stageManager.getCoordinatorStagesInTopologicalOrder()) {
                for (SqlStage childStage : stageManager.getChildren(coordinatorStage.getStageId())) {
                    result.put(childStage.getFragment().getId(), SINGLE_PARTITION);
                }
            }

            return result.buildOrThrow();
        }

        private CoordinatorStagesScheduler(
                QueryStateMachine queryStateMachine,
                NodeScheduler nodeScheduler,
                Map<PlanFragmentId, PipelinedOutputBufferManager> outputBuffersForStagesConsumedByCoordinator,
                Map<PlanFragmentId, BucketToPartition> bucketToPartitionForStagesConsumedByCoordinator,
                TaskLifecycleListener taskLifecycleListener,
                StageManager stageManager,
                List<StageExecution> stageExecutions,
                AtomicReference<DistributedStagesScheduler> distributedStagesScheduler,
                SqlTaskManager coordinatorTaskManager)
        {
            this.queryStateMachine = requireNonNull(queryStateMachine, "queryStateMachine is null");
            this.nodeScheduler = requireNonNull(nodeScheduler, "nodeScheduler is null");
            this.outputBuffersForStagesConsumedByCoordinator = ImmutableMap.copyOf(requireNonNull(outputBuffersForStagesConsumedByCoordinator, "outputBuffersForStagesConsumedByCoordinator is null"));
            this.bucketToPartitionForStagesConsumedByCoordinator = ImmutableMap.copyOf(requireNonNull(bucketToPartitionForStagesConsumedByCoordinator, "bucketToPartitionForStagesConsumedByCoordinator is null"));
            this.taskLifecycleListener = requireNonNull(taskLifecycleListener, "taskLifecycleListener is null");
            this.stageManager = requireNonNull(stageManager, "stageManager is null");
            this.stageExecutions = ImmutableList.copyOf(requireNonNull(stageExecutions, "stageExecutions is null"));
            this.distributedStagesScheduler = requireNonNull(distributedStagesScheduler, "distributedStagesScheduler is null");
            this.coordinatorTaskManager = requireNonNull(coordinatorTaskManager, "coordinatorTaskManager is null");
        }

        private void initialize()
        {
            for (StageExecution stageExecution : stageExecutions) {
                stageExecution.addStateChangeListener(state -> {
                    if (queryStateMachine.isDone()) {
                        return;
                    }
                    // if any coordinator stage failed transition directly to failure
                    if (state == FAILED) {
                        RuntimeException failureCause = stageExecution.getFailureCause()
                                .map(ExecutionFailureInfo::toException)
                                .orElseGet(() -> new VerifyException(format("stage execution for stage %s is failed by failure cause is not present", stageExecution.getStageId())));
                        stageManager.get(stageExecution.getStageId()).fail(failureCause);
                        queryStateMachine.transitionToFailed(failureCause);
                    }
                    else if (state == ABORTED) {
                        // this should never happen, since abort can only be triggered in query clean up after the query is finished
                        stageManager.get(stageExecution.getStageId()).abort();
                        queryStateMachine.transitionToFailed(new TrinoException(GENERIC_INTERNAL_ERROR, "Query stage was aborted"));
                    }
                    else if (state.isDone()) {
                        stageManager.get(stageExecution.getStageId()).finish();
                    }
                });
            }

            for (int currentIndex = 0, nextIndex = 1; nextIndex < stageExecutions.size(); currentIndex++, nextIndex++) {
                StageExecution stageExecution = stageExecutions.get(currentIndex);
                StageExecution childStageExecution = stageExecutions.get(nextIndex);
                Set<SqlStage> childStages = stageManager.getChildren(stageExecution.getStageId());
                verify(childStages.size() == 1, "exactly one child stage is expected");
                SqlStage childStage = getOnlyElement(childStages);
                verify(childStage.getStageId().equals(childStageExecution.getStageId()), "stage execution order doesn't match the stage order");
                stageExecution.addStateChangeListener(newState -> {
                    if (newState == FLUSHING || newState.isDone()) {
                        childStageExecution.cancel();
                    }
                });
            }

            Optional<StageExecution> root = Optional.ofNullable(getFirst(stageExecutions, null));
            root.ifPresent(stageExecution -> stageExecution.addStateChangeListener(state -> {
                if (state == FINISHED) {
                    queryStateMachine.transitionToFinishing();
                }
                else if (state == CANCELED) {
                    // output stage was canceled
                    queryStateMachine.transitionToCanceled();
                }
            }));

            Optional<StageExecution> last = Optional.ofNullable(getLast(stageExecutions, null));
            last.ifPresent(stageExecution -> stageExecution.addStateChangeListener(newState -> {
                if (newState == FLUSHING || newState.isDone()) {
                    DistributedStagesScheduler distributedStagesScheduler = this.distributedStagesScheduler.get();
                    if (distributedStagesScheduler != null) {
                        distributedStagesScheduler.cancel();
                    }
                }
            }));
        }

        public synchronized void schedule()
        {
            if (!scheduled.compareAndSet(false, true)) {
                return;
            }

            /*
             * Tasks have 2 communication links:
             *
             * Task <-> Coordinator (for status updates)
             * Task <-> Downstream Task (for exchanging the task results)
             *
             * In a scenario when a link between a task and a downstream task is broken (while the link between a
             * task and coordinator is not) without failure recovery enabled the downstream task would discover
             * that the communication link is broken and fail a query.
             *
             * However with failure recovery enabled a downstream task is configured to ignore the failures to survive an
             * upstream task failure. That may result into a "deadlock", when the coordinator thinks that a task is active,
             * but since the communication link between the task and it's downstream task is broken nobody is pooling
             * the results leaving it in a blocked state. Thus it is important to notify the scheduler about such
             * communication failures so the scheduler can react and re-schedule a task.
             *
             * Currently only "coordinator" tasks have to survive an upstream task failure (for example a task that performs
             * table commit). Restarting a table commit task introduces another set of challenges (such as making sure the commit
             * operation is always idempotent). Given that only coordinator tasks have to survive a failure there's a shortcut in
             * implementation of the error reporting. The assumption is that scheduling also happens on coordinator, thus no RPC is
             * involved in notifying the coordinator. Whenever it is needed to separate scheduling and coordinator tasks on different
             * nodes an RPC mechanism for this notification has to be implemented.
             *
             * Note: For queries that don't have any coordinator stages the situation is still similar. The exchange client that
             * pulls the final query results has to propagate the same notification if the communication link between the exchange client
             * and one of the output tasks is broken.
             */
            TaskFailureReporter failureReporter = new TaskFailureReporter(distributedStagesScheduler);
            queryStateMachine.addOutputTaskFailureListener(failureReporter);

            InternalNode coordinator = nodeScheduler.createNodeSelector(queryStateMachine.getSession()).selectCurrentNode();
            for (StageExecution stageExecution : stageExecutions) {
                Optional<RemoteTask> remoteTask = stageExecution.scheduleTask(
                        coordinator,
                        0,
                        ImmutableMultimap.of());
                stageExecution.schedulingComplete();
                remoteTask.ifPresent(task -> coordinatorTaskManager.addSourceTaskFailureListener(task.getTaskId(), failureReporter));
                if (queryStateMachine.getQueryState() == STARTING && remoteTask.isPresent()) {
                    queryStateMachine.transitionToRunning();
                }
            }
        }

        public Map<PlanFragmentId, PipelinedOutputBufferManager> getOutputBuffersForStagesConsumedByCoordinator()
        {
            return outputBuffersForStagesConsumedByCoordinator;
        }

        public Map<PlanFragmentId, BucketToPartition> getBucketToPartitionForStagesConsumedByCoordinator()
        {
            return bucketToPartitionForStagesConsumedByCoordinator;
        }

        public TaskLifecycleListener getTaskLifecycleListener()
        {
            return taskLifecycleListener;
        }

        public void cancelStage(StageId stageId)
        {
            for (StageExecution stageExecution : stageExecutions) {
                if (stageExecution.getStageId().equals(stageId)) {
                    stageExecution.cancel();
                }
            }
        }

        public void cancel()
        {
            stageExecutions.forEach(StageExecution::cancel);
        }

        public void abort()
        {
            stageExecutions.forEach(StageExecution::abort);
        }
    }

    private static class TaskFailureReporter
            implements TaskFailureListener
    {
        private final AtomicReference<DistributedStagesScheduler> distributedStagesScheduler;

        private TaskFailureReporter(AtomicReference<DistributedStagesScheduler> distributedStagesScheduler)
        {
            this.distributedStagesScheduler = distributedStagesScheduler;
        }

        @Override
        public void onTaskFailed(TaskId taskId, Throwable failure)
        {
            if (failure instanceof TrinoException trinoException && REMOTE_TASK_FAILED.toErrorCode().equals(trinoException.getErrorCode())) {
                // This error indicates that a downstream task was trying to fetch results from an upstream task that is marked as failed
                // Instead of failing a downstream task let the coordinator handle and report the failure of an upstream task to ensure correct error reporting
                log.debug("Task failure discovered while fetching task results: %s", taskId);
                return;
            }
            log.warn(failure, "Reported task failure: %s", taskId);
            DistributedStagesScheduler scheduler = this.distributedStagesScheduler.get();
            if (scheduler != null) {
                scheduler.reportTaskFailure(taskId, failure);
            }
        }
    }

    /**
     * Scheduler for stages executed on workers.
     * <p>
     * As opposed to {@link CoordinatorStagesScheduler} this component is designed
     * to facilitate failure recovery.
     * <p>
     * In an event of a failure the system may decide to terminate an active scheduler
     * and create a new one to initiate a new query attempt.
     * <p>
     * Stages scheduled by this scheduler are assumed to be safe to retry.
     * <p>
     * The implementation is responsible for task creation and orchestration as well as
     * split enumeration, split assignment and state transitioning for the tasks scheduled.
     */
    static class DistributedStagesScheduler
    {
        private final DistributedStagesSchedulerStateMachine stateMachine;
        private final QueryStateMachine queryStateMachine;
        private final SplitSchedulerStats schedulerStats;
        private final StageManager stageManager;
        private final ExecutionPolicy executionPolicy;
        private final DynamicFilterService dynamicFilterService;
        private final RuntimeConstraintService runtimeConstraintService;
        private final StageExecutionFactory stageExecutionFactory;
        private final Function<StageExecution, StageScheduler> stageSchedulerFactory;
        private final Optional<AdaptiveJoinStages> adaptiveJoin;
        private final Span schedulerSpan;

        private final Set<StageId> finishedStages = ConcurrentHashMap.newKeySet();
        private final AtomicBoolean started = new AtomicBoolean();

        // These change at most once, on the scheduling thread, when an adaptive join chooses its plan
        private ExecutionSchedule executionSchedule;
        private Map<StageId, StageScheduler> stageSchedulers;
        private volatile Map<StageId, StageExecution> stageExecutions;
        private boolean adaptiveJoinStarted;

        public static DistributedStagesScheduler create(
                QueryStateMachine queryStateMachine,
                SplitSchedulerStats schedulerStats,
                NodeScheduler nodeScheduler,
                NodePartitioningManager nodePartitioningManager,
                StageManager stageManager,
                CoordinatorStagesScheduler coordinatorStagesScheduler,
                ExecutionPolicy executionPolicy,
                InternalNodeManager nodeManager,
                ScheduledExecutorService executor,
                SplitSourceFactory splitSourceFactory,
                int splitBatchSize,
                DynamicFilterService dynamicFilterService,
                RuntimeConstraintService runtimeConstraintService,
                TableExecuteContextManager tableExecuteContextManager,
                Optional<AdaptiveJoinStages> adaptiveJoin,
                Span schedulerSpan,
                RetryPolicy retryPolicy,
                RegionAttempt regionAttempt)
        {
            DistributedStagesSchedulerStateMachine stateMachine = new DistributedStagesSchedulerStateMachine(queryStateMachine.getQueryId(), queryStateMachine.getStateMachineExecutor());

            Map<PartitioningKey, NodePartitionMap> partitioningCacheMap = new HashMap<>();
            Function<PartitioningKey, NodePartitionMap> partitioningCache = partitioningKey ->
                    partitioningCacheMap.computeIfAbsent(partitioningKey, partitioning -> {
                        NodePartitionMap nodePartitionMap = nodePartitioningManager.getNodePartitioningMap(
                                queryStateMachine.getSession(),
                                // TODO: support hash distributed writer scaling (https://github.com/trinodb/trino/issues/10791)
                                partitioning.handle.equals(SCALED_WRITER_HASH_DISTRIBUTION) ? FIXED_HASH_DISTRIBUTION : partitioning.handle,
                                partitioning.partitionCount);
                        if (regionAttempt.queryHasCheckpoints()) {
                            return keepPartitionCount(partitioning, nodePartitionMap, regionAttempt.checkpointPartitionCounts());
                        }
                        return nodePartitionMap;
                    });

            Map<PlanFragmentId, BucketToPartition> bucketToPartitionMap = createBucketToPartitionMap(
                    queryStateMachine.getSession(),
                    coordinatorStagesScheduler.getBucketToPartitionForStagesConsumedByCoordinator(),
                    stageManager,
                    partitioningCache);
            ExchangeConsumers exchangeConsumers = ExchangeConsumers.create(Stream.concat(
                            stageManager.getCoordinatorStagesInTopologicalOrder().stream(),
                            stageManager.getDistributedStagesInTopologicalOrder().stream())
                    .map(SqlStage::getFragment)
                    .collect(toImmutableList()));
            Map<PlanFragmentId, PipelinedOutputBufferManager> plannedOutputBufferManagers = createOutputBufferManagers(
                    coordinatorStagesScheduler.getOutputBuffersForStagesConsumedByCoordinator(),
                    stageManager,
                    bucketToPartitionMap,
                    exchangeConsumers);
            Map<PlanFragmentId, PipelinedOutputBufferManager> outputBufferManagers = adaptiveJoin
                    .map(join -> join.deferBuildOutput(plannedOutputBufferManagers))
                    .orElse(plannedOutputBufferManagers);

            TaskLifecycleListener coordinatorTaskLifecycleListener = coordinatorStagesScheduler.getTaskLifecycleListener();
            if (retryPolicy != RetryPolicy.NONE && regionAttempt.checkpointListener().isEmpty()) {
                // when retries are enabled only close exchange clients on coordinator when the query is finished
                TaskLifecycleListenerBridge taskLifecycleListenerBridge = new TaskLifecycleListenerBridge(coordinatorTaskLifecycleListener);
                coordinatorTaskLifecycleListener = taskLifecycleListenerBridge;
                stateMachine.addStateChangeListener(state -> {
                    if (state == DistributedStagesSchedulerState.FINISHED) {
                        taskLifecycleListenerBridge.notifyNoMoreSourceTasks();
                    }
                });
            }

            Optional<JoinSkewCoordinator> joinSkewCoordinator = JoinSkewCoordinator.create(
                    queryStateMachine.getSession(),
                    regionAttempt.stages().stream()
                            .map(SqlStage::getFragment)
                            .collect(toImmutableList()),
                    fragmentId -> getRequiredBucketToPartition(bucketToPartitionMap, fragmentId).bucketToPartition(),
                    queryStateMachine.getStateMachineExecutor(),
                    executor);

            Map<PlanFragmentId, StageCheckpoints> stageCheckpoints = regionAttempt.stages().stream()
                    .map(SqlStage::getFragment)
                    .collect(toImmutableMap(
                            PlanFragment::getId,
                            fragment -> createStageCheckpoints(queryStateMachine.getSession(), fragment, regionAttempt, bucketToPartitionMap, partitioningCache, nodePartitioningManager)));

            StageExecutionFactory stageExecutionFactory = (stage, consumerListener) -> {
                PlanFragment fragment = stage.getFragment();
                TaskLifecycleListener taskLifecycleListener = joinSkewCoordinator
                        .<TaskLifecycleListener>map(coordinator -> new JoinSkewTaskListener(coordinator, consumerListener))
                        .orElse(consumerListener);
                // TODO partitioning should be locked down during the planning phase
                // This is a compromise to compute output partitioning and skew handling in the
                // coordinator without having to change the planner code.
                BucketToPartition bucketToPartition = getRequiredBucketToPartition(bucketToPartitionMap, fragment.getId());
                OptionalInt skewedBucketCount = getSkewedBucketCount(queryStateMachine.getSession(), fragment.getOutputPartitioningScheme(), bucketToPartition, nodePartitioningManager);
                StageExecution stageExecution = createPipelinedStageExecution(
                        stage,
                        outputBufferManagers,
                        // Every remote source of a replacement stage keeps the id it had in the join or probe stage
                        exchangeConsumers,
                        stageCheckpoints.getOrDefault(fragment.getId(), StageCheckpoints.EMPTY),
                        taskLifecycleListener,
                        nodeManager,
                        queryStateMachine.getStateMachineExecutor(),
                        getInputPartitionCount(fragment, queryStateMachine.getSession(), partitioningCache),
                        bucketToPartition.bucketToPartition(),
                        skewedBucketCount,
                        joinSkewCoordinator.map(coordinator -> coordinator.isProbeSource(fragment.getId())).orElse(false),
                        regionAttempt.attempt());
                joinSkewCoordinator.ifPresent(coordinator -> stageExecution.addStateChangeListener(state -> {
                    if (state == FLUSHING || state.isDone()) {
                        coordinator.stageFinished(fragment.getId());
                    }
                }));
                return stageExecution;
            };

            // Preserve topological ordering in stageExecutionsMap
            Map<StageId, StageExecution> stageExecutions = new LinkedHashMap<>();
            for (SqlStage stage : regionAttempt.stages()) {
                Set<SqlStage> parentStages = stageManager.getParents(stage.getStageId());
                TaskLifecycleListener taskLifecycleListener;
                if (writesCheckpoint(stage.getFragment())) {
                    taskLifecycleListener = regionAttempt.checkpointListener().orElseThrow();
                }
                else if (parentStages.isEmpty() || parentStages.stream().anyMatch(parentStage -> parentStage.getFragment().getPartitioning().isCoordinatorOnly())) {
                    // output will be consumed by coordinator
                    verify(parentStages.size() <= 1, "stage consumed by coordinator must have a single consumer: %s", stage.getStageId());
                    taskLifecycleListener = coordinatorTaskLifecycleListener;
                }
                else {
                    List<TaskLifecycleListener> parentListeners = parentStages.stream()
                            .map(SqlStage::getStageId)
                            .map(parentStageId -> requireNonNull(stageExecutions.get(parentStageId), () -> "execution is null for stage: " + parentStageId))
                            .map(StageExecution::getTaskLifecycleListener)
                            .collect(toImmutableList());
                    if (parentListeners.size() == 1) {
                        taskLifecycleListener = getOnlyElement(parentListeners);
                    }
                    else {
                        taskLifecycleListener = new FanOutTaskLifecycleListener(parentListeners);
                    }
                }

                if (adaptiveJoin.isPresent()) {
                    taskLifecycleListener = adaptiveJoin.get().deferEvents(
                            stage.getFragment().getId(),
                            parentStages.size() == 1 ? Optional.of(getOnlyElement(parentStages).getFragment().getId()) : Optional.empty(),
                            taskLifecycleListener);
                }
                stageExecutions.put(stage.getStageId(), stageExecutionFactory.create(stage, taskLifecycleListener));
            }
            adaptiveJoin.ifPresent(join -> join.initialize(stageExecutions.values()));

            Function<StageExecution, StageScheduler> stageSchedulerFactory = stageExecution -> {
                List<StageExecution> children = stageManager.getChildren(stageExecution.getStageId()).stream()
                        // the stages that have written a checkpoint are done
                        .filter(stage -> !writesCheckpoint(stage.getFragment()))
                        .map(stage -> requireNonNull(stageExecutions.get(stage.getStageId()), () -> "stage execution not found for stage: " + stage))
                        .collect(toImmutableList());
                Supplier<List<StageExecution>> currentChildren = () -> children;
                if (adaptiveJoin.isPresent()) {
                    currentChildren = () -> children.stream()
                            .map(adaptiveJoin.get()::getCurrentStage)
                            .collect(toImmutableList());
                }
                return createStageScheduler(
                        queryStateMachine,
                        stageExecution,
                        splitSourceFactory,
                        currentChildren,
                        stageCheckpoints.getOrDefault(stageExecution.getFragment().getId(), StageCheckpoints.EMPTY).writerCount(),
                        partitioningCache,
                        nodeScheduler,
                        nodePartitioningManager,
                        splitBatchSize,
                        dynamicFilterService,
                        executor,
                        tableExecuteContextManager);
            };

            ImmutableMap.Builder<StageId, StageScheduler> stageSchedulers = ImmutableMap.builder();
            for (StageExecution stageExecution : stageExecutions.values()) {
                if (adaptiveJoin.isPresent() && adaptiveJoin.get().isJoinOrProbe(stageExecution)) {
                    // Creating a scheduler opens the split sources, which depend on the plan the join chooses
                    continue;
                }
                stageSchedulers.put(stageExecution.getStageId(), stageSchedulerFactory.apply(stageExecution));
            }

            DistributedStagesScheduler distributedStagesScheduler = new DistributedStagesScheduler(
                    stateMachine,
                    queryStateMachine,
                    schedulerStats,
                    stageManager,
                    executionPolicy,
                    stageSchedulers.buildOrThrow(),
                    ImmutableMap.copyOf(stageExecutions),
                    dynamicFilterService,
                    runtimeConstraintService,
                    stageExecutionFactory,
                    stageSchedulerFactory,
                    adaptiveJoin,
                    schedulerSpan);
            distributedStagesScheduler.initialize();
            return distributedStagesScheduler;
        }

        /**
         * Returns a map with as many partitions as the query has used for the partitioning before, also when there are fewer nodes now.
         */
        private static NodePartitionMap keepPartitionCount(PartitioningKey partitioning, NodePartitionMap nodePartitionMap, Map<PartitioningKey, Integer> partitionCounts)
        {
            if (!(partitioning.handle.getConnectorHandle() instanceof SystemPartitioningHandle)) {
                return nodePartitionMap;
            }
            List<InternalNode> nodes = nodePartitionMap.getPartitionToNode();
            int partitionCount = partitionCounts.computeIfAbsent(partitioning, _ -> nodes.size());
            if (partitionCount == nodes.size() || nodes.isEmpty()) {
                return nodePartitionMap;
            }
            return new NodePartitionMap(
                    repeatNodes(nodes, partitionCount),
                    _ -> {
                        throw new UnsupportedOperationException("System distribution does not support source splits " + partitioning.handle);
                    });
        }

        private static List<InternalNode> repeatNodes(List<InternalNode> nodes, int count)
        {
            return IntStream.range(0, count)
                    .mapToObj(index -> nodes.get(index % nodes.size()))
                    .collect(toImmutableList());
        }

        private static StageCheckpoints createStageCheckpoints(
                Session session,
                PlanFragment fragment,
                RegionAttempt regionAttempt,
                Map<PlanFragmentId, BucketToPartition> bucketToPartitionMap,
                Function<PartitioningKey, NodePartitionMap> partitioningCache,
                NodePartitioningManager nodePartitioningManager)
        {
            Optional<CheckpointOutputBuffers> output = Optional.empty();
            if (writesCheckpoint(fragment)) {
                PartitioningHandle partitioningHandle = fragment.getOutputPartitioningScheme().getPartitioning().getHandle();
                // tasks do not choose a partition when all readers get a row, or when any reader can get it
                int partitionCount = 1;
                if (!partitioningHandle.equals(FIXED_BROADCAST_DISTRIBUTION) &&
                        !partitioningHandle.equals(FIXED_ARBITRARY_DISTRIBUTION) &&
                        !partitioningHandle.equals(SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION)) {
                    partitionCount = Ints.max(getRequiredBucketToPartition(bucketToPartitionMap, fragment.getId()).bucketToPartition()) + 1;
                }
                output = Optional.of(new CheckpointOutputBuffers(partitionCount));
            }

            OptionalInt writerCount = getCheckpointWriterCount(session, fragment, regionAttempt, nodePartitioningManager);
            ImmutableMap.Builder<PlanFragmentId, CheckpointInput> inputs = ImmutableMap.builder();
            for (RemoteSourceNode source : fragment.getRemoteSourceNodes()) {
                for (PlanFragmentId sourceFragment : source.getSourceFragmentIds()) {
                    List<CheckpointSegment> segments = regionAttempt.checkpoints().get(sourceFragment);
                    if (segments == null) {
                        continue;
                    }
                    CheckpointInput input;
                    if (source.getExchangeType() == REPLICATE) {
                        input = CheckpointInput.replicated(segments);
                    }
                    else if (writerCount.isPresent()) {
                        input = CheckpointInput.distributed(segments, writerCount.orElseThrow());
                    }
                    else if (fragment.getPartitioning().equals(FIXED_ARBITRARY_DISTRIBUTION)) {
                        input = CheckpointInput.distributed(segments, getInputPartitionCount(fragment, session, partitioningCache).orElseThrow());
                    }
                    else {
                        input = CheckpointInput.partitioned(segments, getInputPartitionCount(fragment, session, partitioningCache).orElseThrow());
                    }
                    inputs.put(sourceFragment, input);
                }
            }
            // the fragment can read a checkpoint several times, in the same way
            return new StageCheckpoints(output, inputs.buildKeepingLast(), writerCount);
        }

        /**
         * Returns the number of tasks for a stage that would add writers as it sees more data, or empty if the stage does not read a
         * checkpoint. All data is there from the start, so the number of writers it is worth is known.
         */
        private static OptionalInt getCheckpointWriterCount(Session session, PlanFragment fragment, RegionAttempt regionAttempt, NodePartitioningManager nodePartitioningManager)
        {
            if (!fragment.getPartitioning().equals(SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION)) {
                return OptionalInt.empty();
            }
            List<List<CheckpointSegment>> checkpoints = fragment.getRemoteSourceNodes().stream()
                    .flatMap(source -> source.getSourceFragmentIds().stream())
                    .map(regionAttempt.checkpoints()::get)
                    .filter(Objects::nonNull)
                    .collect(toImmutableList());
            if (checkpoints.isEmpty()) {
                return OptionalInt.empty();
            }
            long bytes = checkpoints.stream()
                    .flatMap(List::stream)
                    .mapToLong(segment -> segment.getDescriptor().diskBytes())
                    .sum();
            long maxWriterCount = min(getFragmentMaxPartitionCount(session, fragment), nodePartitioningManager.getNodeCount(session));
            return OptionalInt.of((int) max(1, min(maxWriterCount, ceilDiv(bytes, max(1, getWriterScalingMinDataProcessed(session).toBytes())))));
        }

        private static Map<PlanFragmentId, BucketToPartition> createBucketToPartitionMap(
                Session session,
                Map<PlanFragmentId, BucketToPartition> bucketToPartitionForStagesConsumedByCoordinator,
                StageManager stageManager,
                Function<PartitioningKey, NodePartitionMap> partitioningCache)
        {
            Map<PlanFragmentId, BucketToPartition> result = new HashMap<>(bucketToPartitionForStagesConsumedByCoordinator);
            for (SqlStage stage : stageManager.getDistributedStagesInTopologicalOrder()) {
                PlanFragment fragment = stage.getFragment();
                BucketToPartition bucketToPartition = getBucketToPartition(fragment, session, partitioningCache);
                for (SqlStage childStage : stageManager.getChildren(stage.getStageId())) {
                    BucketToPartition existing = result.putIfAbsent(childStage.getFragment().getId(), bucketToPartition);
                    // all consumers of a shared partitioned output must read the same partitions
                    checkState(
                            existing == null ||
                                    childStage.getFragment().getOutputPartitioningScheme().getPartitioning().getHandle().equals(FIXED_BROADCAST_DISTRIBUTION) ||
                                    Arrays.equals(existing.bucketToPartition(), bucketToPartition.bucketToPartition()),
                            "Consumers of fragment %s use different partitioning",
                            childStage.getFragment().getId());
                }
            }
            return ImmutableMap.copyOf(result);
        }

        private static BucketToPartition getBucketToPartition(PlanFragment fragment, Session session, Function<PartitioningKey, NodePartitionMap> partitioningCache)
        {
            return getNodePartitionMap(fragment, session, partitioningCache)
                    .map(NodePartitionMap::getBucketToPartition)
                    .orElse(SINGLE_PARTITION);
        }

        /// The number of partitions the stage's input exchanges partition rows into, one per task, for a stage with
        /// system partitioning whose tasks are the partitions of its [NodePartitionMap]. The coordinator chooses it
        /// when it schedules the stage, so its tasks learn it from their fragment.
        @VisibleForTesting
        static OptionalInt getInputPartitionCount(PlanFragment fragment, Session session, Function<PartitioningKey, NodePartitionMap> partitioningCache)
        {
            if (!(fragment.getPartitioning().getConnectorHandle() instanceof SystemPartitioningHandle)) {
                return OptionalInt.empty();
            }
            return getNodePartitionMap(fragment, session, partitioningCache)
                    .map(nodePartitionMap -> OptionalInt.of(nodePartitionMap.getPartitionToNode().size()))
                    .orElse(OptionalInt.empty());
        }

        private static Optional<NodePartitionMap> getNodePartitionMap(PlanFragment fragment, Session session, Function<PartitioningKey, NodePartitionMap> partitioningCache)
        {
            PartitioningHandle partitioningHandle = fragment.getPartitioning();
            if (partitioningHandle.equals(SOURCE_DISTRIBUTION) || partitioningHandle.equals(SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION)) {
                return Optional.empty();
            }
            if (searchFrom(fragment.getRoot()).where(node -> node instanceof TableScanNode).matches() &&
                    fragment.getRemoteSourceNodes().stream().allMatch(node -> node.getExchangeType() == REPLICATE)) {
                return Optional.empty();
            }
            NodePartitionMap nodePartitionMap = partitioningCache.apply(new PartitioningKey(partitioningHandle, getFragmentMaxPartitionCount(session, fragment)));
            List<InternalNode> partitionToNode = nodePartitionMap.getPartitionToNode();
            // todo this should asynchronously wait a standard timeout period before failing
            checkCondition(!partitionToNode.isEmpty(), NO_NODES_AVAILABLE, "No worker nodes available");
            return Optional.of(nodePartitionMap);
        }

        private static Map<PlanFragmentId, PipelinedOutputBufferManager> createOutputBufferManagers(
                Map<PlanFragmentId, PipelinedOutputBufferManager> outputBuffersForStagesConsumedByCoordinator,
                StageManager stageManager,
                Map<PlanFragmentId, BucketToPartition> bucketToPartitionMap,
                ExchangeConsumers exchangeConsumers)
        {
            Map<PlanFragmentId, PipelinedOutputBufferManager> result = new HashMap<>(outputBuffersForStagesConsumedByCoordinator);
            for (SqlStage parentStage : stageManager.getDistributedStagesInTopologicalOrder()) {
                for (SqlStage childStage : stageManager.getChildren(parentStage.getStageId())) {
                    if (writesCheckpoint(childStage.getFragment())) {
                        continue;
                    }
                    PlanFragmentId fragmentId = childStage.getFragment().getId();
                    int consumerCount = exchangeConsumers.getConsumerCount(fragmentId);
                    if (result.containsKey(fragmentId)) {
                        // the output buffer manager of a fragment with several consumers is created for its first consumer
                        checkState(consumerCount > 1, "Duplicate output buffer manager for fragment %s", fragmentId);
                        continue;
                    }
                    PartitioningHandle partitioningHandle = childStage.getFragment().getOutputPartitioningScheme().getPartitioning().getHandle();

                    PipelinedOutputBufferManager outputBufferManager;
                    if (partitioningHandle.equals(FIXED_BROADCAST_DISTRIBUTION)) {
                        outputBufferManager = new BroadcastPipelinedOutputBufferManager(consumerCount);
                    }
                    else if (partitioningHandle.equals(SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION)) {
                        checkState(consumerCount == 1, "Scaled writer output cannot be shared");
                        outputBufferManager = new ScaledPipelinedOutputBufferManager();
                    }
                    else {
                        int partitionCount = Ints.max(getRequiredBucketToPartition(bucketToPartitionMap, fragmentId).bucketToPartition()) + 1;
                        outputBufferManager = new PartitionedPipelinedOutputBufferManager(partitioningHandle, partitionCount, consumerCount);
                    }
                    result.put(fragmentId, outputBufferManager);
                }
            }
            return ImmutableMap.copyOf(result);
        }

        private static BucketToPartition getRequiredBucketToPartition(Map<PlanFragmentId, BucketToPartition> bucketToPartitionMap, PlanFragmentId fragmentId)
        {
            BucketToPartition bucketToPartition = bucketToPartitionMap.get(fragmentId);
            checkState(bucketToPartition != null, "bucketToPartition is missing for fragment: %s", fragmentId);
            return bucketToPartition;
        }

        private static StageScheduler createStageScheduler(
                QueryStateMachine queryStateMachine,
                StageExecution stageExecution,
                SplitSourceFactory splitSourceFactory,
                Supplier<List<StageExecution>> childStageExecutions,
                OptionalInt checkpointWriterCount,
                Function<PartitioningKey, NodePartitionMap> partitioningCache,
                NodeScheduler nodeScheduler,
                NodePartitioningManager nodePartitioningManager,
                int splitBatchSize,
                DynamicFilterService dynamicFilterService,
                ScheduledExecutorService executor,
                TableExecuteContextManager tableExecuteContextManager)
        {
            Session session = queryStateMachine.getSession();
            Span stageSpan = stageExecution.getStageSpan();
            PlanFragment fragment = stageExecution.getFragment();
            PartitioningHandle partitioningHandle = fragment.getPartitioning();
            int partitionCount = getFragmentMaxPartitionCount(session, fragment);
            Map<PlanNodeId, SplitSource> splitSources = splitSourceFactory.createSplitSources(session, stageSpan, fragment);
            if (!splitSources.isEmpty()) {
                queryStateMachine.addStateChangeListener(new StateChangeListener<>()
                {
                    private final AtomicReference<Collection<SplitSource>> splitSourcesReference = new AtomicReference<>(splitSources.values());

                    @Override
                    public void stateChanged(QueryState newState)
                    {
                        if (newState.isDone()) {
                            // ensure split sources are closed and release memory
                            Collection<SplitSource> sources = splitSourcesReference.getAndSet(null);
                            if (sources != null) {
                                closeSplitSources(sources);
                            }
                        }
                    }
                });
            }

            if (partitioningHandle.equals(SOURCE_DISTRIBUTION)) {
                // nodes are selected dynamically based on the constraints of the splits and the system load
                if (splitSources.size() == 1) {
                    Entry<PlanNodeId, SplitSource> entry = getOnlyElement(splitSources.entrySet());
                    PlanNodeId planNodeId = entry.getKey();
                    SplitSource splitSource = entry.getValue();
                    NodeSelector nodeSelector = nodeScheduler.createNodeSelector(session);
                    SplitPlacementPolicy placementPolicy = new DynamicSplitPlacementPolicy(nodeSelector, stageExecution::getAllTasks);

                    return newSourcePartitionedSchedulerAsStageScheduler(
                            stageExecution,
                            planNodeId,
                            splitSource,
                            placementPolicy,
                            splitBatchSize,
                            dynamicFilterService,
                            tableExecuteContextManager,
                            () -> childStageExecutions.get().stream().anyMatch(StageExecution::isAnyTaskBlocked));
                }
                Set<CatalogHandle> allCatalogHandles = splitSources.values()
                        .stream()
                        .map(SplitSource::getCatalogHandle)
                        .filter(catalog -> !catalog.getType().isInternal())
                        .collect(toImmutableSet());
                checkState(allCatalogHandles.size() <= 1, "table scans that are within one stage should read from same catalog");

                NodeSelector nodeSelector = nodeScheduler.createNodeSelector(session);
                return new MultiSourcePartitionedScheduler(
                        stageExecution,
                        splitSources,
                        new DynamicSplitPlacementPolicy(nodeSelector, stageExecution::getAllTasks),
                        splitBatchSize,
                        dynamicFilterService,
                        tableExecuteContextManager,
                        () -> childStageExecutions.get().stream().anyMatch(StageExecution::isAnyTaskBlocked));
            }

            if (checkpointWriterCount.isPresent()) {
                List<InternalNode> nodes = nodeScheduler.createNodeSelector(session).selectRandomNodes(checkpointWriterCount.orElseThrow());
                checkCondition(!nodes.isEmpty(), NO_NODES_AVAILABLE, "No worker nodes available");
                // each task has its share of the checkpoint, also when there are fewer nodes now
                return new FixedCountScheduler(stageExecution, repeatNodes(nodes, checkpointWriterCount.orElseThrow()));
            }

            if (partitioningHandle.equals(SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION)) {
                Supplier<Collection<TaskStatus>> sourceTasksProvider = () -> childStageExecutions.get().stream()
                        .map(StageExecution::getTaskStatuses)
                        .flatMap(List::stream)
                        .collect(toImmutableList());
                Supplier<Collection<TaskStatus>> writerTasksProvider = stageExecution::getTaskStatuses;

                ScaledWriterScheduler scheduler = new ScaledWriterScheduler(
                        stageExecution,
                        sourceTasksProvider,
                        writerTasksProvider,
                        nodeScheduler.createNodeSelector(session),
                        executor,
                        getWriterScalingMinDataProcessed(session),
                        partitionCount);

                whenAllStages(childStageExecutions.get(), StageExecution.State::isDone)
                        .addListener(scheduler::finish, directExecutor());

                return scheduler;
            }

            if (splitSources.isEmpty()) {
                // all sources are remote
                NodePartitionMap nodePartitionMap = partitioningCache.apply(new PartitioningKey(partitioningHandle, partitionCount));
                List<InternalNode> partitionToNode = nodePartitionMap.getPartitionToNode();
                // todo this should asynchronously wait a standard timeout period before failing
                checkCondition(!partitionToNode.isEmpty(), NO_NODES_AVAILABLE, "No worker nodes available");
                return new FixedCountScheduler(stageExecution, partitionToNode);
            }

            // contains local source
            List<PlanNodeId> schedulingOrder = fragment.getPartitionedSources();

            BucketNodeMap bucketNodeMap;
            List<InternalNode> stageNodeList;
            if (fragment.getRemoteSourceNodes().stream().allMatch(node -> node.getExchangeType() == REPLICATE)) {
                // no remote source
                bucketNodeMap = nodePartitioningManager.getBucketNodeMap(session, partitioningHandle, partitionCount);
                stageNodeList = bucketNodeMap.getDistinctNodes();
            }
            else {
                // remote source requires nodePartitionMap
                NodePartitionMap nodePartitionMap = partitioningCache.apply(new PartitioningKey(partitioningHandle, partitionCount));
                stageNodeList = nodePartitionMap.getPartitionToNode();
                bucketNodeMap = nodePartitionMap.asBucketNodeMap();
            }

            return new FixedSourcePartitionedScheduler(
                    stageExecution,
                    splitSources,
                    schedulingOrder,
                    stageNodeList,
                    bucketNodeMap,
                    splitBatchSize,
                    nodeScheduler.createNodeSelector(session),
                    dynamicFilterService,
                    tableExecuteContextManager);
        }

        private static int getFragmentMaxPartitionCount(Session session, PlanFragment fragment)
        {
            return fragment.getPartitionCount().orElseGet(() -> PlanNodeSearcher.searchFrom(fragment.getRoot())
                    .whereIsInstanceOfAny(TableWriterNode.class)
                    .matches() ? getMaxWriterTaskCount(session) : getMaxHashPartitionCount(session));
        }

        private static void closeSplitSources(Collection<SplitSource> splitSources)
        {
            for (SplitSource source : splitSources) {
                try {
                    source.close();
                }
                catch (Throwable t) {
                    log.warn(t, "Error closing split source");
                }
            }
        }

        private static ListenableFuture<Void> whenAllStages(Collection<StageExecution> stages, Predicate<StageExecution.State> predicate)
        {
            checkArgument(!stages.isEmpty(), "stages is empty");
            Set<StageId> stageIds = stages.stream()
                    .map(StageExecution::getStageId)
                    .collect(toCollection(Sets::newConcurrentHashSet));
            SettableFuture<Void> future = SettableFuture.create();

            for (StageExecution stageExecution : stages) {
                stageExecution.addStateChangeListener(state -> {
                    if (predicate.test(state) && stageIds.remove(stageExecution.getStageId()) && stageIds.isEmpty()) {
                        future.set(null);
                    }
                });
            }

            return future;
        }

        private DistributedStagesScheduler(
                DistributedStagesSchedulerStateMachine stateMachine,
                QueryStateMachine queryStateMachine,
                SplitSchedulerStats schedulerStats,
                StageManager stageManager,
                ExecutionPolicy executionPolicy,
                Map<StageId, StageScheduler> stageSchedulers,
                Map<StageId, StageExecution> stageExecutions,
                DynamicFilterService dynamicFilterService,
                RuntimeConstraintService runtimeConstraintService,
                StageExecutionFactory stageExecutionFactory,
                Function<StageExecution, StageScheduler> stageSchedulerFactory,
                Optional<AdaptiveJoinStages> adaptiveJoin,
                Span schedulerSpan)
        {
            this.stateMachine = requireNonNull(stateMachine, "stateMachine is null");
            this.queryStateMachine = requireNonNull(queryStateMachine, "queryStateMachine is null");
            this.schedulerStats = requireNonNull(schedulerStats, "schedulerStats is null");
            this.stageManager = requireNonNull(stageManager, "stageManager is null");
            this.executionPolicy = requireNonNull(executionPolicy, "executionPolicy is null");
            this.stageSchedulers = ImmutableMap.copyOf(requireNonNull(stageSchedulers, "stageSchedulers is null"));
            this.stageExecutions = ImmutableMap.copyOf(requireNonNull(stageExecutions, "stageExecutions is null"));
            this.dynamicFilterService = requireNonNull(dynamicFilterService, "dynamicFilterService is null");
            this.runtimeConstraintService = requireNonNull(runtimeConstraintService, "runtimeConstraintService is null");
            this.stageExecutionFactory = requireNonNull(stageExecutionFactory, "stageExecutionFactory is null");
            this.stageSchedulerFactory = requireNonNull(stageSchedulerFactory, "stageSchedulerFactory is null");
            this.adaptiveJoin = requireNonNull(adaptiveJoin, "adaptiveJoin is null");
            this.schedulerSpan = requireNonNull(schedulerSpan, "schedulerSpan is null");
            this.executionSchedule = executionPolicy.createExecutionSchedule(stageExecutions.values());
        }

        private void initialize()
        {
            stageExecutions.values().forEach(this::cancelChildrenWithStage);
            for (StageExecution stageExecution : stageExecutions.values()) {
                // The stages of an adaptive join count only once it is known which of them run
                if (!isWaitingForAdaptiveJoin(stageExecution)) {
                    trackStage(stageExecution);
                }
            }
        }

        private void cancelChildrenWithStage(StageExecution stageExecution)
        {
            for (SqlStage childStage : stageManager.getChildren(stageExecution.getStageId())) {
                if (writesCheckpoint(childStage.getFragment())) {
                    // the stage is done
                    continue;
                }
                StageExecution childStageExecution = getStageExecution(childStage);
                List<StageExecution> consumers = stageManager.getParents(childStage.getStageId()).stream()
                        .map(this::getStageExecution)
                        .collect(toImmutableList());
                // cancel the child stage once none of its consumers needs more input
                stageExecution.addStateChangeListener(_ -> {
                    if (consumers.stream().allMatch(consumer -> consumer.getState() == FLUSHING || consumer.getState().isDone())) {
                        cancel(childStageExecution);
                    }
                });
            }
        }

        private StageExecution getStageExecution(SqlStage stage)
        {
            return requireNonNull(stageExecutions.get(stage.getStageId()), () -> "stage execution not found for stage: " + stage);
        }

        private void trackStage(StageExecution stageExecution)
        {
            stageExecution.addStateChangeListener(state -> {
                // A stage that finished without tasks never delivers its dynamic filters, so they resolve as all.
                // A stage that finished with tasks may still deliver them, because the coordinator fetches them after
                // the tasks finish. A stage that failed, was aborted or was canceled leaves its dynamic filters pending:
                // a failure ends the attempt, and a canceled stage cancels itself and every stage below it, where every
                // scan consuming its filters runs, so the scans stop waiting when their split sources close, without
                // enumerating splits.
                if (state == FINISHED && stageExecution.getAllTasks().isEmpty()) {
                    dynamicFilterService.abandonStageDynamicFilters(
                            queryStateMachine.getQueryId(),
                            stageExecution.getAttemptId(),
                            stageExecution.getFragment().getId());
                }
                if (stateMachine.getState().isDone()) {
                    return;
                }
                int numberOfTasks = stageExecution.getAllTasks().size();
                if (!state.canScheduleMoreTasks()) {
                    dynamicFilterService.stageCannotScheduleMoreTasks(stageExecution.getStageId(), stageExecution.getAttemptId(), numberOfTasks);
                    runtimeConstraintService.stageCannotScheduleMoreTasks(stageExecution.getStageId(), numberOfTasks);
                }
                if (state == FAILED) {
                    RuntimeException failureCause = stageExecution.getFailureCause()
                            .map(ExecutionFailureInfo::toException)
                            .orElseGet(() -> new VerifyException(format("stage execution for stage %s is failed by failure cause is not present", stageExecution.getStageId())));
                    fail(failureCause, Optional.of(stageExecution.getStageId()));
                }
                else if (state.isDone()) {
                    finishedStages.add(stageExecution.getStageId());
                    if (finishedStages.containsAll(stageExecutions.keySet())) {
                        stateMachine.transitionToFinished();
                    }
                }
            });
        }

        private boolean isWaitingForAdaptiveJoin(StageExecution stageExecution)
        {
            return adaptiveJoin.isPresent() && !adaptiveJoinStarted && adaptiveJoin.get().isJoinOrProbe(stageExecution);
        }

        public void schedule()
        {
            checkState(started.compareAndSet(false, true), "already started");

            try (SetThreadName _ = new SetThreadName("Query-" + queryStateMachine.getQueryId())) {
                stageSchedulers.values().forEach(StageScheduler::start);
                long sliceStart = System.nanoTime();
                while (!executionSchedule.isFinished()) {
                    if (adaptiveJoin.isPresent() && !adaptiveJoinStarted && adaptiveJoin.get().isChosen()) {
                        startAdaptiveJoin(adaptiveJoin.get());
                    }
                    List<ListenableFuture<Void>> blockedStages = new ArrayList<>();
                    StagesScheduleResult stagesScheduleResult = executionSchedule.getStagesToSchedule();
                    for (StageExecution stageExecution : stagesScheduleResult.getStagesToSchedule()) {
                        if (isWaitingForAdaptiveJoin(stageExecution)) {
                            blockedStages.add(adaptiveJoin.get().whenChosen());
                            continue;
                        }
                        stageExecution.beginScheduling();

                        // perform some scheduling work
                        ScheduleResult result = stageSchedulers.get(stageExecution.getStageId())
                                .schedule();

                        if (stateMachine.getState() == DistributedStagesSchedulerState.PLANNED && stageExecution.getAllTasks().size() > 0) {
                            stateMachine.transitionToRunning();
                        }

                        // modify parent and children based on the results of the scheduling
                        if (result.isFinished()) {
                            stageExecution.schedulingComplete();
                        }
                        else if (!result.getBlocked().isDone()) {
                            blockedStages.add(result.getBlocked());
                        }
                        schedulerStats.getSplitsScheduledPerIteration().add(result.getSplitsScheduled());
                        if (result.getBlockedReason().isPresent()) {
                            switch (result.getBlockedReason().get()) {
                                case WRITER_SCALING -> {
                                    // no-op
                                }
                                case WAITING_FOR_SOURCE -> schedulerStats.getWaitingForSource().update(1);
                                case SPLIT_QUEUES_FULL -> schedulerStats.getSplitQueuesFull().update(1);
                                default -> throw new UnsupportedOperationException("Unknown blocked reason: " + result.getBlockedReason().get());
                            }
                        }
                    }

                    // wait for a state change and then schedule again
                    if (!blockedStages.isEmpty()) {
                        ImmutableList.Builder<ListenableFuture<Void>> futures = ImmutableList.builder();
                        futures.addAll(blockedStages);
                        // allow for schedule to resume scheduling (e.g. when some active stage completes
                        // and dependent stages can be started)
                        if (blockedStages.size() == stagesScheduleResult.getStagesToSchedule().size()) {
                            stagesScheduleResult.getRescheduleFuture().ifPresent(futures::add);
                            try (TimeStat.BlockTimer _ = schedulerStats.getSleepTime().time()) {
                                tryGetFutureValue(whenAnyComplete(futures.build()), 1, SECONDS);
                            }
                            sliceStart = System.nanoTime();
                        }
                        for (ListenableFuture<Void> blockedStage : blockedStages) {
                            blockedStage.cancel(true);
                        }
                    }

                    // Virtual threads are not preempted, so yield after a slice of continuous work
                    if (System.nanoTime() - sliceStart >= MILLISECONDS.toNanos(10)) {
                        Thread.yield();
                        sliceStart = System.nanoTime();
                    }
                }

                if (adaptiveJoin.isPresent() && !adaptiveJoinStarted) {
                    // The schedule ends without the join only if its stage is canceled
                    startAdaptiveJoin(adaptiveJoin.get());
                }

                for (StageExecution stageExecution : stageExecutions.values()) {
                    StageExecution.State state = stageExecution.getState();
                    if (state != SCHEDULED && state != RUNNING && state != FLUSHING && !state.isDone()) {
                        throw new TrinoException(GENERIC_INTERNAL_ERROR, format("Scheduling is complete, but stage %s is in state %s", stageExecution.getStageId(), state));
                    }
                }
            }
            catch (Throwable t) {
                fail(t, Optional.empty());
            }
            finally {
                for (StageScheduler scheduler : stageSchedulers.values()) {
                    try {
                        scheduler.close();
                    }
                    catch (Throwable t) {
                        fail(t, Optional.empty());
                    }
                }
            }
        }

        /**
         * Start the stages of the plan that an adaptive join chose. Runs once, on the scheduling thread, without any locks.
         */
        private void startAdaptiveJoin(AdaptiveJoinStages join)
        {
            adaptiveJoinStarted = true;
            AdaptiveJoinPlan plan = join.getPlan();
            Optional<DistributionType> distribution = join.getChoice();
            boolean broadcast = distribution.equals(Optional.of(REPLICATED));
            if (distribution.isEmpty() || (broadcast && !stageManager.changePlan(plan.broadcastPlan(), plan.joinFragmentId(), plan.probeFragmentId()))) {
                // The stage above does not need the join, or the query is ending, so only pass on that its stages ended
                join.getJoin().cancel();
                join.getProbe().cancel();
                trackStage(join.getJoin());
                trackStage(join.getProbe());
                join.connectPartitioned();
                return;
            }

            String outcome = "unchanged";
            if (distribution.get() != plan.plannedDistribution()) {
                outcome = broadcast ? "promoted" : "fell_back";
            }
            log.debug("Adaptive join %s of query %s: %s", plan.joinId(), queryStateMachine.getQueryId(), outcome);
            schedulerSpan.setAttribute(TrinoAttributes.ADAPTIVE_JOIN, outcome);

            List<StageExecution> joinStages;
            if (broadcast) {
                joinStages = ImmutableList.of(replaceWithBroadcastJoin(join));
                join.chooseBroadcast();
            }
            else {
                joinStages = ImmutableList.of(join.getJoin(), join.getProbe());
                joinStages.forEach(this::trackStage);
                join.choosePartitioned();
            }

            for (StageExecution stageExecution : joinStages) {
                StageScheduler scheduler = stageSchedulerFactory.apply(stageExecution);
                // Add each one at once, so that it is closed if a later one fails
                stageSchedulers = ImmutableMap.<StageId, StageScheduler>builder()
                        .putAll(stageSchedulers)
                        .put(stageExecution.getStageId(), scheduler)
                        .buildOrThrow();
                scheduler.start();
            }
        }

        private StageExecution replaceWithBroadcastJoin(AdaptiveJoinStages join)
        {
            AdaptiveJoinPlan plan = join.getPlan();
            SqlStage joinStage = stageManager.get(plan.joinFragmentId());
            // The registered rule waits for all tasks of the join. Change it before the first task or split source uses it.
            dynamicFilterService.registerReplicatedJoins(queryStateMachine.getQueryId(), joinStage.getFragment());

            StageExecution stageExecution = stageExecutionFactory.create(joinStage, join.getJoinOutputListener());
            join.replaceJoin(stageExecution);
            ImmutableMap.Builder<StageId, StageExecution> newStageExecutions = ImmutableMap.builder();
            for (SqlStage stage : stageManager.getDistributedStagesInTopologicalOrder()) {
                newStageExecutions.put(stage.getStageId(), stage == joinStage ? stageExecution : stageExecutions.get(stage.getStageId()));
            }
            stageExecutions = newStageExecutions.buildOrThrow();
            cancelChildrenWithStage(stageExecution);
            trackStage(stageExecution);
            // The stages that are already scheduled leave the new schedule at once
            executionSchedule = executionPolicy.createExecutionSchedule(stageExecutions.values());
            return stageExecution;
        }

        public boolean isCheckpointCanceled()
        {
            return stageExecutions.values().stream()
                    .filter(stageExecution -> writesCheckpoint(stageExecution.getFragment()))
                    .anyMatch(stageExecution -> stageExecution.getState() == CANCELED);
        }

        public void cancelStage(StageId stageId)
        {
            StageExecution stageExecution = stageExecutions.get(stageId);
            if (stageExecution != null) {
                cancel(stageExecution);
            }
        }

        private void cancel(StageExecution stageExecution)
        {
            if (adaptiveJoin.isPresent()) {
                adaptiveJoin.get().cancel(stageExecution);
                return;
            }
            stageExecution.cancel();
        }

        public void cancel()
        {
            stateMachine.transitionToCanceled();
            stageExecutions.values().forEach(StageExecution::cancel);
        }

        public void abort()
        {
            stateMachine.transitionToAborted();
            stageExecutions.values().forEach(StageExecution::abort);
        }

        public void fail(Throwable failureCause, Optional<StageId> failedStageId)
        {
            stateMachine.transitionToFailed(failureCause, failedStageId);
            stageExecutions.values().forEach(StageExecution::abort);
        }

        public void reportTaskFailure(TaskId taskId, Throwable failureCause)
        {
            StageExecution stageExecution = stageExecutions.get(taskId.stageId());
            if (stageExecution == null) {
                return;
            }

            List<RemoteTask> tasks = stageExecution.getAllTasks();
            if (tasks.stream().noneMatch(task -> task.getTaskId().equals(taskId))) {
                return;
            }

            stageExecution.failTask(taskId, failureCause);
            stateMachine.transitionToFailed(failureCause, Optional.of(taskId.stageId()));
            stageExecutions.values().forEach(StageExecution::abort);
        }

        public void addStateChangeListener(StateChangeListener<DistributedStagesSchedulerState> stateChangeListener)
        {
            stateMachine.addStateChangeListener(stateChangeListener);
        }

        public Optional<StageFailureInfo> getFailureCause()
        {
            return stateMachine.getFailureCause();
        }
    }

    private interface StageExecutionFactory
    {
        StageExecution create(SqlStage stage, TaskLifecycleListener taskLifecycleListener);
    }

    private enum DistributedStagesSchedulerState
    {
        PLANNED(false, false),
        RUNNING(false, false),
        FINISHED(true, false),
        CANCELED(true, false),
        ABORTED(true, true),
        FAILED(true, true);

        public static final Set<DistributedStagesSchedulerState> TERMINAL_STATES = Stream.of(DistributedStagesSchedulerState.values()).filter(DistributedStagesSchedulerState::isDone).collect(toImmutableSet());

        private final boolean doneState;
        private final boolean failureState;

        DistributedStagesSchedulerState(boolean doneState, boolean failureState)
        {
            checkArgument(!failureState || doneState, "%s is a non-done failure state", name());
            this.doneState = doneState;
            this.failureState = failureState;
        }

        /**
         * Is this a terminal state.
         */
        public boolean isDone()
        {
            return doneState;
        }

        /**
         * Is this a non-success terminal state.
         */
        public boolean isFailure()
        {
            return failureState;
        }
    }

    private static class DistributedStagesSchedulerStateMachine
    {
        private final QueryId queryId;
        private final StateMachine<DistributedStagesSchedulerState> state;
        private final AtomicReference<StageFailureInfo> failureCause = new AtomicReference<>();

        public DistributedStagesSchedulerStateMachine(QueryId queryId, Executor executor)
        {
            this.queryId = requireNonNull(queryId, "queryId is null");
            requireNonNull(executor, "executor is null");
            state = new StateMachine<>("Distributed stages scheduler", executor, DistributedStagesSchedulerState.PLANNED, DistributedStagesSchedulerState.TERMINAL_STATES);
        }

        public DistributedStagesSchedulerState getState()
        {
            return state.get();
        }

        public boolean transitionToRunning()
        {
            return state.setIf(DistributedStagesSchedulerState.RUNNING, currentState -> !currentState.isDone());
        }

        public boolean transitionToFinished()
        {
            return state.setIf(DistributedStagesSchedulerState.FINISHED, currentState -> !currentState.isDone());
        }

        public boolean transitionToCanceled()
        {
            return state.setIf(DistributedStagesSchedulerState.CANCELED, currentState -> !currentState.isDone());
        }

        public boolean transitionToAborted()
        {
            return state.setIf(DistributedStagesSchedulerState.ABORTED, currentState -> !currentState.isDone());
        }

        public boolean transitionToFailed(Throwable throwable, Optional<StageId> failedStageId)
        {
            requireNonNull(throwable, "throwable is null");

            failureCause.compareAndSet(null, new StageFailureInfo(toFailure(throwable), failedStageId));
            boolean failed = state.setIf(DistributedStagesSchedulerState.FAILED, currentState -> !currentState.isDone());
            if (failed) {
                log.debug(throwable, "Failure in distributed stage for query %s", queryId);
            }
            else {
                log.debug(throwable, "Failure in distributed stage for query %s after finished", queryId);
            }
            return failed;
        }

        public Optional<StageFailureInfo> getFailureCause()
        {
            return Optional.ofNullable(failureCause.get());
        }

        /**
         * Listener is always notified asynchronously using a dedicated notification thread pool so, care should
         * be taken to avoid leaking {@code this} when adding a listener in a constructor. Additionally, it is
         * possible notifications are observed out of order due to the asynchronous execution.
         */
        public void addStateChangeListener(StateChangeListener<DistributedStagesSchedulerState> stateChangeListener)
        {
            state.addStateChangeListener(stateChangeListener);
        }
    }

    private record JoinSkewTaskListener(JoinSkewCoordinator joinSkewCoordinator, TaskLifecycleListener listener)
            implements TaskLifecycleListener
    {
        private JoinSkewTaskListener
        {
            requireNonNull(joinSkewCoordinator, "joinSkewCoordinator is null");
            requireNonNull(listener, "listener is null");
        }

        @Override
        public void taskCreated(PlanFragmentId fragmentId, RemoteTask task)
        {
            listener.taskCreated(fragmentId, task);
            joinSkewCoordinator.taskCreated(fragmentId, task);
        }

        @Override
        public void noMoreTasks(PlanFragmentId fragmentId)
        {
            listener.noMoreTasks(fragmentId);
        }
    }

    private static class TaskLifecycleListenerBridge
            implements TaskLifecycleListener
    {
        private final TaskLifecycleListener listener;

        @GuardedBy("this")
        private final Set<PlanFragmentId> noMoreSourceTasks = new HashSet<>();
        @GuardedBy("this")
        private boolean done;

        private TaskLifecycleListenerBridge(TaskLifecycleListener listener)
        {
            this.listener = requireNonNull(listener, "listener is null");
        }

        @Override
        public synchronized void taskCreated(PlanFragmentId fragmentId, RemoteTask task)
        {
            checkState(!done, "unexpected state");
            listener.taskCreated(fragmentId, task);
        }

        @Override
        public synchronized void noMoreTasks(PlanFragmentId fragmentId)
        {
            checkState(!done, "unexpected state");
            noMoreSourceTasks.add(fragmentId);
        }

        public synchronized void notifyNoMoreSourceTasks()
        {
            checkState(!done, "unexpected state");
            done = true;
            noMoreSourceTasks.forEach(listener::noMoreTasks);
        }
    }

    private static class StageFailureInfo
    {
        private final ExecutionFailureInfo failureInfo;
        private final Optional<StageId> failedStageId;

        private StageFailureInfo(ExecutionFailureInfo failureInfo, Optional<StageId> failedStageId)
        {
            this.failureInfo = requireNonNull(failureInfo, "failureInfo is null");
            this.failedStageId = requireNonNull(failedStageId, "failedStageId is null");
        }

        public ExecutionFailureInfo getFailureInfo()
        {
            return failureInfo;
        }

        public Optional<StageId> getFailedStageId()
        {
            return failedStageId;
        }
    }

    record PartitioningKey(PartitioningHandle handle, int partitionCount)
    {
        public PartitioningKey(PartitioningHandle handle, int partitionCount)
        {
            this.handle = requireNonNull(handle, "handle cannot be null");
            this.partitionCount = partitionCount;
        }
    }
}
