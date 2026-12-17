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
package io.trino.execution.scheduler.faulttolerant;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Stopwatch;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.HashMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.LinkedListMultimap;
import com.google.common.collect.ListMultimap;
import com.google.common.collect.Multimaps;
import com.google.common.collect.SetMultimap;
import com.google.common.collect.Sets;
import com.google.common.io.Closer;
import com.google.common.primitives.ImmutableLongArray;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.google.errorprone.annotations.CheckReturnValue;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.trino.Session;
import io.trino.cost.RuntimeInfoProvider;
import io.trino.cost.StaticRuntimeInfoProvider;
import io.trino.exchange.ExchangeContextInstance;
import io.trino.exchange.ExchangeMetricsCollector;
import io.trino.exchange.SpoolingExchangeInput;
import io.trino.execution.BasicStageStats;
import io.trino.execution.BasicStagesInfo;
import io.trino.execution.ExecutionFailureInfo;
import io.trino.execution.NodeTaskMap;
import io.trino.execution.QueryState;
import io.trino.execution.QueryStateMachine;
import io.trino.execution.RemoteTask;
import io.trino.execution.RemoteTaskFactory;
import io.trino.execution.SqlStage;
import io.trino.execution.SqlStage.LocalExchangeBucketCountProvider;
import io.trino.execution.StageId;
import io.trino.execution.StageInfo;
import io.trino.execution.StageState;
import io.trino.execution.StagesInfo;
import io.trino.execution.StateMachine.StateChangeListener;
import io.trino.execution.TableInfo;
import io.trino.execution.TaskId;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStatus;
import io.trino.execution.buffer.OutputBufferStatus;
import io.trino.execution.buffer.SpoolingOutputBuffers;
import io.trino.execution.buffer.SpoolingOutputStats;
import io.trino.execution.resourcegroups.IndexedPriorityQueue;
import io.trino.execution.scheduler.OutputDataSizeEstimate;
import io.trino.execution.scheduler.QueryScheduler;
import io.trino.execution.scheduler.SplitSchedulerStats;
import io.trino.execution.scheduler.TaskExecutionStats;
import io.trino.execution.scheduler.faulttolerant.ExchangeFailureClassifier.ExchangeFailureKind;
import io.trino.execution.scheduler.faulttolerant.NodeAllocator.NodeLease;
import io.trino.execution.scheduler.faulttolerant.OutputStatsEstimator.OutputStatsEstimateResult;
import io.trino.execution.scheduler.faulttolerant.PartitionMemoryEstimator.MemoryRequirements;
import io.trino.execution.scheduler.faulttolerant.SplitAssigner.AssignmentResult;
import io.trino.execution.scheduler.faulttolerant.SplitAssigner.Partition;
import io.trino.execution.scheduler.faulttolerant.SplitAssigner.PartitionUpdate;
import io.trino.metadata.Metadata;
import io.trino.metadata.Split;
import io.trino.node.InternalNode;
import io.trino.node.InternalNodeManager;
import io.trino.operator.RetryPolicy;
import io.trino.server.DynamicFilterService;
import io.trino.spi.ErrorCode;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spi.exchange.Exchange;
import io.trino.spi.exchange.ExchangeContext;
import io.trino.spi.exchange.ExchangeId;
import io.trino.spi.exchange.ExchangeManager;
import io.trino.spi.exchange.ExchangeSinkHandle;
import io.trino.spi.exchange.ExchangeSinkInstanceHandle;
import io.trino.spi.exchange.ExchangeSourceHandle;
import io.trino.spi.exchange.ExchangeSourceOutputSelector;
import io.trino.split.RemoteSplit;
import io.trino.sql.planner.AdaptivePlanner;
import io.trino.sql.planner.NodePartitioningManager;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.SubPlan;
import io.trino.sql.planner.optimizations.PlanNodeSearcher;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.tracing.TrinoAttributes;
import io.trino.util.Failures;
import it.unimi.dsi.fastutil.ints.Int2ObjectMap;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.ints.IntOpenHashSet;
import it.unimi.dsi.fastutil.ints.IntSet;
import jakarta.annotation.Nullable;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.ref.SoftReference;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.IntConsumer;
import java.util.function.Supplier;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionMaxPartitionCount;
import static io.trino.SystemSessionProperties.getMaxTasksWaitingForExecutionPerQuery;
import static io.trino.SystemSessionProperties.getMaxTasksWaitingForNodePerQuery;
import static io.trino.SystemSessionProperties.getRetryDelayScaleFactor;
import static io.trino.SystemSessionProperties.getRetryInitialDelay;
import static io.trino.SystemSessionProperties.getRetryMaxDelay;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static io.trino.SystemSessionProperties.getTaskRetryAttemptsPerTask;
import static io.trino.SystemSessionProperties.isFaultTolerantExecutionAdaptiveQueryPlanningEnabled;
import static io.trino.SystemSessionProperties.isFaultTolerantExecutionStageEstimationForEagerParentEnabled;
import static io.trino.execution.BasicStageStats.aggregateFaultTolerantBasicStageStats;
import static io.trino.execution.StageState.ABORTED;
import static io.trino.execution.StageState.PLANNED;
import static io.trino.execution.resourcegroups.IndexedPriorityQueue.PriorityOrdering.LOW_TO_HIGH;
import static io.trino.execution.scheduler.ErrorCodes.isOutOfMemoryError;
import static io.trino.execution.scheduler.Exchanges.getAllSourceHandles;
import static io.trino.execution.scheduler.SchedulingUtils.canStream;
import static io.trino.execution.scheduler.faulttolerant.ExchangeFailureClassifier.ExchangeFailureKind.TRANSIENT;
import static io.trino.execution.scheduler.faulttolerant.ExchangeFailureClassifier.classify;
import static io.trino.execution.scheduler.faulttolerant.TaskExecutionClass.EAGER_SPECULATIVE;
import static io.trino.execution.scheduler.faulttolerant.TaskExecutionClass.SPECULATIVE;
import static io.trino.execution.scheduler.faulttolerant.TaskExecutionClass.STANDARD;
import static io.trino.operator.ExchangeOperator.REMOTE_CATALOG_HANDLE;
import static io.trino.operator.RetryPolicy.TASK;
import static io.trino.spi.ErrorType.EXTERNAL;
import static io.trino.spi.ErrorType.INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.EXCEEDED_TIME_LIMIT;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.REMOTE_HOST_GONE;
import static io.trino.spi.StandardErrorCode.USER_CANCELED;
import static io.trino.spi.exchange.Exchange.SourceHandlesDeliveryMode.EAGER;
import static io.trino.sql.planner.SystemPartitioningHandle.COORDINATOR_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.TopologicalOrderSubPlanVisitor.sortPlanInTopologicalOrder;
import static io.trino.tracing.TrinoAttributes.FAILURE_MESSAGE;
import static io.trino.util.Failures.toFailure;
import static java.lang.Math.clamp;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.round;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.util.Collections.unmodifiableCollection;
import static java.util.Collections.unmodifiableSet;
import static java.util.Map.Entry.comparingByKey;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.function.Function.identity;

public class EventDrivenFaultTolerantQueryScheduler
        implements QueryScheduler
{
    @VisibleForTesting
    public static final Duration NO_FINAL_TASK_INFO_CHECK_INTERVAL = new Duration(1, MINUTES);

    private static final Logger log = Logger.get(EventDrivenFaultTolerantQueryScheduler.class);

    private final QueryStateMachine queryStateMachine;
    private final Metadata metadata;
    private final RemoteTaskFactory remoteTaskFactory;
    private final TaskDescriptorStorage taskDescriptorStorage;
    private final EventDrivenTaskSourceFactory taskSourceFactory;
    private final boolean summarizeTaskInfo;
    private final NodeTaskMap nodeTaskMap;
    private final ExecutorService queryExecutor;
    private final ScheduledExecutorService scheduledExecutorService;
    private final Tracer tracer;
    private final SplitSchedulerStats schedulerStats;
    private final PartitionMemoryEstimatorFactory memoryEstimatorFactory;
    private final OutputStatsEstimatorFactory outputStatsEstimatorFactory;
    private final NodePartitioningManager nodePartitioningManager;
    private final ExchangeManager exchangeManager;
    private final ExchangeMetricsCollector exchangeMetricsCollector;
    private final NodeAllocatorService nodeAllocatorService;
    private final InternalNodeManager nodeManager;
    private final DynamicFilterService dynamicFilterService;
    private final TaskExecutionStats taskExecutionStats;
    private final Optional<AdaptivePlanner> adaptivePlanner;
    private final StageExecutionStats stageExecutionStats;
    private final SubPlan originalPlan;
    private final boolean stageEstimationForEagerParentEnabled;

    private final StageRegistry stageRegistry;

    @GuardedBy("this")
    private boolean started;
    @GuardedBy("this")
    private Scheduler scheduler;

    public EventDrivenFaultTolerantQueryScheduler(
            QueryStateMachine queryStateMachine,
            Metadata metadata,
            RemoteTaskFactory remoteTaskFactory,
            TaskDescriptorStorage taskDescriptorStorage,
            EventDrivenTaskSourceFactory taskSourceFactory,
            boolean summarizeTaskInfo,
            NodeTaskMap nodeTaskMap,
            ExecutorService queryExecutor,
            ScheduledExecutorService scheduledExecutorService,
            Tracer tracer,
            SplitSchedulerStats schedulerStats,
            PartitionMemoryEstimatorFactory memoryEstimatorFactory,
            OutputStatsEstimatorFactory outputStatsEstimatorFactory,
            NodePartitioningManager nodePartitioningManager,
            ExchangeManager exchangeManager,
            ExchangeMetricsCollector exchangeMetricsCollector,
            NodeAllocatorService nodeAllocatorService,
            InternalNodeManager nodeManager,
            DynamicFilterService dynamicFilterService,
            TaskExecutionStats taskExecutionStats,
            AdaptivePlanner adaptivePlanner,
            StageExecutionStats stageExecutionStats,
            SubPlan originalPlan)
    {
        this.queryStateMachine = requireNonNull(queryStateMachine, "queryStateMachine is null");
        RetryPolicy retryPolicy = getRetryPolicy(queryStateMachine.getSession());
        verify(retryPolicy == TASK, "unexpected retry policy: %s", retryPolicy);
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.remoteTaskFactory = requireNonNull(remoteTaskFactory, "remoteTaskFactory is null");
        this.taskDescriptorStorage = requireNonNull(taskDescriptorStorage, "taskDescriptorStorage is null");
        this.taskSourceFactory = requireNonNull(taskSourceFactory, "taskSourceFactory is null");
        this.summarizeTaskInfo = summarizeTaskInfo;
        this.nodeTaskMap = requireNonNull(nodeTaskMap, "nodeTaskMap is null");
        this.queryExecutor = requireNonNull(queryExecutor, "queryExecutor is null");
        this.scheduledExecutorService = requireNonNull(scheduledExecutorService, "scheduledExecutorService is null");
        this.tracer = requireNonNull(tracer, "tracer is null");
        this.schedulerStats = requireNonNull(schedulerStats, "schedulerStats is null");
        this.memoryEstimatorFactory = requireNonNull(memoryEstimatorFactory, "memoryEstimatorFactory is null");
        this.outputStatsEstimatorFactory = requireNonNull(outputStatsEstimatorFactory, "outputStatsEstimatorFactory is null");
        this.nodePartitioningManager = requireNonNull(nodePartitioningManager, "partitioningSchemeFactory is null");
        this.exchangeManager = requireNonNull(exchangeManager, "exchangeManager is null");
        this.exchangeMetricsCollector = requireNonNull(exchangeMetricsCollector, "exchangeMetricsCollector is null");
        this.nodeAllocatorService = requireNonNull(nodeAllocatorService, "nodeAllocatorService is null");
        this.nodeManager = requireNonNull(nodeManager, "nodeManager is null");
        this.dynamicFilterService = requireNonNull(dynamicFilterService, "dynamicFilterService is null");
        this.taskExecutionStats = requireNonNull(taskExecutionStats, "taskExecutionStats is null");
        this.adaptivePlanner = isFaultTolerantExecutionAdaptiveQueryPlanningEnabled(queryStateMachine.getSession()) ?
                Optional.of(requireNonNull(adaptivePlanner, "adaptivePlanner is null")) :
                Optional.empty();
        this.originalPlan = requireNonNull(originalPlan, "originalPlan is null");
        this.stageExecutionStats = requireNonNull(stageExecutionStats, "stageExecutionStats is null");

        this.stageEstimationForEagerParentEnabled = isFaultTolerantExecutionStageEstimationForEagerParentEnabled(queryStateMachine.getSession());

        stageRegistry = new StageRegistry(queryStateMachine, metadata, originalPlan);
    }

    @Override
    public synchronized void start()
    {
        checkState(!started, "already started");
        started = true;

        if (queryStateMachine.isDone()) {
            return;
        }

        taskDescriptorStorage.initialize(queryStateMachine.getQueryId());
        queryStateMachine.addStateChangeListener(state -> {
            if (state.isDone()) {
                taskDescriptorStorage.destroy(queryStateMachine.getQueryId());
            }
        });

        // when query is done, attempt to transition query to "final query info ready"
        queryStateMachine.addStateChangeListener(state -> {
            if (!state.isDone()) {
                return;
            }
            Scheduler scheduler;
            synchronized (this) {
                scheduler = this.scheduler;
                this.scheduler = null;
            }
            if (scheduler != null) {
                scheduler.abort();
            }
            queryStateMachine.updateQueryInfo(Optional.ofNullable(stageRegistry.getStages()));
        });

        startAttempt();
    }

    private synchronized void startAttempt()
    {
        log.debug("Starting fault tolerant query scheduler for query %s", queryStateMachine.getQueryId());
        Session session = queryStateMachine.getSession();
        int maxPartitionCount = getFaultTolerantExecutionMaxPartitionCount(session);
        FaultTolerantPartitioningSchemeFactory partitioningSchemeFactory = new FaultTolerantPartitioningSchemeFactory(
                nodePartitioningManager,
                session,
                maxPartitionCount);
        Closer closer = Closer.create();
        NodeAllocator nodeAllocator = closer.register(nodeAllocatorService.getNodeAllocator(session));
        try {
            scheduler = new Scheduler(
                    queryStateMachine,
                    metadata,
                    remoteTaskFactory,
                    taskDescriptorStorage,
                    taskSourceFactory,
                    summarizeTaskInfo,
                    nodeTaskMap,
                    queryExecutor,
                    scheduledExecutorService,
                    tracer,
                    schedulerStats,
                    memoryEstimatorFactory,
                    outputStatsEstimatorFactory.create(session),
                    partitioningSchemeFactory,
                    exchangeManager,
                    exchangeMetricsCollector,
                    getTaskRetryAttemptsPerTask(session) + 1,
                    getMaxTasksWaitingForNodePerQuery(session),
                    getMaxTasksWaitingForExecutionPerQuery(session),
                    nodeAllocator,
                    nodeManager,
                    stageRegistry,
                    taskExecutionStats,
                    stageExecutionStats,
                    dynamicFilterService,
                    new SchedulingDelayer(
                            getRetryInitialDelay(session),
                            getRetryMaxDelay(session),
                            getRetryDelayScaleFactor(session),
                            Stopwatch.createUnstarted()),
                    originalPlan,
                    maxPartitionCount,
                    stageEstimationForEagerParentEnabled,
                    adaptivePlanner,
                    nodePartitioningManager::getBucketCount);
            queryExecutor.submit(scheduler::run);
        }
        catch (Throwable t) {
            try {
                closer.close();
            }
            catch (Throwable closerFailure) {
                if (t != closerFailure) {
                    t.addSuppressed(closerFailure);
                }
            }
            throw t;
        }
    }

    @Override
    public void cancelStage(StageId stageId)
    {
        throw new UnsupportedOperationException("partial cancel is not supported in fault tolerant mode");
    }

    @Override
    public void failTask(TaskId taskId, Throwable failureCause)
    {
        stageRegistry.failTaskRemotely(taskId, failureCause);
    }

    @Override
    public BasicStageStats getBasicStageStats()
    {
        return stageRegistry.getBasicStageStats();
    }

    @Override
    public BasicStagesInfo getBasicStagesInfo()
    {
        return new BasicStagesInfo(stageRegistry.getStages());
    }

    @Override
    public StagesInfo getStagesInfo()
    {
        return stageRegistry.getStages();
    }

    @Override
    public long getUserMemoryReservation()
    {
        return stageRegistry.getUserMemoryReservation();
    }

    @Override
    public long getTotalMemoryReservation()
    {
        return stageRegistry.getTotalMemoryReservation();
    }

    @Override
    public Duration getTotalCpuTime()
    {
        return stageRegistry.getTotalCpuTime();
    }

    @ThreadSafe
    private static class StageRegistry
    {
        private final QueryStateMachine queryStateMachine;
        private final Metadata metadata;
        private final AtomicReference<SubPlan> plan;
        private final Map<StageId, SqlStage> stages = new ConcurrentHashMap<>();
        private final Map<PlanFragmentId, Map<PlanNodeId, TableInfo>> tables = new ConcurrentHashMap<>();

        public StageRegistry(QueryStateMachine queryStateMachine, Metadata metadata, SubPlan plan)
        {
            this.queryStateMachine = requireNonNull(queryStateMachine, "queryStateMachine is null");
            this.metadata = requireNonNull(metadata, "metadata is null");
            collectTables(requireNonNull(plan, "plan is null"));
            this.plan = new AtomicReference<>(plan);
        }

        public void add(SqlStage stage)
        {
            verify(stages.putIfAbsent(stage.getStageId(), stage) == null, "stage %s is already present", stage.getStageId());
        }

        public void updatePlan(SubPlan plan)
        {
            // tables are collected before the plan is published, as stages which are not created yet are reported with them
            collectTables(requireNonNull(plan, "plan is null"));
            this.plan.set(plan);
        }

        public Map<PlanNodeId, TableInfo> getTables(PlanFragmentId fragmentId)
        {
            Map<PlanNodeId, TableInfo> fragmentTables = tables.get(fragmentId);
            checkArgument(fragmentTables != null, "Tables are not collected for fragment %s", fragmentId);
            return fragmentTables;
        }

        private void collectTables(SubPlan plan)
        {
            for (PlanFragment fragment : plan.getAllFragments()) {
                tables.computeIfAbsent(fragment.getId(), _ -> TableInfo.extract(queryStateMachine.getSession(), metadata, fragment));
            }
        }

        public StagesInfo getStages()
        {
            Map<PlanFragmentId, StageInfo> stageInfos = stages.values().stream()
                    .collect(toImmutableMap(stage -> stage.getFragment().getId(), SqlStage::getStageInfo));
            // make sure that plan is not staler than stageInfos since `getStageInfo` is called asynchronously
            SubPlan plan = requireNonNull(this.plan.get(), "plan is null");
            return getStages(plan, stageInfos);
        }

        private StagesInfo getStages(SubPlan plan, Map<PlanFragmentId, StageInfo> infos)
        {
            Map<PlanFragmentId, PlanFragment> fragments = new HashMap<>();
            collectFragments(plan, fragments);

            // Can not use MultiMap as we need to be able to represent empty set as value
            Map<PlanFragmentId, Set<PlanFragmentId>> fragmentsToChildrenMap = new HashMap<>();
            collectFragmentsToChildrenMap(plan, fragmentsToChildrenMap);

            Map<PlanFragmentId, StageInfo> reportedStageInfos = new HashMap<>();

            // collect all stages referenced in the plan
            fragmentsToChildrenMap.keySet().forEach(fragmentId -> {
                StageInfo stageInfo = infos.get(fragmentId);
                if (stageInfo == null) {
                    stageInfo = StageInfo.createInitial(
                            queryStateMachine.getQueryId(),
                            queryStateMachine.getQueryState().isDone() ? ABORTED : PLANNED,
                            fragments.get(fragmentId),
                            getTables(fragmentId));
                }
                reportedStageInfos.put(fragmentId, stageInfo);
            });

            fragmentsToChildrenMap.forEach((fragment, sourceFragments) -> {
                reportedStageInfos.compute(
                        fragment,
                        (_, stageInfo) -> stageInfo.withSubStages(
                                sourceFragments.stream()
                                        .map(sourceFragment -> {
                                            StageInfo fragmentStageInfo = reportedStageInfos.get(sourceFragment);
                                            return fragmentStageInfo.stageId();
                                        })
                                        .collect(toImmutableList())));
            });

            // todo: handle stages which are no longer part of the plan

            return new StagesInfo(reportedStageInfos.get(plan.getFragment().getId()).stageId(), ImmutableList.copyOf(reportedStageInfos.values()));
        }

        private void collectFragments(SubPlan plan, Map<PlanFragmentId, PlanFragment> fragments)
        {
            fragments.put(plan.getFragment().getId(), plan.getFragment());
            for (SubPlan child : plan.getChildren()) {
                collectFragments(child, fragments);
            }
        }

        private void collectFragmentsToChildrenMap(SubPlan plan, Map<PlanFragmentId, Set<PlanFragmentId>> reportedFragments)
        {
            if (reportedFragments.containsKey(plan.getFragment().getId())) {
                return;
            }

            reportedFragments.put(plan.getFragment().getId(), plan.getChildren().stream().map(source -> source.getFragment().getId()).collect(toImmutableSet()));
            plan.getChildren().stream()
                    .forEach(source -> collectFragmentsToChildrenMap(source, reportedFragments));
        }

        public BasicStageStats getBasicStageStats()
        {
            List<BasicStageStats> stageStats = stages.values().stream()
                    .map(SqlStage::getBasicStageStats)
                    .collect(toImmutableList());
            return aggregateFaultTolerantBasicStageStats(stageStats, plan.get().getAllFragments().size());
        }

        public long getUserMemoryReservation()
        {
            return stages.values().stream()
                    .mapToLong(SqlStage::getUserMemoryReservation)
                    .sum();
        }

        public long getTotalMemoryReservation()
        {
            return stages.values().stream()
                    .mapToLong(SqlStage::getTotalMemoryReservation)
                    .sum();
        }

        public Duration getTotalCpuTime()
        {
            long millis = stages.values().stream()
                    .mapToLong(stage -> stage.getTotalCpuTime().toMillis())
                    .sum();
            return new Duration(millis, MILLISECONDS);
        }

        public void failTaskRemotely(TaskId taskId, Throwable failureCause)
        {
            SqlStage sqlStage = requireNonNull(stages.get(taskId.stageId()), () -> "stage not found: %s" + taskId.stageId());
            sqlStage.failTaskRemotely(taskId, failureCause);
        }

        public void logDebugInfo()
        {
            if (!log.isDebugEnabled()) {
                return;
            }
            log.debug("SqlStages:");
            stages.forEach((stageId, stage) -> log.debug("SqlStage %s: %s", stageId, stage));
        }
    }

    private static class EventDebugInfos
    {
        private static final String GLOBAL_EVENTS_BUCKET = "GLOBAL";
        private static final EventListener<String> GET_BUCKET_LISTENER = new EventListener<>()
        {
            @Override
            public String onRemoteTaskEvent(RemoteTaskEvent event)
            {
                return "task_" + event.getTaskStatus().taskId().stageId().toString();
            }

            @Override
            public String onRemoteTaskExchangeUpdatedSinkAcquired(RemoteTaskExchangeUpdatedSinkAcquired event)
            {
                return "task_" + event.getTaskId().stageId().toString();
            }

            @Override
            public String onStageEvent(StageEvent event)
            {
                return event.getStageId().toString();
            }

            @Override
            public String onEvent(Event event)
            {
                return GLOBAL_EVENTS_BUCKET;
            }
        };

        private final String queryId;
        private final int eventsPerBucket;
        private long eventsCounter;
        private long filteredEventsCounter;

        // Using SoftReference to prevent OOM in an unexpected case when this collection grow to substantial size
        // and VM is short on memory.
        private SoftReference<ListMultimap<String, String>> eventsDebugInfosReference;

        private EventDebugInfos(String queryId, int eventsPerBucket)
        {
            this.queryId = requireNonNull(queryId, "queryId is null");
            this.eventsPerBucket = eventsPerBucket;
            eventsDebugInfosReference = new SoftReference<>(LinkedListMultimap.create());
        }

        /**
         * @return true if event was recorded; false if it was filtered out
         */
        private boolean add(Event event)
        {
            ListMultimap<String, String> eventsDebugInfos = getEventsDebugInfos();
            String bucket = getBucket(event);
            Optional<String> debugInfo = getFullDebugInfo(eventsCounter, event);
            eventsCounter++;
            if (debugInfo.isEmpty()) {
                filteredEventsCounter++;
                return false;
            }

            List<String> bucketDebugInfos = eventsDebugInfos.get(bucket);
            bucketDebugInfos.add(debugInfo.get());
            if (bucketDebugInfos.size() > eventsPerBucket) {
                Iterator<String> iterator = bucketDebugInfos.iterator();
                iterator.next();
                iterator.remove();
            }
            return true;
        }

        private ListMultimap<String, String> getEventsDebugInfos()
        {
            ListMultimap<String, String> eventsDebugInfos = eventsDebugInfosReference.get();
            if (eventsDebugInfos == null) {
                log.debug("eventsDebugInfos for %s has been cleared", queryId);
                eventsDebugInfos = LinkedListMultimap.create();
                eventsDebugInfosReference = new SoftReference<>(eventsDebugInfos);
            }
            return eventsDebugInfos;
        }

        private String getBucket(Event event)
        {
            if (event == Event.WAKE_UP || event == Event.ABORT) {
                return GLOBAL_EVENTS_BUCKET;
            }
            return event.accept(GET_BUCKET_LISTENER);
        }

        private Optional<String> getFullDebugInfo(long eventId, Event event)
        {
            return getEventDebugInfo(event).map(info -> "[" + eventId + "/" + System.currentTimeMillis() + "/" + info + "]");
        }

        private static Optional<String> getEventDebugInfo(Event event)
        {
            if (event == Event.WAKE_UP) {
                return Optional.of("WAKE_UP");
            }
            if (event == Event.ABORT) {
                return Optional.of("ABORT");
            }
            if (event instanceof SplitAssignmentEvent splitAssignmentEvent) {
                if (splitAssignmentEvent.getAssignmentResult().isEmpty()) {
                    // There may be significant amount of empty AssignmentResults so lets skip processing of those.
                    // It could be that scheduler loop is not really stuck per se. But we are getting empty events all the time - and it just looks like stuck.
                    // We need to notice that, and still log debug information.
                    // Also empty events can push important events out of recorded debug information - making debug logs less useful.
                    return Optional.empty();
                }
                return Optional.of(splitAssignmentEvent.debugInfo());
            }

            return Optional.of(event.toString());
        }

        public void log()
        {
            if (!log.isDebugEnabled()) {
                return;
            }
            ListMultimap<String, String> eventsDebugInfos = getEventsDebugInfos();
            eventsDebugInfos.asMap().entrySet().stream()
                    .sorted(comparingByKey())
                    .forEachOrdered(entry -> {
                        log.debug("Recent events for %s", entry.getKey());
                        for (String eventDebugInfo : entry.getValue()) {
                            // logging events in separate log events as some events may be huge and otherwise rarely we could hit logging framework constraints
                            log.debug("   %s", eventDebugInfo);
                        }
                    });
            log.debug("Filtered events count %s", filteredEventsCounter);
        }
    }

    @VisibleForTesting
    static class Scheduler
            implements EventListener<Void>
    {
        private static final int EVENT_BUFFER_CAPACITY = 100;
        private static final long EVENT_PROCESSING_ENFORCED_FREQUENCY_MILLIS = MINUTES.toMillis(1);
        // If scheduler is stalled for SCHEDULER_STALLED_DURATION_THRESHOLD debug log will be emitted.
        // If situation persists event logs will be emitted at SCHEDULER_MAX_DEBUG_INFO_FREQUENCY.
        // SCHEDULER_STALLED_DURATION_THRESHOLD must be larger than EVENT_PROCESSING_ENFORCED_FREQUENCY as prerequiste for processing is
        // that there are no events in the event queue.
        private static final long SCHEDULER_STALLED_DURATION_THRESHOLD_MILLIS = MINUTES.toMillis(10);
        private static final long SCHEDULER_MAX_DEBUG_INFO_FREQUENCY_MILLIS = MINUTES.toMillis(10);
        private static final long SCHEDULER_STALLED_DURATION_ON_TIME_EXCEEDED_THRESHOLD_MILLIS = SECONDS.toMillis(30);
        private static final long SCHEDULER_STALLED_DURATION_ON_USER_CANCELED_THRESHOLD_MILLIS = MINUTES.toMillis(10);
        private static final int EVENTS_DEBUG_INFOS_PER_BUCKET = 10;
        private static final int TASK_FAILURES_LOG_SIZE = 5;

        private final QueryStateMachine queryStateMachine;
        private final Metadata metadata;
        private final RemoteTaskFactory remoteTaskFactory;
        private final TaskDescriptorStorage taskDescriptorStorage;
        private final EventDrivenTaskSourceFactory taskSourceFactory;
        private final boolean summarizeTaskInfo;
        private final NodeTaskMap nodeTaskMap;
        private final ExecutorService queryExecutor;
        private final ScheduledExecutorService scheduledExecutorService;
        private final Tracer tracer;
        private final Span schedulerSpan;
        private final SplitSchedulerStats schedulerStats;
        private final PartitionMemoryEstimatorFactory memoryEstimatorFactory;
        private final OutputStatsEstimator outputStatsEstimator;
        private final FaultTolerantPartitioningSchemeFactory partitioningSchemeFactory;
        private final ExchangeManager exchangeManager;
        private final ExchangeMetricsCollector exchangeMetricsCollector;
        private final LocalExchangeBucketCountProvider bucketCountProvider;
        private final int maxTaskExecutionAttempts;
        private final int maxTasksWaitingForNode;
        private final int maxTasksWaitingForExecution;
        private final NodeAllocator nodeAllocator;
        private final InternalNodeManager nodeManager;
        private final StageRegistry stageRegistry;
        private final TaskExecutionStats taskExecutionStats;
        private final StageExecutionStats stageExecutionStats;
        private final DynamicFilterService dynamicFilterService;
        private final int maxPartitionCount;
        private final boolean stageEstimationForEagerParentEnabled;

        private final BlockingQueue<Event> eventQueue = new LinkedBlockingQueue<>();
        private final List<Event> eventBuffer = new ArrayList<>(EVENT_BUFFER_CAPACITY);
        private final Stopwatch noEventsStopwatch = Stopwatch.createUnstarted();
        private final Stopwatch debugInfoStopwatch = Stopwatch.createUnstarted();
        private long sliceStartNanos;
        private final Optional<EventDebugInfos> eventDebugInfos;
        private final Queue<Entry<TaskId, RuntimeException>> taskFailures = new ArrayDeque<>(TASK_FAILURES_LOG_SIZE);

        private boolean started;

        private SubPlan plan;
        private List<SubPlan> planInTopologicalOrder;

        private final Optional<AdaptivePlanner> adaptivePlanner;

        private final Map<StageId, StageExecution> stageExecutions = new HashMap<>();
        private final Map<SubPlan, IsReadyForExecutionResult> isReadyForExecutionCache = new HashMap<>();
        private final SetMultimap<StageId, StageId> stageConsumers = HashMultimap.create();

        private final SchedulingQueue schedulingQueue = new SchedulingQueue();
        private Map<StageId, Integer> schedulingPriorities;

        private final PreSchedulingTaskContexts preSchedulingTaskContexts = new PreSchedulingTaskContexts();

        private final SchedulingDelayer schedulingDelayer;

        private boolean queryOutputSet;

        public Scheduler(
                QueryStateMachine queryStateMachine,
                Metadata metadata,
                RemoteTaskFactory remoteTaskFactory,
                TaskDescriptorStorage taskDescriptorStorage,
                EventDrivenTaskSourceFactory taskSourceFactory,
                boolean summarizeTaskInfo,
                NodeTaskMap nodeTaskMap,
                ExecutorService queryExecutor,
                ScheduledExecutorService scheduledExecutorService,
                Tracer tracer,
                SplitSchedulerStats schedulerStats,
                PartitionMemoryEstimatorFactory memoryEstimatorFactory,
                OutputStatsEstimator outputStatsEstimator,
                FaultTolerantPartitioningSchemeFactory partitioningSchemeFactory,
                ExchangeManager exchangeManager,
                ExchangeMetricsCollector exchangeMetricsCollector,
                int maxTaskExecutionAttempts,
                int maxTasksWaitingForNode,
                int maxTasksWaitingForExecution,
                NodeAllocator nodeAllocator,
                InternalNodeManager nodeManager,
                StageRegistry stageRegistry,
                TaskExecutionStats taskExecutionStats,
                StageExecutionStats stageExecutionStats,
                DynamicFilterService dynamicFilterService,
                SchedulingDelayer schedulingDelayer,
                SubPlan plan,
                int maxPartitionCount,
                boolean stageEstimationForEagerParentEnabled,
                Optional<AdaptivePlanner> adaptivePlanner,
                LocalExchangeBucketCountProvider bucketCountProvider)
        {
            this.queryStateMachine = requireNonNull(queryStateMachine, "queryStateMachine is null");
            this.metadata = requireNonNull(metadata, "metadata is null");
            this.remoteTaskFactory = requireNonNull(remoteTaskFactory, "remoteTaskFactory is null");
            this.taskDescriptorStorage = requireNonNull(taskDescriptorStorage, "taskDescriptorStorage is null");
            this.taskSourceFactory = requireNonNull(taskSourceFactory, "taskSourceFactory is null");
            this.summarizeTaskInfo = summarizeTaskInfo;
            this.nodeTaskMap = requireNonNull(nodeTaskMap, "nodeTaskMap is null");
            this.queryExecutor = requireNonNull(queryExecutor, "queryExecutor is null");
            this.scheduledExecutorService = requireNonNull(scheduledExecutorService, "scheduledExecutorService is null");
            this.tracer = requireNonNull(tracer, "tracer is null");
            this.schedulerStats = requireNonNull(schedulerStats, "schedulerStats is null");
            this.memoryEstimatorFactory = requireNonNull(memoryEstimatorFactory, "memoryEstimatorFactory is null");
            this.outputStatsEstimator = requireNonNull(outputStatsEstimator, "outputStatsEstimator is null");
            this.partitioningSchemeFactory = requireNonNull(partitioningSchemeFactory, "partitioningSchemeFactory is null");
            this.exchangeManager = requireNonNull(exchangeManager, "exchangeManager is null");
            this.exchangeMetricsCollector = requireNonNull(exchangeMetricsCollector, "exchangeMetricsCollector is null");
            checkArgument(maxTaskExecutionAttempts > 0, "maxTaskExecutionAttempts must be greater than zero: %s", maxTaskExecutionAttempts);
            this.maxTaskExecutionAttempts = maxTaskExecutionAttempts;
            this.maxTasksWaitingForNode = maxTasksWaitingForNode;
            this.maxTasksWaitingForExecution = maxTasksWaitingForExecution;
            this.nodeAllocator = requireNonNull(nodeAllocator, "nodeAllocator is null");
            this.nodeManager = requireNonNull(nodeManager, "nodeManager is null");
            this.stageRegistry = requireNonNull(stageRegistry, "stageRegistry is null");
            this.taskExecutionStats = requireNonNull(taskExecutionStats, "taskExecutionStats is null");
            this.stageExecutionStats = requireNonNull(stageExecutionStats, "stageExecutionStats is null");
            this.dynamicFilterService = requireNonNull(dynamicFilterService, "dynamicFilterService is null");
            this.schedulingDelayer = requireNonNull(schedulingDelayer, "schedulingDelayer is null");
            this.plan = requireNonNull(plan, "plan is null");
            this.maxPartitionCount = maxPartitionCount;
            this.adaptivePlanner = requireNonNull(adaptivePlanner, "adaptivePlanner is null");
            this.bucketCountProvider = requireNonNull(bucketCountProvider, "bucketCountProvider is null");
            this.stageEstimationForEagerParentEnabled = stageEstimationForEagerParentEnabled;
            this.schedulerSpan = tracer.spanBuilder("scheduler")
                    .setParent(Context.current().with(queryStateMachine.getSession().getQuerySpan()))
                    .setAttribute(TrinoAttributes.QUERY_ID, queryStateMachine.getQueryId().toString())
                    .startSpan();

            if (log.isDebugEnabled()) {
                eventDebugInfos = Optional.of(new EventDebugInfos(queryStateMachine.getQueryId().toString(), EVENTS_DEBUG_INFOS_PER_BUCKET));
            }
            else {
                eventDebugInfos = Optional.empty();
            }

            updatePlanInTopologicalOrder();
            noEventsStopwatch.start();
        }

        public void run()
        {
            checkState(!started, "already started");
            started = true;

            queryStateMachine.addStateChangeListener(state -> {
                if (state.isDone()) {
                    eventQueue.add(Event.WAKE_UP);
                }
            });

            Optional<Throwable> failure = Optional.empty();
            try {
                sliceStartNanos = System.nanoTime();
                // schedule() is the main logic, but expensive, so we do not want to call it after every event.
                // Process events for some time (measured by schedulingDelayer) before invoking schedule() next time.
                if (schedule()) {
                    while (processEvents()) {
                        if (schedulingDelayer.getRemainingDelayInMillis() == 0 && !schedule()) {
                            break;
                        }
                        yieldIfTimeSliceExpired();
                    }
                }
            }
            catch (Throwable t) {
                failure = Optional.of(t);
            }

            for (StageExecution execution : stageExecutions.values()) {
                failure = closeAndAddSuppressed(failure, execution::abort);
            }
            for (PreSchedulingTaskContext context : preSchedulingTaskContexts.listContexts()) {
                failure = closeAndAddSuppressed(failure, context.getNodeLease()::release);
            }
            preSchedulingTaskContexts.clear();
            failure = closeAndAddSuppressed(failure, nodeAllocator);

            failure.ifPresent(fail -> {
                queryStateMachine.transitionToFailed(fail);
                schedulerSpan.addEvent("scheduler_failure", Attributes.of(FAILURE_MESSAGE, fail.getMessage()));
            });
            schedulerSpan.end();
        }

        private void yieldIfTimeSliceExpired()
        {
            // Virtual threads are not preempted, so yield after a slice of continuous work
            if (System.nanoTime() - sliceStartNanos >= MILLISECONDS.toNanos(10)) {
                Thread.yield();
                sliceStartNanos = System.nanoTime();
            }
        }

        private Optional<Throwable> closeAndAddSuppressed(Optional<Throwable> existingFailure, Closeable closeable)
        {
            try {
                closeable.close();
            }
            catch (Throwable t) {
                if (existingFailure.isEmpty()) {
                    return Optional.of(t);
                }
                if (existingFailure.get() != t) {
                    existingFailure.get().addSuppressed(t);
                }
            }
            return existingFailure;
        }

        /**
         * @return whether processing should continue
         */
        private boolean processEvents()
        {
            try {
                Event event = eventQueue.poll();
                if (event == null) {
                    event = eventQueue.poll(EVENT_PROCESSING_ENFORCED_FREQUENCY_MILLIS, MILLISECONDS);
                    sliceStartNanos = System.nanoTime();
                }
                if (event != null) {
                    eventBuffer.add(event);
                }
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }

            boolean eventDebugInfoRecorded = false;
            boolean aborted = false;
            while (!aborted) {
                // poll multiple events from the queue in one shot to improve efficiency
                eventQueue.drainTo(eventBuffer, EVENT_BUFFER_CAPACITY - eventBuffer.size());
                if (eventBuffer.isEmpty()) {
                    break;
                }

                for (Event e : eventBuffer) {
                    eventDebugInfoRecorded |= recordEventsDebugInfo(e);
                    if (e == Event.ABORT) {
                        aborted = true;
                        break;
                    }
                    if (e == Event.WAKE_UP) {
                        continue;
                    }
                    e.accept(this);
                }

                eventBuffer.clear();
                yieldIfTimeSliceExpired();
            }

            // handle diagnostics logging on query failure
            queryStateMachine.getFailureInfo().ifPresent(failureInfo -> {
                if (failureInfo.errorCode() == EXCEEDED_TIME_LIMIT.toErrorCode()
                        && noEventsStopwatch.elapsed().toMillis() > SCHEDULER_STALLED_DURATION_ON_TIME_EXCEEDED_THRESHOLD_MILLIS) {
                    logDebugInfoSafe(format("Scheduler stalled for %s on EXCEEDED_TIME_LIMIT", noEventsStopwatch.elapsed()));
                }
                else if (failureInfo.errorCode() == USER_CANCELED.toErrorCode()
                        && noEventsStopwatch.elapsed().toMillis() > SCHEDULER_STALLED_DURATION_ON_USER_CANCELED_THRESHOLD_MILLIS) {
                    logDebugInfoSafe(format("Scheduler stalled for %s on USER_CANCELED", noEventsStopwatch.elapsed()));
                }
            });

            if (eventDebugInfoRecorded) {
                // mark that we processed some events; we filter out some no-op events.
                // If only no-op events appear in event queue we still treat scheduler as stuck
                noEventsStopwatch.reset().start();
                debugInfoStopwatch.reset();
            }
            else {
                // if no events were recorded there is a chance scheduler is stalled
                if (log.isDebugEnabled()
                        && (!debugInfoStopwatch.isRunning() || debugInfoStopwatch.elapsed().toMillis() > SCHEDULER_MAX_DEBUG_INFO_FREQUENCY_MILLIS)
                        && noEventsStopwatch.elapsed().toMillis() > SCHEDULER_STALLED_DURATION_THRESHOLD_MILLIS) {
                    logDebugInfoSafe("Scheduler stalled for %s".formatted(noEventsStopwatch.elapsed()));
                    debugInfoStopwatch.reset().start(); // reset to prevent extensive logging
                }
            }

            return !aborted;
        }

        private boolean recordEventsDebugInfo(Event event)
        {
            if (eventDebugInfos.isEmpty()) {
                return false;
            }
            return eventDebugInfos.orElseThrow().add(event);
        }

        private void logDebugInfoSafe(String reason)
        {
            try {
                logDebugInfo(reason);
            }
            catch (Throwable e) {
                log.error(e, "Unexpected error while logging debug info for %s", reason);
            }
        }

        private void logDebugInfo(String reason)
        {
            if (!log.isDebugEnabled()) {
                return;
            }

            String generalStateInfo = toStringHelper(this)
                    .add("queryState", queryStateMachine.getQueryState())
                    .add("finalQueryInfo", queryStateMachine.getFinalQueryInfo())
                    .add("maxTaskExecutionAttempts", maxTaskExecutionAttempts)
                    .add("maxTasksWaitingForNode", maxTasksWaitingForNode)
                    .add("maxTasksWaitingForExecution", maxTasksWaitingForExecution)
                    .add("maxPartitionCount", maxPartitionCount)
                    .add("stageEstimationForEagerParentEnabled", stageEstimationForEagerParentEnabled)
                    .add("started", started)
                    .add("schedulingPriorities", schedulingPriorities)
                    .add("preSchedulingTaskContexts", preSchedulingTaskContexts)
                    .add("schedulingDelayer", schedulingDelayer)
                    .add("queryOutputSet", queryOutputSet)
                    .toString();

            log.debug("Scheduler debug info for %s START; reason=%s; general state: %s", queryStateMachine.getQueryId(), reason, generalStateInfo);

            stageRegistry.logDebugInfo();

            log.debug("StageExecutions:");
            stageExecutions.forEach((_, stageExecution) -> stageExecution.logDebugInfo());

            eventDebugInfos.ifPresent(EventDebugInfos::log);

            log.debug("Scheduler debug info for %s END", queryStateMachine.getQueryId());
        }

        /**
         * @return whether processing should continue
         */
        private boolean schedule()
        {
            if (checkComplete()) {
                return false;
            }
            optimize();
            updateStageExecutions();
            scheduleTasks();
            processNodeAcquisitions();
            updateMemoryRequirements();
            loadMoreTaskDescriptorsIfNecessary();
            return true;
        }

        private boolean checkComplete()
        {
            if (queryStateMachine.isDone()) {
                return true;
            }

            for (StageExecution execution : stageExecutions.values()) {
                if (execution.getState() == StageState.FAILED) {
                    StageInfo stageInfo = execution.getStageInfo();
                    ExecutionFailureInfo failureCause = stageInfo.failureCause();
                    RuntimeException failure = failureCause == null ?
                            new TrinoException(GENERIC_INTERNAL_ERROR, "stage failed due to unknown error: %s".formatted(execution.getStageId())) :
                            failureCause.toException();

                    taskFailures.forEach(taskFailure -> failure.addSuppressed(new RuntimeException("Task " + taskFailure.getKey() + " failed", taskFailure.getValue())));

                    queryStateMachine.transitionToFailed(failure);
                    return true;
                }
            }
            setQueryOutputIfReady();
            return false;
        }

        private void setQueryOutputIfReady()
        {
            StageId rootStageId = getStageId(plan.getFragment().getId());
            StageExecution rootStageExecution = stageExecutions.get(rootStageId);
            if (!queryOutputSet && rootStageExecution != null && rootStageExecution.getState() == StageState.FINISHED) {
                ListenableFuture<List<ExchangeSourceHandle>> sourceHandles = getAllSourceHandles(rootStageExecution.getExchange().getSourceHandles());
                Futures.addCallback(sourceHandles, new FutureCallback<>()
                {
                    @Override
                    public void onSuccess(List<ExchangeSourceHandle> handles)
                    {
                        try {
                            queryStateMachine.updateInputsForQueryResults(
                                    ImmutableList.of(new SpoolingExchangeInput(handles, Optional.of(rootStageExecution.getSinkOutputSelector()))),
                                    true);
                            queryStateMachine.transitionToFinishing();
                        }
                        catch (Throwable t) {
                            onFailure(t);
                        }
                    }

                    @Override
                    public void onFailure(Throwable t)
                    {
                        queryStateMachine.transitionToFailed(t);
                    }
                }, queryExecutor);
                queryOutputSet = true;
            }
        }

        private void optimize()
        {
            SubPlan oldPlan = plan;
            plan = optimizePlan(plan);
            if (plan != oldPlan) {
                updatePlanInTopologicalOrder();
                stageRegistry.updatePlan(plan);
            }
        }

        private void updatePlanInTopologicalOrder()
        {
            planInTopologicalOrder = sortPlanInTopologicalOrder(plan);
            ImmutableMap.Builder<StageId, Integer> priorities = ImmutableMap.builder();
            for (int priority = 0; priority < planInTopologicalOrder.size(); priority++) {
                StageId stageId = getStageId(planInTopologicalOrder.get(priority).getFragment().getId());
                priorities.put(stageId, priority);
                StageExecution stageExecution = stageExecutions.get(stageId);
                if (stageExecution != null) {
                    stageExecution.setSchedulingPriority(priority);
                }
            }
            schedulingPriorities = priorities.buildOrThrow();
            schedulingQueue.updatePriorities(schedulingPriorities);
        }

        private SubPlan optimizePlan(SubPlan plan)
        {
            // Re-optimize plan here based on available runtime statistics.
            // Fragments changed due to re-optimization as well as their downstream stages are expected to be assigned new fragment ids.
            if (adaptivePlanner.isEmpty()) {
                return plan;
            }

            for (SubPlan subPlan : planInTopologicalOrder) {
                PlanFragment fragment = subPlan.getFragment();

                StageId stageId = getStageId(fragment.getId());
                if (stageExecutions.containsKey(stageId)) {
                    // already started
                    continue;
                }

                if (subPlan.getChildren().isEmpty()) {
                    // Skip leaf fragments since adaptive planner can't do much with them.
                    continue;
                }

                IsReadyForExecutionResult isReadyForExecutionResult = isReadyForExecution(subPlan);
                // Caching is not only needed to avoid duplicate calls, but also to avoid the case that a stage that
                // is not ready now but becomes ready when updateStageExecutions.
                // We want to avoid starting an execution without considering changes in plan.
                // TODO: think about how to eliminate the cache
                IsReadyForExecutionResult oldValue = isReadyForExecutionCache.put(subPlan, isReadyForExecutionResult);

                // Run adaptive planner only if the stage is ready for execution, and it was not ready before.
                // The second condition ensures that we don't repeatedly re-optimize the plan if the stage was
                // already ready for execution.
                if (isReadyForExecutionResult.isReadyForExecution()
                        && (oldValue == null || !oldValue.isReadyForExecution())) {
                    return adaptivePlanner.get().optimize(plan, createRuntimeInfoProvider());
                }
            }

            return plan;
        }

        private RuntimeInfoProvider createRuntimeInfoProvider()
        {
            ImmutableMap.Builder<PlanFragmentId, OutputStatsEstimateResult> stageRuntimeOutputStats = ImmutableMap.builder();
            ImmutableMap.Builder<PlanFragmentId, PlanFragment> planFragments = ImmutableMap.builder();
            planInTopologicalOrder.forEach(subPlan -> planFragments.put(subPlan.getFragment().getId(), subPlan.getFragment()));
            stageExecutions.forEach((_, stageExecution) -> {
                if (isStageRuntimeStatsReady(stageExecution)) {
                    OutputStatsEstimateResult runtimeOutputStats = stageExecution.getOutputStats(stageExecutions::get, false).get();
                    stageRuntimeOutputStats.put(
                            stageExecution.getStageFragment().getId(),
                            runtimeOutputStats);
                }
            });

            return new StaticRuntimeInfoProvider(stageRuntimeOutputStats.buildOrThrow(), planFragments.buildOrThrow());
        }

        private boolean isStageRuntimeStatsReady(StageExecution stageExecution)
        {
            return stageExecution
                    .getOutputStats(stageExecutions::get, false)
                    .map(OutputStatsEstimateResult::isAccurate)
                    .orElse(false);
        }

        private void updateStageExecutions()
        {
            Set<StageId> currentPlanStages = new HashSet<>();
            PlanFragmentId rootFragmentId = plan.getFragment().getId();
            for (SubPlan subPlan : planInTopologicalOrder) {
                PlanFragmentId fragmentId = subPlan.getFragment().getId();
                StageId stageId = getStageId(fragmentId);
                currentPlanStages.add(stageId);
                StageExecution stageExecution = stageExecutions.get(stageId);
                if (stageExecution == null) {
                    IsReadyForExecutionResult result = isReadyForExecutionCache.computeIfAbsent(subPlan, _ -> isReadyForExecution(subPlan));
                    if (result.isReadyForExecution()) {
                        createStageExecution(
                                subPlan,
                                fragmentId.equals(rootFragmentId),
                                result.getSourceOutputSizeEstimates(),
                                schedulingPriorities.get(stageId),
                                result.isSpeculative(),
                                result.isEager());
                    }
                }
                if (stageExecution != null && stageExecution.getState().equals(StageState.FINISHED) && !stageExecution.isExchangeClosed()) {
                    // we are ready to close its source exchanges
                    closeSourceExchanges(subPlan);
                }
            }
            stageExecutions.forEach((stageId, stageExecution) -> {
                if (!currentPlanStages.contains(stageId)) {
                    // stage got re-written during re-optimization
                    stageExecution.abort();
                }
            });
            isReadyForExecutionCache.clear();
        }

        private static class IsReadyForExecutionResult
        {
            private final boolean readyForExecution;
            private final boolean speculative;
            private final Optional<Map<StageId, OutputDataSizeEstimate>> sourceOutputSizeEstimates;
            private final boolean eager;

            @CheckReturnValue
            public static IsReadyForExecutionResult ready(Map<StageId, OutputDataSizeEstimate> sourceOutputSizeEstimates, boolean eager, boolean speculative)
            {
                return new IsReadyForExecutionResult(true, Optional.of(sourceOutputSizeEstimates), eager, speculative);
            }

            @CheckReturnValue
            public static IsReadyForExecutionResult notReady()
            {
                return new IsReadyForExecutionResult(false, Optional.empty(), false, false);
            }

            private IsReadyForExecutionResult(
                    boolean readyForExecution,
                    Optional<Map<StageId, OutputDataSizeEstimate>> sourceOutputSizeEstimates,
                    boolean eager,
                    boolean speculative)
            {
                requireNonNull(sourceOutputSizeEstimates, "sourceOutputSizeEstimates is null");
                if (readyForExecution) {
                    checkArgument(sourceOutputSizeEstimates.isPresent(), "expected sourceOutputSizeEstimates to be set");
                }
                if (!readyForExecution) {
                    checkArgument(sourceOutputSizeEstimates.isEmpty(), "expected sourceOutputSizeEstimates to be not set");
                }
                this.readyForExecution = readyForExecution;
                this.speculative = speculative;
                this.sourceOutputSizeEstimates = sourceOutputSizeEstimates.map(ImmutableMap::copyOf);
                this.eager = eager;
            }

            public boolean isReadyForExecution()
            {
                return readyForExecution;
            }

            public Map<StageId, OutputDataSizeEstimate> getSourceOutputSizeEstimates()
            {
                return sourceOutputSizeEstimates.orElseThrow();
            }

            public boolean isEager()
            {
                return eager;
            }

            public boolean isSpeculative()
            {
                return speculative;
            }
        }

        private IsReadyForExecutionResult isReadyForExecution(SubPlan subPlan)
        {
            boolean standardTasksInQueue = schedulingQueue.getTaskCount(STANDARD) > 0;
            boolean standardTasksWaitingForNode = preSchedulingTaskContexts.hasTasksWaitingForNode(STANDARD);

            boolean runtimeConstraintWiring = dynamicFilterService.isRuntimeConstraintWiringEnabled(queryStateMachine.getQueryId());
            boolean eager = stageEstimationForEagerParentEnabled && shouldScheduleEagerly(subPlan);
            boolean speculative = false;
            int finishedSourcesCount = 0;
            Map<String, Integer> estimateCountByKind = new HashMap<>();

            ImmutableMap.Builder<StageId, OutputDataSizeEstimate> sourceOutputStatsEstimates = ImmutableMap.builder();

            boolean someSourcesMadeProgress = false;

            for (SubPlan source : subPlan.getChildren()) {
                StageExecution sourceStageExecution = stageExecutions.get(getStageId(source.getFragment().getId()));
                if (sourceStageExecution == null) {
                    // source stage did not yet start
                    return IsReadyForExecutionResult.notReady();
                }

                if (sourceStageExecution.getState() != StageState.FINISHED) {
                    if (runtimeConstraintWiring) {
                        // The stage starts at once so that its wiring-only attempts report their wiring before the
                        // source stages finish. Such an attempt receives no splits (see SplitAssigner#startWiring), so it
                        // never reads a source exchange, whether or not the exchange supports concurrent reads and
                        // writes. Exchange splits, and data attempts that read them, exist only once the exchange
                        // exposes source handles. Wiring-only attempts are admitted as EAGER_SPECULATIVE, without
                        // standard capacity.
                        speculative = true;
                        continue;
                    }
                    if (!exchangeManager.supportsConcurrentReadAndWrite()) {
                        // speculative execution not supported by Exchange implementation
                        return IsReadyForExecutionResult.notReady();
                    }

                    if ((standardTasksInQueue || standardTasksWaitingForNode) && !eager) {
                        // Do not start a non-eager speculative stage if there is non-speculative work still to be done.
                        return IsReadyForExecutionResult.notReady();
                    }

                    speculative = true;
                }
                else {
                    // source stage finished; no more checks needed
                    OutputStatsEstimateResult result = sourceStageExecution.getOutputStats(stageExecutions::get, eager).orElseThrow();
                    verify(Objects.equals(result.kind(), "FINISHED"), "expected FINISHED status but got %s", result.kind());
                    finishedSourcesCount++;
                    sourceOutputStatsEstimates.put(sourceStageExecution.getStageId(), result.outputDataSizeEstimate());
                    someSourcesMadeProgress = true;
                    continue;
                }

                if (!canOutputDataEarly(source)) {
                    // no point in starting stage if source stage needs to complete before we can get any input data to make progress
                    return IsReadyForExecutionResult.notReady();
                }

                if (!canStream(subPlan, source)) {
                    // only allow speculative execution of stage if all source stages for which we cannot stream data are finished
                    return IsReadyForExecutionResult.notReady();
                }
                Optional<OutputStatsEstimateResult> result = sourceStageExecution.getOutputStats(stageExecutions::get, eager);
                if (result.isEmpty()) {
                    return IsReadyForExecutionResult.notReady();
                }

                estimateCountByKind.compute(result.orElseThrow().kind(), (_, v) -> v == null ? 1 : v + 1);

                sourceOutputStatsEstimates.put(sourceStageExecution.getStageId(), result.orElseThrow().outputDataSizeEstimate());
                someSourcesMadeProgress = someSourcesMadeProgress || sourceStageExecution.isSomeProgressMade();
            }

            if (!subPlan.getChildren().isEmpty() && !someSourcesMadeProgress && !eager && !runtimeConstraintWiring) {
                return IsReadyForExecutionResult.notReady();
            }

            if (speculative) {
                log.debug(
                        "scheduling speculative %s/%s; sources: finished=%s; kinds=%s",
                        queryStateMachine.getQueryId(),
                        subPlan.getFragment().getId(),
                        finishedSourcesCount,
                        estimateCountByKind);
                estimateCountByKind.forEach(stageExecutionStats::recordSourceOutputEstimationOnStageStart);
            }
            else {
                stageExecutionStats.recordSourcesFinishedOnStageStart(subPlan.getChildren().size());
            }
            return IsReadyForExecutionResult.ready(sourceOutputStatsEstimates.buildOrThrow(), eager, speculative);
        }

        private boolean shouldScheduleEagerly(SubPlan subPlan)
        {
            return hasSmallFinalLimitNode(subPlan);
        }

        private static boolean hasSmallFinalLimitNode(SubPlan subPlan)
        {
            if (!subPlan.getFragment().getPartitioning().isSingleNode()) {
                // Final LIMIT should always have SINGLE distribution
                return false;
            }
            return PlanNodeSearcher.searchFrom(subPlan.getFragment().getRoot())
                    .where(node -> node instanceof LimitNode limitNode && !limitNode.isPartial() && limitNode.getCount() < 1_000_000)
                    .matches();
        }

        /**
         * Verify if source plan is expected to output data as its tasks are progressing.
         * E.g. tasks building final aggregation would not output any data until task completes; all data
         * for partition task is responsible for must be processed.
         * <br/>
         * Note that logic here is conservative. It is still possible that stage produces output data before it is
         * finished because some tasks finish sooner than the other.
         */
        private boolean canOutputDataEarly(SubPlan source)
        {
            PlanFragment fragment = source.getFragment();
            return canOutputDataEarly(fragment.getRoot());
        }

        private boolean canOutputDataEarly(PlanNode node)
        {
            if (node instanceof AggregationNode aggregationNode) {
                return aggregationNode.getStep().isOutputPartial();
            }
            // todo filter out more (window?)
            return node.getSources().stream().allMatch(this::canOutputDataEarly);
        }

        private void closeSourceExchanges(SubPlan subPlan)
        {
            for (SubPlan source : subPlan.getChildren()) {
                StageExecution sourceStageExecution = stageExecutions.get(getStageId(source.getFragment().getId()));
                if (sourceStageExecution != null && sourceStageExecution.getState().isDone()) {
                    // Only close source exchange if source stage writing to it is already done.
                    // It could be that closeSourceExchanges was called because downstream stage already
                    // finished while some upstream stages are still running.
                    // E.g this may happen in case of early limit termination.
                    sourceStageExecution.closeExchange();
                }
            }
        }

        private void createStageExecution(
                SubPlan subPlan,
                boolean rootFragment,
                Map<StageId, OutputDataSizeEstimate> sourceOutputSizeEstimates,
                int schedulingPriority,
                boolean speculative,
                boolean eager)
        {
            Closer closer = Closer.create();

            try {
                PlanFragment fragment = subPlan.getFragment();
                Session session = queryStateMachine.getSession();

                StageId stageId = getStageId(fragment.getId());
                SqlStage stage = SqlStage.createSqlStage(
                        metadata,
                        stageId,
                        fragment,
                        stageRegistry.getTables(fragment.getId()),
                        remoteTaskFactory,
                        session,
                        summarizeTaskInfo,
                        nodeTaskMap,
                        nodeManager,
                        queryStateMachine.getStateMachineExecutor(),
                        tracer,
                        schedulerSpan,
                        schedulerStats,
                        bucketCountProvider);
                closer.register(stage::abort);
                stageRegistry.add(stage);
                stage.addFinalStageInfoListener(_ -> queryStateMachine.updateFinalQueryInfo(() -> Optional.ofNullable(stageRegistry.getStages())));

                ImmutableMap.Builder<PlanFragmentId, Exchange> sourceExchangesBuilder = ImmutableMap.builder();
                Map<PlanFragmentId, OutputDataSizeEstimate> sourceOutputEstimatesByFragmentId = new HashMap<>();
                for (SubPlan source : subPlan.getChildren()) {
                    PlanFragmentId sourceFragmentId = source.getFragment().getId();
                    StageId sourceStageId = getStageId(sourceFragmentId);
                    StageExecution sourceStageExecution = getStageExecution(sourceStageId);
                    sourceExchangesBuilder.put(sourceFragmentId, sourceStageExecution.getExchange());
                    OutputDataSizeEstimate outputDataSizeResult = sourceOutputSizeEstimates.get(sourceStageId);
                    if (outputDataSizeResult != null) {
                        sourceOutputEstimatesByFragmentId.put(sourceFragmentId, outputDataSizeResult);
                    }
                    stageConsumers.put(sourceStageExecution.getStageId(), stageId);
                }

                List<StageExecution> sourceStageExecutions = subPlan.getChildren().stream()
                        .map(source -> getStageExecution(getStageId(source.getFragment().getId())))
                        .collect(toImmutableList());

                Map<PlanFragmentId, StageExecution> sourcesByFragment = sourceStageExecutions.stream()
                        .collect(toImmutableMap(StageExecution::getStageFragmentId, identity()));
                Supplier<Map<PlanNodeId, OutputDataSizeEstimate>> outputDataSizeEstimates = () -> {
                    ImmutableMap.Builder<PlanNodeId, OutputDataSizeEstimate> estimates = ImmutableMap.builder();
                    for (RemoteSourceNode remoteSource : fragment.getRemoteSourceNodes()) {
                        List<OutputDataSizeEstimate> sourceEstimates = remoteSource.getSourceFragmentIds().stream()
                                .map(sourceFragmentId -> {
                                    OutputDataSizeEstimate finalEstimate = sourcesByFragment.get(sourceFragmentId).finalOutputDataSize;
                                    return finalEstimate != null ? finalEstimate : sourceOutputEstimatesByFragmentId.get(sourceFragmentId);
                                })
                                .toList();
                        // Unknown input sizes must not be treated as empty input when merging partitions.
                        if (sourceEstimates.stream().noneMatch(Objects::isNull)) {
                            estimates.put(remoteSource.getId(), OutputDataSizeEstimate.merge(sourceEstimates));
                        }
                    }
                    return estimates.buildOrThrow();
                };

                Map<PlanFragmentId, Exchange> sourceExchanges = sourceExchangesBuilder.buildOrThrow();
                EventDrivenTaskSource taskSource = closer.register(taskSourceFactory.create(
                        session,
                        stage.getStageSpan(),
                        fragment,
                        sourceExchanges,
                        partitioningSchemeFactory.get(fragment.getPartitioning(), fragment.getPartitionCount()),
                        stage::recordSplitSourceMetrics,
                        outputDataSizeEstimates,
                        dynamicFilterService.isRuntimeConstraintWiringEnabled(queryStateMachine.getQueryId())));

                FaultTolerantPartitioningScheme sinkPartitioningScheme = partitioningSchemeFactory.get(
                        fragment.getOutputPartitioningScheme().getPartitioning().getHandle(),
                        fragment.getOutputPartitioningScheme().getPartitionCount());
                QueryId queryId = queryStateMachine.getQueryId();
                ExchangeContext exchangeContext = new ExchangeContextInstance(
                        queryId,
                        new ExchangeId("external-exchange-" + stage.getStageId().id()),
                        schedulerSpan);

                boolean preserveOrderWithinPartition = rootFragment && stage.getFragment().getPartitioning().equals(SINGLE_DISTRIBUTION);
                Exchange exchange = closer.register(exchangeManager.createExchange(
                        exchangeContext,
                        sinkPartitioningScheme.getPartitionCount(),
                        preserveOrderWithinPartition));
                exchangeMetricsCollector.register(queryId, exchange);

                if (eager) {
                    sourceExchanges.values().forEach(sourceExchange -> sourceExchange.setSourceHandlesDeliveryMode(EAGER));
                }

                Function<PlanFragmentId, PlanFragment> planFragmentLookup = planFragmentId -> {
                    StageExecution stageExecution = stageExecutions.get(getStageId(planFragmentId));
                    checkArgument(stageExecution != null, "stage for fragment %s not started yet", planFragmentId);
                    return stageExecution.getStageInfo().plan();
                };

                StageExecution execution = new StageExecution(
                        taskDescriptorStorage,
                        taskFailures,
                        stage,
                        taskSource,
                        sinkPartitioningScheme,
                        exchange,
                        sourceStageExecutions,
                        stageExecutionStats,
                        memoryEstimatorFactory.createPartitionMemoryEstimator(session, fragment, planFragmentLookup),
                        outputStatsEstimator,
                        // do not retry coordinator only tasks
                        shouldRetry(stage) ? maxTaskExecutionAttempts : 1,
                        schedulingPriority,
                        eager,
                        speculative,
                        dynamicFilterService);

                stageExecutions.put(execution.getStageId(), execution);

                for (StageExecution sourceExecution : sourceStageExecutions) {
                    execution.setSourceOutputSelector(sourceExecution.getStageFragmentId(), sourceExecution.getSinkOutputSelector());
                }
            }
            catch (Throwable t) {
                try {
                    closer.close();
                }
                catch (Throwable closerFailure) {
                    if (closerFailure != t) {
                        t.addSuppressed(closerFailure);
                    }
                }
                throw t;
            }
        }

        private static boolean shouldRetry(SqlStage stage)
        {
            boolean coordinatorStage = stage.getFragment().getPartitioning().equals(COORDINATOR_DISTRIBUTION);

            if (!coordinatorStage) {
                return true;
            }

            // If coordinator stage is processing workers data we want to enable retries.
            // Even if coordinator is working fine the task from coordinator stage may fail e.g. if
            // upstream task fails while data it produces is speculatively processed by coordinator stage task.
            return !stage.getFragment().getRemoteSourceNodes().isEmpty();
        }

        private StageId getStageId(PlanFragmentId fragmentId)
        {
            return StageId.create(queryStateMachine.getQueryId(), fragmentId);
        }

        private void scheduleTasks()
        {
            scheduleTasks(EAGER_SPECULATIVE);
            scheduleTasks(STANDARD);
            if (!preSchedulingTaskContexts.hasTasksWaitingForNode(STANDARD)) {
                scheduleTasks(SPECULATIVE);
            }
        }

        private void scheduleTasks(TaskExecutionClass executionClass)
        {
            long tasksWaitingForNode = preSchedulingTaskContexts.getTasksWaitingForNodeCount(executionClass);
            while (!schedulingQueue.isEmpty(executionClass) && tasksWaitingForNode < maxTasksWaitingForNode) {
                PrioritizedScheduledTask scheduledTask = schedulingQueue.pollOrThrow(executionClass);

                StageExecution stageExecution = getStageExecution(scheduledTask.task().stageId());
                if (stageExecution.getState().isDone()) {
                    continue;
                }
                int partitionId = scheduledTask.task().partitionId();
                Optional<NodeRequirements> nodeRequirements = stageExecution.getNodeRequirements(partitionId);
                if (nodeRequirements.isEmpty()) {
                    // execution finished
                    continue;
                }
                MemoryRequirements memoryRequirements = stageExecution.getMemoryRequirements(partitionId);
                NodeLease lease = nodeAllocator.acquire(nodeRequirements.get(), memoryRequirements.getRequiredMemory(), scheduledTask.getExecutionClass());
                lease.getNode().addListener(() -> eventQueue.add(new TaskNodeLeaseCompletedEvent(scheduledTask.task())), queryExecutor);
                preSchedulingTaskContexts.addContext(scheduledTask.task(), lease, scheduledTask.getExecutionClass());
                tasksWaitingForNode++;
            }
        }

        private void processNodeAcquisitions()
        {
            Iterator<Entry<ScheduledTask, PreSchedulingTaskContext>> iterator = preSchedulingTaskContexts.entries().iterator();
            List<ScheduledTask> contextsToRemove = new ArrayList<>();
            while (iterator.hasNext()) {
                Entry<ScheduledTask, PreSchedulingTaskContext> entry = iterator.next();
                ScheduledTask scheduledTask = entry.getKey();
                PreSchedulingTaskContext context = entry.getValue();
                if (context.isWaitingForSinkInstanceHandle()) {
                    verify(context.getNodeLease().getNode().isDone(), "isWaitingForSinkInstanceHandle true but node not set");
                    continue; // this entry is already in the isWaitingForSinkInstanceHandle phase
                }

                NodeLease nodeLease = context.getNodeLease();
                StageExecution stageExecution = getStageExecution(scheduledTask.stageId());
                if (stageExecution.getState().isDone()) {
                    contextsToRemove.add(scheduledTask);
                    nodeLease.release();
                }
                else if (!context.isWaitingForNode()) {
                    context.setWaitingForSinkInstanceHandle(true);
                    Optional<GetExchangeSinkInstanceHandleResult> getExchangeSinkInstanceHandleResult = stageExecution.getExchangeSinkInstanceHandle(scheduledTask.partitionId());
                    if (getExchangeSinkInstanceHandleResult.isPresent()) {
                        CompletableFuture<ExchangeSinkInstanceHandle> sinkInstanceHandleFuture = getExchangeSinkInstanceHandleResult.get().exchangeSinkInstanceHandleFuture();
                        sinkInstanceHandleFuture.whenComplete((sinkInstanceHandle, throwable) -> {
                            if (throwable != null) {
                                eventQueue.add(new StageFailureEvent(scheduledTask.stageId, throwable));
                            }
                            else {
                                eventQueue.add(new SinkInstanceHandleAcquiredEvent(
                                        scheduledTask.stageId(),
                                        scheduledTask.partitionId(),
                                        nodeLease,
                                        getExchangeSinkInstanceHandleResult.get().attempt(),
                                        sinkInstanceHandle));
                            }
                        });
                    }
                    else {
                        contextsToRemove.add(scheduledTask);
                        nodeLease.release();
                    }
                }
            }
            contextsToRemove.forEach(preSchedulingTaskContexts::removeContext);
        }

        private void updateMemoryRequirements()
        {
            // update memory requirements for stages
            // it will update memory requirements regarding tasks which have node acquired and remote task created
            for (StageExecution stageExecution : stageExecutions.values()) {
                stageExecution.updateMemoryRequirements();
            }

            // update pending acquires
            for (Entry<ScheduledTask, PreSchedulingTaskContext> entry : preSchedulingTaskContexts.entries()) {
                ScheduledTask scheduledTask = entry.getKey();
                PreSchedulingTaskContext taskContext = entry.getValue();

                MemoryRequirements currentPartitionMemoryRequirements = stageExecutions.get(scheduledTask.stageId()).getMemoryRequirements(scheduledTask.partitionId());
                taskContext.getNodeLease().setMemoryRequirement(currentPartitionMemoryRequirements.getRequiredMemory());
            }
        }

        @Override
        public Void onSinkInstanceHandleAcquired(SinkInstanceHandleAcquiredEvent sinkInstanceHandleAcquiredEvent)
        {
            ScheduledTask scheduledTask = new ScheduledTask(sinkInstanceHandleAcquiredEvent.getStageId(), sinkInstanceHandleAcquiredEvent.getPartitionId());
            PreSchedulingTaskContext context = preSchedulingTaskContexts.getContext(scheduledTask);
            verify(context != null, "expected %s in preSchedulingTaskContexts", scheduledTask);
            verify(context.getNodeLease().getNode().isDone(), "expected node set for %s", scheduledTask);
            verify(context.isWaitingForSinkInstanceHandle(), "expected isWaitingForSinkInstanceHandle set for %s", scheduledTask);
            NodeLease nodeLease = sinkInstanceHandleAcquiredEvent.getNodeLease();
            int partitionId = sinkInstanceHandleAcquiredEvent.getPartitionId();
            StageId stageId = sinkInstanceHandleAcquiredEvent.getStageId();
            int attempt = sinkInstanceHandleAcquiredEvent.getAttempt();
            ExchangeSinkInstanceHandle sinkInstanceHandle = sinkInstanceHandleAcquiredEvent.getSinkInstanceHandle();
            StageExecution stageExecution = getStageExecution(stageId);
            if (stageExecution.needsStandardAdmission(partitionId) && context.getExecutionClass() != STANDARD) {
                // the retired wiring attempt's lease is released, and its data attempt acquires a node through standard admission
                preSchedulingTaskContexts.removeContext(scheduledTask);
                nodeLease.release();
                schedulingQueue.addOrUpdate(PrioritizedScheduledTask.create(stageId, partitionId, stageExecution.schedulingPriority));
                return null;
            }

            Optional<RemoteTask> remoteTask = stageExecution.schedule(partitionId, sinkInstanceHandle, attempt, nodeLease, context.getExecutionClass().isSpeculative());
            // The context stays registered while schedule() runs, so that scheduler cleanup releases the node lease when it throws.
            preSchedulingTaskContexts.removeContext(scheduledTask);
            remoteTask.ifPresent(task -> {
                task.addStateChangeListener(createExchangeSinkInstanceHandleUpdateRequiredListener());
                task.addStateChangeListener(taskStatus -> {
                    if (taskStatus.state().isDone()) {
                        nodeLease.release();
                    }
                });

                // we observed it may happen that final task info notification may be lost.
                // in such case query progression will be blocked.
                // the code below is a stop-gap to mitigate this issue and unblock or fail query
                // until we find and fix the bug
                AtomicBoolean finalTaskInfoReceived = new AtomicBoolean();
                AtomicBoolean taskCompletedEventSent = new AtomicBoolean();
                task.addStateChangeListener(taskStatus -> {
                    if (!taskStatus.state().isDone()) {
                        return;
                    }
                    switch (taskStatus.state()) {
                        case FINISHED -> scheduledExecutorService.schedule(() -> {
                            if (!finalTaskInfoReceived.get()) {
                                log.error("Did not receive final task info for task %s after it FINISHED; internal inconsistency; failing query", task.getTaskId());
                                queryStateMachine.transitionToFailed(new TrinoException(GENERIC_INTERNAL_ERROR, "Did not receive final task info for task after it finished; failing query"));
                            }
                        }, NO_FINAL_TASK_INFO_CHECK_INTERVAL.toMillis(), MILLISECONDS);
                        case CANCELED, ABORTED, FAILED -> scheduledExecutorService.schedule(() -> {
                            if (!finalTaskInfoReceived.get()) {
                                log.error("Did not receive final task info for task %s after it %s; internal inconsistency; finalizing task info locally and marking task failed in scheduler", task.getTaskId(), taskStatus.state());
                                task.forceFinalizationUsingTaskStatus();
                                if (taskCompletedEventSent.compareAndSet(false, true)) {
                                    eventQueue.add(new RemoteTaskCompletedEvent(taskStatus));
                                }
                            }
                        }, NO_FINAL_TASK_INFO_CHECK_INTERVAL.toMillis(), MILLISECONDS);
                        default -> throw new IllegalStateException("Unexpected task state: " + taskStatus.state());
                    }
                });

                task.addFinalTaskInfoListener(_ -> finalTaskInfoReceived.set(true));
                task.addFinalTaskInfoListener(taskExecutionStats::update);
                task.addFinalTaskInfoListener(taskInfo -> {
                    if (taskCompletedEventSent.compareAndSet(false, true)) {
                        eventQueue.add(new RemoteTaskCompletedEvent(taskInfo.taskStatus()));
                    }
                    else {
                        log.warn("Final task info for task %s received late; state = %s", task.getTaskId(), taskInfo.taskStatus().state());
                    }
                });
                nodeLease.attachTaskId(task.getTaskId());
                task.start();
                if (!stageExecution.isWiringOnly(partitionId) && queryStateMachine.getQueryState() == QueryState.STARTING) {
                    queryStateMachine.transitionToRunning();
                }
            });
            if (remoteTask.isEmpty()) {
                nodeLease.release();
            }
            return null;
        }

        @Override
        public Void onTaskNodeLeaseCompleted(TaskNodeLeaseCompletedEvent event)
        {
            preSchedulingTaskContexts.markWaitingForNodeCompleted(event.getScheduledTask());
            return null;
        }

        private StateChangeListener<TaskStatus> createExchangeSinkInstanceHandleUpdateRequiredListener()
        {
            AtomicLong respondedToVersion = new AtomicLong(-1);
            return taskStatus -> {
                OutputBufferStatus outputBufferStatus = taskStatus.outputBufferStatus();
                if (outputBufferStatus.outputBuffersVersion().isEmpty()) {
                    return;
                }
                if (!outputBufferStatus.exchangeSinkInstanceHandleUpdateRequired()) {
                    return;
                }
                long remoteVersion = outputBufferStatus.outputBuffersVersion().orElseThrow();
                while (true) {
                    long localVersion = respondedToVersion.get();
                    if (remoteVersion <= localVersion) {
                        // version update is scheduled or sent already but got not propagated yet
                        break;
                    }
                    if (respondedToVersion.compareAndSet(localVersion, remoteVersion)) {
                        eventQueue.add(new RemoteTaskExchangeSinkUpdateRequiredEvent(taskStatus));
                        break;
                    }
                }
            };
        }

        private void loadMoreTaskDescriptorsIfNecessary()
        {
            for (StageExecution stageExecution : stageExecutions.values()) {
                boolean shouldLoadMoreTaskDescriptors = schedulingQueue.shouldLoadMoreTaskDescriptors(stageExecution.getSchedulingPriority(), maxTasksWaitingForExecution);
                if (shouldLoadMoreTaskDescriptors || stageExecution.hasOpenTaskRunning() || stageExecution.isEager()) {
                    stageExecution.loadMoreTaskDescriptors().ifPresent(future -> Futures.addCallback(future, new FutureCallback<>()
                    {
                        @Override
                        public void onSuccess(AssignmentResult result)
                        {
                            // We need to process even empty events here so stageExecution.taskDescriptorLoadingComplete()
                            // is called in event handler. Otherwise, IdempotentSplitSource may be not called again
                            // if there is no other SplitAssignmentEvent for this stage in queue.
                            eventQueue.add(new SplitAssignmentEvent(stageExecution.getStageId(), result));
                        }

                        @Override
                        public void onFailure(Throwable t)
                        {
                            eventQueue.add(new StageFailureEvent(stageExecution.getStageId(), t));
                        }
                    }, queryExecutor));
                }
            }
        }

        public void abort()
        {
            eventQueue.clear();
            eventQueue.add(Event.ABORT);
        }

        @Override
        public Void onRemoteTaskCompleted(RemoteTaskCompletedEvent event)
        {
            TaskStatus taskStatus = event.getTaskStatus();
            TaskId taskId = taskStatus.taskId();
            TaskState taskState = taskStatus.state();
            StageExecution stageExecution = getStageExecution(taskId.stageId());

            if (stageExecution.getState().isDone()) {
                return null;
            }

            if (taskState == TaskState.FINISHED) {
                Optional<List<PrioritizedScheduledTask>> failOverrideReplacementTasks = stageExecution.taskFinished(taskId, taskStatus);
                failOverrideReplacementTasks.ifPresent(prioritizedScheduledTasks -> prioritizedScheduledTasks.forEach(schedulingQueue::addOrUpdate));
            }
            else if (taskState == TaskState.FAILED) {
                ExecutionFailureInfo failureInfo = taskStatus.failures().stream()
                        .findFirst()
                        .map(this::rewriteTransportFailure)
                        .orElseGet(() -> toFailure(new TrinoException(GENERIC_INTERNAL_ERROR, "A task failed for an unknown reason")));

                List<PrioritizedScheduledTask> replacementTasks = stageExecution.taskFailed(taskId, failureInfo, taskStatus);
                replacementTasks.forEach(schedulingQueue::addOrUpdate);

                // When tasks fail for some intermittent reason, delay scheduling retries
                if (shouldDelayScheduling(failureInfo.errorCode())) {
                    schedulingDelayer.startOrProlongDelayIfNecessary();
                    scheduledExecutorService.schedule(() -> eventQueue.add(Event.WAKE_UP), schedulingDelayer.getRemainingDelayInMillis(), MILLISECONDS);
                }
            }

            // update output selectors
            ExchangeSourceOutputSelector outputSelector = stageExecution.getSinkOutputSelector();
            for (StageId consumerStageId : stageConsumers.get(stageExecution.getStageId())) {
                getStageExecution(consumerStageId).setSourceOutputSelector(stageExecution.getStageFragmentId(), outputSelector);
            }
            return null;
        }

        @Override
        public Void onRemoteTaskExchangeSinkUpdateRequired(RemoteTaskExchangeSinkUpdateRequiredEvent event)
        {
            TaskId taskId = event.getTaskStatus().taskId();
            StageExecution stageExecution = getStageExecution(taskId.stageId());
            stageExecution.initializeUpdateOfExchangeSinkInstanceHandle(taskId, eventQueue);
            return null;
        }

        @Override
        public Void onRemoteTaskExchangeUpdatedSinkAcquired(RemoteTaskExchangeUpdatedSinkAcquired event)
        {
            TaskId taskId = event.getTaskId();
            StageExecution stageExecution = getStageExecution(taskId.stageId());
            stageExecution.finalizeUpdateOfExchangeSinkInstanceHandle(taskId, event.getExchangeSinkInstanceHandle());
            return null;
        }

        @Override
        public Void onSplitAssignment(SplitAssignmentEvent event)
        {
            StageExecution stageExecution = getStageExecution(event.getStageId());
            AssignmentResult assignment = event.getAssignmentResult();
            for (Partition partition : assignment.partitionsAdded()) {
                stageExecution.addPartition(partition.partitionId(), partition.nodeRequirements());
            }
            for (PartitionUpdate partitionUpdate : assignment.partitionUpdates()) {
                Optional<PrioritizedScheduledTask> scheduledTask = stageExecution.updatePartition(
                        partitionUpdate.partitionId(),
                        partitionUpdate.planNodeId(),
                        partitionUpdate.readyForScheduling(),
                        partitionUpdate.splits(),
                        partitionUpdate.noMoreSplits(),
                        partitionUpdate.wiringOnly());
                scheduledTask.ifPresent(this::enqueueTask);
            }
            assignment.sealedPartitions().forEach(partitionId -> {
                Optional<PrioritizedScheduledTask> scheduledTask = stageExecution.sealPartition(partitionId);
                scheduledTask.ifPresent(this::enqueueTask);
            });
            if (assignment.noMorePartitions()) {
                stageExecution.noMorePartitions();
            }
            stageExecution.taskDescriptorLoadingComplete();
            return null;
        }

        private void enqueueTask(PrioritizedScheduledTask task)
        {
            PreSchedulingTaskContext context = preSchedulingTaskContexts.getContext(task.task());
            if (context != null) {
                // An initialization lease already in flight must complete before its
                // replacement can acquire a node through standard admission.
                StageExecution stage = getStageExecution(task.task().stageId());
                if (!stage.needsStandardAdmission(task.task().partitionId())) {
                    preSchedulingTaskContexts.setExecutionClass(task.task(), task.getExecutionClass());
                    context.getNodeLease().setExecutionClass(task.getExecutionClass());
                }
                return;
            }
            schedulingQueue.addOrUpdate(task);
        }

        @Override
        public Void onStageFailure(StageFailureEvent event)
        {
            StageExecution stageExecution = getStageExecution(event.getStageId());
            stageExecution.fail(event.getFailure());
            return null;
        }

        private StageExecution getStageExecution(StageId stageId)
        {
            StageExecution execution = stageExecutions.get(stageId);
            checkState(execution != null, "stage execution does not exist for stage: %s", stageId);
            return execution;
        }

        private boolean shouldDelayScheduling(@Nullable ErrorCode errorCode)
        {
            return errorCode == null || errorCode.getType() == INTERNAL_ERROR || errorCode.getType() == EXTERNAL;
        }

        private ExecutionFailureInfo rewriteTransportFailure(ExecutionFailureInfo executionFailureInfo)
        {
            if (executionFailureInfo.remoteHost() == null || !nodeManager.isGone(executionFailureInfo.remoteHost())) {
                return executionFailureInfo;
            }

            return new ExecutionFailureInfo(
                    executionFailureInfo.type(),
                    executionFailureInfo.message(),
                    executionFailureInfo.cause(),
                    executionFailureInfo.suppressed(),
                    executionFailureInfo.stack(),
                    executionFailureInfo.errorLocation(),
                    REMOTE_HOST_GONE.toErrorCode(),
                    executionFailureInfo.remoteHost());
        }

        @VisibleForTesting
        static class PreSchedulingTaskContexts
        {
            private static final int MAX_CONTEXTS_TO_LOG = 10;

            private final Map<ScheduledTask, PreSchedulingTaskContext> contexts = new HashMap<>();
            private final Map<TaskExecutionClass, AtomicInteger> waitCounters;

            public PreSchedulingTaskContexts()
            {
                ImmutableMap.Builder<TaskExecutionClass, AtomicInteger> waitCountersBuilder = ImmutableMap.builder();
                for (TaskExecutionClass executionClass : TaskExecutionClass.values()) {
                    waitCountersBuilder.put(executionClass, new AtomicInteger());
                }
                waitCounters = waitCountersBuilder.buildOrThrow();
            }

            public Collection<PreSchedulingTaskContext> listContexts()
            {
                return unmodifiableCollection(contexts.values());
            }

            public Set<Entry<ScheduledTask, PreSchedulingTaskContext>> entries()
            {
                return unmodifiableSet(contexts.entrySet());
            }

            public void markWaitingForNodeCompleted(ScheduledTask scheduledTask)
            {
                PreSchedulingTaskContext context = contexts.get(scheduledTask);
                if (context == null) {
                    // stage could already be completed in the meantime
                    return;
                }
                context.markWaitingForNodeCompleted();
                waitCounters.get(context.getExecutionClass()).decrementAndGet();
            }

            private boolean hasTasksWaitingForNode(TaskExecutionClass executionClass)
            {
                return waitCounters.get(executionClass).get() > 0;
            }

            private long getTasksWaitingForNodeCount(TaskExecutionClass executionClass)
            {
                return waitCounters.get(executionClass).get();
            }

            public void clear()
            {
                contexts.clear();
            }

            public PreSchedulingTaskContext getContext(ScheduledTask task)
            {
                return contexts.get(task);
            }

            public void addContext(ScheduledTask task, NodeLease nodeLease, TaskExecutionClass executionClass)
            {
                verify(!contexts.containsKey(task), "context already present for %s; did we get a duplicate task in scheduling queue?", task);
                PreSchedulingTaskContext context = new PreSchedulingTaskContext(nodeLease, executionClass);
                contexts.put(task, context);
                waitCounters.get(context.getExecutionClass()).incrementAndGet();
            }

            public PreSchedulingTaskContext removeContext(ScheduledTask task)
            {
                PreSchedulingTaskContext context = contexts.remove(task);
                verify(context != null, "expected %s in preSchedulingTaskContexts", task);
                if (context.isWaitingForNode()) {
                    // The context was removed while the node was still being acquired. This can happen if we decide to kill the stage.
                    context.markWaitingForNodeCompleted();
                    waitCounters.get(context.getExecutionClass()).decrementAndGet();
                }
                return context;
            }

            public void setExecutionClass(ScheduledTask task, TaskExecutionClass executionClass)
            {
                PreSchedulingTaskContext context = contexts.get(task);
                verify(context != null, "context not found for %s", task);
                if (context.isWaitingForNode() && executionClass != context.getExecutionClass()) {
                    waitCounters.get(context.getExecutionClass()).decrementAndGet();
                    waitCounters.get(executionClass).incrementAndGet();
                }
                context.setExecutionClass(executionClass);
            }

            @Override
            public String toString()
            {
                return toStringHelper(this)
                        .add("taskCount", contexts.size())
                        .add("waitCounters", waitCounters)
                        .add("contexts", contexts.entrySet().stream().limit(MAX_CONTEXTS_TO_LOG).toList())
                        .add("omittedContexts", Math.max(0, contexts.size() - MAX_CONTEXTS_TO_LOG))
                        .toString();
            }
        }
    }

    public static class StageExecution
    {
        private final TaskDescriptorStorage taskDescriptorStorage;
        private final Queue<Entry<TaskId, RuntimeException>> taskFailures;

        private final SqlStage stage;
        private final EventDrivenTaskSource taskSource;
        private final FaultTolerantPartitioningScheme sinkPartitioningScheme;
        private final Exchange exchange;
        private final List<StageExecution> sourceStageExecutions;
        private final StageExecutionStats stageExecutionStats;
        private final PartitionMemoryEstimator partitionMemoryEstimator;
        private final OutputStatsEstimator outputStatsEstimator;
        private final int maxTaskExecutionAttempts;
        private int schedulingPriority;
        private final boolean eager;
        private boolean speculative;

        private final DynamicFilterService dynamicFilterService;
        private final long[] outputDataSize;
        @Nullable
        private volatile OutputDataSizeEstimate finalOutputDataSize;
        private long outputRowCount;

        private final Int2ObjectMap<StagePartition> partitions = new Int2ObjectOpenHashMap<>();
        private boolean noMorePartitions;

        private final IntSet runningPartitions = new IntOpenHashSet();
        private final IntSet remainingPartitions = new IntOpenHashSet();

        private ExchangeSourceOutputSelector.Builder sinkOutputSelectorBuilder;
        private ExchangeSourceOutputSelector finalSinkOutputSelector;

        private final Set<PlanNodeId> remoteSourceIds;
        private final Map<PlanFragmentId, RemoteSourceNode> remoteSources;
        private final Map<PlanFragmentId, ExchangeSourceOutputSelector> sourceOutputSelectors = new HashMap<>();

        private boolean taskDescriptorLoadingActive;
        private boolean exchangeClosed;

        private final long startTime;
        private OptionalLong nonSpeculativeSwitchTime;

        private MemoryRequirements initialMemoryRequirements;

        private StageExecution(
                TaskDescriptorStorage taskDescriptorStorage,
                Queue<Entry<TaskId, RuntimeException>> taskFailures,
                SqlStage stage,
                EventDrivenTaskSource taskSource,
                FaultTolerantPartitioningScheme sinkPartitioningScheme,
                Exchange exchange,
                List<StageExecution> sourceStageExecutions,
                StageExecutionStats stageExecutionStats,
                PartitionMemoryEstimator partitionMemoryEstimator,
                OutputStatsEstimator outputStatsEstimator,
                int maxTaskExecutionAttempts,
                int schedulingPriority,
                boolean eager,
                boolean speculative,
                DynamicFilterService dynamicFilterService)
        {
            this.taskDescriptorStorage = requireNonNull(taskDescriptorStorage, "taskDescriptorStorage is null");
            this.taskFailures = requireNonNull(taskFailures, "taskFailures is null");
            this.stage = requireNonNull(stage, "stage is null");
            this.taskSource = requireNonNull(taskSource, "taskSource is null");
            this.sinkPartitioningScheme = requireNonNull(sinkPartitioningScheme, "sinkPartitioningScheme is null");
            this.exchange = requireNonNull(exchange, "exchange is null");
            this.sourceStageExecutions = ImmutableList.copyOf(requireNonNull(sourceStageExecutions, "sourceStageExecutions is null"));
            this.stageExecutionStats = requireNonNull(stageExecutionStats, "stageExecutionStats is null");
            this.partitionMemoryEstimator = requireNonNull(partitionMemoryEstimator, "partitionMemoryEstimator is null");
            this.outputStatsEstimator = requireNonNull(outputStatsEstimator, "outputStatsEstimator is null");
            this.maxTaskExecutionAttempts = maxTaskExecutionAttempts;
            this.schedulingPriority = schedulingPriority;
            this.eager = eager;
            this.speculative = speculative;
            this.startTime = System.nanoTime();
            this.nonSpeculativeSwitchTime = speculative ? OptionalLong.empty() : OptionalLong.of(startTime);
            this.dynamicFilterService = requireNonNull(dynamicFilterService, "dynamicFilterService is null");
            outputDataSize = new long[sinkPartitioningScheme.getPartitionCount()];
            sinkOutputSelectorBuilder = ExchangeSourceOutputSelector.builder(ImmutableSet.of(exchange.getId()));
            ImmutableMap.Builder<PlanFragmentId, RemoteSourceNode> remoteSources = ImmutableMap.builder();
            ImmutableSet.Builder<PlanNodeId> remoteSourceIds = ImmutableSet.builder();
            for (RemoteSourceNode remoteSource : stage.getFragment().getRemoteSourceNodes()) {
                remoteSourceIds.add(remoteSource.getId());
                remoteSource.getSourceFragmentIds().forEach(fragmentId -> remoteSources.put(fragmentId, remoteSource));
            }
            this.remoteSourceIds = remoteSourceIds.build();
            this.remoteSources = remoteSources.buildOrThrow();
            this.initialMemoryRequirements = computeCurrentInitialMemoryRequirements();
        }

        private MemoryRequirements computeCurrentInitialMemoryRequirements()
        {
            return partitionMemoryEstimator.getInitialMemoryRequirements();
        }

        private void updateMemoryRequirements()
        {
            MemoryRequirements newInitialMemoryRequirements = computeCurrentInitialMemoryRequirements();
            if (initialMemoryRequirements.equals(newInitialMemoryRequirements)) {
                return;
            }

            initialMemoryRequirements = newInitialMemoryRequirements;

            for (StagePartition partition : partitions.values()) {
                if (partition.isFinished()) {
                    continue;
                }

                partition.updateInitialMemoryRequirements(initialMemoryRequirements);
            }
        }

        public StageId getStageId()
        {
            return stage.getStageId();
        }

        public PlanFragmentId getStageFragmentId()
        {
            return stage.getFragment().getId();
        }

        public PlanFragment getStageFragment()
        {
            return stage.getFragment();
        }

        public StageState getState()
        {
            return stage.getState();
        }

        public StageInfo getStageInfo()
        {
            return stage.getStageInfo();
        }

        public Exchange getExchange()
        {
            return exchange;
        }

        public boolean isExchangeClosed()
        {
            return exchangeClosed;
        }

        public void addPartition(int partitionId, NodeRequirements nodeRequirements)
        {
            if (getState().isDone()) {
                return;
            }

            ExchangeSinkHandle exchangeSinkHandle = exchange.addSink(partitionId);
            StagePartition partition = new StagePartition(
                    taskDescriptorStorage,
                    stage.getStageId(),
                    partitionId,
                    exchangeSinkHandle,
                    remoteSourceIds,
                    nodeRequirements,
                    initialMemoryRequirements,
                    maxTaskExecutionAttempts);
            checkState(partitions.putIfAbsent(partitionId, partition) == null, "partition with id %s already exist in stage %s", partitionId, stage.getStageId());
            getSourceOutputSelectors().forEach(partition::updateExchangeSourceOutputSelector);
            remainingPartitions.add(partitionId);
        }

        public Optional<PrioritizedScheduledTask> updatePartition(
                int taskPartitionId,
                PlanNodeId planNodeId,
                boolean readyForScheduling,
                ListMultimap<Integer, Split> splits, // sourcePartitionId -> splits
                boolean noMoreSplits,
                boolean wiringOnly)
        {
            if (getState().isDone()) {
                return Optional.empty();
            }

            StagePartition partition = getStagePartition(taskPartitionId);
            boolean wiringCompleted = !wiringOnly && readyForScheduling && partition.isWiringOnly();
            if (wiringCompleted) {
                retireWiringTask(partition);
            }
            partition.addSplits(planNodeId, splits, noMoreSplits);
            if (readyForScheduling && !partition.isTaskScheduled()) {
                if (wiringOnly) {
                    partition.setWiringOnly();
                }
                partition.setTaskScheduled(true);
                PrioritizedScheduledTask task;
                if (wiringOnly) {
                    task = PrioritizedScheduledTask.createSpeculative(stage.getStageId(), taskPartitionId, schedulingPriority, true);
                }
                else if (speculative && !wiringCompleted) {
                    task = PrioritizedScheduledTask.createSpeculative(stage.getStageId(), taskPartitionId, schedulingPriority, eager);
                }
                else {
                    task = PrioritizedScheduledTask.create(stage.getStageId(), taskPartitionId, schedulingPriority);
                }
                return Optional.of(task);
            }
            return Optional.empty();
        }

        public Optional<PrioritizedScheduledTask> sealPartition(int partitionId)
        {
            if (getState().isDone()) {
                return Optional.empty();
            }

            StagePartition partition = getStagePartition(partitionId);
            if (partition.isWiringOnly()) {
                retireWiringTask(partition);
            }
            partition.seal();

            if (!partition.isRunning()) {
                // if partition is not yet running update its priority as it is no longer speculative
                return Optional.of(PrioritizedScheduledTask.create(stage.getStageId(), partitionId, schedulingPriority));
            }

            // TODO: split into smaller partitions here if necessary (for example if a task for a given partition failed with out of memory)

            return Optional.empty();
        }

        private void retireWiringTask(StagePartition partition)
        {
            for (RemoteTask task : partition.retireWiringTasks()) {
                dynamicFilterService.taskFinished(task.getTaskId(), false, task.getTaskStatus().runtimeConstraintContributionsSequence());
                task.abort();
            }
            runningPartitions.remove(partition.partitionId);
        }

        public boolean isWiringOnly(int partitionId)
        {
            return getStagePartition(partitionId).isWiringOnly();
        }

        public boolean needsStandardAdmission(int partitionId)
        {
            StagePartition partition = getStagePartition(partitionId);
            return partition.wiringInitialized && !partition.isWiringOnly();
        }

        public void noMorePartitions()
        {
            noMorePartitions = true;
            dynamicFilterService.stageCannotScheduleMoreTasks(stage.getStageId(), 0, ImmutableSet.copyOf(partitions.keySet()));
            if (getState().isDone()) {
                return;
            }

            if (remainingPartitions.isEmpty()) {
                finish();
            }
        }

        public boolean isNoMorePartitions()
        {
            return noMorePartitions;
        }

        public int getPartitionsCount()
        {
            checkState(noMorePartitions, "noMorePartitions not set yet");
            return partitions.size();
        }

        public int getRemainingPartitionsCount()
        {
            checkState(noMorePartitions, "noMorePartitions not set yet");
            return remainingPartitions.size();
        }

        public void closeExchange()
        {
            if (exchangeClosed) {
                return;
            }

            exchange.close();
            exchangeClosed = true;
        }

        public Optional<GetExchangeSinkInstanceHandleResult> getExchangeSinkInstanceHandle(int partitionId)
        {
            if (getState().isDone()) {
                return Optional.empty();
            }

            StagePartition partition = getStagePartition(partitionId);
            verify(partition.getRemainingAttempts() >= 0, "remaining attempts is expected to be greater than or equal to zero: %s", partition.getRemainingAttempts());

            if (partition.isFinished()) {
                return Optional.empty();
            }

            int attempt = partition.tasks.size();
            return Optional.of(new GetExchangeSinkInstanceHandleResult(
                    exchange.instantiateSink(partition.getExchangeSinkHandle(), attempt),
                    attempt));
        }

        public Optional<RemoteTask> schedule(int partitionId, ExchangeSinkInstanceHandle exchangeSinkInstanceHandle, int attempt, NodeLease nodeLease, boolean speculative)
        {
            InternalNode node;
            try {
                // "schedule" should be called when we have node assigned already
                node = Futures.getDone(nodeLease.getNode());
            }
            catch (ExecutionException e) {
                throw new UncheckedExecutionException(e);
            }

            if (getState().isDone()) {
                return Optional.empty();
            }

            StagePartition partition = getStagePartition(partitionId);
            verify(partition.getRemainingAttempts() >= 0, "remaining attempts is expected to be greater than or equal to zero: %s", partition.getRemainingAttempts());

            if (partition.isFinished()) {
                return Optional.empty();
            }

            Map<PlanNodeId, ExchangeSourceOutputSelector> outputSelectors = getSourceOutputSelectors();

            ListMultimap<PlanNodeId, Split> splits = ArrayListMultimap.create();
            if (!partition.isWiringOnly()) {
                splits.putAll(partition.getSplits().getSplitsFlat());
            }
            outputSelectors.forEach((planNodeId, outputSelector) -> splits.put(planNodeId, createOutputSelectorSplit(outputSelector)));

            Set<PlanNodeId> noMoreSplits = new HashSet<>();
            for (RemoteSourceNode remoteSource : stage.getFragment().getRemoteSourceNodes()) {
                ExchangeSourceOutputSelector selector = outputSelectors.get(remoteSource.getId());
                if (!partition.isWiringOnly() && selector != null && selector.isFinal() && partition.isNoMoreSplits(remoteSource.getId())) {
                    noMoreSplits.add(remoteSource.getId());
                }
            }
            for (PlanNodeId partitionedSource : stage.getFragment().getPartitionedSources()) {
                if (!partition.isWiringOnly() && partition.isNoMoreSplits(partitionedSource)) {
                    noMoreSplits.add(partitionedSource);
                }
            }
            SpoolingOutputBuffers outputBuffers = SpoolingOutputBuffers.createInitial(exchangeSinkInstanceHandle, sinkPartitioningScheme.getPartitionCount());
            Optional<RemoteTask> task = stage.createTask(
                    node,
                    partitionId,
                    attempt,
                    sinkPartitioningScheme.getBucketToPartitionMap(),
                    // FTE does not support writer scaling
                    OptionalInt.empty(),
                    outputBuffers,
                    splits,
                    noMoreSplits,
                    Optional.of(partition.getMemoryRequirements().getRequiredMemory()),
                    speculative);
            task.ifPresent(remoteTask -> {
                // record nodeLease so we can change execution class later
                partition.addTask(remoteTask, outputBuffers, nodeLease);
                runningPartitions.add(partitionId);
            });
            return task;
        }

        public int getSchedulingPriority()
        {
            return schedulingPriority;
        }

        public void setSchedulingPriority(int schedulingPriority)
        {
            this.schedulingPriority = schedulingPriority;
        }

        public boolean isEager()
        {
            return eager;
        }

        public boolean hasOpenTaskRunning()
        {
            if (getState().isDone()) {
                return false;
            }

            if (runningPartitions.isEmpty()) {
                return false;
            }

            for (int partitionId : runningPartitions) {
                StagePartition partition = getStagePartition(partitionId);
                if (!partition.isSealed()) {
                    return true;
                }
            }

            return false;
        }

        public Optional<ListenableFuture<AssignmentResult>> loadMoreTaskDescriptors()
        {
            if (getState().isDone() || taskDescriptorLoadingActive) {
                return Optional.empty();
            }
            Optional<ListenableFuture<AssignmentResult>> loadingFuture = taskSource.process();
            if (loadingFuture.isEmpty()) {
                // taskSource finished
                return Optional.empty();
            }
            taskDescriptorLoadingActive = true;
            return loadingFuture;
        }

        public void taskDescriptorLoadingComplete()
        {
            taskDescriptorLoadingActive = false;
        }

        private Map<PlanNodeId, ExchangeSourceOutputSelector> getSourceOutputSelectors()
        {
            ImmutableMap.Builder<PlanNodeId, ExchangeSourceOutputSelector> result = ImmutableMap.builder();
            for (RemoteSourceNode remoteSource : stage.getFragment().getRemoteSourceNodes()) {
                ExchangeSourceOutputSelector mergedSelector = null;
                for (PlanFragmentId sourceFragmentId : remoteSource.getSourceFragmentIds()) {
                    ExchangeSourceOutputSelector sourceFragmentSelector = sourceOutputSelectors.get(sourceFragmentId);
                    if (sourceFragmentSelector == null) {
                        continue;
                    }
                    if (mergedSelector == null) {
                        mergedSelector = sourceFragmentSelector;
                    }
                    else {
                        mergedSelector = mergedSelector.merge(sourceFragmentSelector);
                    }
                }
                if (mergedSelector != null) {
                    result.put(remoteSource.getId(), mergedSelector);
                }
            }
            return result.buildOrThrow();
        }

        public void initializeUpdateOfExchangeSinkInstanceHandle(TaskId taskId, BlockingQueue<Event> eventQueue)
        {
            if (getState().isDone()) {
                return;
            }
            StagePartition partition = getStagePartition(taskId.partitionId());
            CompletableFuture<ExchangeSinkInstanceHandle> exchangeSinkInstanceHandleFuture = exchange.updateSinkInstanceHandle(partition.getExchangeSinkHandle(), taskId.attemptId());

            exchangeSinkInstanceHandleFuture.whenComplete((sinkInstanceHandle, throwable) -> {
                if (throwable != null) {
                    eventQueue.add(new StageFailureEvent(taskId.stageId(), throwable));
                }
                else {
                    eventQueue.add(new RemoteTaskExchangeUpdatedSinkAcquired(taskId, sinkInstanceHandle));
                }
            });
        }

        public void finalizeUpdateOfExchangeSinkInstanceHandle(TaskId taskId, ExchangeSinkInstanceHandle updatedExchangeSinkInstanceHandle)
        {
            if (getState().isDone()) {
                return;
            }
            StagePartition partition = getStagePartition(taskId.partitionId());
            partition.updateExchangeSinkInstanceHandle(taskId, updatedExchangeSinkInstanceHandle);
        }

        /**
         * Marks task as finished.
         * It can be that internal logic decides that we want to fail task instead.
         * In such case the returned Optional will not be empty and will contain list of replacement tasks to be scheduled.
         */
        public Optional<List<PrioritizedScheduledTask>> taskFinished(TaskId taskId, TaskStatus taskStatus)
        {
            int partitionId = taskId.partitionId();
            StagePartition partition = getStagePartition(partitionId);
            if (partition.retiredWiringTasks.contains(taskId)) {
                return Optional.empty();
            }
            Optional<SpoolingOutputStats.Snapshot> outputStats = partition.taskFinished(taskId);

            if (outputStats.isEmpty()) {
                // it is rare but possible to get empty spooling output stats for task which completed successfully.
                // As we need this information in FTE mode we need to fail such task artificially
                log.warn("Failing task %s because we received empty spooling output stats", taskId);
                return Optional.of(taskFailed(taskId, Failures.toFailure(new TrinoException(GENERIC_INTERNAL_ERROR, "Treating FINISHED task as FAILED because we received empty spooling output stats")), taskStatus));
            }

            exchange.sinkFinished(partition.getExchangeSinkHandle(), taskId.attemptId());

            if (!partition.isRunning()) {
                runningPartitions.remove(partitionId);
            }

            if (!remainingPartitions.remove(partitionId)) {
                // a different task for the same partition finished before
                dynamicFilterService.taskFinished(taskId, false, taskStatus.runtimeConstraintContributionsSequence());
                return Optional.empty();
            }

            dynamicFilterService.taskFinished(taskId, true, taskStatus.runtimeConstraintContributionsSequence());

            updateOutputSize(outputStats.orElseThrow());

            partitionMemoryEstimator.registerPartitionFinished(
                    partition.getMemoryRequirements(),
                    taskStatus.peakMemoryReservation(),
                    true,
                    Optional.empty());

            sinkOutputSelectorBuilder.include(exchange.getId(), taskId.partitionId(), taskId.attemptId());

            if (noMorePartitions && remainingPartitions.isEmpty() && !stage.getState().isDone()) {
                finish();
            }
            return Optional.empty();
        }

        private void finish()
        {
            doFinish(false);
        }

        private void finishSubStages()
        {
            // parent already finished so no need to continue execution
            // mark substages which can still be running as finished
            if (stage.getState().isDone()) {
                return;
            }
            doFinish(true);
        }

        private void doFinish(boolean force)
        {
            dynamicFilterService.stageCannotScheduleMoreTasks(stage.getStageId(), 0, ImmutableSet.copyOf(partitions.keySet()));
            // Publish the immutable sizing snapshot before the exchange releases source handles.
            finalOutputDataSize = new OutputDataSizeEstimate(ImmutableLongArray.copyOf(outputDataSize));
            exchange.noMoreSinks();
            exchange.allRequiredSinksFinished();
            if (!force) {
                // not relevant if we are marking stage still running; no more output will be read
                verify(finalSinkOutputSelector == null, "finalOutputSelector is already set");
                sinkOutputSelectorBuilder.setPartitionCount(exchange.getId(), partitions.size());
                sinkOutputSelectorBuilder.setFinal();
                finalSinkOutputSelector = sinkOutputSelectorBuilder.build();
            }
            sinkOutputSelectorBuilder = null;
            stage.finish();
            taskSource.close();

            recordFinishStats();

            sourceStageExecutions.forEach(StageExecution::finishSubStages);
        }

        private void recordFinishStats()
        {
            long finishTime = System.nanoTime();
            long nonSpeculativeSwitchTime = this.nonSpeculativeSwitchTime.orElse(finishTime);
            stageExecutionStats.recordStageSpeculativeExecutionFraction(clamp(
                    ((double) nonSpeculativeSwitchTime - startTime) / (finishTime - startTime),
                    0.0,
                    1.0));
        }

        private void updateOutputSize(SpoolingOutputStats.Snapshot taskOutputStats)
        {
            for (int partitionId = 0; partitionId < sinkPartitioningScheme.getPartitionCount(); partitionId++) {
                long partitionSizeInBytes = taskOutputStats.getPartitionSizeInBytes(partitionId);
                checkArgument(partitionSizeInBytes >= 0, "partitionSizeInBytes must be greater than or equal to zero: %s", partitionSizeInBytes);
                outputDataSize[partitionId] += partitionSizeInBytes;
            }
            outputRowCount += taskOutputStats.getRowCount();
        }

        public List<PrioritizedScheduledTask> taskFailed(TaskId taskId, ExecutionFailureInfo failureInfo, TaskStatus taskStatus)
        {
            dynamicFilterService.taskFinished(taskId, false, taskStatus.runtimeConstraintContributionsSequence());
            int partitionId = taskId.partitionId();
            StagePartition partition = getStagePartition(partitionId);
            if (partition.retiredWiringTasks.contains(taskId)) {
                return ImmutableList.of();
            }
            partition.taskFailed(taskId);

            if (!partition.isRunning()) {
                runningPartitions.remove(partitionId);
            }

            if (!remainingPartitions.contains(partitionId)) {
                // another task for this partition finished successfully
                return ImmutableList.of();
            }

            RuntimeException failure = failureInfo.toException();
            recordTaskFailureInLog(taskId, failure);

            ErrorCode errorCode = failureInfo.errorCode();
            partitionMemoryEstimator.registerPartitionFinished(
                    partition.getMemoryRequirements(),
                    taskStatus.peakMemoryReservation(),
                    false,
                    Optional.ofNullable(errorCode));

            // update memory limits for next attempt
            MemoryRequirements currentMemoryLimits = partition.getMemoryRequirements();
            MemoryRequirements newMemoryLimits = partitionMemoryEstimator.getNextRetryMemoryRequirements(
                    partition.getMemoryRequirements(),
                    taskStatus.peakMemoryReservation(),
                    errorCode,
                    partition.getRemainingAttempts());
            partition.setPostFailureMemoryRequirements(newMemoryLimits);

            if (errorCode != null && isOutOfMemoryError(errorCode)) {
                log.info(
                        "Computed next memory requirements for tasks from %s.%s; previous=%s; new=%s; peak=%s; estimator=%s; failingTask=%s",
                        stage.getStageId(),
                        partitionId,
                        currentMemoryLimits,
                        newMemoryLimits,
                        taskStatus.peakMemoryReservation(),
                        partitionMemoryEstimator,
                        taskId);
            }

            if (errorCode != null && isOutOfMemoryError(errorCode) && newMemoryLimits.getRequiredMemory().toBytes() * 0.99 <= taskStatus.peakMemoryReservation().toBytes()) {
                String message = format(
                        "Cannot allocate enough memory for task %s. Reported peak memory reservation: %s. Maximum possible reservation: %s.",
                        taskId,
                        taskStatus.peakMemoryReservation(),
                        newMemoryLimits.getRequiredMemory());
                stage.fail(new TrinoException(() -> errorCode, message, failure));
                return ImmutableList.of();
            }

            ExchangeFailureKind failureKind = errorCode == null ? TRANSIENT : classify(errorCode);
            boolean retryable = switch (failureKind) {
                case TRANSIENT -> true;
                // missing exchange data may be a temporary transient storage inconsistency (e.g. NFS lookup cache), so retry once before giving up
                case EXCHANGE_DATA_UNRECOVERABLE -> partition.tryConsumeExchangeDataLossRetry();
                case FATAL -> false;
            };
            log.debug("Task %s failed with error code %s, failureKind=%s, retryable=%s", taskId, errorCode, failureKind, retryable);
            if (partition.getRemainingAttempts() == 0 || !retryable) {
                stage.fail(failure);
                // stage failed, don't reschedule
                return ImmutableList.of();
            }

            if (!partition.isSealed()) {
                if (partition.isWiringOnly()) {
                    log.warn(failure, "Rescheduling wiring task %s due to %s error", taskId, errorCode != null ? errorCode.getName() : "unknown");
                    return ImmutableList.of(PrioritizedScheduledTask.createSpeculative(stage.getStageId(), partitionId, schedulingPriority, true));
                }
                // don't reschedule speculative tasks
                return ImmutableList.of();
            }

            // TODO[https://github.com/trinodb/trino/issues/18025]: split into smaller partitions here if necessary (for example if a task for a given partition failed with out of memory)

            // reschedule a task
            log.warn(failure, "Rescheduling task %s due to %s error", taskId, errorCode != null ? errorCode.getName() : "unknown");
            return ImmutableList.of(PrioritizedScheduledTask.create(stage.getStageId(), partitionId, schedulingPriority));
        }

        private void recordTaskFailureInLog(TaskId taskId, RuntimeException failure)
        {
            if (taskFailures.size() == Scheduler.TASK_FAILURES_LOG_SIZE) {
                taskFailures.remove();
            }
            taskFailures.add(Map.entry(taskId, failure));
        }

        public MemoryRequirements getMemoryRequirements(int partitionId)
        {
            return getStagePartition(partitionId).getMemoryRequirements();
        }

        public Optional<NodeRequirements> getNodeRequirements(int partitionId)
        {
            return getStagePartition(partitionId).getNodeRequirements();
        }

        public Optional<OutputStatsEstimateResult> getOutputStats(Function<StageId, StageExecution> stageExecutionLookup, boolean parentEager)
        {
            if (stage.getState() == StageState.FINISHED) {
                return Optional.of(new OutputStatsEstimateResult(
                        new OutputDataSizeEstimate(ImmutableLongArray.copyOf(outputDataSize)), outputRowCount, "FINISHED", true));
            }
            return outputStatsEstimator.getEstimatedOutputStats(this, stageExecutionLookup, parentEager);
        }

        public boolean isSomeProgressMade()
        {
            return !partitions.isEmpty() && remainingPartitions.size() < partitions.size();
        }

        public long getOutputRowCount()
        {
            return outputRowCount;
        }

        public ExchangeSourceOutputSelector getSinkOutputSelector()
        {
            if (finalSinkOutputSelector != null) {
                return finalSinkOutputSelector;
            }
            return sinkOutputSelectorBuilder.build();
        }

        public void setSourceOutputSelector(PlanFragmentId sourceFragmentId, ExchangeSourceOutputSelector selector)
        {
            sourceOutputSelectors.put(sourceFragmentId, selector);
            RemoteSourceNode remoteSourceNode = remoteSources.get(sourceFragmentId);
            verify(remoteSourceNode != null, "remoteSourceNode is null for fragment: %s", sourceFragmentId);
            ExchangeSourceOutputSelector mergedSelector = selector;
            for (PlanFragmentId fragmentId : remoteSourceNode.getSourceFragmentIds()) {
                if (fragmentId.equals(sourceFragmentId)) {
                    continue;
                }
                ExchangeSourceOutputSelector fragmentSelector = sourceOutputSelectors.get(fragmentId);
                if (fragmentSelector != null) {
                    mergedSelector = mergedSelector.merge(fragmentSelector);
                }
            }
            ExchangeSourceOutputSelector finalMergedSelector = mergedSelector;
            remainingPartitions.forEach((IntConsumer) value -> {
                StagePartition partition = partitions.get(value);
                verify(partition != null, "partition not found: %s", value);
                partition.updateExchangeSourceOutputSelector(remoteSourceNode.getId(), finalMergedSelector);
            });
        }

        public void abort()
        {
            Closer closer = createStageExecutionCloser();
            closer.register(stage::abort);
            try {
                closer.close();
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        public void fail(Throwable t)
        {
            if (stage.getState().isDone()) {
                // stage already done; ignore
                return;
            }
            Closer closer = createStageExecutionCloser();
            closer.register(() -> stage.fail(t));
            try {
                closer.close();
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            taskDescriptorLoadingComplete();
        }

        private Closer createStageExecutionCloser()
        {
            Closer closer = Closer.create();
            closer.register(taskSource);
            closer.register(this::closeExchange);
            return closer;
        }

        private StagePartition getStagePartition(int partitionId)
        {
            StagePartition partition = partitions.get(partitionId);
            checkState(partition != null, "partition with id %s does not exist in stage %s", partitionId, stage.getStageId());
            return partition;
        }

        /**
         * This returns current output data size as captured on internal long[] field.
         * Returning internal mutable field is done due to performance reasons.
         * It is not allowed for the caller to mutate contents of returned array.
         */
        public long[] currentOutputDataSize()
        {
            return outputDataSize;
        }

        public FaultTolerantPartitioningScheme getSinkPartitioningScheme()
        {
            return sinkPartitioningScheme;
        }

        public void logDebugInfo()
        {
            if (!log.isDebugEnabled()) {
                return;
            }

            log.debug("StageExecution %s: %s",
                    stage.getStageId(),
                    toStringHelper(this)
                            .add("taskDescriptorStorage.reservedUncompressedBytes", taskDescriptorStorage.getReservedUncompressedBytes())
                            .add("taskDescriptorStorage.reservedCompressedBytes", taskDescriptorStorage.getReservedCompressedBytes())
                            .add("taskDescriptorStorage.originalCompressedBytes", taskDescriptorStorage.getOriginalCompressedBytes())
                            .add("taskSource", taskSource.getDebugInfo())
                            .add("sinkPartitioningScheme", sinkPartitioningScheme)
                            .add("exchange", exchange)
                            .add("schedulingPriority", schedulingPriority)
                            .add("eager", eager)
                            .add("outputDataSize", outputDataSize)
                            .add("noMorePartitions", noMorePartitions)
                            .add("runningPartitions", runningPartitions)
                            .add("remainingPartitions", remainingPartitions)
                            .add("sinkOutputSelectorBuilder", sinkOutputSelectorBuilder == null ? null : sinkOutputSelectorBuilder.build())
                            .add("finalSinkOutputSelector", finalSinkOutputSelector)
                            .add("remoteSourceIds", remoteSourceIds)
                            .add("remoteSources", remoteSources)
                            .add("sourceOutputSelectors", sourceOutputSelectors)
                            .add("taskDescriptorLoadingActive", taskDescriptorLoadingActive)
                            .add("exchangeClosed", exchangeClosed)
                            .add("initialMemoryRequirements", initialMemoryRequirements)
                            .toString());

            partitions.forEach((partitionId, stagePartition) -> log.debug("   StagePartition %s.%s: %s", stage.getStageId(), partitionId, stagePartition.getDebugInfo()));
        }
    }

    private static class StagePartition
    {
        private final TaskDescriptorStorage taskDescriptorStorage;
        private final StageId stageId;
        private final int partitionId;
        private final ExchangeSinkHandle exchangeSinkHandle;
        private final Set<PlanNodeId> remoteSourceIds;

        // empty when task descriptor is closed and stored in TaskDescriptorStorage
        private Optional<OpenTaskDescriptor> openTaskDescriptor;
        private MemoryRequirements memoryRequirements;
        private boolean failureObserved;
        private boolean exchangeDataLossRetryConsumed;
        private int remainingAttempts;

        private final Map<TaskId, RemoteTask> tasks = new HashMap<>();
        private final Map<TaskId, SpoolingOutputBuffers> taskOutputBuffers = new HashMap<>();
        private final Set<TaskId> runningTasks = new HashSet<>();
        private final Map<TaskId, NodeLease> taskNodeLeases = new HashMap<>();
        private final Set<PlanNodeId> finalSelectors = new HashSet<>();
        private final Set<PlanNodeId> noMoreSplits = new HashSet<>();
        private boolean wiringOnly;
        private boolean wiringInitialized;
        private final Set<TaskId> retiredWiringTasks = new HashSet<>();
        private boolean taskScheduled;
        private boolean finished;

        public StagePartition(
                TaskDescriptorStorage taskDescriptorStorage,
                StageId stageId,
                int partitionId,
                ExchangeSinkHandle exchangeSinkHandle,
                Set<PlanNodeId> remoteSourceIds,
                NodeRequirements nodeRequirements,
                MemoryRequirements memoryRequirements,
                int maxTaskExecutionAttempts)
        {
            this.taskDescriptorStorage = requireNonNull(taskDescriptorStorage, "taskDescriptorStorage is null");
            this.stageId = requireNonNull(stageId, "stageId is null");
            this.partitionId = partitionId;
            this.exchangeSinkHandle = requireNonNull(exchangeSinkHandle, "exchangeSinkHandle is null");
            this.remoteSourceIds = ImmutableSet.copyOf(requireNonNull(remoteSourceIds, "remoteSourceIds is null"));
            requireNonNull(nodeRequirements, "nodeRequirements is null");
            this.openTaskDescriptor = Optional.of(new OpenTaskDescriptor(SplitsMapping.EMPTY, ImmutableSet.of(), nodeRequirements));
            this.memoryRequirements = requireNonNull(memoryRequirements, "memoryRequirements is null");
            this.remainingAttempts = maxTaskExecutionAttempts;
        }

        public ExchangeSinkHandle getExchangeSinkHandle()
        {
            return exchangeSinkHandle;
        }

        public void addSplits(PlanNodeId planNodeId, ListMultimap<Integer, Split> splits, boolean noMoreSplits)
        {
            checkState(openTaskDescriptor.isPresent(), "openTaskDescriptor is empty");
            openTaskDescriptor = Optional.of(openTaskDescriptor.get().update(planNodeId, splits, noMoreSplits));
            if (noMoreSplits) {
                this.noMoreSplits.add(planNodeId);
            }
            if (wiringOnly) {
                return;
            }
            for (TaskId taskId : runningTasks) {
                RemoteTask task = tasks.get(taskId);
                task.addSplits(ImmutableListMultimap.<PlanNodeId, Split>builder()
                        .putAll(planNodeId, splits.values())
                        .build());
                if (noMoreSplits && isFinalOutputSelectorDelivered(planNodeId)) {
                    task.noMoreSplits(planNodeId);
                }
            }
        }

        private boolean isFinalOutputSelectorDelivered(PlanNodeId planNodeId)
        {
            if (!remoteSourceIds.contains(planNodeId)) {
                // not a remote source; input selector concept not applicable
                return true;
            }
            return finalSelectors.contains(planNodeId);
        }

        public void seal()
        {
            checkState(openTaskDescriptor.isPresent(), "openTaskDescriptor is empty");
            TaskDescriptor taskDescriptor = openTaskDescriptor.get().createTaskDescriptor(partitionId);
            openTaskDescriptor = Optional.empty();
            // a task may finish before task descriptor is sealed
            if (!finished) {
                taskDescriptorStorage.put(stageId, taskDescriptor);

                // update speculative flag for running tasks.
                // Remote task is updated so we no longer prioritize non-longer speculative task if worker runs out of memory.
                // Lease is updated as execution class plays a role in how NodeAllocator works.
                for (TaskId runningTaskId : runningTasks) {
                    RemoteTask runningTask = tasks.get(runningTaskId);
                    runningTask.setSpeculative(false);
                    taskNodeLeases.get(runningTaskId).setExecutionClass(STANDARD);
                }
            }
        }

        public SplitsMapping getSplits()
        {
            if (finished) {
                return SplitsMapping.EMPTY;
            }
            return openTaskDescriptor.map(OpenTaskDescriptor::getSplits)
                    .or(() -> taskDescriptorStorage.get(stageId, partitionId).map(TaskDescriptor::getSplits))
                    // execution is finished
                    .orElse(SplitsMapping.EMPTY);
        }

        public boolean isNoMoreSplits(PlanNodeId planNodeId)
        {
            if (finished) {
                return true;
            }
            return openTaskDescriptor.map(taskDescriptor -> taskDescriptor.getNoMoreSplits().contains(planNodeId))
                    // task descriptor is sealed, no more splits are expected
                    .orElse(true);
        }

        public boolean isSealed()
        {
            return openTaskDescriptor.isEmpty();
        }

        /**
         * Returns {@link Optional#empty()} when execution is finished
         */
        public Optional<NodeRequirements> getNodeRequirements()
        {
            if (finished) {
                return Optional.empty();
            }
            if (openTaskDescriptor.isPresent()) {
                return openTaskDescriptor.map(OpenTaskDescriptor::getNodeRequirements);
            }
            Optional<TaskDescriptor> taskDescriptor = taskDescriptorStorage.get(stageId, partitionId);
            if (taskDescriptor.isPresent()) {
                return taskDescriptor.map(TaskDescriptor::getNodeRequirements);
            }
            return Optional.empty();
        }

        public MemoryRequirements getMemoryRequirements()
        {
            return memoryRequirements;
        }

        public void updateInitialMemoryRequirements(MemoryRequirements memoryRequirements)
        {
            if (failureObserved && memoryRequirements.getRequiredMemory().toBytes() < this.memoryRequirements.getRequiredMemory().toBytes()) {
                // If observed failure for this partition we are ignoring updated general initial memory requirements if those are smaller than current.
                // Memory requirements for retry task will be based on statistics specific to this partition.
                //
                // Conservatively we still use updated memoryRequirements if they are larger than currently computed even if we
                // observed failure for this partition.
                return;
            }

            this.memoryRequirements = memoryRequirements;

            // update memory requirements for running tasks (typically it should be just one)
            for (TaskId runningTaskId : runningTasks) {
                taskNodeLeases.get(runningTaskId).setMemoryRequirement(memoryRequirements.getRequiredMemory());
            }
        }

        public void setPostFailureMemoryRequirements(MemoryRequirements memoryRequirements)
        {
            this.memoryRequirements = requireNonNull(memoryRequirements, "memoryRequirements is null");
        }

        public int getRemainingAttempts()
        {
            return remainingAttempts;
        }

        public void addTask(RemoteTask remoteTask, SpoolingOutputBuffers outputBuffers, NodeLease nodeLease)
        {
            TaskId taskId = remoteTask.getTaskId();
            tasks.put(taskId, remoteTask);
            taskOutputBuffers.put(taskId, outputBuffers);
            taskNodeLeases.put(taskId, nodeLease);
            runningTasks.add(taskId);
        }

        public Optional<SpoolingOutputStats.Snapshot> taskFinished(TaskId taskId)
        {
            RemoteTask remoteTask = tasks.get(taskId);
            checkArgument(remoteTask != null, "task not found: %s", taskId);
            Optional<SpoolingOutputStats.Snapshot> outputStats = remoteTask.retrieveAndDropSpoolingOutputStats();
            if (outputStats.isEmpty()) {
                // It is rare but possible to get empty spooling output stats for task which completed successfully.
                // This may happen if we observe FINISHED task state based on received TaskStatus but are later on unable to
                // successfully retrieve TaskInfo. In such case we are building final TaskInfo based on last known taskInfo, just
                // updating the taskState field. The spooling output stats will not be present.
                // As we need this information in FTE mode we need to fail such task artificially
                // (see EventDrivenFaultTolerantQueryScheduler.StageExecution.taskFinished)
                return outputStats;
            }
            checkState(runningTasks.remove(taskId), "task %s already marked as finished", taskId);

            tasks.values().forEach(RemoteTask::abort);
            finished = true;
            // task descriptor has been created
            if (isSealed()) {
                taskDescriptorStorage.remove(stageId, partitionId);
            }
            return outputStats;
        }

        public void taskFailed(TaskId taskId)
        {
            checkState(runningTasks.remove(taskId), "task %s already marked as finished", taskId);
            failureObserved = true;
            remainingAttempts--;
        }

        // returns true only for the first observed exchange data loss in this partition
        public boolean tryConsumeExchangeDataLossRetry()
        {
            boolean retryAvailable = !exchangeDataLossRetryConsumed;
            exchangeDataLossRetryConsumed = true;
            return retryAvailable;
        }

        public void updateExchangeSinkInstanceHandle(TaskId taskId, ExchangeSinkInstanceHandle handle)
        {
            SpoolingOutputBuffers outputBuffers = taskOutputBuffers.get(taskId);
            checkArgument(outputBuffers != null, "output buffers not found: %s", taskId);
            RemoteTask remoteTask = tasks.get(taskId);
            checkArgument(remoteTask != null, "task not found: %s", taskId);
            SpoolingOutputBuffers updatedOutputBuffers = outputBuffers.withExchangeSinkInstanceHandle(handle);
            taskOutputBuffers.put(taskId, updatedOutputBuffers);
            remoteTask.setOutputBuffers(updatedOutputBuffers);
        }

        public void updateExchangeSourceOutputSelector(PlanNodeId planNodeId, ExchangeSourceOutputSelector selector)
        {
            if (selector.isFinal()) {
                finalSelectors.add(planNodeId);
            }
            for (TaskId taskId : runningTasks) {
                RemoteTask task = tasks.get(taskId);
                verify(task != null, "task is null: %s", taskId);
                task.addSplits(ImmutableListMultimap.of(
                        planNodeId, createOutputSelectorSplit(selector)));
                if (!wiringOnly && selector.isFinal() && noMoreSplits.contains(planNodeId)) {
                    task.noMoreSplits(planNodeId);
                }
            }
        }

        public boolean isRunning()
        {
            return !runningTasks.isEmpty();
        }

        public boolean isTaskScheduled()
        {
            return taskScheduled;
        }

        public boolean isWiringOnly()
        {
            return wiringOnly;
        }

        public void setWiringOnly()
        {
            checkState(!taskScheduled, "task is already scheduled");
            wiringOnly = true;
            wiringInitialized = true;
        }

        public List<RemoteTask> retireWiringTasks()
        {
            checkState(wiringOnly, "partition is not wiring-only");
            List<RemoteTask> retired = runningTasks.stream().map(tasks::get).collect(toImmutableList());
            retiredWiringTasks.addAll(runningTasks);
            runningTasks.clear();
            wiringOnly = false;
            taskScheduled = false;
            return retired;
        }

        public void setTaskScheduled(boolean taskScheduled)
        {
            checkArgument(taskScheduled, "taskScheduled must be true");
            this.taskScheduled = taskScheduled;
        }

        public boolean isFinished()
        {
            return finished;
        }

        public String getDebugInfo()
        {
            return toStringHelper(this)
                    .add("stageId", stageId)
                    .add("partitionId", partitionId)
                    .add("exchangeSinkHandle", exchangeSinkHandle)
                    .add("remoteSourceIds", remoteSourceIds)
                    .add("openTaskDescriptor", openTaskDescriptor)
                    .add("memoryRequirements", memoryRequirements)
                    .add("failureObserved", failureObserved)
                    .add("exchangeDataLossObserved", exchangeDataLossRetryConsumed)
                    .add("remainingAttempts", remainingAttempts)
                    .add("tasks", tasks)
                    .add("taskOutputBuffers", taskOutputBuffers)
                    .add("runningTasks", runningTasks)
                    .add("taskNodeLeases", taskNodeLeases)
                    .add("finalSelectors", finalSelectors)
                    .add("noMoreSplits", noMoreSplits)
                    .add("wiringOnly", wiringOnly)
                    .add("taskScheduled", taskScheduled)
                    .add("finished", finished)
                    .toString();
        }
    }

    private static Split createOutputSelectorSplit(ExchangeSourceOutputSelector selector)
    {
        return new Split(REMOTE_CATALOG_HANDLE, new RemoteSplit(new SpoolingExchangeInput(ImmutableList.of(), Optional.of(selector))));
    }

    private static class OpenTaskDescriptor
    {
        private final SplitsMapping splits;
        private final Set<PlanNodeId> noMoreSplits;
        private final NodeRequirements nodeRequirements;

        private OpenTaskDescriptor(SplitsMapping splits, Set<PlanNodeId> noMoreSplits, NodeRequirements nodeRequirements)
        {
            this.splits = requireNonNull(splits, "splits is null");
            this.noMoreSplits = ImmutableSet.copyOf(requireNonNull(noMoreSplits, "noMoreSplits is null"));
            this.nodeRequirements = requireNonNull(nodeRequirements, "nodeRequirements is null");
        }

        public SplitsMapping getSplits()
        {
            return splits;
        }

        public Set<PlanNodeId> getNoMoreSplits()
        {
            return noMoreSplits;
        }

        public NodeRequirements getNodeRequirements()
        {
            return nodeRequirements;
        }

        public OpenTaskDescriptor update(PlanNodeId planNodeId, ListMultimap<Integer, Split> splits, boolean noMoreSplits)
        {
            SplitsMapping.Builder updatedSplitsMapping = SplitsMapping.builder(this.splits);

            for (Entry<Integer, List<Split>> entry : Multimaps.asMap(splits).entrySet()) {
                Integer sourcePartition = entry.getKey();
                List<Split> partitionSplits = entry.getValue();
                updatedSplitsMapping.addSplits(planNodeId, sourcePartition, partitionSplits);
            }

            Set<PlanNodeId> updatedNoMoreSplits = this.noMoreSplits;
            if (noMoreSplits && !updatedNoMoreSplits.contains(planNodeId)) {
                updatedNoMoreSplits = ImmutableSet.<PlanNodeId>builder()
                        .addAll(this.noMoreSplits)
                        .add(planNodeId)
                        .build();
            }
            return new OpenTaskDescriptor(
                    updatedSplitsMapping.build(),
                    updatedNoMoreSplits,
                    nodeRequirements);
        }

        public TaskDescriptor createTaskDescriptor(int partitionId)
        {
            Set<PlanNodeId> missingNoMoreSplits = Sets.difference(splits.getPlanNodeIds(), noMoreSplits);
            checkState(missingNoMoreSplits.isEmpty(), "missing no more splits for plan nodes: %s", missingNoMoreSplits);
            return new TaskDescriptor(
                    partitionId,
                    splits,
                    nodeRequirements);
        }
    }

    @VisibleForTesting
    record ScheduledTask(StageId stageId, int partitionId)
    {
        ScheduledTask
        {
            requireNonNull(stageId, "stageId is null");
            checkArgument(partitionId >= 0, "partitionId must be greater than or equal to zero: %s", partitionId);
        }
    }

    @VisibleForTesting
    record PrioritizedScheduledTask(ScheduledTask task, TaskExecutionClass executionClass, int priority)
    {
        PrioritizedScheduledTask
        {
            requireNonNull(task, "task is null");
            requireNonNull(executionClass, "executionClass is null");
            checkArgument(priority >= 0, "priority must be greater than or equal to zero: %s", priority);
        }

        public static PrioritizedScheduledTask create(StageId stageId, int partitionId, int priority)
        {
            return new PrioritizedScheduledTask(new ScheduledTask(stageId, partitionId), STANDARD, priority);
        }

        public static PrioritizedScheduledTask createSpeculative(StageId stageId, int partitionId, int priority, boolean eager)
        {
            return new PrioritizedScheduledTask(new ScheduledTask(stageId, partitionId), eager ? EAGER_SPECULATIVE : SPECULATIVE, priority);
        }

        public TaskExecutionClass getExecutionClass()
        {
            return executionClass;
        }

        @Override
        public String toString()
        {
            return task.stageId() + "/" + task.partitionId() + "[" + executionClass + "/" + priority + "]";
        }
    }

    @VisibleForTesting
    static class SchedulingQueue
    {
        private final Map<TaskExecutionClass, IndexedPriorityQueue<ScheduledTask>> queues;

        public boolean isEmpty(TaskExecutionClass executionClass)
        {
            return queues.get(executionClass).isEmpty();
        }

        private int getTaskCount(TaskExecutionClass executionClass)
        {
            return queues.get(executionClass).size();
        }

        public boolean shouldLoadMoreTaskDescriptors(int priority, int maxTasksWaitingForExecution)
        {
            IndexedPriorityQueue<ScheduledTask> queue = queues.get(STANDARD);
            if (queue.size() < maxTasksWaitingForExecution) {
                return true;
            }
            // A stage ranked ahead of every queued task loads past the limit.
            IndexedPriorityQueue.Prioritized<ScheduledTask> nextTask = queue.peekPrioritized();
            return nextTask != null && priority < nextTask.priority();
        }

        public SchedulingQueue()
        {
            this.queues = ImmutableMap.<TaskExecutionClass, IndexedPriorityQueue<ScheduledTask>>builder()
                    .put(STANDARD, new IndexedPriorityQueue<>(LOW_TO_HIGH))
                    .put(SPECULATIVE, new IndexedPriorityQueue<>(LOW_TO_HIGH))
                    .put(EAGER_SPECULATIVE, new IndexedPriorityQueue<>(LOW_TO_HIGH))
                    .buildOrThrow();
        }

        public PrioritizedScheduledTask pollOrThrow(TaskExecutionClass executionClass)
        {
            IndexedPriorityQueue.Prioritized<ScheduledTask> task = queues.get(executionClass).pollPrioritized();
            checkState(task != null, "queue for %s is empty", executionClass);
            return getPrioritizedTask(executionClass, task);
        }

        public void addOrUpdate(PrioritizedScheduledTask prioritizedTask)
        {
            queues.values().forEach(queue -> queue.remove(prioritizedTask.task()));
            queues.get(prioritizedTask.getExecutionClass()).addOrUpdate(prioritizedTask.task(), prioritizedTask.priority());
        }

        public void updatePriorities(Map<StageId, Integer> priorities)
        {
            for (IndexedPriorityQueue<ScheduledTask> queue : queues.values()) {
                for (ScheduledTask task : ImmutableList.copyOf(queue)) {
                    Integer priority = priorities.get(task.stageId());
                    if (priority == null) {
                        queue.remove(task);
                    }
                    else {
                        queue.addOrUpdate(task, priority);
                    }
                }
            }
        }

        private static PrioritizedScheduledTask getPrioritizedTask(TaskExecutionClass executionClass, IndexedPriorityQueue.Prioritized<ScheduledTask> task)
        {
            return new PrioritizedScheduledTask(task.value(), executionClass, toIntExact(task.priority()));
        }
    }

    private static class SchedulingDelayer
    {
        private final long minRetryDelayInMillis;
        private final long maxRetryDelayInMillis;
        private final double retryDelayScaleFactor;
        private final Stopwatch stopwatch;

        private long currentDelayInMillis;

        private SchedulingDelayer(Duration minRetryDelay, Duration maxRetryDelay, double retryDelayScaleFactor, Stopwatch stopwatch)
        {
            this.minRetryDelayInMillis = requireNonNull(minRetryDelay, "minRetryDelay is null").toMillis();
            this.maxRetryDelayInMillis = requireNonNull(maxRetryDelay, "maxRetryDelay is null").toMillis();
            checkArgument(retryDelayScaleFactor >= 1, "retryDelayScaleFactor is expected to be greater than or equal to 1: %s", retryDelayScaleFactor);
            this.retryDelayScaleFactor = retryDelayScaleFactor;
            this.stopwatch = requireNonNull(stopwatch, "stopwatch is null");
        }

        public void startOrProlongDelayIfNecessary()
        {
            if (stopwatch.isRunning()) {
                if (stopwatch.elapsed(MILLISECONDS) > currentDelayInMillis) {
                    // we are past previous delay period and still getting failures; let's make it longer
                    stopwatch.reset().start();
                    currentDelayInMillis = min(round(currentDelayInMillis * retryDelayScaleFactor), maxRetryDelayInMillis);
                }
            }
            else {
                // initialize delaying of tasks scheduling
                stopwatch.start();
                currentDelayInMillis = minRetryDelayInMillis;
            }
        }

        public long getRemainingDelayInMillis()
        {
            if (stopwatch.isRunning()) {
                return max(0, currentDelayInMillis - stopwatch.elapsed(MILLISECONDS));
            }
            return 0;
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("minRetryDelayInMillis", minRetryDelayInMillis)
                    .add("maxRetryDelayInMillis", maxRetryDelayInMillis)
                    .add("retryDelayScaleFactor", retryDelayScaleFactor)
                    .add("stopwatch", stopwatch)
                    .add("currentDelayInMillis", currentDelayInMillis)
                    .toString();
        }
    }

    private interface Event
    {
        Event ABORT = new Event()
        {
            @Override
            public <T> T accept(EventListener<T> listener)
            {
                throw new UnsupportedOperationException();
            }
        };

        Event WAKE_UP = new Event()
        {
            @Override
            public <T> T accept(EventListener<T> listener)
            {
                throw new UnsupportedOperationException();
            }
        };

        <T> T accept(EventListener<T> listener);
    }

    private interface EventListener<T>
    {
        default T onRemoteTaskCompleted(RemoteTaskCompletedEvent event)
        {
            return onRemoteTaskEvent(event);
        }

        default T onRemoteTaskExchangeSinkUpdateRequired(RemoteTaskExchangeSinkUpdateRequiredEvent event)
        {
            return onRemoteTaskEvent(event);
        }

        default T onRemoteTaskEvent(RemoteTaskEvent event)
        {
            return onEvent(event);
        }

        default T onRemoteTaskExchangeUpdatedSinkAcquired(RemoteTaskExchangeUpdatedSinkAcquired event)
        {
            return onEvent(event);
        }

        default T onSplitAssignment(SplitAssignmentEvent event)
        {
            return onStageEvent(event);
        }

        default T onStageFailure(StageFailureEvent event)
        {
            return onStageEvent(event);
        }

        default T onStageEvent(StageEvent event)
        {
            return onEvent(event);
        }

        default T onSinkInstanceHandleAcquired(SinkInstanceHandleAcquiredEvent event)
        {
            return onEvent(event);
        }

        default T onTaskNodeLeaseCompleted(TaskNodeLeaseCompletedEvent event)
        {
            return onEvent(event);
        }

        default T onEvent(Event unused)
        {
            throw new RuntimeException("EventListener no implemented");
        }
    }

    private static class SinkInstanceHandleAcquiredEvent
            implements Event
    {
        private final StageId stageId;
        private final int partitionId;
        private final NodeLease nodeLease;
        private final int attempt;
        private final ExchangeSinkInstanceHandle sinkInstanceHandle;

        public SinkInstanceHandleAcquiredEvent(StageId stageId, int partitionId, NodeLease nodeLease, int attempt, ExchangeSinkInstanceHandle sinkInstanceHandle)
        {
            this.stageId = requireNonNull(stageId, "stageId is null");
            this.partitionId = partitionId;
            this.nodeLease = requireNonNull(nodeLease, "nodeLease is null");
            this.attempt = attempt;
            this.sinkInstanceHandle = requireNonNull(sinkInstanceHandle, "sinkInstanceHandle is null");
        }

        public StageId getStageId()
        {
            return stageId;
        }

        public int getPartitionId()
        {
            return partitionId;
        }

        public NodeLease getNodeLease()
        {
            return nodeLease;
        }

        public int getAttempt()
        {
            return attempt;
        }

        public ExchangeSinkInstanceHandle getSinkInstanceHandle()
        {
            return sinkInstanceHandle;
        }

        @Override
        public <T> T accept(EventListener<T> listener)
        {
            return listener.onSinkInstanceHandleAcquired(this);
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("stageId", stageId)
                    .add("partitionId", partitionId)
                    .add("nodeLease", nodeLease)
                    .add("attempt", attempt)
                    .add("sinkInstanceHandle", sinkInstanceHandle)
                    .toString();
        }
    }

    private static class RemoteTaskCompletedEvent
            extends RemoteTaskEvent
    {
        public RemoteTaskCompletedEvent(TaskStatus taskStatus)
        {
            super(taskStatus);
        }

        @Override
        public <T> T accept(EventListener<T> listener)
        {
            return listener.onRemoteTaskCompleted(this);
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("taskStatus", getTaskStatus())
                    .toString();
        }
    }

    private static class RemoteTaskExchangeSinkUpdateRequiredEvent
            extends RemoteTaskEvent
    {
        protected RemoteTaskExchangeSinkUpdateRequiredEvent(TaskStatus taskStatus)
        {
            super(taskStatus);
        }

        @Override
        public <T> T accept(EventListener<T> listener)
        {
            return listener.onRemoteTaskExchangeSinkUpdateRequired(this);
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("taskStatus", getTaskStatus())
                    .toString();
        }
    }

    private static class RemoteTaskExchangeUpdatedSinkAcquired
            implements Event
    {
        private final TaskId taskId;
        private final ExchangeSinkInstanceHandle exchangeSinkInstanceHandle;

        private RemoteTaskExchangeUpdatedSinkAcquired(TaskId taskId, ExchangeSinkInstanceHandle exchangeSinkInstanceHandle)
        {
            this.taskId = requireNonNull(taskId, "taskId is null");
            this.exchangeSinkInstanceHandle = requireNonNull(exchangeSinkInstanceHandle, "exchangeSinkInstanceHandle is null");
        }

        @Override
        public <T> T accept(EventListener<T> listener)
        {
            return listener.onRemoteTaskExchangeUpdatedSinkAcquired(this);
        }

        public TaskId getTaskId()
        {
            return taskId;
        }

        public ExchangeSinkInstanceHandle getExchangeSinkInstanceHandle()
        {
            return exchangeSinkInstanceHandle;
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("taskId", taskId)
                    .add("exchangeSinkInstanceHandle", exchangeSinkInstanceHandle)
                    .toString();
        }
    }

    private abstract static class RemoteTaskEvent
            implements Event
    {
        private final TaskStatus taskStatus;

        protected RemoteTaskEvent(TaskStatus taskStatus)
        {
            this.taskStatus = requireNonNull(taskStatus, "taskStatus is null");
        }

        public TaskStatus getTaskStatus()
        {
            return taskStatus;
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("taskStatus", taskStatus)
                    .toString();
        }
    }

    private static class SplitAssignmentEvent
            extends StageEvent
    {
        private final AssignmentResult assignmentResult;

        public SplitAssignmentEvent(StageId stageId, AssignmentResult assignmentResult)
        {
            super(stageId);
            this.assignmentResult = requireNonNull(assignmentResult, "assignmentResult is null");
        }

        public AssignmentResult getAssignmentResult()
        {
            return assignmentResult;
        }

        @Override
        public <T> T accept(EventListener<T> listener)
        {
            return listener.onSplitAssignment(this);
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("stageId", getStageId())
                    .add("assignmentResult", assignmentResult)
                    .toString();
        }

        public String debugInfo()
        {
            // toString is too verbose
            return toStringHelper(this)
                    .add("stageId", getStageId())
                    .add("assignmentResult", assignmentResult.debugInfo())
                    .toString();
        }
    }

    private static class StageFailureEvent
            extends StageEvent
    {
        private final Throwable failure;

        public StageFailureEvent(StageId stageId, Throwable failure)
        {
            super(stageId);
            this.failure = requireNonNull(failure, "failure is null");
        }

        public Throwable getFailure()
        {
            return failure;
        }

        @Override
        public <T> T accept(EventListener<T> listener)
        {
            return listener.onStageFailure(this);
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("stageId", getStageId())
                    .add("failure", failure)
                    .toString();
        }
    }

    private abstract static class StageEvent
            implements Event
    {
        private final StageId stageId;

        protected StageEvent(StageId stageId)
        {
            this.stageId = requireNonNull(stageId, "stageId is null");
        }

        public StageId getStageId()
        {
            return stageId;
        }
    }

    private static class TaskNodeLeaseCompletedEvent
            implements Event
    {
        private final ScheduledTask scheduledTask;

        public TaskNodeLeaseCompletedEvent(ScheduledTask scheduledTask)
        {
            this.scheduledTask = requireNonNull(scheduledTask, "scheduledTask is null");
        }

        public ScheduledTask getScheduledTask()
        {
            return scheduledTask;
        }

        @Override
        public <T> T accept(EventListener<T> listener)
        {
            return listener.onTaskNodeLeaseCompleted(this);
        }
    }

    private record GetExchangeSinkInstanceHandleResult(CompletableFuture<ExchangeSinkInstanceHandle> exchangeSinkInstanceHandleFuture, int attempt)
    {
        public GetExchangeSinkInstanceHandleResult
        {
            requireNonNull(exchangeSinkInstanceHandleFuture, "exchangeSinkInstanceHandleFuture is null");
        }
    }

    @VisibleForTesting
    static class PreSchedulingTaskContext
    {
        private final NodeLease nodeLease;
        private TaskExecutionClass executionClass;
        private boolean waitingForNode = true; // we cannot use nodeLease.isDone() as it can be updated asynchronously from different thread
        private boolean waitingForSinkInstanceHandle;

        // called only from PreSchedulingTaskContexts
        PreSchedulingTaskContext(NodeLease nodeLease, TaskExecutionClass executionClass)
        {
            this.nodeLease = requireNonNull(nodeLease, "nodeLease is null");
            this.executionClass = requireNonNull(executionClass, "executionClass is null");
        }

        public NodeLease getNodeLease()
        {
            return nodeLease;
        }

        public TaskExecutionClass getExecutionClass()
        {
            return executionClass;
        }

        // to be called only from TaskExecutionContexts methods
        private void setExecutionClass(TaskExecutionClass executionClass)
        {
            checkArgument(this.executionClass.canTransitionTo(executionClass), "cannot change execution class from %s to %s", this.executionClass, executionClass);
            this.executionClass = executionClass;
        }

        // Called when the scheduler processes the node acquisition event.
        @VisibleForTesting
        void markWaitingForNodeCompleted()
        {
            verify(waitingForNode, "waitingForNode flag is false");
            waitingForNode = false;
        }

        public boolean isWaitingForNode()
        {
            return waitingForNode;
        }

        public boolean isWaitingForSinkInstanceHandle()
        {
            return waitingForSinkInstanceHandle;
        }

        public void setWaitingForSinkInstanceHandle(boolean waitingForSinkInstanceHandle)
        {
            this.waitingForSinkInstanceHandle = waitingForSinkInstanceHandle;
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("nodeFutureDone", nodeLease.getNode().isDone())
                    .add("nodeFutureCancelled", nodeLease.getNode().isCancelled())
                    .add("waitingForNode", waitingForNode)
                    .add("executionClass", executionClass)
                    .add("waitingForSinkInstanceHandle", waitingForSinkInstanceHandle)
                    .toString();
        }
    }
}
