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
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.inject.Inject;
import io.airlift.concurrent.SetThreadName;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.trino.Session;
import io.trino.SystemSessionProperties;
import io.trino.cost.CachingTableStatsProvider;
import io.trino.cost.CostCalculator;
import io.trino.cost.StatsCalculator;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.exchange.ExchangeMetricsCollector;
import io.trino.execution.QueryPreparer.PreparedQuery;
import io.trino.execution.StateMachine.StateChangeListener;
import io.trino.execution.querystats.PlanOptimizersStatsCollector;
import io.trino.execution.scheduler.ExchangeConsumers;
import io.trino.execution.scheduler.NodeScheduler;
import io.trino.execution.scheduler.PipelinedQueryScheduler;
import io.trino.execution.scheduler.QueryScheduler;
import io.trino.execution.scheduler.SplitSchedulerStats;
import io.trino.execution.scheduler.TaskExecutionStats;
import io.trino.execution.scheduler.faulttolerant.EventDrivenFaultTolerantQueryScheduler;
import io.trino.execution.scheduler.faulttolerant.EventDrivenTaskSourceFactory;
import io.trino.execution.scheduler.faulttolerant.NodeAllocatorService;
import io.trino.execution.scheduler.faulttolerant.OutputStatsEstimatorFactory;
import io.trino.execution.scheduler.faulttolerant.PartitionMemoryEstimatorFactory;
import io.trino.execution.scheduler.faulttolerant.StageExecutionStats;
import io.trino.execution.scheduler.faulttolerant.TaskDescriptorStorage;
import io.trino.execution.scheduler.policy.ExecutionPolicy;
import io.trino.execution.v2.control.V2ControlPlane;
import io.trino.execution.warnings.WarningCollector;
import io.trino.metadata.TableHandle;
import io.trino.node.InternalNodeManager;
import io.trino.operator.ForScheduler;
import io.trino.operator.RetryPolicy;
import io.trino.server.BasicQueryInfo;
import io.trino.server.DynamicFilterService;
import io.trino.server.DynamicFilterService.DynamicFiltersStats;
import io.trino.server.ResultQueryInfo;
import io.trino.server.RuntimeConstraintService;
import io.trino.server.protocol.Slug;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.split.PeekingSplitSource;
import io.trino.split.SplitSource;
import io.trino.sql.PlannerContext;
import io.trino.sql.analyzer.Analysis;
import io.trino.sql.analyzer.Analyzer;
import io.trino.sql.analyzer.AnalyzerFactory;
import io.trino.sql.planner.AdaptivePlanner;
import io.trino.sql.planner.InputExtractor;
import io.trino.sql.planner.LogicalPlanner;
import io.trino.sql.planner.NodePartitioningManager;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.PlanFragmenter;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.PlanOptimizersFactory;
import io.trino.sql.planner.SingleTaskPlan;
import io.trino.sql.planner.SplitSourceFactory;
import io.trino.sql.planner.SubPlan;
import io.trino.sql.planner.optimizations.AdaptivePlanOptimizer;
import io.trino.sql.planner.optimizations.PlanOptimizer;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.tree.ExplainAnalyze;
import io.trino.sql.tree.Query;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.throwIfInstanceOf;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.units.DataSize.succinctBytes;
import static io.airlift.units.Duration.succinctDuration;
import static io.trino.SystemSessionProperties.getQueryMaxStageCount;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static io.trino.SystemSessionProperties.getSingleTaskMaxSplits;
import static io.trino.SystemSessionProperties.isEnableDynamicFiltering;
import static io.trino.execution.ParameterExtractor.bindParameters;
import static io.trino.execution.QueryState.FAILED;
import static io.trino.execution.QueryState.PLANNING;
import static io.trino.execution.v2.V2SessionProperties.isV2ControlPlaneEnabled;
import static io.trino.operator.join.JoinUtils.hasBloomFilterJoin;
import static io.trino.operator.join.JoinUtils.isBloomFilterJoinEnabled;
import static io.trino.spi.StandardErrorCode.STACK_OVERFLOW;
import static io.trino.sql.planner.sanity.PlanSanityChecker.DISTRIBUTED_PLAN_SANITY_CHECKER;
import static io.trino.tracing.ScopedSpan.scopedSpan;
import static java.lang.Thread.currentThread;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

@ThreadSafe
public class SqlQueryExecution
        implements QueryExecution
{
    // every plan has to list the splits, but a slow listing must not hold back a distributed query that could start on its first splits
    private static final Duration MAX_SPLIT_WAIT = new Duration(200, MILLISECONDS);

    private final QueryStateMachine stateMachine;
    private final Slug slug;
    private final Tracer tracer;
    private final PlannerContext plannerContext;
    private final SplitSourceFactory splitSourceFactory;
    private final NodePartitioningManager nodePartitioningManager;
    private final NodeScheduler nodeScheduler;
    private final NodeAllocatorService nodeAllocatorService;
    private final PartitionMemoryEstimatorFactory partitionMemoryEstimatorFactory;
    private final OutputStatsEstimatorFactory outputStatsEstimatorFactory;
    private final TaskExecutionStats taskExecutionStats;
    private final StageExecutionStats stageExecutionStats;
    private final List<PlanOptimizer> planOptimizers;
    private final List<AdaptivePlanOptimizer> adaptivePlanOptimizers;
    private final PlanFragmenter planFragmenter;
    private final RemoteTaskFactory remoteTaskFactory;
    private final int scheduleSplitBatchSize;
    private final boolean adaptiveJoinSupported;
    private final ExecutorService queryExecutor;
    private final ScheduledExecutorService schedulerExecutor;
    private final InternalNodeManager nodeManager;

    private final AtomicReference<QueryScheduler> queryScheduler = new AtomicReference<>();
    private final AtomicReference<Plan> queryPlan = new AtomicReference<>();
    private final NodeTaskMap nodeTaskMap;
    private final ExecutionPolicy executionPolicy;
    private final SplitSchedulerStats schedulerStats;
    private final AtomicReference<Analysis> analysis = new AtomicReference<>();
    private final boolean waitForMinWorkers;
    private final StatsCalculator statsCalculator;
    private final CostCalculator costCalculator;
    private final DynamicFilterService dynamicFilterService;
    private final RuntimeConstraintService runtimeConstraintService;
    private final TableExecuteContextManager tableExecuteContextManager;
    private final SqlTaskManager coordinatorTaskManager;
    private final ExchangeManagerRegistry exchangeManagerRegistry;
    private final ExchangeMetricsCollector exchangeMetricsCollector;
    private final EventDrivenTaskSourceFactory eventDrivenTaskSourceFactory;
    private final TaskDescriptorStorage taskDescriptorStorage;
    private final Optional<V2ControlPlane> v2ControlPlane;
    private final PlanOptimizersStatsCollector planOptimizersStatsCollector;

    private SqlQueryExecution(
            PreparedQuery preparedQuery,
            QueryStateMachine stateMachine,
            Slug slug,
            Tracer tracer,
            PlannerContext plannerContext,
            AnalyzerFactory analyzerFactory,
            SplitSourceFactory splitSourceFactory,
            NodePartitioningManager nodePartitioningManager,
            NodeScheduler nodeScheduler,
            NodeAllocatorService nodeAllocatorService,
            PartitionMemoryEstimatorFactory partitionMemoryEstimatorFactory,
            OutputStatsEstimatorFactory outputStatsEstimatorFactory,
            TaskExecutionStats taskExecutionStats,
            StageExecutionStats stageExecutionStats,
            List<PlanOptimizer> planOptimizers,
            List<AdaptivePlanOptimizer> adaptivePlanOptimizers,
            PlanFragmenter planFragmenter,
            RemoteTaskFactory remoteTaskFactory,
            int scheduleSplitBatchSize,
            boolean adaptiveJoinSupported,
            ExecutorService queryExecutor,
            ScheduledExecutorService schedulerExecutor,
            InternalNodeManager nodeManager,
            NodeTaskMap nodeTaskMap,
            ExecutionPolicy executionPolicy,
            SplitSchedulerStats schedulerStats,
            StatsCalculator statsCalculator,
            CostCalculator costCalculator,
            DynamicFilterService dynamicFilterService,
            RuntimeConstraintService runtimeConstraintService,
            WarningCollector warningCollector,
            PlanOptimizersStatsCollector planOptimizersStatsCollector,
            TableExecuteContextManager tableExecuteContextManager,
            SqlTaskManager coordinatorTaskManager,
            ExchangeManagerRegistry exchangeManagerRegistry,
            ExchangeMetricsCollector exchangeMetricsCollector,
            EventDrivenTaskSourceFactory eventDrivenTaskSourceFactory,
            TaskDescriptorStorage taskDescriptorStorage,
            Optional<V2ControlPlane> v2ControlPlane)
    {
        try (SetThreadName _ = new SetThreadName("Query-" + stateMachine.getQueryId())) {
            this.slug = requireNonNull(slug, "slug is null");
            this.tracer = requireNonNull(tracer, "tracer is null");
            this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
            this.splitSourceFactory = requireNonNull(splitSourceFactory, "splitSourceFactory is null");
            this.nodePartitioningManager = requireNonNull(nodePartitioningManager, "nodePartitioningManager is null");
            this.nodeScheduler = requireNonNull(nodeScheduler, "nodeScheduler is null");
            this.nodeAllocatorService = requireNonNull(nodeAllocatorService, "nodeAllocatorService is null");
            this.partitionMemoryEstimatorFactory = requireNonNull(partitionMemoryEstimatorFactory, "partitionMemoryEstimatorFactory is null");
            this.outputStatsEstimatorFactory = requireNonNull(outputStatsEstimatorFactory, "outputDataSizeEstimatorFactory is null");
            this.taskExecutionStats = requireNonNull(taskExecutionStats, "taskExecutionStats is null");
            this.stageExecutionStats = requireNonNull(stageExecutionStats, "stageExecutionStats is null");
            this.planOptimizers = requireNonNull(planOptimizers, "planOptimizers is null");
            this.planFragmenter = requireNonNull(planFragmenter, "planFragmenter is null");
            this.queryExecutor = requireNonNull(queryExecutor, "queryExecutor is null");
            this.schedulerExecutor = requireNonNull(schedulerExecutor, "schedulerExecutor is null");
            this.nodeManager = requireNonNull(nodeManager, "nodeManager is null");
            this.nodeTaskMap = requireNonNull(nodeTaskMap, "nodeTaskMap is null");
            this.executionPolicy = requireNonNull(executionPolicy, "executionPolicy is null");
            this.schedulerStats = requireNonNull(schedulerStats, "schedulerStats is null");
            this.statsCalculator = requireNonNull(statsCalculator, "statsCalculator is null");
            this.costCalculator = requireNonNull(costCalculator, "costCalculator is null");
            this.dynamicFilterService = requireNonNull(dynamicFilterService, "dynamicFilterService is null");
            this.runtimeConstraintService = requireNonNull(runtimeConstraintService, "runtimeConstraintService is null");
            this.tableExecuteContextManager = requireNonNull(tableExecuteContextManager, "tableExecuteContextManager is null");

            checkArgument(scheduleSplitBatchSize > 0, "scheduleSplitBatchSize must be greater than 0");
            this.scheduleSplitBatchSize = scheduleSplitBatchSize;
            this.adaptiveJoinSupported = adaptiveJoinSupported;

            this.stateMachine = requireNonNull(stateMachine, "stateMachine is null");

            // analyze query
            Analysis analysis = analyze(preparedQuery, stateMachine, warningCollector, planOptimizersStatsCollector, analyzerFactory);
            this.analysis.set(analysis);
            this.waitForMinWorkers = shouldWaitForMinWorkers(analysis);

            // for adaptive planner
            this.adaptivePlanOptimizers = ImmutableList.copyOf(requireNonNull(adaptivePlanOptimizers, "adaptivePlanOptimizers is null"));

            stateMachine.addStateChangeListener(state -> {
                if (!state.isDone()) {
                    return;
                }
                unregisterDynamicFilteringQuery(
                        dynamicFilterService.getDynamicFilteringStats(stateMachine.getQueryId()));
                unregisterRuntimeConstraintQuery();

                tableExecuteContextManager.unregisterTableExecuteContextForQuery(stateMachine.getQueryId());
            });

            this.remoteTaskFactory = new MemoryTrackingRemoteTaskFactory(requireNonNull(remoteTaskFactory, "remoteTaskFactory is null"), stateMachine);
            this.coordinatorTaskManager = requireNonNull(coordinatorTaskManager, "coordinatorTaskManager is null");
            this.exchangeManagerRegistry = requireNonNull(exchangeManagerRegistry, "exchangeManagerRegistry is null");
            this.exchangeMetricsCollector = requireNonNull(exchangeMetricsCollector, "exchangeMetricsCollector is null");
            this.eventDrivenTaskSourceFactory = requireNonNull(eventDrivenTaskSourceFactory, "taskSourceFactory is null");
            this.taskDescriptorStorage = requireNonNull(taskDescriptorStorage, "taskDescriptorStorage is null");
            this.v2ControlPlane = requireNonNull(v2ControlPlane, "v2ControlPlane is null");
            this.planOptimizersStatsCollector = requireNonNull(planOptimizersStatsCollector, "planOptimizersStatsCollector is null");
        }
    }

    private synchronized void registerDynamicFilteringQuery(PlanRoot plan)
    {
        if (!isEnableDynamicFiltering(stateMachine.getSession())) {
            return;
        }

        if (isDone()) {
            // query has finished or was cancelled asynchronously
            return;
        }

        Plan logicalPlan = getQueryPlan().orElseThrow();
        dynamicFilterService.registerQuery(getSession(), logicalPlan.getRoot(), logicalPlan.getStatsAndCosts(), plan.getInitialRoot());
        stateMachine.setDynamicFiltersStatsSupplier(
                () -> dynamicFilterService.getDynamicFilteringStats(stateMachine.getQueryId()));
    }

    private synchronized void registerRuntimeConstraintQuery(PlanRoot plan)
    {
        if (isDone()) {
            // query has finished or was cancelled asynchronously
            return;
        }
        // The service registers only queries that use Bloom filters without retries. Check the session first, so other
        // queries skip the plan scan; a query with no join that drops its unmatched probe rows has no filter to exchange.
        Session session = getSession();
        if (!isBloomFilterJoinEnabled(session)) {
            return;
        }
        List<PlanFragment> fragments = plan.getInitialRoot().getAllFragments();
        if (fragments.stream().noneMatch(fragment -> hasBloomFilterJoin(fragment.getRoot()))) {
            return;
        }
        runtimeConstraintService.registerQuery(session, ExchangeConsumers.create(fragments).getSharedFragments());
    }

    private synchronized void unregisterRuntimeConstraintQuery()
    {
        checkState(isDone(), "Expected query to be in done state");
        runtimeConstraintService.removeQuery(stateMachine.getQueryId());
    }

    private synchronized void unregisterDynamicFilteringQuery(DynamicFiltersStats finalDynamicFiltersStats)
    {
        checkState(isDone(), "Expected query to be in done state");
        stateMachine.setDynamicFiltersStatsSupplier(() -> finalDynamicFiltersStats);
        dynamicFilterService.removeQuery(stateMachine.getQueryId());
    }

    private static Analysis analyze(
            PreparedQuery preparedQuery,
            QueryStateMachine stateMachine,
            WarningCollector warningCollector,
            PlanOptimizersStatsCollector planOptimizersStatsCollector,
            AnalyzerFactory analyzerFactory)
    {
        stateMachine.beginAnalysis();

        requireNonNull(preparedQuery, "preparedQuery is null");
        Analyzer analyzer = analyzerFactory.createAnalyzer(
                stateMachine.getSession(),
                preparedQuery.getParameters(),
                bindParameters(preparedQuery.getStatement(), preparedQuery.getParameters()),
                warningCollector,
                planOptimizersStatsCollector);
        Analysis analysis;
        try {
            analysis = analyzer.analyze(preparedQuery.getStatement());
        }
        catch (StackOverflowError e) {
            throw new TrinoException(STACK_OVERFLOW, "statement is too large (stack overflow during analysis)", e);
        }

        stateMachine.setUpdateType(analysis.getUpdateType());
        stateMachine.setReferencedTables(analysis.getReferencedTables());
        stateMachine.setRoutines(analysis.getRoutines());
        stateMachine.setSelectColumnsLineageInfo(analysis.getSelectColumnsLineageInfo());

        stateMachine.endAnalysis();

        return analysis;
    }

    @Override
    public Slug getSlug()
    {
        return slug;
    }

    @Override
    public DataSize getUserMemoryReservation()
    {
        // acquire reference to scheduler before checking finalQueryInfo, because
        // state change listener sets finalQueryInfo and then clears scheduler when
        // the query finishes.
        QueryScheduler scheduler = queryScheduler.get();
        Optional<QueryInfo> finalQueryInfo = stateMachine.getFinalQueryInfo();
        if (finalQueryInfo.isPresent()) {
            return finalQueryInfo.get().getQueryStats().getUserMemoryReservation();
        }
        if (scheduler == null) {
            return DataSize.ofBytes(0);
        }
        return succinctBytes(scheduler.getUserMemoryReservation());
    }

    @Override
    public DataSize getTotalMemoryReservation()
    {
        // acquire reference to scheduler before checking finalQueryInfo, because
        // state change listener sets finalQueryInfo and then clears scheduler when
        // the query finishes.
        QueryScheduler scheduler = queryScheduler.get();
        Optional<QueryInfo> finalQueryInfo = stateMachine.getFinalQueryInfo();
        if (finalQueryInfo.isPresent()) {
            return finalQueryInfo.get().getQueryStats().getTotalMemoryReservation();
        }
        if (scheduler == null) {
            return DataSize.ofBytes(0);
        }
        return succinctBytes(scheduler.getTotalMemoryReservation());
    }

    @Override
    public Instant getCreateTime()
    {
        return stateMachine.getCreateTime();
    }

    @Override
    public Optional<Instant> getExecutionStartTime()
    {
        return stateMachine.getExecutionStartTime();
    }

    @Override
    public Optional<Duration> getPlanningTime()
    {
        return stateMachine.getPlanningTime();
    }

    @Override
    public Instant getLastHeartbeat()
    {
        return stateMachine.getLastHeartbeat();
    }

    @Override
    public Optional<Instant> getEndTime()
    {
        return stateMachine.getEndTime();
    }

    @Override
    public Duration getTotalCpuTime()
    {
        QueryScheduler scheduler = queryScheduler.get();
        Optional<QueryInfo> finalQueryInfo = stateMachine.getFinalQueryInfo();
        if (finalQueryInfo.isPresent()) {
            return finalQueryInfo.get().getQueryStats().getTotalCpuTime();
        }
        if (scheduler == null) {
            return succinctDuration(0, MILLISECONDS);
        }
        return scheduler.getTotalCpuTime();
    }

    @Override
    public DataSize getPhysicalInputDataSize()
    {
        // acquire reference to scheduler before checking finalQueryInfo, because
        // state change listener sets finalQueryInfo and then clears scheduler when
        // the query finishes.
        QueryScheduler scheduler = queryScheduler.get();
        Optional<QueryInfo> finalQueryInfo = stateMachine.getFinalQueryInfo();
        if (finalQueryInfo.isPresent()) {
            return finalQueryInfo.get().getQueryStats().getPhysicalInputDataSize();
        }
        if (scheduler == null) {
            return DataSize.ofBytes(0);
        }
        return succinctBytes(scheduler.getPhysicalInputDataSize());
    }

    @Override
    public DataSize getPhysicalWrittenDataSize()
    {
        // acquire reference to scheduler before checking finalQueryInfo, because
        // state change listener sets finalQueryInfo and then clears scheduler when
        // the query finishes.
        QueryScheduler scheduler = queryScheduler.get();
        Optional<QueryInfo> finalQueryInfo = stateMachine.getFinalQueryInfo();
        if (finalQueryInfo.isPresent()) {
            return finalQueryInfo.get().getQueryStats().getPhysicalWrittenDataSize();
        }
        if (scheduler == null) {
            return DataSize.ofBytes(0);
        }
        return succinctBytes(scheduler.getPhysicalWrittenDataSize());
    }

    @Override
    public DataSize getOutputDataSize()
    {
        // acquire reference to scheduler before checking finalQueryInfo, because
        // state change listener sets finalQueryInfo and then clears scheduler when
        // the query finishes.
        QueryScheduler scheduler = queryScheduler.get();
        Optional<QueryInfo> finalQueryInfo = stateMachine.getFinalQueryInfo();
        if (finalQueryInfo.isPresent()) {
            return finalQueryInfo.get().getQueryStats().getOutputDataSize();
        }
        if (scheduler == null) {
            return DataSize.ofBytes(0);
        }
        return succinctBytes(scheduler.getOutputDataSize());
    }

    @Override
    public BasicQueryInfo getBasicQueryInfo()
    {
        return stateMachine.getFinalQueryInfo()
                .map(BasicQueryInfo::new)
                .orElseGet(() -> stateMachine.getBasicQueryInfo(Optional.ofNullable(queryScheduler.get()).map(QueryScheduler::getBasicStageStats)));
    }

    @Override
    public void start()
    {
        try (SetThreadName _ = new SetThreadName("Query-" + stateMachine.getQueryId())) {
            try {
                if (!stateMachine.transitionToPlanning()) {
                    // query already started or finished
                    return;
                }

                AtomicReference<Thread> planningThread = new AtomicReference<>(currentThread());
                stateMachine.getStateChange(PLANNING).addListener(() -> {
                    if (stateMachine.getQueryState() == FAILED) {
                        synchronized (planningThread) {
                            Thread thread = planningThread.get();
                            if (thread != null) {
                                thread.interrupt();
                            }
                        }
                    }
                }, directExecutor());

                try {
                    CachingTableStatsProvider tableStatsProvider = new CachingTableStatsProvider(plannerContext.getMetadata(), getSession(), stateMachine::isDone);
                    PlanRoot plan = planQuery(tableStatsProvider);
                    // DynamicFilterService needs plan for query to be registered.
                    // Query should be registered before dynamic filter suppliers are requested in distribution planning.
                    registerDynamicFilteringQuery(plan);
                    // the query's tasks exchange runtime constraints only when it is registered before they are created
                    registerRuntimeConstraintQuery(plan);
                    planDistribution(plan, tableStatsProvider);
                }
                finally {
                    synchronized (planningThread) {
                        planningThread.set(null);
                        // Clear the interrupted flag in case there was a race condition where
                        // the planning thread was interrupted right after planning completes above
                        Thread.interrupted();
                    }
                }

                tableExecuteContextManager.registerTableExecuteContextForQuery(getQueryId());

                if (!stateMachine.transitionToStarting()) {
                    // query already started or finished
                    return;
                }

                // start even if the query is done so the scheduler reports final query info; it is null once that is set
                QueryScheduler scheduler = queryScheduler.get();
                if (scheduler != null) {
                    scheduler.start();
                }
            }
            catch (Throwable e) {
                fail(e);
                throwIfInstanceOf(e, Error.class);
            }
        }
    }

    @Override
    public void addStateChangeListener(StateChangeListener<QueryState> stateChangeListener)
    {
        try (SetThreadName _ = new SetThreadName("Query-" + stateMachine.getQueryId())) {
            stateMachine.addStateChangeListener(stateChangeListener);
        }
    }

    @Override
    public Session getSession()
    {
        return stateMachine.getSession();
    }

    @Override
    public void addFinalQueryInfoListener(StateChangeListener<QueryInfo> stateChangeListener)
    {
        stateMachine.addQueryInfoStateChangeListener(stateChangeListener);
    }

    private PlanRoot planQuery(CachingTableStatsProvider tableStatsProvider)
    {
        Span span = tracer.spanBuilder("planner")
                .setParent(Context.current().with(getSession().getQuerySpan()))
                .startSpan();
        try (var _ = scopedSpan(span)) {
            return doPlanQuery(tableStatsProvider);
        }
        catch (StackOverflowError e) {
            throw new TrinoException(STACK_OVERFLOW, "statement is too large (stack overflow during analysis)", e);
        }
    }

    private PlanRoot doPlanQuery(CachingTableStatsProvider tableStatsProvider)
    {
        // plan query
        PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
        LogicalPlanner logicalPlanner = new LogicalPlanner(
                stateMachine.getSession(),
                planOptimizers,
                idAllocator,
                plannerContext,
                statsCalculator,
                costCalculator,
                stateMachine.getWarningCollector(),
                planOptimizersStatsCollector,
                tableStatsProvider);
        // planning is the last reader of the analysis
        Analysis analysis = this.analysis.getAndSet(null);
        checkState(analysis != null, "Query is already planned or pruned");
        ChosenPlan chosenPlan = choosePlan(logicalPlanner.plan(analysis));
        Plan plan = chosenPlan.plan();
        queryPlan.set(plan);

        // fragment the plan
        SubPlan fragmentedPlan;
        try (var _ = scopedSpan(tracer, "fragment-plan")) {
            fragmentedPlan = planFragmenter.createSubPlans(stateMachine.getSession(), plan, chosenPlan.singleTask(), stateMachine.getWarningCollector());
        }

        Optional<AdaptiveJoinPlan> adaptiveJoinPlan = createAdaptiveJoinPlan(fragmentedPlan);
        boolean explainAnalyze = analysis.getStatement() instanceof ExplainAnalyze;
        PlanRoot planRoot = new PlanRoot(fragmentedPlan, adaptiveJoinPlan, !explainAnalyze, chosenPlan.splitSourceFactory());

        // extract inputs
        try (var _ = scopedSpan(tracer, "extract-inputs")) {
            stateMachine.setInputs(new InputExtractor(plannerContext.getMetadata(), stateMachine.getSession()).extractInputs(planRoot.getInitialRoot()));
        }

        stateMachine.setOutput(analysis.getTarget());

        return planRoot;
    }

    /**
     * Chooses whether one task runs the whole query. That saves a small query the tasks and the exchanges of its other stages, but
     * only the splits show how much there is to read. Whichever plan wins, the query reads the splits that were listed here.
     */
    private ChosenPlan choosePlan(Plan distributedPlan)
    {
        Session session = getSession();
        int maxSplits = getSingleTaskMaxSplits(session);
        if (maxSplits == 0 ||
                // the other schedulers place the tasks of a stage themselves
                getRetryPolicy(session) == RetryPolicy.TASK ||
                (v2ControlPlane.isPresent() && isV2ControlPlaneEnabled(session))) {
            return new ChosenPlan(distributedPlan, false, splitSourceFactory);
        }
        Optional<SingleTaskPlan> singleTaskPlan = SingleTaskPlan.create(session, distributedPlan);
        if (singleTaskPlan.isEmpty()) {
            return new ChosenPlan(distributedPlan, false, splitSourceFactory);
        }

        Entry<PlanNodeId, SplitSource> tableScan = getOnlyElement(splitSourceFactory.createSplitSources(session, session.getQuerySpan(), distributedPlan.getRoot()).entrySet());
        PeekingSplitSource splitSource = new PeekingSplitSource(tableScan.getValue());
        // the query can end before a stage takes over the split source
        stateMachine.addStateChangeListener(state -> {
            if (state.isDone()) {
                splitSource.close();
            }
        });
        boolean singleTask = splitSource.peekAll(maxSplits, MAX_SPLIT_WAIT)
                .filter(singleTaskPlan.get()::canProcess)
                .isPresent();
        return new ChosenPlan(
                singleTask ? singleTaskPlan.get().getPlan() : distributedPlan,
                singleTask,
                splitSourceFactory.withStartedSplitSource(tableScan.getKey(), splitSource));
    }

    private Optional<AdaptiveJoinPlan> createAdaptiveJoinPlan(SubPlan plan)
    {
        if (!adaptiveJoinSupported) {
            return Optional.empty();
        }
        // Partitioning a join that is planned as broadcast adds a stage
        return AdaptiveJoinPlan.create(getSession(), plan)
                .filter(adaptivePlan -> adaptivePlan.partitionedPlan().getAllFragments().size() <= getQueryMaxStageCount(getSession()));
    }

    private void planDistribution(PlanRoot plan, CachingTableStatsProvider tableStatsProvider)
    {
        // if query was canceled, skip creating scheduler
        if (stateMachine.isDone()) {
            return;
        }

        // record output field
        PlanFragment rootFragment = plan.getRoot().getFragment();
        stateMachine.setColumns(
                ((OutputNode) rootFragment.getRoot()).getColumnNames(),
                rootFragment.getTypes());

        RetryPolicy retryPolicy = getRetryPolicy(getSession());
        Optional<QueryScheduler> v2Scheduler = v2ControlPlane.flatMap(controlPlane -> controlPlane.createScheduler(stateMachine, plan.getRoot(), plan.getAdaptiveJoinPlan().isPresent(), plan.isSummarizeTaskInfos(), executionPolicy));
        QueryScheduler scheduler = v2Scheduler.isPresent() ? v2Scheduler.get() : switch (retryPolicy) {
            case QUERY, NONE -> new PipelinedQueryScheduler(
                    stateMachine,
                    plan.getRoot(),
                    plan.getAdaptiveJoinPlan(),
                    nodePartitioningManager,
                    nodeScheduler,
                    remoteTaskFactory,
                    plan.isSummarizeTaskInfos(),
                    scheduleSplitBatchSize,
                    queryExecutor,
                    schedulerExecutor,
                    nodeManager,
                    nodeTaskMap,
                    executionPolicy,
                    tracer,
                    schedulerStats,
                    dynamicFilterService,
                    runtimeConstraintService,
                    tableExecuteContextManager,
                    plannerContext.getMetadata(),
                    plan.getSplitSourceFactory(),
                    coordinatorTaskManager);
            case TASK -> new EventDrivenFaultTolerantQueryScheduler(
                    stateMachine,
                    plannerContext.getMetadata(),
                    remoteTaskFactory,
                    taskDescriptorStorage,
                    eventDrivenTaskSourceFactory,
                    plan.isSummarizeTaskInfos(),
                    nodeTaskMap,
                    queryExecutor,
                    schedulerExecutor,
                    tracer,
                    schedulerStats,
                    partitionMemoryEstimatorFactory,
                    outputStatsEstimatorFactory,
                    nodePartitioningManager,
                    exchangeManagerRegistry.getExchangeManager(),
                    exchangeMetricsCollector,
                    nodeAllocatorService,
                    nodeManager,
                    dynamicFilterService,
                    taskExecutionStats,
                    new AdaptivePlanner(
                            stateMachine.getSession(),
                            plannerContext,
                            adaptivePlanOptimizers,
                            planFragmenter,
                            DISTRIBUTED_PLAN_SANITY_CHECKER,
                            stateMachine.getWarningCollector(),
                            planOptimizersStatsCollector,
                            tableStatsProvider),
                    stageExecutionStats,
                    plan.getRoot());
        };

        queryScheduler.set(scheduler);
        stateMachine.addQueryInfoStateChangeListener(queryInfo -> {
            if (queryInfo.isFinalQueryInfo()) {
                queryScheduler.set(null);
            }
        });
    }

    @Override
    public void cancelQuery()
    {
        stateMachine.transitionToCanceled();
    }

    @Override
    public void cancelStage(StageId stageId)
    {
        requireNonNull(stageId, "stageId is null");

        try (SetThreadName _ = new SetThreadName("Query-" + stateMachine.getQueryId())) {
            QueryScheduler scheduler = queryScheduler.get();
            if (scheduler != null) {
                scheduler.cancelStage(stageId);
            }
        }
    }

    @Override
    public void failTask(TaskId taskId, Exception reason)
    {
        requireNonNull(taskId, "stageId is null");

        try (SetThreadName _ = new SetThreadName("Query-" + stateMachine.getQueryId())) {
            QueryScheduler scheduler = queryScheduler.get();
            if (scheduler != null) {
                scheduler.failTask(taskId, reason);
            }
        }
    }

    @Override
    public void fail(Throwable cause)
    {
        requireNonNull(cause, "cause is null");

        stateMachine.transitionToFailed(cause);
    }

    @Override
    public boolean isDone()
    {
        return getState().isDone();
    }

    @Override
    public void setOutputInfoListener(Consumer<QueryOutputInfo> listener)
    {
        stateMachine.setOutputInfoListener(listener);
    }

    @Override
    public void outputTaskFailed(TaskId taskId, Throwable failure)
    {
        stateMachine.outputTaskFailed(taskId, failure);
    }

    @Override
    public void resultsConsumed()
    {
        stateMachine.resultsConsumed();
    }

    @Override
    public ListenableFuture<QueryState> getStateChange(QueryState currentState)
    {
        return stateMachine.getStateChange(currentState);
    }

    @Override
    public void recordHeartbeat()
    {
        stateMachine.recordHeartbeat();
    }

    @Override
    public void pruneInfo()
    {
        stateMachine.pruneQueryInfo();
        if (stateMachine.getFinalQueryInfo().isPresent()) {
            // planning releases the analysis, so it remains only for queries that fail before planning
            analysis.set(null);
            queryPlan.set(null);
            planOptimizersStatsCollector.close();
        }
    }

    @Override
    public boolean isInfoPruned()
    {
        return stateMachine.isQueryInfoPruned();
    }

    @Override
    public QueryId getQueryId()
    {
        return stateMachine.getQueryId();
    }

    @Override
    public QueryInfo getQueryInfo()
    {
        try (SetThreadName _ = new SetThreadName("Query-" + stateMachine.getQueryId())) {
            // acquire reference to scheduler before checking finalQueryInfo, because
            // state change listener sets finalQueryInfo and then clears scheduler when
            // the query finishes.
            QueryScheduler scheduler = queryScheduler.get();

            return stateMachine.getFinalQueryInfo().orElseGet(() -> buildQueryInfo(scheduler));
        }
    }

    @Override
    public ResultQueryInfo getResultQueryInfo()
    {
        // read state before acquiring reference to scheduler, because planning
        // sets scheduler before the query starts.
        QueryState state = stateMachine.getQueryState();
        // acquire reference to scheduler before checking finalQueryInfo, because
        // state change listener sets finalQueryInfo and then clears scheduler when
        // the query finishes.
        Optional<QueryScheduler> scheduler = Optional.ofNullable(queryScheduler.get());
        return stateMachine.getFinalQueryInfo()
                .map(ResultQueryInfo::new)
                .orElseGet(() -> stateMachine.updateResultQueryInfo(
                        state,
                        scheduler.map(QueryScheduler::getBasicStagesInfo),
                        () -> scheduler.map(QueryScheduler::getStagesInfo)));
    }

    @Override
    public QueryState getState()
    {
        return stateMachine.getQueryState();
    }

    @Override
    public Optional<Plan> getQueryPlan()
    {
        return Optional.ofNullable(queryPlan.get());
    }

    private QueryInfo buildQueryInfo(QueryScheduler scheduler)
    {
        Optional<StagesInfo> stagesInfo = Optional.empty();
        if (scheduler != null) {
            stagesInfo = Optional.ofNullable(scheduler.getStagesInfo());
        }
        return stateMachine.updateQueryInfo(stagesInfo);
    }

    @Override
    public boolean shouldWaitForMinWorkers()
    {
        return waitForMinWorkers;
    }

    private static boolean shouldWaitForMinWorkers(Analysis analysis)
    {
        if (analysis.getStatement() instanceof Query) {
            // Allow set session statements and queries on internal system connectors to run without waiting
            Collection<TableHandle> tables = analysis.getTables();
            return !tables.stream()
                    .map(TableHandle::catalogHandle)
                    .allMatch(catalogName -> catalogName.getType().isInternal());
        }
        return true;
    }

    private record ChosenPlan(Plan plan, boolean singleTask, SplitSourceFactory splitSourceFactory)
    {
        private ChosenPlan
        {
            requireNonNull(plan, "plan is null");
            requireNonNull(splitSourceFactory, "splitSourceFactory is null");
        }
    }

    private static class PlanRoot
    {
        private final SubPlan root;
        private final Optional<AdaptiveJoinPlan> adaptiveJoinPlan;
        private final boolean summarizeTaskInfos;
        private final SplitSourceFactory splitSourceFactory;

        public PlanRoot(SubPlan root, Optional<AdaptiveJoinPlan> adaptiveJoinPlan, boolean summarizeTaskInfos, SplitSourceFactory splitSourceFactory)
        {
            this.root = requireNonNull(root, "root is null");
            this.adaptiveJoinPlan = requireNonNull(adaptiveJoinPlan, "adaptiveJoinPlan is null");
            this.summarizeTaskInfos = summarizeTaskInfos;
            this.splitSourceFactory = requireNonNull(splitSourceFactory, "splitSourceFactory is null");
        }

        public SubPlan getRoot()
        {
            return root;
        }

        public Optional<AdaptiveJoinPlan> getAdaptiveJoinPlan()
        {
            return adaptiveJoinPlan;
        }

        /**
         * The plan the scheduler starts with. An adaptive join starts as partitioned, also if it is planned as broadcast.
         */
        public SubPlan getInitialRoot()
        {
            return adaptiveJoinPlan.map(AdaptiveJoinPlan::partitionedPlan).orElse(root);
        }

        public boolean isSummarizeTaskInfos()
        {
            return summarizeTaskInfos;
        }

        public SplitSourceFactory getSplitSourceFactory()
        {
            return splitSourceFactory;
        }
    }

    public static class SqlQueryExecutionFactory
            implements QueryExecutionFactory<QueryExecution>
    {
        private final Tracer tracer;
        private final SplitSchedulerStats schedulerStats;
        private final int scheduleSplitBatchSize;
        private final boolean adaptiveJoinSupported;
        private final PlannerContext plannerContext;
        private final AnalyzerFactory analyzerFactory;
        private final SplitSourceFactory splitSourceFactory;
        private final NodePartitioningManager nodePartitioningManager;
        private final NodeScheduler nodeScheduler;
        private final NodeAllocatorService nodeAllocatorService;
        private final PartitionMemoryEstimatorFactory partitionMemoryEstimatorFactory;
        private final OutputStatsEstimatorFactory outputStatsEstimatorFactory;
        private final TaskExecutionStats taskExecutionStats;
        private final StageExecutionStats stageExecutionStats;
        private final List<PlanOptimizer> planOptimizers;
        private final List<AdaptivePlanOptimizer> adaptivePlanOptimizers;
        private final PlanFragmenter planFragmenter;
        private final RemoteTaskFactory remoteTaskFactory;
        private final ExecutorService queryExecutor;
        private final ScheduledExecutorService schedulerExecutor;
        private final InternalNodeManager nodeManager;
        private final NodeTaskMap nodeTaskMap;
        private final Map<String, ExecutionPolicy> executionPolicies;
        private final StatsCalculator statsCalculator;
        private final CostCalculator costCalculator;
        private final DynamicFilterService dynamicFilterService;
        private final RuntimeConstraintService runtimeConstraintService;
        private final TableExecuteContextManager tableExecuteContextManager;
        private final SqlTaskManager coordinatorTaskManager;
        private final ExchangeManagerRegistry exchangeManagerRegistry;
        private final ExchangeMetricsCollector exchangeMetricsCollector;
        private final EventDrivenTaskSourceFactory eventDrivenTaskSourceFactory;
        private final TaskDescriptorStorage taskDescriptorStorage;
        private final Optional<V2ControlPlane> v2ControlPlane;

        @Inject
        SqlQueryExecutionFactory(
                Tracer tracer,
                QueryManagerConfig config,
                TaskManagerConfig taskManagerConfig,
                PlannerContext plannerContext,
                AnalyzerFactory analyzerFactory,
                SplitSourceFactory splitSourceFactory,
                NodePartitioningManager nodePartitioningManager,
                NodeScheduler nodeScheduler,
                NodeAllocatorService nodeAllocatorService,
                PartitionMemoryEstimatorFactory partitionMemoryEstimatorFactory,
                OutputStatsEstimatorFactory outputStatsEstimatorFactory,
                TaskExecutionStats taskExecutionStats,
                StageExecutionStats stageExecutionStats,
                PlanOptimizersFactory planOptimizersFactory,
                PlanFragmenter planFragmenter,
                RemoteTaskFactory remoteTaskFactory,
                @ForQueryExecution ExecutorService queryExecutor,
                @ForScheduler ScheduledExecutorService schedulerExecutor,
                InternalNodeManager nodeManager,
                NodeTaskMap nodeTaskMap,
                Map<String, ExecutionPolicy> executionPolicies,
                SplitSchedulerStats schedulerStats,
                StatsCalculator statsCalculator,
                CostCalculator costCalculator,
                DynamicFilterService dynamicFilterService,
                RuntimeConstraintService runtimeConstraintService,
                TableExecuteContextManager tableExecuteContextManager,
                SqlTaskManager coordinatorTaskManager,
                ExchangeManagerRegistry exchangeManagerRegistry,
                ExchangeMetricsCollector exchangeMetricsCollector,
                EventDrivenTaskSourceFactory eventDrivenTaskSourceFactory,
                TaskDescriptorStorage taskDescriptorStorage,
                Optional<V2ControlPlane> v2ControlPlane)
        {
            this.tracer = requireNonNull(tracer, "tracer is null");
            this.schedulerStats = requireNonNull(schedulerStats, "schedulerStats is null");
            this.scheduleSplitBatchSize = config.getScheduleSplitBatchSize();
            this.adaptiveJoinSupported = taskManagerConfig.isV2ExecutionEnabled() && taskManagerConfig.isThreadPerDriverSchedulerEnabled();
            this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
            this.analyzerFactory = requireNonNull(analyzerFactory, "analyzerFactory is null");
            this.splitSourceFactory = requireNonNull(splitSourceFactory, "splitSourceFactory is null");
            this.nodePartitioningManager = requireNonNull(nodePartitioningManager, "nodePartitioningManager is null");
            this.nodeScheduler = requireNonNull(nodeScheduler, "nodeScheduler is null");
            this.nodeAllocatorService = requireNonNull(nodeAllocatorService, "nodeAllocatorService is null");
            this.partitionMemoryEstimatorFactory = requireNonNull(partitionMemoryEstimatorFactory, "partitionMemoryEstimatorFactory is null");
            this.outputStatsEstimatorFactory = requireNonNull(outputStatsEstimatorFactory, "outputDataSizeEstimatorFactory is null");
            this.taskExecutionStats = requireNonNull(taskExecutionStats, "taskExecutionStats is null");
            this.stageExecutionStats = requireNonNull(stageExecutionStats, "stageExecutionStats is null");
            this.planFragmenter = requireNonNull(planFragmenter, "planFragmenter is null");
            this.remoteTaskFactory = requireNonNull(remoteTaskFactory, "remoteTaskFactory is null");
            this.queryExecutor = requireNonNull(queryExecutor, "queryExecutor is null");
            this.schedulerExecutor = requireNonNull(schedulerExecutor, "schedulerExecutor is null");
            this.nodeManager = requireNonNull(nodeManager, "nodeManager is null");
            this.nodeTaskMap = requireNonNull(nodeTaskMap, "nodeTaskMap is null");
            this.executionPolicies = requireNonNull(executionPolicies, "executionPolicies is null");
            requireNonNull(planOptimizersFactory, "planOptimizersFactory is null");
            this.planOptimizers = planOptimizersFactory.getPlanOptimizers();
            this.adaptivePlanOptimizers = planOptimizersFactory.getAdaptivePlanOptimizers();
            this.statsCalculator = requireNonNull(statsCalculator, "statsCalculator is null");
            this.costCalculator = requireNonNull(costCalculator, "costCalculator is null");
            this.dynamicFilterService = requireNonNull(dynamicFilterService, "dynamicFilterService is null");
            this.runtimeConstraintService = requireNonNull(runtimeConstraintService, "runtimeConstraintService is null");
            this.tableExecuteContextManager = requireNonNull(tableExecuteContextManager, "tableExecuteContextManager is null");
            this.coordinatorTaskManager = requireNonNull(coordinatorTaskManager, "coordinatorTaskManager is null");
            this.exchangeManagerRegistry = requireNonNull(exchangeManagerRegistry, "exchangeManagerRegistry is null");
            this.exchangeMetricsCollector = requireNonNull(exchangeMetricsCollector, "exchangeMetricsCollector is null");
            this.eventDrivenTaskSourceFactory = requireNonNull(eventDrivenTaskSourceFactory, "eventDrivenTaskSourceFactory is null");
            this.taskDescriptorStorage = requireNonNull(taskDescriptorStorage, "taskDescriptorStorage is null");
            this.v2ControlPlane = requireNonNull(v2ControlPlane, "v2ControlPlane is null");
        }

        @Override
        public QueryExecution createQueryExecution(
                PreparedQuery preparedQuery,
                QueryStateMachine stateMachine,
                Slug slug,
                WarningCollector warningCollector,
                PlanOptimizersStatsCollector planOptimizersStatsCollector)
        {
            String executionPolicyName = SystemSessionProperties.getExecutionPolicy(stateMachine.getSession());
            ExecutionPolicy executionPolicy = executionPolicies.get(executionPolicyName);
            checkArgument(executionPolicy != null, "No execution policy %s", executionPolicyName);

            return new SqlQueryExecution(
                    preparedQuery,
                    stateMachine,
                    slug,
                    tracer,
                    plannerContext,
                    analyzerFactory,
                    splitSourceFactory,
                    nodePartitioningManager,
                    nodeScheduler,
                    nodeAllocatorService,
                    partitionMemoryEstimatorFactory,
                    outputStatsEstimatorFactory,
                    taskExecutionStats,
                    stageExecutionStats,
                    planOptimizers,
                    adaptivePlanOptimizers,
                    planFragmenter,
                    remoteTaskFactory,
                    scheduleSplitBatchSize,
                    adaptiveJoinSupported,
                    queryExecutor,
                    schedulerExecutor,
                    nodeManager,
                    nodeTaskMap,
                    executionPolicy,
                    schedulerStats,
                    statsCalculator,
                    costCalculator,
                    dynamicFilterService,
                    runtimeConstraintService,
                    warningCollector,
                    planOptimizersStatsCollector,
                    tableExecuteContextManager,
                    coordinatorTaskManager,
                    exchangeManagerRegistry,
                    exchangeMetricsCollector,
                    eventDrivenTaskSourceFactory,
                    taskDescriptorStorage,
                    v2ControlPlane);
        }
    }
}
