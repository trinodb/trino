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
package io.trino.server;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Multimap;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.cost.StatsAndCosts;
import io.trino.cost.TaskCountEstimator;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.scheduler.CheckpointRegions;
import io.trino.execution.scheduler.CheckpointRegions.Region;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Metadata;
import io.trino.operator.RetryPolicy;
import io.trino.operator.join.JoinUtils;
import io.trino.server.DynamicFilterBenefitEstimator.Benefit;
import io.trino.server.DynamicFilterBenefitEstimator.BenefitParameters;
import io.trino.server.DynamicFilterBenefitEstimator.ConditionalBenefit;
import io.trino.server.DynamicFilterBenefitEstimator.FilterEstimate;
import io.trino.server.DynamicFilterWaitClassifier.Classification;
import io.trino.server.DynamicFilterWaitClassifier.ScanProducer;
import io.trino.spi.QueryId;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.split.AdaptiveDynamicFilter;
import io.trino.split.AdaptiveDynamicFilter.LazyDynamicFilter;
import io.trino.split.AdaptiveDynamicFilter.Resolution;
import io.trino.split.DynamicFilterWaitTier;
import io.trino.sql.DynamicFilters;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.SubPlan;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.optimizations.PlanNodeSearcher;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.DynamicFilterSourceNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.SemiJoinNode;
import jakarta.annotation.Nullable;
import org.roaringbitmap.RoaringBitmap;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static com.google.common.base.Functions.identity;
import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.Sets.difference;
import static com.google.common.collect.Sets.intersection;
import static com.google.common.collect.Sets.union;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static com.google.common.util.concurrent.Futures.transform;
import static com.google.common.util.concurrent.Futures.whenAllSucceed;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.addSuccessCallback;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.MoreFutures.toCompletableFuture;
import static io.airlift.concurrent.MoreFutures.unmodifiableFuture;
import static io.airlift.concurrent.MoreFutures.whenAnyComplete;
import static io.trino.SystemSessionProperties.getDynamicFilteringBlockingMaxWait;
import static io.trino.SystemSessionProperties.getDynamicFilteringGatedMinProbeWork;
import static io.trino.SystemSessionProperties.getDynamicFilteringMaxWait;
import static io.trino.SystemSessionProperties.getDynamicFilteringWaitPolicy;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static io.trino.SystemSessionProperties.getTaskConcurrency;
import static io.trino.execution.DynamicFilterConfig.DynamicFilterWaitPolicy.ADAPTIVE;
import static io.trino.execution.scheduler.CheckpointRegions.ROOT_REGION_ID;
import static io.trino.spi.connector.DynamicFilter.EMPTY;
import static io.trino.spi.predicate.Domain.union;
import static io.trino.sql.DynamicFilters.collapseConsecutiveValues;
import static io.trino.sql.DynamicFilters.distinctValues;
import static io.trino.sql.DynamicFilters.extractDynamicFilters;
import static io.trino.sql.DynamicFilters.extractSourceSymbols;
import static io.trino.sql.DynamicFilters.translateSummaryToTupleDomain;
import static io.trino.sql.planner.ExpressionExtractor.extractExpressions;
import static io.trino.sql.planner.SystemPartitioningHandle.SOURCE_DISTRIBUTION;
import static java.util.Objects.requireNonNull;

@ThreadSafe
public class DynamicFilterService
{
    private static final Logger log = Logger.get(DynamicFilterService.class);

    private final Metadata metadata;
    private final FunctionManager functionManager;
    private final TypeManager typeManager;
    private final DataSize maxSizePerFilter;
    private final int maxDistinctValuesPerDriver;
    private final int partitionedMaxDistinctValuesPerDriver;
    private final TaskCountEstimator taskCountEstimator;
    private final Map<QueryId, QueryDynamicFilters> queries = new ConcurrentHashMap<>();

    @VisibleForTesting
    public DynamicFilterService(Metadata metadata, FunctionManager functionManager, TypeManager typeManager, DynamicFilterConfig dynamicFilterConfig)
    {
        this(metadata, functionManager, typeManager, dynamicFilterConfig, new TaskCountEstimator(() -> 1));
    }

    @Inject
    public DynamicFilterService(
            Metadata metadata,
            FunctionManager functionManager,
            TypeManager typeManager,
            DynamicFilterConfig dynamicFilterConfig,
            TaskCountEstimator taskCountEstimator)
    {
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.functionManager = requireNonNull(functionManager, "functionManager is null");
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.maxSizePerFilter = dynamicFilterConfig.getMaxSizePerFilter();
        this.maxDistinctValuesPerDriver = dynamicFilterConfig.getMaxDistinctValuesPerDriver();
        this.partitionedMaxDistinctValuesPerDriver = dynamicFilterConfig.getPartitionedMaxDistinctValuesPerDriver();
        this.taskCountEstimator = requireNonNull(taskCountEstimator, "taskCountEstimator is null");
    }

    public void registerQuery(Session session, PlanNode queryPlan, StatsAndCosts statsAndCosts, SubPlan fragmentedPlan)
    {
        List<PlanFragment> fragments = fragmentedPlan.getAllFragments();
        // register query only if it contains dynamic filters
        if (fragments.stream().allMatch(fragment -> getProducedDynamicFilters(fragment.getRoot()).isEmpty())) {
            return;
        }

        CheckpointRegions regions = CheckpointRegions.create(fragments);
        ImmutableList.Builder<DynamicFilterContext> contexts = ImmutableList.builder();
        ImmutableMap.Builder<DynamicFilterId, Integer> filterRegions = ImmutableMap.builder();
        for (Region region : regions.regions()) {
            List<PlanFragment> regionFragments = fragments.stream()
                    .filter(fragment -> region.fragments().contains(fragment.getId()))
                    .collect(toImmutableList());
            DynamicFilterContext context = createContext(session, queryPlan, statsAndCosts, regionFragments);
            // no checkpoint is between a dynamic filter and a scan that it filters
            verify(regions.regions().size() == 1 || context.getDynamicFilters().containsAll(context.getDynamicFiltersConsumedByOtherStages()),
                    "Region %s uses the dynamic filters of another region",
                    region.id());
            context.getDynamicFilters().forEach(filterId -> filterRegions.put(filterId, region.id()));
            contexts.add(context);
        }
        queries.putIfAbsent(session.getQueryId(), new QueryDynamicFilters(regions.fragmentRegions(), filterRegions.buildOrThrow(), contexts.build()));
    }

    private DynamicFilterContext createContext(Session session, PlanNode queryPlan, StatsAndCosts statsAndCosts, List<PlanFragment> fragments)
    {
        // the dynamic filters each fragment produces, for the fragments that produce any
        Map<PlanFragmentId, Set<DynamicFilterId>> fragmentDynamicFilters = fragments.stream()
                .map(fragment -> Map.entry(fragment.getId(), getProducedDynamicFilters(fragment.getRoot())))
                .filter(entry -> !entry.getValue().isEmpty())
                .collect(toImmutableMap(Map.Entry::getKey, Map.Entry::getValue));

        Set<DynamicFilterId> dynamicFilters = fragmentDynamicFilters.values().stream()
                .flatMap(Set::stream)
                .collect(toImmutableSet());
        Set<DynamicFilterId> replicatedDynamicFilters = fragments.stream()
                .flatMap(plan -> getReplicatedDynamicFilters(plan.getRoot()).stream())
                .collect(toImmutableSet());

        Set<DynamicFilterId> lazyDynamicFilters = fragments.stream()
                .flatMap(plan -> getLazyDynamicFilters(plan).stream())
                .collect(toImmutableSet());

        Set<DynamicFilterId> dynamicFiltersConsumedByOtherStages = fragments.stream()
                .flatMap(plan -> difference(getConsumedDynamicFilters(plan.getRoot()), fragmentDynamicFilters.getOrDefault(plan.getId(), ImmutableSet.of())).stream())
                .collect(toImmutableSet());

        Optional<AdaptiveWait> adaptiveWait = Optional.empty();
        if (isAdaptiveWait(session)) {
            Set<DynamicFilterId> singleTaskDynamicFilters = fragments.stream()
                    .filter(fragment -> fragment.getPartitioning().isSingleNode())
                    .flatMap(fragment -> fragmentDynamicFilters.getOrDefault(fragment.getId(), ImmutableSet.of()).stream())
                    .collect(toImmutableSet());
            adaptiveWait = Optional.of(new AdaptiveWait(
                    DynamicFilterWaitClassifier.classify(queryPlan, statsAndCosts, singleTaskDynamicFilters, getBenefitParameters(session)),
                    fragmentDynamicFilters,
                    getProducedDynamicFilterTypes(queryPlan)));
        }
        return createContext(
                session,
                dynamicFilters,
                lazyDynamicFilters,
                replicatedDynamicFilters,
                dynamicFiltersConsumedByOtherStages,
                adaptiveWait);
    }

    @VisibleForTesting
    public void registerQuery(
            QueryId queryId,
            Session session,
            Set<DynamicFilterId> dynamicFilters,
            Set<DynamicFilterId> lazyDynamicFilters,
            Set<DynamicFilterId> replicatedDynamicFilters)
    {
        registerQuery(queryId, session, dynamicFilters, lazyDynamicFilters, replicatedDynamicFilters, Classification.EMPTY);
    }

    @VisibleForTesting
    void registerQuery(
            QueryId queryId,
            Session session,
            Set<DynamicFilterId> dynamicFilters,
            Set<DynamicFilterId> lazyDynamicFilters,
            Set<DynamicFilterId> replicatedDynamicFilters,
            Classification classification)
    {
        Optional<AdaptiveWait> adaptiveWait = Optional.empty();
        if (isAdaptiveWait(session)) {
            adaptiveWait = Optional.of(new AdaptiveWait(classification, ImmutableMap.of(), ImmutableMap.of()));
        }
        DynamicFilterContext context = createContext(session, dynamicFilters, lazyDynamicFilters, replicatedDynamicFilters, ImmutableSet.of(), adaptiveWait);
        queries.putIfAbsent(queryId, new QueryDynamicFilters(ImmutableMap.of(), ImmutableMap.of(), ImmutableList.of(context)));
    }

    private DynamicFilterContext createContext(
            Session session,
            Set<DynamicFilterId> dynamicFilters,
            Set<DynamicFilterId> lazyDynamicFilters,
            Set<DynamicFilterId> replicatedDynamicFilters,
            Set<DynamicFilterId> dynamicFiltersConsumedByOtherStages,
            Optional<AdaptiveWait> adaptiveWait)
    {
        return new DynamicFilterContext(
                session,
                dynamicFilters,
                lazyDynamicFilters,
                replicatedDynamicFilters,
                dynamicFiltersConsumedByOtherStages,
                adaptiveWait,
                maxSizePerFilter,
                0);
    }

    private BenefitParameters getBenefitParameters(Session session)
    {
        return BenefitParameters.withDefaultThresholds(
                getDynamicFilteringGatedMinProbeWork(session).toBytes(),
                taskCountEstimator.estimateHashedTaskCount(session),
                getTaskConcurrency(session),
                maxDistinctValuesPerDriver,
                partitionedMaxDistinctValuesPerDriver,
                maxSizePerFilter.toBytes());
    }

    private static boolean isAdaptiveWait(Session session)
    {
        // with task retries, stages start once their inputs finish, so the fixed wait applies
        return getDynamicFilteringWaitPolicy(session) == ADAPTIVE && getRetryPolicy(session) != RetryPolicy.TASK;
    }

    /**
     * Let the filters of replicated joins in the given stage complete with the first task that collects them.
     * A join that is registered as partitioned can become replicated, but only before its stage has a task.
     * The other direction would lose rows, because a filter could complete with the build rows of one task.
     */
    public void registerReplicatedJoins(QueryId queryId, PlanFragment plan)
    {
        DynamicFilterContext context = findRegion(queryId, plan.getId());
        if (context == null) {
            // query has been removed or not registered (e.g. dynamic filtering is disabled)
            return;
        }
        getReplicatedDynamicFilters(plan.getRoot()).forEach(context::setReplicated);
    }

    public void registerQueryRetry(QueryId queryId, int attemptId)
    {
        registerRegionRetry(queryId, ROOT_REGION_ID, attemptId);
    }

    /**
     * Forgets the dynamic filters that one of the {@link CheckpointRegions} has collected, because it runs again.
     */
    public void registerRegionRetry(QueryId queryId, int regionId, int attemptId)
    {
        QueryDynamicFilters query = queries.get(queryId);
        if (query == null) {
            // dynamic filtering is not enabled
            return;
        }
        DynamicFilterContext context = query.region(regionId);
        checkState(
                attemptId == context.getAttemptId() + 1,
                "Query %s retry attempt %s was already registered",
                queryId,
                attemptId);
        query.replaceRegion(regionId, context.createContextForQueryRetry(attemptId));
    }

    public DynamicFiltersStats getDynamicFilteringStats(QueryId queryId)
    {
        QueryDynamicFilters query = queries.get(queryId);
        if (query == null) {
            // query has been removed or dynamic filtering is not enabled
            return DynamicFiltersStats.EMPTY;
        }

        int lazyFilters = 0;
        int replicatedFilters = 0;
        int totalDynamicFilters = 0;
        ImmutableList.Builder<DynamicFilterDomainStats> domainStats = ImmutableList.builder();
        for (DynamicFilterContext context : query.regions()) {
            lazyFilters += context.getLazyDynamicFilters().size();
            replicatedFilters += context.getReplicatedDynamicFilters().size();
            totalDynamicFilters += context.getTotalDynamicFilters();
            context.getDynamicFilterSummaries().forEach((dynamicFilterId, domain) -> domainStats.add(new DynamicFilterDomainStats(
                    dynamicFilterId,
                    // use small limit for readability
                    domain.toString(2),
                    context.getDynamicFilterCollectionDuration(dynamicFilterId))));
        }
        List<DynamicFilterDomainStats> dynamicFilterDomainStats = domainStats.build();
        return new DynamicFiltersStats(
                dynamicFilterDomainStats,
                lazyFilters,
                replicatedFilters,
                totalDynamicFilters,
                dynamicFilterDomainStats.size());
    }

    public void removeQuery(QueryId queryId)
    {
        queries.remove(queryId);
    }

    /**
     * Dynamic filters are collected in same stage as the join operator in pipelined execution. This can result in deadlock
     * for source stage joins and connectors that wait for dynamic filters before generating splits
     * (probe splits might be blocked on dynamic filters which require at least one probe task in order to be collected).
     * To overcome this issue an initial task is created for source stages running broadcast join operator.
     * This task allows for dynamic filters collection without any probe side splits being scheduled.
     */
    public boolean isCollectingTaskNeeded(QueryId queryId, PlanFragment plan)
    {
        DynamicFilterContext context = findRegion(queryId, plan.getId());
        if (context == null) {
            // query has been removed or not registered (e.g. dynamic filtering is disabled)
            return false;
        }

        // dynamic filters are collected by additional task only for non-fixed source stage
        return plan.getPartitioning().equals(SOURCE_DISTRIBUTION) && !getLazyDynamicFilters(plan).isEmpty();
    }

    public boolean isStageSchedulingNeededToCollectDynamicFilters(QueryId queryId, PlanFragment plan)
    {
        DynamicFilterContext context = findRegion(queryId, plan.getId());
        if (context == null) {
            // query has been removed or not registered (e.g. dynamic filtering is disabled)
            return false;
        }

        // A non-fixed source stage collects lazy dynamic filters with an extra task.
        // A fixed stage needs scheduling for lazy dynamic filters that another stage consumes.
        return !plan.getPartitioning().equals(SOURCE_DISTRIBUTION)
                && !intersection(getLazyDynamicFilters(plan), context.getDynamicFiltersConsumedByOtherStages()).isEmpty();
    }

    /**
     * Join build source tasks might become blocked waiting for join stage to collect build data.
     * In such case dynamic filters must be unblocked (and probe split generation resumed) for
     * source stage containing joins to allow build source tasks to flush data and complete.
     */
    public void unblockStageDynamicFilters(QueryId queryId, int attemptId, PlanFragment plan)
    {
        DynamicFilterContext context = findRegion(queryId, plan.getId());
        if (context == null || attemptId < context.getAttemptId()) {
            // query has been removed or not registered (e.g. dynamic filtering is disabled)
            // or a newer attempt has already been triggered
            return;
        }
        checkState(!context.isTaskRetriesEnabled(), "unblockStageDynamicFilters is not required for task retry mode");
        checkState(
                attemptId == context.getAttemptId(),
                "Query %s retry attempt %s has not been registered with dynamic filter service",
                queryId,
                attemptId);
        getSourceStageInnerLazyDynamicFilters(plan).forEach(filter -> {
            requireNonNull(context.getLazyDynamicFilters().get(filter), "Future not found").set(null);
            context.dynamicFilterUnblocked(filter);
        });
    }

    /**
     * Under the adaptive wait policy, resolves the dynamic filters produced by the stage that are not collected yet as
     * all, so that table scans stop waiting and workers get a final domain. The scheduler abandons the dynamic filters
     * of a stage that finished without tasks.
     */
    public void abandonStageDynamicFilters(QueryId queryId, int attemptId, PlanFragmentId fragmentId)
    {
        DynamicFilterContext context = findRegion(queryId, fragmentId);
        if (context == null || attemptId < context.getAttemptId() || context.getAdaptiveWait().isEmpty()) {
            // query has been removed or not registered (e.g. dynamic filtering is disabled),
            // a newer attempt has already been triggered, or the fixed wait policy applies
            return;
        }
        checkState(
                attemptId == context.getAttemptId(),
                "Query %s retry attempt %s has not been registered with dynamic filter service",
                queryId,
                attemptId);
        context.abandonDynamicFilters(fragmentId);
    }

    public DynamicFilter createDynamicFilter(
            QueryId queryId,
            PlanNodeId tableScanNodeId,
            List<DynamicFilters.Descriptor> dynamicFilterDescriptors,
            Map<Symbol, ColumnHandle> columnHandles)
    {
        requireNonNull(tableScanNodeId, "tableScanNodeId is null");
        Multimap<DynamicFilterId, DynamicFilters.Descriptor> symbolsMap = extractSourceSymbols(dynamicFilterDescriptors);
        Set<DynamicFilterId> dynamicFilters = ImmutableSet.copyOf(symbolsMap.keySet());
        DynamicFilterContext context = findRegion(queryId, dynamicFilters);
        if (context == null) {
            // query has been removed
            return EMPTY;
        }

        List<ListenableFuture<Void>> lazyDynamicFilterFutures = dynamicFilters.stream()
                .map(context.getLazyDynamicFilters()::get)
                .filter(Objects::nonNull)
                .collect(toImmutableList());
        AtomicReference<CurrentDynamicFilter> currentDynamicFilter = new AtomicReference<>(new CurrentDynamicFilter(0, TupleDomain.all()));

        Set<ColumnHandle> columnsCovered = symbolsMap.values().stream()
                .map(DynamicFilters.Descriptor::getInput)
                .map(Symbol::from)
                .map(probeSymbol -> requireNonNull(columnHandles.get(probeSymbol), () -> "Missing probe column for " + probeSymbol))
                .collect(toImmutableSet());

        DynamicFilter coordinatorDynamicFilter = new DynamicFilter()
        {
            @Override
            public Set<ColumnHandle> getColumnsCovered()
            {
                return columnsCovered;
            }

            @Override
            public CompletableFuture<?> isBlocked()
            {
                // wait for any of the requested dynamic filter domains to be completed
                List<ListenableFuture<Void>> undoneFutures = lazyDynamicFilterFutures.stream()
                        .filter(future -> !future.isDone())
                        .collect(toImmutableList());

                if (undoneFutures.isEmpty()) {
                    return NOT_BLOCKED;
                }

                return unmodifiableFuture(toCompletableFuture(whenAnyComplete(undoneFutures)));
            }

            @Override
            public boolean isComplete()
            {
                return dynamicFilters.stream()
                        .allMatch(filterId -> context.getDynamicFilterSummary(filterId).isPresent());
            }

            @Override
            public boolean isAwaitable()
            {
                return lazyDynamicFilterFutures.stream()
                        .anyMatch(future -> !future.isDone());
            }

            @Override
            public TupleDomain<ColumnHandle> getCurrentPredicate()
            {
                ImmutableMap.Builder<DynamicFilterId, Domain> completedFiltersBuilder = ImmutableMap.builder();
                for (DynamicFilterId filterId : dynamicFilters) {
                    Optional<Domain> summary = context.getDynamicFilterSummary(filterId);
                    summary.ifPresent(domain -> completedFiltersBuilder.put(filterId, domain));
                }
                Map<DynamicFilterId, Domain> completedDynamicFilters = completedFiltersBuilder.buildOrThrow();

                CurrentDynamicFilter currentFilter = currentDynamicFilter.get();
                if (currentFilter.getCompletedDynamicFiltersCount() >= completedDynamicFilters.size()) {
                    // return current dynamic filter as it's more complete
                    return currentFilter.getDynamicFilter();
                }

                TupleDomain<ColumnHandle> dynamicFilter = TupleDomain.intersect(
                        completedDynamicFilters.entrySet().stream()
                                .map(filter -> translateSummaryToTupleDomain(context.getSession(), metadata, functionManager, typeManager, symbolsMap.get(filter.getKey()), filter.getValue(), columnHandles))
                                .collect(toImmutableList()));

                // It could happen that two threads update currentDynamicFilter concurrently.
                // In such case, currentDynamicFilter might be set to dynamic filter with less domains.
                // However, this isn't an issue since in the next getCurrentPredicate() call currentDynamicFilter
                // will be updated again with most accurate dynamic filter.
                currentDynamicFilter.set(new CurrentDynamicFilter(completedDynamicFilters.size(), dynamicFilter));
                return dynamicFilter;
            }
        };

        Optional<AdaptiveWait> adaptiveWait = context.getAdaptiveWait();
        if (adaptiveWait.isEmpty()) {
            return coordinatorDynamicFilter;
        }
        Classification classification = adaptiveWait.orElseThrow().classification();
        List<LazyDynamicFilter> lazyDynamicFilters = dynamicFilters.stream()
                .filter(context.getLazyDynamicFilters()::containsKey)
                .map(filterId -> {
                    DynamicFilterWaitTier tier = classification.tier(tableScanNodeId, filterId);
                    ListenableFuture<Resolution> resolved = nonCancellationPropagating(context.getResolvedFuture(filterId));
                    return classification.conditionalPath(tableScanNodeId, filterId)
                            .map(path -> new LazyDynamicFilter(filterId, tier, resolved, nonCancellationPropagating(context.getDecidedTier(path))))
                            .orElseGet(() -> new LazyDynamicFilter(filterId, tier, resolved));
                })
                .collect(toImmutableList());
        if (lazyDynamicFilters.isEmpty()) {
            return coordinatorDynamicFilter;
        }
        Session session = context.getSession();
        return new AdaptiveDynamicFilter(coordinatorDynamicFilter, lazyDynamicFilters, getDynamicFilteringMaxWait(session), getDynamicFilteringBlockingMaxWait(session));
    }

    public void registerDynamicFilterConsumer(QueryId queryId, int attemptId, Set<DynamicFilterId> dynamicFilterIds, Consumer<Map<DynamicFilterId, Domain>> consumer)
    {
        if (dynamicFilterIds.isEmpty()) {
            // without a filter the region is not known, and the root region may be at another attempt
            return;
        }
        DynamicFilterContext context = findRegion(queryId, dynamicFilterIds);
        if (context == null || attemptId < context.getAttemptId()) {
            // query has been removed or not registered (e.g. dynamic filtering is disabled)
            // or a newer attempt has already been triggered
            return;
        }
        checkState(
                context.isTaskRetriesEnabled() || attemptId == context.getAttemptId(),
                "Query %s retry attempt %s has not been registered with dynamic filter service",
                queryId,
                attemptId);
        context.addDynamicFilterConsumer(dynamicFilterIds, consumer);
    }

    public void addTaskDynamicFilters(TaskId taskId, Map<DynamicFilterId, Domain> newDynamicFilters)
    {
        DynamicFilterContext context = findRegion(taskId.stageId());
        int taskAttemptId = taskId.attemptId();
        if (context == null || taskAttemptId < context.getAttemptId()) {
            // query has been removed or dynamic filters are from a previous query attempt
            return;
        }
        checkState(
                context.isTaskRetriesEnabled() || taskAttemptId == context.getAttemptId(),
                "Query %s retry attempt %s has not been registered with dynamic filter service",
                taskId.queryId(),
                taskAttemptId);
        context.addTaskDynamicFilters(taskId, newDynamicFilters);
    }

    public void stageCannotScheduleMoreTasks(StageId stageId, int attemptId, int numberOfTasks)
    {
        DynamicFilterContext context = findRegion(stageId);
        if (context == null || attemptId < context.getAttemptId()) {
            // query has been removed or not registered (e.g. dynamic filtering is disabled)
            // or a newer attempt has already been triggered
            return;
        }
        checkState(
                attemptId == context.getAttemptId(),
                "Stage %s retry attempt %s has not been registered with dynamic filter service",
                stageId,
                attemptId);
        context.stageCannotScheduleMoreTasks(stageId, numberOfTasks);
    }

    public static Set<DynamicFilterId> getOutboundDynamicFilters(PlanFragment plan)
    {
        // dynamic filters which are consumed by the given stage but produced by a different stage
        return ImmutableSet.copyOf(difference(
                getConsumedDynamicFilters(plan.getRoot()),
                getProducedDynamicFilters(plan.getRoot())));
    }

    @VisibleForTesting
    Optional<Domain> getSummary(QueryId queryId, DynamicFilterId filterId)
    {
        return findRegion(queryId, ImmutableSet.of(filterId)).getDynamicFilterSummary(filterId);
    }

    @Nullable
    private DynamicFilterContext findRegion(StageId stageId)
    {
        return findRegion(stageId.queryId(), new PlanFragmentId(String.valueOf(stageId.id())));
    }

    /**
     * Returns the region of a fragment, or null if the query has been removed or has no dynamic filters.
     */
    @Nullable
    private DynamicFilterContext findRegion(QueryId queryId, PlanFragmentId fragmentId)
    {
        QueryDynamicFilters query = queries.get(queryId);
        return query == null ? null : query.region(query.fragmentRegions().getOrDefault(fragmentId, ROOT_REGION_ID));
    }

    /**
     * Returns the region of dynamic filters that are used together, or null if the query has been removed or has no dynamic filters.
     */
    @Nullable
    private DynamicFilterContext findRegion(QueryId queryId, Set<DynamicFilterId> dynamicFilterIds)
    {
        QueryDynamicFilters query = queries.get(queryId);
        if (query == null) {
            return null;
        }
        Set<Integer> regionIds = dynamicFilterIds.stream()
                .map(filterId -> query.filterRegions().getOrDefault(filterId, ROOT_REGION_ID))
                .collect(toImmutableSet());
        verify(regionIds.size() <= 1, "Dynamic filters %s are in different regions", dynamicFilterIds);
        return query.region(getOnlyElement(regionIds, ROOT_REGION_ID));
    }

    @VisibleForTesting
    static Set<DynamicFilterId> getLazyDynamicFilters(PlanFragment plan)
    {
        // To prevent deadlock dynamic filter can be lazy only when:
        // 1. it's consumed by different stage from where it's produced
        // 2. or it's produced by replicated join in non-fixed source stage. Such stage creates
        //    an extra task that collects the dynamic filter.
        // 3. or it's produced in fixed stage. Such stage creates all its tasks first and
        //    schedules build side splits before probe side splits.
        if (!plan.getPartitioning().equals(SOURCE_DISTRIBUTION)) {
            return getProducedDynamicFilters(plan.getRoot());
        }
        Set<DynamicFilterId> interStageDynamicFilters = difference(getProducedDynamicFilters(plan.getRoot()), getConsumedDynamicFilters(plan.getRoot()));
        return ImmutableSet.copyOf(union(interStageDynamicFilters, getSourceStageInnerLazyDynamicFilters(plan)));
    }

    @VisibleForTesting
    static Set<DynamicFilterId> getSourceStageInnerLazyDynamicFilters(PlanFragment plan)
    {
        if (!plan.getPartitioning().equals(SOURCE_DISTRIBUTION)) {
            // Only non-fixed source stages create an extra dynamic filtering collecting task.
            return ImmutableSet.of();
        }

        PlanNode planNode = plan.getRoot();
        Set<DynamicFilterId> innerStageDynamicFilters = intersection(getProducedDynamicFilters(planNode), getConsumedDynamicFilters(planNode));
        Set<DynamicFilterId> replicatedDynamicFilters = getReplicatedDynamicFilters(planNode);
        return ImmutableSet.copyOf(intersection(innerStageDynamicFilters, replicatedDynamicFilters));
    }

    private static Set<DynamicFilterId> getReplicatedDynamicFilters(PlanNode planNode)
    {
        return PlanNodeSearcher.searchFrom(planNode)
                .whereIsInstanceOfAny(JoinNode.class, SemiJoinNode.class)
                .findAll().stream()
                .filter(JoinUtils::isBuildSideReplicated)
                .flatMap(node -> getDynamicFilterSymbolsProducedInPlanNode(node).keySet().stream())
                .collect(toImmutableSet());
    }

    public static Set<DynamicFilterId> getProducedDynamicFilters(PlanNode planNode)
    {
        return PlanNodeSearcher.searchFrom(planNode)
                .whereIsInstanceOfAny(JoinNode.class, SemiJoinNode.class, DynamicFilterSourceNode.class)
                .findAll().stream()
                .flatMap(node -> getDynamicFilterSymbolsProducedInPlanNode(node).keySet().stream())
                .collect(toImmutableSet());
    }

    private static Map<DynamicFilterId, Type> getProducedDynamicFilterTypes(PlanNode planNode)
    {
        ImmutableMap.Builder<DynamicFilterId, Type> types = ImmutableMap.builder();
        PlanNodeSearcher.searchFrom(planNode)
                .whereIsInstanceOfAny(JoinNode.class, SemiJoinNode.class, DynamicFilterSourceNode.class)
                .findAll()
                .forEach(node -> getDynamicFilterSymbolsProducedInPlanNode(node).forEach((filterId, symbol) -> types.put(filterId, symbol.type())));
        return types.buildKeepingLast();
    }

    /**
     * The dynamic filters the node produces, with the symbol each collects its values from: the build symbol of a
     * join or semi join. Empty for a node that produces none.
     */
    static Map<DynamicFilterId, Symbol> getDynamicFilterSymbolsProducedInPlanNode(PlanNode planNode)
    {
        return switch (planNode) {
            case JoinNode joinNode -> joinNode.getDynamicFilters();
            case SemiJoinNode semiJoinNode -> semiJoinNode.getDynamicFilterId()
                    .map(filterId -> ImmutableMap.of(filterId, semiJoinNode.getFilteringSourceJoinSymbol()))
                    .orElse(ImmutableMap.of());
            case DynamicFilterSourceNode dynamicFilterSourceNode -> dynamicFilterSourceNode.getDynamicFilters();
            default -> ImmutableMap.of();
        };
    }

    private static Set<DynamicFilterId> getConsumedDynamicFilters(PlanNode planNode)
    {
        return extractExpressions(planNode).stream()
                .flatMap(expression -> extractDynamicFilters(expression).dynamicConjuncts().stream())
                .map(DynamicFilters.Descriptor::getId)
                .collect(toImmutableSet());
    }

    public static class DynamicFiltersStats
    {
        public static final DynamicFiltersStats EMPTY = new DynamicFiltersStats(ImmutableList.of(), 0, 0, 0, 0);

        private final List<DynamicFilterDomainStats> dynamicFilterDomainStats;
        private final int lazyDynamicFilters;
        private final int replicatedDynamicFilters;
        private final int totalDynamicFilters;
        private final int dynamicFiltersCompleted;

        @JsonCreator
        public DynamicFiltersStats(
                @JsonProperty("dynamicFilterDomainStats") List<DynamicFilterDomainStats> dynamicFilterDomainStats,
                @JsonProperty("lazyDynamicFilters") int lazyDynamicFilters,
                @JsonProperty("replicatedDynamicFilters") int replicatedDynamicFilters,
                @JsonProperty("totalDynamicFilters") int totalDynamicFilters,
                @JsonProperty("dynamicFiltersCompleted") int dynamicFiltersCompleted)
        {
            this.dynamicFilterDomainStats = requireNonNull(dynamicFilterDomainStats, "dynamicFilterDomainStats is null");
            this.lazyDynamicFilters = lazyDynamicFilters;
            this.replicatedDynamicFilters = replicatedDynamicFilters;
            this.totalDynamicFilters = totalDynamicFilters;
            this.dynamicFiltersCompleted = dynamicFiltersCompleted;
        }

        @JsonProperty
        public List<DynamicFilterDomainStats> getDynamicFilterDomainStats()
        {
            return dynamicFilterDomainStats;
        }

        @JsonProperty
        public int getLazyDynamicFilters()
        {
            return lazyDynamicFilters;
        }

        @JsonProperty
        public int getReplicatedDynamicFilters()
        {
            return replicatedDynamicFilters;
        }

        @JsonProperty
        public int getTotalDynamicFilters()
        {
            return totalDynamicFilters;
        }

        @JsonProperty
        public int getDynamicFiltersCompleted()
        {
            return dynamicFiltersCompleted;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            DynamicFiltersStats that = (DynamicFiltersStats) o;
            return lazyDynamicFilters == that.lazyDynamicFilters &&
                    replicatedDynamicFilters == that.replicatedDynamicFilters &&
                    totalDynamicFilters == that.totalDynamicFilters &&
                    dynamicFiltersCompleted == that.dynamicFiltersCompleted &&
                    Objects.equals(dynamicFilterDomainStats, that.dynamicFilterDomainStats);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(dynamicFilterDomainStats, lazyDynamicFilters, replicatedDynamicFilters, totalDynamicFilters, dynamicFiltersCompleted);
        }
    }

    public static class DynamicFilterDomainStats
    {
        private final DynamicFilterId dynamicFilterId;
        private final String simplifiedDomain;
        private final Optional<Duration> collectionDuration;

        @VisibleForTesting
        DynamicFilterDomainStats(DynamicFilterId dynamicFilterId, String simplifiedDomain)
        {
            this(dynamicFilterId, simplifiedDomain, Optional.empty());
        }

        @JsonCreator
        public DynamicFilterDomainStats(
                @JsonProperty("dynamicFilterId") DynamicFilterId dynamicFilterId,
                @JsonProperty("simplifiedDomain") String simplifiedDomain,
                @JsonProperty("collectionDuration") Optional<Duration> collectionDuration)
        {
            this.dynamicFilterId = requireNonNull(dynamicFilterId, "dynamicFilterId is null");
            this.simplifiedDomain = requireNonNull(simplifiedDomain, "simplifiedDomain is null");
            this.collectionDuration = requireNonNull(collectionDuration, "collectionDuration is null");
        }

        @JsonProperty
        public DynamicFilterId getDynamicFilterId()
        {
            return dynamicFilterId;
        }

        @JsonProperty
        public String getSimplifiedDomain()
        {
            return simplifiedDomain;
        }

        @JsonProperty
        public Optional<Duration> getCollectionDuration()
        {
            return collectionDuration;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            DynamicFilterDomainStats stats = (DynamicFilterDomainStats) o;
            return Objects.equals(dynamicFilterId, stats.dynamicFilterId) &&
                    Objects.equals(simplifiedDomain, stats.simplifiedDomain);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(dynamicFilterId, simplifiedDomain);
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("dynamicFilterId", dynamicFilterId)
                    .add("simplifiedDomain", simplifiedDomain)
                    .add("collectionDuration", collectionDuration)
                    .toString();
        }
    }

    private static class DynamicFilterCollectionContext
    {
        private volatile boolean replicated;
        private final long domainSizeLimitInBytes;
        @GuardedBy("collectedTasks")
        private final RoaringBitmap collectedTasks = new RoaringBitmap();
        private final Queue<Domain> summaryDomains = new ConcurrentLinkedQueue<>();
        private final AtomicLong summaryDomainsRetainedSizeInBytes = new AtomicLong();

        @GuardedBy("this")
        private volatile Integer expectedTaskCount;
        @GuardedBy("this")
        private int collectedTaskCount;

        private final long start = System.nanoTime();
        private final AtomicReference<Duration> collectionDuration = new AtomicReference<>();
        // modifications @GuardedBy("this")
        private volatile boolean collected;
        private final SettableFuture<Domain> collectedDomainsFuture = SettableFuture.create();
        private final SettableFuture<Resolution> resolvedFuture = SettableFuture.create();

        private DynamicFilterCollectionContext(boolean replicated, long domainSizeLimitInBytes)
        {
            this.replicated = replicated;
            this.domainSizeLimitInBytes = domainSizeLimitInBytes;
        }

        public synchronized void setReplicated()
        {
            checkState(replicated || (collectedTaskCount == 0 && !collected), "Dynamic filter is already collected from a partitioned join");
            replicated = true;
        }

        public void collect(TaskId taskId, Domain domain)
        {
            if (collected) {
                return;
            }

            if (replicated) {
                collectReplicated(domain);
            }
            else {
                collectPartitioned(taskId, domain);
            }
        }

        private void collectReplicated(Domain domain)
        {
            if (domain.getRetainedSizeInBytes() > domainSizeLimitInBytes) {
                domain = domain.simplify(1);
            }
            if (domain.getRetainedSizeInBytes() > domainSizeLimitInBytes) {
                domain = Domain.all(domain.getType());
            }
            Domain result;
            synchronized (this) {
                if (collected) {
                    return;
                }
                collectedTaskCount++;
                collected = true;
                result = domain;
            }
            completeCollection(result);
        }

        private void collectPartitioned(TaskId taskId, Domain domain)
        {
            synchronized (collectedTasks) {
                if (!collectedTasks.checkedAdd(taskId.partitionId())) {
                    return;
                }
            }

            summaryDomainsRetainedSizeInBytes.addAndGet(domain.getRetainedSizeInBytes());
            summaryDomains.add(domain);
            unionSummaryDomainsIfNecessary(false);

            Domain result;
            synchronized (this) {
                if (collected) {
                    clearSummaryDomains();
                    return;
                }
                collectedTaskCount++;
                boolean allPartitionsCollected = expectedTaskCount != null && expectedTaskCount == collectedTaskCount;
                if (allPartitionsCollected) {
                    // run final compaction as previous concurrent compactions may have left more than a single domain
                    unionSummaryDomainsIfNecessary(true);
                }

                boolean sizeLimitExceeded = false;
                Domain allDomain = null;
                Domain summary = summaryDomains.poll();
                // summary can be null as another concurrent summary compaction may be running
                if (summary != null) {
                    long summarySize = summary.getRetainedSizeInBytes();
                    if (summarySize > domainSizeLimitInBytes) {
                        sizeLimitExceeded = true;
                        allDomain = Domain.all(summary.getType());
                        summaryDomainsRetainedSizeInBytes.addAndGet(-summarySize);
                    }
                    else {
                        summaryDomains.add(summary);
                    }
                }

                boolean collectionFinished = sizeLimitExceeded || domain.isAll() || allPartitionsCollected;
                if (!collectionFinished) {
                    return;
                }
                collected = true;
                if (sizeLimitExceeded) {
                    result = allDomain;
                }
                else if (domain.isAll()) {
                    clearSummaryDomains();
                    result = domain;
                }
                else {
                    verify(allPartitionsCollected, "allPartitionsCollected is expected to be true");
                    int summaryDomainsCount = summaryDomains.size();
                    verify(summaryDomainsCount == 1, "summaryDomainsCount is expected to be equal to 1, got: %s", summaryDomainsCount);
                    result = summaryDomains.poll();
                    verify(result != null);
                    long currentSize = summaryDomainsRetainedSizeInBytes.addAndGet(-result.getRetainedSizeInBytes());
                    verify(currentSize == 0, "currentSize is expected to be zero: %s", currentSize);
                }
            }

            completeCollection(result);
        }

        private void unionSummaryDomainsIfNecessary(boolean force)
        {
            if (summaryDomainsRetainedSizeInBytes.get() < domainSizeLimitInBytes && !force) {
                return;
            }

            List<Domain> domains = new ArrayList<>();
            long domainsRetainedSizeInBytes = 0;
            while (true) {
                Domain domain = summaryDomains.poll();
                if (domain == null) {
                    break;
                }
                domains.add(domain);
                domainsRetainedSizeInBytes += domain.getRetainedSizeInBytes();
            }

            if (domains.isEmpty()) {
                return;
            }

            Domain union = union(domains);
            // Avoid large unions with domains that exceed size limit
            if ((summaryDomainsRetainedSizeInBytes.get() - domainsRetainedSizeInBytes + union.getRetainedSizeInBytes()) > domainSizeLimitInBytes) {
                union = union.simplify(1);
            }
            summaryDomainsRetainedSizeInBytes.addAndGet(union.getRetainedSizeInBytes() - domainsRetainedSizeInBytes);
            long currentSize = summaryDomainsRetainedSizeInBytes.get();
            verify(currentSize >= 0, "currentSize is expected to be greater than or equal to zero: %s", currentSize);
            summaryDomains.add(union);
        }

        private void clearSummaryDomains()
        {
            long domainsRetainedSizeInBytes = 0;
            while (true) {
                Domain domain = summaryDomains.poll();
                if (domain == null) {
                    break;
                }
                domainsRetainedSizeInBytes += domain.getRetainedSizeInBytes();
            }
            summaryDomainsRetainedSizeInBytes.addAndGet(-domainsRetainedSizeInBytes);
            long currentSize = summaryDomainsRetainedSizeInBytes.get();
            verify(currentSize >= 0, "currentSize is expected to be greater than or equal to zero: %s", currentSize);
        }

        public void setExpectedTaskCount(int count)
        {
            if (collected || expectedTaskCount != null) {
                return;
            }
            checkArgument(count > 0, "count is expected to be greater than zero: %s", count);

            Domain result;
            synchronized (this) {
                if (collected || expectedTaskCount != null) {
                    return;
                }
                expectedTaskCount = count;
                verify(collectedTaskCount <= expectedTaskCount,
                        "collectedTaskCount is expected to be less than or equal to %s, got: %s",
                        expectedTaskCount,
                        collectedTaskCount);
                if (collectedTaskCount != expectedTaskCount) {
                    return;
                }
                collected = true;
                // run union one more time
                unionSummaryDomainsIfNecessary(true);

                verify(summaryDomains.size() == 1);
                result = summaryDomains.poll();
                verify(result != null);
                long currentSize = summaryDomainsRetainedSizeInBytes.addAndGet(-result.getRetainedSizeInBytes());
                verify(currentSize == 0, "currentSize is expected to be zero: %s", currentSize);
            }

            completeCollection(result);
        }

        /**
         * Completes the collection with all, as if a task had reported all, unless the collection already completed.
         */
        public void abandon(Type type)
        {
            if (collected) {
                return;
            }
            synchronized (this) {
                if (collected) {
                    return;
                }
                collected = true;
                clearSummaryDomains();
            }
            completeCollection(Domain.all(type), Resolution.ABANDONED);
        }

        public void unblocked()
        {
            resolvedFuture.set(Resolution.UNBLOCKED);
        }

        private void completeCollection(Domain result)
        {
            completeCollection(result, Resolution.COLLECTED);
        }

        private void completeCollection(Domain result, Resolution resolution)
        {
            // only the completion that sets collected gets here, so it owns both the duration and the domain
            collectionDuration.compareAndSet(null, Duration.succinctNanos(System.nanoTime() - start));
            collectedDomainsFuture.set(collapseConsecutiveValues(result));
            // Consumers, such as the remote tasks that send the domain to workers, run within the set above.
            // Resolving afterward lets a table scan waiting on this filter enumerate splits only once workers can get the domain first.
            resolvedFuture.set(resolution);
        }

        public ListenableFuture<Domain> getCollectedDomainFuture()
        {
            return collectedDomainsFuture;
        }

        public ListenableFuture<Resolution> getResolvedFuture()
        {
            return resolvedFuture;
        }

        public Optional<Duration> getCollectionDuration()
        {
            return Optional.ofNullable(collectionDuration.get());
        }
    }

    /**
     * The dynamic filters of a query. Each of the {@link CheckpointRegions} can run again on its own, so each has its own context.
     *
     * @param fragmentRegions the region of each fragment, where a missing one is in the root region, like all fragments of a plan
     *         without checkpoints
     * @param filterRegions the same for each dynamic filter
     */
    private record QueryDynamicFilters(
            Map<PlanFragmentId, Integer> fragmentRegions,
            Map<DynamicFilterId, Integer> filterRegions,
            List<DynamicFilterContext> regions)
    {
        private QueryDynamicFilters
        {
            fragmentRegions = ImmutableMap.copyOf(fragmentRegions);
            filterRegions = ImmutableMap.copyOf(filterRegions);
            regions = new CopyOnWriteArrayList<>(regions);
        }

        DynamicFilterContext region(int regionId)
        {
            return regions.get(regionId);
        }

        void replaceRegion(int regionId, DynamicFilterContext context)
        {
            regions.set(regionId, context);
        }
    }

    private static class DynamicFilterContext
    {
        private final Session session;
        private final Set<DynamicFilterId> dynamicFilters;
        private final Set<DynamicFilterId> replicatedDynamicFilters;
        private final Set<DynamicFilterId> dynamicFiltersConsumedByOtherStages;
        private final Optional<AdaptiveWait> adaptiveWait;
        private final DataSize dynamicFilterSizeLimit;
        private final Map<DynamicFilterId, SettableFuture<Void>> lazyDynamicFilters;
        private final Map<DynamicFilterId, DynamicFilterCollectionContext> dynamicFilterCollectionContexts;
        private final Map<ScanProducer, ListenableFuture<DynamicFilterWaitTier>> decidedTiers;

        private final Map<StageId, Set<DynamicFilterId>> stageDynamicFilters = new ConcurrentHashMap<>();
        private final Map<StageId, Integer> stageNumberOfTasks = new ConcurrentHashMap<>();

        private final int attemptId;

        private DynamicFilterContext(
                Session session,
                Set<DynamicFilterId> dynamicFilters,
                Set<DynamicFilterId> lazyDynamicFilters,
                Set<DynamicFilterId> replicatedDynamicFilters,
                Set<DynamicFilterId> dynamicFiltersConsumedByOtherStages,
                Optional<AdaptiveWait> adaptiveWait,
                DataSize dynamicFilterSizeLimit,
                int attemptId)
        {
            this.session = requireNonNull(session, "session is null");
            this.dynamicFilters = requireNonNull(dynamicFilters, "dynamicFilters is null");
            requireNonNull(lazyDynamicFilters, "lazyDynamicFilters is null");
            this.lazyDynamicFilters = lazyDynamicFilters.stream()
                    .collect(toImmutableMap(identity(), _ -> SettableFuture.create()));
            this.replicatedDynamicFilters = ConcurrentHashMap.newKeySet();
            this.replicatedDynamicFilters.addAll(requireNonNull(replicatedDynamicFilters, "replicatedDynamicFilters is null"));
            this.dynamicFiltersConsumedByOtherStages = requireNonNull(dynamicFiltersConsumedByOtherStages, "dynamicFiltersConsumedByOtherStages is null");
            this.adaptiveWait = requireNonNull(adaptiveWait, "adaptiveWait is null");
            this.dynamicFilterSizeLimit = requireNonNull(dynamicFilterSizeLimit, "dynamicFilterSizeLimit is null");
            ImmutableMap.Builder<DynamicFilterId, DynamicFilterCollectionContext> collectionContexts = ImmutableMap.builder();
            for (DynamicFilterId dynamicFilterId : dynamicFilters) {
                DynamicFilterCollectionContext collectionContext = new DynamicFilterCollectionContext(replicatedDynamicFilters.contains(dynamicFilterId), dynamicFilterSizeLimit.toBytes());
                collectionContexts.put(dynamicFilterId, collectionContext);
                SettableFuture<Void> lazyDynamicFilterFuture = this.lazyDynamicFilters.get(dynamicFilterId);
                if (lazyDynamicFilterFuture != null) {
                    collectionContext.getCollectedDomainFuture().addListener(() -> lazyDynamicFilterFuture.set(null), directExecutor());
                }
            }
            dynamicFilterCollectionContexts = collectionContexts.buildOrThrow();
            this.decidedTiers = adaptiveWait
                    .map(wait -> decidedTiers(session.getQueryId(), wait.classification(), dynamicFilterCollectionContexts))
                    .orElse(ImmutableMap.of());
            this.attemptId = attemptId;
        }

        /**
         * The tier of the dynamic filters of each {@link DynamicFilterWaitTier#CONDITIONAL} path, decided once every gate
         * of the path resolved, so after the collected domain of each gate reached its consumers. A gate that several
         * paths share counts its distinct values once.
         */
        private static Map<ScanProducer, ListenableFuture<DynamicFilterWaitTier>> decidedTiers(
                QueryId queryId,
                Classification classification,
                Map<DynamicFilterId, DynamicFilterCollectionContext> collectionContexts)
        {
            Map<DynamicFilterId, ListenableFuture<Double>> gateDistinctValues = new HashMap<>();
            ImmutableMap.Builder<ScanProducer, ListenableFuture<DynamicFilterWaitTier>> decidedTiers = ImmutableMap.builder();
            classification.conditionalBenefits().forEach((path, benefit) -> {
                Map<DynamicFilterId, ListenableFuture<Double>> gates = benefit.gates().keySet().stream()
                        .collect(toImmutableMap(identity(), gate -> gateDistinctValues.computeIfAbsent(gate, _ -> collectedDistinctValues(collectionContexts.get(gate)))));
                // the gates are shared, so a decision that is canceled must not cancel them
                ListenableFuture<DynamicFilterWaitTier> decidedTier = whenAllSucceed(gates.values().stream().map(Futures::nonCancellationPropagating).collect(toImmutableList()))
                        .call(() -> decide(queryId, benefit, gates.entrySet().stream()
                                .collect(toImmutableMap(Map.Entry::getKey, entry -> getFutureValue(entry.getValue())))), directExecutor());
                decidedTiers.put(path, decidedTier);
            });
            return decidedTiers.buildOrThrow();
        }

        /**
         * The distinct values the gate collected, once it resolved, or NaN when unknown, as for a gate that was unblocked
         * or abandoned, which says nothing about how much of the build it keeps.
         */
        private static ListenableFuture<Double> collectedDistinctValues(@Nullable DynamicFilterCollectionContext gate)
        {
            if (gate == null) {
                // The classification covers the plan before fragments were shared. The filters of removed copies, and
                // filters that lost their last reader, are not collected. A gate that is missing reduces nothing.
                return immediateFuture(Double.NaN);
            }
            // the gate resolves only after its collected domain reached its consumers
            return transform(
                    nonCancellationPropagating(gate.getResolvedFuture()),
                    resolution -> resolution == Resolution.COLLECTED ? distinctValues(getFutureValue(gate.getCollectedDomainFuture())) : Double.NaN,
                    directExecutor());
        }

        private static DynamicFilterWaitTier decide(QueryId queryId, ConditionalBenefit benefit, Map<DynamicFilterId, Double> gateDistinctValues)
        {
            DynamicFilterWaitTier tier = benefit.decide(gateDistinctValues);
            if (log.isDebugEnabled()) {
                double gatedFraction = benefit.gatedFraction(gateDistinctValues);
                Benefit gatedBenefit = benefit.gatedBenefit(gatedFraction);
                log.debug(
                        "Query %s decided %s for the dynamic filters of table scan %s from producer %s: the gates collected %s distinct values and keep an estimated %s of the build, whose filters are estimated to collect %s distinct values and keep %s of the probe rows",
                        queryId,
                        tier,
                        benefit.scan(),
                        benefit.producer(),
                        gateDistinctValues,
                        gatedFraction,
                        gatedBenefit.filters().stream()
                                .collect(toImmutableMap(FilterEstimate::id, FilterEstimate::buildDistinctValues)),
                        gatedBenefit.kept(benefit.otherKept()));
            }
            return tier;
        }

        DynamicFilterContext createContextForQueryRetry(int attemptId)
        {
            return new DynamicFilterContext(
                    session,
                    dynamicFilters,
                    lazyDynamicFilters.keySet(),
                    replicatedDynamicFilters,
                    dynamicFiltersConsumedByOtherStages,
                    adaptiveWait,
                    dynamicFilterSizeLimit,
                    attemptId);
        }

        void addDynamicFilterConsumer(Set<DynamicFilterId> dynamicFilterIds, Consumer<Map<DynamicFilterId, Domain>> consumer)
        {
            for (DynamicFilterId dynamicFilterId : dynamicFilterIds) {
                DynamicFilterCollectionContext collectionContext = dynamicFilterCollectionContexts.get(dynamicFilterId);
                verify(collectionContext != null, "collectionContext is missing for %s", dynamicFilterId);
                addSuccessCallback(collectionContext.getCollectedDomainFuture(), domain -> consumer.accept(ImmutableMap.of(dynamicFilterId, domain)));
            }
        }

        public Session getSession()
        {
            return session;
        }

        private Set<DynamicFilterId> getDynamicFilters()
        {
            return dynamicFilters;
        }

        private int getTotalDynamicFilters()
        {
            return dynamicFilters.size();
        }

        private void addTaskDynamicFilters(TaskId taskId, Map<DynamicFilterId, Domain> newDynamicFilters)
        {
            newDynamicFilters.forEach((dynamicFilterId, domain) -> {
                DynamicFilterCollectionContext collectionContext = dynamicFilterCollectionContexts.get(dynamicFilterId);
                verify(collectionContext != null, "collectionContext is missing for %s", dynamicFilterId);
                collectionContext.collect(taskId, domain);
            });

            if (stageDynamicFilters.computeIfAbsent(taskId.stageId(), _ -> ConcurrentHashMap.newKeySet()).addAll(newDynamicFilters.keySet())) {
                updateExpectedTaskCount();
            }
        }

        private void stageCannotScheduleMoreTasks(StageId stageId, int numberOfTasks)
        {
            if (stageNumberOfTasks.put(stageId, numberOfTasks) == null) {
                updateExpectedTaskCount();
            }
        }

        private void updateExpectedTaskCount()
        {
            stageNumberOfTasks.forEach((stage, taskCount) -> {
                Set<DynamicFilterId> filtersIds = stageDynamicFilters.get(stage);
                if (filtersIds != null) {
                    for (DynamicFilterId filterId : filtersIds) {
                        DynamicFilterCollectionContext collectionContext = dynamicFilterCollectionContexts.get(filterId);
                        verify(collectionContext != null, "collectionContext is missing for %s", filterId);
                        collectionContext.setExpectedTaskCount(taskCount);
                    }
                }
            });
        }

        private Map<DynamicFilterId, Domain> getDynamicFilterSummaries()
        {
            return dynamicFilterCollectionContexts.entrySet().stream()
                    .filter(entry -> entry.getValue().getCollectedDomainFuture().isDone())
                    .collect(toImmutableMap(Map.Entry::getKey, entry -> getFutureValue(entry.getValue().getCollectedDomainFuture())));
        }

        private Optional<Domain> getDynamicFilterSummary(DynamicFilterId filterId)
        {
            DynamicFilterCollectionContext context = dynamicFilterCollectionContexts.get(filterId);
            if (context == null || !context.getCollectedDomainFuture().isDone()) {
                return Optional.empty();
            }
            return Optional.of(getFutureValue(context.getCollectedDomainFuture()));
        }

        private Map<DynamicFilterId, SettableFuture<Void>> getLazyDynamicFilters()
        {
            return lazyDynamicFilters;
        }

        private Optional<AdaptiveWait> getAdaptiveWait()
        {
            return adaptiveWait;
        }

        private ListenableFuture<Resolution> getResolvedFuture(DynamicFilterId dynamicFilterId)
        {
            DynamicFilterCollectionContext collectionContext = dynamicFilterCollectionContexts.get(dynamicFilterId);
            verify(collectionContext != null, "collectionContext is missing for %s", dynamicFilterId);
            return collectionContext.getResolvedFuture();
        }

        private ListenableFuture<DynamicFilterWaitTier> getDecidedTier(ScanProducer path)
        {
            ListenableFuture<DynamicFilterWaitTier> decidedTier = decidedTiers.get(path);
            verify(decidedTier != null, "decided tier is missing for table scan %s and producer %s", path.scan(), path.producer());
            return decidedTier;
        }

        private void dynamicFilterUnblocked(DynamicFilterId dynamicFilterId)
        {
            DynamicFilterCollectionContext collectionContext = dynamicFilterCollectionContexts.get(dynamicFilterId);
            verify(collectionContext != null, "collectionContext is missing for %s", dynamicFilterId);
            collectionContext.unblocked();
        }

        private void abandonDynamicFilters(PlanFragmentId fragmentId)
        {
            AdaptiveWait wait = adaptiveWait.orElseThrow();
            for (DynamicFilterId filterId : wait.fragmentDynamicFilters().getOrDefault(fragmentId, ImmutableSet.of())) {
                DynamicFilterCollectionContext collectionContext = dynamicFilterCollectionContexts.get(filterId);
                Type type = wait.dynamicFilterTypes().get(filterId);
                if (collectionContext != null && type != null) {
                    collectionContext.abandon(type);
                }
            }
        }

        private Set<DynamicFilterId> getReplicatedDynamicFilters()
        {
            return replicatedDynamicFilters;
        }

        private void setReplicated(DynamicFilterId dynamicFilterId)
        {
            DynamicFilterCollectionContext collectionContext = dynamicFilterCollectionContexts.get(dynamicFilterId);
            verify(collectionContext != null, "collectionContext is missing for %s", dynamicFilterId);
            collectionContext.setReplicated();
            replicatedDynamicFilters.add(dynamicFilterId);
        }

        private Set<DynamicFilterId> getDynamicFiltersConsumedByOtherStages()
        {
            return dynamicFiltersConsumedByOtherStages;
        }

        private Optional<Duration> getDynamicFilterCollectionDuration(DynamicFilterId dynamicFilterId)
        {
            DynamicFilterCollectionContext collectionContext = dynamicFilterCollectionContexts.get(dynamicFilterId);
            verify(collectionContext != null, "collectionContext is missing for %s", dynamicFilterId);
            return collectionContext.getCollectionDuration();
        }

        private int getAttemptId()
        {
            return attemptId;
        }

        private boolean isTaskRetriesEnabled()
        {
            return getRetryPolicy(session) == RetryPolicy.TASK;
        }
    }

    /**
     * What the adaptive wait policy knows about a query: the wait tier of each scan and dynamic filter, and the
     * dynamic filters each fragment produces, with their types, to resolve them when the producing stage
     * finishes without tasks.
     */
    private record AdaptiveWait(
            Classification classification,
            Map<PlanFragmentId, Set<DynamicFilterId>> fragmentDynamicFilters,
            Map<DynamicFilterId, Type> dynamicFilterTypes)
    {
        private AdaptiveWait
        {
            requireNonNull(classification, "classification is null");
            fragmentDynamicFilters = ImmutableMap.copyOf(fragmentDynamicFilters);
            dynamicFilterTypes = ImmutableMap.copyOf(dynamicFilterTypes);
        }
    }

    private static class CurrentDynamicFilter
    {
        private final int completedDynamicFiltersCount;
        private final TupleDomain<ColumnHandle> dynamicFilter;

        private CurrentDynamicFilter(int completedDynamicFiltersCount, TupleDomain<ColumnHandle> dynamicFilter)
        {
            this.completedDynamicFiltersCount = completedDynamicFiltersCount;
            this.dynamicFilter = requireNonNull(dynamicFilter, "dynamicFilter is null");
        }

        private int getCompletedDynamicFiltersCount()
        {
            return completedDynamicFiltersCount;
        }

        private TupleDomain<ColumnHandle> getDynamicFilter()
        {
            return dynamicFilter;
        }
    }
}
