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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.FeaturesConfig;
import io.trino.Session;
import io.trino.SystemSessionProperties;
import io.trino.connector.TestingColumnHandle;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.QueryManagerConfig;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.scheduler.NodeSchedulerConfig;
import io.trino.memory.MemoryManagerConfig;
import io.trino.memory.NodeMemoryConfig;
import io.trino.metadata.SessionPropertyManager;
import io.trino.operator.RetryPolicy;
import io.trino.server.DynamicFilterBenefitEstimator.Benefit;
import io.trino.server.DynamicFilterBenefitEstimator.ConditionalBenefit;
import io.trino.server.DynamicFilterBenefitEstimator.FilterEstimate;
import io.trino.server.DynamicFilterBenefitEstimator.GateEstimate;
import io.trino.server.DynamicFilterService.DynamicFilterDomainStats;
import io.trino.server.DynamicFilterService.DynamicFiltersStats;
import io.trino.server.DynamicFilterWaitClassifier.Classification;
import io.trino.server.DynamicFilterWaitClassifier.PathClass;
import io.trino.server.DynamicFilterWaitClassifier.ScanPath;
import io.trino.server.protocol.spooling.SpoolingEnabledConfig;
import io.trino.spi.QueryId;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.split.AdaptiveDynamicFilter;
import io.trino.split.AdaptiveDynamicFilter.LazyDynamicFilter;
import io.trino.split.AdaptiveDynamicFilter.Resolution;
import io.trino.split.DynamicFilterWaitTier;
import io.trino.sql.DynamicFilters;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.OptimizerConfig;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.SubPlan;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.TestingMetadata;
import io.trino.testing.TestingSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.DYNAMIC_FILTERING_GATED_MIN_PROBE_WORK;
import static io.trino.SystemSessionProperties.DYNAMIC_FILTERING_WAIT_POLICY;
import static io.trino.SystemSessionProperties.FUNCTION_PREIMAGES_ENABLED;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.execution.DynamicFilterConfig.DynamicFilterWaitPolicy.ADAPTIVE;
import static io.trino.execution.TaskManagerConfig.MAX_DEFAULT_TASK_CONCURRENCY;
import static io.trino.metadata.TestingMetadataManager.createTestingMetadataManager;
import static io.trino.server.DynamicFilterService.getLazyDynamicFilters;
import static io.trino.server.DynamicFilterService.getOutboundDynamicFilters;
import static io.trino.server.DynamicFilterService.getSourceStageInnerLazyDynamicFilters;
import static io.trino.spi.predicate.Domain.multipleValues;
import static io.trino.spi.predicate.Domain.none;
import static io.trino.spi.predicate.Domain.singleValue;
import static io.trino.spi.predicate.Range.range;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.DynamicFilters.createDynamicFilterExpression;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SOURCE_DISTRIBUTION;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.type.Reals.toReal;
import static io.trino.util.DynamicFiltersTestUtil.closedRange;
import static io.trino.util.DynamicFiltersTestUtil.getSimplifiedDomainString;
import static io.trino.util.DynamicFiltersTestUtil.getSimplifiedRangeDomainString;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestDynamicFilterService
{
    private static final Session session = TestingSession.testSessionBuilder()
            .build();
    private static final Session ADAPTIVE_WAIT_SESSION = Session.builder(session)
            .setSystemProperty(DYNAMIC_FILTERING_WAIT_POLICY, ADAPTIVE.name())
            .build();

    @Test
    public void testDynamicFilterSummaryCompletion()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        DynamicFilterId filterId = new DynamicFilterId("df");
        QueryId queryId = new QueryId("query");
        StageId stageId = new StageId(queryId, 0);

        dynamicFilterService.registerQuery(queryId, session, ImmutableSet.of(filterId), ImmutableSet.of(filterId), ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(stageId, 0, 3);
        assertThat(dynamicFilterService.getSummary(queryId, filterId)).isEmpty();

        // assert initial dynamic filtering stats
        DynamicFiltersStats stats = dynamicFilterService.getDynamicFilteringStats(queryId);
        assertThat(stats.getTotalDynamicFilters()).isEqualTo(1);
        assertThat(stats.getDynamicFiltersCompleted()).isEqualTo(0);
        assertThat(stats.getLazyDynamicFilters()).isEqualTo(1);
        assertThat(stats.getReplicatedDynamicFilters()).isEqualTo(0);

        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 0, 0),
                ImmutableMap.of(filterId, singleValue(INTEGER, 1L)));
        assertThat(dynamicFilterService.getSummary(queryId, filterId)).isEmpty();

        stats = dynamicFilterService.getDynamicFilteringStats(queryId);
        assertThat(stats.getDynamicFiltersCompleted()).isEqualTo(0);

        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 1, 0),
                ImmutableMap.of(filterId, singleValue(INTEGER, 2L)));
        assertThat(dynamicFilterService.getSummary(queryId, filterId)).isEmpty();

        stats = dynamicFilterService.getDynamicFilteringStats(queryId);
        assertThat(stats.getDynamicFiltersCompleted()).isEqualTo(0);

        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 2, 0),
                ImmutableMap.of(filterId, singleValue(INTEGER, 3L)));
        Optional<Domain> summary = dynamicFilterService.getSummary(queryId, filterId);
        assertThat(summary).isPresent();
        assertThat(summary.get()).isEqualTo(closedRange(INTEGER, 1L, 3L));

        stats = dynamicFilterService.getDynamicFilteringStats(queryId);
        assertThat(stats.getDynamicFiltersCompleted()).isEqualTo(1);
        assertThat(stats.getLazyDynamicFilters()).isEqualTo(1);
        assertThat(stats.getReplicatedDynamicFilters()).isEqualTo(0);
        assertThat(stats.getDynamicFilterDomainStats()).isEqualTo(ImmutableList.of(new DynamicFilterDomainStats(
                filterId,
                getSimplifiedRangeDomainString(1L, 3L, INTEGER))));
    }

    @Test
    public void testDynamicFilter()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        DynamicFilterId filterId1 = new DynamicFilterId("df1");
        DynamicFilterId filterId2 = new DynamicFilterId("df2");
        DynamicFilterId filterId3 = new DynamicFilterId("df3");
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol1 = symbolAllocator.newSymbol("DF_SYMBOL1", INTEGER);
        Symbol symbol2 = symbolAllocator.newSymbol("DF_SYMBOL2", INTEGER);
        Symbol symbol3 = symbolAllocator.newSymbol("DF_SYMBOL3", INTEGER);
        Expression df1 = symbol1.toSymbolReference();
        Expression df2 = symbol2.toSymbolReference();
        Expression df3 = symbol3.toSymbolReference();
        QueryId queryId = new QueryId("query");
        StageId stageId1 = new StageId(queryId, 1);
        StageId stageId2 = new StageId(queryId, 2);
        StageId stageId3 = new StageId(queryId, 3);

        dynamicFilterService.registerQuery(
                queryId,
                session,
                ImmutableSet.of(filterId1, filterId2, filterId3),
                ImmutableSet.of(filterId1, filterId2, filterId3),
                ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(stageId1, 0, 2);
        dynamicFilterService.stageCannotScheduleMoreTasks(stageId2, 0, 2);
        dynamicFilterService.stageCannotScheduleMoreTasks(stageId3, 0, 2);

        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                new PlanNodeId("scan"),
                ImmutableList.of(
                        new DynamicFilters.Descriptor(filterId1, df1),
                        new DynamicFilters.Descriptor(filterId2, df2),
                        new DynamicFilters.Descriptor(filterId3, df3)),
                ImmutableMap.of(
                        symbol1, new TestingColumnHandle("probeColumnA"),
                        symbol2, new TestingColumnHandle("probeColumnA"),
                        symbol3, new TestingColumnHandle("probeColumnB")));

        assertThat(dynamicFilter.getColumnsCovered())
                .describedAs("columns covered")
                .isEqualTo(Set.of(new TestingColumnHandle("probeColumnA"), new TestingColumnHandle("probeColumnB")));
        assertThat(dynamicFilter.getCurrentPredicate().isAll()).isTrue();
        assertThat(dynamicFilter.isComplete()).isFalse();
        assertThat(dynamicFilter.isAwaitable()).isTrue();

        // assert initial dynamic filtering stats
        DynamicFiltersStats stats = dynamicFilterService.getDynamicFilteringStats(queryId);
        assertThat(stats.getTotalDynamicFilters()).isEqualTo(3);
        assertThat(stats.getDynamicFiltersCompleted()).isEqualTo(0);
        assertThat(stats.getLazyDynamicFilters()).isEqualTo(3);
        assertThat(stats.getReplicatedDynamicFilters()).isEqualTo(0);

        // dynamic filter should be blocked waiting for tuple domain to be provided
        CompletableFuture<?> blockedFuture = dynamicFilter.isBlocked();
        assertThat(blockedFuture.isDone()).isFalse();

        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId1, 0, 0),
                ImmutableMap.of(filterId1, singleValue(INTEGER, 1L)));

        // tuple domain from two tasks are needed for dynamic filter to be narrowed down
        assertThat(dynamicFilter.getCurrentPredicate().isAll()).isTrue();
        assertThat(dynamicFilter.isComplete()).isFalse();
        assertThat(dynamicFilter.isAwaitable()).isTrue();
        assertThat(blockedFuture.isDone()).isFalse();

        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId1, 1, 0),
                ImmutableMap.of(filterId1, singleValue(INTEGER, 2L)));

        // dynamic filter (id1) has been collected as tuple domains from two tasks have been provided
        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                new TestingColumnHandle("probeColumnA"), closedRange(INTEGER, 1L, 2L))));
        assertThat(blockedFuture.isDone()).isTrue();
        assertThat(blockedFuture.isCompletedExceptionally()).isFalse();

        stats = dynamicFilterService.getDynamicFilteringStats(queryId);
        assertThat(stats.getDynamicFiltersCompleted()).isEqualTo(1);

        // there are still more dynamic filters to be collected
        assertThat(dynamicFilter.isComplete()).isFalse();
        assertThat(dynamicFilter.isAwaitable()).isTrue();
        blockedFuture = dynamicFilter.isBlocked();
        assertThat(blockedFuture.isDone()).isFalse();

        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId2, 0, 0),
                ImmutableMap.of(filterId2, singleValue(INTEGER, 2L)));

        // tuple domain from two tasks (stage 2) are needed for dynamic filter to be narrowed down
        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                new TestingColumnHandle("probeColumnA"), closedRange(INTEGER, 1L, 2L))));
        assertThat(dynamicFilter.isComplete()).isFalse();
        assertThat(dynamicFilter.isAwaitable()).isTrue();
        assertThat(blockedFuture.isDone()).isFalse();

        stats = dynamicFilterService.getDynamicFilteringStats(queryId);
        assertThat(stats.getDynamicFiltersCompleted()).isEqualTo(1);

        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId2, 1, 0),
                ImmutableMap.of(filterId2, singleValue(INTEGER, 3L)));

        // dynamic filter (id2) has been collected as tuple domains from two tasks have been provided
        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                new TestingColumnHandle("probeColumnA"), singleValue(INTEGER, 2L))));
        assertThat(blockedFuture.isDone()).isTrue();
        assertThat(blockedFuture.isCompletedExceptionally()).isFalse();

        stats = dynamicFilterService.getDynamicFilteringStats(queryId);
        assertThat(stats.getDynamicFiltersCompleted()).isEqualTo(2);

        // there are still more dynamic filters to be collected for columns A and B
        assertThat(dynamicFilter.isComplete()).isFalse();
        assertThat(dynamicFilter.isAwaitable()).isTrue();
        blockedFuture = dynamicFilter.isBlocked();
        assertThat(blockedFuture.isDone()).isFalse();

        // make sure dynamic filter on just column A is now completed
        DynamicFilter dynamicFilterColumnA = dynamicFilterService.createDynamicFilter(
                queryId,
                new PlanNodeId("scan"),
                ImmutableList.of(
                        new DynamicFilters.Descriptor(filterId1, df1),
                        new DynamicFilters.Descriptor(filterId2, df2)),
                ImmutableMap.of(
                        symbol1, new TestingColumnHandle("probeColumnA"),
                        symbol2, new TestingColumnHandle("probeColumnA")));

        assertThat(dynamicFilterColumnA.getColumnsCovered())
                .describedAs("columns covered")
                .isEqualTo(Set.of(new TestingColumnHandle("probeColumnA")));
        assertThat(dynamicFilterColumnA.isComplete()).isTrue();
        assertThat(dynamicFilterColumnA.isAwaitable()).isFalse();
        assertThat(dynamicFilterColumnA.isBlocked().isDone()).isTrue();
        assertThat(dynamicFilterColumnA.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                new TestingColumnHandle("probeColumnA"), singleValue(INTEGER, 2L))));

        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId3, 0, 0),
                ImmutableMap.of(filterId3, none(INTEGER)));

        // tuple domain from two tasks (stage 3) are needed for dynamic filter to be narrowed down
        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                new TestingColumnHandle("probeColumnA"), singleValue(INTEGER, 2L))));
        assertThat(dynamicFilter.isComplete()).isFalse();
        assertThat(dynamicFilter.isAwaitable()).isTrue();
        assertThat(blockedFuture.isDone()).isFalse();

        stats = dynamicFilterService.getDynamicFilteringStats(queryId);
        assertThat(stats.getDynamicFiltersCompleted()).isEqualTo(2);

        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId3, 1, 0),
                ImmutableMap.of(filterId3, none(INTEGER)));

        // "none" dynamic filter (id3) has been collected for column B as tuple domains from two tasks have been provided
        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.none());
        assertThat(blockedFuture.isDone()).isTrue();
        assertThat(blockedFuture.isCompletedExceptionally()).isFalse();

        stats = dynamicFilterService.getDynamicFilteringStats(queryId);
        assertThat(stats.getDynamicFiltersCompleted()).isEqualTo(3);
        assertThat(stats.getLazyDynamicFilters()).isEqualTo(3);
        assertThat(stats.getReplicatedDynamicFilters()).isEqualTo(0);
        assertThat(ImmutableSet.copyOf(stats.getDynamicFilterDomainStats())).isEqualTo(ImmutableSet.of(
                new DynamicFilterDomainStats(filterId1, getSimplifiedRangeDomainString(1L, 2L, INTEGER)),
                new DynamicFilterDomainStats(filterId2, getSimplifiedRangeDomainString(2L, 3L, INTEGER)),
                new DynamicFilterDomainStats(filterId3, none(INTEGER).toString())));

        // all dynamic filters have been collected, no need for more requests
        assertThat(dynamicFilter.isComplete()).isTrue();
        assertThat(dynamicFilter.isAwaitable()).isFalse();
        assertThat(dynamicFilter.isBlocked().isDone()).isTrue();
    }

    @Test
    public void testShortCircuitOnAllTupleDomain()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        DynamicFilterId filterId1 = new DynamicFilterId("df1");
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol1 = symbolAllocator.newSymbol("DF_SYMBOL1", INTEGER);
        Expression df1 = symbol1.toSymbolReference();

        QueryId queryId = new QueryId("query");
        StageId stageId1 = new StageId(queryId, 1);

        dynamicFilterService.registerQuery(
                queryId,
                session,
                ImmutableSet.of(filterId1),
                ImmutableSet.of(filterId1),
                ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(stageId1, 0, 2);

        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                new PlanNodeId("scan"),
                ImmutableList.of(
                        new DynamicFilters.Descriptor(filterId1, df1)),
                ImmutableMap.of(
                        symbol1, new TestingColumnHandle("probeColumnA")));

        // dynamic filter is initially blocked
        assertThat(dynamicFilter.getCurrentPredicate().isAll()).isTrue();
        assertThat(dynamicFilter.isComplete()).isFalse();
        assertThat(dynamicFilter.isBlocked().isDone()).isFalse();

        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId1, 1, 0),
                ImmutableMap.of(filterId1, Domain.all(INTEGER)));

        // dynamic filter should be unblocked and completed
        assertThat(dynamicFilter.getCurrentPredicate().isAll()).isTrue();
        assertThat(dynamicFilter.isComplete()).isTrue();
        assertThat(dynamicFilter.isBlocked().isDone()).isTrue();
    }

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "false, true", "true, true"})
    public void testDynamicFilterCoercion(boolean preimagesEnabled, boolean floatingPoint)
    {
        Session coercionSession = Session.builder(session)
                .setSystemProperty(FUNCTION_PREIMAGES_ENABLED, Boolean.toString(preimagesEnabled))
                .build();
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        DynamicFilterId filterId1 = new DynamicFilterId("df1");
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol1 = symbolAllocator.newSymbol("DF_SYMBOL1", floatingPoint ? REAL : INTEGER);
        Expression df1 = new Cast(symbol1.toSymbolReference(), floatingPoint ? DOUBLE : BIGINT);

        QueryId queryId = new QueryId("query");
        StageId stageId1 = new StageId(queryId, 1);

        dynamicFilterService.registerQuery(
                queryId,
                coercionSession,
                ImmutableSet.of(filterId1),
                ImmutableSet.of(filterId1),
                ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(stageId1, 0, 1);

        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                new PlanNodeId("scan"),
                ImmutableList.of(new DynamicFilters.Descriptor(filterId1, df1)),
                ImmutableMap.of(symbol1, new TestingColumnHandle("probeColumnA")));

        assertThat(dynamicFilter.getColumnsCovered())
                .describedAs("columns covered")
                .isEqualTo(Set.of(new TestingColumnHandle("probeColumnA")));
        assertThat(dynamicFilter.isComplete()).isFalse();
        assertThat(dynamicFilter.getCurrentPredicate().isAll()).isTrue();

        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId1, 0, 0),
                ImmutableMap.of(filterId1, floatingPoint
                        ? multipleValues(DOUBLE, ImmutableList.of(Double.NaN, 2.0))
                        : multipleValues(BIGINT, ImmutableList.of(1L, 2L, 3L))));
        assertThat(dynamicFilter.isComplete()).isTrue();
        Domain expected = closedRange(INTEGER, 1L, 3L);
        if (floatingPoint) {
            expected = preimagesEnabled ? multipleValues(REAL, ImmutableList.of(toReal(Float.NaN), toReal(2))) : Domain.notNull(REAL);
        }
        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                new TestingColumnHandle("probeColumnA"), expected)));
    }

    @Test
    public void testReplicatedDynamicFilter()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        DynamicFilterId filterId1 = new DynamicFilterId("df1");
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol1 = symbolAllocator.newSymbol("DF_SYMBOL1", INTEGER);
        Expression df1 = symbol1.toSymbolReference();
        QueryId queryId = new QueryId("query");
        StageId stageId1 = new StageId(queryId, 1);

        dynamicFilterService.registerQuery(
                queryId,
                session,
                ImmutableSet.of(filterId1),
                ImmutableSet.of(),
                ImmutableSet.of(filterId1));

        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                new PlanNodeId("scan"),
                ImmutableList.of(new DynamicFilters.Descriptor(filterId1, df1)),
                ImmutableMap.of(
                        symbol1, new TestingColumnHandle("probeColumnA")));

        assertThat(dynamicFilter.getColumnsCovered())
                .describedAs("columns covered")
                .isEqualTo(Set.of(new TestingColumnHandle("probeColumnA")));
        assertThat(dynamicFilter.getCurrentPredicate().isAll()).isTrue();

        // assert initial dynamic filtering stats
        DynamicFiltersStats stats = dynamicFilterService.getDynamicFilteringStats(queryId);
        assertThat(stats.getTotalDynamicFilters()).isEqualTo(1);
        assertThat(stats.getDynamicFiltersCompleted()).isEqualTo(0);
        assertThat(stats.getReplicatedDynamicFilters()).isEqualTo(1);
        assertThat(stats.getLazyDynamicFilters()).isEqualTo(0);

        // filterId1 wasn't marked as lazy
        assertThat(dynamicFilter.isComplete()).isFalse();
        assertThat(dynamicFilter.isAwaitable()).isFalse();
        assertThat(dynamicFilter.isBlocked().isDone()).isTrue();

        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId1, 0, 0),
                ImmutableMap.of(filterId1, singleValue(INTEGER, 1L)));

        // tuple domain from single broadcast join task is sufficient
        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                new TestingColumnHandle("probeColumnA"), singleValue(INTEGER, 1L))));
        assertThat(dynamicFilter.isComplete()).isTrue();
        assertThat(dynamicFilter.isAwaitable()).isFalse();

        stats = dynamicFilterService.getDynamicFilteringStats(queryId);
        assertThat(stats.getTotalDynamicFilters()).isEqualTo(1);
        assertThat(stats.getDynamicFiltersCompleted()).isEqualTo(1);
        assertThat(stats.getReplicatedDynamicFilters()).isEqualTo(1);
        assertThat(stats.getLazyDynamicFilters()).isEqualTo(0);
        assertThat(stats.getDynamicFilterDomainStats()).isEqualTo(ImmutableList.of(
                new DynamicFilterDomainStats(
                        filterId1,
                        singleValue(INTEGER, 1L).toString())));
    }

    @Test
    public void testPartitionedJoinBecomesReplicated()
    {
        DynamicFilterId filterId = new DynamicFilterId("df");
        QueryId queryId = session.getQueryId();
        StageId stageId = new StageId(queryId, 0);
        PlanFragment partitioned = createPlan(filterId, FIXED_HASH_DISTRIBUTION, REPARTITION);
        PlanFragment replicated = createPlan(filterId, SOURCE_DISTRIBUTION, REPLICATE);
        TaskId firstTask = new TaskId(stageId, 0, 0);

        DynamicFilterService unchanged = createDynamicFilterService();
        unchanged.registerQuery(session, partitioned.getRoot(), StatsAndCosts.empty(), new SubPlan(partitioned, ImmutableList.of()));
        assertThat(unchanged.getDynamicFilteringStats(queryId).getReplicatedDynamicFilters()).isEqualTo(0);
        unchanged.addTaskDynamicFilters(firstTask, ImmutableMap.of(filterId, singleValue(VARCHAR, utf8Slice("a"))));
        assertThat(unchanged.getSummary(queryId, filterId)).isEmpty();
        assertThatThrownBy(() -> unchanged.registerReplicatedJoins(queryId, replicated))
                .hasMessage("Dynamic filter is already collected from a partitioned join");

        DynamicFilterService changed = createDynamicFilterService();
        changed.registerQuery(session, partitioned.getRoot(), StatsAndCosts.empty(), new SubPlan(partitioned, ImmutableList.of()));
        // The consumers of the filter may exist before the change
        Map<DynamicFilterId, Domain> consumed = new HashMap<>();
        changed.registerDynamicFilterConsumer(queryId, 0, ImmutableSet.of(filterId), consumed::putAll);
        changed.registerReplicatedJoins(queryId, replicated);
        assertThat(changed.getDynamicFilteringStats(queryId).getReplicatedDynamicFilters()).isEqualTo(1);
        assertThat(consumed).isEmpty();
        changed.addTaskDynamicFilters(firstTask, ImmutableMap.of(filterId, singleValue(VARCHAR, utf8Slice("a"))));
        assertThat(consumed).isEqualTo(ImmutableMap.of(filterId, singleValue(VARCHAR, utf8Slice("a"))));
    }

    @Test
    public void testReplicatedDynamicFilterConsecutiveValues()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        DynamicFilterId filterId1 = new DynamicFilterId("df1");
        DynamicFilterId filterId2 = new DynamicFilterId("df2");
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol1 = symbolAllocator.newSymbol("DF_SYMBOL1", INTEGER);
        Symbol symbol2 = symbolAllocator.newSymbol("DF_SYMBOL2", INTEGER);
        QueryId queryId = new QueryId("query");
        StageId stageId1 = new StageId(queryId, 1);

        dynamicFilterService.registerQuery(
                queryId,
                session,
                ImmutableSet.of(filterId1, filterId2),
                ImmutableSet.of(),
                ImmutableSet.of(filterId1, filterId2));

        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                new PlanNodeId("scan"),
                ImmutableList.of(
                        new DynamicFilters.Descriptor(filterId1, symbol1.toSymbolReference()),
                        new DynamicFilters.Descriptor(filterId2, symbol2.toSymbolReference())),
                ImmutableMap.of(
                        symbol1, new TestingColumnHandle("probeColumnA"),
                        symbol2, new TestingColumnHandle("probeColumnB")));

        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId1, 0, 0),
                ImmutableMap.of(
                        filterId1, multipleValues(INTEGER, ImmutableList.of(1L, 2L, 3L)),
                        filterId2, multipleValues(INTEGER, ImmutableList.of(1L, 3L))));

        assertThat(dynamicFilter.isComplete()).isTrue();
        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                new TestingColumnHandle("probeColumnA"), closedRange(INTEGER, 1L, 3L),
                new TestingColumnHandle("probeColumnB"), multipleValues(INTEGER, ImmutableList.of(1L, 3L)))));
    }

    @Test
    public void testStageCannotScheduleMoreTasks()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        DynamicFilterId filterId1 = new DynamicFilterId("df1");
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol1 = symbolAllocator.newSymbol("DF_SYMBOL1", INTEGER);
        Expression df1 = symbol1.toSymbolReference();
        QueryId queryId = new QueryId("query");
        StageId stageId1 = new StageId(queryId, 1);

        dynamicFilterService.registerQuery(
                queryId,
                session,
                ImmutableSet.of(filterId1),
                ImmutableSet.of(filterId1),
                ImmutableSet.of());

        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                new PlanNodeId("scan"),
                ImmutableList.of(new DynamicFilters.Descriptor(filterId1, df1)),
                ImmutableMap.of(symbol1, new TestingColumnHandle("probeColumnA")));
        assertThat(dynamicFilter.getCurrentPredicate().isAll()).isTrue();
        assertThat(dynamicFilter.isComplete()).isFalse();
        CompletableFuture<?> blockedFuture = dynamicFilter.isBlocked();
        assertThat(blockedFuture.isDone()).isFalse();

        // adding task dynamic filters shouldn't complete dynamic filter
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId1, 0, 0),
                ImmutableMap.of(filterId1, singleValue(INTEGER, 1L)));

        assertThat(dynamicFilter.getCurrentPredicate().isAll()).isTrue();
        assertThat(dynamicFilter.isComplete()).isFalse();
        assertThat(blockedFuture.isDone()).isFalse();

        dynamicFilterService.stageCannotScheduleMoreTasks(stageId1, 0, 1);

        // dynamic filter should be completed when stage won't have more tasks
        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                new TestingColumnHandle("probeColumnA"), singleValue(INTEGER, 1L))));
        assertThat(dynamicFilter.isComplete()).isTrue();
        assertThat(blockedFuture.isDone()).isTrue();
        assertThat(blockedFuture.isCompletedExceptionally()).isFalse();
    }

    @Test
    public void testDynamicFilterCancellation()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        DynamicFilterId filterId = new DynamicFilterId("df");
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol1 = symbolAllocator.newSymbol("DF_SYMBOL1", INTEGER);
        Expression df1 = symbol1.toSymbolReference();
        QueryId queryId = new QueryId("query");
        StageId stageId = new StageId(queryId, 0);

        dynamicFilterService.registerQuery(queryId, session, ImmutableSet.of(filterId), ImmutableSet.of(filterId), ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(stageId, 0, 2);

        ColumnHandle column = new TestingColumnHandle("probeColumnA");
        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                new PlanNodeId("scan"),
                ImmutableList.of(new DynamicFilters.Descriptor(filterId, df1)),
                ImmutableMap.of(symbol1, column));
        assertThat(dynamicFilter.isBlocked().isDone()).isFalse();
        assertThat(dynamicFilter.isComplete()).isFalse();
        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.all());

        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 0, 0),
                ImmutableMap.of(filterId, singleValue(INTEGER, 1L)));
        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.all());

        // DynamicFilter future cancellation should not affect DynamicFilterService
        CompletableFuture<?> isBlocked = dynamicFilter.isBlocked();
        assertThat(isBlocked.isDone()).isFalse();
        assertThat(isBlocked.cancel(false)).isFalse();
        assertThat(dynamicFilter.isBlocked().isDone()).isFalse();
        assertThat(dynamicFilter.isComplete()).isFalse();

        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 1, 0),
                ImmutableMap.of(filterId, singleValue(INTEGER, 2L)));
        assertThat(isBlocked.isDone()).isTrue();
        assertThat(dynamicFilter.isComplete()).isTrue();
        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(
                ImmutableMap.of(column, closedRange(INTEGER, 1L, 2L))));
    }

    @Test
    public void testIsAwaitable()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        DynamicFilterId filterId1 = new DynamicFilterId("df1");
        DynamicFilterId filterId2 = new DynamicFilterId("df2");
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol = symbolAllocator.newSymbol("symbol", INTEGER);
        ColumnHandle handle = new TestingColumnHandle("probeColumnA");
        QueryId queryId = new QueryId("query");

        dynamicFilterService.registerQuery(
                queryId,
                session,
                ImmutableSet.of(filterId1, filterId2),
                ImmutableSet.of(filterId1),
                ImmutableSet.of());

        DynamicFilter dynamicFilter1 = dynamicFilterService.createDynamicFilter(
                queryId,
                new PlanNodeId("scan"),
                ImmutableList.of(new DynamicFilters.Descriptor(filterId1, symbol.toSymbolReference())),
                ImmutableMap.of(symbol, handle));

        DynamicFilter dynamicFilter2 = dynamicFilterService.createDynamicFilter(
                queryId,
                new PlanNodeId("scan"),
                ImmutableList.of(new DynamicFilters.Descriptor(filterId2, symbol.toSymbolReference())),
                ImmutableMap.of(symbol, handle));

        assertThat(dynamicFilter1.isAwaitable()).isTrue();
        // non lazy dynamic filters are marked as non-awaitable
        assertThat(dynamicFilter2.isAwaitable()).isFalse();
    }

    @Test
    public void testMultipleColumnMapping()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        DynamicFilterId filterId1 = new DynamicFilterId("df1");
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol1 = symbolAllocator.newSymbol("DF_SYMBOL1", INTEGER);
        Symbol symbol2 = symbolAllocator.newSymbol("DF_SYMBOL2", INTEGER);
        Expression df1 = symbol1.toSymbolReference();
        Expression df2 = symbol2.toSymbolReference();
        QueryId queryId = new QueryId("query");
        StageId stageId1 = new StageId(queryId, 1);

        dynamicFilterService.registerQuery(
                queryId,
                session,
                ImmutableSet.of(filterId1),
                ImmutableSet.of(filterId1),
                ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(stageId1, 0, 1);

        TestingColumnHandle column1 = new TestingColumnHandle("probeColumnA");
        TestingColumnHandle column2 = new TestingColumnHandle("probeColumnB");

        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                new PlanNodeId("scan"),
                ImmutableList.of(
                        new DynamicFilters.Descriptor(filterId1, df1),
                        new DynamicFilters.Descriptor(filterId1, df2)),
                ImmutableMap.of(
                        symbol1, column1,
                        symbol2, column2));

        assertThat(dynamicFilter.getColumnsCovered())
                .describedAs("columns covered")
                .isEqualTo(Set.of(column1, column2));

        Domain domain = singleValue(INTEGER, 1L);
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId1, 0, 0),
                ImmutableMap.of(filterId1, domain));

        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                column1, domain,
                column2, domain)));
    }

    @Test
    public void testDynamicFilterConsumer()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        DynamicFilterId filterId1 = new DynamicFilterId("df1");
        DynamicFilterId filterId2 = new DynamicFilterId("df2");
        Set<DynamicFilterId> dynamicFilters = ImmutableSet.of(filterId1, filterId2);
        QueryId queryId = new QueryId("query");
        StageId stageId = new StageId(queryId, 0);

        dynamicFilterService.registerQuery(queryId, session, dynamicFilters, dynamicFilters, ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(stageId, 0, 2);

        Map<DynamicFilterId, Domain> consumerCollectedFilters = new HashMap<>();
        dynamicFilterService.registerDynamicFilterConsumer(
                queryId,
                0,
                dynamicFilters,
                domains -> domains.forEach((filter, domain) -> assertThat(consumerCollectedFilters.put(filter, domain)).isNull()));
        assertThat(consumerCollectedFilters).isEmpty();

        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 0, 0),
                ImmutableMap.of(filterId1, singleValue(INTEGER, 1L)));
        assertThat(consumerCollectedFilters).isEmpty();

        // complete only filterId1
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 1, 0),
                ImmutableMap.of(
                        filterId1, singleValue(INTEGER, 3L),
                        filterId2, singleValue(INTEGER, 2L)));
        assertThat(consumerCollectedFilters).isEqualTo(ImmutableMap.of(filterId1, multipleValues(INTEGER, ImmutableList.of(1L, 3L))));

        // register another consumer only for filterId1 after completion of filterId1
        Map<DynamicFilterId, Domain> secondConsumerCollectedFilters = new HashMap<>();
        dynamicFilterService.registerDynamicFilterConsumer(
                queryId,
                0,
                ImmutableSet.of(filterId1),
                domains -> domains.forEach((filter, domain) -> assertThat(secondConsumerCollectedFilters.put(filter, domain)).isNull()));
        assertThat(secondConsumerCollectedFilters).isEqualTo(ImmutableMap.of(filterId1, multipleValues(INTEGER, ImmutableList.of(1L, 3L))));

        // complete filterId2
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 0, 0),
                ImmutableMap.of(filterId2, singleValue(INTEGER, 4L)));
        assertThat(consumerCollectedFilters).isEqualTo(ImmutableMap.of(
                filterId1, multipleValues(INTEGER, ImmutableList.of(1L, 3L)),
                filterId2, multipleValues(INTEGER, ImmutableList.of(2L, 4L))));
        assertThat(secondConsumerCollectedFilters).isEqualTo(ImmutableMap.of(filterId1, multipleValues(INTEGER, ImmutableList.of(1L, 3L))));
    }

    @Test
    public void testDynamicFilterConsumerCallbackCount()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        DynamicFilterId filterId1 = new DynamicFilterId("df1");
        DynamicFilterId filterId2 = new DynamicFilterId("df2");
        Set<DynamicFilterId> dynamicFilters = ImmutableSet.of(filterId1, filterId2);
        QueryId queryId = new QueryId("query");
        StageId stageId = new StageId(queryId, 0);

        dynamicFilterService.registerQuery(queryId, session, dynamicFilters, dynamicFilters, ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(stageId, 0, 2);

        Map<DynamicFilterId, Domain> consumerCollectedFilters = new HashMap<>();
        AtomicInteger callbackCount = new AtomicInteger();
        dynamicFilterService.registerDynamicFilterConsumer(
                queryId,
                0,
                dynamicFilters,
                domains -> {
                    callbackCount.getAndIncrement();
                    domains.forEach((filter, domain) -> assertThat(consumerCollectedFilters.put(filter, domain)).isNull());
                });
        assertThat(consumerCollectedFilters.isEmpty()).isTrue();

        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 0, 0),
                ImmutableMap.of(
                        filterId1, singleValue(INTEGER, 1L),
                        filterId2, singleValue(INTEGER, 2L)));
        assertThat(consumerCollectedFilters.isEmpty()).isTrue();

        // complete both filterId1 and filterId2
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 1, 0),
                ImmutableMap.of(
                        filterId1, singleValue(INTEGER, 3L),
                        filterId2, singleValue(INTEGER, 4L)));
        assertThat(consumerCollectedFilters).isEqualTo(ImmutableMap.of(
                filterId1, multipleValues(INTEGER, ImmutableList.of(1L, 3L)),
                filterId2, multipleValues(INTEGER, ImmutableList.of(2L, 4L))));

        assertThat(callbackCount.get()).isEqualTo(2);

        // register another consumer after both filters have been collected
        Map<DynamicFilterId, Domain> secondConsumerCollectedFilters = new HashMap<>();
        AtomicInteger secondCallbackCount = new AtomicInteger();
        dynamicFilterService.registerDynamicFilterConsumer(
                queryId,
                0,
                dynamicFilters,
                domains -> {
                    secondCallbackCount.getAndIncrement();
                    domains.forEach((filter, domain) -> assertThat(secondConsumerCollectedFilters.put(filter, domain)).isNull());
                });
        assertThat(secondConsumerCollectedFilters).isEqualTo(ImmutableMap.of(
                filterId1, multipleValues(INTEGER, ImmutableList.of(1L, 3L)),
                filterId2, multipleValues(INTEGER, ImmutableList.of(2L, 4L))));
        assertThat(secondCallbackCount.get()).isEqualTo(2);
        // first consumer should not receive callback again since it already got the completed filter
        assertThat(callbackCount.get()).isEqualTo(2);
    }

    @Test
    public void testSourceStageInnerLazyDynamicFilters()
    {
        DynamicFilterId dynamicFilterId = new DynamicFilterId("filterId");
        assertThat(getSourceStageInnerLazyDynamicFilters(createPlan(dynamicFilterId, SOURCE_DISTRIBUTION, REPLICATE))).isEqualTo(ImmutableSet.of(dynamicFilterId));
        assertThat(getSourceStageInnerLazyDynamicFilters(createPlan(dynamicFilterId, FIXED_HASH_DISTRIBUTION, REPLICATE))).isEqualTo(ImmutableSet.of());
        assertThat(getSourceStageInnerLazyDynamicFilters(createPlan(dynamicFilterId, SOURCE_DISTRIBUTION, REPARTITION))).isEqualTo(ImmutableSet.of());
    }

    @Test
    public void testLazyDynamicFilters()
    {
        DynamicFilterId dynamicFilterId = new DynamicFilterId("filterId");
        assertThat(getLazyDynamicFilters(createPlan(dynamicFilterId, SOURCE_DISTRIBUTION, REPLICATE))).isEqualTo(ImmutableSet.of(dynamicFilterId));
        assertThat(getLazyDynamicFilters(createPlan(dynamicFilterId, FIXED_HASH_DISTRIBUTION, REPLICATE))).isEqualTo(ImmutableSet.of(dynamicFilterId));
        assertThat(getLazyDynamicFilters(createPlan(dynamicFilterId, FIXED_HASH_DISTRIBUTION, REPARTITION))).isEqualTo(ImmutableSet.of(dynamicFilterId));
        assertThat(getLazyDynamicFilters(createPlan(dynamicFilterId, SOURCE_DISTRIBUTION, REPARTITION))).isEqualTo(ImmutableSet.of());
    }

    @Test
    public void testStageSchedulingNeededToCollectDynamicFilters()
    {
        DynamicFilterId filterId1 = new DynamicFilterId("filterId1");
        DynamicFilterId filterId2 = new DynamicFilterId("filterId2");
        // fragments of one query have distinct ids
        PlanFragment consumerOfFilterId1 = createPlan(new PlanFragmentId("consumer_id"), filterId1, filterId2, SOURCE_DISTRIBUTION, REPLICATE);

        assertThat(isStageSchedulingNeededToCollectDynamicFilters(createPlan(filterId1, FIXED_HASH_DISTRIBUTION, REPLICATE))).isFalse();
        assertThat(isStageSchedulingNeededToCollectDynamicFilters(createPlan(filterId2, filterId1, FIXED_HASH_DISTRIBUTION, REPLICATE), consumerOfFilterId1)).isTrue();
        assertThat(isStageSchedulingNeededToCollectDynamicFilters(createPlan(filterId1, FIXED_HASH_DISTRIBUTION, REPLICATE), consumerOfFilterId1)).isTrue();
        assertThat(isStageSchedulingNeededToCollectDynamicFilters(createPlan(filterId1, FIXED_HASH_DISTRIBUTION, REPARTITION), consumerOfFilterId1)).isTrue();
        assertThat(isStageSchedulingNeededToCollectDynamicFilters(createPlan(filterId2, filterId1, SOURCE_DISTRIBUTION, REPLICATE), consumerOfFilterId1)).isFalse();
    }

    @Test
    public void testOutboundDynamicFilters()
    {
        DynamicFilterId filterId1 = new DynamicFilterId("filterId1");
        DynamicFilterId filterId2 = new DynamicFilterId("filterId2");
        assertThat(getOutboundDynamicFilters(createPlan(filterId1, filterId1, FIXED_HASH_DISTRIBUTION, REPLICATE))).isEqualTo(ImmutableSet.of());
        assertThat(getOutboundDynamicFilters(createPlan(filterId1, filterId1, FIXED_HASH_DISTRIBUTION, REPARTITION))).isEqualTo(ImmutableSet.of());
        assertThat(getOutboundDynamicFilters(createPlan(filterId1, filterId2, FIXED_HASH_DISTRIBUTION, REPLICATE))).isEqualTo(ImmutableSet.of(filterId1));
        assertThat(getOutboundDynamicFilters(createPlan(filterId1, filterId2, FIXED_HASH_DISTRIBUTION, REPARTITION))).isEqualTo(ImmutableSet.of(filterId1));
    }

    @Test
    public void testMultipleQueryAttempts()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        DynamicFilterId filterId = new DynamicFilterId("df");
        QueryId queryId = new QueryId("query");
        StageId stageId = new StageId(queryId, 0);

        dynamicFilterService.registerQuery(queryId, session, ImmutableSet.of(filterId), ImmutableSet.of(filterId), ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(stageId, 0, 3);
        assertThat(dynamicFilterService.getSummary(queryId, filterId)).isEmpty();

        // Collect DF from 2 tasks
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 0, 0),
                ImmutableMap.of(filterId, singleValue(INTEGER, 1L)));
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 1, 0),
                ImmutableMap.of(filterId, singleValue(INTEGER, 2L)));
        assertThat(dynamicFilterService.getSummary(queryId, filterId)).isEmpty();

        // Register query retry
        dynamicFilterService.registerQueryRetry(queryId, 1);
        dynamicFilterService.stageCannotScheduleMoreTasks(stageId, 1, 3);

        // Ignore update from previous attempt
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 2, 0),
                ImmutableMap.of(filterId, singleValue(INTEGER, 3L)));
        assertThat(dynamicFilterService.getSummary(queryId, filterId)).isEmpty();

        // Collect DF from 3 tasks in new attempt
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 0, 1),
                ImmutableMap.of(filterId, singleValue(INTEGER, 4L)));
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 1, 1),
                ImmutableMap.of(filterId, singleValue(INTEGER, 5L)));
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 2, 1),
                ImmutableMap.of(filterId, singleValue(INTEGER, 6L)));
        assertThat(dynamicFilterService.getSummary(queryId, filterId)).isEqualTo(Optional.of(closedRange(INTEGER, 4L, 6L)));

        DynamicFiltersStats stats = dynamicFilterService.getDynamicFilteringStats(queryId);
        assertThat(stats.getDynamicFiltersCompleted()).isEqualTo(1);
        assertThat(stats.getLazyDynamicFilters()).isEqualTo(1);
        assertThat(stats.getReplicatedDynamicFilters()).isEqualTo(0);
        assertThat(stats.getDynamicFilterDomainStats()).isEqualTo(ImmutableList.of(new DynamicFilterDomainStats(
                filterId,
                getSimplifiedRangeDomainString(4L, 6L, INTEGER))));
    }

    @Test
    public void testSizeLimit()
    {
        DataSize sizeLimit = DataSize.of(1, KILOBYTE);
        DynamicFilterConfig config = new DynamicFilterConfig();
        config.setMaxSizePerFilter(sizeLimit);
        DynamicFilterService dynamicFilterService = new DynamicFilterService(
                PLANNER_CONTEXT.getMetadata(),
                PLANNER_CONTEXT.getFunctionManager(),
                PLANNER_CONTEXT.getTypeManager(),
                config);

        QueryId queryId = new QueryId("query");
        StageId stage1 = new StageId(queryId, 0);
        StageId stage2 = new StageId(queryId, 1);
        StageId stage3 = new StageId(queryId, 3);
        StageId stage4 = new StageId(queryId, 3);
        DynamicFilterId compactFilter = new DynamicFilterId("compact");
        DynamicFilterId largeFilter = new DynamicFilterId("large");
        DynamicFilterId replicatedFilter1 = new DynamicFilterId("replicated1");
        DynamicFilterId replicatedFilter2 = new DynamicFilterId("replicated2");

        dynamicFilterService.registerQuery(
                queryId,
                session,
                ImmutableSet.of(compactFilter, largeFilter, replicatedFilter1, replicatedFilter2),
                ImmutableSet.of(compactFilter, largeFilter, replicatedFilter1, replicatedFilter2),
                ImmutableSet.of(replicatedFilter1, replicatedFilter2));

        Domain domain1 = Domain.multipleValues(VARCHAR, LongStream.range(0, 5)
                .mapToObj(i -> utf8Slice("value" + i))
                .collect(toImmutableList()));
        Domain domain2 = Domain.multipleValues(VARCHAR, LongStream.range(6, 31)
                .mapToObj(i -> utf8Slice("value" + i))
                .collect(toImmutableList()));
        Domain domain3 = Domain.singleValue(VARCHAR, utf8Slice(IntStream.range(0, 800)
                .mapToObj(_ -> "x")
                .collect(joining())));
        assertThat(domain1.getRetainedSizeInBytes()).isLessThan(sizeLimit.toBytes());
        assertThat(domain1.union(domain2).getRetainedSizeInBytes()).isGreaterThanOrEqualTo(sizeLimit.toBytes());
        assertThat(domain1.union(domain2).union(domain3).simplify(1).getRetainedSizeInBytes())
                .isGreaterThanOrEqualTo(sizeLimit.toBytes());

        // test filter compaction
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stage1, 0, 0),
                ImmutableMap.of(compactFilter, domain1));
        assertThat(dynamicFilterService.getSummary(queryId, compactFilter)).isNotPresent();
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stage1, 1, 0),
                ImmutableMap.of(compactFilter, domain2));
        assertThat(dynamicFilterService.getSummary(queryId, compactFilter)).isNotPresent();
        dynamicFilterService.stageCannotScheduleMoreTasks(stage1, 0, 2);
        assertThat(dynamicFilterService.getSummary(queryId, compactFilter)).isPresent();
        Domain compactFilterSummary = dynamicFilterService.getSummary(queryId, compactFilter).get();
        assertThat(compactFilterSummary.getValues()).isEqualTo(ValueSet.ofRanges(range(VARCHAR, utf8Slice("value0"), true, utf8Slice("value9"), true)));

        // test size limit exceeded after compaction
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stage2, 0, 0),
                ImmutableMap.of(largeFilter, domain1));
        assertThat(dynamicFilterService.getSummary(queryId, largeFilter)).isNotPresent();
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stage2, 1, 0),
                ImmutableMap.of(largeFilter, domain2));
        assertThat(dynamicFilterService.getSummary(queryId, largeFilter)).isNotPresent();
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stage2, 2, 0),
                ImmutableMap.of(largeFilter, domain3));
        assertThat(dynamicFilterService.getSummary(queryId, largeFilter)).isPresent();
        assertThat(dynamicFilterService.getSummary(queryId, largeFilter).get()).isEqualTo(Domain.all(VARCHAR));

        // test compaction for replicated filter
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stage3, 0, 0),
                ImmutableMap.of(replicatedFilter1, domain1.union(domain2)));
        assertThat(dynamicFilterService.getSummary(queryId, replicatedFilter1)).isPresent();
        assertThat(dynamicFilterService.getSummary(queryId, replicatedFilter1).get().getValues()).isEqualTo(ValueSet.ofRanges(range(VARCHAR, utf8Slice("value0"), true, utf8Slice("value9"), true)));

        // test size limit exceeded for replicated filter
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stage4, 0, 0),
                ImmutableMap.of(replicatedFilter2, domain1.union(domain2).union(domain3)));
        assertThat(dynamicFilterService.getSummary(queryId, replicatedFilter2)).isPresent();
        assertThat(dynamicFilterService.getSummary(queryId, replicatedFilter2).get()).isEqualTo(Domain.all(VARCHAR));
    }

    @Test
    public void testCollectMoreThanOnceForTheSameTask()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        QueryId query = new QueryId("query");
        StageId stage = new StageId(query, 0);
        DynamicFilterId filter = new DynamicFilterId("filter");

        dynamicFilterService.registerQuery(
                query,
                session,
                ImmutableSet.of(filter),
                ImmutableSet.of(filter),
                ImmutableSet.of());

        dynamicFilterService.stageCannotScheduleMoreTasks(stage, 0, 2);

        Domain domain1 = Domain.singleValue(VARCHAR, utf8Slice("value1"));
        Domain domain2 = Domain.singleValue(VARCHAR, utf8Slice("value2"));
        Domain domain3 = Domain.singleValue(VARCHAR, utf8Slice("value3"));

        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stage, 0, 0),
                ImmutableMap.of(filter, domain1));
        assertThat(dynamicFilterService.getSummary(query, filter)).isNotPresent();
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stage, 0, 0),
                ImmutableMap.of(filter, domain2));
        assertThat(dynamicFilterService.getSummary(query, filter)).isNotPresent();
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stage, 1, 0),
                ImmutableMap.of(filter, domain3));
        assertThat(dynamicFilterService.getSummary(query, filter)).isPresent();
        assertThat(dynamicFilterService.getSummary(query, filter).get()).isEqualTo(domain1.union(domain3));
    }

    @Test
    public void testMultipleTaskAttempts()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        DynamicFilterId filterId = new DynamicFilterId("df");
        QueryId queryId = new QueryId("query");
        StageId stageId = new StageId(queryId, 0);

        Session taskRetriesEnabled = Session.builder(session)
                .setSystemProperty(RETRY_POLICY, RetryPolicy.TASK.name())
                .build();
        dynamicFilterService.registerQuery(queryId, taskRetriesEnabled, ImmutableSet.of(filterId), ImmutableSet.of(filterId), ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(stageId, 0, 3);
        assertThat(dynamicFilterService.getSummary(queryId, filterId)).isEmpty();

        // Collect DF from 2 tasks
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 0, 0),
                ImmutableMap.of(filterId, singleValue(INTEGER, 1L)));
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 1, 0),
                ImmutableMap.of(filterId, singleValue(INTEGER, 2L)));
        assertThat(dynamicFilterService.getSummary(queryId, filterId)).isEmpty();

        // Collect DF from task retry of partitionId 0
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 0, 1),
                ImmutableMap.of(filterId, singleValue(INTEGER, 0L)));
        assertThat(dynamicFilterService.getSummary(queryId, filterId)).isEmpty();

        // Collect DF from 3rd partition
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(stageId, 2, 0),
                ImmutableMap.of(filterId, singleValue(INTEGER, 6L)));
        // DF from task retry of partitionId 0 is ignored and the collected value from first successful attempt is kept
        assertThat(dynamicFilterService.getSummary(queryId, filterId)).isEqualTo(Optional.of(multipleValues(INTEGER, ImmutableList.of(1L, 2L, 6L))));

        DynamicFiltersStats stats = dynamicFilterService.getDynamicFilteringStats(queryId);
        assertThat(stats.getDynamicFiltersCompleted()).isEqualTo(1);
        assertThat(stats.getLazyDynamicFilters()).isEqualTo(1);
        assertThat(stats.getReplicatedDynamicFilters()).isEqualTo(0);
        assertThat(stats.getDynamicFilterDomainStats()).isEqualTo(ImmutableList.of(new DynamicFilterDomainStats(
                filterId,
                getSimplifiedDomainString(1L, 6L, 3, INTEGER))));
    }

    @Test
    public void testDynamicFilterResolvesAfterConsumers()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        DynamicFilterId filterId = new DynamicFilterId("df");
        DynamicFilterId nonLazyFilterId = new DynamicFilterId("non_lazy");
        QueryId queryId = new QueryId("query");
        StageId stageId = new StageId(queryId, 0);
        Symbol symbol = new Symbol(INTEGER, "column");
        dynamicFilterService.registerQuery(queryId, ADAPTIVE_WAIT_SESSION, ImmutableSet.of(filterId, nonLazyFilterId), ImmutableSet.of(filterId), ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(stageId, 0, 1);
        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                new PlanNodeId("scan"),
                ImmutableList.of(new DynamicFilters.Descriptor(filterId, symbol.toSymbolReference())),
                ImmutableMap.of(symbol, new TestingColumnHandle("probeColumnA")));
        LazyDynamicFilter lazyDynamicFilter = getOnlyElement(((AdaptiveDynamicFilter) dynamicFilter).lazyDynamicFilters());
        // a scan whose dynamic filters are all non-lazy has nothing to wait for
        assertThat(dynamicFilterService.createDynamicFilter(
                queryId,
                new PlanNodeId("other_scan"),
                ImmutableList.of(new DynamicFilters.Descriptor(nonLazyFilterId, symbol.toSymbolReference())),
                ImmutableMap.of(symbol, new TestingColumnHandle("probeColumnA"))))
                .isNotInstanceOf(AdaptiveDynamicFilter.class);

        // a consumer, such as a remote task forwarding the domain to workers, receives the domain before table scans stop waiting
        List<Boolean> resolvedWhenConsumed = new ArrayList<>();
        dynamicFilterService.registerDynamicFilterConsumer(queryId, 0, ImmutableSet.of(filterId), _ -> resolvedWhenConsumed.add(lazyDynamicFilter.resolved().isDone()));
        dynamicFilterService.addTaskDynamicFilters(new TaskId(stageId, 0, 0), ImmutableMap.of(filterId, singleValue(INTEGER, 1L)));

        assertThat(resolvedWhenConsumed).containsExactly(false);
        assertThat(lazyDynamicFilter.resolved()).isDone();
        assertThat(getFutureValue(lazyDynamicFilter.resolved())).isEqualTo(Resolution.COLLECTED);
    }

    @Test
    public void testUnblockedDynamicFilterResolvesEachScan()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        DynamicFilterId filterId = new DynamicFilterId("df");
        PlanFragment fragment = createPlan(filterId, SOURCE_DISTRIBUTION, REPLICATE);
        dynamicFilterService.registerQuery(ADAPTIVE_WAIT_SESSION, fragment.getRoot(), StatsAndCosts.empty(), new SubPlan(fragment, ImmutableList.of()));
        QueryId queryId = ADAPTIVE_WAIT_SESSION.getQueryId();
        LazyDynamicFilter canceled = getOnlyLazyDynamicFilter(dynamicFilterService, queryId, fragment, filterId);
        LazyDynamicFilter waiting = getOnlyLazyDynamicFilter(dynamicFilterService, queryId, fragment, filterId);

        // a scan whose query ends cancels its wait, which leaves the other scans of the dynamic filter waiting
        canceled.resolved().cancel(true);
        assertThat(waiting.resolved()).isNotDone();

        dynamicFilterService.unblockStageDynamicFilters(queryId, 0, fragment);
        assertThat(getFutureValue(waiting.resolved())).isEqualTo(Resolution.UNBLOCKED);
        assertThat(dynamicFilterService.getSummary(queryId, filterId)).isEmpty();
    }

    @Test
    public void testAbandonStageDynamicFilters()
    {
        assertAbandonStageDynamicFilters(ADAPTIVE_WAIT_SESSION, 0, 0, false, true, Optional.of(Resolution.ABANDONED));
        // the dynamic filters the stage's tasks collected stay collected
        assertAbandonStageDynamicFilters(ADAPTIVE_WAIT_SESSION, 0, 0, true, true, Optional.of(Resolution.COLLECTED));
        // a query retry keeps the adaptive wait, and a call for an earlier attempt is ignored
        Session queryRetries = Session.builder(ADAPTIVE_WAIT_SESSION)
                .setSystemProperty(RETRY_POLICY, RetryPolicy.QUERY.name())
                .build();
        assertAbandonStageDynamicFilters(queryRetries, 1, 1, false, true, Optional.of(Resolution.ABANDONED));
        assertAbandonStageDynamicFilters(queryRetries, 1, 0, false, true, Optional.empty());
        // the fixed wait policy keeps waiting for the connector budget
        assertAbandonStageDynamicFilters(session, 0, 0, false, false, Optional.empty());
        // with task retries, the adaptive wait policy waits like the fixed one
        Session taskRetries = Session.builder(ADAPTIVE_WAIT_SESSION)
                .setSystemProperty(RETRY_POLICY, RetryPolicy.TASK.name())
                .build();
        assertAbandonStageDynamicFilters(taskRetries, 0, 0, false, false, Optional.empty());

        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        PlanFragment fragment = createPlan(new DynamicFilterId("df"), FIXED_HASH_DISTRIBUTION, REPARTITION);
        dynamicFilterService.registerQuery(ADAPTIVE_WAIT_SESSION, fragment.getRoot(), StatsAndCosts.empty(), new SubPlan(fragment, ImmutableList.of()));
        assertThatThrownBy(() -> dynamicFilterService.abandonStageDynamicFilters(ADAPTIVE_WAIT_SESSION.getQueryId(), 1, fragment.getId()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("retry attempt 1 has not been registered");
        // the query was removed or does not use dynamic filters
        dynamicFilterService.abandonStageDynamicFilters(new QueryId("unknown"), 0, fragment.getId());
    }

    @Test
    public void testEstimatedBuildDrivers()
    {
        // the default follows from the cores of each node, so the workers can have more drivers than a small coordinator
        Session defaultConcurrency = taskConcurrencySession(new TaskManagerConfig());
        assertThat(DynamicFilterService.estimateBuildDrivers(defaultConcurrency)).isEqualTo(MAX_DEFAULT_TASK_CONCURRENCY);
        // a configured concurrency, which 1 always is as the default is at least 2, and one set for the session apply on every worker
        assertThat(DynamicFilterService.estimateBuildDrivers(taskConcurrencySession(new TaskManagerConfig().setTaskConcurrency(1)))).isEqualTo(1);
        Session lowConcurrency = Session.builder(defaultConcurrency)
                .setSystemProperty(TASK_CONCURRENCY, "4")
                .build();
        assertThat(DynamicFilterService.estimateBuildDrivers(lowConcurrency)).isEqualTo(4);
    }

    private static Session taskConcurrencySession(TaskManagerConfig taskManagerConfig)
    {
        return testSessionBuilder(new SessionPropertyManager(new SystemSessionProperties(
                new QueryManagerConfig(),
                new SpoolingEnabledConfig(),
                taskManagerConfig,
                new MemoryManagerConfig(),
                new FeaturesConfig(),
                new OptimizerConfig(),
                new NodeMemoryConfig(),
                new DynamicFilterConfig(),
                new NodeSchedulerConfig())))
                .build();
    }

    @Test
    public void testGatedDecision()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        DynamicFilterId itemFilter = new DynamicFilterId("item");
        DynamicFilterId firstGate = new DynamicFilterId("first_gate");
        DynamicFilterId secondGate = new DynamicFilterId("second_gate");
        QueryId queryId = new QueryId("query");
        StageId stageId = new StageId(queryId, 0);
        PlanNodeId scan = new PlanNodeId("scan");
        PlanNodeId join = new PlanNodeId("join");
        // the item filter of a scan in TPC-DS q23, whose build two gates can reduce, each on a column of 1M customers
        Benefit benefit = new Benefit(ImmutableList.of(new FilterEstimate(itemFilter, 2e5, ImmutableMap.of(new Symbol(BIGINT, "item"), 2e5), ImmutableMap.of(new Symbol(BIGINT, "item"), 2e5), Double.POSITIVE_INFINITY)), 1e8, 1e11);
        ConditionalBenefit conditionalBenefit = new ConditionalBenefit(
                scan,
                join,
                benefit,
                1.5e6,
                1e8,
                ImmutableMap.of(),
                ImmutableMap.of(
                        firstGate, new GateEstimate(new Symbol(BIGINT, "bill_customer"), 1e6),
                        secondGate, new GateEstimate(new Symbol(BIGINT, "ship_customer"), 1e6)),
                0.5,
                0.25);
        // the scan is in the build of an outer join, and the scan of the first gate is in the build of the item join
        DynamicFilterId outerFilter = new DynamicFilterId("outer");
        PlanNodeId outerScan = new PlanNodeId("outer_scan");
        PlanNodeId outerJoin = new PlanNodeId("outer_join");
        PlanNodeId gateScan = new PlanNodeId("gate_scan");
        Map<Symbol, Double> customers = ImmutableMap.of(new Symbol(BIGINT, "bill_customer"), 1e6);
        Benefit gateBenefit = new Benefit(ImmutableList.of(new FilterEstimate(firstGate, 1e6, customers, customers, Double.POSITIVE_INFINITY)), 1e8, 1e8);
        Classification classification = new Classification(
                ImmutableList.of(
                        new ScanPath(outerScan, outerJoin, ImmutableSet.of(outerFilter), PathClass.BLOCKING, Optional.of(benefit), DynamicFilterWaitTier.BENEFICIAL),
                        new ScanPath(scan, join, ImmutableSet.of(itemFilter), PathClass.BLOCKING, Optional.of(benefit), DynamicFilterWaitTier.CONDITIONAL, Optional.of(conditionalBenefit)),
                        new ScanPath(gateScan, new PlanNodeId("gate_join"), ImmutableSet.of(firstGate), PathClass.BLOCKING, Optional.of(gateBenefit), DynamicFilterWaitTier.GATING)),
                ImmutableMap.of(outerJoin, ImmutableSet.of(scan), join, ImmutableSet.of(gateScan)),
                0.5);
        Set<DynamicFilterId> dynamicFilters = ImmutableSet.of(outerFilter, itemFilter, firstGate, secondGate);
        dynamicFilterService.registerQuery(queryId, ADAPTIVE_WAIT_SESSION, dynamicFilters, dynamicFilters, ImmutableSet.of(), classification);
        dynamicFilterService.stageCannotScheduleMoreTasks(stageId, 0, 1);
        LazyDynamicFilter lazyDynamicFilter = lazyDynamicFilter(dynamicFilterService, queryId, scan, itemFilter);
        assertThat(lazyDynamicFilter.tier()).isEqualTo(DynamicFilterWaitTier.CONDITIONAL);
        LazyDynamicFilter outerDynamicFilter = lazyDynamicFilter(dynamicFilterService, queryId, outerScan, outerFilter);

        // the decision waits for every gate, and for the domain of the last one to reach its consumers
        dynamicFilterService.addTaskDynamicFilters(new TaskId(stageId, 0, 0), ImmutableMap.of(firstGate, singleValue(INTEGER, 1L)));
        assertThat(lazyDynamicFilter.decided()).isNotDone();
        assertThat(outerDynamicFilter.buildCutDown().getAsBoolean()).isFalse();
        List<Boolean> decidedWhenConsumed = new ArrayList<>();
        LazyDynamicFilter firstAttemptFilter = lazyDynamicFilter;
        dynamicFilterService.registerDynamicFilterConsumer(queryId, 0, ImmutableSet.of(secondGate), _ -> decidedWhenConsumed.add(firstAttemptFilter.decided().isDone()));
        dynamicFilterService.addTaskDynamicFilters(new TaskId(stageId, 0, 0), ImmutableMap.of(secondGate, singleValue(INTEGER, 2L)));
        assertThat(decidedWhenConsumed).containsExactly(false);
        assertThat(getFutureValue(lazyDynamicFilter.decided())).isEqualTo(DynamicFilterWaitTier.BENEFICIAL);
        // the item filter, still pending, now counts as cutting down the build of the outer join
        assertThat(outerDynamicFilter.buildCutDown().getAsBoolean()).isTrue();

        // a retry of the query decides again, and gates that are unblocked or keep every value reduce nothing
        dynamicFilterService.registerQueryRetry(queryId, 1);
        dynamicFilterService.stageCannotScheduleMoreTasks(stageId, 1, 1);
        lazyDynamicFilter = lazyDynamicFilter(dynamicFilterService, queryId, scan, itemFilter);
        assertThat(lazyDynamicFilter.decided()).isNotDone();
        dynamicFilterService.unblockStageDynamicFilters(queryId, 1, createPlan(firstGate, SOURCE_DISTRIBUTION, REPLICATE));
        dynamicFilterService.addTaskDynamicFilters(new TaskId(stageId, 0, 1), ImmutableMap.of(secondGate, Domain.all(INTEGER)));
        assertThat(getFutureValue(lazyDynamicFilter.decided())).isEqualTo(DynamicFilterWaitTier.CONNECTOR_BUDGET);
    }

    @Test
    public void testBuildCutDown()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        DynamicFilterId orderFilter = new DynamicFilterId("order");
        DynamicFilterId dateFilter = new DynamicFilterId("date");
        PlanNodeId sales = new PlanNodeId("sales");
        PlanNodeId orders = new PlanNodeId("orders");
        PlanNodeId orderJoin = new PlanNodeId("order_join");
        // the sales wait for the filter of 100k of their 100M orders, and the orders for the filter of 60 of their 1800 dates
        Benefit orderBenefit = new Benefit(ImmutableList.of(new FilterEstimate(orderFilter, 1e5, ImmutableMap.of(new Symbol(BIGINT, "sales_order"), 1e8), ImmutableMap.of(new Symbol(BIGINT, "sales_order"), 1e8), Double.POSITIVE_INFINITY)), 1e8, 1e11);
        Benefit dateBenefit = new Benefit(ImmutableList.of(new FilterEstimate(dateFilter, 60, ImmutableMap.of(new Symbol(BIGINT, "order_date"), 1800.0), ImmutableMap.of(new Symbol(BIGINT, "order_date"), 1800.0), Double.POSITIVE_INFINITY)), 1e3, 1e9);
        Classification classification = new Classification(
                ImmutableList.of(
                        new ScanPath(sales, orderJoin, ImmutableSet.of(orderFilter), PathClass.BLOCKING, Optional.of(orderBenefit), DynamicFilterWaitTier.BENEFICIAL),
                        new ScanPath(orders, new PlanNodeId("date_join"), ImmutableSet.of(dateFilter), PathClass.STREAMING, Optional.of(dateBenefit), DynamicFilterWaitTier.STREAMING)),
                ImmutableMap.of(orderJoin, ImmutableSet.of(orders)),
                0.5);
        QueryId queryId = new QueryId("query");
        StageId stageId = new StageId(queryId, 0);
        Set<DynamicFilterId> dynamicFilters = ImmutableSet.of(orderFilter, dateFilter);
        dynamicFilterService.registerQuery(queryId, ADAPTIVE_WAIT_SESSION, dynamicFilters, dynamicFilters, ImmutableSet.of(), classification);
        dynamicFilterService.stageCannotScheduleMoreTasks(stageId, 0, 1);

        // while the date filter is pending, and once it turned out selective
        LazyDynamicFilter lazyDynamicFilter = lazyDynamicFilter(dynamicFilterService, queryId, sales, orderFilter);
        assertThat(lazyDynamicFilter.buildCutDown().getAsBoolean()).isTrue();
        dynamicFilterService.addTaskDynamicFilters(new TaskId(stageId, 0, 0), ImmutableMap.of(dateFilter, singleValue(INTEGER, 1L)));
        assertThat(lazyDynamicFilter.buildCutDown().getAsBoolean()).isTrue();

        // not once it collected too many values
        dynamicFilterService.registerQueryRetry(queryId, 1);
        dynamicFilterService.stageCannotScheduleMoreTasks(stageId, 1, 1);
        lazyDynamicFilter = lazyDynamicFilter(dynamicFilterService, queryId, sales, orderFilter);
        dynamicFilterService.addTaskDynamicFilters(new TaskId(stageId, 0, 1), ImmutableMap.of(dateFilter, Domain.all(INTEGER)));
        assertThat(lazyDynamicFilter.buildCutDown().getAsBoolean()).isFalse();

        // nor when it is not collected, as its fragment was replaced by a shared one after the classification
        QueryId sharedQueryId = new QueryId("shared");
        dynamicFilterService.registerQuery(sharedQueryId, ADAPTIVE_WAIT_SESSION, ImmutableSet.of(orderFilter), ImmutableSet.of(orderFilter), ImmutableSet.of(), classification);
        assertThat(lazyDynamicFilter(dynamicFilterService, sharedQueryId, sales, orderFilter).buildCutDown().getAsBoolean()).isFalse();
    }

    @Test
    public void testGatedDecisionFromPlan()
    {
        // TPC-DS q23, where the customer filter gates the build of the item join
        Plan plan = TestDynamicFilterWaitClassifier.storeSalesPlan();
        PlanNodeId storeSales = searchFrom(plan.getRoot())
                .where(node -> node instanceof TableScanNode && node.getOutputSymbols().contains(new Symbol(BIGINT, "store_item")))
                .findOnlyElement()
                .getId();
        DynamicFilterId itemFilter = new DynamicFilterId("item");
        PlanFragment fragment = new PlanFragment(
                new PlanFragmentId("fragment"),
                plan.getRoot(),
                ImmutableSet.of(),
                FIXED_HASH_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(),
                new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), ImmutableList.of()),
                OptionalInt.empty(),
                plan.getStatsAndCosts(),
                ImmutableList.of(),
                ImmutableMap.of());
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        dynamicFilterService.registerQuery(ADAPTIVE_WAIT_SESSION, plan.getRoot(), plan.getStatsAndCosts(), new SubPlan(fragment, ImmutableList.of()));
        QueryId queryId = ADAPTIVE_WAIT_SESSION.getQueryId();
        LazyDynamicFilter lazyDynamicFilter = lazyDynamicFilter(dynamicFilterService, queryId, storeSales, itemFilter);
        assertThat(lazyDynamicFilter.tier()).isEqualTo(DynamicFilterWaitTier.CONDITIONAL);
        assertThat(lazyDynamicFilter.decided()).isNotDone();

        // a gate abandoned by a stage that ended without tasks reduces nothing
        dynamicFilterService.abandonStageDynamicFilters(queryId, 0, fragment.getId());
        assertThat(getFutureValue(lazyDynamicFilter.decided())).isEqualTo(DynamicFilterWaitTier.CONNECTOR_BUDGET);

        // a probe below the floor for gated paths waits like any blocking path
        Session highFloor = Session.builder(ADAPTIVE_WAIT_SESSION)
                .setSystemProperty(DYNAMIC_FILTERING_GATED_MIN_PROBE_WORK, "1TB")
                .build();
        dynamicFilterService = createDynamicFilterService();
        dynamicFilterService.registerQuery(highFloor, plan.getRoot(), plan.getStatsAndCosts(), new SubPlan(fragment, ImmutableList.of()));
        assertThat(lazyDynamicFilter(dynamicFilterService, queryId, storeSales, itemFilter).tier()).isEqualTo(DynamicFilterWaitTier.CONNECTOR_BUDGET);
    }

    private static LazyDynamicFilter lazyDynamicFilter(DynamicFilterService dynamicFilterService, QueryId queryId, PlanNodeId scan, DynamicFilterId filterId)
    {
        Symbol symbol = new Symbol(INTEGER, "column");
        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                scan,
                ImmutableList.of(new DynamicFilters.Descriptor(filterId, symbol.toSymbolReference())),
                ImmutableMap.of(symbol, new TestingColumnHandle("column")));
        return getOnlyElement(((AdaptiveDynamicFilter) dynamicFilter).lazyDynamicFilters());
    }

    private static void assertAbandonStageDynamicFilters(Session querySession, int queryAttempt, int abandonedAttempt, boolean collectedFirst, boolean adaptive, Optional<Resolution> resolution)
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        DynamicFilterId filterId = new DynamicFilterId("df");
        PlanFragment fragment = createPlan(filterId, FIXED_HASH_DISTRIBUTION, REPARTITION);
        dynamicFilterService.registerQuery(querySession, fragment.getRoot(), StatsAndCosts.empty(), new SubPlan(fragment, ImmutableList.of()));
        QueryId queryId = querySession.getQueryId();
        for (int attempt = 1; attempt <= queryAttempt; attempt++) {
            dynamicFilterService.registerQueryRetry(queryId, attempt);
        }
        Symbol symbol = new Symbol(VARCHAR, "column");
        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                getOnlyElement(fragment.getPartitionedSources()),
                ImmutableList.of(new DynamicFilters.Descriptor(filterId, symbol.toSymbolReference())),
                ImmutableMap.of(symbol, new TestingColumnHandle("column")));
        assertThat(dynamicFilter instanceof AdaptiveDynamicFilter).isEqualTo(adaptive);

        Domain domain = singleValue(VARCHAR, utf8Slice("value"));
        Optional<Duration> collectionDuration = Optional.empty();
        if (collectedFirst) {
            StageId stageId = new StageId(queryId, 0);
            dynamicFilterService.stageCannotScheduleMoreTasks(stageId, queryAttempt, 3);
            for (int partitionId = 0; partitionId < 3; partitionId++) {
                dynamicFilterService.addTaskDynamicFilters(new TaskId(stageId, partitionId, queryAttempt), ImmutableMap.of(filterId, domain));
            }
            collectionDuration = getOnlyElement(dynamicFilterService.getDynamicFilteringStats(queryId).getDynamicFilterDomainStats()).getCollectionDuration();
            assertThat(collectionDuration).isPresent();
        }

        dynamicFilterService.abandonStageDynamicFilters(queryId, abandonedAttempt, fragment.getId());

        if (resolution.isEmpty()) {
            assertThat(dynamicFilterService.getSummary(queryId, filterId)).isEmpty();
            assertThat(dynamicFilter.isAwaitable()).isTrue();
            if (dynamicFilter instanceof AdaptiveDynamicFilter adaptiveDynamicFilter) {
                assertThat(getOnlyElement(adaptiveDynamicFilter.lazyDynamicFilters()).resolved()).isNotDone();
            }
            return;
        }
        LazyDynamicFilter lazyDynamicFilter = getOnlyElement(((AdaptiveDynamicFilter) dynamicFilter).lazyDynamicFilters());
        assertThat(getFutureValue(lazyDynamicFilter.resolved())).isEqualTo(resolution.orElseThrow());
        if (resolution.orElseThrow() == Resolution.COLLECTED) {
            assertThat(dynamicFilterService.getSummary(queryId, filterId)).contains(domain);
            assertThat(getOnlyElement(dynamicFilterService.getDynamicFilteringStats(queryId).getDynamicFilterDomainStats()).getCollectionDuration()).isEqualTo(collectionDuration);
            return;
        }
        assertThat(dynamicFilterService.getSummary(queryId, filterId)).contains(Domain.all(VARCHAR));
        // the scan sits directly on the probe side of the join producing the filter
        assertThat(lazyDynamicFilter.tier()).isEqualTo(DynamicFilterWaitTier.STREAMING);
    }

    private static LazyDynamicFilter getOnlyLazyDynamicFilter(DynamicFilterService dynamicFilterService, QueryId queryId, PlanFragment fragment, DynamicFilterId filterId)
    {
        Symbol symbol = new Symbol(VARCHAR, "column");
        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                getOnlyElement(fragment.getPartitionedSources()),
                ImmutableList.of(new DynamicFilters.Descriptor(filterId, symbol.toSymbolReference())),
                ImmutableMap.of(symbol, new TestingColumnHandle("column")));
        return getOnlyElement(((AdaptiveDynamicFilter) dynamicFilter).lazyDynamicFilters());
    }

    private static boolean isStageSchedulingNeededToCollectDynamicFilters(PlanFragment stage, PlanFragment... otherStages)
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        List<SubPlan> children = Stream.of(otherStages)
                .map(otherStage -> new SubPlan(otherStage, ImmutableList.of()))
                .collect(toImmutableList());
        dynamicFilterService.registerQuery(session, stage.getRoot(), StatsAndCosts.empty(), new SubPlan(stage, children));
        return dynamicFilterService.isStageSchedulingNeededToCollectDynamicFilters(session.getQueryId(), stage);
    }

    private static DynamicFilterService createDynamicFilterService()
    {
        return new DynamicFilterService(
                PLANNER_CONTEXT.getMetadata(),
                PLANNER_CONTEXT.getFunctionManager(),
                PLANNER_CONTEXT.getTypeManager(),
                new DynamicFilterConfig());
    }

    private static PlanFragment createPlan(DynamicFilterId dynamicFilterId, PartitioningHandle stagePartitioning, ExchangeNode.Type exchangeType)
    {
        return createPlan(dynamicFilterId, dynamicFilterId, stagePartitioning, exchangeType);
    }

    private static PlanFragment createPlan(
            DynamicFilterId consumedDynamicFilterId,
            DynamicFilterId producedDynamicFilterId,
            PartitioningHandle stagePartitioning,
            ExchangeNode.Type exchangeType)
    {
        return createPlan(new PlanFragmentId("plan_id"), consumedDynamicFilterId, producedDynamicFilterId, stagePartitioning, exchangeType);
    }

    private static PlanFragment createPlan(
            PlanFragmentId fragmentId,
            DynamicFilterId consumedDynamicFilterId,
            DynamicFilterId producedDynamicFilterId,
            PartitioningHandle stagePartitioning,
            ExchangeNode.Type exchangeType)
    {
        Symbol symbol = new Symbol(VARCHAR, "column");
        Symbol buildSymbol = new Symbol(VARCHAR, "buildColumn");

        PlanNodeId tableScanNodeId = new PlanNodeId("plan_id");
        TableScanNode tableScan = new TableScanNode(
                tableScanNodeId,
                TEST_TABLE_HANDLE,
                ImmutableList.of(symbol),
                ImmutableMap.of(symbol, new TestingMetadata.TestingColumnHandle("column")),
                TupleDomain.all(),
                Optional.empty(),
                false,
                Optional.empty());
        FilterNode filterNode = new FilterNode(
                new PlanNodeId("filter_node_id"),
                tableScan,
                createDynamicFilterExpression(createTestingMetadataManager(), getCharVarcharCoercion(TEST_SESSION), consumedDynamicFilterId, VARCHAR, symbol.toSymbolReference()));

        RemoteSourceNode remote = new RemoteSourceNode(new PlanNodeId("remote_id"), new PlanFragmentId("plan_fragment_id"), ImmutableList.of(buildSymbol), Optional.empty(), exchangeType, RetryPolicy.NONE);
        return new PlanFragment(
                fragmentId,
                new JoinNode(
                        new PlanNodeId("join_id"),
                        INNER,
                        filterNode,
                        remote,
                        ImmutableList.of(),
                        tableScan.getOutputSymbols(),
                        remote.getOutputSymbols(),
                        false,
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        ImmutableMap.of(producedDynamicFilterId, buildSymbol),
                        Optional.empty()),
                ImmutableSet.of(symbol),
                stagePartitioning,
                OptionalInt.empty(),
                ImmutableList.of(tableScanNodeId),
                new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), ImmutableList.of(symbol)),
                OptionalInt.empty(),
                StatsAndCosts.empty(),
                ImmutableList.of(),
                ImmutableMap.of());
    }
}
