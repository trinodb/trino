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
package io.trino.sql.planner.optimizations;

import com.google.common.collect.ConcurrentHashMultiset;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Multiset;
import io.trino.Session;
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.cost.CostComparator;
import io.trino.execution.warnings.WarningCollector;
import io.trino.operator.RetryPolicy;
import io.trino.spi.connector.BucketFunction;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorBucketNodeMap;
import io.trino.spi.connector.ConnectorNodePartitioningProvider;
import io.trino.spi.connector.ConnectorPartitioningHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTablePartitioning;
import io.trino.spi.connector.ConnectorTableProperties;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.expression.Constant;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import io.trino.sql.planner.OptimizerConfig;
import io.trino.sql.planner.OptimizerConfig.JoinDistributionType;
import io.trino.sql.planner.OptimizerConfig.JoinReorderingStrategy;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.RuleStatsRecorder;
import io.trino.sql.planner.iterative.IterativeOptimizer;
import io.trino.sql.planner.iterative.rule.DetermineJoinDistributionType;
import io.trino.sql.planner.iterative.rule.DetermineSemiJoinDistributionType;
import io.trino.sql.planner.iterative.rule.DetermineTableScanNodePartitioning;
import io.trino.sql.planner.iterative.rule.ImplementOffset;
import io.trino.sql.planner.iterative.rule.MergeUnion;
import io.trino.sql.planner.iterative.rule.PruneApplyCorrelation;
import io.trino.sql.planner.iterative.rule.RemoveRedundantIdentityProjections;
import io.trino.sql.planner.iterative.rule.TransformUncorrelatedInPredicateSubqueryToSemiJoin;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.sanity.PlanSanityChecker;
import io.trino.testing.PlanTester;
import io.trino.tracing.TracingConnectorMetadata;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.ToIntFunction;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.SystemSessionProperties.COLOCATED_JOIN;
import static io.trino.SystemSessionProperties.DISTRIBUTED_SORT;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.IGNORE_DOWNSTREAM_PREFERENCES;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.SystemSessionProperties.USE_EXACT_PARTITIONING;
import static io.trino.SystemSessionProperties.USE_TABLE_SCAN_NODE_PARTITIONING;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.spi.connector.ConnectorBucketNodeMap.createBucketNodeMap;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Plans queries against a mock connector that records calls and supplies bucketed tables.
 * Plan tests that need only ordinary tables belong in TestAddExchangesPlans.
 */
final class TestAddExchanges
{
    private static final String PUSHDOWN_TABLE_PREFIX = "pushdown_";
    private static final ColumnHandle K0_COLUMN = new MockConnectorColumnHandle("k0", BIGINT);
    private static final ColumnHandle K1_COLUMN = new MockConnectorColumnHandle("k1", BIGINT);

    @Test
    void testSingleNodeSortPlansChildOnce()
    {
        ConnectorCalls calls = new ConnectorCalls();
        try (PlanTester planTester = createPlanTester(calls)) {
            @Language("SQL") String query = "SELECT k0, k1, v FROM mock.s.t0 WHERE v > 0 ORDER BY k0";

            Session nonDistributedSortSession = Session.builder(planTester.getDefaultSession())
                    .setSystemProperty(DISTRIBUTED_SORT, "false")
                    .build();
            Plan nonDistributedPlan = planThroughAddExchanges(planTester, nonDistributedSortSession, query, calls);
            assertThat(calls.applyFilter).containsExactly("t0");
            assertThat(searchFrom(nonDistributedPlan.getRoot())
                    .where(node -> node instanceof SortNode sort && !sort.isPartial())
                    .count()).isEqualTo(1);
            assertThat(searchFrom(nonDistributedPlan.getRoot())
                    .where(node -> node instanceof ExchangeNode exchange && exchange.getScope() == REMOTE && exchange.getType() == GATHER)
                    .count()).isEqualTo(1);

            Session taskRetrySession = Session.builder(planTester.getDefaultSession())
                    .setSystemProperty(RETRY_POLICY, RetryPolicy.TASK.name())
                    .build();
            Plan taskRetryPlan = planThroughAddExchanges(planTester, taskRetrySession, query, calls);
            assertThat(calls.applyFilter).containsExactly("t0");
            assertThat(searchFrom(taskRetryPlan.getRoot())
                    .where(node -> node instanceof SortNode sort && !sort.isPartial())
                    .count()).isEqualTo(1);
        }
    }

    @Test
    void testNestedDistributedSortTraversesChildLinearly()
    {
        ConnectorCalls calls = new ConnectorCalls();
        try (PlanTester planTester = createPlanTester(calls)) {
            String query = buildNestedSortQuery(12);
            Plan plan = planThroughAddExchanges(planTester, planTester.getDefaultSession(), query, calls);

            assertThat(calls.applyFilter).containsExactly("t0");
            assertThat(searchFrom(plan.getRoot())
                    .where(node -> node instanceof SortNode sort && sort.isPartial())
                    .count()).isEqualTo(12);

            assertValidDistributedPlan(planTester, planTester.getDefaultSession(), query);
        }
    }

    @Test
    void testUnionPushesConcretePartitioningToBranches()
    {
        ConnectorCalls calls = new ConnectorCalls();
        try (PlanTester planTester = createPlanTester(calls)) {
            // The first source supplies a handle. Only the last table can use it.
            @Language("SQL") String bucketedFirst =
                    """
                    SELECT k0, sum(v) FROM (
                        SELECT k0, v FROM mock.s.bucketed_k0 WHERE v > 0
                        UNION ALL
                        SELECT k0, v FROM mock.s.t0 WHERE v > 0
                        UNION ALL
                        SELECT k0, v FROM mock.s.concrete_k0 WHERE v > 0
                    ) GROUP BY k0
                    """;
            Plan planFirst = planThroughAddExchanges(planTester, planTester.getDefaultSession(), bucketedFirst, calls);
            assertThat(calls.applyFilter).containsExactlyInAnyOrder("bucketed_k0", "t0", "concrete_k0");
            assertThat(calls.applyPartitioning).containsExactlyInAnyOrder("bucketed_k0", "t0", "concrete_k0");
            assertUnionPartitioningMatches(planFirst, TestPartitioningHandle.BUCKET_K0);

            // The first table requires a handle supplied by the second source.
            // Applying it through the projection must not repeat filter pushdown.
            @Language("SQL") String concreteOnlyFirst =
                    """
                    SELECT k0, sum(v) FROM (
                        SELECT k0, v + 1 AS v FROM mock.s.concrete_k0 WHERE v > 0
                        UNION ALL
                        SELECT k0, v FROM mock.s.bucketed_k0 WHERE v > 0
                    ) GROUP BY k0
                    """;
            Plan planConcreteFirst = planThroughAddExchanges(planTester, planTester.getDefaultSession(), concreteOnlyFirst, calls);
            assertThat(calls.applyFilter).containsExactlyInAnyOrder("concrete_k0", "bucketed_k0");
            assertThat(calls.applyPartitioning).containsExactlyInAnyOrder("concrete_k0", "bucketed_k0", "concrete_k0");
            assertThat(remoteRepartitions(planConcreteFirst.getRoot())).isEmpty();
            assertThat(scannedTableNames(planConcreteFirst)).containsExactlyInAnyOrder("concrete_k0_active", "bucketed_k0");

            // A connector can also supply a partitioning for the requested columns.
            @Language("SQL") String partitionedSecond = "SELECT k0, sum(v) FROM (SELECT k0, v FROM mock.s.t0 UNION ALL SELECT k0, v FROM mock.s.partitionable_k0) GROUP BY k0";
            Plan partitionedPlan = planThroughAddExchanges(planTester, planTester.getDefaultSession(), partitionedSecond, calls);
            assertThat(calls.applyPartitioning.count("partitionable_k0")).isEqualTo(1);
            assertUnionPartitioningMatches(partitionedPlan, TestPartitioningHandle.APPLY_K0);
        }
    }

    @Test
    void testUnionPartitioningThroughAggregationAndWindow()
    {
        try (PlanTester planTester = createPlanTester(new ConnectorCalls())) {
            Session session = planTester.getDefaultSession();
            Session exactSession = Session.builder(session)
                    .setSystemProperty(USE_EXACT_PARTITIONING, "true")
                    .build();
            Session ignoreDownstreamSession = Session.builder(session)
                    .setSystemProperty(IGNORE_DOWNSTREAM_PREFERENCES, "true")
                    .build();
            for (String source : ImmutableList.of(
                    "SELECT k0, count(*) AS v FROM mock.s.concrete_k0 GROUP BY k0, k1",
                    "SELECT k0, rank() OVER (PARTITION BY k0, k1 ORDER BY v) AS v FROM mock.s.concrete_k0",
                    "SELECT k0, row_number() OVER (PARTITION BY k0, k1) AS v FROM mock.s.concrete_k0",
                    "SELECT k0, v FROM (SELECT k0, row_number() OVER (PARTITION BY k0, k1 ORDER BY v) AS v FROM mock.s.concrete_k0) WHERE v <= 5")) {
                @Language("SQL") String query = "SELECT k0, sum(v) FROM (" + source + " UNION ALL SELECT k0, v FROM mock.s.bucketed_k0) GROUP BY k0";
                Plan plan = planFullDistributed(planTester, session, query);
                assertThat(remoteRepartitions(plan.getRoot())).as(source).isEmpty();
                assertThat(scannedTableNames(plan)).as(source).containsExactlyInAnyOrder("concrete_k0_active", "bucketed_k0");
                // Without the exchange, a partial ranking would only add work.
                assertThat(searchFrom(plan.getRoot())
                        .where(node -> node instanceof TopNRankingNode ranking && ranking.isPartial())
                        .count()).as(source).isZero();

                // Both settings require the inner operator to be partitioned on all its keys.
                for (Session allKeysSession : ImmutableList.of(exactSession, ignoreDownstreamSession)) {
                    List<ExchangeNode> exchanges = remoteRepartitions(planFullDistributed(planTester, allKeysSession, query).getRoot());
                    assertThat(exchanges).as(source)
                            .extracting(exchange -> exchange.getPartitioningScheme().getPartitioning().getHandle().getConnectorHandle())
                            .containsExactly(TestPartitioningHandle.BUCKET_K0, FIXED_HASH_DISTRIBUTION.getConnectorHandle());
                    assertThat(exchanges).as(source)
                            .extracting(TestAddExchanges::partitioningColumns)
                            .containsExactly(ImmutableList.of(K0_COLUMN), ImmutableList.of(K0_COLUMN, K1_COLUMN));
                }
            }

            // The union key is an aggregate output, so the scan cannot supply it.
            Plan aggregateKeyPlan = planFullDistributed(
                    planTester,
                    session,
                    "SELECT k0, sum(v) FROM (SELECT min(k0) AS k0, count(*) AS v FROM mock.s.concrete_k0 GROUP BY k1 UNION ALL SELECT k0, v FROM mock.s.bucketed_k0) GROUP BY k0");
            assertThat(remoteRepartitions(aggregateKeyPlan.getRoot())).hasSize(2);
        }
    }

    @Test
    void testNestedUnionPartitioningUsesOutputColumns()
    {
        try (PlanTester planTester = createPlanTester(new ConnectorCalls())) {
            // k1 is constant only in the second source. Bucketing on it cannot satisfy GROUP BY k0.
            @Language("SQL") String constantBucketedQuery =
                    """
                    SELECT k0, min(k1) AS k1, sum(v) AS v FROM (
                        SELECT k0, k1, v FROM mock.s.t1
                        UNION ALL
                        SELECT k0, k1, v FROM mock.s.bucketed_k1 WHERE k1 = 1
                    ) GROUP BY k0
                    """;
            Session session = planTester.getDefaultSession();
            @Language("SQL") String nestedConstant = "SELECT k0, min(k1), sum(v) FROM (" + constantBucketedQuery + " UNION ALL SELECT k0, k1, v FROM mock.s.t0) GROUP BY k0";
            List<ColumnHandle> key = ImmutableList.of(K0_COLUMN);
            assertHashRepartitions(planFullDistributed(planTester, session, constantBucketedQuery).getRoot(), false, ImmutableList.of(key, key));
            assertHashRepartitions(planFullDistributed(planTester, session, nestedConstant).getRoot(), false, ImmutableList.of(key, key, key));

            // A single bucket column duplicated in the second source cannot supply both exact keys.
            @Language("SQL") String duplicateColumnQuery =
                    """
                    SELECT k0, k1, sum(v) AS v FROM (
                        SELECT k0, k1, v FROM mock.s.t1
                        UNION ALL
                        SELECT k0, k0, v FROM mock.s.bucketed_k0
                    ) GROUP BY k0, k1
                    """;
            Session exactSession = Session.builder(session)
                    .setSystemProperty(USE_EXACT_PARTITIONING, "true")
                    .build();
            @Language("SQL") String nestedDuplicate = "SELECT k0, k1, sum(v) FROM (" + duplicateColumnQuery + " UNION ALL SELECT k0, k1, v FROM mock.s.t0) GROUP BY k0, k1";
            List<ColumnHandle> keys = ImmutableList.of(K0_COLUMN, K1_COLUMN);
            List<ColumnHandle> repeated = ImmutableList.of(K0_COLUMN, K0_COLUMN);
            assertHashRepartitions(planFullDistributed(planTester, exactSession, duplicateColumnQuery).getRoot(), false, ImmutableList.of(keys, repeated));
            assertHashRepartitions(planFullDistributed(planTester, exactSession, nestedDuplicate).getRoot(), false, ImmutableList.of(keys, repeated, keys));
        }
    }

    @Test
    void testLayeredUnionGroupByAvoidsExponentialReplanning()
    {
        ConnectorCalls calls = new ConnectorCalls();
        try (PlanTester planTester = createPlanTester(calls)) {
            Session session = planTester.getDefaultSession();
            LayeredUnion disjoint = buildDisjointUnion(15);
            planThroughAddExchanges(planTester, session, disjoint.sql(), calls);
            assertEqualsIgnoreOrder(calls.applyFilter, disjoint.tables());
            assertEqualsIgnoreOrder(calls.applyPartitioning, disjoint.tables());
            assertValidDistributedPlan(planTester, session, disjoint.sql());

            LayeredUnion sameKey = buildLayeredUnion(15, 4, (_, union) -> "SELECT k0, min(k1) AS k1, sum(v) AS v FROM (" + union + ") GROUP BY k0");
            planThroughAddExchanges(planTester, session, sameKey.sql(), calls);
            assertEqualsIgnoreOrder(calls.applyFilter, sameKey.tables());
            // Only the innermost union requests columns from scans. MetadataManager rejects the later
            // system hash partitioning requests before they reach the connector.
            assertThat(calls.applyPartitioning).containsExactlyInAnyOrder("t0", "t1_1", "t1_2", "t1_3");
        }
    }

    @Test
    void testOverlappingGroupingKeys()
    {
        ConnectorCalls calls = new ConnectorCalls();
        try (PlanTester planTester = createPlanTester(calls)) {
            int depth = 10;
            LayeredUnion overlapping = buildLayeredUnion(depth, 2, (level, union) -> {
                if (level == depth) {
                    return "SELECT k0, sum(v) AS v FROM (" + union + ") GROUP BY k0";
                }
                return "SELECT k0, k1, sum(v) AS v FROM (" + union + ") GROUP BY k0, k1";
            });

            // The outer preference for k0 propagates through each inner GROUP BY k0, k1.
            Session session = planTester.getDefaultSession();
            Plan plan = planThroughAddExchanges(planTester, session, overlapping.sql(), calls);
            assertEqualsIgnoreOrder(calls.applyFilter, overlapping.tables());
            assertThat(remoteRepartitions(plan.getRoot()))
                    .isNotEmpty()
                    .allSatisfy(exchange -> assertThat(partitioningColumns(exchange)).containsExactly(K0_COLUMN));

            Session exactSession = Session.builder(session)
                    .setSystemProperty(USE_EXACT_PARTITIONING, "true")
                    .build();
            planThroughAddExchanges(planTester, exactSession, overlapping.sql(), calls);
            assertEqualsIgnoreOrder(calls.applyFilter, overlapping.tables());
            assertValidDistributedPlan(planTester, exactSession, overlapping.sql());
        }
    }

    @Test
    void testLayeredUnionJoinAvoidsExponentialReplanning()
    {
        ConnectorCalls calls = new ConnectorCalls();
        try (PlanTester planTester = createPlanTester(calls)) {
            LayeredUnion joins = buildLayeredUnion(12, 2, (level, union) -> {
                String key = (level % 2 == 1) ? "k0" : "k1";
                return "SELECT a.k0, a.k1, a.v + b.v AS v FROM (" + union + ") a JOIN mock.s.dim" + level + " b ON a." + key + " = b." + key;
            });
            planThroughAddExchanges(planTester, planTester.getDefaultSession(), joins.sql(), calls);
            assertEqualsIgnoreOrder(calls.applyFilter, joins.tables());
            assertEqualsIgnoreOrder(calls.applyPartitioning, joins.tables());
            assertValidDistributedPlan(planTester, planTester.getDefaultSession(), joins.sql());
        }
    }

    @Test
    void testLayeredUnionSemiJoinPreservesReplicatedNulls()
    {
        ConnectorCalls calls = new ConnectorCalls();
        try (PlanTester planTester = createPlanTester(calls)) {
            LayeredUnion filteringUnion = buildDisjointUnion(8);
            @Language("SQL") String query = "SELECT k0, k1, v FROM mock.s.probe WHERE k0 NOT IN (SELECT k0 FROM (" + filteringUnion.sql() + "))";

            Plan plan = planThroughAddExchanges(planTester, planTester.getDefaultSession(), query, calls);
            assertEqualsIgnoreOrder(calls.applyFilter, filteringUnion.tables());
            SemiJoinNode semiJoin = onlySemiJoin(plan);
            assertThat(semiJoin.getFilteringSource()).isInstanceOfSatisfying(ExchangeNode.class, exchange ->
                    assertThat(exchange.getPartitioningScheme().isReplicateNullsAndAny()).isTrue());

            // With a union directly under the semi-join, each branch must replicate nulls.
            Plan directPlan = planFullDistributed(planTester, planTester.getDefaultSession(),
                    """
                    SELECT k0, v FROM mock.s.probe
                    WHERE k0 NOT IN (
                        SELECT k0 FROM mock.s.t0 WHERE v > 0
                        UNION ALL
                        SELECT k0 FROM mock.s.t1 WHERE v > 0
                    )
                    """);
            List<ColumnHandle> key = ImmutableList.of(K0_COLUMN);
            assertHashRepartitions(onlySemiJoin(directPlan).getFilteringSource(), true, ImmutableList.of(key, key));

            assertValidDistributedPlan(planTester, planTester.getDefaultSession(), query);
        }
    }

    @Test
    void testSemiJoinWithUnionOnBothSides()
    {
        try (PlanTester planTester = createPlanTester(new ConnectorCalls())) {
            Session session = Session.builder(planTester.getDefaultSession())
                    .setSystemProperty(COLOCATED_JOIN, "false")
                    .build();
            Plan plan = planFullDistributed(planTester, session,
                    """
                    SELECT k0, v FROM (
                        SELECT k0, v FROM mock.s.bucketed_k0
                        UNION ALL
                        SELECT k0, v FROM mock.s.bucketed_k0
                    )
                    WHERE k0 NOT IN (SELECT k0 FROM mock.s.t0 UNION ALL SELECT k0 FROM mock.s.t1)
                    """);
            SemiJoinNode semiJoin = onlySemiJoin(plan);
            List<ColumnHandle> key = ImmutableList.of(K0_COLUMN);
            assertHashRepartitions(semiJoin.getSource(), false, ImmutableList.of(key, key));
            assertHashRepartitions(semiJoin.getFilteringSource(), true, ImmutableList.of(key, key));
        }
    }

    @Test
    void testWideUnionFilteredScansApplyFilterOnce()
    {
        ConnectorCalls calls = new ConnectorCalls();
        try (PlanTester planTester = createPlanTester(calls)) {
            // The mock returns a new table handle and leaves the filter for Trino to evaluate.
            List<String> tables = IntStream.range(0, 10).mapToObj(index -> PUSHDOWN_TABLE_PREFIX + index).collect(toImmutableList());
            String union = tables.stream()
                    .map(table -> "SELECT k0, v FROM mock.s." + table + " WHERE v % 3 = 1")
                    .collect(joining(" UNION ALL "));
            @Language("SQL") String query = "SELECT k0, sum(v) FROM (" + union + ") GROUP BY k0";
            Plan plan = planThroughAddExchanges(planTester, planTester.getDefaultSession(), query, calls);
            assertEqualsIgnoreOrder(calls.applyFilter, tables);
            assertEqualsIgnoreOrder(scannedTableNames(plan), tables.stream().map(table -> table + "_pushed").collect(toImmutableList()));
        }
    }

    private static List<String> scannedTableNames(Plan plan)
    {
        return searchFrom(plan.getRoot()).where(TableScanNode.class::isInstance).findAll().stream()
                .map(TableScanNode.class::cast)
                .map(scan -> ((MockConnectorTableHandle) scan.getTable().connectorHandle()).getTableName().getTableName())
                .collect(toImmutableList());
    }

    private static SemiJoinNode onlySemiJoin(Plan plan)
    {
        SemiJoinNode semiJoin = (SemiJoinNode) searchFrom(plan.getRoot()).where(SemiJoinNode.class::isInstance).findOnlyElement();
        assertThat(semiJoin.getDistributionType()).contains(SemiJoinNode.DistributionType.PARTITIONED);
        return semiJoin;
    }

    private static void assertUnionPartitioningMatches(Plan plan, ConnectorPartitioningHandle expectedHandle)
    {
        UnionNode union = (UnionNode) searchFrom(plan.getRoot()).where(UnionNode.class::isInstance).findOnlyElement();
        assertThat(remoteRepartitions(plan.getRoot())).singleElement().satisfies(exchange -> {
            assertThat(union.getSources()).contains(exchange);
            assertThat(exchange.getPartitioningScheme().getPartitioning().getHandle().getConnectorHandle()).isEqualTo(expectedHandle);
            assertThat(partitioningColumns(exchange)).containsExactly(K0_COLUMN);
        });
    }

    private static void assertHashRepartitions(PlanNode node, boolean replicateNullsAndAny, List<List<ColumnHandle>> expectedKeys)
    {
        assertThat(remoteRepartitions(node)).zipSatisfy(expectedKeys, (exchange, keys) -> {
            assertThat(exchange.getPartitioningScheme().getPartitioning().getHandle()).isEqualTo(FIXED_HASH_DISTRIBUTION);
            assertThat(exchange.getPartitioningScheme().isReplicateNullsAndAny()).isEqualTo(replicateNullsAndAny);
            assertThat(partitioningColumns(exchange)).containsExactlyElementsOf(keys);
        });
    }

    private static List<ColumnHandle> partitioningColumns(ExchangeNode exchange)
    {
        // Each exchange must be below the union, with a single scan supplying its keys.
        TableScanNode scan = (TableScanNode) searchFrom(exchange).where(TableScanNode.class::isInstance).findOnlyElement();
        return exchange.getPartitioningScheme().getPartitioning().getArguments().stream()
                .map(argument -> scan.getAssignments().get(argument.getColumn()))
                .collect(toImmutableList());
    }

    private static List<ExchangeNode> remoteRepartitions(PlanNode node)
    {
        return searchFrom(node)
                .where(source -> source instanceof ExchangeNode exchange && exchange.getScope() == REMOTE && exchange.getType() == REPARTITION)
                .findAll()
                .stream()
                .map(ExchangeNode.class::cast)
                .collect(toImmutableList());
    }

    private static Plan planThroughAddExchanges(PlanTester planTester, Session session, @Language("SQL") String sql, ConnectorCalls calls)
    {
        return planTester.inTransaction(session, transactionSession -> {
            // Prepare the inputs required by AddExchanges. Leave predicate pushdown to
            // AddExchanges so that repeated visits to a scan are visible to the connector.
            CostComparator costComparator = new CostComparator(new OptimizerConfig());
            List<PlanOptimizer> optimizers = ImmutableList.of(
                    new IterativeOptimizer(
                            "PreAddExchanges",
                            planTester.getPlannerContext(),
                            new RuleStatsRecorder(),
                            planTester.getStatsCalculator(),
                            planTester.getCostCalculator(),
                            ImmutableSet.of(
                                    new ImplementOffset(planTester.getPlannerContext().getMetadata()),
                                    new MergeUnion(),
                                    new RemoveRedundantIdentityProjections(),
                                    new PruneApplyCorrelation(),
                                    new TransformUncorrelatedInPredicateSubqueryToSemiJoin(),
                                    new DetermineJoinDistributionType(costComparator, planTester.getTaskCountEstimator()),
                                    new DetermineSemiJoinDistributionType(costComparator, planTester.getTaskCountEstimator()),
                                    new DetermineTableScanNodePartitioning(
                                            planTester.getPlannerContext().getMetadata(),
                                            planTester.getNodePartitioningManager(),
                                            planTester.getTaskCountEstimator()))),
                    new UnaliasSymbolReferences(),
                    (plan, _) -> {
                        calls.reset();
                        return plan;
                    },
                    new AddExchanges(
                            planTester.getPlannerContext(),
                            planTester.getStatsCalculator(),
                            planTester.getTaskCountEstimator(),
                            planTester.getNodePartitioningManager()));

            Plan plan = planTester.createPlan(
                    transactionSession,
                    sql,
                    optimizers,
                    OPTIMIZED,
                    WarningCollector.NOOP,
                    createPlanOptimizersStatsCollector());
            PlanSanityChecker.DISTRIBUTED_PLAN_SANITY_CHECKER.validateIntermediatePlan(
                    plan.getRoot(),
                    transactionSession,
                    planTester.getPlannerContext(),
                    WarningCollector.NOOP);
            return plan;
        });
    }

    private static void assertValidDistributedPlan(PlanTester planTester, Session session, @Language("SQL") String sql)
    {
        planFullDistributed(planTester, session, sql);
    }

    private static Plan planFullDistributed(PlanTester planTester, Session session, @Language("SQL") String sql)
    {
        return planTester.inTransaction(session, transactionSession -> planTester.createPlan(
                transactionSession,
                sql,
                planTester.getPlanOptimizers(false),
                OPTIMIZED_AND_VALIDATED,
                WarningCollector.NOOP,
                createPlanOptimizersStatsCollector()));
    }

    private static PlanTester createPlanTester(ConnectorCalls calls)
    {
        Session session = testSessionBuilder()
                .setCatalog("mock")
                .setSchema("s")
                .setSystemProperty(TASK_CONCURRENCY, "2")
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, JoinDistributionType.PARTITIONED.name())
                .setSystemProperty(JOIN_REORDERING_STRATEGY, JoinReorderingStrategy.NONE.name())
                .setSystemProperty(ENABLE_DYNAMIC_FILTERING, "false")
                .setSystemProperty(USE_TABLE_SCAN_NODE_PARTITIONING, "true")
                .build();

        PlanTester planTester = PlanTester.create(session, 4);
        planTester.createCatalog("mock", createMockFactory(calls), ImmutableMap.of());
        return planTester;
    }

    private static MockConnectorFactory createMockFactory(ConnectorCalls calls)
    {
        return MockConnectorFactory.builder()
                .withPartitionProvider(new TestPartitioningProvider())
                .withGetColumns(_ -> ImmutableList.of(
                        new ColumnMetadata("k0", BIGINT),
                        new ColumnMetadata("k1", BIGINT),
                        new ColumnMetadata("v", BIGINT)))
                .withGetTableProperties((_, handle) -> {
                    MockConnectorTableHandle mockHandle = (MockConnectorTableHandle) handle;
                    String tableName = mockHandle.getTableName().getTableName();
                    Optional<ConnectorTablePartitioning> partitioning = switch (tableName) {
                        case "bucketed_k0", "concrete_k0_active" -> Optional.of(new ConnectorTablePartitioning(TestPartitioningHandle.BUCKET_K0, ImmutableList.of(K0_COLUMN)));
                        case "bucketed_k1" -> Optional.of(new ConnectorTablePartitioning(TestPartitioningHandle.BUCKET_K1, ImmutableList.of(K1_COLUMN)));
                        case "partitionable_k0_active" -> Optional.of(new ConnectorTablePartitioning(TestPartitioningHandle.APPLY_K0, ImmutableList.of(K0_COLUMN)));
                        default -> Optional.empty();
                    };
                    return new ConnectorTableProperties(mockHandle.getConstraint(), partitioning, Optional.empty(), ImmutableList.of());
                })
                .withApplyFilter((_, handle, constraint) -> {
                    MockConnectorTableHandle mockHandle = (MockConnectorTableHandle) handle;
                    String tableName = mockHandle.getTableName().getTableName();
                    calls.applyFilter.add(tableName);
                    if (tableName.startsWith(PUSHDOWN_TABLE_PREFIX) && !tableName.endsWith("_pushed") && !constraint.getExpression().equals(Constant.TRUE)) {
                        return Optional.of(new ConstraintApplicationResult<>(
                                withTableName(mockHandle, tableName + "_pushed"),
                                TupleDomain.all(),
                                constraint.getExpression(),
                                false));
                    }
                    return Optional.empty();
                })
                // MockConnectorFactory has no applyPartitioning hook. Use TracingConnectorMetadata to forward the other methods.
                .withMetadataWrapper(delegate -> new TracingConnectorMetadata(noopTracer(), "mock", delegate)
                {
                    @Override
                    public Optional<ConnectorTableHandle> applyPartitioning(
                            ConnectorSession session,
                            ConnectorTableHandle tableHandle,
                            Optional<ConnectorPartitioningHandle> partitioningHandle,
                            List<ColumnHandle> partitioningColumns)
                    {
                        MockConnectorTableHandle mockHandle = (MockConnectorTableHandle) tableHandle;
                        String tableName = mockHandle.getTableName().getTableName();
                        calls.applyPartitioning.add(tableName);
                        if (tableName.equals("partitionable_k0")
                                && partitioningColumns.equals(ImmutableList.of(K0_COLUMN))
                                && (partitioningHandle.isEmpty() || partitioningHandle.get().equals(TestPartitioningHandle.APPLY_K0))) {
                            return Optional.of(withTableName(mockHandle, tableName + "_active"));
                        }
                        if (tableName.equals("concrete_k0")
                                && partitioningColumns.equals(ImmutableList.of(K0_COLUMN))
                                && partitioningHandle.isPresent()
                                && partitioningHandle.get().equals(TestPartitioningHandle.BUCKET_K0)) {
                            return Optional.of(withTableName(mockHandle, tableName + "_active"));
                        }
                        return Optional.empty();
                    }
                })
                .build();
    }

    private static MockConnectorTableHandle withTableName(MockConnectorTableHandle table, String name)
    {
        return new MockConnectorTableHandle(new SchemaTableName(table.getTableName().getSchemaName(), name), table.getConstraint(), table.getColumns());
    }

    private static String buildNestedSortQuery(int depth)
    {
        String query = "SELECT k0, k1, v FROM mock.s.t0 WHERE v > 0";
        for (int i = 0; i < depth; i++) {
            String orderColumn = (i % 2 == 0) ? "k0" : "k1";
            query = "SELECT k0, k1, v FROM (" + query + ") ORDER BY " + orderColumn + " OFFSET 1";
        }
        return query;
    }

    private static LayeredUnion buildDisjointUnion(int depth)
    {
        return buildLayeredUnion(depth, 2, (level, union) -> {
            if (level % 2 == 1) {
                return "SELECT k0, min(k1) AS k1, sum(v) AS v FROM (" + union + ") GROUP BY k0";
            }
            return "SELECT min(k0) AS k0, k1, sum(v) AS v FROM (" + union + ") GROUP BY k1";
        });
    }

    private static LayeredUnion buildLayeredUnion(int depth, int branches, BiFunction<Integer, String, String> wrap)
    {
        ImmutableList.Builder<String> tables = ImmutableList.builder();
        tables.add("t0");
        String query = "SELECT k0, k1, v FROM mock.s.t0 WHERE v > 0";
        for (int level = 1; level <= depth; level++) {
            StringBuilder union = new StringBuilder("(").append(query).append(")");
            for (int branch = 1; branch < branches; branch++) {
                String table = "t" + level + "_" + branch;
                tables.add(table);
                union.append(" UNION ALL (SELECT k0, k1, v FROM mock.s.").append(table).append(" WHERE v > 0)");
            }
            query = wrap.apply(level, union.toString());
        }
        return new LayeredUnion(query, tables.build());
    }

    private record LayeredUnion(String sql, List<String> tables) {}

    private static final class TestPartitioningProvider
            implements ConnectorNodePartitioningProvider
    {
        private static final int BUCKET_COUNT = 8;

        @Override
        public Optional<ConnectorBucketNodeMap> getBucketNodeMapping(ConnectorTransactionHandle transactionHandle, ConnectorSession session, ConnectorPartitioningHandle partitioningHandle)
        {
            return Optional.of(createBucketNodeMap(BUCKET_COUNT));
        }

        @Override
        public ToIntFunction<ConnectorSplit> getSplitBucketFunction(ConnectorTransactionHandle transactionHandle, ConnectorSession session, ConnectorPartitioningHandle partitioningHandle, int bucketCount)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public BucketFunction getBucketFunction(ConnectorTransactionHandle transactionHandle, ConnectorSession session, ConnectorPartitioningHandle partitioningHandle, List<Type> partitionChannelTypes, int bucketCount)
        {
            throw new UnsupportedOperationException();
        }
    }

    private enum TestPartitioningHandle
            implements ConnectorPartitioningHandle
    {
        BUCKET_K0,
        BUCKET_K1,
        APPLY_K0,
    }

    private static final class ConnectorCalls
    {
        private final Multiset<String> applyFilter = ConcurrentHashMultiset.create();
        private final Multiset<String> applyPartitioning = ConcurrentHashMultiset.create();

        public void reset()
        {
            applyFilter.clear();
            applyPartitioning.clear();
        }
    }
}
