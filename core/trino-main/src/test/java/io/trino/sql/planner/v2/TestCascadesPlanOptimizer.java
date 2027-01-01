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
package io.trino.sql.planner.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import io.trino.Session;
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.execution.querystats.PlanOptimizersStatsCollector;
import io.trino.execution.warnings.WarningCollector;
import io.trino.plugin.tpch.TpchConnectorFactory;
import io.trino.plugin.tpch.TpchMetadata;
import io.trino.plugin.tpch.TpchTableHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorPartitioningHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableLayout;
import io.trino.spi.connector.ConnectorTablePartitioning;
import io.trino.spi.connector.ConnectorTableProperties;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.JoinApplicationResult;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.sql.planner.OptimizerConfig.JoinDistributionType;
import io.trino.sql.planner.OptimizerConfig.JoinReorderingStrategy;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.PlanOptimizersFactory;
import io.trino.sql.planner.SubPlan;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.TestTableScanNodePartitioning.TestPartitioningProvider;
import io.trino.sql.planner.optimizations.BeginTableWrite;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.DynamicFilterSourceNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.PlanTester;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.COLOCATED_JOIN;
import static io.trino.SystemSessionProperties.COST_ESTIMATION_WORKER_COUNT;
import static io.trino.SystemSessionProperties.DETERMINE_PARTITION_COUNT_FOR_WRITE_ENABLED;
import static io.trino.SystemSessionProperties.DISTINCT_AGGREGATIONS_STRATEGY;
import static io.trino.SystemSessionProperties.ENABLE_STATS_CALCULATOR;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_MAX_BROADCAST_TABLE_SIZE;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.MAX_WRITER_TASK_COUNT;
import static io.trino.SystemSessionProperties.MIN_HASH_PARTITION_COUNT_FOR_WRITE;
import static io.trino.SystemSessionProperties.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN;
import static io.trino.SystemSessionProperties.SCALE_WRITERS;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.DynamicFilters.extractDynamicFilters;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.TestTableScanNodePartitioning.PARTITIONING_HANDLE;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.V2_OPTIMIZER_ENABLED;
import static java.lang.Math.min;
import static java.util.function.Function.identity;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
class TestCascadesPlanOptimizer
{
    @Language("SQL")
    private static final String JOIN = "SELECT count(*) FROM orders JOIN customer ON orders.custkey = customer.custkey";

    private PlanTester planTester;
    private Session defaultOptimizer;
    private Session v2Optimizer;
    private PlanOptimizersFactory planOptimizers;

    @BeforeAll
    void setUp()
    {
        planTester = PlanTester.create(TEST_SESSION, 8);
        defaultOptimizer = planTester.getDefaultSession();
        v2Optimizer = Session.builder(defaultOptimizer)
                .setSystemProperty(V2_OPTIMIZER_ENABLED, "true")
                .build();
        planTester.createCatalog("tpch", new TpchConnectorFactory(1), ImmutableMap.of());
        planTester.createCatalog(
                "mock",
                MockConnectorFactory.builder()
                        .withGetColumns(TestCascadesPlanOptimizer::columns)
                        .withApplyJoin((_, _, left, right, _, _, _, _) -> {
                            SchemaTableName leftTable = ((MockConnectorTableHandle) left).getTableName();
                            SchemaTableName rightTable = ((MockConnectorTableHandle) right).getTableName();
                            return Optional.of(new JoinApplicationResult<>(
                                    new MockConnectorTableHandle(new SchemaTableName("schema", leftTable.getTableName() + rightTable.getTableName())),
                                    sameColumns(leftTable),
                                    sameColumns(rightTable),
                                    false));
                        })
                        .withApplyFilter(TestCascadesPlanOptimizer::applyFilter)
                        .withGetTableStatistics(TestCascadesPlanOptimizer::statistics)
                        .withPartitionProvider(new TestPartitioningProvider())
                        .withGetTableProperties((_, table) -> switch (((MockConnectorTableHandle) table).getTableName().getTableName()) {
                            case "f" -> filteredTableProperties(((MockConnectorTableHandle) table).getConstraint());
                            case "p" -> new ConnectorTableProperties(
                                    TupleDomain.all(),
                                    Optional.of(new ConnectorTablePartitioning(PARTITIONING_HANDLE, ImmutableList.of(new MockConnectorColumnHandle("p_key", BIGINT)))),
                                    Optional.empty(),
                                    ImmutableList.of());
                            default -> new ConnectorTableProperties();
                        })
                        .withGetInsertLayout((_, table) -> switch (table.getTableName()) {
                            case "u" -> Optional.empty();
                            case "p" -> Optional.of(new ConnectorTableLayout(PARTITIONING_HANDLE, ImmutableList.of("p_key"), false));
                            case "s" -> Optional.of(new ConnectorTableLayout(new ConnectorPartitioningHandle() {}, ImmutableList.of(), false));
                            default -> Optional.of(new ConnectorTableLayout(ImmutableList.of(columns(table).getFirst().getName())));
                        })
                        .build(),
                ImmutableMap.of());
        planTester.createCatalog(
                "repeatable_tpch",
                MockConnectorFactory.builder()
                        .withName("repeatable_tpch")
                        .withMetadataWrapper(_ -> new TpchMetadata()
                        {
                            @Override
                            public boolean allowSplittingReadIntoMultipleSubQueries(ConnectorSession session, ConnectorTableHandle table)
                            {
                                return true;
                            }

                            @Override
                            public ConnectorTableProperties getTableProperties(ConnectorSession session, ConnectorTableHandle table)
                            {
                                // The mock connector does not know the partitioning of the generated tables
                                return new ConnectorTableProperties();
                            }
                        })
                        .build(),
                ImmutableMap.of());
        planOptimizers = planTester.getPlanOptimizersFactory(false);
    }

    /**
     * Returns the columns of a table. The name of a table has a letter for each table that was joined.
     */
    private static List<ColumnMetadata> columns(SchemaTableName table)
    {
        return table.getTableName().chars()
                .mapToObj(Character::toString)
                .flatMap(name -> Stream.of(new ColumnMetadata(name + "_key", BIGINT), new ColumnMetadata(name + "_other", BIGINT)))
                .collect(toImmutableList());
    }

    /**
     * Only one table can skip files, which does not remove all rows that the filter drops.
     */
    private static Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(ConnectorSession session, ConnectorTableHandle handle, Constraint constraint)
    {
        MockConnectorTableHandle table = (MockConnectorTableHandle) handle;
        if (!table.getTableName().getTableName().equals("f") || constraint.getSummary().isAll() || !table.getConstraint().isAll()) {
            return Optional.empty();
        }
        return Optional.of(new ConstraintApplicationResult<>(
                new MockConnectorTableHandle(table.getTableName(), constraint.getSummary(), Optional.empty()),
                constraint.getSummary(),
                constraint.getExpression(),
                false));
    }

    /**
     * The connector uses the buckets only if a filter leaves few of the files.
     */
    private static ConnectorTableProperties filteredTableProperties(TupleDomain<ColumnHandle> constraint)
    {
        if (constraint.isAll()) {
            return new ConnectorTableProperties();
        }
        return new ConnectorTableProperties(
                constraint,
                Optional.of(new ConnectorTablePartitioning(PARTITIONING_HANDLE, ImmutableList.of(new MockConnectorColumnHandle("f_key", BIGINT)))),
                Optional.empty(),
                ImmutableList.of());
    }

    private static TableStatistics statistics(SchemaTableName table)
    {
        if (!table.getTableName().equals("f")) {
            return TableStatistics.empty();
        }
        TableStatistics.Builder statistics = TableStatistics.builder().setRowCount(Estimate.of(10_000_000));
        for (ColumnMetadata column : columns(table)) {
            statistics.setColumnStatistics(
                    new MockConnectorColumnHandle(column.getName(), column.getType()),
                    ColumnStatistics.builder()
                            .setNullsFraction(Estimate.zero())
                            .setDistinctValuesCount(Estimate.of(1_000))
                            .build());
        }
        return statistics.build();
    }

    private static Map<ColumnHandle, ColumnHandle> sameColumns(SchemaTableName table)
    {
        return columns(table).stream()
                .map(column -> new MockConnectorColumnHandle(column.getName(), column.getType()))
                .collect(toImmutableMap(identity(), identity()));
    }

    @AfterAll
    void tearDown()
    {
        planTester.close();
        planTester = null;
    }

    @Test
    void testDisabledByDefault()
    {
        assertThat(planOptimizers.getPlanOptimizers(defaultOptimizer)).isSameAs(planOptimizers.getPlanOptimizers());
        assertThat(planOptimizers.getPlanOptimizers(v2Optimizer)).isNotSameAs(planOptimizers.getPlanOptimizers());
    }

    @Test
    void testExplainCanSkipBeginningOfWrite()
    {
        // EXPLAIN looks for this optimizer in the list, so it must not be hidden inside of another one
        assertThat(planOptimizers.getPlanOptimizers(v2Optimizer)).hasAtLeastOneElementOfType(BeginTableWrite.class);
    }

    @Test
    void testStatistics()
    {
        PlanOptimizersStatsCollector supported = createPlanOptimizersStatsCollector();
        plan(v2Optimizer, JOIN, supported);
        assertThat(supported.getV2OptimizerFallbackReason()).isEmpty();
        assertThat(supported.getV2OptimizerStatistics()).hasValueSatisfying(statistics -> {
            assertThat(statistics.groupsCreated()).isPositive();
            assertThat(statistics.expressionsCreated()).isGreaterThan(statistics.groupsCreated());
            assertThat(statistics.tasksExecuted()).isPositive();
            assertThat(statistics.prunedBranches()).isPositive();
            assertThat(statistics.timedOut()).isFalse();
        });
    }

    @Test
    void testDisabledTableStatistics()
    {
        @Language("SQL") String query = "SELECT * FROM lineitem JOIN supplier ON lineitem.suppkey = supplier.suppkey";
        assertThat(remoteExchanges(v2Optimizer, query)).contains(REPLICATE);
        Session withoutStatistics = Session.builder(v2Optimizer)
                .setSystemProperty(ENABLE_STATS_CALCULATOR, "false")
                .build();
        assertThat(remoteExchanges(withoutStatistics, query)).doesNotContain(REPLICATE);
    }

    @Test
    void testJoinReorderingStrategies()
    {
        // The largest table is on the build side
        List<String> queries = ImmutableList.of(
                "SELECT count(*) FROM nation JOIN customer ON nation.nationkey = customer.nationkey JOIN lineitem ON customer.custkey = lineitem.partkey",
                "SELECT count(*) FROM nation JOIN (customer JOIN lineitem ON customer.custkey = lineitem.partkey) ON nation.nationkey = customer.nationkey",
                "SELECT customer.name, lineitem.comment FROM customer LEFT JOIN lineitem ON customer.custkey = lineitem.partkey",
                "SELECT customer.name, lineitem.comment FROM customer RIGHT JOIN lineitem ON customer.custkey = lineitem.partkey",
                "SELECT customer.name, lineitem.comment FROM customer FULL JOIN lineitem ON customer.custkey = lineitem.partkey",
                "SELECT nation.name, lineitem.comment FROM nation JOIN lineitem ON nation.nationkey < lineitem.partkey");
        for (JoinReorderingStrategy strategy : ImmutableList.of(JoinReorderingStrategy.NONE, JoinReorderingStrategy.ELIMINATE_CROSS_JOINS)) {
            for (JoinDistributionType distributionType : ImmutableList.of(JoinDistributionType.BROADCAST, JoinDistributionType.PARTITIONED)) {
                Session expected = Session.builder(defaultOptimizer)
                        .setSystemProperty(JOIN_REORDERING_STRATEGY, strategy.name())
                        .setSystemProperty(JOIN_DISTRIBUTION_TYPE, distributionType.name())
                        .build();
                Session session = Session.builder(expected)
                        .setSystemProperty(V2_OPTIMIZER_ENABLED, "true")
                        .build();
                for (@Language("SQL") String query : queries) {
                    assertThat(joins(session, query))
                            .describedAs("%s %s: %s", strategy, distributionType, query)
                            .isEqualTo(joins(expected, query));
                }
            }
        }
    }

    private List<String> joins(Session session, @Language("SQL") String query)
    {
        return searchFrom(plan(session, query, createPlanOptimizersStatsCollector()).getRoot())
                .whereIsInstanceOfAny(JoinNode.class)
                .findAll().stream()
                .map(JoinNode.class::cast)
                .map(join -> "%s %s %s %s".formatted(join.getDistributionType().orElseThrow(), tables(join.getLeft()), join.getType(), tables(join.getRight())))
                .collect(toImmutableList());
    }

    private static List<String> tables(PlanNode plan)
    {
        return searchFrom(plan)
                .whereIsInstanceOfAny(TableScanNode.class)
                .findAll().stream()
                .map(scan -> ((TpchTableHandle) ((TableScanNode) scan).getTable().connectorHandle()).tableName())
                .collect(toImmutableList());
    }

    @Test
    void testAggregationAboveStarJoin()
    {
        int dimensions = 8;
        String names = IntStream.range(0, dimensions)
                .mapToObj("supplier%s.name"::formatted)
                .collect(joining(", "));
        String keys = IntStream.range(0, dimensions)
                .mapToObj("suppkey + %1$s AS key%1$s"::formatted)
                .collect(joining(", "));
        String joins = IntStream.range(0, dimensions)
                .mapToObj("JOIN supplier supplier%1$s ON key%1$s = supplier%1$s.suppkey"::formatted)
                .collect(joining(" "));
        @Language("SQL") String query = "SELECT %1$s, sum(quantity) FROM (SELECT quantity, %2$s FROM lineitem) %3$s GROUP BY %1$s".formatted(names, keys, joins);

        // There are at most two groups instead of one for every set of joined tables
        Session partialAggregationAboveJoins = Session.builder(v2Optimizer)
                .setSystemProperty(PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN, "false")
                .build();
        assertThat(searchTasks(v2Optimizer, query)).isLessThan(5 * searchTasks(partialAggregationAboveJoins, query));
    }

    private static PlanNode plan(PlanTester tester, Session session, @Language("SQL") String query)
    {
        return tester.inTransaction(session, transactionSession -> tester.createPlan(
                        transactionSession,
                        query,
                        tester.getPlanOptimizersFactory(false).getPlanOptimizers(transactionSession),
                        OPTIMIZED_AND_VALIDATED,
                        WarningCollector.NOOP,
                        createPlanOptimizersStatsCollector())
                .getRoot());
    }

    @Test
    void testSmallTablesFilterSeveralTables()
    {
        // The sales to customers in the nation of the supplier
        @Language("SQL") String query =
                """
                SELECT count(*)
                FROM customer
                JOIN orders ON orders.custkey = customer.custkey
                JOIN lineitem ON lineitem.orderkey = orders.orderkey
                JOIN supplier ON supplier.suppkey = lineitem.suppkey AND supplier.nationkey = customer.nationkey
                JOIN (%s) nations ON nations.nationkey = supplier.nationkey
                """;
        @Language("SQL") String asia = query.formatted("SELECT nation.nationkey FROM nation JOIN region ON region.regionkey = nation.regionkey WHERE region.name = 'ASIA'");
        Session session = Session.builder(v2Optimizer)
                .setSchema("sf1")
                .build();
        Session repeatable = Session.builder(session)
                .setCatalog("repeatable_tpch")
                .build();
        // The customers and the suppliers are both filtered before the large joins
        assertThat(tables(plan(repeatable, asia, createPlanOptimizersStatsCollector()).getRoot()))
                .containsExactlyInAnyOrder("customer", "orders", "lineitem", "supplier", "nation", "nation", "region", "region");
        // This is still worth it if the suppliers are over the broadcast limit, but are copied to every task to not send all line items
        Session largeBroadcast = Session.builder(repeatable)
                .setSystemProperty(JOIN_MAX_BROADCAST_TABLE_SIZE, "10kB")
                .build();
        assertThat(tables(plan(largeBroadcast, asia, createPlanOptimizersStatsCollector()).getRoot()))
                .containsExactlyInAnyOrder("customer", "orders", "lineitem", "supplier", "nation", "nation", "region", "region");

        // The second read only has inner joins
        @Language("SQL") String outerJoin = query.formatted(
                """
                SELECT nation.nationkey
                FROM nation LEFT JOIN region ON region.regionkey = nation.regionkey AND region.name <> 'ASIA'
                WHERE region.name IS NULL AND nation.name IN ('CHINA', 'INDIA', 'JAPAN', 'FRANCE', 'GERMANY', 'BRAZIL')
                """);
        assertThat(tables(plan(repeatable, outerJoin, createPlanOptimizersStatsCollector()).getRoot()))
                .containsExactlyInAnyOrder("customer", "orders", "lineitem", "supplier", "nation", "nation", "region");

        // Without a promise from the connector, a table may have other rows the next time
        assertThat(tables(plan(session, asia, createPlanOptimizersStatsCollector()).getRoot()))
                .containsExactlyInAnyOrder("customer", "orders", "lineitem", "supplier", "nation", "region");
    }

    @Test
    void testFewGroupsOnOneWorker()
    {
        Session session = Session.builder(v2Optimizer)
                .setSystemProperty(TASK_CONCURRENCY, "32")
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "mark_distinct")
                .build();
        try (PlanTester tester = PlanTester.create(session, 1)) {
            tester.createCatalog("tpch", new TpchConnectorFactory(1), ImmutableMap.of());
            for (@Language("SQL") String query : ImmutableList.of(
                    "SELECT linenumber, count(DISTINCT partkey) FROM lineitem GROUP BY linenumber",
                    "SELECT linenumber, sum(quantity), count(DISTINCT partkey) FROM lineitem GROUP BY linenumber")) {
                // There are only seven line numbers, so without a partial step most of the drivers would have no work
                assertThat(searchFrom(plan(tester, session, query)).whereIsInstanceOfAny(AggregationNode.class).findAll().stream()
                        .map(AggregationNode.class::cast)
                        .filter(aggregation -> aggregation.getGroupingKeys().size() == 1)
                        .map(AggregationNode::getStep))
                        .containsExactly(FINAL, PARTIAL);
            }
        }
    }

    private long searchTasks(Session session, @Language("SQL") String query)
    {
        PlanOptimizersStatsCollector statsCollector = createPlanOptimizersStatsCollector();
        plan(session, query, statsCollector);
        return statsCollector.getV2OptimizerStatistics().orElseThrow().tasksExecuted();
    }

    @Test
    void testJoinWithoutKeysRunsFirst()
    {
        // Every row of lineitem is compared to all customers of one nation. After the join with orders, there would be ten times as many.
        @Language("SQL") String query =
                """
                SELECT customer.phone
                FROM sf1.customer, sf1.lineitem, sf1.orders
                WHERE lineitem.comment < customer.phone AND orders.custkey = customer.custkey AND lineitem.shipmode < orders.clerk AND customer.nationkey = 3
                """;
        PlanNode firstJoin = searchFrom(plan(v2Optimizer, query, createPlanOptimizersStatsCollector()).getRoot())
                .whereIsInstanceOfAny(JoinNode.class)
                .findAll()
                .getLast();
        assertThat(((JoinNode) firstJoin).getCriteria()).isEmpty();
    }

    @Test
    void testRowsDroppedAboveOuterJoin()
    {
        // The filter drops most rows, but only after the outer join has returned five for each row of lineitem
        @Language("SQL") String query =
                """
                SELECT lineitem.comment
                FROM sf1.lineitem
                LEFT JOIN sf1.region ON true
                JOIN sf1.orders ON lineitem.orderkey = orders.orderkey
                WHERE (region.name IS NULL OR region.name = lineitem.comment) AND orders.orderpriority = '1-URGENT'
                """;
        PlanNode firstJoin = searchFrom(plan(v2Optimizer, query, createPlanOptimizersStatsCollector()).getRoot())
                .whereIsInstanceOfAny(JoinNode.class)
                .findAll()
                .getLast();
        assertThat(((JoinNode) firstJoin).getCriteria()).hasSize(1);
    }

    @Test
    void testJoinPushdown()
    {
        assertJoinsPushedDown("SELECT * FROM mock.schema.a JOIN mock.schema.b ON a_key = b_key");
        // No predicate connects the first two tables
        assertJoinsPushedDown("SELECT * FROM mock.schema.a, mock.schema.b, mock.schema.c WHERE a_key = c_key AND b_other = c_other");
    }

    @Test
    void testColocatedJoin()
    {
        @Language("SQL") String query =
                """
                SELECT orders.orderkey, totalprice, sum(quantity)
                FROM orders JOIN lineitem ON orders.orderkey = lineitem.orderkey
                GROUP BY orders.orderkey, totalprice
                """;
        // Both tables have the same buckets
        assertThat(remoteExchanges(v2Optimizer, query)).isEmpty();
        assertThat(remoteExchanges(
                Session.builder(v2Optimizer)
                        .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                        .setSystemProperty(COLOCATED_JOIN, "false")
                        .build(),
                query))
                .hasSize(2);
    }

    @Test
    void testRepartitionToBuckets()
    {
        // The first semi join sends lineitem to the buckets of orders. Only the second one needs an exchange for both sides.
        assertThat(remoteExchanges(v2Optimizer, "SELECT comment, clerk IN (SELECT name FROM customer) FROM orders WHERE orderkey IN (SELECT suppkey FROM lineitem)"))
                .containsExactlyInAnyOrder(REPARTITION, REPARTITION, REPARTITION);
    }

    @Test
    void testUnionOfGroupedBuckets()
    {
        // One stage cannot scan the buckets of a table and also read rows that are hashed in another way
        assertThat(remoteExchanges(v2Optimizer, "SELECT DISTINCT orderkey FROM lineitem UNION ALL SELECT DISTINCT nationkey FROM customer"))
                .containsExactly(REPARTITION, REPARTITION);
        // The customers are not grouped in the buckets of the orders, which can be few and skewed for them
        assertThat(remoteExchanges(v2Optimizer, "SELECT orderkey FROM orders UNION ALL SELECT DISTINCT nationkey FROM customer"))
                .containsExactly(REPARTITION, REPARTITION);
        // Both tables have the same buckets
        assertThat(remoteExchanges(v2Optimizer, "SELECT DISTINCT orderkey FROM lineitem UNION ALL SELECT DISTINCT orderkey FROM orders"))
                .isEmpty();
    }

    @Test
    void testPartitionedWrite()
    {
        assertThat(remoteExchanges(v2Optimizer, "INSERT INTO mock.schema.a SELECT b_key, b_other FROM mock.schema.b"))
                .containsExactlyInAnyOrder(REPARTITION, GATHER);
        // The aggregation must not run on the partitions of the table, because there can be very few
        Session fixedWriters = Session.builder(v2Optimizer)
                .setSystemProperty(SCALE_WRITERS, "false")
                .build();
        assertThat(remoteExchanges(fixedWriters, "INSERT INTO mock.schema.a SELECT b_key, count(*) FROM mock.schema.b GROUP BY b_key, b_other"))
                .containsExactlyInAnyOrder(REPARTITION, REPARTITION, GATHER);
        // The projection of a delete replaces the columns of the table with null
        assertThat(remoteExchanges(v2Optimizer, "DELETE FROM mock.schema.a WHERE a_other = 1"))
                .containsExactlyInAnyOrder(REPARTITION, GATHER);
    }

    @Test
    void testWriteToSameBuckets()
    {
        assertThat(remoteExchanges(v2Optimizer, "INSERT INTO mock.schema.p SELECT p_key, count(*) FROM mock.schema.p GROUP BY p_key"))
                .containsExactly(GATHER);
        assertThat(remoteExchanges(v2Optimizer, "INSERT INTO mock.schema.p SELECT p_other, p_key FROM mock.schema.p"))
                .containsExactlyInAnyOrder(REPARTITION, GATHER);
    }

    @Test
    void testWriteToSingleBucket()
    {
        assertThat(remoteExchanges(v2Optimizer, "INSERT INTO mock.schema.s SELECT b_key, b_other FROM mock.schema.b"))
                .containsExactlyInAnyOrder(REPARTITION, GATHER);
    }

    @Test
    void testPartitionCountOfWrite()
    {
        for (int maxWriterTasks : new int[] {5, 100}) {
            Session session = Session.builder(v2Optimizer)
                    .setSystemProperty(COST_ESTIMATION_WORKER_COUNT, "200")
                    .setSystemProperty(DETERMINE_PARTITION_COUNT_FOR_WRITE_ENABLED, "true")
                    .setSystemProperty(MIN_HASH_PARTITION_COUNT_FOR_WRITE, "10")
                    .setSystemProperty(MAX_WRITER_TASK_COUNT, String.valueOf(maxWriterTasks))
                    .setSystemProperty(SCALE_WRITERS, "false")
                    .build();
            PlanNode plan = plan(session, "INSERT INTO mock.schema.a SELECT orderkey, custkey FROM orders", createPlanOptimizersStatsCollector()).getRoot();
            assertThat(searchFrom(plan).whereIsInstanceOfAny(ExchangeNode.class).findAll().stream()
                    .map(ExchangeNode.class::cast)
                    .filter(exchange -> exchange.getScope() == REMOTE && exchange.getType() == REPARTITION)
                    .map(exchange -> exchange.getPartitioningScheme().getPartitionCount()))
                    .containsExactly(OptionalInt.of(min(maxWriterTasks, 10)));
        }
    }

    @Test
    void testWriteOfUnion()
    {
        // Each input of the union has its own writer. The last exchange collects the results of the writers.
        assertThat(remoteExchanges(v2Optimizer, "INSERT INTO mock.schema.u SELECT b_key, b_other FROM mock.schema.b UNION ALL SELECT orderkey, custkey FROM orders"))
                .containsExactlyInAnyOrder(REPARTITION, GATHER, REPARTITION, GATHER, GATHER);
    }

    @Test
    void testPartitionedWriteOfUnion()
    {
        assertThat(remoteExchanges(v2Optimizer, "INSERT INTO mock.schema.a SELECT b_key, b_other FROM mock.schema.b UNION ALL SELECT orderkey, custkey FROM orders"))
                .containsExactlyInAnyOrder(REPARTITION, REPARTITION, GATHER);
    }

    @Test
    void testAggregationOfBuckets()
    {
        @Language("SQL") String query = "SELECT p_key, count(*) FROM mock.schema.p GROUP BY p_key";
        assertThat(remoteExchanges(v2Optimizer, query)).isEmpty();
        // The drivers of a task only exchange the results of the partial step
        assertThat(aggregationSteps(query)).containsExactly(FINAL, PARTIAL);
    }

    @Test
    void testDisjointGroupingSets()
    {
        // No column is in several grouping sets, so there is none to partition the rows by before they are copied for each set
        Session session = Session.builder(v2Optimizer)
                .setSystemProperty(TASK_CONCURRENCY, "1")
                .setSystemProperty(COST_ESTIMATION_WORKER_COUNT, "2")
                .build();
        assertThat(remoteExchanges(session, "SELECT count(*) FROM tpch.sf1.orders GROUP BY GROUPING SETS ((custkey), (clerk), (comment))")).containsExactly(REPARTITION);
    }

    @Test
    void testSortKeysThatAreEqualAboveFilter()
    {
        // The offset needs the order of all keys, and two of them are only equal in the rows that the filter keeps
        String offset = "(SELECT * FROM orders ORDER BY custkey, orderkey, clerk OFFSET 1)";
        for (@Language("SQL") String query : ImmutableList.of(
                "SELECT custkey FROM " + offset + " WHERE custkey = orderkey",
                "SELECT custkey FROM " + offset + " WHERE custkey = orderkey LIMIT 1",
                "SELECT name FROM nation WHERE EXISTS (SELECT 1 FROM " + offset + " WHERE custkey = orderkey)")) {
            assertThat(sortKeys(query)).containsExactly(ImmutableList.of("custkey", "orderkey", "clerk"));
        }
        // Keys that are equal before the sort break no ties, and any one of them will do
        assertThat(sortKeys("SELECT * FROM orders WHERE custkey = orderkey ORDER BY custkey, orderkey, clerk"))
                .containsExactly(ImmutableList.of("orderkey", "clerk"));
    }

    /**
     * Returns the keys of the sorts that differ from each other
     */
    private Set<List<String>> sortKeys(@Language("SQL") String query)
    {
        return searchFrom(plan(v2Optimizer, query, createPlanOptimizersStatsCollector()).getRoot())
                .whereIsInstanceOfAny(SortNode.class)
                .findAll().stream()
                .map(node -> Lists.transform(((SortNode) node).getOrderingScheme().orderBy(), Symbol::name))
                .collect(toImmutableSet());
    }

    private List<String> shape(Session session, @Language("SQL") String query)
    {
        PlanOptimizersStatsCollector statsCollector = createPlanOptimizersStatsCollector();
        Plan plan = plan(session, query, statsCollector);
        assertThat(statsCollector.getV2OptimizerFallbackReason()).isEmpty();
        return shape(plan.getRoot(), 0).collect(toImmutableList());
    }

    private static Stream<String> shape(PlanNode node, int depth)
    {
        String details = switch (node) {
            case ExchangeNode exchange -> "%s %s %s %s".formatted(exchange.getScope(), exchange.getType(), exchange.getPartitioningScheme().getPartitioning().getHandle(), exchange.getPartitioningScheme().getPartitionCount());
            case AggregationNode aggregation -> "%s of %s functions grouped by %s".formatted(aggregation.getStep(), aggregation.getAggregations().size(), aggregation.getPreGroupedSymbols().size());
            case JoinNode join -> "%s on %s columns with filter: %s, %s dynamic filters, skips duplicates: %s".formatted(join.getType(), join.getCriteria().size(), join.getFilter().isPresent(), join.getDynamicFilters().size(), join.isMaySkipOutputDuplicates());
            case DynamicFilterSourceNode source -> "with %s dynamic filters".formatted(source.getDynamicFilters().size());
            case SemiJoinNode join -> "with dynamic filter: " + join.getDynamicFilterId().isPresent();
            case FilterNode filter -> "with %s dynamic filters".formatted(extractDynamicFilters(filter.getPredicate()).dynamicConjuncts().size());
            default -> "";
        };
        return Stream.concat(
                Stream.of("%s%s %s".formatted("  ".repeat(depth), node.getClass().getSimpleName(), details)),
                node.getSources().stream().flatMap(source -> shape(source, depth + 1)));
    }

    private List<Step> aggregationSteps(@Language("SQL") String query)
    {
        return searchFrom(plan(v2Optimizer, query, createPlanOptimizersStatsCollector()).getRoot())
                .whereIsInstanceOfAny(AggregationNode.class)
                .findAll().stream()
                .map(node -> ((AggregationNode) node).getStep())
                .collect(toImmutableList());
    }

    private List<ExchangeNode.Type> remoteExchanges(Session session, @Language("SQL") String query)
    {
        PlanOptimizersStatsCollector statsCollector = createPlanOptimizersStatsCollector();
        Plan plan = plan(session, query, statsCollector);
        assertThat(statsCollector.getV2OptimizerFallbackReason()).isEmpty();
        return searchFrom(plan.getRoot())
                .where(node -> node instanceof ExchangeNode exchange && exchange.getScope() == REMOTE)
                .findAll().stream()
                .map(node -> ((ExchangeNode) node).getType())
                .collect(toImmutableList());
    }

    private void assertJoinsPushedDown(@Language("SQL") String query)
    {
        PlanOptimizersStatsCollector statsCollector = createPlanOptimizersStatsCollector();
        Plan plan = plan(v2Optimizer, query, statsCollector);
        assertThat(statsCollector.getV2OptimizerFallbackReason()).isEmpty();
        assertThat(searchFrom(plan.getRoot()).whereIsInstanceOfAny(JoinNode.class).findAll()).isEmpty();
        assertThat(searchFrom(plan.getRoot()).whereIsInstanceOfAny(TableScanNode.class).findAll()).hasSize(1);
    }

    private SubPlan subPlan(Session session, @Language("SQL") String query, PlanOptimizersStatsCollector statsCollector)
    {
        return planTester.inTransaction(session, transactionSession -> planTester.createSubPlans(
                transactionSession,
                planTester.createPlan(transactionSession, query, planOptimizers.getPlanOptimizers(transactionSession), OPTIMIZED_AND_VALIDATED, WarningCollector.NOOP, statsCollector),
                false));
    }

    private Plan plan(Session session, @Language("SQL") String query, PlanOptimizersStatsCollector statsCollector)
    {
        return planTester.inTransaction(session, transactionSession -> planTester.createPlan(
                transactionSession,
                query,
                planOptimizers.getPlanOptimizers(transactionSession),
                OPTIMIZED_AND_VALIDATED,
                WarningCollector.NOOP,
                statsCollector));
    }
}
