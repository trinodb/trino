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
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import io.trino.Session;
import io.trino.cost.CachingTableStatsProvider;
import io.trino.cost.RuntimeInfoProvider;
import io.trino.cost.StatsAndCosts;
import io.trino.cost.TableStatsProvider;
import io.trino.cost.TaskCountEstimator;
import io.trino.execution.warnings.WarningCollector;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TableHandle;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.plugin.tpch.TpchColumnHandle;
import io.trino.plugin.tpch.TpchConnectorFactory;
import io.trino.plugin.tpch.TpchTableHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.OptimizerConfig.JoinDistributionType;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.assertions.PlanAssert;
import io.trino.sql.planner.assertions.PlanMatchPattern;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.optimizations.PlanOptimizer;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.v2.cascades.CascadesRules;
import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.sql.planner.v2.cascades.rule.DefaultCascadesRules;
import io.trino.testing.PlanTester;
import io.trino.testing.TestingTransactionHandle;
import io.trino.type.LikePattern;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.OptimizerConfig.JoinDistributionType.AUTOMATIC;
import static io.trino.sql.planner.OptimizerConfig.JoinDistributionType.BROADCAST;
import static io.trino.sql.planner.assertions.PlanMatchPattern.aggregation;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.exchange;
import static io.trino.sql.planner.assertions.PlanMatchPattern.filter;
import static io.trino.sql.planner.assertions.PlanMatchPattern.join;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static io.trino.sql.planner.assertions.PlanMatchPattern.output;
import static io.trino.sql.planner.assertions.PlanMatchPattern.singleGroupingSet;
import static io.trino.sql.planner.assertions.PlanMatchPattern.sort;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.sql.planner.assertions.PlanMatchPattern.union;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.LEFT_ANTI;
import static io.trino.sql.planner.plan.JoinType.LEFT_SEMI;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.plan.JoinType.RIGHT_ANTI;
import static io.trino.sql.planner.plan.JoinType.RIGHT_SEMI;
import static io.trino.sql.tree.SortItem.NullOrdering.FIRST;
import static io.trino.sql.tree.SortItem.Ordering.ASCENDING;
import static io.trino.type.LikeFunctions.LIKE_FUNCTION_NAME;
import static io.trino.type.LikePatternType.LIKE_PATTERN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
class TestCascadesOptimizer
{
    private static final CascadesSettings SETTINGS = CascadesSettings.builder()
            .taskCount(8)
            .taskConcurrency(8)
            .maxBroadcastSizeInBytes(100_000_000)
            .maxTaskMemoryInBytes(1_000_000_000)
            .maxLargeBroadcastMemoryInBytes(100_000_000)
            .build();
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ResolvedFunction ABS = FUNCTIONS.resolveFunction("abs", fromTypes(BIGINT));
    private static final ResolvedFunction LIKE = FUNCTIONS.resolveFunction(LIKE_FUNCTION_NAME, fromTypes(VARCHAR, LIKE_PATTERN));
    private static final ResolvedFunction STARTS_WITH = FUNCTIONS.resolveFunction("starts_with", fromTypes(VARCHAR, VARCHAR));
    private static final Expression ABS_CUSTKEY_IS_ONE = comparison(
            EQUAL,
            new Call(ABS, ImmutableList.of(new Reference(BIGINT, "orders.custkey"))),
            new Constant(BIGINT, 1L));

    private PlanTester planTester;

    @BeforeAll
    void setUp()
    {
        planTester = PlanTester.create(TEST_SESSION, 1);
        planTester.createCatalog("tpch", new TpchConnectorFactory(1), ImmutableMap.of());
    }

    @AfterAll
    void tearDown()
    {
        planTester.close();
        planTester = null;
    }

    @Test
    void testSelectiveJoinRunsFirst()
    {
        assertPlan(
                p -> {
                    PlanNode lineitem = scan(p, "lineitem", "orderkey", "partkey", "suppkey");
                    PlanNode orders = scan(p, "orders", "orderkey", "custkey");
                    PlanNode supplier = scan(p, "supplier", "suppkey");
                    PlanNode part = scan(p, "part", "partkey", "size");
                    return p.join(
                            INNER,
                            p.join(INNER,
                                    p.join(INNER, lineitem, orders, equal(p, "lineitem.orderkey", "orders.orderkey")),
                                    supplier,
                                    equal(p, "lineitem.suppkey", "supplier.suppkey")),
                            p.filter(comparison(EQUAL, p.symbol("part.size").toSymbolReference(), new Constant(BIGINT, 1L)), part),
                            equal(p, "lineitem.partkey", "part.partkey"));
                },
                output(
                        join(INNER, builder -> builder
                                .equiCriteria("ORDERS_ORDERKEY", "LINEITEM_ORDERKEY")
                                .left(exchange(REMOTE, REPARTITION, tableScan("orders", ImmutableMap.of("ORDERS_ORDERKEY", "orderkey"))))
                                .right(join(INNER, supplierJoin -> supplierJoin
                                        .equiCriteria("LINEITEM_SUPPKEY", "SUPPLIER_SUPPKEY")
                                        .left(exchange(REMOTE, REPARTITION, join(INNER, partJoin -> partJoin
                                                .equiCriteria("LINEITEM_PARTKEY", "PART_PARTKEY")
                                                .left(tableScan("lineitem", ImmutableMap.of("LINEITEM_ORDERKEY", "orderkey", "LINEITEM_SUPPKEY", "suppkey", "LINEITEM_PARTKEY", "partkey")))
                                                .right(exchange(REMOTE, REPLICATE, filter(
                                                        comparison(EQUAL, new Reference(BIGINT, "PART_SIZE"), new Constant(BIGINT, 1L)),
                                                        tableScan("part", ImmutableMap.of("PART_PARTKEY", "partkey", "PART_SIZE", "size"))))))))
                                        .right(exchange(REMOTE, REPLICATE, tableScan("supplier", ImmutableMap.of("SUPPLIER_SUPPKEY", "suppkey")))))))));
    }

    @Test
    void testExpressionBetweenJoins()
    {
        assertThat(firstJoinedTables(p -> new Coalesce(p.symbol("lineitem.partkey").toSymbolReference(), new Constant(BIGINT, 0L)))).containsExactlyInAnyOrder("lineitem", "part");
        // The join with orders may drop the rows that this fails for
        assertThat(firstJoinedTables(p -> new Call(ABS, ImmutableList.of(p.symbol("lineitem.partkey").toSymbolReference())))).containsExactlyInAnyOrder("lineitem", "orders");
    }

    @Test
    void testExpressionOfTwoTablesBetweenJoins()
    {
        // The expression has to wait for partsupp, but this must not make lineitem do so
        PlanNode plan = optimize(SETTINGS, p -> p.join(
                INNER,
                p.project(
                        Assignments.of(p.symbol("key"), new Coalesce(p.symbol("lineitem.suppkey").toSymbolReference(), p.symbol("partsupp.suppkey").toSymbolReference())),
                        p.join(INNER,
                                p.join(INNER,
                                        scan(p, "lineitem", "orderkey", "partkey", "suppkey"),
                                        scan(p, "partsupp", "partkey", "suppkey"),
                                        equal(p, "lineitem.partkey", "partsupp.partkey")),
                                p.filter(comparison(EQUAL, p.symbol("orders.custkey").toSymbolReference(), new Constant(BIGINT, 1L)), scan(p, "orders", "orderkey", "custkey")),
                                equal(p, "lineitem.orderkey", "orders.orderkey"))),
                scan(p, "supplier", "suppkey"),
                equal(p, "key", "supplier.suppkey")));
        assertThat(firstJoinedTables(plan)).containsExactlyInAnyOrder("lineitem", "orders");
    }

    private List<String> firstJoinedTables(Function<PlanBuilder, Expression> key)
    {
        return firstJoinedTables(optimize(SETTINGS, p -> p.join(
                INNER,
                p.project(
                        Assignments.of(p.symbol("key"), key.apply(p)),
                        p.join(INNER,
                                scan(p, "lineitem", "orderkey", "partkey"),
                                scan(p, "orders", "orderkey"),
                                equal(p, "lineitem.orderkey", "orders.orderkey"))),
                p.filter(comparison(EQUAL, p.symbol("part.size").toSymbolReference(), new Constant(BIGINT, 1L)), scan(p, "part", "partkey", "size")),
                equal(p, "key", "part.partkey"))));
    }

    private static List<String> firstJoinedTables(PlanNode plan)
    {
        PlanNode firstJoin = searchFrom(plan).whereIsInstanceOfAny(JoinNode.class).findAll().getLast();
        return tables(firstJoin);
    }

    @Test
    void testSmallBuildSideIsReplicated()
    {
        assertPlan(
                p -> p.join(INNER, scan(p, "orders", "orderkey", "custkey"), scan(p, "customer", "custkey"), equal(p, "orders.custkey", "customer.custkey")),
                output(
                        join(INNER, builder -> builder
                                .equiCriteria("ORDERS_CUSTKEY", "CUSTOMER_CUSTKEY")
                                .distributionType(REPLICATED)
                                .left(tableScan("orders", ImmutableMap.of("ORDERS_CUSTKEY", "custkey")))
                                .right(exchange(REMOTE, REPLICATE, tableScan("customer", ImmutableMap.of("CUSTOMER_CUSTKEY", "custkey")))))));
    }

    @Test
    void testJoinAndAggregationShareExchange()
    {
        assertPlan(
                p -> p.aggregation(aggregation -> aggregation
                        .singleGroupingSet(p.symbol("lineitem.orderkey"))
                        .source(p.join(INNER, scan(p, "lineitem", "orderkey"), scan(p, "orders", "orderkey"), equal(p, "lineitem.orderkey", "orders.orderkey")))),
                output(
                        aggregation(
                                singleGroupingSet("LINEITEM_ORDERKEY"),
                                ImmutableMap.of(),
                                Optional.empty(),
                                FINAL,
                                join(INNER, builder -> builder
                                        .equiCriteria("ORDERS_ORDERKEY", "LINEITEM_ORDERKEY")
                                        .distributionType(PARTITIONED)
                                        .left(exchange(REMOTE, REPARTITION, tableScan("orders", ImmutableMap.of("ORDERS_ORDERKEY", "orderkey"))))
                                        .right(exchange(REMOTE, REPARTITION, aggregation(
                                                singleGroupingSet("LINEITEM_ORDERKEY"),
                                                ImmutableMap.of(),
                                                Optional.empty(),
                                                PARTIAL,
                                                tableScan("lineitem", ImmutableMap.of("LINEITEM_ORDERKEY", "orderkey")))))))));
    }

    @Test
    void testAggregationReducesRowsBeforeExchange()
    {
        assertPlan(
                p -> p.aggregation(aggregation -> aggregation
                        .singleGroupingSet(p.symbol("lineitem.suppkey"))
                        .source(scan(p, "lineitem", "suppkey"))),
                output(
                        aggregation(
                                singleGroupingSet("SUPPKEY"),
                                ImmutableMap.of(),
                                Optional.empty(),
                                FINAL,
                                exchange(REMOTE, REPARTITION,
                                        aggregation(
                                                singleGroupingSet("SUPPKEY"),
                                                ImmutableMap.of(),
                                                Optional.empty(),
                                                PARTIAL,
                                                tableScan("lineitem", ImmutableMap.of("SUPPKEY", "suppkey")))))));
    }

    @Test
    void testSortRunsOnEveryTask()
    {
        assertPlan(
                p -> p.sort(ImmutableList.of(p.symbol("orders.custkey")), scan(p, "orders", "custkey")),
                output(
                        exchange(REMOTE, GATHER, ImmutableList.of(sort("CUSTKEY", ASCENDING, FIRST)),
                                sort(
                                        ImmutableList.of(sort("CUSTKEY", ASCENDING, FIRST)),
                                        tableScan("orders", ImmutableMap.of("CUSTKEY", "custkey"))))));
    }

    @Test
    void testSortDoesNotNeedStatistics()
    {
        PlanNode plan = planTester.inTransaction(session -> optimize(
                SETTINGS,
                p -> p.sort(ImmutableList.of(p.symbol("orders.custkey")), scan(p, "orders", "custkey")),
                () -> false,
                session,
                table -> fail("Statistics are not needed: " + table)));
        assertThat(searchFrom(plan).whereIsInstanceOfAny(SortNode.class).findAll()).hasSize(1);
    }

    @Test
    void testUnknownSizeIsNotReplicated()
    {
        assertPlan(
                p -> p.join(INNER, scanAs(p, "sf100", "nation", "nation", "nationkey"), scanAs(p, "sf100", "region", "region", "regionkey"), equal(p, "nation.nationkey", "region.regionkey")),
                output(
                        join(INNER, builder -> builder
                                .equiCriteria("REGIONKEY", "NATIONKEY")
                                .distributionType(PARTITIONED)
                                .left(exchange(REMOTE, REPARTITION, tableScan("region", ImmutableMap.of("REGIONKEY", "regionkey"))))
                                .right(exchange(REMOTE, REPARTITION, tableScan("nation", ImmutableMap.of("NATIONKEY", "nationkey")))))));
    }

    @Test
    void testGuessedSizeIsNotReplicated()
    {
        // Half of the orders fit into the limit, but nobody knows how many the predicate keeps
        assertPlan(
                settings(AUTOMATIC, 20_000_000, false),
                p -> p.join(
                        INNER,
                        scan(p, "lineitem", "orderkey"),
                        p.filter(ABS_CUSTKEY_IS_ONE, scan(p, "orders", "orderkey", "custkey")),
                        equal(p, "lineitem.orderkey", "orders.orderkey")),
                anyTree(
                        join(INNER, builder -> builder
                                .equiCriteria("LINEITEM_ORDERKEY", "ORDERS_ORDERKEY")
                                .distributionType(PARTITIONED)
                                .left(anyTree(tableScan("lineitem", ImmutableMap.of("LINEITEM_ORDERKEY", "orderkey"))))
                                .right(anyTree(tableScan("orders", ImmutableMap.of("ORDERS_ORDERKEY", "orderkey")))))));
    }

    @Test
    void testFewRowsWithoutStatisticsAreReplicated()
    {
        for (boolean semiJoin : new boolean[] {false, true}) {
            PlanNode plan = optimize(SETTINGS, p -> {
                Symbol key = p.symbol("key");
                PlanNode rows = p.project(
                        Assignments.of(key, new Call(ABS, ImmutableList.of(new Reference(BIGINT, "orders.orderkey")))),
                        p.limit(10, scan(p, "orders", "orderkey")));
                if (semiJoin) {
                    Symbol partKey = p.symbol("part_key");
                    PlanNode parts = p.project(
                            Assignments.of(partKey, new Call(ABS, ImmutableList.of(new Reference(BIGINT, "part.partkey")))),
                            scan(p, "part", "partkey"));
                    rows = p.join(LEFT_SEMI, rows, parts, ImmutableList.of(new EquiJoinClause(key, partKey)), ImmutableList.of(key), ImmutableList.of(), Optional.empty());
                }
                PlanNode source = rows;
                return p.join(
                        INNER,
                        scan(p, "lineitem", "orderkey"),
                        p.aggregation(aggregation -> aggregation.singleGroupingSet(key).source(source)),
                        new EquiJoinClause(p.symbol("lineitem.orderkey"), key));
            });
            // The number of groups and matches is unknown, but there cannot be more of them than the 10 rows of the limit
            assertThat(searchFrom(plan).where(node -> node instanceof JoinNode join && join.getType() == INNER).findAll())
                    .singleElement()
                    .satisfies(join -> assertThat(((JoinNode) join).getDistributionType()).contains(REPLICATED));
        }
    }

    @Test
    void testPredicateThatMayFail()
    {
        // The join may drop the rows that the predicate fails for
        PlanNode plan = optimize(SETTINGS, p -> p.filter(ABS_CUSTKEY_IS_ONE, p.join(
                INNER,
                scan(p, "orders", "orderkey", "custkey"),
                scan(p, "lineitem", "orderkey"),
                equal(p, "orders.orderkey", "lineitem.orderkey"))));
        assertThat(searchFrom(plan).whereIsInstanceOfAny(FilterNode.class).findAll()).isEmpty();
        assertThat(searchFrom(plan).whereIsInstanceOfAny(JoinNode.class).findAll())
                .singleElement()
                .satisfies(join -> assertThat(((JoinNode) join).getFilter()).contains(ABS_CUSTKEY_IS_ONE));
    }

    @Test
    void testSelectiveJoinRunsBeforeOuterJoin()
    {
        PlanNode plan = optimize(SETTINGS, p -> p.join(
                INNER,
                p.join(LEFT, scan(p, "lineitem", "orderkey", "partkey"), scan(p, "orders", "orderkey"), equal(p, "lineitem.orderkey", "orders.orderkey")),
                p.filter(comparison(EQUAL, new Reference(BIGINT, "part.partkey"), new Constant(BIGINT, 1L)), scan(p, "part", "partkey")),
                equal(p, "lineitem.partkey", "part.partkey")));
        JoinNode top = (JoinNode) searchFrom(plan).whereIsInstanceOfAny(JoinNode.class).findFirst().orElseThrow();
        assertThat(top.getType()).isIn(LEFT, RIGHT);
    }

    @Test
    void testSelectiveJoinRunsBeforeSemiAndAntiJoin()
    {
        for (JoinType type : ImmutableList.of(LEFT_SEMI, LEFT_ANTI)) {
            PlanNode plan = optimize(SETTINGS, p -> p.join(
                    INNER,
                    p.join(
                            type,
                            scan(p, "lineitem", "orderkey", "partkey"),
                            scan(p, "orders", "orderkey"),
                            ImmutableList.of(equal(p, "lineitem.orderkey", "orders.orderkey")),
                            ImmutableList.of(p.symbol("lineitem.partkey")),
                            ImmutableList.of(),
                            Optional.empty()),
                    p.filter(comparison(EQUAL, new Reference(BIGINT, "part.partkey"), new Constant(BIGINT, 1L)), scan(p, "part", "partkey")),
                    equal(p, "lineitem.partkey", "part.partkey")));
            JoinNode top = (JoinNode) searchFrom(plan).whereIsInstanceOfAny(JoinNode.class).findFirst().orElseThrow();
            // The few rows that are left make the smaller build side
            assertThat(top.getType()).isEqualTo(type == LEFT_SEMI ? RIGHT_SEMI : RIGHT_ANTI);
        }
    }

    @Test
    void testOuterJoinWithUnusedNulls()
    {
        // The inner join drops the orders without a customer, so no join has to keep them
        PlanNode plan = optimize(SETTINGS, p -> p.join(
                INNER,
                p.join(LEFT, scan(p, "orders", "custkey"), scan(p, "customer", "custkey", "nationkey"), equal(p, "orders.custkey", "customer.custkey")),
                scan(p, "nation", "nationkey"),
                equal(p, "customer.nationkey", "nation.nationkey")));
        assertThat(searchFrom(plan).whereIsInstanceOfAny(JoinNode.class).findAll())
                .hasSize(2)
                .allSatisfy(join -> assertThat(((JoinNode) join).getType()).isEqualTo(INNER));
    }

    @Test
    void testOuterJoinPredicateThatMayFail()
    {
        // The orders of one customer would make a smaller join, but the predicate would also run for the customers without orders
        PlanNode plan = optimize(SETTINGS, p -> p.join(
                LEFT,
                p.filter(comparison(EQUAL, new Reference(BIGINT, "customer.custkey"), new Constant(BIGINT, 1L)), scan(p, "customer", "custkey")),
                p.join(
                        LEFT,
                        scan(p, "orders", "orderkey", "custkey"),
                        scan(p, "lineitem", "orderkey", "suppkey"),
                        ImmutableList.of(equal(p, "orders.orderkey", "lineitem.orderkey")),
                        ImmutableList.of(p.symbol("orders.custkey")),
                        ImmutableList.of(p.symbol("lineitem.suppkey")),
                        Optional.of(comparison(EQUAL, new Call(FUNCTIONS.resolveFunction("abs", fromTypes(BIGINT)), ImmutableList.of(new Reference(BIGINT, "orders.custkey"))), new Reference(BIGINT, "lineitem.suppkey")))),
                equal(p, "customer.custkey", "orders.custkey")));
        JoinNode top = (JoinNode) searchFrom(plan).whereIsInstanceOfAny(JoinNode.class).findFirst().orElseThrow();
        assertThat(top.getFilter()).isEmpty();
    }

    @Test
    void testCrossJoinBelowOuterJoin()
    {
        // The selective join with part does not have to wait for the cross join
        PlanNode plan = optimize(SETTINGS, p -> p.join(
                INNER,
                p.join(
                        LEFT,
                        scan(p, "lineitem", "suppkey", "partkey"),
                        p.join(INNER, scan(p, "supplier", "suppkey"), scan(p, "region", "regionkey")),
                        equal(p, "lineitem.suppkey", "supplier.suppkey")),
                p.filter(comparison(EQUAL, new Reference(BIGINT, "part.partkey"), new Constant(BIGINT, 1L)), scan(p, "part", "partkey")),
                equal(p, "lineitem.partkey", "part.partkey")));
        JoinNode top = (JoinNode) searchFrom(plan).whereIsInstanceOfAny(JoinNode.class).findFirst().orElseThrow();
        assertThat(top.getType()).isIn(LEFT, RIGHT);
    }

    @Test
    void testManyJoins()
    {
        // The search can only reorder 63 relations at once
        for (int relations : ImmutableList.of(64, 130)) {
            for (JoinType type : ImmutableList.of(INNER, LEFT)) {
                // Every table joins the first one, or the one before it
                for (boolean star : ImmutableList.of(true, false)) {
                    PlanNode plan = optimize(SETTINGS, p -> IntStream.range(0, relations)
                            .mapToObj(relation -> (PlanNode) scanAs(p, "sf1", "nation", "nation" + relation, "nationkey"))
                            .reduce((left, right) -> p.join(type, left, right, new EquiJoinClause(
                                    star ? left.getOutputSymbols().getFirst() : left.getOutputSymbols().getLast(),
                                    getOnlyElement(right.getOutputSymbols()))))
                            .orElseThrow());
                    assertThat(searchFrom(plan).whereIsInstanceOfAny(JoinNode.class).findAll())
                            .hasSize(relations - 1)
                            .noneMatch(join -> ((JoinNode) join).isCrossJoin());
                }
            }
        }
    }

    @Test
    void testManyJoinsBelowOuterJoin()
    {
        // Without the expression, the inner joins would be more relations than the search can reorder
        int relations = 40;
        PlanNode plan = optimize(SETTINGS, p -> {
            PlanNode joins = IntStream.range(0, relations)
                    .mapToObj(relation -> (PlanNode) scanAs(p, "sf1", "nation", "nation" + relation, "nationkey"))
                    .reduce((left, right) -> joinOnFirstSymbols(p, INNER, left, right))
                    .orElseThrow();
            PlanNode project = p.project(Assignments.of(p.symbol("key"), new Coalesce(joins.getOutputSymbols().getFirst().toSymbolReference(), new Constant(BIGINT, 0L))), joins);
            PlanNode moreJoins = IntStream.range(relations, 2 * relations)
                    .mapToObj(relation -> (PlanNode) scanAs(p, "sf1", "nation", "nation" + relation, "nationkey"))
                    .reduce(project, (left, right) -> joinOnFirstSymbols(p, INNER, left, right));
            return joinOnFirstSymbols(p, LEFT, moreJoins, scan(p, "region", "regionkey"));
        });
        assertThat(searchFrom(plan).whereIsInstanceOfAny(JoinNode.class).findAll()).hasSize(2 * relations);
    }

    private static PlanNode joinOnFirstSymbols(PlanBuilder p, JoinType type, PlanNode left, PlanNode right)
    {
        return p.join(type, left, right, new EquiJoinClause(left.getOutputSymbols().getFirst(), right.getOutputSymbols().getFirst()));
    }

    @Test
    void testBroadcastJoinDistributionType()
    {
        // Building the smaller customer table takes a right join, which cannot use a replicated build side
        Function<PlanBuilder, PlanNode> join = p -> p.join(
                LEFT,
                scan(p, "customer", "custkey"),
                scan(p, "orders", "custkey"),
                equal(p, "customer.custkey", "orders.custkey"));
        assertThat(repartitioningExchanges(optimize(settings(AUTOMATIC, 0, false), join))).isEqualTo(2);
        assertThat(repartitioningExchanges(optimize(settings(BROADCAST, 0, false), join))).isEqualTo(0);
    }

    @Test
    void testBroadcastOverLimit()
    {
        // The suppliers take 90 KB, or 250 KB in a hash table, and the line items 160 MB
        Function<JoinType, Function<PlanBuilder, PlanNode>> lineItemsAndSuppliers = type -> p -> {
            PlanNode lineItems = scan(p, "lineitem", "orderkey", "partkey", "suppkey");
            PlanNode suppliers = scan(p, "supplier", "suppkey");
            return p.join(
                    type,
                    lineItems,
                    suppliers,
                    ImmutableList.of(equal(p, "lineitem.suppkey", "supplier.suppkey")),
                    type.outputsOnlyRight() ? ImmutableList.of() : lineItems.getOutputSymbols(),
                    type.outputsOnlyLeft() ? ImmutableList.of() : suppliers.getOutputSymbols(),
                    Optional.empty());
        };
        CascadesSettings settings = settings(AUTOMATIC, 10_000, false);
        for (JoinType type : ImmutableList.of(INNER, LEFT, LEFT_SEMI, LEFT_ANTI)) {
            assertThat(repartitioningExchanges(optimize(settings, lineItemsAndSuppliers.apply(type)))).describedAs(type.toString()).isEqualTo(0);
        }
        // Every task would return its own copy of the suppliers
        for (JoinType type : ImmutableList.of(RIGHT, FULL, RIGHT_SEMI, RIGHT_ANTI)) {
            assertThat(repartitioningExchanges(optimize(settings, lineItemsAndSuppliers.apply(type)))).describedAs(type.toString()).isEqualTo(2);
        }

        Function<PlanBuilder, PlanNode> join = lineItemsAndSuppliers.apply(INNER);
        // Too far over the limit
        assertThat(repartitioningExchanges(optimize(settings(AUTOMATIC, 5_000, false), join))).isEqualTo(2);
        // The user does not want a broadcast
        assertThat(repartitioningExchanges(optimize(settings(AUTOMATIC, 0, false), join))).isEqualTo(2);
        assertThat(repartitioningExchanges(optimize(settings(JoinDistributionType.PARTITIONED, 10_000, false), join))).isEqualTo(2);
        // The rows fit into the memory, but not the hash table
        assertThat(repartitioningExchanges(optimize(settings(AUTOMATIC, 10_000, 200_000, false), join))).isEqualTo(2);
        // A single task sends nothing to other tasks
        CascadesSettings singleTask = CascadesSettings.builder()
                .taskCount(1)
                .taskConcurrency(8)
                .maxBroadcastSizeInBytes(10_000)
                .maxTaskMemoryInBytes(1_000_000_000)
                .maxLargeBroadcastMemoryInBytes(100_000_000)
                .build();
        assertThat(repartitioningExchanges(optimize(singleTask, join))).isEqualTo(2);
        // A broadcast would be cheaper than partitioning the orders, but not by enough to justify the risk
        assertThat(repartitioningExchanges(optimize(settings, p -> p.join(
                INNER,
                scan(p, "orders", "custkey"),
                scan(p, "supplier", "suppkey"),
                equal(p, "orders.custkey", "supplier.suppkey"))))).isEqualTo(2);
        assertThat(repartitioningExchanges(optimize(settings, p -> p.semiJoin(
                p.symbol("orders.custkey"),
                p.symbol("supplier.suppkey"),
                p.symbol("match"),
                scan(p, "orders", "custkey"),
                scan(p, "supplier", "suppkey"))))).isEqualTo(2);
        // Nothing is known about how many suppliers match a pattern, or start with a name
        for (Function<Symbol, Expression> predicate : ImmutableList.<Function<Symbol, Expression>>of(
                name -> new Call(LIKE, ImmutableList.of(name.toSymbolReference(), new Constant(LIKE_PATTERN, LikePattern.compile("%1%", Optional.empty())))),
                name -> new Call(STARTS_WITH, ImmutableList.of(name.toSymbolReference(), new Constant(VARCHAR, utf8Slice("Supplier")))))) {
            assertThat(repartitioningExchanges(optimize(settings, p -> {
                Symbol name = p.symbol("supplier.name", VARCHAR);
                TableScanNode supplier = scan(p, "supplier", "suppkey");
                return p.join(
                        INNER,
                        scan(p, "lineitem", "orderkey", "partkey", "suppkey"),
                        p.filter(
                                predicate.apply(name),
                                p.tableScan(
                                                supplier.getTable(),
                                                ImmutableList.<Symbol>builder().addAll(supplier.getOutputSymbols()).add(name).build(),
                                                ImmutableMap.<Symbol, ColumnHandle>builder().putAll(supplier.getAssignments()).put(name, new TpchColumnHandle("name", VARCHAR)).buildOrThrow())
                                        .withUseConnectorNodePartitioning(false)),
                        equal(p, "lineitem.suppkey", "supplier.suppkey"));
            }))).isEqualTo(2);
        }
    }

    @Test
    void testPartitionedJoinDistributionType()
    {
        // The limit needs the rows on one task, but that is no reason to gather the inputs of the join there
        Function<PlanBuilder, PlanNode> join = p -> p.limit(1, p.join(
                INNER,
                scan(p, "nation", "regionkey"),
                scan(p, "region", "regionkey"),
                equal(p, "nation.regionkey", "region.regionkey")));
        assertThat(repartitioningExchanges(optimize(settings(JoinDistributionType.PARTITIONED, 0, false), join))).isEqualTo(2);
    }

    @Test
    void testExactPartitioning()
    {
        Function<PlanBuilder, PlanNode> joins = p -> p.join(
                INNER,
                p.join(INNER,
                        scan(p, "lineitem", "partkey", "suppkey"),
                        scan(p, "partsupp", "partkey", "suppkey"),
                        equal(p, "lineitem.partkey", "partsupp.partkey"),
                        equal(p, "lineitem.suppkey", "partsupp.suppkey")),
                scan(p, "part", "partkey"),
                equal(p, "lineitem.partkey", "part.partkey"));
        // all joins can use a partitioning on the part key, unless that is not precise enough
        assertThat(repartitioningExchanges(optimize(settings(JoinDistributionType.PARTITIONED, 0, false), joins))).isEqualTo(3);
        assertThat(repartitioningExchanges(optimize(settings(JoinDistributionType.PARTITIONED, 0, true), joins))).isEqualTo(4);
    }

    @Test
    void testUnionOfPartitionedJoins()
    {
        // The joins read from exchanges, so one stage can run both of them
        assertPlan(
                settings(JoinDistributionType.PARTITIONED, 0, false),
                p -> {
                    Symbol key = p.symbol("key");
                    return p.aggregation(aggregation -> aggregation
                            .singleGroupingSet(key)
                            .source(p.union(
                                    ImmutableListMultimap.of(key, p.symbol("orders.custkey"), key, p.symbol("partsupp.suppkey")),
                                    ImmutableList.of(
                                            p.join(INNER, scan(p, "lineitem", "orderkey"), scan(p, "orders", "orderkey", "custkey"), equal(p, "lineitem.orderkey", "orders.orderkey")),
                                            p.join(INNER, scan(p, "partsupp", "partkey", "suppkey"), scan(p, "part", "partkey"), equal(p, "partsupp.partkey", "part.partkey"))))));
                },
                output(
                        aggregation(ImmutableMap.of(), FINAL,
                                exchange(REMOTE, REPARTITION,
                                        union(
                                                aggregation(ImmutableMap.of(),
                                                        PARTIAL,
                                                        node(JoinNode.class, anyTree(tableScan("lineitem")), anyTree(tableScan("orders")))),
                                                aggregation(ImmutableMap.of(),
                                                        PARTIAL,
                                                        node(JoinNode.class, anyTree(tableScan("partsupp")), anyTree(tableScan("part")))))))));
    }

    @Test
    void testDynamicFilterSavesMoreThanSmallBuildSide()
    {
        // The filter on the few nations of the suppliers keeps most customers from being aggregated
        Function<PlanBuilder, PlanNode> join = p -> p.join(
                INNER,
                p.filter(comparison(LESS_THAN, new Reference(BIGINT, "supplier.nationkey"), new Constant(BIGINT, 5L)), scan(p, "supplier", "nationkey")),
                p.aggregation(aggregation -> aggregation
                        .singleGroupingSet(p.symbol("customer.nationkey"))
                        .source(scan(p, "customer", "nationkey"))),
                equal(p, "supplier.nationkey", "customer.nationkey"));
        assertThat(probedTables(optimize(settings(true), join))).containsExactly("customer");
        assertThat(probedTables(optimize(settings(false), join))).containsExactly("supplier");
    }

    @Test
    void testManyJoinOrders()
    {
        // Every relation can be joined with every other, which makes far too many orders to look at
        int relations = 20;
        PlanNode result = optimize(SETTINGS, p -> IntStream.range(0, relations)
                .mapToObj(relation -> (PlanNode) scanAs(p, "sf1", "nation", "nation" + relation, "nationkey"))
                .reduce((left, right) -> joinOnFirstSymbols(p, INNER, left, right))
                .orElseThrow());

        List<PlanNode> joins = searchFrom(result).whereIsInstanceOfAny(JoinNode.class).findAll();
        assertThat(joins).hasSize(relations - 1)
                .noneMatch(join -> ((JoinNode) join).isCrossJoin());
    }

    @Test
    void testTimeout()
    {
        PlanNode plan = optimize(
                SETTINGS,
                p -> p.join(
                        INNER,
                        p.join(INNER,
                                p.join(INNER,
                                        scan(p, "lineitem", "orderkey", "partkey", "suppkey"),
                                        scan(p, "orders", "orderkey"),
                                        equal(p, "lineitem.orderkey", "orders.orderkey")),
                                scan(p, "part", "partkey"),
                                equal(p, "lineitem.partkey", "part.partkey")),
                        scan(p, "supplier", "suppkey"),
                        equal(p, "lineitem.suppkey", "supplier.suppkey")),
                () -> true);

        // Even the first plan that is found does not put the largest table into a hash table
        assertThat(searchFrom(plan).whereIsInstanceOfAny(JoinNode.class).findAll())
                .hasSize(3)
                .allSatisfy(join -> assertThat(searchFrom(((JoinNode) join).getRight()).whereIsInstanceOfAny(JoinNode.class).matches()).isFalse());
    }

    private static CascadesSettings settings(JoinDistributionType joinDistributionType, double maxBroadcastSizeInBytes, boolean exactPartitioning)
    {
        return settings(joinDistributionType, maxBroadcastSizeInBytes, 100_000_000, exactPartitioning);
    }

    private static CascadesSettings settings(JoinDistributionType joinDistributionType, double maxBroadcastSizeInBytes, double maxLargeBroadcastMemoryInBytes, boolean exactPartitioning)
    {
        return CascadesSettings.builder()
                .taskCount(8)
                .taskConcurrency(8)
                .joinDistributionType(joinDistributionType)
                .maxBroadcastSizeInBytes(maxBroadcastSizeInBytes)
                .maxTaskMemoryInBytes(1_000_000_000)
                .maxLargeBroadcastMemoryInBytes(maxLargeBroadcastMemoryInBytes)
                .exactPartitioning(exactPartitioning)
                .build();
    }

    private static CascadesSettings settings(boolean dynamicFiltering)
    {
        return CascadesSettings.builder()
                .taskCount(8)
                .taskConcurrency(8)
                .maxBroadcastSizeInBytes(100_000_000)
                .maxTaskMemoryInBytes(1_000_000_000)
                .maxLargeBroadcastMemoryInBytes(100_000_000)
                .dynamicFiltering(dynamicFiltering)
                .build();
    }

    private static List<String> probedTables(PlanNode plan)
    {
        JoinNode join = (JoinNode) searchFrom(plan).whereIsInstanceOfAny(JoinNode.class).findOnlyElement();
        return tables(join.getLeft());
    }

    private static List<String> tables(PlanNode plan)
    {
        return searchFrom(plan).whereIsInstanceOfAny(TableScanNode.class).findAll().stream()
                .map(scan -> ((TpchTableHandle) ((TableScanNode) scan).getTable().connectorHandle()).tableName())
                .collect(toImmutableList());
    }

    private static long repartitioningExchanges(PlanNode plan)
    {
        return searchFrom(plan)
                .where(node -> node instanceof ExchangeNode exchange && exchange.getType() == REPARTITION)
                .count();
    }

    private void assertPlan(Function<PlanBuilder, PlanNode> planCreator, PlanMatchPattern pattern)
    {
        assertPlan(SETTINGS, planCreator, pattern);
    }

    private void assertPlan(CascadesSettings settings, Function<PlanBuilder, PlanNode> planCreator, PlanMatchPattern pattern)
    {
        planTester.inTransaction(session -> {
            Metadata metadata = planTester.getPlannerContext().getMetadata();
            Plan plan = new Plan(optimize(settings, planCreator, () -> false, session, tableStatsProvider(session)), StatsAndCosts.empty());
            PlanAssert.assertPlan(session, metadata, planTester.getPlannerContext().getFunctionManager(), planTester.getStatsCalculator(), plan, pattern);
            return null;
        });
    }

    private PlanNode optimize(CascadesSettings settings, Function<PlanBuilder, PlanNode> planCreator)
    {
        return optimize(settings, planCreator, () -> false);
    }

    private PlanNode optimize(CascadesSettings settings, Function<PlanBuilder, PlanNode> planCreator, BooleanSupplier timeout)
    {
        return planTester.inTransaction(session -> optimize(settings, planCreator, timeout, session, tableStatsProvider(session)));
    }

    private PlanNode optimize(CascadesSettings settings, Function<PlanBuilder, PlanNode> planCreator, BooleanSupplier timeout, Session session, TableStatsProvider tableStatsProvider)
    {
        // registers the catalog for the transaction
        planTester.getPlannerContext().getMetadata().getCatalogHandle(session, "tpch");
        PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
        PlanBuilder planBuilder = new PlanBuilder(idAllocator, planTester.getPlannerContext(), session);
        PlanNode plan = planCreator.apply(planBuilder);
        List<Symbol> outputs = plan.getOutputSymbols();
        PlanNode root = planBuilder.output(Lists.transform(outputs, Symbol::name), outputs, plan);

        CascadesOptimizer optimizer = new CascadesOptimizer(
                planTester.getPlannerContext(),
                planTester.getStatsCalculator(),
                planTester.getNodePartitioningManager(),
                new TaskCountEstimator(settings::taskCount),
                new CascadesRules(DefaultCascadesRules.defaultRules(planTester.getPlannerContext())));
        PlanOptimizer.Context context = new PlanOptimizer.Context(
                session,
                new SymbolAllocator(planBuilder.getSymbols()),
                idAllocator,
                WarningCollector.NOOP,
                createPlanOptimizersStatsCollector(),
                tableStatsProvider,
                RuntimeInfoProvider.noImplementation());
        return optimizer.optimize(root, settings, context, timeout).plan();
    }

    private TableStatsProvider tableStatsProvider(Session session)
    {
        return new CachingTableStatsProvider(planTester.getPlannerContext().getMetadata(), session, () -> false);
    }

    private TableScanNode scan(PlanBuilder p, String table, String... columns)
    {
        return scanAs(p, "sf1", table, table, columns);
    }

    private TableScanNode scanAs(PlanBuilder p, String schema, String table, String alias, String... columns)
    {
        Map<Symbol, ColumnHandle> assignments = Arrays.stream(columns)
                .collect(toImmutableMap(column -> p.symbol(alias + "." + column), column -> new TpchColumnHandle(column, BIGINT)));
        return p.tableScan(
                        new TableHandle(
                                planTester.getCatalogHandle("tpch"),
                                new TpchTableHandle(schema, table, schema.equals("sf1") ? 1 : 100),
                                TestingTransactionHandle.create()),
                        ImmutableList.copyOf(assignments.keySet()),
                        assignments)
                .withUseConnectorNodePartitioning(false);
    }

    private static EquiJoinClause equal(PlanBuilder p, String left, String right)
    {
        return new EquiJoinClause(p.symbol(left), p.symbol(right));
    }
}
