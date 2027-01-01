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
package io.trino.sql.planner.v2.finalization;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.warnings.WarningCollector;
import io.trino.metadata.TableHandle;
import io.trino.plugin.tpch.TpchColumnHandle;
import io.trino.plugin.tpch.TpchTableHandle;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.assertions.PlanAssert;
import io.trino.sql.planner.assertions.PlanMatchPattern;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DynamicFilterSourceNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.sanity.DynamicFiltersChecker;
import io.trino.sql.planner.sanity.ValidateDependenciesChecker;
import io.trino.testing.TestingTransactionHandle;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.Optional;

import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.assertions.PlanMatchPattern.equiJoinClause;
import static io.trino.sql.planner.assertions.PlanMatchPattern.exchange;
import static io.trino.sql.planner.assertions.PlanMatchPattern.expression;
import static io.trino.sql.planner.assertions.PlanMatchPattern.filter;
import static io.trino.sql.planner.assertions.PlanMatchPattern.join;
import static io.trino.sql.planner.assertions.PlanMatchPattern.limit;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.semiJoin;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.sql.planner.assertions.PlanMatchPattern.union;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.sql.planner.assertions.SemiJoinDynamicFilterProducer.dynamicFilter;
import static io.trino.sql.planner.assertions.SemiJoinDynamicFilterProducer.noDynamicFilter;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.plan.ExchangeNode.partitionedExchange;
import static io.trino.sql.planner.plan.ExchangeNode.replicatedExchange;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
class TestDynamicFilterWiring
        extends BasePlanTest
{
    private final PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
    private PlannerContext plannerContext;
    private Symbol lineitemKey;
    private TableScanNode lineitem;
    private Symbol ordersKey;
    private TableScanNode orders;
    private Symbol customerKey;
    private TableScanNode customer;

    @BeforeAll
    void setUp()
    {
        plannerContext = getPlanTester().getPlannerContext();
        lineitemKey = new Symbol(BIGINT, "lineitem_key");
        lineitem = scan("lineitem", "orderkey", lineitemKey);
        ordersKey = new Symbol(BIGINT, "orders_key");
        orders = scan("orders", "orderkey", ordersKey);
        customerKey = new Symbol(BIGINT, "customer_key");
        customer = scan("customer", "custkey", customerKey);
    }

    private TableScanNode scan(String table, String column, Symbol symbol)
    {
        TableHandle handle = new TableHandle(getCurrentCatalogHandle(), new TpchTableHandle("tiny", table, 0.01), TestingTransactionHandle.create());
        return new TableScanNode(idAllocator.getNextId(), handle, ImmutableList.of(symbol), ImmutableMap.of(symbol, new TpchColumnHandle(column, symbol.type())), TupleDomain.all(), Optional.empty(), false, Optional.empty());
    }

    @Test
    void testBroadcastJoin()
    {
        // A query can repeat a condition
        EquiJoinClause criteria = new EquiJoinClause(lineitemKey, ordersKey);
        assertWiring(
                newJoin(INNER, lineitem, replicatedExchange(idAllocator.getNextId(), REMOTE, orders), criteria, criteria),
                join(INNER, join -> join
                        .equiCriteria("lineitem_key", "orders_key")
                        .addDynamicFilter("filter", "orders_key")
                        .left(filteredLineitem("filter"))
                        .right(exchange(REMOTE, REPLICATE, tableScan("orders", ImmutableMap.of("orders_key", "orderkey"))))));
    }

    @Test
    void testPartitionedJoin()
    {
        assertWiring(
                newJoin(
                        INNER,
                        partitionedExchange(idAllocator.getNextId(), REMOTE, lineitem, ImmutableList.of(lineitemKey)),
                        partitionedExchange(idAllocator.getNextId(), REMOTE, orders, ImmutableList.of(ordersKey)),
                        new EquiJoinClause(lineitemKey, ordersKey)),
                join(INNER, join -> join
                        .equiCriteria("lineitem_key", "orders_key")
                        .addDynamicFilter("filter", "orders_key")
                        .left(exchange(REMOTE, REPARTITION, filteredLineitem("filter")))
                        .right(exchange(REMOTE, REPARTITION, tableScan("orders", ImmutableMap.of("orders_key", "orderkey"))))));
    }

    @Test
    void testOuterJoin()
    {
        // The join drops probe rows without a match only if it is a right join
        assertWiring(
                newJoin(RIGHT, lineitem, orders, new EquiJoinClause(lineitemKey, ordersKey)),
                join(RIGHT, join -> join
                        .equiCriteria("lineitem_key", "orders_key")
                        .addDynamicFilter("filter", "orders_key")
                        .left(filteredLineitem("filter"))
                        .right(tableScan("orders", ImmutableMap.of("orders_key", "orderkey")))));
        assertWiring(
                newJoin(LEFT, lineitem, orders, new EquiJoinClause(lineitemKey, ordersKey)),
                join(LEFT, join -> join
                        .equiCriteria("lineitem_key", "orders_key")
                        .left(tableScan("lineitem", ImmutableMap.of("lineitem_key", "orderkey")))
                        .right(tableScan("orders", ImmutableMap.of("orders_key", "orderkey")))));
    }

    @Test
    void testInequality()
    {
        assertWiring(
                new FilterNode(
                        idAllocator.getNextId(),
                        newJoin(INNER, lineitem, orders),
                        comparison(GREATER_THAN, lineitemKey.toSymbolReference(), ordersKey.toSymbolReference())),
                filter(
                        comparison(GREATER_THAN, new Reference(BIGINT, "lineitem_key"), new Reference(BIGINT, "orders_key")),
                        join(INNER, join -> join
                                .addDynamicFilter("filter", "orders_key")
                                .left(filter(
                                        TRUE,
                                        filters -> filters.addConsumer(consumer -> consumer.alias("filter").expression(BIGINT, "lineitem_key").operator(GREATER_THAN)),
                                        tableScan("lineitem", ImmutableMap.of("lineitem_key", "orderkey"))))
                                .right(tableScan("orders", ImmutableMap.of("orders_key", "orderkey"))))));
    }

    @Test
    void testSemiJoin()
    {
        Symbol match = new Symbol(BOOLEAN, "match");
        PlanNode semiJoin = new SemiJoinNode(idAllocator.getNextId(), lineitem, orders, lineitemKey, ordersKey, match, Optional.empty(), Optional.empty());
        assertWiring(
                new FilterNode(idAllocator.getNextId(), semiJoin, match.toSymbolReference()),
                filter(
                        new Reference(BOOLEAN, "match"),
                        semiJoin(
                                "lineitem_key",
                                "orders_key",
                                "match",
                                dynamicFilter("filter"),
                                filteredLineitem("filter"),
                                tableScan("orders", ImmutableMap.of("orders_key", "orderkey")))));

        // Rows without a match are in the output
        assertWiring(
                semiJoin,
                semiJoin(
                        "lineitem_key",
                        "orders_key",
                        "match",
                        noDynamicFilter(),
                        tableScan("lineitem", ImmutableMap.of("lineitem_key", "orderkey")),
                        tableScan("orders", ImmutableMap.of("orders_key", "orderkey"))));
    }

    @Test
    void testEqualColumns()
    {
        // The filter on the key of lineitem also holds for the key of orders
        assertWiring(
                newJoin(
                        INNER,
                        newJoin(INNER, lineitem, orders, new EquiJoinClause(lineitemKey, ordersKey)),
                        customer,
                        new EquiJoinClause(lineitemKey, customerKey)),
                join(INNER, upper -> upper
                        .equiCriteria("lineitem_key", "customer_key")
                        .addDynamicFilter("upper", "customer_key")
                        .left(join(INNER, lower -> lower
                                .equiCriteria("lineitem_key", "orders_key")
                                .addDynamicFilter("lower", "orders_key")
                                .left(filteredLineitem("upper", "lower"))
                                .right(filter(
                                        TRUE,
                                        filters -> filters.addConsumer(consumer -> consumer.alias("upper").expression(BIGINT, "orders_key")),
                                        tableScan("orders", ImmutableMap.of("orders_key", "orderkey"))))))
                        .right(tableScan("customer", ImmutableMap.of("customer_key", "custkey")))));
    }

    @Test
    void testCastOfEqualColumn()
    {
        // Two equal timestamps in different time zones can have different dates, so the filter on the order date does not hold for the ship date
        Symbol first = new Symbol(TIMESTAMP_TZ_MILLIS, "first");
        Symbol second = new Symbol(TIMESTAMP_TZ_MILLIS, "second");
        Symbol firstDate = new Symbol(DATE, "first_date");
        Symbol secondDate = new Symbol(DATE, "second_date");
        Symbol shipDate = new Symbol(DATE, "ship_date");
        Symbol orderDate = new Symbol(DATE, "order_date");
        PlanNode equalTimestamps = new FilterNode(
                idAllocator.getNextId(),
                new ValuesNode(idAllocator.getNextId(), ImmutableList.of(first, second)),
                comparison(EQUAL, first.toSymbolReference(), second.toSymbolReference()));
        PlanNode shipments = newJoin(
                INNER,
                scan("lineitem", "shipdate", shipDate),
                new ProjectNode(idAllocator.getNextId(), equalTimestamps, Assignments.of(first, first.toSymbolReference(), secondDate, new Cast(second.toSymbolReference(), DATE))),
                new EquiJoinClause(shipDate, secondDate));
        assertWiring(
                newJoin(
                        INNER,
                        new ProjectNode(idAllocator.getNextId(), shipments, Assignments.of(firstDate, new Cast(first.toSymbolReference(), DATE))),
                        scan("orders", "orderdate", orderDate),
                        new EquiJoinClause(firstDate, orderDate)),
                join(INNER, upper -> upper
                        .equiCriteria("first_date", "order_date")
                        .left(project(
                                ImmutableMap.of("first_date", expression(new Cast(new Reference(TIMESTAMP_TZ_MILLIS, "first"), DATE))),
                                join(INNER, lower -> lower
                                        .equiCriteria("ship_date", "second_date")
                                        .addDynamicFilter("lower", "second_date")
                                        .left(filter(
                                                TRUE,
                                                filters -> filters.addConsumer(consumer -> consumer.alias("lower").expression(DATE, "ship_date")),
                                                tableScan("lineitem", ImmutableMap.of("ship_date", "shipdate"))))
                                        .right(project(
                                                ImmutableMap.of("second_date", expression(new Cast(new Reference(TIMESTAMP_TZ_MILLIS, "second"), DATE))),
                                                filter(
                                                        comparison(EQUAL, new Reference(TIMESTAMP_TZ_MILLIS, "first"), new Reference(TIMESTAMP_TZ_MILLIS, "second")),
                                                        values("first", "second")))))))
                        .right(tableScan("orders", ImmutableMap.of("order_date", "orderdate")))));
    }

    @Test
    void testOuterJoinWithDroppedNulls()
    {
        // The join above the union drops the rows of the left join that have no order, which makes it an inner join
        Symbol unionKey = new Symbol(BIGINT, "union_key");
        Symbol otherKey = new Symbol(BIGINT, "other_key");
        assertWiring(
                newJoin(
                        INNER,
                        new UnionNode(
                                idAllocator.getNextId(),
                                ImmutableList.of(
                                        newJoin(LEFT, lineitem, orders, new EquiJoinClause(lineitemKey, ordersKey)),
                                        new ValuesNode(idAllocator.getNextId(), ImmutableList.of(otherKey))),
                                ImmutableListMultimap.of(unionKey, ordersKey, unionKey, otherKey),
                                ImmutableList.of(unionKey)),
                        customer,
                        new EquiJoinClause(unionKey, customerKey)),
                join(INNER, upper -> upper
                        .equiCriteria("union_key", "customer_key")
                        .addDynamicFilter("upper", "customer_key")
                        .left(union(
                                join(INNER, lower -> lower
                                        .equiCriteria("lineitem_key", "orders_key")
                                        .addDynamicFilter("lower", "orders_key")
                                        .left(filteredLineitem("upper", "lower"))
                                        .right(filter(
                                                TRUE,
                                                filters -> filters.addConsumer(consumer -> consumer.alias("upper").expression(BIGINT, "orders_key")),
                                                tableScan("orders", ImmutableMap.of("orders_key", "orderkey"))))),
                                values("other_key"))
                                .withAlias("union_key", (node, _, _, _) -> Optional.of(node.getOutputSymbols().getFirst())))
                        .right(tableScan("customer", ImmutableMap.of("customer_key", "custkey")))));
    }

    @Test
    void testOuterJoinWithoutKeysAndWithDroppedNulls()
    {
        // As in testOuterJoinWithDroppedNulls. Nothing above needs the key of lineitem, but a join without keys returns all columns.
        Symbol unionKey = new Symbol(BIGINT, "union_key");
        Symbol otherKey = new Symbol(BIGINT, "other_key");
        PlanMatchPattern lineitemScan = tableScan("lineitem", ImmutableMap.of("lineitem_key", "orderkey"));
        PlanMatchPattern filteredOrders = filter(
                TRUE,
                filters -> filters.addConsumer(consumer -> consumer.alias("filter").expression(BIGINT, "orders_key")),
                tableScan("orders", ImmutableMap.of("orders_key", "orderkey")));
        for (JoinType type : ImmutableList.of(LEFT, RIGHT)) {
            boolean ordersFirst = type == RIGHT;
            JoinNode outerJoin = new JoinNode(
                    idAllocator.getNextId(),
                    type,
                    ordersFirst ? orders : lineitem,
                    ordersFirst ? lineitem : orders,
                    ImmutableList.of(),
                    ordersFirst ? ImmutableList.of(ordersKey) : ImmutableList.of(),
                    ordersFirst ? ImmutableList.of() : ImmutableList.of(ordersKey),
                    false,
                    Optional.empty(),
                    Optional.of(ordersFirst ? PARTITIONED : REPLICATED),
                    Optional.empty(),
                    ImmutableMap.of(),
                    Optional.empty());
            assertWiring(
                    newJoin(
                            INNER,
                            new UnionNode(
                                    idAllocator.getNextId(),
                                    ImmutableList.of(outerJoin, new ValuesNode(idAllocator.getNextId(), ImmutableList.of(otherKey))),
                                    ImmutableListMultimap.of(unionKey, ordersKey, unionKey, otherKey),
                                    ImmutableList.of(unionKey)),
                            customer,
                            new EquiJoinClause(unionKey, customerKey)),
                    join(INNER, upper -> upper
                            .equiCriteria("union_key", "customer_key")
                            .addDynamicFilter("filter", "customer_key")
                            .left(union(
                                    project(join(INNER, lower -> lower
                                            .distributionType(REPLICATED)
                                            .left(ordersFirst ? filteredOrders : lineitemScan)
                                            .right(ordersFirst ? lineitemScan : filteredOrders))),
                                    values("other_key"))
                                    .withAlias("union_key", (node, _, _, _) -> Optional.of(node.getOutputSymbols().getFirst())))
                            .right(tableScan("customer", ImmutableMap.of("customer_key", "custkey")))));
        }
    }

    @Test
    void testSharedRead()
    {
        // The other readers need the rows without an order, so the join stays as it is
        assertWiring(
                newJoin(
                        INNER,
                        partitionedExchange(
                                idAllocator.getNextId(),
                                REMOTE,
                                newJoin(LEFT, lineitem, orders, new EquiJoinClause(lineitemKey, ordersKey)),
                                ImmutableList.of(ordersKey))
                                .asSharedRead(),
                        customer,
                        new EquiJoinClause(ordersKey, customerKey)),
                join(INNER, upper -> upper
                        .equiCriteria("orders_key", "customer_key")
                        .left(exchange(REMOTE, REPARTITION, join(LEFT, lower -> lower
                                .equiCriteria("lineitem_key", "orders_key")
                                .left(tableScan("lineitem", ImmutableMap.of("lineitem_key", "orderkey")))
                                .right(tableScan("orders", ImmutableMap.of("orders_key", "orderkey"))))))
                        .right(tableScan("customer", ImmutableMap.of("customer_key", "custkey")))));
    }

    @Test
    void testAlwaysNullColumn()
    {
        // No row of the first input of the union has a customer
        Symbol nullKey = new Symbol(BIGINT, "null_key");
        Symbol unionKey = new Symbol(BIGINT, "union_key");
        assertWiring(
                newJoin(
                        INNER,
                        new UnionNode(
                                idAllocator.getNextId(),
                                ImmutableList.of(
                                        new ProjectNode(idAllocator.getNextId(), orders, Assignments.of(nullKey, new Constant(BIGINT, null))),
                                        lineitem),
                                ImmutableListMultimap.of(unionKey, nullKey, unionKey, lineitemKey),
                                ImmutableList.of(unionKey)),
                        customer,
                        new EquiJoinClause(unionKey, customerKey)),
                join(INNER, join -> join
                        .equiCriteria("union_key", "customer_key")
                        .addDynamicFilter("filter", "customer_key")
                        .left(union(values("null_key"), filteredLineitem("filter"))
                                .withAlias("union_key", (node, _, _, _) -> Optional.of(node.getOutputSymbols().getFirst())))
                        .right(tableScan("customer", ImmutableMap.of("customer_key", "custkey")))));
    }

    @Test
    void testNoFilterWithoutTable()
    {
        PlanMatchPattern ordersScan = tableScan("orders", ImmutableMap.of("orders_key", "orderkey"));

        // No table has the values of a computed column
        Symbol computed = new Symbol(BIGINT, "computed");
        assertWiring(
                newJoin(
                        INNER,
                        new ProjectNode(idAllocator.getNextId(), lineitem, Assignments.of(computed, new Constant(BIGINT, 1L))),
                        orders,
                        new EquiJoinClause(computed, ordersKey)),
                join(INNER, join -> join
                        .equiCriteria("computed", "orders_key")
                        .left(project(ImmutableMap.of("computed", expression(new Constant(BIGINT, 1L))), tableScan("lineitem")))
                        .right(ordersScan)));

        // Below the limit, a filter would change which rows it returns
        assertWiring(
                newJoin(INNER, new LimitNode(idAllocator.getNextId(), lineitem, 10, false), orders, new EquiJoinClause(lineitemKey, ordersKey)),
                join(INNER, join -> join
                        .equiCriteria("lineitem_key", "orders_key")
                        .left(limit(10, tableScan("lineitem", ImmutableMap.of("lineitem_key", "orderkey"))))
                        .right(ordersScan)));
    }

    @Test
    void testTaskRetries()
    {
        Session session = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty(RETRY_POLICY, "TASK")
                .build();
        PlanMatchPattern ordersScan = tableScan("orders", ImmutableMap.of("orders_key", "orderkey"));

        // The stage that reads the build side collects the values, because the join may start after the table that it filters
        assertWiring(
                session,
                newJoin(INNER, lineitem, replicatedExchange(idAllocator.getNextId(), REMOTE, orders), new EquiJoinClause(lineitemKey, ordersKey)),
                join(INNER, join -> join
                        .equiCriteria("lineitem_key", "orders_key")
                        .addDynamicFilter("filter", "orders_key")
                        .left(filteredLineitem("filter"))
                        .right(exchange(REMOTE, REPLICATE, node(DynamicFilterSourceNode.class, ordersScan)))));
        Symbol match = new Symbol(BOOLEAN, "match");
        assertWiring(
                session,
                new FilterNode(
                        idAllocator.getNextId(),
                        new SemiJoinNode(
                                idAllocator.getNextId(),
                                lineitem,
                                partitionedExchange(idAllocator.getNextId(), REMOTE, orders, ImmutableList.of(ordersKey)),
                                lineitemKey,
                                ordersKey,
                                match,
                                Optional.empty(),
                                Optional.empty()),
                        match.toSymbolReference()),
                filter(
                        new Reference(BOOLEAN, "match"),
                        semiJoin(
                                "lineitem_key",
                                "orders_key",
                                "match",
                                dynamicFilter("filter"),
                                filteredLineitem("filter"),
                                exchange(REMOTE, REPARTITION, node(DynamicFilterSourceNode.class, ordersScan)))));

        // The same stage reads both sides
        assertWiring(
                session,
                newJoin(INNER, lineitem, orders, new EquiJoinClause(lineitemKey, ordersKey)),
                join(INNER, join -> join
                        .equiCriteria("lineitem_key", "orders_key")
                        .left(tableScan("lineitem", ImmutableMap.of("lineitem_key", "orderkey")))
                        .right(ordersScan)));

        // Only the column that comes from the exchange can be collected below it
        Symbol computed = new Symbol(BIGINT, "computed");
        assertWiring(
                session,
                newJoin(
                        INNER,
                        lineitem,
                        new ProjectNode(
                                idAllocator.getNextId(),
                                replicatedExchange(idAllocator.getNextId(), REMOTE, orders),
                                Assignments.of(ordersKey, ordersKey.toSymbolReference(), computed, new Constant(BIGINT, 1L))),
                        new EquiJoinClause(lineitemKey, ordersKey),
                        new EquiJoinClause(lineitemKey, computed)),
                join(INNER, join -> join
                        .equiCriteria(ImmutableList.of(equiJoinClause("lineitem_key", "orders_key"), equiJoinClause("lineitem_key", "computed")))
                        .addDynamicFilter("filter", "orders_key")
                        .left(filteredLineitem("filter"))
                        .right(project(
                                ImmutableMap.of("computed", expression(new Constant(BIGINT, 1L))),
                                exchange(REMOTE, REPLICATE, node(DynamicFilterSourceNode.class, ordersScan))))));
    }

    private static PlanMatchPattern filteredLineitem(String... filterAliases)
    {
        return filter(
                TRUE,
                filters -> {
                    for (String alias : filterAliases) {
                        filters.addConsumer(consumer -> consumer.alias(alias).expression(BIGINT, "lineitem_key"));
                    }
                },
                tableScan("lineitem", ImmutableMap.of("lineitem_key", "orderkey")));
    }

    private JoinNode newJoin(JoinType type, PlanNode left, PlanNode right, EquiJoinClause... criteria)
    {
        return new JoinNode(
                idAllocator.getNextId(),
                type,
                left,
                right,
                ImmutableList.copyOf(criteria),
                left.getOutputSymbols(),
                right.getOutputSymbols(),
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
    }

    private void assertWiring(PlanNode plan, PlanMatchPattern expected)
    {
        assertWiring(getPlanTester().getDefaultSession(), plan, expected);
    }

    private void assertWiring(Session session, PlanNode plan, PlanMatchPattern expected)
    {
        getPlanTester().inTransaction(session, transactionSession -> {
            // registers the catalog for the transaction
            plannerContext.getMetadata().getCatalogHandle(transactionSession, transactionSession.getCatalog().orElseThrow());
            PlanNode reduced = new OuterJoinReduction(plannerContext, transactionSession, idAllocator).reduce(plan);
            PlanNode wired = new DynamicFilterWiring(plannerContext, transactionSession, idAllocator).wire(reduced);
            new DynamicFiltersChecker().validate(wired, transactionSession, plannerContext, WarningCollector.NOOP);
            new ValidateDependenciesChecker().validate(wired, transactionSession, plannerContext, WarningCollector.NOOP);
            PlanAssert.assertPlan(
                    transactionSession,
                    plannerContext.getMetadata(),
                    plannerContext.getFunctionManager(),
                    getPlanTester().getStatsCalculator(),
                    new Plan(wired, StatsAndCosts.empty()),
                    expected);
            return null;
        });
    }
}
