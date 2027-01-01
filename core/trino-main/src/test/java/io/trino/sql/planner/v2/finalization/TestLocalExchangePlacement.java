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
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.cost.CachingStatsProvider;
import io.trino.cost.CachingTableStatsProvider;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.warnings.WarningCollector;
import io.trino.metadata.TableHandle;
import io.trino.plugin.tpch.TpchColumnHandle;
import io.trino.plugin.tpch.TpchTableHandle;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.RowType;
import io.trino.sql.PlannerContext;
import io.trino.sql.planner.GroupIdInputPartitioning;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.TestingWriterTarget;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.assertions.PlanAssert;
import io.trino.sql.planner.assertions.PlanMatchPattern;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AggregationNode.GroupingSetDescriptor;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.sanity.ValidateAggregationsWithDefaultValues;
import io.trino.testing.TestingTransactionHandle;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;
import java.util.Optional;

import static io.trino.SystemSessionProperties.ENABLE_INTERMEDIATE_AGGREGATIONS;
import static io.trino.SystemSessionProperties.JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT;
import static io.trino.SystemSessionProperties.PREFER_PARTIAL_AGGREGATION;
import static io.trino.SystemSessionProperties.SPILL_ENABLED;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.SystemSessionProperties.TASK_MIN_WRITER_COUNT;
import static io.trino.SystemSessionProperties.TASK_SCALE_WRITERS_ENABLED;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.sql.planner.assertions.PlanMatchPattern.aggregation;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.assignUniqueId;
import static io.trino.sql.planner.assertions.PlanMatchPattern.exchange;
import static io.trino.sql.planner.assertions.PlanMatchPattern.join;
import static io.trino.sql.planner.assertions.PlanMatchPattern.markDistinct;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableWriter;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.sql.planner.assertions.PlanMatchPattern.window;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.INTERMEDIATE;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.AggregationNode.globalAggregation;
import static io.trino.sql.planner.plan.AggregationNode.groupingSets;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.gatheringExchange;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
class TestLocalExchangePlacement
        extends BasePlanTest
{
    private static final PlanMatchPattern LINEITEM = tableScan("lineitem", ImmutableMap.of("lineitem_key", "partkey"));
    private static final PlanMatchPattern ORDERS = tableScan("orders", ImmutableMap.of("orders_key", "custkey"));

    private final PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
    private PlannerContext plannerContext;
    private Symbol lineitemKey;
    private TableScanNode lineitem;
    private Symbol ordersKey;
    private TableScanNode orders;

    @BeforeAll
    void setUp()
    {
        plannerContext = getPlanTester().getPlannerContext();
        lineitemKey = new Symbol(BIGINT, "lineitem_key");
        lineitem = scan("lineitem", "partkey", lineitemKey);
        ordersKey = new Symbol(BIGINT, "orders_key");
        orders = scan("orders", "custkey", ordersKey);
    }

    private TableScanNode scan(String table, String column, Symbol symbol)
    {
        TableHandle handle = new TableHandle(getCurrentCatalogHandle(), new TpchTableHandle("tiny", table, 0.01), TestingTransactionHandle.create());
        return new TableScanNode(idAllocator.getNextId(), handle, ImmutableList.of(symbol), ImmutableMap.of(symbol, new TpchColumnHandle(column, BIGINT)), TupleDomain.all(), Optional.empty(), false, Optional.of(false));
    }

    @Test
    void testAggregation()
    {
        assertPlacement(
                singleAggregation(idAllocator.getNextId(), lineitem, ImmutableMap.of(), singleGroupingSet(ImmutableList.of(lineitemKey))),
                aggregation(ImmutableMap.of(), exchange(LOCAL, REPARTITION, ImmutableList.of(), ImmutableSet.of("lineitem_key"), LINEITEM)));

        // All rows are in one group, so each driver aggregates its own rows before they are gathered
        PlanNode global = singleAggregation(
                idAllocator.getNextId(),
                lineitem,
                ImmutableMap.of(new Symbol(BIGINT, "total"), newAggregation("sum", lineitemKey, Optional.empty())),
                globalAggregation());
        assertPlacement(global, aggregation(ImmutableMap.of(), FINAL, exchange(LOCAL, GATHER, aggregation(ImmutableMap.of(), PARTIAL, LINEITEM))));
        // A single driver does not need the partial step
        assertPlacement(session(ImmutableMap.of(TASK_CONCURRENCY, "1")), global, aggregation(ImmutableMap.of(), SINGLE, anyTree(LINEITEM)));
        assertPlacement(session(ImmutableMap.of(PREFER_PARTIAL_AGGREGATION, "false")), global, aggregation(ImmutableMap.of(), SINGLE, anyTree(LINEITEM)));
        // The partial steps run in the task of the final step, so there is nothing for intermediate steps to combine
        assertPlacement(
                session(ImmutableMap.of(ENABLE_INTERMEDIATE_AGGREGATIONS, "true")),
                global,
                aggregation(ImmutableMap.of(), FINAL, exchange(LOCAL, GATHER, aggregation(ImmutableMap.of(), PARTIAL, LINEITEM))));
    }

    @Test
    void testIntermediateAggregation()
    {
        Session session = session(ImmutableMap.of(ENABLE_INTERMEDIATE_AGGREGATIONS, "true"));
        PlanNode partialStep = new AggregationNode(idAllocator.getNextId(), lineitem, ImmutableMap.of(), globalAggregation(), ImmutableList.of(), PARTIAL, Optional.empty());
        PlanMatchPattern expectedPartialStep = aggregation(ImmutableMap.of(), PARTIAL, LINEITEM);
        PlanNode finalStep = new AggregationNode(idAllocator.getNextId(), gatheringExchange(idAllocator.getNextId(), REMOTE, partialStep), ImmutableMap.of(), globalAggregation(), ImmutableList.of(), FINAL, Optional.empty());
        PlanMatchPattern expectedRemoteExchange = exchange(REMOTE, GATHER, aggregation(ImmutableMap.of(), INTERMEDIATE, exchange(LOCAL, GATHER, expectedPartialStep)));
        // The drivers that read the exchange combine the results before the final step gets them
        assertPlacement(
                session,
                finalStep,
                aggregation(
                        ImmutableMap.of(),
                        FINAL,
                        exchange(LOCAL, GATHER, aggregation(ImmutableMap.of(), INTERMEDIATE, exchange(LOCAL, REPARTITION, expectedRemoteExchange)))));
        // A single driver gets them directly
        assertPlacement(
                session(ImmutableMap.of(ENABLE_INTERMEDIATE_AGGREGATIONS, "true", TASK_CONCURRENCY, "1")),
                finalStep,
                aggregation(ImmutableMap.of(), FINAL, exchange(LOCAL, GATHER, expectedRemoteExchange)));
        // As in testAggregation, but the search has already chosen the partial step
        assertPlacement(
                session,
                new AggregationNode(idAllocator.getNextId(), partialStep, ImmutableMap.of(), globalAggregation(), ImmutableList.of(), FINAL, Optional.empty()),
                aggregation(ImmutableMap.of(), FINAL, exchange(LOCAL, GATHER, expectedPartialStep)));
    }

    @Test
    void testPartialAggregation()
    {
        // The rows are only partitioned above the partial step, which leaves few of them
        Symbol key = new Symbol(BIGINT, "key");
        GroupingSetDescriptor groupingSets = singleGroupingSet(ImmutableList.of(key));
        PlanNode union = new UnionNode(
                idAllocator.getNextId(),
                ImmutableList.of(lineitem, orders),
                ImmutableListMultimap.of(key, lineitemKey, key, ordersKey),
                ImmutableList.of(key));
        PlanNode partialStep = new AggregationNode(idAllocator.getNextId(), union, ImmutableMap.of(), groupingSets, ImmutableList.of(), PARTIAL, Optional.empty());
        assertPlacement(
                new AggregationNode(idAllocator.getNextId(), partialStep, ImmutableMap.of(), groupingSets, ImmutableList.of(), FINAL, Optional.empty()),
                aggregation(
                        ImmutableMap.of(),
                        FINAL,
                        exchange(LOCAL, REPARTITION, ImmutableList.of(), ImmutableSet.of("key"),
                                aggregation(
                                        ImmutableMap.of(),
                                        PARTIAL,
                                        exchange(LOCAL, REPARTITION, ImmutableList.of(), ImmutableSet.of(), LINEITEM, ORDERS)
                                                .withAlias("key", (node, _, _, _) -> Optional.of(node.getOutputSymbols().getFirst()))))));
    }

    @Test
    void testStepsWithoutExchange()
    {
        // With a single driver, the steps can run as one. Both functions read the same state.
        Symbol value = new Symbol(BIGINT, "value");
        Symbol condition = new Symbol(BOOLEAN, "condition");
        Symbol state = new Symbol(RowType.anonymous(ImmutableList.of(BIGINT, DOUBLE, DOUBLE)), "state");
        Symbol variance = new Symbol(DOUBLE, "variance");
        Symbol deviation = new Symbol(DOUBLE, "deviation");
        PlanNode partialStep = new AggregationNode(
                idAllocator.getNextId(),
                new ValuesNode(idAllocator.getNextId(), ImmutableList.of(value, condition)),
                ImmutableMap.of(state, newAggregation("variance", value, Optional.of(condition))),
                globalAggregation(),
                ImmutableList.of(),
                PARTIAL,
                Optional.empty());
        PlanNode finalStep = new AggregationNode(
                idAllocator.getNextId(),
                partialStep,
                ImmutableMap.of(
                        variance, newAggregation("variance", state, Optional.empty()),
                        deviation, newAggregation("stddev", state, Optional.empty())),
                globalAggregation(),
                ImmutableList.of(),
                FINAL,
                Optional.empty());
        assertPlacement(
                session(ImmutableMap.of(TASK_CONCURRENCY, "1")),
                finalStep,
                aggregation(
                        ImmutableMap.of(),
                        aggregation -> aggregation.getStep() == SINGLE
                                && aggregation.getAggregations().equals(ImmutableMap.of(
                                variance, newAggregation("variance", value, Optional.of(condition)),
                                deviation, newAggregation("stddev", value, Optional.of(condition)))),
                        values("value", "condition")));
    }

    private Aggregation newAggregation(String function, Symbol argument, Optional<Symbol> filter)
    {
        return new Aggregation(
                plannerContext.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(getPlanTester().getDefaultSession()), function, ImmutableList.of(BIGINT)),
                ImmutableList.of(argument.toSymbolReference()),
                false,
                filter,
                Optional.empty(),
                Optional.empty());
    }

    @Test
    void testAggregationWithDefaultRow()
    {
        // Each partial step returns a row for the empty grouping set, even if there is no input
        Symbol key = new Symbol(BIGINT, "key");
        GroupingSetDescriptor groupingSets = groupingSets(ImmutableList.of(key), 2, ImmutableSet.of(0));
        PlanNode empty = new ValuesNode(idAllocator.getNextId(), ImmutableList.of(key));
        PlanNode partialStep = new AggregationNode(idAllocator.getNextId(), empty, ImmutableMap.of(), groupingSets, ImmutableList.of(), PARTIAL, Optional.empty());
        assertPlacement(
                new AggregationNode(idAllocator.getNextId(), partialStep, ImmutableMap.of(), groupingSets, ImmutableList.of(), FINAL, Optional.empty()),
                aggregation(
                        ImmutableMap.of(),
                        FINAL,
                        exchange(LOCAL, REPARTITION, ImmutableList.of(), ImmutableSet.of("key"),
                                aggregation(
                                        ImmutableMap.of(),
                                        PARTIAL,
                                        exchange(LOCAL, REPARTITION, values("key"))))));
        assertPlacement(
                singleAggregation(idAllocator.getNextId(), empty, ImmutableMap.of(), groupingSets),
                aggregation(
                        ImmutableMap.of(),
                        FINAL,
                        exchange(LOCAL,
                                REPARTITION,
                                ImmutableList.of(),
                                ImmutableSet.of("key"),
                                aggregation(ImmutableMap.of(), PARTIAL, values("key")))));
    }

    @Test
    void testWindow()
    {
        OrderingScheme ordering = new OrderingScheme(ImmutableList.of(lineitemKey), ImmutableMap.of(lineitemKey, ASC_NULLS_LAST));
        PlanNode partitioned = newWindow(ImmutableList.of(lineitemKey), Optional.empty());
        PlanMatchPattern expectedPartitioned = window(
                _ -> {},
                exchange(LOCAL, REPARTITION, ImmutableList.of(), ImmutableSet.of("lineitem_key"), LINEITEM));
        assertPlacement(partitioned, expectedPartitioned);
        assertPlacement(
                newWindow(ImmutableList.of(), Optional.of(ordering)),
                window(_ -> {}, exchange(LOCAL, GATHER, LINEITEM)));

        // The rows of a group are still in the same stream
        assertPlacement(
                singleAggregation(idAllocator.getNextId(), partitioned, ImmutableMap.of(), singleGroupingSet(ImmutableList.of(lineitemKey))),
                aggregation(ImmutableMap.of(), expectedPartitioned));

        // So both steps can run as one, which reads the groups one after the other
        GroupingSetDescriptor groupingSets = singleGroupingSet(ImmutableList.of(lineitemKey));
        PlanNode partialStep = new AggregationNode(idAllocator.getNextId(), partitioned, ImmutableMap.of(), groupingSets, ImmutableList.of(), PARTIAL, Optional.empty());
        assertPlacement(
                new AggregationNode(idAllocator.getNextId(), partialStep, ImmutableMap.of(), groupingSets, ImmutableList.of(), FINAL, Optional.empty()),
                aggregation(
                        ImmutableMap.of(),
                        aggregation -> aggregation.getStep() == SINGLE && aggregation.isStreamable(),
                        expectedPartitioned));
    }

    private WindowNode newWindow(List<Symbol> partitionBy, Optional<OrderingScheme> orderBy)
    {
        return new WindowNode(idAllocator.getNextId(), lineitem, new DataOrganizationSpecification(partitionBy, orderBy), ImmutableMap.of(), ImmutableSet.of(), 0);
    }

    @Test
    void testJoin()
    {
        PlanNode plan = newJoin(INNER, lineitem);
        assertPlacement(
                plan,
                join(INNER, join -> join
                        .equiCriteria("lineitem_key", "orders_key")
                        .left(LINEITEM)
                        .right(exchange(LOCAL, REPARTITION, ImmutableList.of(), ImmutableSet.of("orders_key"), ORDERS))));

        // One driver is enough for a small build side
        assertPlacement(
                session(ImmutableMap.of(JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT, "1000000")),
                plan,
                join(INNER, join -> join
                        .equiCriteria("lineitem_key", "orders_key")
                        .left(LINEITEM)
                        .right(exchange(LOCAL, GATHER, ORDERS))));
    }

    @Test
    void testSpilledJoin()
    {
        // The unique id still tells the key of a row, but rows with the same key no longer follow each other
        Symbol id = new Symbol(BIGINT, "id");
        PlanNode singleStream = new ValuesNode(idAllocator.getNextId(), ImmutableList.of(lineitemKey));
        PlanNode markDistinct = new MarkDistinctNode(
                idAllocator.getNextId(),
                newJoin(LEFT, new AssignUniqueId(idAllocator.getNextId(), singleStream, id)),
                new Symbol(BOOLEAN, "marker"),
                ImmutableList.of(id, lineitemKey));
        assertPlacement(
                session(ImmutableMap.of(SPILL_ENABLED, "true", TASK_CONCURRENCY, "1")),
                singleAggregation(idAllocator.getNextId(), markDistinct, ImmutableMap.of(), singleGroupingSet(ImmutableList.of(lineitemKey))),
                aggregation(
                        ImmutableMap.of(),
                        aggregation -> aggregation.getPreGroupedSymbols().isEmpty(),
                        markDistinct("marker", ImmutableList.of("id"),
                                join(LEFT, join -> join
                                        .equiCriteria("lineitem_key", "orders_key")
                                        .left(assignUniqueId("id", values("lineitem_key")))
                                        .right(exchange(LOCAL, GATHER, ORDERS))))));
    }

    private JoinNode newJoin(JoinType type, PlanNode probe)
    {
        return new JoinNode(
                idAllocator.getNextId(),
                type,
                probe,
                orders,
                ImmutableList.of(new EquiJoinClause(lineitemKey, ordersKey)),
                probe.getOutputSymbols(),
                orders.getOutputSymbols(),
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
    }

    @Test
    void testWriter()
    {
        PlanNode plan = new TableWriterNode(
                idAllocator.getNextId(),
                lineitem,
                new TestingWriterTarget(),
                new Symbol(BIGINT, "rows"),
                new Symbol(VARBINARY, "fragment"),
                ImmutableList.of(lineitemKey),
                ImmutableList.of("key"),
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
        assertPlacement(
                session(ImmutableMap.of(TASK_SCALE_WRITERS_ENABLED, "false", TASK_MIN_WRITER_COUNT, "1")),
                plan,
                tableWriter(ImmutableList.of("lineitem_key"), ImmutableList.of("key"), exchange(LOCAL, GATHER, LINEITEM)));
        assertPlacement(
                session(ImmutableMap.of(TASK_SCALE_WRITERS_ENABLED, "false", TASK_MIN_WRITER_COUNT, "4")),
                plan,
                tableWriter(ImmutableList.of("lineitem_key"), ImmutableList.of("key"), exchange(LOCAL, REPARTITION, LINEITEM)));
    }

    private Session session(ImmutableMap<String, String> properties)
    {
        Session.SessionBuilder session = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty(TASK_CONCURRENCY, "8")
                .setSystemProperty(JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT, "0");
        properties.forEach(session::setSystemProperty);
        return session.build();
    }

    private void assertPlacement(PlanNode plan, PlanMatchPattern expected)
    {
        assertPlacement(session(ImmutableMap.of()), plan, expected);
    }

    private void assertPlacement(Session session, PlanNode plan, PlanMatchPattern expected)
    {
        getPlanTester().inTransaction(session, transactionSession -> {
            // registers the catalog for the transaction
            plannerContext.getMetadata().getCatalogHandle(transactionSession, transactionSession.getCatalog().orElseThrow());
            PlanNode placed = new LocalExchangePlacement(
                    plannerContext,
                    transactionSession,
                    new SymbolAllocator(ImmutableList.of()),
                    idAllocator,
                    new CachingStatsProvider(
                            getPlanTester().getStatsCalculator(),
                            transactionSession,
                            new CachingTableStatsProvider(plannerContext.getMetadata(), transactionSession, () -> false)),
                    new GroupIdInputPartitioning(getPlanTester().getTaskCountEstimator(), new TaskManagerConfig().getMaxPartialAggregationMemoryUsage()),
                    ImmutableSet.of())
                    .place(plan);
            new ValidateAggregationsWithDefaultValues(true).validate(placed, transactionSession, plannerContext, WarningCollector.NOOP);
            PlanAssert.assertPlan(
                    transactionSession,
                    plannerContext.getMetadata(),
                    plannerContext.getFunctionManager(),
                    getPlanTester().getStatsCalculator(),
                    new Plan(placed, StatsAndCosts.empty()),
                    expected);
            return null;
        });
    }
}
