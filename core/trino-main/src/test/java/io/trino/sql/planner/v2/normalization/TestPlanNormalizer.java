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
package io.trino.sql.planner.v2.normalization;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.connector.TestingTableFunctions.RequiredColumnsFunction;
import io.trino.cost.CachingTableStatsProvider;
import io.trino.cost.RuntimeInfoProvider;
import io.trino.cost.ScalarStatsCalculator;
import io.trino.plugin.tpch.TpchConnectorFactory;
import io.trino.plugin.tpch.TpchTableHandle;
import io.trino.spi.connector.AggregationApplicationResult;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableProperties;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.OptimizerConfig.JoinReorderingStrategy;
import io.trino.sql.planner.OptimizerTuning;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.optimizations.PlanOptimizer;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableDeleteNode;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableUpdateNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.sanity.ValidateDependenciesChecker;
import io.trino.testing.PlanTester;
import io.trino.tracing.TracingConnectorMetadata;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.opentelemetry.api.OpenTelemetry.noop;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.DISTINCT_AGGREGATIONS_STRATEGY;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.PUSH_TABLE_WRITE_THROUGH_UNION;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.LogicalPlanner.Stage.CREATED;
import static io.trino.sql.planner.SymbolsExtractor.extractOutputSymbols;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.TopNNode.Step.FINAL;
import static io.trino.sql.planner.plan.TopNNode.Step.PARTIAL;
import static io.trino.sql.planner.rewrite.SymbolDefinitions.areDefinedOnce;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/**
 * Checks the plans that the normalizer hands to the search.
 */
@TestInstance(PER_CLASS)
class TestPlanNormalizer
{
    private PlanTester planTester;
    private PlanNormalizer normalizer;

    @BeforeAll
    void setUp()
    {
        planTester = PlanTester.create(TEST_SESSION, 8);
        planTester.createCatalog("tpch", new TpchConnectorFactory(1), ImmutableMap.of());
        planTester.createCatalog(
                "mock",
                MockConnectorFactory.builder()
                        .withGetColumns(_ -> ImmutableList.of(new ColumnMetadata("key", BIGINT), new ColumnMetadata("value", BIGINT)))
                        .withGetTableProperties((_, table) -> ((MockConnectorTableHandle) table).getTableName().getTableName().equals("two_partitions") ?
                                new ConnectorTableProperties(
                                        TupleDomain.withColumnDomains(ImmutableMap.of(new MockConnectorColumnHandle("key", BIGINT), Domain.multipleValues(BIGINT, ImmutableList.of(1L, 2L)))),
                                        Optional.empty(),
                                        Optional.empty(),
                                        ImmutableList.of()) :
                                new ConnectorTableProperties())
                        .withApplyFilter((_, table, constraint) -> applyFilter((MockConnectorTableHandle) table, constraint.getSummary()))
                        .withApplyAggregation((_, table, aggregates, _, _) -> Optional.of(new AggregationApplicationResult<>(
                                table,
                                aggregates.stream()
                                        .map(aggregate -> new Variable("aggregated", aggregate.getOutputType()))
                                        .collect(toImmutableList()),
                                aggregates.stream()
                                        .map(aggregate -> new Assignment("aggregated", new MockConnectorColumnHandle("aggregated", aggregate.getOutputType()), aggregate.getOutputType()))
                                        .collect(toImmutableList()),
                                ImmutableMap.of(),
                                false)))
                        .withTableFunctions(ImmutableSet.of(new RequiredColumnsFunction()))
                        .withMetadataWrapper(TestPlanNormalizer::withWritePushdown)
                        .build(),
                ImmutableMap.of());
        normalizer = new PlanNormalizer(
                planTester.getPlannerContext(),
                planTester.getStatsCalculator(),
                new ScalarStatsCalculator(planTester.getPlannerContext()),
                planTester.getTaskCountEstimator(),
                planTester.getNodePartitioningManager(),
                planTester.getSplitManager(),
                planTester.getPageSourceManager(),
                _ -> false,
                _ -> false,
                OptimizerTuning.DEFAULT.topNMinDeferredSizePerRow());
    }

    /**
     * Enforces all filters of one table, and only those of the key of the other one if there are any
     */
    private static Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(MockConnectorTableHandle table, TupleDomain<ColumnHandle> filter)
    {
        TupleDomain<ColumnHandle> enforced = filter;
        switch (table.getTableName().getTableName()) {
            case "filterable" -> {}
            case "filterable_by_key" -> {
                TupleDomain<ColumnHandle> keyFilter = filter.filter((column, _) -> column.equals(new MockConnectorColumnHandle("key", BIGINT)));
                if (!keyFilter.isAll()) {
                    enforced = keyFilter;
                }
            }
            default -> {
                return Optional.empty();
            }
        }
        if (enforced.equals(table.getConstraint())) {
            return Optional.empty();
        }
        Set<ColumnHandle> enforcedColumns = enforced.getDomains().orElseThrow().keySet();
        return Optional.of(new ConstraintApplicationResult<>(
                new MockConnectorTableHandle(table.getTableName(), enforced, Optional.empty()),
                filter.filter((column, _) -> !enforcedColumns.contains(column)),
                Constant.TRUE,
                false));
    }

    private static ConnectorMetadata withWritePushdown(ConnectorMetadata delegate)
    {
        return new TracingConnectorMetadata(noop().getTracer("test"), "mock", delegate)
        {
            @Override
            public Optional<ConnectorTableHandle> applyDelete(ConnectorSession session, ConnectorTableHandle handle)
            {
                return Optional.of(handle);
            }

            @Override
            public Optional<ConnectorTableHandle> applyUpdate(ConnectorSession session, ConnectorTableHandle handle, Map<ColumnHandle, Constant> assignments)
            {
                return Optional.of(handle);
            }
        };
    }

    @AfterAll
    void tearDown()
    {
        planTester.close();
        planTester = null;
        normalizer = null;
    }

    @Test
    void testPredicateOfTableFiltersJoinedTable()
    {
        PlanNode plan = normalize("SELECT * FROM mock.schema.two_partitions a JOIN mock.schema.t b ON a.key = b.key");
        FilterNode filter = find(plan, FilterNode.class);
        assertThat(((TableScanNode) filter.getSource()).getTable().connectorHandle().toString()).contains("schema.t");

        // The connector knows nothing about this column
        plan = normalize("SELECT * FROM mock.schema.two_partitions a JOIN mock.schema.t b ON a.value = b.value");
        assertThat(searchFrom(plan).whereIsInstanceOfAny(FilterNode.class).matches()).isFalse();
    }

    @Test
    void testDisjunctionOfSeveralTables()
    {
        // Both columns of customer are filtered together, not only each by itself
        String condition =
                """
                ((nation.regionkey = 1 AND customer.mktsegment = 'BUILDING' AND customer.acctbal < 100)
                OR (nation.regionkey = 2 AND customer.mktsegment = 'MACHINERY' AND customer.acctbal > 200))
                """;
        String customerFilter = "mktsegment = 'BUILDING' AND acctbal < 100 OR mktsegment = 'MACHINERY' AND acctbal > 200";
        String nationFilter = "regionkey IN (1, 2)";
        assertTableFilters("SELECT * FROM nation, customer WHERE nation.nationkey = customer.nationkey AND " + condition, nationFilter, customerFilter);

        // An outer join keeps the nations without a match
        assertTableFilters("SELECT * FROM nation LEFT JOIN customer ON nation.nationkey = customer.nationkey AND " + condition, "true", customerFilter);
        assertTableFilters("SELECT * FROM customer RIGHT JOIN nation ON nation.nationkey = customer.nationkey AND " + condition, "true", customerFilter);
        assertTableFilters("SELECT * FROM nation FULL JOIN customer ON nation.nationkey = customer.nationkey AND " + condition, "true", "true");

        // The last term accepts every customer
        assertTableFilters("SELECT * FROM nation, customer WHERE nation.nationkey = customer.nationkey AND (" + condition + " OR nation.regionkey = 3)", "regionkey IN (1, 2, 3)", "true");
    }

    private void assertTableFilters(@Language("SQL") String sql, String nationFilter, String customerFilter)
    {
        PlanNode plan = normalize(sql);
        // The join still checks which nation goes with which customer
        assertThat(find(plan, JoinNode.class).getFilter()).isPresent();
        assertThat(tableFilter(plan, "nation")).isEqualTo(tableFilter(normalize("SELECT * FROM nation WHERE " + nationFilter), "nation"));
        assertThat(tableFilter(plan, "customer")).isEqualTo(tableFilter(normalize("SELECT * FROM customer WHERE " + customerFilter), "customer"));
    }

    /**
     * Returns the conjuncts of the filter on a table
     */
    private static Set<Expression> tableFilter(PlanNode plan, String table)
    {
        return searchFrom(plan)
                .where(node -> node instanceof FilterNode filter && filter.getSource() instanceof TableScanNode scan && ((TpchTableHandle) scan.getTable().connectorHandle()).tableName().equals(table))
                .findFirst()
                .map(filter -> ImmutableSet.copyOf(extractConjuncts(((FilterNode) filter).getPredicate())))
                .orElse(ImmutableSet.of());
    }

    @Test
    void testNullSafeEquality()
    {
        for (String condition : ImmutableList.of(
                "a.value IS NOT DISTINCT FROM b.value",
                "a.value = b.value OR (a.value IS NULL AND b.value IS NULL)",
                "(b.value IS NULL AND a.value IS NULL) OR b.value = a.value")) {
            for (String join : ImmutableList.of("JOIN", "LEFT JOIN", "FULL JOIN")) {
                // The value, or a replacement for a null, and whether it was a null
                JoinNode node = find(normalize("SELECT * FROM mock.schema.t a %s mock.schema.t b ON a.key = b.key AND (%s)".formatted(join, condition)), JoinNode.class);
                assertThat(node.getCriteria()).extracting(criterion -> criterion.getLeft().type()).containsExactlyInAnyOrder(BIGINT, BIGINT, BOOLEAN);
                assertThat(node.getFilter()).isEmpty();
            }
        }

        // For a null and a value, the first condition is false and the second one is null
        assertThat(find(normalize("SELECT * FROM mock.schema.t a JOIN mock.schema.t b ON a.key = b.key AND (a.value = b.value OR (a.value IS NULL AND b.value IS NULL)) IS NULL"), JoinNode.class).getCriteria()).hasSize(1);
        // Not a number is only equal to itself for the first condition, and has no replacement for a null
        assertThat(find(normalize("SELECT * FROM customer a JOIN customer b ON a.custkey = b.custkey AND a.acctbal IS NOT DISTINCT FROM b.acctbal"), JoinNode.class).getCriteria()).hasSize(1);
        assertThat(find(normalize("SELECT * FROM customer a JOIN customer b ON a.custkey = b.custkey AND (a.acctbal = b.acctbal OR (a.acctbal IS NULL AND b.acctbal IS NULL))"), JoinNode.class).getCriteria()).hasSize(1);
    }

    @Test
    void testUnnest()
    {
        // Only the predicate on the replicated column moves below the unnest, and the ordinality is not read
        PlanNode plan = normalize("SELECT x FROM nation CROSS JOIN UNNEST(sequence(0, regionkey)) WITH ORDINALITY t(x, o) WHERE x > 1 AND nationkey > 2");
        UnnestNode unnest = find(plan, UnnestNode.class);
        assertThat(unnest.getReplicateSymbols()).isEmpty();
        assertThat(unnest.getOrdinalitySymbol()).isEmpty();
        assertThat(searchFrom(unnest).whereIsInstanceOfAny(FilterNode.class).findAll()).hasSize(1);
        assertThat(searchFrom(plan).whereIsInstanceOfAny(FilterNode.class).findAll()).hasSize(2);
    }

    @Test
    void testTableFunctionKeepsRequiredColumns()
    {
        PlanNode plan = normalize("SELECT 1 FROM TABLE(mock.system.required_columns_function(input => TABLE(SELECT nationkey, regionkey, name FROM nation)))");
        TableFunctionProcessorNode function = find(plan, TableFunctionProcessorNode.class);
        assertThat(function.getSource()).hasValueSatisfying(source ->
                assertThat(source.getOutputSymbols()).hasSameElementsAs(function.getRequiredSymbols().getFirst()));
        assertThat(function.getRequiredSymbols().getFirst()).hasSize(2);
    }

    @Test
    void testWindows()
    {
        // Two windows with the same specification are computed together
        PlanNode plan = normalize(
                """
                SELECT sum(totalprice) OVER (PARTITION BY custkey ORDER BY orderdate), max(shippriority) OVER (PARTITION BY custkey ORDER BY orderdate), rank() OVER (ORDER BY orderkey)
                FROM orders
                """);
        assertThat(searchFrom(plan).whereIsInstanceOfAny(WindowNode.class).findAll())
                .extracting(window -> ((WindowNode) window).getWindowFunctions().size())
                .containsExactlyInAnyOrder(1, 2);

        plan = normalize("SELECT * FROM (SELECT orderkey, row_number() OVER (PARTITION BY custkey ORDER BY orderdate) n FROM orders) WHERE n <= 3");
        assertThat(find(plan, TopNRankingNode.class).getMaxRankingPerPartition()).isEqualTo(3);

        // Only one of the windows needs the rows of the other dates, whichever of them is written first
        for (String functions : ImmutableList.of(
                "avg(totalprice) OVER (PARTITION BY custkey, orderdate) a, rank() OVER (PARTITION BY custkey ORDER BY orderkey) r",
                "rank() OVER (PARTITION BY custkey ORDER BY orderkey) r, avg(totalprice) OVER (PARTITION BY custkey, orderdate) a")) {
            plan = normalize("SELECT * FROM (SELECT orderdate, " + functions + " FROM orders) WHERE orderdate = DATE '1995-01-01'");
            FilterNode filter = find(plan, FilterNode.class);
            assertThat(find(filter, WindowNode.class).getPartitionBy()).hasSize(1);
        }
    }

    @Test
    void testLimit()
    {
        // The unused columns of the limited rows do not keep the limit away from the node that can use it
        PlanNode plan = normalize("SELECT row_number() OVER (ORDER BY orderkey) FROM lineitem LIMIT 10");
        assertThat(find(plan, TopNRankingNode.class).getMaxRankingPerPartition()).isEqualTo(10);

        plan = normalize("SELECT name FROM nation ORDER BY regionkey OFFSET 2 LIMIT 5");
        assertThat(searchFrom(plan).whereIsInstanceOfAny(TopNNode.class).findAll())
                .isNotEmpty()
                .allMatch(topN -> ((TopNNode) topN).getCount() == 7);

        // A limit with ties keeps the first rows of its own order, so it can only pass an offset that skips the first rows of this order
        plan = normalize("SELECT orderkey FROM orders ORDER BY orderkey OFFSET 2 FETCH FIRST 5 ROWS WITH TIES");
        assertThat(find(plan, TopNRankingNode.class).getMaxRankingPerPartition()).isEqualTo(7);
        plan = normalize("SELECT * FROM (SELECT orderkey, custkey FROM orders ORDER BY custkey OFFSET 2) ORDER BY orderkey FETCH FIRST 5 ROWS WITH TIES");
        assertThat(find(plan, TopNRankingNode.class).getMaxRankingPerPartition()).isEqualTo(5);

        plan = normalize("SELECT nationkey FROM nation UNION ALL (SELECT regionkey FROM region UNION ALL SELECT custkey FROM customer) LIMIT 10");
        assertThat(find(plan, UnionNode.class).getSources()).hasSize(3);

        // A limit above the first rows of a table must not return other rows of the table
        for (String query : ImmutableList.of(
                "SELECT * FROM (SELECT orderkey FROM orders ORDER BY orderkey LIMIT 5) LEFT JOIN customer ON orderkey = custkey LIMIT 3",
                "SELECT * FROM (SELECT orderkey FROM orders ORDER BY orderkey FETCH FIRST 5 ROWS WITH TIES) LIMIT 3",
                "SELECT * FROM (SELECT orderkey FROM orders ORDER BY orderkey FETCH FIRST ROW WITH TIES) LIMIT 3")) {
            assertThat(searchFrom(normalize(query)).whereIsInstanceOfAny(TopNNode.class).findAll())
                    .extracting(topN -> ((TopNNode) topN).getStep())
                    .containsExactly(FINAL, PARTIAL);
        }

        // Each driver returns this many rows for the partial limit that the join leaves behind when it is removed
        plan = normalize("SELECT x FROM orders LEFT JOIN (VALUES 1) t(x) ON true LIMIT 3");
        assertThat(find(plan, LimitNode.class).isPartial()).isFalse();

        // The partial limit moves on to the rows of the table, where the next pass over the join must find it
        plan = normalize("SELECT * FROM (SELECT orderkey, custkey IN (SELECT nationkey FROM nation) FROM orders) LEFT JOIN customer ON orderkey = custkey LIMIT 3");
        assertThat(searchFrom(plan).whereIsInstanceOfAny(LimitNode.class).findAll())
                .extracting(limit -> ((LimitNode) limit).isPartial())
                .containsExactly(false, true);

        // The partial limit is not needed to sort a few rows, and the next pass must not add it again
        plan = normalize("SELECT * FROM (SELECT x FROM (VALUES 1, 2, 3) t(x) ORDER BY x LIMIT 10) LEFT JOIN customer ON x = custkey LIMIT 5");
        assertThat(searchFrom(plan).whereIsInstanceOfAny(LimitNode.class).findAll()).hasSize(1);

        // There are not enough rows to drop any of them, but they still need their order
        for (String source : ImmutableList.of(
                "(SELECT nationkey FROM nation LIMIT 3)",
                "(SELECT nationkey FROM nation ORDER BY nationkey DESC LIMIT 3)")) {
            plan = normalize("SELECT * FROM " + source + " ORDER BY nationkey FETCH FIRST 5 ROWS WITH TIES");
            SortNode sort = find(plan, SortNode.class);
            assertThat(sort.getOrderingScheme().ordering(getOnlyElement(sort.getOrderingScheme().orderBy()))).isEqualTo(ASC_NULLS_LAST);
        }
    }

    @Test
    void testPredicateThatFailsAboveSample()
    {
        // The table has a predicate for the joined table, so the predicates are placed again once the sample is a filter
        PlanNode plan = normalize(
                """
                SELECT *
                FROM (SELECT a.value FROM mock.schema.two_partitions a LEFT JOIN mock.schema.t b ON a.key = b.key) TABLESAMPLE BERNOULLI (50)
                WHERE 10 / value > 1 AND value < 100
                """);
        FilterNode sample = (FilterNode) searchFrom(plan)
                .where(node -> node instanceof FilterNode filter && !isDeterministic(filter.getPredicate()))
                .findOnlyElement();
        assertThat(extractConjuncts(sample.getPredicate())).hasSize(1);
        assertThat(filterOfColumn(plan, "value")).hasSize(1);
    }

    @Test
    void testAggregationOfFilteredTable()
    {
        // The connector has the filter, so the column that only the filter used does not keep the aggregation from the table
        PlanNode plan = normalize("SELECT max(key) FROM mock.schema.filterable WHERE value = 5");
        assertThat(searchFrom(plan).whereIsInstanceOfAny(AggregationNode.class).matches()).isFalse();
        assertThat(((MockConnectorTableHandle) find(plan, TableScanNode.class).getTable().connectorHandle()).getConstraint().isAll()).isFalse();
    }

    @Test
    void testGroupingSets()
    {
        // The filter keeps the predicate on a column that is null in the total
        PlanNode plan = normalize("SELECT * FROM (SELECT custkey, orderstatus, count(*) FROM orders GROUP BY custkey, ROLLUP (orderstatus)) WHERE custkey > 5 AND orderstatus > 'A'");
        GroupIdNode groupId = find(plan, GroupIdNode.class);
        assertThat(searchFrom(groupId).whereIsInstanceOfAny(FilterNode.class).findAll()).hasSize(1);
        assertThat(searchFrom(plan).whereIsInstanceOfAny(FilterNode.class).findAll()).hasSize(2);
    }

    @Test
    void testDistinctArgumentEqualToOtherArgument()
    {
        // The equality of the join makes both columns the same symbol, but the grouping sets have to tell them apart
        Session session = Session.builder(planTester.getDefaultSession())
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "PRE_AGGREGATE")
                .build();
        PlanNode plan = normalize(
                session,
                """
                SELECT sum(supplier.suppkey), min(nation.nationkey), count(DISTINCT supplier.nationkey)
                FROM supplier RIGHT JOIN nation ON supplier.nationkey = nation.nationkey
                WHERE supplier.nationkey > 5
                """);
        GroupIdNode groupId = find(plan, GroupIdNode.class);
        assertThat(groupId.getGroupingSets()).hasSize(2);
        assertThat(groupId.getGroupingSets().getFirst()).doesNotContainAnyElementsOf(groupId.getGroupingSets().getLast());
    }

    @Test
    void testDistinctRowsAggregatedFirst()
    {
        // The other aggregations are computed per distinct row, so the rows need neither a marker nor copies
        @Language("SQL") String query = "SELECT orderstatus, sum(totalprice), count(*), avg(shippriority), count(DISTINCT custkey) FROM orders GROUP BY orderstatus";
        PlanNode plan = normalize(query);
        assertThat(searchFrom(plan).whereIsInstanceOfAny(MarkDistinctNode.class, GroupIdNode.class).matches()).isFalse();
        assertThat(searchFrom(plan).whereIsInstanceOfAny(AggregationNode.class).findAll())
                .extracting(node -> ((AggregationNode) node).getGroupingKeys().size())
                .containsExactly(1, 2);

        // A chosen strategy is kept
        Session session = Session.builder(planTester.getDefaultSession())
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "MARK_DISTINCT")
                .build();
        assertThat(searchFrom(normalize(session, query)).whereIsInstanceOfAny(MarkDistinctNode.class).matches()).isTrue();
    }

    @Test
    void testDelete()
    {
        assertThat(find(normalize("DELETE FROM mock.schema.t"), TableDeleteNode.class)).isNotNull();

        // Nothing is left of a delete without rows, but the statement still returns a row count
        PlanNode plan = normalize("DELETE FROM mock.schema.t WHERE key = 1 AND key = 2");
        assertThat(searchFrom(plan).whereIsInstanceOfAny(TableScanNode.class, TableDeleteNode.class).matches()).isFalse();
        assertThat(find(plan, ValuesNode.class).getRowCount()).isEqualTo(1);
    }

    @Test
    void testUpdate()
    {
        assertThat(find(normalize("UPDATE mock.schema.t SET value = 5"), TableUpdateNode.class)).isNotNull();

        for (String assignments : ImmutableList.of("value = key + 1", "key = 1, value = key")) {
            PlanNode plan = normalize("UPDATE mock.schema.t SET " + assignments);
            assertThat(searchFrom(plan).whereIsInstanceOfAny(TableUpdateNode.class).matches()).isFalse();
        }
    }

    @Test
    void testInsert()
    {
        // The connector has to commit the insert even if there is nothing to write
        PlanNode empty = normalize("INSERT INTO mock.schema.t SELECT nationkey, regionkey FROM nation WHERE false");
        assertThat(find(empty, TableWriterNode.class).getSource()).isInstanceOfSatisfying(ValuesNode.class, values -> assertThat(values.getRowCount()).isEqualTo(0));

        @Language("SQL") String union = "INSERT INTO mock.schema.t SELECT nationkey, regionkey FROM nation UNION ALL SELECT regionkey, 1 FROM region";
        assertThat(find(normalize(union), UnionNode.class).getSources()).allMatch(TableWriterNode.class::isInstance);
        Session session = Session.builder(planTester.getDefaultSession())
                .setSystemProperty(PUSH_TABLE_WRITE_THROUGH_UNION, "false")
                .build();
        assertThat(find(normalize(session, union), TableWriterNode.class).getSource()).isInstanceOf(UnionNode.class);
    }

    @Test
    void testOuterJoinWithoutNulls()
    {
        PlanNode plan = normalize("SELECT * FROM orders LEFT JOIN customer ON orders.custkey = customer.custkey WHERE customer.custkey > 5");
        assertThat(find(plan, JoinNode.class).getType()).isEqualTo(INNER);
        assertThat(searchFrom(plan).whereIsInstanceOfAny(FilterNode.class).findAll()).hasSize(2)
                .allMatch(filter -> filter.getSources().getFirst() instanceof TableScanNode);
    }

    @Test
    void testBoundsFromComparedColumn()
    {
        Domain knownBounds = Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 5L)), false);
        Domain inferredBounds = Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 5L)), false);
        ColumnHandle key = new MockConnectorColumnHandle("key", BIGINT);
        ColumnHandle value = new MockConnectorColumnHandle("value", BIGINT);

        TableScanNode scan = find(normalize("SELECT * FROM mock.schema.filterable WHERE key < value AND value <= 5"), TableScanNode.class);
        assertThat(scan.getEnforcedConstraint()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(key, inferredBounds, value, knownBounds)));
        // The filter that stays in the plan has the selectivity of the bounds already
        assertThat(scan.getStatistics()).isPresent();

        // The table would no longer enforce the filter that it has enforced, which is not in the plan anymore
        scan = find(normalize("SELECT * FROM mock.schema.filterable_by_key WHERE key < value AND value <= 5"), TableScanNode.class);
        assertThat(scan.getEnforcedConstraint()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(value, knownBounds)));
        assertThat(((MockConnectorTableHandle) scan.getTable().connectorHandle()).getConstraint()).isEqualTo(scan.getEnforcedConstraint());
    }

    @Test
    void testBoundsFromJoinedTable()
    {
        // Only orders has a filter with a constant, and lines are shipped before one of its dates
        for (String query : List.of(
                "SELECT * FROM orders JOIN lineitem ON orders.orderkey = lineitem.orderkey AND shipdate < orderdate WHERE orderdate <= DATE '1995-01-01'",
                "SELECT * FROM orders LEFT JOIN lineitem ON orders.orderkey = lineitem.orderkey AND shipdate < orderdate WHERE orderdate <= DATE '1995-01-01'",
                "SELECT * FROM lineitem RIGHT JOIN orders ON orders.orderkey = lineitem.orderkey AND shipdate < orderdate AND orderdate <= DATE '1995-01-01'",
                "SELECT * FROM orders WHERE orderdate <= DATE '1995-01-01' AND EXISTS (SELECT * FROM lineitem WHERE orders.orderkey = lineitem.orderkey AND shipdate < orderdate)",
                "SELECT * FROM orders WHERE orderdate <= DATE '1995-01-01' AND NOT EXISTS (SELECT * FROM lineitem WHERE orders.orderkey = lineitem.orderkey AND shipdate < orderdate)")) {
            assertThat(filterOfColumn(normalize(query), "shipdate"))
                    .as(query)
                    .containsExactly(comparison(LESS_THAN, new Reference(DATE, "shipdate"), new io.trino.sql.ir.Constant(DATE, LocalDate.of(1995, 1, 1).toEpochDay())));
        }
        // The rows without a match are in the output
        for (String query : List.of(
                "SELECT * FROM lineitem LEFT JOIN orders ON orders.orderkey = lineitem.orderkey AND shipdate < orderdate AND orderdate <= DATE '1995-01-01'",
                "SELECT * FROM lineitem FULL JOIN (SELECT * FROM orders WHERE orderdate <= DATE '1995-01-01') orders ON orders.orderkey = lineitem.orderkey AND shipdate < orderdate",
                "SELECT * FROM lineitem WHERE NOT EXISTS (SELECT * FROM orders WHERE orders.orderkey = lineitem.orderkey AND shipdate < orderdate AND orderdate <= DATE '1995-01-01')")) {
            assertThat(filterOfColumn(normalize(query), "shipdate"))
                    .as(query)
                    .isEmpty();
        }
    }

    @Test
    void testJoinWithSingleRow()
    {
        PlanNode plan = normalize("SELECT * FROM nation LEFT JOIN (VALUES BIGINT '1') t(key) ON true");
        assertThat(searchFrom(plan).whereIsInstanceOfAny(JoinNode.class).matches()).isFalse();

        // The row does not match every nation
        plan = normalize("SELECT * FROM nation LEFT JOIN (VALUES BIGINT '1') t(key) ON nationkey = key");
        assertThat(find(plan, JoinNode.class).getCriteria()).hasSize(1);
    }

    @Test
    void testCrossJoins()
    {
        // Nation and orders only have a condition in common with customer, and the last condition is not an equality of two columns
        @Language("SQL") String query = "SELECT * FROM nation, orders, customer WHERE nation.nationkey = customer.nationkey AND customer.custkey = orders.custkey AND nation.regionkey + orders.shippriority = customer.custkey";
        for (JoinReorderingStrategy strategy : JoinReorderingStrategy.values()) {
            Session session = Session.builder(planTester.getDefaultSession())
                    .setSystemProperty(JOIN_REORDERING_STRATEGY, strategy.name())
                    .build();
            assertThat(searchFrom(normalize(session, query)).whereIsInstanceOfAny(JoinNode.class).findAll())
                    .hasSize(2)
                    .anyMatch(join -> ((JoinNode) join).getCriteria().size() + ((JoinNode) join).getFilter().stream().count() > 1)
                    .satisfies(joins -> assertThat(joins.stream().anyMatch(join -> ((JoinNode) join).isCrossJoin())).isEqualTo(strategy == JoinReorderingStrategy.NONE));
        }
    }

    @Test
    void testRandomFilterBelowEliminatedCrossJoin()
    {
        // The filter decides once for each row of its input, no matter how many rows the other tables have for it
        ImmutableMap.of(
                "(SELECT * FROM nation WHERE random() < 0.5)", 1,
                "(SELECT nationkey FROM nation JOIN region ON nation.regionkey = region.regionkey AND random() < 0.5)", 2).forEach((input, tables) -> {
            PlanNode plan = normalize("SELECT * FROM " + input + " nation, orders, customer WHERE nation.nationkey = customer.nationkey AND customer.custkey = orders.custkey");
            assertThat(searchFrom(plan).whereIsInstanceOfAny(JoinNode.class).findAll())
                    .noneMatch(join -> ((JoinNode) join).isCrossJoin());
            PlanNode randomNode = searchFrom(plan)
                    .where(node -> node instanceof FilterNode || (node instanceof JoinNode join && join.getFilter().isPresent()))
                    .findOnlyElement();
            assertThat(searchFrom(randomNode).whereIsInstanceOfAny(TableScanNode.class).findAll()).hasSize(tables);
        });
    }

    @Test
    void testFilteredDistinct()
    {
        // The filter selects the rows before duplicates are removed
        PlanNode plan = normalize("SELECT custkey, count(DISTINCT orderstatus) FILTER (WHERE orderkey > 5) FROM orders GROUP BY custkey");
        assertThat(searchFrom(plan).whereIsInstanceOfAny(AggregationNode.class).findAll())
                .filteredOn(node -> !((AggregationNode) node).getAggregations().isEmpty())
                .allSatisfy(node -> assertThat(((AggregationNode) node).getAggregations().values()).allMatch(aggregation -> aggregation.getMask().isPresent()));
    }

    @Test
    void testFilteredCount()
    {
        PlanNode plan = normalize("SELECT count(1) FILTER (WHERE orderkey > 5) FROM orders");
        assertThat(find(plan, AggregationNode.class).getAggregations().values()).allMatch(aggregation -> aggregation.getMask().isPresent());

        // The filter can exclude the only row
        plan = normalize("SELECT count(*) FILTER (WHERE x > 5) FROM (VALUES 1) t(x)");
        assertThat(find(plan, AggregationNode.class).getAggregations()).hasSize(1);
    }

    @Test
    void testExistsOverAll()
    {
        // EXISTS reads one row. This limit moves below the semi join of ALL, and must not be added again and again.
        PlanNode plan = normalize(
                """
                SELECT name FROM region
                WHERE NOT EXISTS (SELECT 1 FROM (SELECT IF(regionkey <> ALL (SELECT regionkey FROM region), 1, 0) AS x FROM nation) WHERE x IS NULL)
                """);
        // The filter accepts no row
        assertThat(find(plan, ValuesNode.class).getRowCount()).isEqualTo(0);
    }

    @Test
    void testDistinctCountOfGroupingColumn()
    {
        // The step that removes the duplicates groups by the same column twice at first
        PlanNode plan = normalize("SELECT custkey, c, IF(CAST(NULL AS boolean), m, 1) FROM (SELECT custkey, count(DISTINCT custkey) c, max(orderkey) m FROM orders GROUP BY custkey)");
        assertThat(searchFrom(plan).whereIsInstanceOfAny(AggregationNode.class).findAll())
                .extracting(node -> ((AggregationNode) node).getGroupingKeys().size())
                .containsExactly(1, 1);
    }

    @Test
    void testUnsupportedSubquery()
    {
        assertThatThrownBy(() -> normalize("SELECT * FROM nation CROSS JOIN LATERAL (SELECT * FROM (SELECT * FROM region WHERE region.regionkey = nation.regionkey) MATCH_RECOGNIZE (MEASURES A.name AS m PATTERN (A) DEFINE A AS true))"))
                .hasMessageContaining("Given correlated subquery is not supported");
    }

    private static <T extends PlanNode> T find(PlanNode plan, Class<T> type)
    {
        return type.cast(searchFrom(plan).whereIsInstanceOfAny(type).findOnlyElement());
    }

    private static List<Expression> filterOfColumn(PlanNode plan, String column)
    {
        return searchFrom(plan).whereIsInstanceOfAny(FilterNode.class).findAll().stream()
                .filter(filter -> ((FilterNode) filter).getSource() instanceof TableScanNode)
                .flatMap(filter -> extractConjuncts(((FilterNode) filter).getPredicate()).stream())
                .filter(conjunct -> extractUnique(conjunct).stream().anyMatch(symbol -> symbol.name().startsWith(column)))
                .collect(toImmutableList());
    }

    private PlanNode normalize(@Language("SQL") String sql)
    {
        return normalize(planTester.getDefaultSession(), sql);
    }

    private PlanNode normalize(Session session, @Language("SQL") String sql)
    {
        PlanNode plan = planTester.inTransaction(session, transactionSession -> {
            PlanNode initialPlan = planTester.createPlan(transactionSession, sql, ImmutableList.of(), CREATED, NOOP, createPlanOptimizersStatsCollector()).getRoot();
            return normalizer.optimize(initialPlan, new PlanOptimizer.Context(
                    transactionSession,
                    new SymbolAllocator(extractOutputSymbols(initialPlan)),
                    // The nodes of the initial plan have lower ids
                    new PlanNodeIdAllocator(1000),
                    NOOP,
                    createPlanOptimizersStatsCollector(),
                    new CachingTableStatsProvider(planTester.getPlannerContext().getMetadata(), transactionSession, () -> false),
                    RuntimeInfoProvider.noImplementation()));
        });
        ValidateDependenciesChecker.validate(plan);
        assertThat(areDefinedOnce(plan)).isTrue();
        return plan;
    }
}
