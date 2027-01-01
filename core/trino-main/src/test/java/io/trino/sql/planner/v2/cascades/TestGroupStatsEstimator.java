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
package io.trino.sql.planner.v2.cascades;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.cost.RuntimeInfoProvider;
import io.trino.cost.TableStatsProvider;
import io.trino.cost.TaskCountEstimator;
import io.trino.metadata.TableHandle;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.plugin.tpch.TpchColumnHandle;
import io.trino.plugin.tpch.TpchConnectorFactory;
import io.trino.plugin.tpch.TpchTableHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.v2.PlanIngester;
import io.trino.sql.planner.v2.cascades.cost.CascadesCostModel;
import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;
import io.trino.testing.PlanTester;
import io.trino.testing.TestingTransactionHandle;
import io.trino.type.LikePattern;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.IGNORE_STATS_CALCULATOR_FAILURES;
import static io.trino.SystemSessionProperties.getQueryMaxMemoryPerNode;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.iterative.rule.test.PlanBuilder.aggregation;
import static io.trino.sql.planner.plan.AggregationNode.Step.INTERMEDIATE;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.groupingSets;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.LEFT_ANTI;
import static io.trino.sql.planner.plan.JoinType.LEFT_SEMI;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.plan.JoinType.RIGHT_ANTI;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.RANK;
import static io.trino.sql.planner.v2.cascades.property.StatsConfidence.ESTIMATED;
import static io.trino.sql.planner.v2.cascades.property.StatsConfidence.HEURISTIC_DEFAULT;
import static io.trino.sql.planner.v2.cascades.property.StatsConfidence.ROUGHLY_ESTIMATED;
import static io.trino.type.LikeFunctions.LIKE_FUNCTION_NAME;
import static io.trino.type.LikePatternType.LIKE_PATTERN;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
class TestGroupStatsEstimator
{
    private static final Map<String, TableStatistics> TABLES = ImmutableMap.of(
            "sales", table(1_000_000, ImmutableMap.of("customer", 1_000, "day", 50)),
            "customers", table(1_000, ImmutableMap.of("id", 1_000, "name", 900, "city", 20)),
            "items", table(1_000_000, ImmutableMap.of("order", 200_000, "item", 10_000)),
            "empty", table(0, ImmutableMap.of("key", 0)));
    private static final TableStatsProvider TABLE_STATISTICS = table -> TABLES.get(((TpchTableHandle) table.connectorHandle()).tableName());

    private PlanTester planTester;

    @BeforeAll
    void setUp()
    {
        planTester = PlanTester.create(TEST_SESSION);
        planTester.createCatalog("tpch", new TpchConnectorFactory(1), ImmutableMap.of());
    }

    @AfterAll
    void tearDown()
    {
        planTester.close();
        planTester = null;
    }

    @Test
    void testGroupByColumnsOfOneTable()
    {
        // There are not more combinations of name and city than there are customers
        assertThat(rowCount(p -> p.aggregation(aggregation -> aggregation
                .singleGroupingSet(p.symbol("name"), p.symbol("city"))
                .source(salesOfCustomers(p)))))
                .isEqualTo(1_000);
        // The days of the sales are independent of that
        assertThat(rowCount(p -> p.aggregation(aggregation -> aggregation
                .singleGroupingSet(p.symbol("name"), p.symbol("city"), p.symbol("day"))
                .source(salesOfCustomers(p)))))
                .isEqualTo(1_000 * 50);
    }

    @Test
    void testGroupByWithMoreCombinationsThanRows()
    {
        // Only some of the rows are expected to share both keys, and the last step cannot return more than the partial step
        for (List<String> keys : ImmutableList.of(ImmutableList.of("order", "item"), ImmutableList.of("order", "unknown", "item"))) {
            Function<PlanBuilder, PlanNode> grouped = p -> p.aggregation(aggregation -> aggregation
                    .singleGroupingSet(keys.stream().map(p::symbol).toArray(Symbol[]::new))
                    .source(scan(p, "items", "order", "item", "unknown")));
            assertThat(partialStepRowCount(grouped)).isCloseTo(300_000, within(0.1));
            assertThat(rowCount(grouped)).isCloseTo(300_000, within(0.1));
        }
        // Every grouping set has a copy of the rows, and groups of its own
        Function<PlanBuilder, PlanNode> copied = p -> p.aggregation(aggregation -> aggregation
                .groupingSets(groupingSets(ImmutableList.of(p.symbol("order"), p.symbol("item"), p.symbol("set")), 2, ImmutableSet.of()))
                .source(p.groupId(
                        ImmutableList.of(ImmutableList.of(p.symbol("order"), p.symbol("item")), ImmutableList.of(p.symbol("order"))),
                        ImmutableList.of(),
                        p.symbol("set"),
                        scan(p, "items", "order", "item"))));
        assertThat(partialStepRowCount(copied)).isCloseTo(2 * 300_000, within(0.1));
        assertThat(rowCount(copied)).isCloseTo(2 * 300_000, within(0.1));
        // This is a guess, and there can be as many groups as rows
        assertThat(properties(p -> p.aggregation(aggregation -> aggregation
                .singleGroupingSet(p.symbol("order"), p.symbol("item"))
                .source(scan(p, "items", "order", "item")))).guessedSelectivity())
                .isCloseTo(0.3, within(0.001));
    }

    @Test
    void testStepsOfGuessedGroups()
    {
        // Nothing is known about the key, so the guess is one group for a thousand rows. Every driver has a copy of each.
        Function<PlanBuilder, PlanNode> guessed = p -> p.aggregation(aggregation -> aggregation
                .singleGroupingSet(p.symbol("unknown"))
                .source(scan(p, "sales", "unknown")));
        assertThat(stepRowCount(PARTIAL, 8, guessed)).isEqualTo(8 * 1_000);
        assertThat(stepRowCount(INTERMEDIATE, 8, guessed)).isEqualTo(8 * 1_000);
        // With this many drivers, each has few rows. The partial step still combines those next to each other, but that leaves
        // nothing to combine for an intermediate step.
        assertThat(stepRowCount(PARTIAL, 5_000, guessed)).isCloseTo(100_000, within(1_000.0));
        assertThat(stepRowCount(INTERMEDIATE, 5_000, guessed)).isEqualTo(1_000_000);
    }

    @Test
    void testGuessBelowOuterJoin()
    {
        // The number of groups is a guess, but a customer has at most one of them, and is returned without one
        assertThat(properties(p -> p.join(
                LEFT,
                scan(p, "customers", "id", "city"),
                guessedGroups(p),
                new EquiJoinClause(p.symbol("id"), p.symbol("order")),
                new EquiJoinClause(p.symbol("city"), p.symbol("item")))).guessedSelectivity())
                .isEqualTo(1);
        assertThat(properties(p -> p.join(
                RIGHT,
                guessedGroups(p),
                scan(p, "customers", "id", "city"),
                new EquiJoinClause(p.symbol("order"), p.symbol("id")),
                new EquiJoinClause(p.symbol("item"), p.symbol("city")))).guessedSelectivity())
                .isEqualTo(1);
        // A customer can have many of the groups with the same order
        assertThat(properties(p -> p.join(
                LEFT,
                scan(p, "customers", "id", "city"),
                guessedGroups(p),
                new EquiJoinClause(p.symbol("id"), p.symbol("order")))).guessedSelectivity())
                .isCloseTo(0.3, within(0.001));
    }

    private PlanNode guessedGroups(PlanBuilder p)
    {
        return p.aggregation(aggregation -> aggregation
                .singleGroupingSet(p.symbol("order"), p.symbol("item"))
                .source(scan(p, "items", "order", "item")));
    }

    @Test
    void testGroupByOfEmptyTable()
    {
        assertThat(partialStepRowCount(p -> p.aggregation(aggregation -> aggregation
                .singleGroupingSet(p.symbol("key"))
                .source(scan(p, "empty", "key")))))
                .isZero();
        // An outer join keeps the rows, with a null for the key
        assertThat(rowCount(p -> p.aggregation(aggregation -> aggregation
                .singleGroupingSet(p.symbol("name"), p.symbol("key"))
                .source(p.join(
                        LEFT,
                        scan(p, "customers", "id", "name"),
                        scan(p, "empty", "key"),
                        new EquiJoinClause(p.symbol("id"), p.symbol("key")))))))
                .isEqualTo(900);
    }

    @Test
    void testGroupByManyColumns()
    {
        // The product of their distinct values is more than a double can hold
        assertThat(partialStepRowCount(p -> {
            List<Symbol> columns = IntStream.range(0, 400)
                    .mapToObj(column -> p.symbol("column" + column))
                    .collect(toImmutableList());
            List<List<Expression>> rows = LongStream.range(0, 10)
                    .mapToObj(row -> nCopies(columns.size(), (Expression) new Constant(BIGINT, row)))
                    .collect(toImmutableList());
            return p.aggregation(aggregation -> aggregation
                    .singleGroupingSet(columns.toArray(Symbol[]::new))
                    .source(p.values(columns, rows)));
        }))
                .isEqualTo(10);
    }

    @Test
    void testRanking()
    {
        // The ten largest sales of each customer
        assertThat(rowCount(p -> p.topNRanking(
                new DataOrganizationSpecification(ImmutableList.of(p.symbol("customer")), Optional.of(new OrderingScheme(ImmutableList.of(p.symbol("day")), ImmutableMap.of(p.symbol("day"), ASC_NULLS_LAST)))),
                RANK,
                10,
                p.symbol("rank"),
                scan(p, "sales", "customer", "day"))))
                .isEqualTo(10 * 1_000);
        // There are not more combinations of name and city than there are customers, also if nothing is known about one of them
        for (String column : ImmutableList.of("city", "unknown")) {
            assertThat(rowCount(p -> p.topNRanking(
                    new DataOrganizationSpecification(ImmutableList.of(p.symbol("name"), p.symbol(column)), Optional.of(new OrderingScheme(ImmutableList.of(p.symbol("day")), ImmutableMap.of(p.symbol("day"), ASC_NULLS_LAST)))),
                    RANK,
                    10,
                    p.symbol("rank"),
                    p.join(
                            INNER,
                            scan(p, "sales", "customer", "day"),
                            scan(p, "customers", "id", "name", column),
                            new EquiJoinClause(p.symbol("customer"), p.symbol("id"))))))
                    .describedAs(column)
                    .isEqualTo(10 * 1_000);
        }
        // The estimate of the rows to rank is lower than what the statistics of the table say
        assertThat(rowCount(p -> p.topNRanking(
                new DataOrganizationSpecification(ImmutableList.of(p.symbol("order")), Optional.of(new OrderingScheme(ImmutableList.of(p.symbol("item")), ImmutableMap.of(p.symbol("item"), ASC_NULLS_LAST)))),
                RANK,
                10,
                p.symbol("rank"),
                guessedGroups(p))))
                .isCloseTo(300_000, within(0.1));
    }

    @Test
    void testAntiJoinWithFilter()
    {
        for (JoinType type : ImmutableList.of(LEFT_ANTI, RIGHT_ANTI)) {
            double withoutMatch = rowCount(p -> antiJoin(p, type, Optional.empty()));
            assertThat(withoutMatch).isLessThan(1_000_000);
            // The sales whose customer does not pass the filter are left as well
            assertThat(rowCount(p -> antiJoin(p, type, Optional.of(comparison(GREATER_THAN, p.symbol("day").toSymbolReference(), p.symbol("city").toSymbolReference())))))
                    .describedAs(type.toString())
                    .isCloseTo(1_000_000 - (1_000_000 - withoutMatch) * 0.33, within(0.1));
        }
    }

    /**
     * Returns the sales without a customer.
     */
    private PlanNode antiJoin(PlanBuilder p, JoinType type, Optional<Expression> filter)
    {
        PlanNode sales = scan(p, "sales", "customer", "day");
        PlanNode customers = scan(p, "customers", "id", "city");
        if (type == LEFT_ANTI) {
            return p.join(type, sales, customers, ImmutableList.of(new EquiJoinClause(p.symbol("customer"), p.symbol("id"))), sales.getOutputSymbols(), ImmutableList.of(), filter);
        }
        return p.join(type, customers, sales, ImmutableList.of(new EquiJoinClause(p.symbol("id"), p.symbol("customer"))), ImmutableList.of(), sales.getOutputSymbols(), filter);
    }

    @Test
    void testPredicateOnAggregate()
    {
        assertThat(rowCount(p -> p.filter(
                comparison(GREATER_THAN, p.symbol("total").toSymbolReference(), new Constant(BIGINT, 5L)),
                p.aggregation(aggregation -> aggregation
                        .singleGroupingSet(p.symbol("customer"))
                        .addAggregation(p.symbol("total"), aggregation("sum", ImmutableList.of(p.symbol("day").toSymbolReference())), ImmutableList.of(BIGINT))
                        .source(scan(p, "sales", "customer", "day"))))))
                .isEqualTo(330);
        // It makes no difference whether the query computes the value
        assertThat(rowCount(p -> p.filter(
                comparison(GREATER_THAN, p.symbol("total").toSymbolReference(), p.symbol("minimum").toSymbolReference()),
                p.join(
                        INNER,
                        p.aggregation(aggregation -> aggregation
                                .singleGroupingSet(p.symbol("customer"))
                                .addAggregation(p.symbol("total"), aggregation("sum", ImmutableList.of(p.symbol("day").toSymbolReference())), ImmutableList.of(BIGINT))
                                .source(scan(p, "sales", "customer", "day"))),
                        p.project(
                                Assignments.of(p.symbol("minimum"), new Coalesce(p.symbol("largest").toSymbolReference(), new Constant(BIGINT, 0L))),
                                p.aggregation(aggregation -> aggregation
                                        .globalGrouping()
                                        .addAggregation(p.symbol("largest"), aggregation("max", ImmutableList.of(p.symbol("id").toSymbolReference())), ImmutableList.of(BIGINT))
                                        .source(scan(p, "customers", "id"))))))))
                .isEqualTo(330);
    }

    @Test
    void testIgnoreStatsCalculatorFailures()
    {
        TableStatsProvider failing = _ -> {
            throw new IllegalStateException("Broken statistics");
        };
        Function<Boolean, GroupProperties> properties = ignoreFailures -> properties(
                Session.builder(TEST_SESSION)
                        .setSystemProperty(IGNORE_STATS_CALCULATOR_FAILURES, ignoreFailures.toString())
                        .build(),
                failing,
                1,
                this::salesOfCustomers,
                MemoBuilder::properties);

        assertThat(properties.apply(true).confidence()).isEqualTo(HEURISTIC_DEFAULT);
        assertThatThrownBy(() -> properties.apply(false)).hasMessage("Broken statistics");
    }

    @Test
    void testPatternLowersConfidence()
    {
        Expression like = new Call(
                new TestingFunctionResolution().resolveFunction(LIKE_FUNCTION_NAME, fromTypes(VARCHAR, LIKE_PATTERN)),
                ImmutableList.of(new Constant(VARCHAR, utf8Slice("name")), new Constant(LIKE_PATTERN, LikePattern.compile("%a%", Optional.empty()))));
        assertThat(properties(this::salesOfCustomers).confidence()).isEqualTo(ESTIMATED);
        assertThat(properties(p -> p.filter(like, scan(p, "customers", "id"))).confidence()).isEqualTo(ROUGHLY_ESTIMATED);
        for (JoinType type : ImmutableList.of(INNER, LEFT, LEFT_SEMI)) {
            assertThat(properties(p -> {
                PlanNode sales = scan(p, "sales", "customer", "day");
                return p.join(
                        type,
                        sales,
                        scan(p, "customers", "id"),
                        ImmutableList.of(new EquiJoinClause(p.symbol("customer"), p.symbol("id"))),
                        sales.getOutputSymbols(),
                        ImmutableList.of(),
                        Optional.of(like));
            }).confidence()).describedAs(type.toString()).isEqualTo(ROUGHLY_ESTIMATED);
        }
        // How many sales have a match depends on how many customers do
        assertThat(properties(p -> {
            PlanNode sales = scan(p, "sales", "customer", "day");
            return p.join(
                    LEFT_SEMI,
                    sales,
                    p.filter(like, scan(p, "customers", "id")),
                    ImmutableList.of(new EquiJoinClause(p.symbol("customer"), p.symbol("id"))),
                    sales.getOutputSymbols(),
                    ImmutableList.of(),
                    Optional.empty());
        }).confidence()).isEqualTo(ROUGHLY_ESTIMATED);
    }

    private PlanNode salesOfCustomers(PlanBuilder p)
    {
        return p.join(
                INNER,
                scan(p, "sales", "customer", "day"),
                scan(p, "customers", "id", "name", "city"),
                new EquiJoinClause(p.symbol("customer"), p.symbol("id")));
    }

    private PlanNode scan(PlanBuilder p, String table, String... columns)
    {
        Map<Symbol, ColumnHandle> assignments = ImmutableList.copyOf(columns).stream()
                .collect(toImmutableMap(p::symbol, TestGroupStatsEstimator::column));
        return p.tableScan(
                new TableHandle(planTester.getCatalogHandle("tpch"), new TpchTableHandle("tiny", table, 1), TestingTransactionHandle.create()),
                ImmutableList.copyOf(assignments.keySet()),
                assignments);
    }

    private double rowCount(Function<PlanBuilder, PlanNode> planCreator)
    {
        return properties(planCreator).outputRowCount();
    }

    /**
     * Returns the row count of the partial step of an aggregation.
     */
    private double partialStepRowCount(Function<PlanBuilder, PlanNode> planCreator)
    {
        return stepRowCount(PARTIAL, 1, planCreator);
    }

    private double stepRowCount(Step step, int driverCount, Function<PlanBuilder, PlanNode> planCreator)
    {
        return properties(TEST_SESSION, TABLE_STATISTICS, driverCount, planCreator, (memoBuilder, root) -> {
            GroupExpression expression = memoBuilder.memo().expression(memoBuilder.memo().group(root).logicalExpressions().getFirst());
            LogicalAggregation aggregation = (LogicalAggregation) expression.operator();
            return memoBuilder.deriveProperties(aggregation.withStep(step, aggregation.aggregations()), expression.inputGroups().toIntArray());
        }).outputRowCount();
    }

    private GroupProperties properties(Function<PlanBuilder, PlanNode> planCreator)
    {
        return properties(planCreator, MemoBuilder::properties);
    }

    private GroupProperties properties(Function<PlanBuilder, PlanNode> planCreator, BiFunction<MemoBuilder, Integer, GroupProperties> rootProperties)
    {
        return properties(TEST_SESSION, TABLE_STATISTICS, 1, planCreator, rootProperties);
    }

    private GroupProperties properties(
            Session testSession,
            TableStatsProvider tableStatsProvider,
            int driverCount,
            Function<PlanBuilder, PlanNode> planCreator,
            BiFunction<MemoBuilder, Integer, GroupProperties> rootProperties)
    {
        return planTester.inTransaction(testSession, session -> {
            // registers the catalog for the transaction
            planTester.getPlannerContext().getMetadata().getCatalogHandle(session, "tpch");
            PlanBuilder planBuilder = new PlanBuilder(new PlanNodeIdAllocator(), planTester.getPlannerContext(), session);
            PlanNode plan = planCreator.apply(planBuilder);
            CascadesMemo memo = new CascadesMemo();
            SymbolTable symbols = new SymbolTable();
            MemoBuilder memoBuilder = new MemoBuilder(memo, symbols, new GroupStatsEstimator(
                    memo,
                    symbols,
                    driverCount,
                    planTester.getStatsCalculator(),
                    session,
                    tableStatsProvider,
                    RuntimeInfoProvider.noImplementation()));
            CascadesSettings settings = CascadesSettings.from(session, new TaskCountEstimator(() -> 1), getQueryMaxMemoryPerNode(session), false);
            int root = new PlanIngester(memoBuilder, planTester.getPlannerContext(), session, settings, new CascadesCostModel(memoBuilder.symbols()), new SymbolAllocator(planBuilder.getSymbols()), new PlanNodeIdAllocator(), () -> false).ingest(plan);
            return rootProperties.apply(memoBuilder, root);
        });
    }

    private static TableStatistics table(long rowCount, Map<String, Integer> distinctValues)
    {
        TableStatistics.Builder statistics = TableStatistics.builder().setRowCount(Estimate.of(rowCount));
        for (Entry<String, Integer> column : distinctValues.entrySet()) {
            statistics.setColumnStatistics(
                    column(column.getKey()),
                    ColumnStatistics.builder()
                            .setNullsFraction(Estimate.zero())
                            .setDistinctValuesCount(Estimate.of(column.getValue()))
                            .build());
        }
        return statistics.build();
    }

    private static ColumnHandle column(String name)
    {
        return new TpchColumnHandle(name, BIGINT);
    }
}
