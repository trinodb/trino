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
import com.google.common.collect.Lists;
import io.trino.Session;
import io.trino.cost.RuntimeInfoProvider;
import io.trino.metadata.TableHandle;
import io.trino.plugin.tpch.TpchColumnHandle;
import io.trino.plugin.tpch.TpchConnectorFactory;
import io.trino.plugin.tpch.TpchTableHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.sql.planner.OptimizerConfig.JoinDistributionType;
import io.trino.sql.planner.OptimizerConfig.JoinReorderingStrategy;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.v2.PlanIngester;
import io.trino.sql.planner.v2.cascades.cost.CascadesCostModel;
import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.sql.planner.v2.cascades.cost.CostModel;
import io.trino.sql.planner.v2.cascades.cost.DynamicFilterEstimator;
import io.trino.sql.planner.v2.cascades.cost.OperatorContext;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.operator.RemoteExchangeOperator;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Any;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Distributed;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Single;
import io.trino.sql.planner.v2.cascades.property.InputGoals;
import io.trino.sql.planner.v2.cascades.property.OptimizationGoal;
import io.trino.sql.planner.v2.cascades.property.PhysicalPropertySet;
import io.trino.sql.planner.v2.cascades.property.PropertyPool;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;
import io.trino.sql.planner.v2.cascades.rule.DefaultCascadesRules;
import io.trino.testing.PlanTester;
import io.trino.testing.TestingTransactionHandle;
import it.unimi.dsi.fastutil.ints.IntImmutableList;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.iterative.rule.test.PlanBuilder.aggregation;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.v2.cascades.Enforcers.enforcers;
import static io.trino.sql.planner.v2.cascades.cost.DeliveredPropertyDeriver.deliveredProperties;
import static io.trino.sql.planner.v2.cascades.cost.InputGoalDeriver.inputGoals;
import static java.lang.Double.POSITIVE_INFINITY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.withinPercentage;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
class TestCascadesSearchEngine
{
    private static final int MAX_TABLES = 5;
    private static final int COLUMNS = 3;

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
    void testPruningKeepsBestPlan()
    {
        long prunedBranches = planTester.inTransaction(session -> IntStream.range(0, 300)
                .mapToLong(seed -> {
                    Search search = randomSearch(seed, session, () -> false);
                    double cost = search.optimize().cost();
                    assertThat(cost).as("seed %s", seed)
                            .isCloseTo(new ExhaustiveSearch(search).cost(search.root(), search.goal()), withinPercentage(1e-6));
                    return search.engine().statistics().prunedBranches();
                })
                .sum());
        assertThat(prunedBranches).isPositive();
    }

    @Test
    void testTimeoutReturnsPlan()
    {
        long timeouts = planTester.inTransaction(session -> IntStream.range(0, 300)
                .filter(seed -> {
                    double bestCost = randomSearch(seed, session, () -> false).optimize().cost();
                    AtomicInteger checksUntilTimeout = new AtomicInteger(seed % 10);
                    Search search = randomSearch(seed, session, () -> checksUntilTimeout.getAndDecrement() == 0);
                    assertThat(search.optimize().cost()).as("seed %s", seed)
                            .isGreaterThanOrEqualTo(bestCost * (1 - 1e-9));
                    return search.engine().statistics().timedOut();
                })
                .count());
        assertThat(timeouts).isPositive();
    }

    private Search randomSearch(int seed, Session session, BooleanSupplier timeout)
    {
        // registers the catalog for the transaction
        planTester.getPlannerContext().getMetadata().getCatalogHandle(session, "tpch");
        Random random = new Random(seed);
        PlanBuilder planBuilder = new PlanBuilder(new PlanNodeIdAllocator(), planTester.getPlannerContext(), session);
        PlanNode plan = randomPlan(random, planBuilder);
        Map<String, TableStatistics> tableStatistics = IntStream.range(0, MAX_TABLES)
                .boxed()
                .collect(toImmutableMap(table -> "table" + table, _ -> randomStatistics(random)));
        return search(plan, tableStatistics, randomSettings(random), session, new SymbolAllocator(planBuilder.getSymbols()), timeout);
    }

    private PlanNode randomPlan(Random random, PlanBuilder p)
    {
        PlanNode plan = table(p, 0);
        int tables = 1 + random.nextInt(MAX_TABLES);
        for (int i = 1; i < tables; i++) {
            PlanNode table = table(p, i);
            JoinType type = random.nextInt(4) > 0 ? INNER : JoinType.values()[random.nextInt(JoinType.values().length)];
            plan = p.join(
                    type,
                    plan,
                    table,
                    ImmutableList.of(new EquiJoinClause(randomSymbol(random, plan), randomSymbol(random, table))),
                    type.outputsOnlyRight() ? ImmutableList.of() : plan.getOutputSymbols(),
                    type.outputsOnlyLeft() ? ImmutableList.of() : table.getOutputSymbols(),
                    Optional.empty());
        }
        if (random.nextBoolean()) {
            PlanNode source = plan;
            plan = p.aggregation(aggregation -> aggregation
                    .singleGroupingSet(Stream.of(randomSymbol(random, source), randomSymbol(random, source)).distinct().toArray(Symbol[]::new))
                    .addAggregation(p.symbol("sum"), aggregation("sum", ImmutableList.of(randomSymbol(random, source).toSymbolReference())), ImmutableList.of(BIGINT))
                    .source(source));
        }
        List<Symbol> orderBy = ImmutableList.of(randomSymbol(random, plan));
        plan = switch (random.nextInt(4)) {
            case 0 -> p.sort(orderBy, plan);
            case 1 -> p.topN(10, orderBy, plan);
            case 2 -> p.limit(10, plan);
            default -> plan;
        };
        List<Symbol> outputs = plan.getOutputSymbols();
        return p.output(Lists.transform(outputs, Symbol::name), outputs, plan);
    }

    private PlanNode table(PlanBuilder p, int table)
    {
        Map<Symbol, ColumnHandle> columns = IntStream.range(0, COLUMNS)
                .boxed()
                .collect(toImmutableMap(
                        column -> p.symbol("table%s_column%s".formatted(table, column)),
                        column -> new TpchColumnHandle("column" + column, BIGINT)));
        return p.tableScan(
                        new TableHandle(planTester.getCatalogHandle("tpch"), new TpchTableHandle("tiny", "table" + table, 1), TestingTransactionHandle.create()),
                        ImmutableList.copyOf(columns.keySet()),
                        columns)
                .withUseConnectorNodePartitioning(false);
    }

    private static Symbol randomSymbol(Random random, PlanNode plan)
    {
        return plan.getOutputSymbols().get(random.nextInt(plan.getOutputSymbols().size()));
    }

    private static TableStatistics randomStatistics(Random random)
    {
        if (random.nextInt(5) == 0) {
            return TableStatistics.empty();
        }
        double rowCount = Math.pow(10, 1 + random.nextDouble(8));
        TableStatistics.Builder statistics = TableStatistics.builder().setRowCount(Estimate.of(rowCount));
        for (int column = 0; column < COLUMNS; column++) {
            statistics.setColumnStatistics(
                    new TpchColumnHandle("column" + column, BIGINT),
                    ColumnStatistics.builder()
                            .setNullsFraction(Estimate.zero())
                            .setDistinctValuesCount(Estimate.of(Math.ceil(Math.pow(rowCount, random.nextDouble()))))
                            .build());
        }
        return statistics.build();
    }

    private static CascadesSettings randomSettings(Random random)
    {
        return CascadesSettings.builder()
                .taskCount(8)
                .taskConcurrency(4)
                .joinDistributionType(JoinDistributionType.values()[random.nextInt(JoinDistributionType.values().length)])
                .joinReorderingStrategy(JoinReorderingStrategy.values()[random.nextInt(JoinReorderingStrategy.values().length)])
                .maxBroadcastSizeInBytes(100_000_000)
                .maxTaskMemoryInBytes(random.nextBoolean() ? 1_000_000 : 1_000_000_000)
                .maxLargeBroadcastMemoryInBytes(100_000_000)
                .partialAggregation(random.nextBoolean())
                .partialAggregationThroughJoin(random.nextBoolean())
                .partialDistinctLimit(random.nextBoolean())
                .distributedSort(random.nextBoolean())
                .forceSingleNodeOutput(random.nextBoolean())
                .dynamicFiltering(random.nextBoolean())
                .directSemiJoins(random.nextBoolean())
                .exactPartitioning(random.nextBoolean())
                .build();
    }

    private Search search(PlanNode plan, Map<String, TableStatistics> tableStatistics, CascadesSettings settings, Session session, SymbolAllocator symbolAllocator, BooleanSupplier timeout)
    {
        CascadesMemo memo = new CascadesMemo();
        SymbolTable symbols = new SymbolTable();
        PropertyPool properties = new PropertyPool();
        GroupStatsEstimator statsEstimator = new GroupStatsEstimator(
                memo,
                symbols,
                settings.taskCount() * settings.taskConcurrency(),
                planTester.getStatsCalculator(),
                session,
                table -> tableStatistics.get(((TpchTableHandle) table.connectorHandle()).tableName()),
                RuntimeInfoProvider.noImplementation());
        MemoBuilder memoBuilder = new MemoBuilder(memo, symbols, statsEstimator);
        CascadesCostModel costModel = new CascadesCostModel(symbols);
        int root = new PlanIngester(memoBuilder, planTester.getPlannerContext(), session, settings, costModel, symbolAllocator, new PlanNodeIdAllocator(), () -> false).ingest(plan);
        DynamicFilterEstimator dynamicFilterEstimator = new DynamicFilterEstimator(symbols);
        SearchClock clock = new SearchClock(timeout);
        MemoExplorer explorer = new MemoExplorer(
                memo,
                properties,
                settings,
                costModel,
                dynamicFilterEstimator,
                new CascadesRules(DefaultCascadesRules.defaultRules(planTester.getPlannerContext())),
                new RuleApplier(memoBuilder, new RuleContext(memoBuilder, settings, session, symbolAllocator)),
                clock);
        CascadesSearchEngine engine = new CascadesSearchEngine(memo, properties, settings, costModel, dynamicFilterEstimator, ImmutableList.of(), clock);
        return new Search(memo, symbols, root, properties.goalWithoutExchange(properties.properties(new Any())), explorer, engine, properties, settings, costModel);
    }

    private record Search(CascadesMemo memo, SymbolTable symbols, int root, OptimizationGoal goal, MemoExplorer explorer, CascadesSearchEngine engine, PropertyPool properties, CascadesSettings settings, CostModel costModel)
    {
        Winner optimize()
        {
            explorer.explore(root());
            return engine.optimize(root(), goal()).orElseThrow();
        }
    }

    /**
     * Finds the lowest cost by computing the cost of every plan. There is no limit and nothing is skipped.
     */
    private static class ExhaustiveSearch
    {
        private final Search search;
        private final Map<Goal, Double> costs = new HashMap<>();
        private final Map<Integer, Double> lowerBounds = new HashMap<>();

        private record Goal(int group, OptimizationGoal goal) {}

        ExhaustiveSearch(Search search)
        {
            this.search = search;
        }

        double cost(int groupId, OptimizationGoal goal)
        {
            Double known = costs.get(new Goal(groupId, goal));
            if (known != null) {
                return known;
            }

            PhysicalPropertySet required = goal.properties();
            Group group = search.memo().group(groupId);
            double cost = POSITIVE_INFINITY;
            if (required.distribution() instanceof Any) {
                for (DistributionSpec distribution : ImmutableList.of(new Single(), new Distributed())) {
                    PhysicalPropertySet properties = search.properties().properties(distribution, required.ordering(), required.grouping());
                    cost = Math.min(cost, cost(groupId, goal.exchangeAllowed() ? search.properties().goal(properties) : search.properties().goalWithoutExchange(properties)));
                }
            }
            else {
                if (goal.exchangeAllowed()) {
                    cost = cost(groupId, search.properties().goalWithoutExchange(required));
                }
                for (int id : group.physicalExpressions()) {
                    GroupExpression expression = search.memo().expression(id);
                    PhysicalOperator operator = (PhysicalOperator) expression.operator();
                    if (operator instanceof RemoteExchangeOperator == goal.exchangeAllowed()) {
                        cost = Math.min(cost, cost(operator, required, group, expression.inputGroups()));
                    }
                }
                for (PhysicalOperator enforcer : enforcers(goal, group.properties(), search.settings())) {
                    cost = Math.min(cost, cost(enforcer, required, group, IntImmutableList.of(groupId)));
                }
            }
            costs.put(new Goal(groupId, goal), cost);
            return cost;
        }

        private double cost(PhysicalOperator operator, PhysicalPropertySet required, Group group, IntImmutableList inputGroups)
        {
            OperatorContext context = operatorContext(group, inputGroups);
            double lowerBound = lowerBound(group);
            return inputGoals(operator, required, context).stream()
                    .filter(inputGoals -> deliveredProperties(operator, inputGoals.properties(), context).satisfies(required, group.properties().constraints()))
                    .mapToDouble(inputGoals -> search.costModel().localCost(operator, inputGoals, context) +
                            IntStream.range(0, inputGroups.size())
                                    .mapToDouble(input -> cost(inputGroups.getInt(input), inputGoals.goal(input)))
                                    .sum())
                    .map(cost -> Math.max(cost, lowerBound))
                    .min()
                    .orElse(POSITIVE_INFINITY);
        }

        /**
         * Computes this again, because the one of the group could be out of date.
         */
        private double lowerBound(Group group)
        {
            Double known = lowerBounds.get(group.id());
            if (known != null) {
                return known;
            }
            double lowerBound = POSITIVE_INFINITY;
            for (int id : group.physicalExpressions()) {
                GroupExpression expression = search.memo().expression(id);
                IntImmutableList inputGroups = expression.inputGroups();
                PhysicalOperator operator = (PhysicalOperator) expression.operator();
                lowerBound = Math.min(lowerBound, inputGroups.isEmpty()
                        ? search.costModel().localCost(operator, InputGoals.none(), operatorContext(group, inputGroups))
                        : inputGroups.intStream().mapToDouble(input -> lowerBound(search.memo().group(input))).sum());
            }
            lowerBounds.put(group.id(), lowerBound);
            return lowerBound;
        }

        private OperatorContext operatorContext(Group group, IntImmutableList inputGroups)
        {
            return new OperatorContext(
                    group.properties(),
                    inputGroups.intStream().mapToObj(input -> search.memo().group(input).properties()).collect(toImmutableList()),
                    inputGroups.intStream().mapToObj(input -> search.memo().group(input).filterableWork()).collect(toImmutableList()),
                    search.properties(),
                    search.settings(),
                    ImmutableList.of());
        }
    }
}
