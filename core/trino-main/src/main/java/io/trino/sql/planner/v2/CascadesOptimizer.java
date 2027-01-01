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
import io.trino.Session;
import io.trino.cost.StatsCalculator;
import io.trino.cost.TaskCountEstimator;
import io.trino.spi.statistics.TableStatistics;
import io.trino.sql.PlannerContext;
import io.trino.sql.planner.NodePartitioningManager;
import io.trino.sql.planner.optimizations.PlanOptimizer;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SpatialJoinNode;
import io.trino.sql.planner.v2.cascades.CascadesMemo;
import io.trino.sql.planner.v2.cascades.CascadesRules;
import io.trino.sql.planner.v2.cascades.CascadesSearchEngine;
import io.trino.sql.planner.v2.cascades.GroupStatsEstimator;
import io.trino.sql.planner.v2.cascades.MemoBuilder;
import io.trino.sql.planner.v2.cascades.MemoExplorer;
import io.trino.sql.planner.v2.cascades.PartitionedScans;
import io.trino.sql.planner.v2.cascades.PlanExtractor;
import io.trino.sql.planner.v2.cascades.PlanNodeTranslator;
import io.trino.sql.planner.v2.cascades.RuleApplier;
import io.trino.sql.planner.v2.cascades.RuleContext;
import io.trino.sql.planner.v2.cascades.SearchClock;
import io.trino.sql.planner.v2.cascades.cost.CascadesCostModel;
import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.sql.planner.v2.cascades.cost.CostModel;
import io.trino.sql.planner.v2.cascades.cost.DynamicFilterEstimator;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.operator.OpaqueNodes;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Any;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Hash;
import io.trino.sql.planner.v2.cascades.property.OptimizationGoal;
import io.trino.sql.planner.v2.cascades.property.PropertyPool;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;
import io.trino.sql.planner.v2.cascades.rule.DefaultCascadesRules;
import io.trino.sql.planner.v2.normalization.PlanNormalizer;

import java.util.List;
import java.util.function.BooleanSupplier;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.SystemSessionProperties.isEnableStatsCalculator;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.rewrite.SymbolDefinitions.checkDefinedOnce;
import static java.util.Objects.requireNonNull;

/**
 * A cost-based optimizer that decides about join order, join and aggregation strategies, exchanges and
 * sorts together, instead of one after the other.
 * <p>
 * It follows the Cascades framework by Goetz Graefe. The work is done in four steps:
 * <ol>
 *     <li>{@link PlanIngester} adds the plan to a {@link CascadesMemo}. The memo stores each intermediate
 *     result once, as a group of alternative ways to compute it.</li>
 *     <li>{@link MemoExplorer} applies the rules of a {@link CascadesRules} to add alternatives.</li>
 *     <li>{@link CascadesSearchEngine} finds the cheapest plan according to a {@link CostModel}. The
 *     exchanges and sorts the plan needs are part of this decision: an operator says what its inputs
 *     must look like, and the search compares the plans that deliver this naturally to those that have
 *     to enforce it.</li>
 *     <li>{@link PlanExtractor} turns the result back into {@link PlanNode}s.</li>
 * </ol>
 * The plan must be free of subqueries, and predicates and columns must already be pushed down, which
 * {@link PlanNormalizer} does. The result has all remote exchanges, but local exchanges still have to
 * be added.
 * <p>
 * To consider more plans, add a rule to {@link DefaultCascadesRules}. To teach the optimizer about another kind
 * of plan node, describe it in {@link OpaqueNodes} if it is enough to know what it needs from its input.
 * Otherwise add an operator to {@link LogicalOperator} and {@link PhysicalOperator}, and turn the plan node
 * into it in {@link PlanIngester}. The compiler finds all other places that must handle the operator.
 */
final class CascadesOptimizer
{
    private final PlannerContext plannerContext;
    private final StatsCalculator statsCalculator;
    private final NodePartitioningManager nodePartitioningManager;
    private final TaskCountEstimator taskCountEstimator;
    private final CascadesRules rules;

    CascadesOptimizer(
            PlannerContext plannerContext,
            StatsCalculator statsCalculator,
            NodePartitioningManager nodePartitioningManager,
            TaskCountEstimator taskCountEstimator,
            CascadesRules rules)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.statsCalculator = requireNonNull(statsCalculator, "statsCalculator is null");
        this.nodePartitioningManager = requireNonNull(nodePartitioningManager, "nodePartitioningManager is null");
        this.taskCountEstimator = requireNonNull(taskCountEstimator, "taskCountEstimator is null");
        this.rules = requireNonNull(rules, "rules is null");
    }

    /**
     * Returns the cheapest plan that was found before {@code timeout} returned true. The plan must be
     * normalized.
     */
    CascadesPlan optimize(PlanNode plan, CascadesSettings settings, PlanOptimizer.Context context, BooleanSupplier timeout)
    {
        // What is known about a symbol is only true for the node that defines it
        checkDefinedOnce(plan);
        CascadesMemo memo = new CascadesMemo();
        SymbolTable symbols = new SymbolTable();
        GroupStatsEstimator statsEstimator = new GroupStatsEstimator(
                memo,
                symbols,
                settings.taskCount() * settings.taskConcurrency(),
                statsCalculator,
                context.session(),
                needsStatistics(plan, context.session()) ? context.tableStatsProvider() : _ -> TableStatistics.empty(),
                context.runtimeInfoProvider());
        MemoBuilder memoBuilder = new MemoBuilder(memo, symbols, statsEstimator);
        CascadesCostModel costModel = new CascadesCostModel(symbols);
        PlanIngester ingester = new PlanIngester(memoBuilder, plannerContext, context.session(), settings, costModel, context.symbolAllocator(), context.idAllocator(), timeout);
        int root = ingester.ingest(plan);

        PropertyPool properties = new PropertyPool();
        DynamicFilterEstimator dynamicFilterEstimator = new DynamicFilterEstimator(symbols);
        SearchClock clock = new SearchClock(timeout);
        MemoExplorer explorer = new MemoExplorer(
                memo,
                properties,
                settings,
                costModel,
                dynamicFilterEstimator,
                rules,
                new RuleApplier(memoBuilder, new RuleContext(memoBuilder, settings, context.session(), context.symbolAllocator())),
                clock);
        explorer.explore(root);
        List<Hash> scanPartitionings = new PartitionedScans(plannerContext.getMetadata(), nodePartitioningManager, taskCountEstimator, context.session(), memo, symbols).addScans();
        List<Hash> tablePartitionings = settings.colocatedJoins() ? scanPartitionings : ImmutableList.of();

        CascadesSearchEngine searchEngine = new CascadesSearchEngine(memo, properties, settings, costModel, dynamicFilterEstimator, tablePartitionings, clock);
        OptimizationGoal goal = properties.goalWithoutExchange(properties.properties(new Any()));
        checkState(searchEngine.optimize(root, goal).isPresent(), "No plan found");
        PlanNode result = new PlanExtractor(memo, new PlanNodeTranslator(symbols, context.idAllocator()::getNextId)).extract(root, goal);
        return new CascadesPlan(result, searchEngine.statistics());
    }

    /**
     * The statistics of a table can be slow to get. The size of the tables hardly matters for the plan of a
     * query that only scans, filters, sorts, or calculates window functions, so do not ask for them.
     */
    private static boolean needsStatistics(PlanNode plan, Session session)
    {
        return isEnableStatsCalculator(session) && searchFrom(plan)
                .whereIsInstanceOfAny(JoinNode.class, SemiJoinNode.class, SpatialJoinNode.class, AggregationNode.class)
                .matches();
    }
}
