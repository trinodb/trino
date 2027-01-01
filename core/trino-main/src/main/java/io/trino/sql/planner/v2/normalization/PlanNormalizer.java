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

import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.cost.CachingStatsProvider;
import io.trino.cost.ScalarStatsCalculator;
import io.trino.cost.StatsCalculator;
import io.trino.cost.TaskCountEstimator;
import io.trino.split.PageSourceManager;
import io.trino.split.SplitManager;
import io.trino.sql.PlannerContext;
import io.trino.sql.planner.NodePartitioningManager;
import io.trino.sql.planner.optimizations.PlanOptimizer;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.rewrite.SymbolDefinitions;
import io.trino.sql.planner.rewrite.SymbolUnaliasing;
import io.trino.sql.planner.v2.analysis.TablePartitionings;
import io.trino.sql.planner.v2.unnesting.SubqueryUnnester;

import java.util.IdentityHashMap;
import java.util.function.Predicate;

import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.sql.analyzer.SemanticExceptions.semanticException;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.v2.normalization.PlanSimplifier.Phase.AFTER_UNNESTING;
import static io.trino.sql.planner.v2.normalization.PlanSimplifier.Phase.BEFORE_UNNESTING;
import static java.util.Objects.requireNonNull;

/**
 * Turns the plan of a query into the form that the search of the V2 optimizer starts from.
 * <p>
 * The search decides about join orders, exchanges and aggregation steps. Subqueries, and the work that a connector can
 * take over, are planned here. The steps always run in the same order:
 * <ol>
 *     <li>Simplify the plan while it still has the shape of the query, and replace the set operations and offsets that the
 *         engine has no operators for ({@link SetOperationLowering}).</li>
 *     <li>Turn the subqueries into joins ({@link SubqueryUnnester}).</li>
 *     <li>Move the predicates to the tables ({@link PredicatePlacement}), and drop unused columns ({@link ColumnPruner}).</li>
 *     <li>Look for joins and aggregations that do the same work twice, or that need a cross join. Most queries have none.</li>
 *     <li>Offer the operators above each table to its connector, and replace the operators that remain with the ones that
 *         the search starts from ({@link OperatorLowering}).</li>
 *     <li>Give every symbol a single definition, and choose the partitioning of each table.</li>
 * </ol>
 * No step starts over because a later one changed the plan. {@link PlanSimplifier} and {@link OperatorLowering} do
 * stay at a node until none of their rewrites applies to it anymore. Nothing limits how often, so a rewrite in one of
 * them must not undo another, and must not apply to its own result. Predicates are placed more than once, because most
 * rewrites that build new joins or filters do it again for the plan that they built.
 * <p>
 * Most of the rewrites are always better. Some are a choice that the search does not get to see, made from the session,
 * from the statistics, or from the shape of the plan: windows instead of a second read of a table, a union instead of a
 * join with {@code OR}, how to compute distinct aggregations, a limit on groups, late materialization and semi joins.
 */
public final class PlanNormalizer
        implements PlanOptimizer
{
    private final PlannerContext plannerContext;
    private final StatsCalculator statsCalculator;
    private final ScalarStatsCalculator scalarStatsCalculator;
    private final TablePartitionings tablePartitionings;
    private final OperatorLowering.Settings settings;

    /**
     * @param isDirectSemiJoinsEnabled whether subqueries can become joins that only V2 execution supports
     * @param isV2Execution whether the query runs on the V2 engine
     * @param topNMinDeferredSizePerRow the size of the deferred columns, for each row of the limit, that makes late materialization worthwhile
     */
    public PlanNormalizer(
            PlannerContext plannerContext,
            StatsCalculator statsCalculator,
            ScalarStatsCalculator scalarStatsCalculator,
            TaskCountEstimator taskCountEstimator,
            NodePartitioningManager nodePartitioningManager,
            SplitManager splitManager,
            PageSourceManager pageSourceManager,
            Predicate<Session> isDirectSemiJoinsEnabled,
            Predicate<Session> isV2Execution,
            DataSize topNMinDeferredSizePerRow)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.statsCalculator = requireNonNull(statsCalculator, "statsCalculator is null");
        this.scalarStatsCalculator = requireNonNull(scalarStatsCalculator, "scalarStatsCalculator is null");
        this.tablePartitionings = new TablePartitionings(nodePartitioningManager, taskCountEstimator);
        this.settings = new OperatorLowering.Settings(taskCountEstimator, splitManager, pageSourceManager, isDirectSemiJoinsEnabled, isV2Execution, topNMinDeferredSizePerRow);
    }

    @Override
    public PlanNode optimize(PlanNode plan, Context optimizerContext)
    {
        NormalizationContext context = createContext(optimizerContext);

        // Simplify the plan of the query. A column that nothing uses would keep projections apart, and hide what an
        // aggregation computes.
        plan = ColumnPruner.pruneColumns(plan, context);

        PlanSimplifier initialSimplifier = new PlanSimplifier(context, BEFORE_UNNESTING);
        plan = initialSimplifier.simplify(plan);
        plan = SetOperationLowering.lower(plan, initialSimplifier, context);
        plan = SymbolUnaliasing.unaliasSymbols(plan);
        plan = ColumnPruner.pruneColumns(plan, context);

        // Turn the subqueries into joins. Union is the only set operation left in them.
        if (containsSubquery(plan)) {
            plan = DisjunctiveSubqueries.merge(plan, context);
            plan = SubqueryUnnester.unnestSubqueries(plan, plannerContext, context.session(), context.symbolAllocator(), context.idAllocator());
            checkSubqueriesAreUnnested(plan);
        }

        // Move the predicates to the tables
        PlanSimplifier simplifier = new PlanSimplifier(context, AFTER_UNNESTING);
        plan = simplifier.simplify(plan);
        plan = PredicatePlacement.placePredicates(plan, simplifier, context);
        plan = ColumnPruner.pruneColumns(plan, context);

        // Look for work that is done twice. The filters of the subqueries are next to their tables now, where they can be
        // compared with those of the outer query. The first two steps look for the joins that unnesting builds, so they come
        // before the steps that change joins.
        plan = GroupedSubqueryReuse.apply(plan, simplifier, context);
        plan = CorrelatedAggregationWindows.apply(plan, simplifier, context);
        plan = CrossJoinElimination.apply(plan, simplifier, context);
        // The joins that are left without an equality have no other condition in common with the rest of the query
        plan = DisjunctiveJoins.split(plan, simplifier, context);
        plan = DereferencePushdown.pushDereferences(plan, context);

        // Offer the operators to the connectors, and replace those that remain. With the filter
        // of a table, its connector can know more about a column, and joins share that with the other tables.
        plan = OperatorLowering.lower(plan, simplifier, settings, context);
        plan = TablePredicates.shareAcrossJoins(plan, simplifier, context);
        plan = ColumnPruner.pruneColumns(plan, context);

        // Finish the symbols and tables. The grouping columns of a GroupId must not share their symbols with its inputs when
        // a join equality replaces symbols.
        plan = SymbolDefinitions.defineOnce(plan, context.idAllocator(), (input, symbols) -> SymbolUnaliasing.reallocateSymbols(input, symbols, context.symbolAllocator()));
        plan = SymbolUnaliasing.unaliasSymbols(plan);
        return tablePartitionings.choosePartitionings(plan, context.session(), context::tableProperties);
    }

    private NormalizationContext createContext(Context context)
    {
        return new NormalizationContext(
                plannerContext,
                context.session(),
                context.symbolAllocator(),
                context.idAllocator(),
                new CachingStatsProvider(statsCalculator, context.session(), context.tableStatsProvider()),
                scalarStatsCalculator,
                new ExpressionPipeline(plannerContext, context.session(), context.symbolAllocator()),
                new IdentityHashMap<>());
    }

    private static boolean containsSubquery(PlanNode plan)
    {
        return searchFrom(plan)
                .where(node -> node instanceof ApplyNode || node instanceof CorrelatedJoinNode)
                .matches();
    }

    private static void checkSubqueriesAreUnnested(PlanNode plan)
    {
        searchFrom(plan)
                .where(node -> node instanceof ApplyNode || node instanceof CorrelatedJoinNode)
                .findFirst()
                .ifPresent(node -> {
                    throw semanticException(
                            NOT_SUPPORTED,
                            node instanceof ApplyNode apply ? apply.getOriginSubquery() : ((CorrelatedJoinNode) node).getOriginSubquery(),
                            "Given correlated subquery is not supported");
                });
    }
}
