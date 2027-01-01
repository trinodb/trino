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
import io.trino.Session;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.InequalityInference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.rewrite.PredicateIntoTableScan;
import io.trino.sql.planner.rewrite.PredicateIntoTableScan.EnginePredicate;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.isPredicatePushdownUseTableProperties;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static io.trino.sql.planner.rewrite.PredicateIntoTableScan.EnginePredicate.NONE;
import static io.trino.sql.planner.rewrite.PredicateIntoTableScan.EnginePredicate.REMAINING;
import static io.trino.sql.planner.v2.analysis.SecurityBarriers.isSecurityBarrier;

/**
 * Uses what a connector knows about the rows of one table to filter the tables that are joined with it.
 * <p>
 * Once a connector has applied the filters of a query, it can know more than the filters say, such as which partitions
 * are left. Asking before that is expensive, because it can take reading the metadata of the whole table.
 */
public final class TablePredicates
{
    private TablePredicates() {}

    static PlanNode shareAcrossJoins(PlanNode plan, PlanSimplifier simplifier, NormalizationContext context)
    {
        if (!isPredicatePushdownUseTableProperties(context.session())) {
            return plan;
        }
        Set<Symbol> joinSymbols = joinSymbols(plan);
        if (joinSymbols.isEmpty()) {
            return plan;
        }
        if (!searchFrom(plan)
                .where(node -> node instanceof TableScanNode tableScan && hasNewPredicate(tableScan, joinSymbols, context))
                .matches()) {
            return plan;
        }
        PlanNode placed = PredicatePlacement.placeTablePredicates(plan, simplifier, context);
        return simplifier.simplify(pushFilters(placed, context));
    }

    private static Set<Symbol> joinSymbols(PlanNode plan)
    {
        Set<Symbol> symbols = new HashSet<>();
        List<PlanNode> joins = searchFrom(plan)
                .whereIsInstanceOfAny(JoinNode.class, SemiJoinNode.class)
                .findAll();
        for (PlanNode node : joins) {
            if (node instanceof JoinNode join) {
                for (EquiJoinClause clause : join.getCriteria()) {
                    symbols.add(clause.getLeft());
                    symbols.add(clause.getRight());
                }
                join.getFilter().ifPresent(filter -> symbols.addAll(extractUnique(filter)));
            }
            else if (node instanceof SemiJoinNode semiJoin) {
                symbols.add(semiJoin.getSourceJoinSymbol());
                symbols.add(semiJoin.getFilteringSourceJoinSymbol());
            }
        }
        return symbols;
    }

    /**
     * Whether the connector knows more about a join column than what the engine asked it to enforce
     */
    private static boolean hasNewPredicate(TableScanNode tableScan, Set<Symbol> joinSymbols, NormalizationContext context)
    {
        TupleDomain<ColumnHandle> predicate = context.tableProperties(tableScan.getTable()).getPredicate();
        if (predicate.isNone()) {
            return true;
        }
        Map<ColumnHandle, Domain> known = predicate.getDomains().orElseThrow();
        Map<ColumnHandle, Domain> enforced = tableScan.getEnforcedConstraint().getDomains().orElseThrow();
        for (Symbol symbol : tableScan.getOutputSymbols()) {
            ColumnHandle column = tableScan.getAssignments().get(symbol);
            Domain domain = known.get(column);
            if (domain != null
                    && joinSymbols.contains(symbol)
                    && !domain.contains(enforced.getOrDefault(column, Domain.all(domain.getType())))) {
                return true;
            }
        }
        return false;
    }

    private static PlanNode pushFilters(PlanNode node, NormalizationContext context)
    {
        if (node instanceof FilterNode filter && !isSecurityBarrier(filter) && filter.getSource() instanceof TableScanNode tableScan) {
            return pushFilter(filter, tableScan, context).orElse(filter);
        }
        return replaceChildren(node, node.getSources().stream()
                .map(source -> pushFilters(source, context))
                .collect(toImmutableList()));
    }

    /**
     * Lets the connector enforce as much of a filter as it can, and leaves the rest of the filter above the table scan.
     */
    static Optional<PlanNode> pushFilter(FilterNode filter, TableScanNode scan, NormalizationContext context)
    {
        FilterPushdown pushdown = (enginePredicate, newFilter, newScan) -> PredicateIntoTableScan.pushFilter(
                newFilter,
                newScan,
                enginePredicate,
                context.plannerContext(),
                context.session(),
                context.statsProvider(),
                context::tableProperties,
                context.expressions()::fromConnector,
                context.expressions()::simplify);
        Optional<PlanNode> result = pushFilter(filter, scan, pushdown);
        return pushInferredBounds(result.orElse(filter), extractConjuncts(filter.getPredicate()), context)
                .or(() -> result);
    }

    /**
     * Lets the connector skip data with the bounds that follow from the filter of a table. They do not become a part of the
     * filter, because it leaves no row that they would remove.
     */
    private static Optional<PlanNode> pushInferredBounds(PlanNode filteredScan, List<Expression> conjuncts, NormalizationContext context)
    {
        TupleDomain<Symbol> bounds = InequalityInference.inferBounds(context.plannerContext(), context.session(), conjuncts);
        if (bounds.isAll()) {
            return Optional.empty();
        }
        if (filteredScan instanceof FilterNode filter) {
            return pushInferredBounds(filter.getSource(), conjuncts, context)
                    .map(scan -> scan instanceof ValuesNode ? scan : filter.replaceChildren(ImmutableList.of(scan)));
        }
        if (!(filteredScan instanceof TableScanNode scan)) {
            return Optional.empty();
        }
        return PredicateIntoTableScan.narrowScan(
                        scan,
                        bounds.transformKeys(scan.getAssignments()::get),
                        context.plannerContext(),
                        context.session(),
                        context.statsProvider(),
                        context::tableProperties)
                // No filter has the predicate that the connector enforced before, so it must not stop enforcing that
                .filter(result -> !(result instanceof TableScanNode newScan) || scan.getEnforcedConstraint().contains(newScan.getEnforcedConstraint()));
    }

    /**
     * Lets the connector enforce as much of a filter as normalization would have, in a plan that is normalized already.
     */
    public static Optional<PlanNode> pushFilter(FilterNode filter, TableScanNode scan, PlannerContext plannerContext, Session session, SymbolAllocator symbolAllocator)
    {
        ExpressionPipeline expressions = new ExpressionPipeline(plannerContext, session, symbolAllocator);
        return pushFilter(filter, scan, (enginePredicate, newFilter, newScan) -> PredicateIntoTableScan.pushFilter(
                newFilter,
                newScan,
                enginePredicate,
                plannerContext,
                session,
                _ -> PlanNodeStatsEstimate.unknown(),
                table -> plannerContext.getMetadata().getTableProperties(session, table),
                expressions::fromConnector,
                expressions::simplify));
    }

    private static Optional<PlanNode> pushFilter(FilterNode filter, TableScanNode scan, FilterPushdown pushdown)
    {
        Optional<PlanNode> result = pushdown.push(NONE, filter, scan);
        // The connector can also skip data by testing a predicate that it does not understand
        if (result.isEmpty()) {
            return pushdown.push(REMAINING, filter, scan);
        }
        if (result.get() instanceof FilterNode remaining) {
            return pushdown.push(REMAINING, remaining, (TableScanNode) remaining.getSource())
                    .or(() -> result);
        }
        return result;
    }

    private interface FilterPushdown
    {
        Optional<PlanNode> push(EnginePredicate enginePredicate, FilterNode filter, TableScanNode scan);
    }
}
