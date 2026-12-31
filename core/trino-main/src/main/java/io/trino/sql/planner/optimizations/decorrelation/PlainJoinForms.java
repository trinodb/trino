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

package io.trino.sql.planner.optimizations.decorrelation;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import io.trino.spi.connector.SortOrder;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.iterative.Lookup;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.type.CharVarcharCoercion;
import io.trino.type.TypeCoercion;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.optimizations.decorrelation.CorrelatedSubqueryShapes.isDistinctOperator;
import static io.trino.sql.planner.optimizations.decorrelation.DependentJoinAlgebra.conditionAvailable;
import static io.trino.sql.planner.optimizations.decorrelation.DependentJoinAlgebra.reapplyPassingConditionInputs;
import static io.trino.sql.planner.optimizations.decorrelation.GroupConstantAnalysis.groupConstantSymbols;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

/// The single-join legacy-parity decorrelation forms: a filter-only LIMIT/TopN re-emitted below a
/// plain join when its grouping is equality-correlated, a dedup kept below (or restored above) a
/// LEFT join, a grouped aggregation below a LEFT join with group-constant key extension, and the
/// plain LEFT join for liftable correlation. These beat both the generic pushdown and the
/// magic-set on plan quality (no unique-id window, no input clone), so the rules try them first.
/// Each is decided by a walk of the subquery chain; a non-match returns empty.
public final class PlainJoinForms
{
    private final PlanNodeIdAllocator idAllocator;
    private final SymbolAllocator symbolAllocator;
    private final Lookup lookup;
    private final TypeCoercion typeCoercion;

    public PlainJoinForms(PlanNodeIdAllocator idAllocator, SymbolAllocator symbolAllocator, Lookup lookup, PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion)
    {
        this.idAllocator = requireNonNull(idAllocator, "idAllocator is null");
        this.symbolAllocator = requireNonNull(symbolAllocator, "symbolAllocator is null");
        this.lookup = requireNonNull(lookup, "lookup is null");
        requireNonNull(plannerContext, "plannerContext is null");
        this.typeCoercion = new TypeCoercion(plannerContext.getTypeManager()::getType, requireNonNull(charVarcharCoercion, "charVarcharCoercion is null"));
    }

    /// `LEFT JOIN LATERAL (SELECT DISTINCT …)` — a distinct operator over liftable filters,
    /// mirroring legacy `TransformCorrelatedDistinctAggregation*`: one LEFT join of the
    /// uniquely-tagged input on the lifted predicates, the dedup re-applied above it keyed by the
    /// input columns, the unique id, and its original keys (the null-extended row of an unmatched
    /// input survives as that row's single group), and the projections re-applied on top, evaluated
    /// only for matched rows. Returns empty when the shape doesn't match.
    public Optional<PlanNode> tryPlainLeftJoinDistinct(PlanNode input, PlanNode subquery, Set<Symbol> correlation)
    {
        List<ProjectNode> projections = new ArrayList<>();
        List<Expression> predicates = new ArrayList<>();
        AggregationNode distinctOperator = null;
        PlanNode node = lookup.resolve(subquery);
        findSource:
        while (true) {
            boolean beforeDistinct = distinctOperator == null;
            switch (node) {
                case ProjectNode project when beforeDistinct && predicates.isEmpty() -> {
                    projections.add(project);
                    node = lookup.resolve(project.getSource());
                }
                case AggregationNode aggregation when beforeDistinct
                        && predicates.isEmpty()
                        && isDistinctOperator(aggregation) -> {
                    distinctOperator = aggregation;
                    node = lookup.resolve(aggregation.getSource());
                }
                case FilterNode filter when !beforeDistinct -> {
                    predicates.add(filter.getPredicate());
                    node = lookup.resolve(filter.getSource());
                }
                default -> {
                    break findSource;
                }
            }
        }
        if (distinctOperator == null || definesAny(projections, input.getOutputSymbols())) {
            return Optional.empty();
        }
        PlanNode base = node;
        if (!Sets.intersection(SymbolsExtractor.extractUnique(base, lookup), correlation).isEmpty()) {
            return Optional.empty();
        }
        Expression condition = and(predicates);

        PlanNode taggedInput = new AssignUniqueId(idAllocator.getNextId(), input, symbolAllocator.newSymbol("unique", BIGINT));
        if (!conditionAvailable(condition, taggedInput, base)) {
            return Optional.empty();
        }
        Symbol matched = symbolAllocator.newSymbol("matched", BOOLEAN);
        PlanNode rightSide = new ProjectNode(
                idAllocator.getNextId(),
                base,
                Assignments.builder().putIdentities(base.getOutputSymbols()).put(matched, TRUE).build());
        PlanNode joined = new JoinNode(
                idAllocator.getNextId(),
                JoinType.LEFT,
                taggedInput,
                rightSide,
                ImmutableList.of(),
                taggedInput.getOutputSymbols(),
                rightSide.getOutputSymbols(),
                false,
                condition.equals(TRUE) ? Optional.empty() : Optional.of(condition),
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());

        List<Symbol> dedupKeys = ImmutableList.<Symbol>builder()
                .addAll(taggedInput.getOutputSymbols())
                .addAll(distinctOperator.getGroupingKeys())
                .add(matched)
                .build();
        PlanNode result = new AggregationNode(
                idAllocator.getNextId(),
                joined,
                ImmutableMap.of(),
                singleGroupingSet(dedupKeys),
                ImmutableList.of(),
                AggregationNode.Step.SINGLE,
                Optional.empty(),
                Optional.empty());
        return Optional.of(reapplyForMatchedRows(result, projections, input.getOutputSymbols(), distinctOperator.getOutputSymbols(), matched));
    }

    /// LATERAL `LIMIT`/`TopN` over filter-only correlation — the legacy parity form
    /// (`PlanNodeDecorrelator`'s limit handling): the limit is re-emitted below the join,
    /// grouped per outer row by the equality-correlated base columns (legacy's constant symbols) —
    /// a `RowNumberNode` with a per-partition row cap for `LIMIT`, a
    /// `TopNRankingNode` for an ordered `TopN` (the ordering stripped of the constant
    /// columns), or the plain node when there is nothing to partition by. Correlated conjuncts
    /// become the join condition (applied after the limit, gating whole groups since they only
    /// reference the partition columns and the input); uncorrelated conjuncts stay below the limit.
    /// Beyond legacy, this also covers non-constant `LIMIT 1` subqueries. Returns empty when
    /// the shape doesn't match or a correlated conjunct references a base column that is not
    /// group-constant — the magic-set (or the generic uid pushdown for INNER) handles those.
    public Optional<PlanNode> tryPlainJoinLimit(JoinType joinType, PlanNode input, PlanNode subquery, Set<Symbol> correlation)
    {
        List<ProjectNode> projectionsAboveLimit = new ArrayList<>();
        List<ProjectNode> projectionsBelowLimit = new ArrayList<>();
        List<Expression> correlatedPredicates = new ArrayList<>();
        List<Expression> uncorrelatedPredicates = new ArrayList<>();
        PlanNode limit = null;
        PlanNode node = lookup.resolve(subquery);
        findSource:
        while (true) {
            boolean beforeLimit = limit == null;
            switch (node) {
                case ProjectNode project when correlatedPredicates.isEmpty() && uncorrelatedPredicates.isEmpty() -> {
                    (limit == null ? projectionsAboveLimit : projectionsBelowLimit).add(project);
                    node = lookup.resolve(project.getSource());
                }
                case LimitNode limitNode when beforeLimit
                        && correlatedPredicates.isEmpty() && uncorrelatedPredicates.isEmpty()
                        && !limitNode.isWithTies() && limitNode.getCount() > 0 -> {
                    limit = limitNode;
                    node = lookup.resolve(limitNode.getSource());
                }
                case TopNNode topN when beforeLimit
                        && correlatedPredicates.isEmpty() && uncorrelatedPredicates.isEmpty()
                        && topN.getCount() > 0 -> {
                    limit = topN;
                    node = lookup.resolve(topN.getSource());
                }
                case FilterNode filter when !beforeLimit -> {
                    // A filter above the limit would have to stay above it; only the below-limit shape
                    // (the planner's WHERE placement) is handled here.
                    for (Expression conjunct : extractConjuncts(filter.getPredicate())) {
                        boolean correlated = !Sets.intersection(SymbolsExtractor.extractUnique(conjunct), correlation).isEmpty();
                        (correlated ? correlatedPredicates : uncorrelatedPredicates).add(conjunct);
                    }
                    node = lookup.resolve(filter.getSource());
                }
                default -> {
                    break findSource;
                }
            }
        }
        if (limit == null) {
            return Optional.empty();
        }
        PlanNode base = node;
        if (!Sets.intersection(SymbolsExtractor.extractUnique(base, lookup), correlation).isEmpty()) {
            return Optional.empty();
        }
        if (Stream.concat(projectionsAboveLimit.stream(), projectionsBelowLimit.stream())
                .flatMap(projection -> projection.getAssignments().expressions().stream())
                .anyMatch(expression -> !Sets.intersection(SymbolsExtractor.extractUnique(expression), correlation).isEmpty())) {
            return Optional.empty();
        }

        Expression condition = and(correlatedPredicates);
        // The correlated predicate becomes the join condition, applied in the ON above the bound —
        // once per (outer row, surviving group) rather than once per base row before the limit. For
        // a non-deterministic predicate those sampling granularities differ (e.g. `random() < t.p
        // LIMIT 1` produces a row with a different probability), so decline and let the generic
        // pushdown, which keeps the predicate below the per-outer-row bound, handle it.
        if (!DeterminismEvaluator.isDeterministic(condition)) {
            return Optional.empty();
        }
        Set<Symbol> conditionInputs = SymbolsExtractor.extractUnique(condition);

        PlanNode below = base;
        if (!uncorrelatedPredicates.isEmpty()) {
            below = new FilterNode(
                    idAllocator.getNextId(),
                    below,
                    and(uncorrelatedPredicates));
        }
        below = reapplyPassingConditionInputs(idAllocator, below, projectionsBelowLimit, conditionInputs);

        // The per-outer-row grouping of the limit is given by the base columns the join condition
        // uses; the condition then gates whole groups, so limiting before it is sound — but only
        // when each such column is group-constant (equality-correlated).
        ImmutableList.Builder<Symbol> partitionBuilder = ImmutableList.builder();
        for (Symbol symbol : below.getOutputSymbols()) {
            if (conditionInputs.contains(symbol)) {
                partitionBuilder.add(symbol);
            }
        }
        List<Symbol> partition = partitionBuilder.build();
        if (!groupConstantSymbols(condition, ImmutableSet.copyOf(below.getOutputSymbols()), typeCoercion).containsAll(partition)) {
            return Optional.empty();
        }

        PlanNode limited;
        long count = limit instanceof LimitNode limitNode ? limitNode.getCount() : ((TopNNode) limit).getCount();
        if (partition.isEmpty()) {
            // Nothing to partition by — the condition references only input columns and gates
            // whole (global) groups; keep the original bounding node below the join.
            limited = limit instanceof LimitNode
                    ? new LimitNode(idAllocator.getNextId(), below, count, false)
                    : new TopNNode(idAllocator.getNextId(), below, count, ((TopNNode) limit).getOrderingScheme(), TopNNode.Step.SINGLE);
        }
        else {
            if (count > Integer.MAX_VALUE) {
                return Optional.empty();
            }
            Optional<OrderingScheme> ordering = limit instanceof TopNNode topN
                    ? stripConstantOrdering(topN.getOrderingScheme(), ImmutableSet.copyOf(partition), correlation)
                    : Optional.empty();
            if (ordering.isPresent()) {
                limited = new TopNRankingNode(
                        idAllocator.getNextId(),
                        below,
                        new DataOrganizationSpecification(partition, ordering),
                        TopNRankingNode.RankingType.ROW_NUMBER,
                        symbolAllocator.newSymbol("ranking", BIGINT),
                        toIntExact(count),
                        false);
            }
            else {
                limited = new RowNumberNode(
                        idAllocator.getNextId(),
                        below,
                        partition,
                        false,
                        symbolAllocator.newSymbol("row_number", BIGINT),
                        Optional.of(toIntExact(count)));
            }
        }

        PlanNode rightSide = reapplyPassingConditionInputs(idAllocator, limited, projectionsAboveLimit, conditionInputs);
        if (!conditionAvailable(condition, input, rightSide)) {
            return Optional.empty();
        }
        return Optional.of(new JoinNode(
                idAllocator.getNextId(),
                joinType,
                input,
                rightSide,
                ImmutableList.of(),
                input.getOutputSymbols(),
                rightSide.getOutputSymbols(),
                false,
                condition.equals(TRUE) ? Optional.empty() : Optional.of(condition),
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty()));
    }

    /// Drops the partition (group-constant) and correlation symbols from a TopN ordering — they
    /// are constant within each group, so they do not order anything there. Empty result means the
    /// per-group order is irrelevant and a plain row cap suffices.
    private static Optional<OrderingScheme> stripConstantOrdering(OrderingScheme orderingScheme, Set<Symbol> partition, Set<Symbol> correlation)
    {
        ImmutableList.Builder<Symbol> orderBy = ImmutableList.builder();
        ImmutableMap.Builder<Symbol, SortOrder> orderings = ImmutableMap.builder();
        for (Symbol symbol : orderingScheme.orderBy()) {
            if (!partition.contains(symbol) && !correlation.contains(symbol)) {
                orderBy.add(symbol);
                orderings.put(symbol, orderingScheme.ordering(symbol));
            }
        }
        List<Symbol> symbols = orderBy.build();
        if (symbols.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new OrderingScheme(symbols, orderings.buildOrThrow()));
    }

    /// Decorrelates a LEFT dependent join to a plain LEFT join when the subquery is
    /// `π*(σ*(B))` with `B` correlation-free — i.e. the correlation appears only in
    /// liftable filter predicates (which become the join's ON condition) and projections. NULL
    /// correlation and duplicate outer rows are handled by the join itself (an unsatisfiable
    /// predicate null-extends; each outer row is matched independently), so no
    /// `IS NOT DISTINCT FROM` join-back or distinct set is needed.
    ///
    /// Correlation-free projections stay below the join on the null-supplying side, where the join
    /// null-extends them naturally (so constants and input-independent expressions come out NULL
    /// for unmatched rows, matching the empty subquery). A correlated suffix of the projection
    /// chain is lifted above the join, where the input columns are in scope, and evaluated only for
    /// matched rows. Returns empty when the correlation reaches below the filters (e.g. into an
    /// aggregation).
    public Optional<PlanNode> tryPlainLeftJoin(PlanNode input, PlanNode subquery, Set<Symbol> correlation)
    {
        List<ProjectNode> projections = new ArrayList<>();
        List<Expression> predicates = new ArrayList<>();
        PlanNode node = lookup.resolve(subquery);
        findSource:
        while (true) {
            // Collect leading projections (above all filters) and the filter predicates beneath them.
            switch (node) {
                case ProjectNode project when predicates.isEmpty() -> {
                    projections.add(project);
                    node = lookup.resolve(project.getSource());
                }
                case FilterNode filter -> {
                    predicates.add(filter.getPredicate());
                    node = lookup.resolve(filter.getSource());
                }
                default -> {
                    break findSource;
                }
            }
        }
        PlanNode base = node;
        if (!Sets.intersection(SymbolsExtractor.extractUnique(base, lookup), correlation).isEmpty()) {
            return Optional.empty();
        }

        // Split the chain (outermost first in `projections`) at the outermost correlated
        // projection: everything at or below it must respect nesting, so the correlation-free
        // SUFFIX of the chain (the innermost part) goes below the join and the rest is lifted.
        int firstLifted = 0;
        for (int i = 0; i < projections.size(); i++) {
            boolean correlated = projections.get(i).getAssignments().expressions().stream()
                    .anyMatch(expression -> !Sets.intersection(SymbolsExtractor.extractUnique(expression), correlation).isEmpty());
            if (correlated) {
                firstLifted = i + 1;
            }
        }
        List<ProjectNode> lifted = projections.subList(0, firstLifted);
        List<ProjectNode> kept = projections.subList(firstLifted, projections.size());
        if (definesAny(lifted, input.getOutputSymbols())) {
            return Optional.empty();
        }

        // Only the correlated conjuncts move into the join. The others stay in a filter in place,
        // so a nondeterministic one isn't evaluated on rows that the filter removes before it.
        List<Expression> correlatedPredicates = new ArrayList<>();
        List<Expression> uncorrelatedPredicates = new ArrayList<>();
        for (Expression conjunct : extractConjuncts(and(predicates))) {
            boolean correlated = !Sets.intersection(SymbolsExtractor.extractUnique(conjunct), correlation).isEmpty();
            (correlated ? correlatedPredicates : uncorrelatedPredicates).add(conjunct);
        }
        if (!uncorrelatedPredicates.isEmpty()) {
            base = new FilterNode(idAllocator.getNextId(), base, and(uncorrelatedPredicates));
        }

        Expression condition = and(correlatedPredicates);
        Set<Symbol> conditionInputs = SymbolsExtractor.extractUnique(condition);
        PlanNode rightSide = reapplyPassingConditionInputs(idAllocator, base, kept, conditionInputs);

        if (!conditionAvailable(condition, input, rightSide)) {
            return Optional.empty();
        }
        List<Symbol> nullExtended = rightSide.getOutputSymbols();
        Symbol matched = symbolAllocator.newSymbol("matched", BOOLEAN);
        if (!lifted.isEmpty()) {
            rightSide = new ProjectNode(
                    idAllocator.getNextId(),
                    rightSide,
                    Assignments.builder().putIdentities(rightSide.getOutputSymbols()).put(matched, TRUE).build());
        }
        PlanNode result = new JoinNode(
                idAllocator.getNextId(),
                JoinType.LEFT,
                input,
                rightSide,
                ImmutableList.of(),
                input.getOutputSymbols(),
                rightSide.getOutputSymbols(),
                false,
                condition.equals(TRUE) ? Optional.empty() : Optional.of(condition),
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());

        return Optional.of(reapplyForMatchedRows(result, lifted, input.getOutputSymbols(), nullExtended, matched));
    }

    /// Whether a projection outputs an input column, which it would replace above the join.
    private static boolean definesAny(List<ProjectNode> projections, List<Symbol> inputSymbols)
    {
        return projections.stream()
                .anyMatch(projection -> inputSymbols.stream().anyMatch(projection.getOutputSymbols()::contains));
    }

    /// Re-applies projections of the subquery above a LEFT join (innermost first), passing the input
    /// columns through. An unmatched input row must get NULL for every subquery column, as the
    /// subquery produces no row for it. A reference to a column the join null-extends already does,
    /// and every other assignment is evaluated only when `matched` is set, so it is also not
    /// evaluated for unmatched rows, where it could fail.
    private PlanNode reapplyForMatchedRows(PlanNode source, List<ProjectNode> projections, List<Symbol> inputSymbols, List<Symbol> nullExtended, Symbol matched)
    {
        PlanNode result = source;
        Set<Symbol> nullExtendedSymbols = new HashSet<>(nullExtended);
        for (int i = projections.size() - 1; i >= 0; i--) {
            Assignments assignments = projections.get(i).getAssignments();
            Assignments.Builder augmented = Assignments.builder();
            assignments.forEach((symbol, expression) -> {
                if (expression instanceof Reference reference && nullExtendedSymbols.contains(Symbol.from(reference))) {
                    augmented.put(symbol, expression);
                }
                else {
                    augmented.put(symbol, ifExpression(new IsNull(matched.toSymbolReference()), new Constant(symbol.type(), null), expression));
                }
            });
            for (Symbol symbol : inputSymbols) {
                if (!assignments.outputs().contains(symbol)) {
                    augmented.putIdentity(symbol);
                }
            }
            if (!assignments.outputs().contains(matched)) {
                augmented.putIdentity(matched);
            }
            nullExtendedSymbols.addAll(assignments.outputs());
            result = new ProjectNode(idAllocator.getNextId(), result, augmented.build());
        }
        return result;
    }

    /// A grouped aggregation over liftable filters, below a LEFT join — the form legacy reaches
    /// for a filter-only-correlated grouped subquery body (e.g. a scalar
    /// `(SELECT count(DISTINCT x) … GROUP BY y)`): the whole chain stays on the
    /// null-supplying side, with the aggregation's grouping keys — and an inner dedup's, when
    /// `count(DISTINCT …)` planned one — extended by the equality-pinned condition columns.
    /// Per outer row the join then selects exactly the groups whose pinned columns match, which is
    /// the original filter-then-group semantics; group-constancy is what makes the global grouping
    /// split coincide with the per-outer-row one. Everything below the join null-extends naturally
    /// for unmatched rows. Returns empty when the shape doesn't match or a condition column is not
    /// group-constant.
    public Optional<PlanNode> tryGroupedAggregationLeftJoin(PlanNode input, PlanNode body, Set<Symbol> correlation)
    {
        List<ProjectNode> projectionsAboveAggregation = new ArrayList<>();
        List<ProjectNode> projectionsBelowAggregation = new ArrayList<>();
        List<ProjectNode> projectionsBelowDistinct = new ArrayList<>();
        AggregationNode groupedAggregation = null;
        AggregationNode distinctOperator = null;
        List<Expression> correlatedPredicates = new ArrayList<>();
        List<Expression> uncorrelatedPredicates = new ArrayList<>();
        PlanNode node = lookup.resolve(body);
        findSource:
        while (true) {
            boolean beforeGroupedAggregation = groupedAggregation == null;
            boolean beforeDistinct = distinctOperator == null;
            switch (node) {
                case ProjectNode project when correlatedPredicates.isEmpty() && uncorrelatedPredicates.isEmpty()
                        && project.getAssignments().expressions().stream()
                        .allMatch(expression -> Sets.intersection(SymbolsExtractor.extractUnique(expression), correlation).isEmpty()) -> {
                    if (groupedAggregation == null) {
                        projectionsAboveAggregation.add(project);
                    }
                    else if (distinctOperator == null) {
                        projectionsBelowAggregation.add(project);
                    }
                    else {
                        projectionsBelowDistinct.add(project);
                    }
                    node = lookup.resolve(project.getSource());
                }
                case AggregationNode aggregation when beforeGroupedAggregation
                        && beforeDistinct
                        && correlatedPredicates.isEmpty() && uncorrelatedPredicates.isEmpty()
                        && !aggregation.getAggregations().isEmpty()
                        && aggregation.getStep() == AggregationNode.Step.SINGLE
                        && aggregation.getGroupingSetCount() == 1
                        && aggregation.hasNonEmptyGroupingSet()
                        && Sets.intersection(SymbolsExtractor.extractUniqueNonRecursive(aggregation), correlation).isEmpty() -> {
                    groupedAggregation = aggregation;
                    node = lookup.resolve(aggregation.getSource());
                }
                case AggregationNode distinct when !beforeGroupedAggregation
                        && beforeDistinct
                        && correlatedPredicates.isEmpty() && uncorrelatedPredicates.isEmpty()
                        && isDistinctOperator(distinct) -> {
                    distinctOperator = distinct;
                    node = lookup.resolve(distinct.getSource());
                }
                case FilterNode filter when !beforeGroupedAggregation -> {
                    for (Expression conjunct : extractConjuncts(filter.getPredicate())) {
                        boolean correlated = !Sets.intersection(SymbolsExtractor.extractUnique(conjunct), correlation).isEmpty();
                        (correlated ? correlatedPredicates : uncorrelatedPredicates).add(conjunct);
                    }
                    node = lookup.resolve(filter.getSource());
                }
                default -> {
                    break findSource;
                }
            }
        }
        if (groupedAggregation == null || correlatedPredicates.isEmpty()) {
            return Optional.empty();
        }
        PlanNode base = node;
        if (!Sets.intersection(SymbolsExtractor.extractUnique(base, lookup), correlation).isEmpty()) {
            return Optional.empty();
        }

        Expression condition = and(correlatedPredicates);
        Set<Symbol> conditionInputs = SymbolsExtractor.extractUnique(condition);

        PlanNode build = base;
        if (!uncorrelatedPredicates.isEmpty()) {
            build = new FilterNode(
                    idAllocator.getNextId(),
                    build,
                    and(uncorrelatedPredicates));
        }
        ImmutableList.Builder<Symbol> pinnedBuilder = ImmutableList.builder();
        for (Symbol symbol : build.getOutputSymbols()) {
            if (conditionInputs.contains(symbol)) {
                pinnedBuilder.add(symbol);
            }
        }
        List<Symbol> pinned = pinnedBuilder.build();
        if (pinned.isEmpty()
                || !groupConstantSymbols(condition, ImmutableSet.copyOf(build.getOutputSymbols()), typeCoercion).containsAll(pinned)) {
            // Not group-constant (e.g. an inequality-correlated predicate). When the correlated
            // predicate references only the aggregation's grouping keys, it commutes above the
            // aggregation — filtering before vs. after grouping coincides for columns constant
            // within a group — so the aggregation runs correlation-free below a plain LEFT join
            // with the predicate (equality OR inequality) lifted into the ON. The commute holds
            // only for a deterministic predicate: lifting it into the ON evaluates it once per
            // group rather than once per input row, so a non-deterministic conjunct (over grouping
            // keys) declines here and rides the magic-set, which preserves per-row evaluation.
            // (The group-constant equality path below does NOT apply this check — it lifts the whole
            // condition, a non-deterministic conjunct included, into the ON and keeps legacy's
            // per-group evaluation. That asymmetry is intentional parity, not an oversight: gating
            // it would only reroute to the magic-set's per-distinct-value sampling, no more correct
            // for a non-deterministic predicate, at a plan-quality cost for shapes legacy handled.)
            // Clone-free and uid-free: the input rides the join's probe side (duplicate outer rows
            // stay distinct), and an outer row with no matching group null-extends the aggregates to
            // NULL — the correct value for a grouped aggregation over an empty per-outer-row source
            // (which yields no row, unlike a global aggregate). Mirrors legacy's PlanNodeDecorrelator
            // lifting the predicate above the group. A count(DISTINCT) inner dedup is fine — its
            // keys include the grouping keys, so the predicate commutes above it too; a
            // below-aggregation projection declines (it could reintroduce non-key column
            // dependence). Crucially this is also what keeps a chain of such subqueries linear:
            // staying clone-free avoids the magic-set's input clone, whose duplication compounds
            // exponentially down a chain of correlated joins.
            if (!projectionsBelowAggregation.isEmpty()
                    || !projectionsBelowDistinct.isEmpty()
                    || !groupedAggregation.getGroupingKeys().containsAll(pinned)
                    || !DeterminismEvaluator.isDeterministic(condition)) {
                return Optional.empty();
            }
            PlanNode belowAggregation = build;
            if (distinctOperator != null) {
                belowAggregation = new AggregationNode(
                        idAllocator.getNextId(),
                        belowAggregation,
                        ImmutableMap.of(),
                        singleGroupingSet(distinctOperator.getGroupingKeys()),
                        ImmutableList.of(),
                        AggregationNode.Step.SINGLE,
                        Optional.empty(),
                        Optional.empty());
            }
            PlanNode aggregatedBelow = new AggregationNode(
                    idAllocator.getNextId(),
                    belowAggregation,
                    groupedAggregation.getAggregations(),
                    singleGroupingSet(groupedAggregation.getGroupingKeys()),
                    ImmutableList.of(),
                    AggregationNode.Step.SINGLE,
                    Optional.empty(),
                    Optional.empty());
            aggregatedBelow = reapplyPassingConditionInputs(idAllocator, aggregatedBelow, projectionsAboveAggregation, conditionInputs);
            if (!conditionAvailable(condition, input, aggregatedBelow)) {
                return Optional.empty();
            }
            return Optional.of(new JoinNode(
                    idAllocator.getNextId(),
                    JoinType.LEFT,
                    input,
                    aggregatedBelow,
                    ImmutableList.of(),
                    input.getOutputSymbols(),
                    aggregatedBelow.getOutputSymbols(),
                    false,
                    Optional.of(condition),
                    Optional.empty(),
                    Optional.empty(),
                    ImmutableMap.of(),
                    Optional.empty()));
        }

        if (distinctOperator != null) {
            build = reapplyPassingConditionInputs(idAllocator, build, projectionsBelowDistinct, conditionInputs);
            ImmutableList.Builder<Symbol> dedupKeys = ImmutableList.<Symbol>builder()
                    .addAll(distinctOperator.getGroupingKeys());
            for (Symbol symbol : pinned) {
                if (!distinctOperator.getGroupingKeys().contains(symbol)) {
                    dedupKeys.add(symbol);
                }
            }
            build = new AggregationNode(
                    idAllocator.getNextId(),
                    build,
                    ImmutableMap.of(),
                    singleGroupingSet(dedupKeys.build()),
                    ImmutableList.of(),
                    AggregationNode.Step.SINGLE,
                    Optional.empty(),
                    Optional.empty());
        }
        build = reapplyPassingConditionInputs(idAllocator, build, projectionsBelowAggregation, conditionInputs);
        ImmutableList.Builder<Symbol> aggregationKeys = ImmutableList.<Symbol>builder()
                .addAll(groupedAggregation.getGroupingKeys());
        for (Symbol symbol : pinned) {
            if (!groupedAggregation.getGroupingKeys().contains(symbol)) {
                aggregationKeys.add(symbol);
            }
        }
        build = new AggregationNode(
                idAllocator.getNextId(),
                build,
                groupedAggregation.getAggregations(),
                singleGroupingSet(aggregationKeys.build()),
                ImmutableList.of(),
                AggregationNode.Step.SINGLE,
                Optional.empty(),
                Optional.empty());
        build = reapplyPassingConditionInputs(idAllocator, build, projectionsAboveAggregation, conditionInputs);
        if (!conditionAvailable(condition, input, build)) {
            return Optional.empty();
        }

        return Optional.of(new JoinNode(
                idAllocator.getNextId(),
                JoinType.LEFT,
                input,
                build,
                ImmutableList.of(),
                input.getOutputSymbols(),
                build.getOutputSymbols(),
                false,
                Optional.of(condition),
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty()));
    }
}
