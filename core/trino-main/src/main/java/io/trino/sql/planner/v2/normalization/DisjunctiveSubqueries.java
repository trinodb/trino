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
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SimplePlanRewriter;
import io.trino.sql.planner.plan.UnionNode;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.spi.type.TypeUtils.isStructural;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.ir.IrUtils.extractDisjuncts;
import static io.trino.sql.planner.ExpressionSymbolInliner.inlineSymbols;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.v2.analysis.Correlations.findCorrelation;
import static io.trino.sql.planner.v2.analysis.Correlations.findCorrelationAtRoot;
import static java.util.Objects.requireNonNull;

/**
 * Looks up a row in several subqueries at once, if the query needs a match in any of them, and all compare the same
 * values of the row:
 * <pre> {@code
 * - Filter: has_web_sale OR has_catalog_sale
 *   - Apply: has_catalog_sale = EXISTS
 *     - Apply: has_web_sale = EXISTS
 *       - TableScan: customer
 *       - Filter: ws_customer = c_customer
 *         - TableScan: web_sales
 *     - Filter: cs_customer = c_customer
 *       - TableScan: catalog_sales
 * }
 * </pre>
 * becomes:
 * <pre> {@code
 * - InnerJoin: c_customer = customer
 *   - TableScan: customer
 *   - Aggregation[customer]
 *     - Union: customer = [ws_customer, cs_customer]
 *       - TableScan: web_sales
 *       - TableScan: catalog_sales
 * }
 * </pre>
 * Otherwise, each subquery would mark all rows, also those that no subquery has a match for. The search turns the join
 * into a semi join, which can filter the tables of the subqueries by the rows of the query, and the other way around.
 * <p>
 * Neither the outer condition nor a join tells a comparison with NULL from one without a match, so {@code IN} is the same
 * as {@code EXISTS} here.
 */
final class DisjunctiveSubqueries
{
    private DisjunctiveSubqueries() {}

    static PlanNode merge(PlanNode plan, NormalizationContext context)
    {
        return SimplePlanRewriter.rewriteWith(new Rewriter(context), plan);
    }

    private static class Rewriter
            extends SimplePlanRewriter<Void>
    {
        private final NormalizationContext context;

        private Rewriter(NormalizationContext context)
        {
            this.context = requireNonNull(context, "context is null");
        }

        @Override
        public PlanNode visitProject(ProjectNode node, RewriteContext<Void> context)
        {
            return mergeBelow(context.defaultRewrite(node));
        }

        @Override
        public PlanNode visitAggregation(AggregationNode node, RewriteContext<Void> context)
        {
            return mergeBelow(context.defaultRewrite(node));
        }

        @Override
        public PlanNode visitApply(ApplyNode node, RewriteContext<Void> context)
        {
            return node.replaceChildren(ImmutableList.of(context.rewrite(node.getInput()), rewriteUncorrelated(node.getSubquery(), node.getInput(), context)));
        }

        @Override
        public PlanNode visitCorrelatedJoin(CorrelatedJoinNode node, RewriteContext<Void> context)
        {
            return node.replaceChildren(ImmutableList.of(context.rewrite(node.getInput()), rewriteUncorrelated(node.getSubquery(), node.getInput(), context)));
        }

        /**
         * A subquery that depends on the query around it has to be unnested for each combination of the columns it reads, which
         * works best for the subqueries that it was written with.
         */
        private static PlanNode rewriteUncorrelated(PlanNode subquery, PlanNode input, RewriteContext<Void> context)
        {
            return findCorrelation(subquery, input.getOutputSymbols()).isEmpty() ? context.rewrite(subquery) : subquery;
        }

        /**
         * @param node a node that returns none of the columns of its source without reading them
         */
        private PlanNode mergeBelow(PlanNode node)
        {
            if (!(getOnlyElement(node.getSources()) instanceof FilterNode filter)) {
                return node;
            }
            Set<Symbol> usedAbove = findCorrelationAtRoot(node, ImmutableSet.copyOf(filter.getOutputSymbols()));
            PlanNode source = filter;
            boolean changed = false;
            while (source instanceof FilterNode current) {
                Optional<PlanNode> merged = merge(current, usedAbove);
                if (merged.isEmpty()) {
                    break;
                }
                source = merged.get();
                changed = true;
            }
            if (!changed) {
                return node;
            }
            return node.replaceChildren(ImmutableList.of(source));
        }

        private Optional<PlanNode> merge(FilterNode filter, Set<Symbol> usedAbove)
        {
            List<Expression> conjuncts = extractConjuncts(filter.getPredicate());
            for (Expression conjunct : conjuncts) {
                List<Expression> disjuncts = extractDisjuncts(conjunct);
                if (disjuncts.size() < 2 || !disjuncts.stream().allMatch(Reference.class::isInstance)) {
                    continue;
                }
                Set<Symbol> matches = disjuncts.stream()
                        .map(Symbol::from)
                        .collect(toImmutableSet());
                List<Expression> otherConjuncts = conjuncts.stream()
                        .filter(other -> !other.equals(conjunct))
                        .collect(toImmutableList());
                if (matches.stream().anyMatch(usedAbove::contains) || otherConjuncts.stream().anyMatch(other -> usesAny(other, matches))) {
                    continue;
                }
                Optional<PlanNode> source = merge(filter.getSource(), matches);
                if (source.isPresent()) {
                    return Optional.of(JoinGraph.filter(source.get(), otherConjuncts, context.idAllocator()));
                }
            }
            return Optional.empty();
        }

        /**
         * Keeps the rows of a plan that have a match in any of some subqueries.
         *
         * @param source projections and subqueries on top of each other
         * @param matches the columns that tell whether there is a match, which the result does not have
         */
        private Optional<PlanNode> merge(PlanNode source, Set<Symbol> matches)
        {
            // Find the subqueries, and compute what they compare from the columns below the last one of them
            List<PlanNode> nodesAbove = new ArrayList<>();
            List<Subquery> subqueries = new ArrayList<>();
            Set<Symbol> remaining = new HashSet<>(matches);
            PlanNode node = source;
            // The projections below can compute one of the values, or give two names to the same one
            while (!remaining.isEmpty() || (node instanceof ProjectNode && !compareSameValues(subqueries))) {
                switch (node) {
                    case ProjectNode project -> {
                        Set<Symbol> outputs = ImmutableSet.copyOf(remaining);
                        Set<Symbol> inputs = new HashSet<>();
                        Assignments.Builder otherAssignments = Assignments.builder();
                        for (Entry<Symbol, Expression> assignment : project.getAssignments().entrySet()) {
                            if (!outputs.contains(assignment.getKey())) {
                                otherAssignments.put(assignment);
                            }
                            else if (assignment.getValue() instanceof Reference reference) {
                                inputs.add(Symbol.from(reference));
                            }
                            else {
                                return Optional.empty();
                            }
                        }
                        if (otherAssignments.build().expressions().stream().anyMatch(expression -> usesAny(expression, inputs))) {
                            return Optional.empty();
                        }
                        for (int i = 0; i < subqueries.size(); i++) {
                            Optional<Subquery> subquery = subqueries.get(i).below(project.getAssignments(), context.expressions());
                            if (subquery.isEmpty()) {
                                return Optional.empty();
                            }
                            subqueries.set(i, subquery.get());
                        }
                        nodesAbove.add(new ProjectNode(project.getId(), project.getSource(), otherAssignments.build()));
                        remaining = inputs;
                        node = project.getSource();
                    }
                    // The values to compare have to come from below all of these subqueries
                    case ApplyNode apply when subqueries.stream().noneMatch(subquery -> subquery.comparesAny(apply.getSubqueryAssignments().keySet())) -> {
                        if (remaining.removeAll(apply.getSubqueryAssignments().keySet())) {
                            Optional<Subquery> subquery = matchSubquery(apply);
                            if (subquery.isEmpty()) {
                                return Optional.empty();
                            }
                            subqueries.add(subquery.get());
                        }
                        else if (readsAny(apply, remaining)) {
                            return Optional.empty();
                        }
                        else {
                            nodesAbove.add(apply);
                        }
                        node = apply.getInput();
                    }
                    default -> {
                        return Optional.empty();
                    }
                }
            }
            if (subqueries.size() < 2 || !compareSameValues(subqueries)) {
                return Optional.empty();
            }
            // Unlike a join, a semi join finds a row with a null field in a row with the same null
            if (subqueries.getFirst().keys().keySet().stream().anyMatch(value -> isStructural(value.type()))) {
                return Optional.empty();
            }

            PlanNode result = semiJoin(node, subqueries);
            for (PlanNode above : nodesAbove.reversed()) {
                result = switch (above) {
                    case ApplyNode apply -> apply.replaceChildren(ImmutableList.of(result, apply.getSubquery()));
                    default -> above.replaceChildren(ImmutableList.of(result));
                };
            }
            return Optional.of(result);
        }

        private static boolean compareSameValues(List<Subquery> subqueries)
        {
            return subqueries.stream()
                    .map(subquery -> subquery.keys().keySet())
                    .distinct()
                    .count() == 1;
        }

        private PlanNode semiJoin(PlanNode source, List<Subquery> subqueries)
        {
            List<Expression> values = ImmutableList.copyOf(subqueries.getFirst().keys().keySet());
            List<Symbol> keys = values.stream()
                    .map(value -> context.newSymbol("key", value.type()))
                    .collect(toImmutableList());
            ImmutableList.Builder<PlanNode> inputs = ImmutableList.builder();
            ImmutableListMultimap.Builder<Symbol, Symbol> outputToInputs = ImmutableListMultimap.builder();
            for (Subquery subquery : subqueries) {
                Map<Symbol, Expression> outputs = new LinkedHashMap<>();
                for (int i = 0; i < keys.size(); i++) {
                    Symbol key = context.newSymbol("key", keys.get(i).type());
                    outputs.put(key, subquery.keys().get(values.get(i)));
                    outputToInputs.put(keys.get(i), key);
                }
                inputs.add(subquery.rows().withOutputs(outputs).toPlan(context.idAllocator()));
            }
            PlanNode union = new UnionNode(context.nextId(), inputs.build(), outputToInputs.build(), keys);
            PlanNode distinctKeys = singleAggregation(context.nextId(), union, ImmutableMap.of(), singleGroupingSet(keys));

            Assignments.Builder sourceColumns = Assignments.builder().putIdentities(source.getOutputSymbols());
            ImmutableList.Builder<EquiJoinClause> clauses = ImmutableList.builder();
            for (int i = 0; i < keys.size(); i++) {
                Symbol value;
                if (values.get(i) instanceof Reference reference) {
                    value = Symbol.from(reference);
                }
                else {
                    value = context.newSymbol("value", values.get(i).type());
                    sourceColumns.put(value, values.get(i));
                }
                clauses.add(new EquiJoinClause(value, keys.get(i)));
            }
            return new JoinNode(
                    context.nextId(),
                    INNER,
                    new ProjectNode(context.nextId(), source, sourceColumns.build()),
                    distinctKeys,
                    clauses.build(),
                    source.getOutputSymbols(),
                    ImmutableList.of(),
                    false,
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty(),
                    ImmutableMap.of(),
                    Optional.empty());
        }

        private Optional<Subquery> matchSubquery(ApplyNode apply)
        {
            if (apply.getSubqueryAssignments().size() != 1) {
                return Optional.empty();
            }
            Set<Symbol> outerColumns = ImmutableSet.copyOf(apply.getInput().getOutputSymbols());
            JoinGraph rows = JoinGraph.flatten(apply.getSubquery());
            if (rows.leaves().stream().anyMatch(leaf -> !findCorrelation(leaf, outerColumns).isEmpty())) {
                return Optional.empty();
            }
            Map<Expression, Expression> keys = new LinkedHashMap<>();
            switch (getOnlyElement(apply.getSubqueryAssignments().values())) {
                case ApplyNode.Exists _ -> {}
                case ApplyNode.In(Symbol value, Symbol reference) -> keys.put(value.toSymbolReference(), rows.outputs().get(reference));
                case ApplyNode.QuantifiedComparison _ -> {
                    return Optional.empty();
                }
            }
            ImmutableList.Builder<Expression> ownPredicates = ImmutableList.builder();
            for (Expression predicate : rows.predicates()) {
                if (!usesAny(predicate, outerColumns)) {
                    ownPredicates.add(predicate);
                    continue;
                }
                if (!(matchComparison(predicate) instanceof Comparison comparison) || comparison.operator() != EQUAL) {
                    return Optional.empty();
                }
                Expression outer = comparison.left();
                Expression inner = comparison.right();
                if (usesAny(inner, outerColumns)) {
                    outer = comparison.right();
                    inner = comparison.left();
                }
                // The subquery can compare a value with several of its columns, which are not one key
                if (!outerColumns.containsAll(extractUnique(outer)) || usesAny(inner, outerColumns) || keys.putIfAbsent(outer, inner) != null) {
                    return Optional.empty();
                }
            }
            List<Expression> predicates = ownPredicates.build();
            if (keys.isEmpty() ||
                    keys.values().stream().anyMatch(key -> usesAny(key, outerColumns)) ||
                    !keys.keySet().stream().allMatch(DeterminismEvaluator::isDeterministic) ||
                    // A subquery does not run for rows that no row of the query matches
                    predicates.stream().anyMatch(context::mayFail) ||
                    keys.values().stream().anyMatch(context::mayFail) ||
                    // The query may not need the values, for example if the subquery is empty
                    keys.keySet().stream().anyMatch(context::mayFail)) {
                return Optional.empty();
            }
            return Optional.of(new Subquery(rows.withPredicates(predicates), keys));
        }
    }

    private static boolean usesAny(Expression expression, Set<Symbol> symbols)
    {
        return extractUnique(expression).stream().anyMatch(symbols::contains);
    }

    private static boolean readsAny(ApplyNode apply, Set<Symbol> symbols)
    {
        return apply.getCorrelation().stream().anyMatch(symbols::contains) ||
                !findCorrelationAtRoot(apply, symbols).isEmpty() ||
                !findCorrelation(apply.getSubquery(), symbols).isEmpty();
    }

    /**
     * A subquery that has a match for a row of the query if one of its own rows has the same keys.
     *
     * @param rows the rows of the subquery, without the comparisons with the query
     * @param keys the key of the subquery for each expression of the query that it is compared with
     */
    private record Subquery(JoinGraph rows, Map<Expression, Expression> keys)
    {
        private Subquery
        {
            requireNonNull(rows, "rows is null");
            keys = ImmutableMap.copyOf(keys);
        }

        boolean comparesAny(Set<Symbol> symbols)
        {
            return keys.keySet().stream().anyMatch(value -> usesAny(value, symbols));
        }

        /**
         * Compares the values in terms of the source of a projection, or returns empty if that is not possible.
         */
        Optional<Subquery> below(Assignments assignments, ExpressionPipeline expressions)
        {
            Map<Expression, Expression> newKeys = new LinkedHashMap<>();
            for (Entry<Expression, Expression> key : keys.entrySet()) {
                Expression value = expressions.simplify(inlineSymbols(assignments.assignments(), key.getKey()));
                if (!DeterminismEvaluator.isDeterministic(value) || newKeys.putIfAbsent(value, key.getValue()) != null) {
                    return Optional.empty();
                }
            }
            return Optional.of(new Subquery(rows, newKeys));
        }
    }
}
