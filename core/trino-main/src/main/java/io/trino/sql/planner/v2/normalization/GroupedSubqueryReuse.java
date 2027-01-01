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
import com.google.common.collect.Sets;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.type.RealType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SimplePlanRewriter;
import io.trino.sql.planner.v2.normalization.LeafMatcher.LeafMatch;
import io.trino.type.CharVarcharCoercion;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.metadata.GlobalFunctionCatalog.isBuiltinFunctionName;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TypeUtils.isStructural;
import static io.trino.sql.planner.ExpressionSymbolInliner.inlineSymbols;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.v2.analysis.ValueIdentity.areEqualValuesIdentical;
import static io.trino.sql.planner.v2.normalization.JoinGraph.equalColumns;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

/**
 * Aggregates the groups of a subquery instead of the rows that the subquery has grouped already. A query that filters the
 * keys of a table by an aggregation of the same table, and then aggregates the table itself, reads it twice. When both
 * read the same rows, each group of the subquery has the aggregations of all the rows of the outer query with its key:
 * <pre> {@code
 * - Aggregation[name, orderkey]: sum(quantity)
 *   - InnerJoin: orderkey = orderkey_1
 *     - InnerJoin: orderkey = orderkey_2
 *       - TableScan: orders
 *       - Aggregation[orderkey_2]
 *         - Filter: total > 300
 *           - Aggregation[orderkey_2]: total = sum(quantity_2)
 *             - TableScan: lineitem
 *     - TableScan: lineitem
 * }
 * </pre>
 * becomes:
 * <pre> {@code
 * - Aggregation[name, orderkey]: sum(total)
 *   - InnerJoin: orderkey = orderkey_2
 *     - TableScan: orders
 *     - Filter: total > 300
 *       - Aggregation[orderkey_2]: total = sum(quantity_2)
 *         - TableScan: lineitem
 * }
 * </pre>
 * The other tables repeat a group as often as they repeated each of its rows, so they may have duplicates. The outer
 * query must not use any column of the table other than the keys of the subquery and what it aggregates, and the subquery
 * must have computed all of these aggregations.
 */
final class GroupedSubqueryReuse
{
    private GroupedSubqueryReuse() {}

    static PlanNode apply(PlanNode plan, PlanSimplifier simplifier, NormalizationContext context)
    {
        Rewriter rewriter = new Rewriter(context);
        PlanNode result = SimplePlanRewriter.rewriteWith(rewriter, plan);
        if (!rewriter.changed) {
            return plan;
        }
        result = PredicatePlacement.placePredicates(result, simplifier, context);
        return ColumnPruner.pruneColumns(result, context);
    }

    private static class Rewriter
            extends SimplePlanRewriter<Void>
    {
        private final NormalizationContext context;
        private final LeafMatcher leafMatcher;
        private final CharVarcharCoercion charVarcharCoercion;
        private boolean changed;

        private Rewriter(NormalizationContext context)
        {
            this.context = requireNonNull(context, "context is null");
            this.leafMatcher = new LeafMatcher(context);
            this.charVarcharCoercion = getCharVarcharCoercion(context.session());
        }

        @Override
        public PlanNode visitAggregation(AggregationNode node, RewriteContext<Void> context)
        {
            AggregationNode aggregation = (AggregationNode) context.defaultRewrite(node);
            Optional<PlanNode> result = rewrite(aggregation);
            if (result.isPresent()) {
                changed = true;
                return result.get();
            }
            return aggregation;
        }

        private Optional<PlanNode> rewrite(AggregationNode aggregation)
        {
            if (!isPlain(aggregation) || aggregation.getAggregations().values().stream().anyMatch(function -> function.getFilter().isPresent() || function.getMask().isPresent() || function.getOrderingScheme().isPresent())) {
                return Optional.empty();
            }
            JoinGraph outer = JoinGraph.flatten(aggregation.getSource());
            if (outer.leaves().size() < 2) {
                return Optional.empty();
            }
            for (int subqueryLeaf = 0; subqueryLeaf < outer.leaves().size(); subqueryLeaf++) {
                Optional<GroupedSubquery> subquery = GroupedSubquery.match(outer.leaves().get(subqueryLeaf));
                if (subquery.isEmpty()) {
                    continue;
                }
                for (int tableLeaf = 0; tableLeaf < outer.leaves().size(); tableLeaf++) {
                    if (tableLeaf == subqueryLeaf) {
                        continue;
                    }
                    PlanNode table = outer.leaves().get(tableLeaf);
                    Optional<LeafMatch> match = leafMatcher.match(getOnlyElement(subquery.get().source().leaves()), table);
                    if (match.isPresent()) {
                        Optional<PlanNode> result = new Candidate(aggregation, outer, subquery.get(), subqueryLeaf, tableLeaf, match.get().columns()).rewrite();
                        if (result.isPresent()) {
                            return result;
                        }
                    }
                }
            }
            return Optional.empty();
        }

        /**
         * A table of the outer query that has the same rows as the table of a subquery.
         */
        private class Candidate
        {
            private final AggregationNode aggregation;
            private final JoinGraph outer;
            private final GroupedSubquery subquery;
            private final int subqueryLeaf;
            private final int tableLeaf;
            private final Set<Symbol> tableColumns;
            private final SymbolMapper toTable;
            // The predicates of the subquery, in terms of the columns of the table
            private final Set<Expression> subqueryPredicates;
            // The columns of the table and of the subquery, in terms of the aggregation of the subquery
            private final Map<Symbol, Expression> replacements;

            /**
             * @param columns the column of the table for each column that the subquery reads
             */
            private Candidate(AggregationNode aggregation, JoinGraph outer, GroupedSubquery subquery, int subqueryLeaf, int tableLeaf, Map<Symbol, Symbol> columns)
            {
                this.aggregation = aggregation;
                this.outer = outer;
                this.subquery = subquery;
                this.subqueryLeaf = subqueryLeaf;
                this.tableLeaf = tableLeaf;
                this.tableColumns = ImmutableSet.copyOf(outer.leaves().get(tableLeaf).getOutputSymbols());
                // Arguments of lambda expressions are not columns
                this.toTable = new SymbolMapper(symbol -> columns.getOrDefault(symbol, symbol));
                this.subqueryPredicates = subquery.source().predicates().stream()
                        .map(toTable::map)
                        .collect(toImmutableSet());
                this.replacements = new HashMap<>(subquery.outputs());
            }

            private Optional<PlanNode> rewrite()
            {
                if (!matchKeys() || !matchPredicates()) {
                    return Optional.empty();
                }

                if (!outer.clauses().stream().allMatch(clause -> isReplaceable(clause.getLeft().toSymbolReference()) && isReplaceable(clause.getRight().toSymbolReference()))) {
                    return Optional.empty();
                }
                // The rows of the subquery pass its own predicates
                Set<Expression> predicates = Sets.difference(ImmutableSet.copyOf(outer.predicates()), subqueryPredicates);
                if (!predicates.stream().allMatch(this::isReplaceable)) {
                    return Optional.empty();
                }

                // The keys and the arguments of the outer aggregation
                Map<Symbol, Expression> columns = new LinkedHashMap<>();
                for (Symbol key : aggregation.getGroupingKeys()) {
                    if (!addColumn(columns, key)) {
                        return Optional.empty();
                    }
                }
                ImmutableMap.Builder<Symbol, Aggregation> aggregations = ImmutableMap.builder();
                Map<Symbol, Expression> results = new LinkedHashMap<>();
                aggregation.getGroupingKeys().forEach(key -> results.put(key, key.toSymbolReference()));
                for (Entry<Symbol, Aggregation> entry : aggregation.getAggregations().entrySet()) {
                    Symbol output = entry.getKey();
                    Aggregation function = entry.getValue();
                    results.put(output, output.toSymbolReference());
                    if (isDuplicateInsensitive(function) && extractUnique(function.getArguments()).stream().allMatch(argument -> addColumn(columns, argument))) {
                        aggregations.put(output, function);
                        continue;
                    }
                    Optional<Symbol> partial = findAggregation(function);
                    if (partial.isEmpty()) {
                        return Optional.empty();
                    }
                    Optional<ResolvedFunction> combine = combineFunction(function.getResolvedFunction(), partial.get().type());
                    if (combine.isEmpty()) {
                        return Optional.empty();
                    }
                    columns.put(partial.get(), partial.get().toSymbolReference());
                    Aggregation combined = new Aggregation(combine.get(), ImmutableList.of(partial.get().toSymbolReference()), false, Optional.empty(), Optional.empty(), Optional.empty());
                    if (aggregation.getGroupingKeys().isEmpty() && isCount(function.getResolvedFunction())) {
                        // The sum of no counts is null
                        Symbol sum = context.newSymbol(output.name(), output.type());
                        aggregations.put(sum, combined);
                        results.put(output, new Coalesce(sum.toSymbolReference(), new Constant(BIGINT, 0L)));
                    }
                    else {
                        aggregations.put(output, combined);
                    }
                }

                List<PlanNode> leaves = new ArrayList<>(outer.leaves());
                leaves.set(subqueryLeaf, JoinGraph.filter(subquery.aggregation(), subquery.predicates(), context.idAllocator()));
                leaves.remove(tableLeaf);
                PlanNode result = AggregationNode.builderFrom(aggregation)
                        .setSource(outer.replaceLeaves(leaves, predicates, columns, replacements, context).toPlan(context.idAllocator()))
                        .setAggregations(aggregations.buildOrThrow())
                        .build();
                return Optional.of(new ProjectNode(context.nextId(), result, new Assignments(results)));
            }

            /**
             * Finds the columns of the table that have the keys of the subquery, all of which the query must join with the
             * keys. Then each row of the table that the join keeps is one of the rows of the group it is joined with.
             */
            private boolean matchKeys()
            {
                for (Symbol key : subquery.aggregation().getGroupingKeys()) {
                    if (!(subquery.source().outputs().get(key) instanceof Reference reference)) {
                        return false;
                    }
                    Symbol column = toTable.map(Symbol.from(reference));
                    if (!tableColumns.contains(column) || !areEqualValuesIdentical(column.type()) || isStructural(column.type())) {
                        return false;
                    }
                    Set<Symbol> equalColumns = equalColumns(ImmutableList.of(column), outer.clauses());
                    if (subquery.outputs().entrySet().stream().noneMatch(output -> output.getValue().equals(key.toSymbolReference()) && equalColumns.contains(output.getKey()))) {
                        return false;
                    }
                    replacements.put(column, key.toSymbolReference());
                }
                return true;
            }

            /**
             * Checks that the outer query and the subquery select the same rows of the table. One of them can have a predicate
             * on the keys that the other does not have, because the join only keeps the keys that both have.
             */
            private boolean matchPredicates()
            {
                Set<Expression> tablePredicates = outer.predicates().stream()
                        .filter(predicate -> tableColumns.containsAll(extractUnique(predicate)))
                        .collect(toImmutableSet());
                return Sets.symmetricDifference(subqueryPredicates, tablePredicates).stream()
                        .allMatch(predicate -> tableColumns.containsAll(extractUnique(predicate)) && isReplaceable(predicate));
            }

            private boolean addColumn(Map<Symbol, Expression> columns, Symbol symbol)
            {
                Expression value = outer.outputs().get(symbol);
                if (value == null || !isReplaceable(value)) {
                    return false;
                }
                columns.put(symbol, value);
                return true;
            }

            /**
             * Returns whether an expression uses no column that only the rows of the table have
             */
            private boolean isReplaceable(Expression expression)
            {
                return extractUnique(expression).stream().allMatch(symbol -> replacements.containsKey(symbol) || !tableColumns.contains(symbol));
            }

            private Optional<Symbol> findAggregation(Aggregation function)
            {
                if (function.isDistinct() || !function.getArguments().stream().allMatch(argument -> tableColumns.containsAll(extractUnique(inlineSymbols(outer.outputs(), argument))))) {
                    return Optional.empty();
                }
                List<Expression> arguments = function.getArguments().stream()
                        .map(argument -> inlineSymbols(outer.outputs(), argument))
                        .collect(toImmutableList());
                return subquery.aggregation().getAggregations().entrySet().stream()
                        .filter(entry -> isPlain(entry.getValue()) && entry.getValue().getResolvedFunction().equals(function.getResolvedFunction()))
                        .filter(entry -> arguments.equals(entry.getValue().getArguments().stream()
                                .map(argument -> toTable.map(inlineSymbols(subquery.source().outputs(), argument)))
                                .collect(toImmutableList())))
                        .map(Entry::getKey)
                        .findFirst();
            }
        }

        /**
         * Returns the function that aggregates the results of a function for parts of a group to the result for the group.
         */
        private Optional<ResolvedFunction> combineFunction(ResolvedFunction function, Type partialType)
        {
            if (!isBuiltinFunctionName(function.name()) || function.signature().getArgumentTypes().size() > 1) {
                return Optional.empty();
            }
            Optional<String> name = switch (function.name().functionName()) {
                case "min", "max" -> Optional.of(function.name().functionName());
                // Each sum of reals is rounded to a real, so adding them up would be less precise
                case "sum" -> partialType instanceof RealType ? Optional.empty() : Optional.of("sum");
                case "count" -> Optional.of("sum");
                default -> Optional.empty();
            };
            return name
                    .map(combine -> context.metadata().resolveBuiltinFunction(charVarcharCoercion, combine, ImmutableList.of(partialType)))
                    .filter(combine -> combine.signature().getReturnType().equals(function.signature().getReturnType()));
        }
    }

    private static boolean isCount(ResolvedFunction function)
    {
        return isBuiltinFunctionName(function.name()) && function.name().functionName().equals("count");
    }

    /**
     * Tests whether an aggregation has the same result when its input has some rows more often.
     */
    static boolean isDuplicateInsensitive(Aggregation aggregation)
    {
        ResolvedFunction function = aggregation.getResolvedFunction();
        return aggregation.isDistinct() || (isBuiltinFunctionName(function.name())
                && function.signature().getArgumentTypes().size() == 1
                && switch (function.name().functionName()) {
            case "min", "max", "bool_and", "bool_or", "every" -> true;
            default -> false;
        });
    }

    static boolean isPlain(AggregationNode aggregation)
    {
        return aggregation.getStep() == SINGLE
                && aggregation.getGroupingSetCount() == 1
                && aggregation.getGroupIdSymbol().isEmpty()
                && aggregation.getPreGroupedSymbols().isEmpty()
                && aggregation.getInputLimit().isEmpty();
    }

    private static boolean isPlain(Aggregation aggregation)
    {
        return !aggregation.isDistinct()
                && aggregation.getFilter().isEmpty()
                && aggregation.getMask().isEmpty()
                && aggregation.getOrderingScheme().isEmpty()
                && aggregation.getArguments().stream().allMatch(DeterminismEvaluator::isDeterministic);
    }

    /**
     * An aggregation of the rows of one table by its keys, with the predicates that select some of the groups.
     *
     * @param source the table with its predicates
     * @param predicates conjuncts in terms of the outputs of the aggregation
     * @param outputs the expression of each output in terms of the outputs of the aggregation
     */
    private record GroupedSubquery(AggregationNode aggregation, JoinGraph source, List<Expression> predicates, Map<Symbol, Expression> outputs)
    {
        GroupedSubquery
        {
            requireNonNull(aggregation, "aggregation is null");
            requireNonNull(source, "source is null");
            predicates = ImmutableList.copyOf(predicates);
            outputs = ImmutableMap.copyOf(outputs);
        }

        static Optional<GroupedSubquery> match(PlanNode node)
        {
            if (!(node instanceof AggregationNode aggregation) || !isPlain(aggregation) || aggregation.getGroupingKeys().isEmpty()) {
                return Optional.empty();
            }
            if (aggregation.producesDistinctRows()) {
                // The filtering side of a semi join has distinct rows. All keys of the aggregation below tell its groups apart already.
                JoinGraph groups = JoinGraph.flatten(aggregation.getSource());
                if (groups.leaves().size() == 1 && groups.leaves().getFirst() instanceof AggregationNode inner && isPlain(inner) && !inner.getGroupingKeys().isEmpty()) {
                    Map<Symbol, Expression> outputs = aggregation.getGroupingKeys().stream()
                            .collect(toImmutableMap(identity(), groups.outputs()::get));
                    Set<Expression> columns = new HashSet<>(outputs.values());
                    if (inner.getGroupingKeys().stream().allMatch(key -> columns.contains(key.toSymbolReference()))) {
                        return create(inner, groups.predicates(), outputs);
                    }
                }
            }
            return create(aggregation, ImmutableList.of(), aggregation.getOutputSymbols().stream()
                    .collect(toImmutableMap(identity(), Symbol::toSymbolReference)));
        }

        private static Optional<GroupedSubquery> create(AggregationNode aggregation, List<Expression> predicates, Map<Symbol, Expression> outputs)
        {
            JoinGraph source = JoinGraph.flatten(aggregation.getSource());
            if (source.leaves().size() != 1) {
                return Optional.empty();
            }
            return Optional.of(new GroupedSubquery(aggregation, source, predicates, outputs));
        }
    }
}
