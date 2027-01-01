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
import com.google.common.graph.GraphBuilder;
import com.google.common.graph.Graphs;
import com.google.common.graph.MutableGraph;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.type.DecimalType;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SimplePlanRewriter;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.v2.normalization.LeafMatcher.LeafMatch;
import io.trino.type.CharVarcharCoercion;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.metadata.GlobalFunctionCatalog.isBuiltinFunctionName;
import static io.trino.spi.type.TypeUtils.isStructural;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.constantNull;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.ExpressionSymbolInliner.inlineSymbols;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.WindowNode.Frame.DEFAULT_FRAME;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.isCorrelatedAggregationWindowsEnabled;
import static io.trino.sql.planner.v2.analysis.ValueIdentity.areEqualValuesIdentical;
import static io.trino.sql.planner.v2.normalization.JoinGraph.equalColumns;
import static io.trino.sql.planner.v2.normalization.JoinGraph.isPlain;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

/**
 * Computes a correlated subquery that aggregates the rows of the outer query with a window function, instead of reading
 * the tables a second time. Unnesting turns the subquery into a join with an aggregation by its correlated columns. When
 * the outer query joins the same tables with the same conditions, every row of the outer query is a row of the subquery,
 * and the aggregation of its group is the aggregation over the rows of the outer query with the same key. Transforms:
 * <pre> {@code
 * - InnerJoin: partkey = partkey_2, filter: quantity < avg
 *   - InnerJoin: partkey = partkey_1
 *     - TableScan: lineitem
 *     - Filter: brand = 'Brand#23'
 *       - TableScan: part
 *   - Aggregation[keys = partkey_2]: avg = avg(quantity_2)
 *     - TableScan: lineitem
 * }
 * </pre>
 * into:
 * <pre> {@code
 * - Filter: quantity < avg
 *   - Window[partition by partkey]: avg = avg(quantity)
 *     - InnerJoin: partkey = partkey_1
 *       - TableScan: lineitem
 *       - Filter: brand = 'Brand#23'
 *         - TableScan: part
 * }
 * </pre>
 * The outer query may join more tables. Those joined on other columns than the key change the number of rows in a group,
 * so they are joined above the window. Those joined only on the key repeat every row of a group equally often, or remove
 * the whole group. This does not change a minimum, a maximum, or an average of decimals, so they are joined below the
 * window when this leaves fewer rows for it. A subquery that a table of the outer query filters further, or that only some
 * rows of the outer query have, is left as it is.
 * <p>
 * A window has to hold all rows of a partition, and computes it in a single thread. This is only done when the statistics
 * say that a partition has few rows, and that the window has no more rows than the subquery would aggregate.
 */
final class CorrelatedAggregationWindows
{
    // A partition is computed by a single thread. The time to sort this many rows is still small.
    private static final double MAX_ROWS_PER_PARTITION = 1_000_000;
    // The subquery has few tables, and the outer query rarely reads one of them more than twice
    private static final int MAX_LEAF_MATCHINGS = 100;

    private CorrelatedAggregationWindows() {}

    static PlanNode apply(PlanNode plan, PlanSimplifier simplifier, NormalizationContext context)
    {
        if (!isCorrelatedAggregationWindowsEnabled(context.session())) {
            return plan;
        }
        Rewriter rewriter = new Rewriter(context);
        PlanNode result = SimplePlanRewriter.rewriteWith(rewriter, plan);
        if (!rewriter.changed) {
            return plan;
        }
        // The conditions of the join with the subquery are above the window, and the joins of the outer query are in no particular order
        result = PredicatePlacement.placePredicates(result, simplifier, context);
        return ColumnPruner.pruneColumns(result, context);
    }

    private static class Rewriter
            extends SimplePlanRewriter<Void>
    {
        private final NormalizationContext context;
        private final LeafMatcher leafMatcher;
        private final Metadata metadata;
        private final CharVarcharCoercion charVarcharCoercion;
        private boolean changed;

        private Rewriter(NormalizationContext context)
        {
            this.context = requireNonNull(context, "context is null");
            this.leafMatcher = new LeafMatcher(context);
            this.metadata = context.metadata();
            this.charVarcharCoercion = getCharVarcharCoercion(context.session());
        }

        @Override
        public PlanNode visitJoin(JoinNode node, RewriteContext<Void> context)
        {
            PlanNode rewritten = context.defaultRewrite(node);
            // A random condition of an outer join would be evaluated for each value of the subquery
            if (!(rewritten instanceof JoinNode join) || !isPlain(join) || !join.getFilter().stream().allMatch(filter -> isDeterministic(filter))) {
                return rewritten;
            }
            Optional<PlanNode> result = Optional.empty();
            if (join.getType() == LEFT) {
                result = rewrite(join, join.getLeft(), join.getRight(), join.getCriteria());
            }
            else if (join.getType() == INNER) {
                result = rewrite(join, join.getLeft(), join.getRight(), join.getCriteria())
                        .or(() -> rewrite(join, join.getRight(), join.getLeft(), join.getCriteria().stream()
                                .map(EquiJoinClause::flip)
                                .collect(toImmutableList())));
            }
            if (result.isPresent()) {
                changed = true;
                return result.get();
            }
            return rewritten;
        }

        /**
         * @param criteria the clauses of the join, with the column of the outer query on the left
         */
        private Optional<PlanNode> rewrite(JoinNode join, PlanNode outer, PlanNode subquery, List<EquiJoinClause> criteria)
        {
            Optional<GroupedSubquery> matchedSubquery = GroupedSubquery.match(subquery);
            if (matchedSubquery.isEmpty()) {
                return Optional.empty();
            }
            GroupedSubquery grouped = matchedSubquery.get();
            JoinGraph source = JoinGraph.flatten(grouped.aggregation().getSource());
            JoinGraph outerGraph = JoinGraph.flatten(outer);

            List<List<Optional<LeafMatch>>> leafMatches = source.leaves().stream()
                    .map(leaf -> outerGraph.leaves().stream()
                            .map(outerLeaf -> leafMatcher.match(leaf, outerLeaf))
                            .collect(toImmutableList()))
                    .collect(toImmutableList());
            List<int[]> matchings = new ArrayList<>();
            findMatchings(leafMatches, 0, new int[source.leaves().size()], new boolean[outerGraph.leaves().size()], matchings);
            for (int[] matching : matchings) {
                Map<Symbol, Symbol> columns = new HashMap<>();
                List<PlanNode> leaves = new ArrayList<>(outerGraph.leaves());
                for (int leaf = 0; leaf < matching.length; leaf++) {
                    LeafMatch match = leafMatches.get(leaf).get(matching[leaf]).orElseThrow();
                    columns.putAll(match.columns());
                    leaves.set(matching[leaf], match.leaf());
                }
                Optional<PlanNode> result = new Candidate(join, grouped, source, outerGraph, leaves, criteria, matching, columns).rewrite();
                if (result.isPresent()) {
                    return result;
                }
            }
            return Optional.empty();
        }

        private static void findMatchings(List<List<Optional<LeafMatch>>> leafMatches, int leaf, int[] matching, boolean[] used, List<int[]> matchings)
        {
            if (matchings.size() >= MAX_LEAF_MATCHINGS) {
                return;
            }
            if (leaf == matching.length) {
                matchings.add(matching.clone());
                return;
            }
            for (int outerLeaf = 0; outerLeaf < used.length; outerLeaf++) {
                if (!used[outerLeaf] && leafMatches.get(leaf).get(outerLeaf).isPresent()) {
                    used[outerLeaf] = true;
                    matching[leaf] = outerLeaf;
                    findMatchings(leafMatches, leaf + 1, matching, used, matchings);
                    used[outerLeaf] = false;
                }
            }
        }

        /**
         * One way to find the tables of the subquery among those of the outer query.
         */
        private class Candidate
        {
            private final JoinNode join;
            private final GroupedSubquery subquery;
            private final JoinGraph source;
            private final JoinGraph outer;
            private final List<PlanNode> leaves;
            private final List<EquiJoinClause> criteria;
            private final Set<Integer> matchedLeaves;
            private final Set<Symbol> matchedSymbols;
            private final Map<Symbol, Integer> leafOfSymbol = new HashMap<>();
            private final SymbolMapper mapper;
            private final Set<Expression> sourcePredicates;
            // The window computes an aggregation into a new symbol, because the outer join defines the output of the aggregation as null for some rows
            private final Map<Symbol, Symbol> windowSymbols;
            // The projections of the subquery run above the window, for the values of a group like before. Inlined into a
            // condition of the join, a projection that may fail would keep the condition above every join of the outer query.
            private final Map<Symbol, Symbol> projectedSymbols;
            // The conditions that the keys of a row of the outer query are not null
            private final List<Expression> keyConditions = new ArrayList<>();

            /**
             * @param leaves the leaves of the outer query, which read the columns of the subquery as well
             * @param matching the leaf of the outer query for each leaf of the subquery
             * @param columns the symbol of the outer query for each symbol of a leaf of the subquery
             */
            private Candidate(JoinNode join, GroupedSubquery subquery, JoinGraph source, JoinGraph outer, List<PlanNode> leaves, List<EquiJoinClause> criteria, int[] matching, Map<Symbol, Symbol> columns)
            {
                this.join = join;
                this.subquery = subquery;
                this.source = source;
                this.outer = outer;
                this.leaves = ImmutableList.copyOf(leaves);
                this.criteria = criteria;
                this.matchedLeaves = IntStream.of(matching).boxed().collect(toImmutableSet());
                for (int leaf = 0; leaf < leaves.size(); leaf++) {
                    for (Symbol symbol : leaves.get(leaf).getOutputSymbols()) {
                        leafOfSymbol.put(symbol, leaf);
                    }
                }
                this.matchedSymbols = leafOfSymbol.entrySet().stream()
                        .filter(entry -> matchedLeaves.contains(entry.getValue()))
                        .map(Entry::getKey)
                        .collect(toImmutableSet());
                // Arguments of lambda expressions are not columns
                this.mapper = new SymbolMapper(symbol -> columns.getOrDefault(symbol, symbol));
                this.sourcePredicates = source.predicates().stream()
                        .map(mapper::map)
                        .collect(toImmutableSet());
                this.windowSymbols = subquery.aggregation().getAggregations().keySet().stream()
                        .collect(toImmutableMap(identity(), symbol -> context.newSymbol(symbol.name(), symbol.type())));
                this.projectedSymbols = subquery.outputs().entrySet().stream()
                        .filter(entry -> !(entry.getValue() instanceof Reference))
                        .collect(toImmutableMap(Entry::getKey, entry -> context.newSymbol(entry.getKey().name(), entry.getKey().type())));
            }

            private Optional<PlanNode> rewrite()
            {
                // The joins and filters of the subquery must select the same rows as those of the outer query
                Set<Set<Symbol>> sourceClauses = source.clauses().stream()
                        .map(clause -> ImmutableSet.of(mapper.map(clause.getLeft()), mapper.map(clause.getRight())))
                        .collect(toImmutableSet());
                Set<Set<Symbol>> outerClauses = outer.clauses().stream()
                        .filter(clause -> matchedSymbols.contains(clause.getLeft()) && matchedSymbols.contains(clause.getRight()))
                        .map(clause -> ImmutableSet.of(clause.getLeft(), clause.getRight()))
                        .collect(toImmutableSet());
                if (!sourceClauses.equals(outerClauses)) {
                    return Optional.empty();
                }

                // The partitions of the window are the groups of the aggregation. The equality of the join must group the same values.
                List<Symbol> partitionBy = new ArrayList<>();
                for (Symbol key : subquery.aggregation().getGroupingKeys()) {
                    if (!(source.outputs().get(key) instanceof Reference reference)) {
                        return Optional.empty();
                    }
                    Symbol column = mapper.map(Symbol.from(reference));
                    if (!areEqualValuesIdentical(column.type()) || isStructural(column.type())) {
                        return Optional.empty();
                    }
                    if (!partitionBy.contains(column)) {
                        partitionBy.add(column);
                    }
                }
                Map<Symbol, Symbol> partitionKeys = subquery.aggregation().getGroupingKeys().stream()
                        .collect(toImmutableMap(identity(), key -> mapper.map(Symbol.from(source.outputs().get(key)))));

                // A row of the outer query that is equal to the key of a group in other columns is in the partition of the group
                Set<Symbol> keyColumns = equalColumns(partitionBy, outer.clauses().stream()
                        .filter(clause -> matchedSymbols.contains(clause.getLeft()) && matchedSymbols.contains(clause.getRight()))
                        .collect(toImmutableList()));

                // The outer query may filter the subquery further only by the key, which removes whole partitions
                Set<Expression> outerPredicates = outer.predicates().stream()
                        .filter(predicate -> matchedSymbols.containsAll(extractUnique(predicate)))
                        .collect(toImmutableSet());
                if (!outerPredicates.containsAll(sourcePredicates) ||
                        !Sets.difference(outerPredicates, sourcePredicates).stream().allMatch(predicate -> keyColumns.containsAll(extractUnique(predicate)))) {
                    return Optional.empty();
                }

                Optional<List<Expression>> conditions = joinConditions(partitionKeys);
                if (conditions.isEmpty()) {
                    return Optional.empty();
                }

                List<Set<Integer>> groups = joinedGroups();
                Set<Integer> keyJoinedLeaves = new HashSet<>();
                for (Set<Integer> group : groups) {
                    if (joinedColumns(group).stream().allMatch(keyColumns::contains)) {
                        keyJoinedLeaves.addAll(group);
                    }
                }
                List<Set<Integer>> belowWindow = new ArrayList<>();
                if (!keyJoinedLeaves.isEmpty() && subquery.aggregation().getAggregations().values().stream().allMatch(aggregation -> isDuplicateInsensitive(aggregation.getResolvedFunction()))) {
                    belowWindow.add(Sets.union(matchedLeaves, keyJoinedLeaves));
                }
                belowWindow.add(matchedLeaves);
                for (Set<Integer> leaves : belowWindow) {
                    Optional<PlanNode> result = rewrite(leaves, partitionBy, partitionKeys, conditions.get());
                    if (result.isPresent()) {
                        return result;
                    }
                }
                return Optional.empty();
            }

            /**
             * Returns the conditions that a row of the outer query matches the group of its partition with. The join has a
             * single row for each group, and must compare all of its keys with columns that are equal to the partition keys.
             */
            private Optional<List<Expression>> joinConditions(Map<Symbol, Symbol> partitionKeys)
            {
                ImmutableList.Builder<Expression> conditions = ImmutableList.builder();
                Set<Symbol> matchedKeys = new HashSet<>();
                boolean otherCriteria = false;
                for (EquiJoinClause clause : criteria) {
                    Expression outerValue = outer.outputs().get(clause.getLeft());
                    Expression subqueryValue = subquery.outputs().get(clause.getRight());
                    if (subqueryValue instanceof Reference reference && partitionKeys.containsKey(Symbol.from(reference))
                            && outerValue instanceof Reference outerColumn && sameValue(Symbol.from(outerColumn), partitionKeys.get(Symbol.from(reference)))) {
                        Symbol key = Symbol.from(reference);
                        Symbol column = partitionKeys.get(key);
                        matchedKeys.add(key);
                        // The partition of a null key has the rows that no group of the subquery has, unless a join of the outer query removes them
                        if (equalColumns(ImmutableList.of(column), outer.clauses()).size() == 1) {
                            Expression condition = not(metadata, charVarcharCoercion, new IsNull(column.toSymbolReference()));
                            keyConditions.add(condition);
                            conditions.add(condition);
                        }
                    }
                    else {
                        conditions.add(comparison(metadata, charVarcharCoercion, EQUAL, outerValue, subqueryValue(clause.getRight(), partitionKeys)));
                        otherCriteria = true;
                    }
                }
                if (!matchedKeys.equals(partitionKeys.keySet())) {
                    return Optional.empty();
                }
                if (join.getFilter().isPresent()) {
                    Expression filter = inlineSymbols(
                            symbol -> outer.outputs().containsKey(symbol) ? outer.outputs().get(symbol) : subqueryValue(symbol, partitionKeys),
                            join.getFilter().get());
                    // The join runs a condition that may fail only for the rows that match a group. The window has no such order
                    // for the rows that an outer join keeps, or for the other comparisons.
                    if ((join.getType() == LEFT || otherCriteria) && context.mayFail(filter)) {
                        return Optional.empty();
                    }
                    conditions.add(filter);
                }
                return Optional.of(conditions.build());
            }

            private boolean sameValue(Symbol column, Symbol key)
            {
                // A join equality of the outer query keeps only rows with an equal, non-null value
                return column.equals(key) || (column.type().equals(key.type()) && equalColumns(ImmutableList.of(key), outer.clauses()).contains(column));
            }

            /**
             * Returns the value of an output of the subquery in terms of the partition keys, the window functions and the
             * projections above the window.
             */
            private Expression subqueryValue(Symbol output, Map<Symbol, Symbol> partitionKeys)
            {
                Symbol projected = projectedSymbols.get(output);
                if (projected != null) {
                    return projected.toSymbolReference();
                }
                return inlineSubquery(subquery.outputs().get(output), partitionKeys);
            }

            private Expression inlineSubquery(Expression expression, Map<Symbol, Symbol> partitionKeys)
            {
                return inlineSymbols(symbol -> partitionKeys.getOrDefault(symbol, windowSymbols.getOrDefault(symbol, symbol)).toSymbolReference(), expression);
            }

            /**
             * Returns the leaves of the outer query that are not tables of the subquery, in groups that are joined with each
             * other, but not through the tables of the subquery.
             */
            private List<Set<Integer>> joinedGroups()
            {
                MutableGraph<Integer> graph = GraphBuilder.undirected().build();
                for (int leaf = 0; leaf < leaves.size(); leaf++) {
                    if (!matchedLeaves.contains(leaf)) {
                        graph.addNode(leaf);
                    }
                }
                for (EquiJoinClause clause : outer.clauses()) {
                    connect(graph, ImmutableSet.of(clause.getLeft(), clause.getRight()));
                }
                for (Expression predicate : outer.predicates()) {
                    connect(graph, extractUnique(predicate));
                }
                List<Set<Integer>> groups = new ArrayList<>();
                Set<Integer> grouped = new HashSet<>();
                for (Integer leaf : graph.nodes()) {
                    if (grouped.add(leaf)) {
                        Set<Integer> group = Graphs.reachableNodes(graph, leaf);
                        grouped.addAll(group);
                        groups.add(group);
                    }
                }
                return groups;
            }

            private void connect(MutableGraph<Integer> graph, Set<Symbol> symbols)
            {
                List<Integer> leaves = symbols.stream()
                        .map(leafOfSymbol::get)
                        .filter(leaf -> !matchedLeaves.contains(leaf))
                        .distinct()
                        .collect(toImmutableList());
                for (int i = 1; i < leaves.size(); i++) {
                    graph.putEdge(leaves.getFirst(), leaves.get(i));
                }
            }

            /**
             * Returns the columns of the tables of the subquery that a group of other leaves is joined on.
             */
            private Set<Symbol> joinedColumns(Set<Integer> group)
            {
                Set<Symbol> columns = new HashSet<>();
                for (EquiJoinClause clause : outer.clauses()) {
                    addJoinedColumns(group, ImmutableSet.of(clause.getLeft(), clause.getRight()), columns);
                }
                for (Expression predicate : outer.predicates()) {
                    addJoinedColumns(group, extractUnique(predicate), columns);
                }
                return columns;
            }

            private void addJoinedColumns(Set<Integer> group, Set<Symbol> symbols, Set<Symbol> columns)
            {
                if (symbols.stream().anyMatch(symbol -> group.contains(leafOfSymbol.get(symbol)))) {
                    symbols.stream()
                            .filter(matchedSymbols::contains)
                            .forEach(columns::add);
                }
            }

            private Optional<PlanNode> rewrite(Set<Integer> belowLeaves, List<Symbol> partitionBy, Map<Symbol, Symbol> partitionKeys, List<Expression> conditions)
            {
                Set<Symbol> belowSymbols = leafOfSymbol.entrySet().stream()
                        .filter(entry -> belowLeaves.contains(entry.getValue()))
                        .map(Entry::getKey)
                        .collect(toImmutableSet());
                List<EquiJoinClause> belowClauses = outer.clauses().stream()
                        .filter(clause -> belowSymbols.contains(clause.getLeft()) && belowSymbols.contains(clause.getRight()))
                        .collect(toImmutableList());
                // A predicate that may fail, and that the subquery does not have, stays above the joins that run before it
                List<Expression> belowPredicates = outer.predicates().stream()
                        .filter(predicate -> belowSymbols.containsAll(extractUnique(predicate)))
                        .filter(predicate -> sourcePredicates.contains(predicate) || !context.mayFail(predicate))
                        .collect(toImmutableList());
                // The inner join has no rows with a null key, and the conditions of the join must not run for the rows of their partition
                PlanNode below = filter(JoinGraph.join(leaves(belowLeaves), belowClauses, context.idAllocator()), join.getType() == INNER ? ImmutableList.<Expression>builder().addAll(belowPredicates).addAll(keyConditions).build() : belowPredicates);
                if (!isSmallEnough(below, partitionBy)) {
                    return Optional.empty();
                }

                Assignments.Builder arguments = Assignments.builder().putIdentities(below.getOutputSymbols());
                ImmutableMap.Builder<Symbol, WindowNode.Function> functions = ImmutableMap.builder();
                for (Entry<Symbol, Aggregation> entry : subquery.aggregation().getAggregations().entrySet()) {
                    Aggregation aggregation = entry.getValue();
                    ImmutableList.Builder<Expression> functionArguments = ImmutableList.builder();
                    for (Expression argument : aggregation.getArguments()) {
                        Expression value = mapper.map(inlineSymbols(source.outputs(), argument));
                        if (value instanceof Reference) {
                            functionArguments.add(value);
                        }
                        else {
                            Symbol symbol = context.newSymbol("expr", value.type());
                            arguments.put(symbol, value);
                            functionArguments.add(symbol.toSymbolReference());
                        }
                    }
                    functions.put(windowSymbols.get(entry.getKey()), new WindowNode.Function(aggregation.getResolvedFunction(), functionArguments.build(), Optional.empty(), DEFAULT_FRAME, false, false));
                }
                PlanNode result = new WindowNode(
                        context.nextId(),
                        new ProjectNode(context.nextId(), below, arguments.build()),
                        new DataOrganizationSpecification(partitionBy, Optional.empty()),
                        functions.buildOrThrow(),
                        ImmutableSet.of(),
                        0);
                // A partition has the key and the aggregations of a group of the subquery, which computed its projections
                // for every group. They cannot fail here unless they failed there.
                if (!projectedSymbols.isEmpty()) {
                    Assignments.Builder projections = Assignments.builder().putIdentities(result.getOutputSymbols());
                    projectedSymbols.forEach((output, symbol) -> projections.put(symbol, inlineSubquery(subquery.outputs().get(output), partitionKeys)));
                    result = new ProjectNode(context.nextId(), result, projections.build());
                }

                List<Integer> aboveLeaves = IntStream.range(0, leaves.size())
                        .filter(leaf -> !belowLeaves.contains(leaf))
                        .boxed()
                        .collect(toImmutableList());
                result = JoinGraph.join(result, aboveLeaves.stream().map(leaves::get).collect(toImmutableList()), outer.clauses().stream()
                        .filter(clause -> !belowClauses.contains(clause))
                        .collect(toImmutableList()), context.idAllocator());
                List<Expression> abovePredicates = new ArrayList<>(outer.predicates().stream()
                        .filter(predicate -> !belowPredicates.contains(predicate))
                        .collect(toImmutableList()));

                Assignments.Builder outputs = Assignments.builder();
                Expression matches = combineConjuncts(conditions);
                if (join.getType() == INNER) {
                    conditions.stream()
                            .filter(condition -> !keyConditions.contains(condition))
                            .forEach(abovePredicates::add);
                }
                result = filter(result, abovePredicates);
                for (Symbol output : join.getOutputSymbols()) {
                    Expression outerValue = outer.outputs().get(output);
                    if (outerValue != null) {
                        outputs.put(output, outerValue);
                        continue;
                    }
                    Expression value = subqueryValue(output, partitionKeys);
                    // The outer join has no row of the subquery for a row of the outer query that matches no group
                    outputs.put(output, join.getType() == INNER ? value : ifExpression(matches, value, constantNull(output.type())));
                }
                return Optional.of(new ProjectNode(context.nextId(), result, outputs.build()));
            }

            /**
             * Tests whether the statistics show that the window has no more rows than the subquery, and few rows in a partition.
             * The subquery has the same rows as the outer query, and the optimizer would be guessing without statistics.
             */
            private boolean isSmallEnough(PlanNode below, List<Symbol> partitionBy)
            {
                PlanNodeStatsEstimate stats = context.statsProvider().getStats(below);
                double rows = stats.getOutputRowCount();
                double subqueryRows = context.statsProvider().getStats(subquery.aggregation().getSource()).getOutputRowCount();
                if (Double.isNaN(rows) || Double.isNaN(subqueryRows) || rows > subqueryRows) {
                    return false;
                }
                // The partitions are at least as many as the values of any one key
                double partitions = partitionBy.stream()
                        .mapToDouble(key -> stats.getSymbolStatistics(key).getDistinctValuesCount())
                        .filter(count -> !Double.isNaN(count))
                        .max()
                        .orElse(1);
                if (rows / Math.max(partitions, 1) > MAX_ROWS_PER_PARTITION) {
                    return false;
                }
                // The rows of the outer join with a null key are in one partition
                double nullRows = partitionBy.stream()
                        .mapToDouble(key -> rows * stats.getSymbolStatistics(key).getNullsFraction())
                        .filter(count -> !Double.isNaN(count))
                        .min()
                        .orElse(0);
                return join.getType() == INNER || nullRows <= MAX_ROWS_PER_PARTITION;
            }

            private List<PlanNode> leaves(Set<Integer> leaves)
            {
                return leaves.stream()
                        .sorted()
                        .map(this.leaves::get)
                        .collect(toImmutableList());
            }

            private PlanNode filter(PlanNode source, List<Expression> predicates)
            {
                Expression predicate = combineConjuncts(predicates);
                if (predicate.equals(TRUE)) {
                    return source;
                }
                return new FilterNode(context.nextId(), source, predicate);
            }
        }
    }

    /**
     * Tests whether a function has the same result when every row is repeated equally often.
     */
    private static boolean isDuplicateInsensitive(ResolvedFunction function)
    {
        return isBuiltinFunctionName(function.name())
                && function.signature().getArgumentTypes().size() == 1
                && switch (function.name().functionName()) {
            case "min", "max" -> true;
            // The average of decimals is exact, but repeating the rows changes the rounding of a sum of doubles
            case "avg" -> function.signature().getArgumentTypes().getFirst() instanceof DecimalType;
            default -> false;
        };
    }

    private static boolean isSupported(ResolvedFunction function)
    {
        if (!isBuiltinFunctionName(function.name())) {
            return false;
        }
        int arguments = function.signature().getArgumentTypes().size();
        return switch (function.name().functionName()) {
            case "min", "max", "avg", "sum" -> arguments == 1;
            case "count" -> arguments <= 1;
            default -> false;
        };
    }

    /**
     * The aggregation of a subquery by its keys, with the projections above it.
     *
     * @param outputs the expression of each output in terms of the keys and aggregations
     */
    private record GroupedSubquery(AggregationNode aggregation, Map<Symbol, Expression> outputs)
    {
        GroupedSubquery
        {
            requireNonNull(aggregation, "aggregation is null");
            outputs = ImmutableMap.copyOf(outputs);
        }

        static Optional<GroupedSubquery> match(PlanNode node)
        {
            List<Assignments> projections = new ArrayList<>();
            while (node instanceof ProjectNode project) {
                projections.addFirst(project.getAssignments());
                node = project.getSource();
            }
            if (!(node instanceof AggregationNode aggregation)
                    || aggregation.getStep() != SINGLE
                    || aggregation.getGroupingSetCount() != 1
                    || !aggregation.getGlobalGroupingSets().isEmpty()
                    || aggregation.getGroupingKeys().isEmpty()
                    || aggregation.getGroupIdSymbol().isPresent()
                    || !aggregation.getPreGroupedSymbols().isEmpty()
                    || aggregation.getInputLimit().isPresent()
                    || !aggregation.getAggregations().values().stream().allMatch(GroupedSubquery::canCompute)) {
                return Optional.empty();
            }
            Map<Symbol, Expression> outputs = aggregation.getOutputSymbols().stream()
                    .collect(toImmutableMap(identity(), Symbol::toSymbolReference));
            for (Assignments projection : projections) {
                if (!projection.expressions().stream().allMatch(expression -> isDeterministic(expression))) {
                    return Optional.empty();
                }
                Map<Symbol, Expression> inputs = outputs;
                outputs = projection.assignments().entrySet().stream()
                        .collect(toImmutableMap(Entry::getKey, entry -> inlineSymbols(inputs, entry.getValue())));
            }
            return Optional.of(new GroupedSubquery(aggregation, outputs));
        }

        private static boolean canCompute(Aggregation aggregation)
        {
            return isSupported(aggregation.getResolvedFunction())
                    && !aggregation.isDistinct()
                    && aggregation.getFilter().isEmpty()
                    && aggregation.getMask().isEmpty()
                    && aggregation.getOrderingScheme().isEmpty()
                    && aggregation.getArguments().stream().allMatch(argument -> isDeterministic(argument));
        }
    }
}
