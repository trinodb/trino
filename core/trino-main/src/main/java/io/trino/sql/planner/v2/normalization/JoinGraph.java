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
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.type.CharVarcharCoercion;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.ExpressionSymbolInliner.inlineSymbols;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static java.util.function.Function.identity;

/**
 * Inner joins, filters and projections over leaves, which are any other plans.
 *
 * @param clauses equalities of the symbols of two leaves
 * @param predicates conjuncts in terms of the symbols of the leaves
 * @param leafPredicates the predicates that are below all joins, directly above the leaf whose symbols they use
 * @param outputs the expression for each output in terms of the symbols of the leaves
 */
record JoinGraph(List<PlanNode> leaves, List<EquiJoinClause> clauses, List<Expression> predicates, Set<Expression> leafPredicates, Map<Symbol, Expression> outputs)
{
    JoinGraph
    {
        leaves = ImmutableList.copyOf(leaves);
        clauses = ImmutableList.copyOf(clauses);
        predicates = ImmutableList.copyOf(new LinkedHashSet<>(predicates));
        leafPredicates = ImmutableSet.copyOf(leafPredicates);
        outputs = ImmutableMap.copyOf(outputs);
    }

    static JoinGraph flatten(PlanNode node)
    {
        return switch (node) {
            case JoinNode join when join.getType() == INNER && isPlain(join) && join.getFilter().stream().allMatch(filter -> isDeterministic(filter)) -> flattenJoin(join);
            case FilterNode filter when isDeterministic(filter.getPredicate()) -> {
                JoinGraph source = flatten(filter.getSource());
                List<Expression> predicates = ImmutableList.<Expression>builder()
                        .addAll(source.predicates())
                        .addAll(extractConjuncts(replaceSymbols(filter.getPredicate(), source.outputs())))
                        .build();
                yield new JoinGraph(
                        source.leaves(),
                        source.clauses(),
                        predicates,
                        source.leaves().size() == 1 ? ImmutableSet.copyOf(predicates) : source.leafPredicates(),
                        source.outputs());
            }
            case ProjectNode project when project.getAssignments().expressions().stream().allMatch(expression -> isDeterministic(expression)) -> {
                JoinGraph source = flatten(project.getSource());
                yield new JoinGraph(
                        source.leaves(),
                        source.clauses(),
                        source.predicates(),
                        source.leafPredicates(),
                        project.getAssignments().assignments().entrySet().stream()
                                .collect(toImmutableMap(Entry::getKey, entry -> replaceSymbols(entry.getValue(), source.outputs()))));
            }
            default -> leaf(node);
        };
    }

    private static JoinGraph leaf(PlanNode node)
    {
        return new JoinGraph(
                ImmutableList.of(node),
                ImmutableList.of(),
                ImmutableList.of(),
                ImmutableSet.of(),
                // An aggregation of distinct rows can group by the same column twice
                node.getOutputSymbols().stream()
                        .distinct()
                        .collect(toImmutableMap(identity(), Symbol::toSymbolReference)));
    }

    private static JoinGraph flattenJoin(JoinNode join)
    {
        JoinGraph left = flatten(join.getLeft());
        JoinGraph right = flatten(join.getRight());
        Map<Symbol, Expression> inputs = new LinkedHashMap<>(left.outputs());
        inputs.putAll(right.outputs());
        ImmutableList.Builder<EquiJoinClause> clauses = ImmutableList.<EquiJoinClause>builder()
                .addAll(left.clauses())
                .addAll(right.clauses());
        for (EquiJoinClause clause : join.getCriteria()) {
            if (!(inputs.get(clause.getLeft()) instanceof Reference leftColumn) || !(inputs.get(clause.getRight()) instanceof Reference rightColumn)) {
                // A join on computed values stays as it is
                return leaf(join);
            }
            clauses.add(new EquiJoinClause(Symbol.from(leftColumn), Symbol.from(rightColumn)));
        }
        ImmutableList.Builder<Expression> predicates = ImmutableList.<Expression>builder()
                .addAll(left.predicates())
                .addAll(right.predicates());
        join.getFilter().ifPresent(filter -> predicates.addAll(extractConjuncts(replaceSymbols(filter, inputs))));
        return new JoinGraph(
                ImmutableList.<PlanNode>builder()
                        .addAll(left.leaves())
                        .addAll(right.leaves())
                        .build(),
                clauses.build(),
                predicates.build(),
                Sets.union(left.leafPredicates(), right.leafPredicates()),
                join.getOutputSymbols().stream()
                        .collect(toImmutableMap(identity(), inputs::get)));
    }

    JoinGraph withPredicates(List<Expression> predicates)
    {
        return new JoinGraph(leaves, clauses, predicates, Sets.intersection(leafPredicates, ImmutableSet.copyOf(predicates)), outputs);
    }

    JoinGraph withOutputs(Map<Symbol, Expression> outputs)
    {
        return new JoinGraph(leaves, clauses, predicates, leafPredicates, outputs);
    }

    static boolean isPlain(JoinNode join)
    {
        return join.getDynamicFilters().isEmpty()
                && join.getDistributionType().isEmpty()
                && join.isSpillable().isEmpty()
                && !join.isMaySkipOutputDuplicates();
    }

    /**
     * Returns the columns that are equal to one of the given ones through the equalities of joins, including those.
     */
    static Set<Symbol> equalColumns(List<Symbol> columns, List<EquiJoinClause> clauses)
    {
        MutableGraph<Symbol> graph = GraphBuilder.undirected().build();
        columns.forEach(graph::addNode);
        for (EquiJoinClause clause : clauses) {
            graph.putEdge(clause.getLeft(), clause.getRight());
        }
        return columns.stream()
                .flatMap(column -> Graphs.reachableNodes(graph, column).stream())
                .collect(toImmutableSet());
    }

    /**
     * Returns the graph after some of its leaves have been replaced by others that compute the same columns.
     *
     * @param leaves the new leaves
     * @param predicates the predicates to keep, in terms of the symbols of the old leaves
     * @param outputs the outputs to keep, in terms of the symbols of the old leaves
     * @param replacements the values of symbols of the old leaves in terms of the symbols of the new ones
     */
    JoinGraph replaceLeaves(List<PlanNode> leaves, Collection<Expression> predicates, Map<Symbol, Expression> outputs, Map<Symbol, Expression> replacements, NormalizationContext context)
    {
        Map<Symbol, Integer> leafOfSymbol = new HashMap<>();
        for (int leaf = 0; leaf < leaves.size(); leaf++) {
            for (Symbol symbol : leaves.get(leaf).getOutputSymbols()) {
                leafOfSymbol.put(symbol, leaf);
            }
        }
        CharVarcharCoercion charVarcharCoercion = getCharVarcharCoercion(context.session());
        ImmutableList.Builder<EquiJoinClause> newClauses = ImmutableList.builder();
        ImmutableList.Builder<Expression> newPredicates = ImmutableList.builder();
        Set<Symbol> joined = new HashSet<>();
        Set<Expression> equalToThemselves = new LinkedHashSet<>();
        for (EquiJoinClause clause : clauses) {
            Expression left = replaceSymbols(clause.getLeft().toSymbolReference(), replacements);
            Expression right = replaceSymbols(clause.getRight().toSymbolReference(), replacements);
            if (left.equals(right)) {
                equalToThemselves.add(left);
            }
            else if (left instanceof Reference && right instanceof Reference && !leafOfSymbol.get(Symbol.from(left)).equals(leafOfSymbol.get(Symbol.from(right)))) {
                newClauses.add(new EquiJoinClause(Symbol.from(left), Symbol.from(right)));
                joined.add(Symbol.from(left));
                joined.add(Symbol.from(right));
            }
            else {
                newPredicates.add(comparison(context.metadata(), charVarcharCoercion, EQUAL, left, right));
            }
        }
        // The join had no rows with nulls in these columns
        equalToThemselves.stream()
                .filter(value -> !(value instanceof Reference) || !joined.contains(Symbol.from(value)))
                .map(value -> not(context.metadata(), charVarcharCoercion, new IsNull(value)))
                .forEach(newPredicates::add);
        predicates.forEach(predicate -> newPredicates.add(replaceSymbols(predicate, replacements)));
        Set<Expression> newLeafPredicates = predicates.stream()
                .filter(leafPredicates::contains)
                .map(predicate -> replaceSymbols(predicate, replacements))
                .collect(toImmutableSet());
        return new JoinGraph(leaves, newClauses.build(), newPredicates.build(), newLeafPredicates, outputs.entrySet().stream()
                .collect(toImmutableMap(Entry::getKey, output -> replaceSymbols(output.getValue(), replacements))));
    }

    /**
     * Keeps the symbols without a replacement. In a subquery, these are the columns of the query around it.
     */
    private static Expression replaceSymbols(Expression expression, Map<Symbol, Expression> replacements)
    {
        return inlineSymbols(symbol -> replacements.getOrDefault(symbol, symbol.toSymbolReference()), expression);
    }

    /**
     * Returns a plan of the graph. The predicates of a leaf stay below the joins, and the others are above them, so that a
     * predicate that may fail does not run for other rows than before.
     */
    PlanNode toPlan(PlanNodeIdAllocator idAllocator)
    {
        List<PlanNode> filteredLeaves = leaves.stream()
                .map(leaf -> filter(
                        leaf,
                        leafPredicates.stream()
                                .filter(predicate -> leaf.getOutputSymbols().containsAll(extractUnique(predicate)))
                                .collect(toImmutableList()),
                        idAllocator))
                .collect(toImmutableList());
        List<Expression> joinPredicates = predicates.stream()
                .filter(predicate -> !leafPredicates.contains(predicate))
                .collect(toImmutableList());
        PlanNode plan = filter(join(filteredLeaves, clauses, idAllocator), joinPredicates, idAllocator);
        return new ProjectNode(idAllocator.getNextId(), plan, new Assignments(outputs));
    }

    static PlanNode filter(PlanNode source, List<Expression> predicates, PlanNodeIdAllocator idAllocator)
    {
        Expression predicate = combineConjuncts(predicates);
        if (predicate.equals(TRUE)) {
            return source;
        }
        return new FilterNode(idAllocator.getNextId(), source, predicate);
    }

    static PlanNode join(List<PlanNode> leaves, List<EquiJoinClause> clauses, PlanNodeIdAllocator idAllocator)
    {
        return join(leaves.getFirst(), leaves.subList(1, leaves.size()), clauses, idAllocator);
    }

    /**
     * Joins the leaves in an order without cross joins, where one exists. The search reorders them later.
     */
    static PlanNode join(PlanNode start, List<PlanNode> leaves, List<EquiJoinClause> clauses, PlanNodeIdAllocator idAllocator)
    {
        PlanNode result = start;
        List<PlanNode> remaining = new ArrayList<>(leaves);
        while (!remaining.isEmpty()) {
            Set<Symbol> joined = ImmutableSet.copyOf(result.getOutputSymbols());
            PlanNode next = remaining.stream()
                    .filter(leaf -> !criteria(joined, leaf, clauses).isEmpty())
                    .findFirst()
                    .orElse(remaining.getFirst());
            remaining.remove(next);
            result = new JoinNode(
                    idAllocator.getNextId(),
                    INNER,
                    result,
                    next,
                    criteria(joined, next, clauses),
                    result.getOutputSymbols(),
                    next.getOutputSymbols(),
                    false,
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty(),
                    ImmutableMap.of(),
                    Optional.empty());
        }
        return result;
    }

    private static List<EquiJoinClause> criteria(Set<Symbol> joined, PlanNode leaf, List<EquiJoinClause> clauses)
    {
        Set<Symbol> leafSymbols = ImmutableSet.copyOf(leaf.getOutputSymbols());
        ImmutableList.Builder<EquiJoinClause> criteria = ImmutableList.builder();
        for (EquiJoinClause clause : clauses) {
            if (joined.contains(clause.getLeft()) && leafSymbols.contains(clause.getRight())) {
                criteria.add(clause);
            }
            else if (joined.contains(clause.getRight()) && leafSymbols.contains(clause.getLeft())) {
                criteria.add(clause.flip());
            }
        }
        return criteria.build();
    }
}
