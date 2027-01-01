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
package io.trino.sql.planner.v2.finalization;

import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.spi.type.TypeUtils.isStructural;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.plan.JoinType.INNER;

/**
 * Finds the columns that a plan compares to be equal, so that a condition on one of them also holds for the others.
 */
final class EqualColumns
{
    private EqualColumns() {}

    /**
     * Returns the output columns of a plan that are equal to the given one in every row, including the column itself.
     */
    static Set<Symbol> equalTo(PlanNode node, Symbol column)
    {
        Set<Symbol> equal = findEqual(node, column);
        if (equal.size() == 1) {
            return ImmutableSet.of(column);
        }
        List<Symbol> outputs = node.getOutputSymbols();
        return equal.stream()
                .filter(symbol -> symbol.equals(column) || outputs.contains(symbol))
                .collect(toImmutableSet());
    }

    /**
     * Returns the columns of both inputs of an inner join that are equal to the given one in every row of the output,
     * including the column itself.
     */
    static Set<Symbol> equalInJoin(JoinNode join, Symbol column)
    {
        List<Symbol> leftSymbols = join.getLeft().getOutputSymbols();
        Set<Symbol> result = new HashSet<>();
        addEqualInJoin(join, leftSymbols, column, result);
        return result;
    }

    private static void addEqualInJoin(JoinNode join, List<Symbol> leftSymbols, Symbol column, Set<Symbol> result)
    {
        if (result.contains(column)) {
            return;
        }
        for (Symbol equal : equalTo(leftSymbols.contains(column) ? join.getLeft() : join.getRight(), column)) {
            result.add(equal);
            for (EquiJoinClause clause : join.getCriteria()) {
                if (isStructural(equal.type())) {
                    // The comparison of two structural values can be null, so says less
                    continue;
                }
                if (clause.getLeft().equals(equal)) {
                    addEqualInJoin(join, leftSymbols, clause.getRight(), result);
                }
                else if (clause.getRight().equals(equal)) {
                    addEqualInJoin(join, leftSymbols, clause.getLeft(), result);
                }
            }
        }
    }

    /**
     * Returns whether a column of a plan is a cast of another one, or of a column that is equal to it.
     */
    static boolean isCast(PlanNode node, Symbol cast, Symbol column)
    {
        return switch (node) {
            case ProjectNode project -> switch (project.getAssignments().get(cast)) {
                case Reference reference -> project.getAssignments().get(column) instanceof Reference input && isCast(project.getSource(), Symbol.from(reference), Symbol.from(input));
                case Cast(Reference value, _, _) -> project.getAssignments().get(column) instanceof Reference input && equalTo(project.getSource(), Symbol.from(input)).contains(Symbol.from(value));
                case null, default -> false;
            };
            case ExchangeNode exchange when exchange.getSources().size() == 1 -> {
                List<Symbol> outputs = exchange.getOutputSymbols();
                List<Symbol> inputs = exchange.getInputs().getFirst();
                yield outputs.contains(column) && isCast(exchange.getSources().getFirst(), inputs.get(outputs.indexOf(cast)), inputs.get(outputs.indexOf(column)));
            }
            // Rows without a match have a null in both columns, which is also the cast of a null
            case FilterNode _, JoinNode _ -> node.getSources().stream()
                    .anyMatch(source -> source.getOutputSymbols().containsAll(ImmutableSet.of(cast, column)) && isCast(source, cast, column));
            default -> false;
        };
    }

    private static Set<Symbol> findEqual(PlanNode node, Symbol column)
    {
        return switch (node) {
            case FilterNode filter -> equalInFilter(filter, column);
            case ProjectNode project -> {
                if (!(project.getAssignments().get(column) instanceof Reference input)) {
                    yield ImmutableSet.of(column);
                }
                Set<Symbol> equal = equalTo(project.getSource(), Symbol.from(input));
                ImmutableSet.Builder<Symbol> result = ImmutableSet.<Symbol>builder().add(column);
                project.getAssignments().forEach((output, expression) -> {
                    if (expression instanceof Reference reference && equal.contains(Symbol.from(reference))) {
                        result.add(output);
                    }
                });
                yield result.build();
            }
            case JoinNode join when join.getType() == INNER -> equalInJoin(join, column);
            case JoinNode join -> switch (join.getType()) {
                // The columns of the other side can be null
                case LEFT, LEFT_SEMI, LEFT_ANTI, LEFT_MARK -> equalInInput(join.getLeft(), column);
                case RIGHT, RIGHT_SEMI, RIGHT_ANTI, RIGHT_MARK -> equalInInput(join.getRight(), column);
                case INNER, FULL -> ImmutableSet.of(column);
            };
            case ExchangeNode exchange when exchange.getSources().size() == 1 -> {
                List<Symbol> outputs = exchange.getOutputSymbols();
                List<Symbol> inputs = exchange.getInputs().getFirst();
                Set<Symbol> equal = equalTo(exchange.getSources().getFirst(), inputs.get(outputs.indexOf(column)));
                ImmutableSet.Builder<Symbol> result = ImmutableSet.<Symbol>builder().add(column);
                for (int i = 0; i < outputs.size(); i++) {
                    if (equal.contains(inputs.get(i))) {
                        result.add(outputs.get(i));
                    }
                }
                yield result.build();
            }
            // With an empty grouping set, there is a row of nulls even without input
            case AggregationNode aggregation when !aggregation.hasEmptyGroupingSet() && aggregation.getGroupingKeys().contains(column) -> equalInInput(aggregation.getSource(), column);
            // These return their input rows, and at most add columns
            case SemiJoinNode join -> equalInInput(join.getSource(), column);
            case AssignUniqueId _, SampleNode _, SortNode _, TopNNode _, LimitNode _, DistinctLimitNode _, MarkDistinctNode _, WindowNode _ -> equalInInput(node.getSources().getFirst(), column);
            default -> ImmutableSet.of(column);
        };
    }

    private static Set<Symbol> equalInInput(PlanNode input, Symbol column)
    {
        if (!input.getOutputSymbols().contains(column)) {
            return ImmutableSet.of(column);
        }
        return equalTo(input, column);
    }

    private static Set<Symbol> equalInFilter(FilterNode filter, Symbol column)
    {
        Set<Symbol> result = new HashSet<>(equalTo(filter.getSource(), column));
        List<Comparison.Equal> equalities = extractConjuncts(filter.getPredicate()).stream()
                .map(EqualColumns::columnEquality)
                .flatMap(Collection::stream)
                .toList();
        boolean changed = !equalities.isEmpty();
        while (changed) {
            changed = false;
            for (Comparison.Equal equality : equalities) {
                Symbol left = Symbol.from(equality.left());
                Symbol right = Symbol.from(equality.right());
                if (result.contains(left) != result.contains(right)) {
                    result.addAll(equalTo(filter.getSource(), result.contains(left) ? right : left));
                    changed = true;
                }
            }
        }
        return result;
    }

    private static List<Comparison.Equal> columnEquality(Expression condition)
    {
        if (matchComparison(condition) instanceof Comparison.Equal equality
                && equality.left() instanceof Reference left
                && equality.right() instanceof Reference
                && !isStructural(left.type())) {
            return List.of(equality);
        }
        return List.of();
    }
}
