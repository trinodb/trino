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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.SpatialJoinNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.type.TypeCoercion;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.v2.analysis.LeakproofExpressions.isLeakproofDynamicFilterInput;
import static io.trino.sql.planner.v2.analysis.SecurityBarriers.isSecurityBarrier;
import static io.trino.type.TypeUtils.equalValuesAreIndistinguishable;
import static java.util.Objects.requireNonNull;

/**
 * Moves conditions on the rows of a plan to its sources, through the operators that keep the columns.
 */
final class ConditionPushDown
{
    private final TypeCoercion typeCoercion;

    ConditionPushDown(TypeCoercion typeCoercion)
    {
        this.typeCoercion = requireNonNull(typeCoercion, "typeCoercion is null");
    }

    /**
     * Returns the conditions for the rows of each source, if only those rows of a node are needed for which the given
     * conditions are true. This does not include what the node itself needs, except that a filter only needs rows for which its
     * predicate is true.
     */
    <T extends ColumnCondition<T>> List<RowConditions<T>> forSources(PlanNode node, RowConditions<T> conditions)
    {
        return switch (node) {
            // The table scan would also compare the values of the rows that the barrier hides
            case FilterNode filter when isSecurityBarrier(filter) -> ImmutableList.of(conditions.filter(condition -> isLeakproofDynamicFilterInput(condition.input())));
            case FilterNode filter -> ImmutableList.of(conditions.withMatches(extractConjuncts(filter.getPredicate()).stream()
                    .filter(Reference.class::isInstance)
                    .map(Symbol::from)
                    .collect(toImmutableSet())));
            case ProjectNode project -> ImmutableList.of(throughProject(project, conditions));
            case ExchangeNode exchange -> {
                List<Symbol> outputs = exchange.getOutputSymbols();
                yield exchange.getInputs().stream()
                        .map(inputs -> conditions.translate(column -> Optional.of(inputs.get(outputs.indexOf(column)))))
                        .collect(toImmutableList());
            }
            case UnionNode union -> IntStream.range(0, union.getSources().size())
                    .mapToObj(source -> conditions.translate(column -> Optional.of(union.getSymbolMapping().get(column).get(source))))
                    .collect(toImmutableList());

            case JoinNode join -> forJoinInputs(join, conditions);
            case SemiJoinNode join -> {
                RowConditions<T> sourceConditions = conditions.onlyFor(join.getSource().getOutputSymbols());
                if (!conditions.matches().contains(join.getSemiJoinOutput())) {
                    yield ImmutableList.of(sourceConditions, RowConditions.none());
                }
                // Only rows with a match are needed, which makes this the same as an inner join
                yield ImmutableList.of(sourceConditions, sourceConditions.translate(column -> {
                    if (EqualColumns.equalTo(join.getSource(), column).contains(join.getSourceJoinSymbol())) {
                        return Optional.of(join.getFilteringSourceJoinSymbol());
                    }
                    return Optional.empty();
                }));
            }
            case SpatialJoinNode join -> ImmutableList.of(
                    conditions.onlyFor(join.getLeft().getOutputSymbols()),
                    join.getType() == SpatialJoinNode.Type.INNER ? conditions.onlyFor(join.getRight().getOutputSymbols()) : RowConditions.none());

            // Operators that keep or drop all rows of a group. Without input, an empty grouping set still has a row.
            case AggregationNode aggregation -> ImmutableList.of(aggregation.hasEmptyGroupingSet() ? RowConditions.none() : conditions.onlyFor(aggregation.getGroupingKeys()));
            case GroupIdNode groupId -> {
                Set<Symbol> commonGroupingColumns = groupId.getCommonGroupingColumns();
                yield ImmutableList.of(conditions.translate(column -> commonGroupingColumns.contains(column) ? Optional.of(groupId.getGroupingColumns().get(column)) : Optional.empty()));
            }
            case WindowNode window -> ImmutableList.of(conditions.onlyFor(window.getPartitionBy()));
            case TopNRankingNode ranking -> ImmutableList.of(conditions.onlyFor(ranking.getPartitionBy()));
            case MarkDistinctNode markDistinct -> ImmutableList.of(conditions.onlyFor(markDistinct.getDistinctSymbols()));

            // Operators that look at one row at a time
            case UnnestNode unnest -> ImmutableList.of(switch (unnest.getJoinType()) {
                case INNER, LEFT -> conditions.onlyFor(unnest.getReplicateSymbols());
                case RIGHT, FULL, LEFT_SEMI, LEFT_ANTI, RIGHT_SEMI, RIGHT_ANTI, LEFT_MARK, RIGHT_MARK -> RowConditions.none();
            });
            case AssignUniqueId assignUniqueId -> ImmutableList.of(conditions.onlyFor(assignUniqueId.getSource().getOutputSymbols()));
            case SortNode _, SampleNode _ -> ImmutableList.of(conditions);

            // A condition below another operator could change which rows it returns, for example below a limit
            default -> node.getSources().stream()
                    .map(_ -> RowConditions.<T>none())
                    .collect(toImmutableList());
        };
    }

    private static <T extends ColumnCondition<T>> RowConditions<T> throughProject(ProjectNode node, RowConditions<T> conditions)
    {
        ImmutableList.Builder<T> columnConditions = ImmutableList.builder();
        for (T condition : conditions.columnConditions()) {
            switch (node.getAssignments().get(condition.column())) {
                case Reference reference -> columnConditions.add(condition.withColumn(Symbol.from(reference)));
                case Cast cast when condition.input() instanceof Reference && cast.expression() instanceof Reference -> columnConditions.add(condition.withInput(cast));
                case null, default -> {}
            }
        }
        ImmutableSet.Builder<Symbol> matches = ImmutableSet.builder();
        for (Symbol match : conditions.matches()) {
            if (node.getAssignments().get(match) instanceof Reference reference) {
                matches.add(Symbol.from(reference));
            }
        }
        return new RowConditions<>(columnConditions.build(), matches.build());
    }

    private <T extends ColumnCondition<T>> List<RowConditions<T>> forJoinInputs(JoinNode node, RowConditions<T> conditions)
    {
        return switch (node.getType()) {
            case INNER -> ImmutableList.of(toJoinInput(node, true, conditions), toJoinInput(node, false, conditions));
            case LEFT, LEFT_SEMI, LEFT_ANTI, LEFT_MARK -> {
                RowConditions<T> outerConditions = conditions.onlyFor(node.getLeft().getOutputSymbols());
                yield ImmutableList.of(outerConditions, toInnerSide(node, outerConditions, false));
            }
            case RIGHT, RIGHT_SEMI, RIGHT_ANTI, RIGHT_MARK -> {
                RowConditions<T> outerConditions = conditions.onlyFor(node.getRight().getOutputSymbols());
                yield ImmutableList.of(toInnerSide(node, outerConditions, true), outerConditions);
            }
            case FULL -> ImmutableList.of(RowConditions.none(), RowConditions.none());
        };
    }

    /**
     * Returns the conditions for one input of an inner join. A condition on a column also holds for the columns that are equal to it.
     */
    private <T extends ColumnCondition<T>> RowConditions<T> toJoinInput(JoinNode node, boolean isLeft, RowConditions<T> conditions)
    {
        List<Symbol> inputSymbols = isLeft ? node.getLeft().getOutputSymbols() : node.getRight().getOutputSymbols();
        return conditions.translate(
                column -> {
                    if (inputSymbols.contains(column)) {
                        return Optional.of(column);
                    }
                    if (node.getCriteria().isEmpty()) {
                        return Optional.empty();
                    }
                    Set<Symbol> equal = EqualColumns.equalInJoin(node, column);
                    return inputSymbols.stream()
                            .filter(equal::contains)
                            .findFirst();
                },
                cast -> keyEqualToCast(node, isLeft, cast));
    }

    /**
     * Returns the conditions for the side of a join that does not decide which rows are in the output. It only has to
     * have the matches of the rows that are needed.
     *
     * @param outerConditions the conditions for the other side
     */
    private <T extends ColumnCondition<T>> RowConditions<T> toInnerSide(JoinNode node, RowConditions<T> outerConditions, boolean innerIsLeft)
    {
        PlanNode outer = innerIsLeft ? node.getRight() : node.getLeft();
        return outerConditions.translate(
                column -> {
                    Set<Symbol> equal = null;
                    for (EquiJoinClause clause : node.getCriteria()) {
                        Symbol outerKey = innerIsLeft ? clause.getRight() : clause.getLeft();
                        Symbol innerKey = innerIsLeft ? clause.getLeft() : clause.getRight();
                        if (outerKey.equals(column)) {
                            return Optional.of(innerKey);
                        }
                        if (equal == null) {
                            equal = EqualColumns.equalTo(outer, column);
                        }
                        if (equal.contains(outerKey)) {
                            return Optional.of(innerKey);
                        }
                    }
                    return Optional.empty();
                },
                cast -> keyEqualToCast(node, innerIsLeft, cast));
    }

    /**
     * Returns the join key of one input whose key on the other side is the given cast.
     */
    private Optional<Symbol> keyEqualToCast(JoinNode node, boolean isLeft, Cast cast)
    {
        Type type = cast.expression().type();
        if (!equalValuesAreIndistinguishable(type) && !typeCoercion.canCoerce(type, cast.type())) {
            // The cast can be of an equal column, whose cast is not always equal. An example are the dates of a timestamp in two time zones.
            return Optional.empty();
        }
        PlanNode other = isLeft ? node.getRight() : node.getLeft();
        for (EquiJoinClause clause : node.getCriteria()) {
            Symbol key = isLeft ? clause.getLeft() : clause.getRight();
            Symbol otherKey = isLeft ? clause.getRight() : clause.getLeft();
            if (key.type().equals(cast.type()) && EqualColumns.isCast(other, otherKey, Symbol.from(cast.expression()))) {
                return Optional.of(key);
            }
        }
        return Optional.empty();
    }
}
