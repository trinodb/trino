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
import com.google.common.collect.Streams;
import io.trino.Session;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.DistributionType;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.type.TypeCoercion;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.v2.finalization.ProbeComparison.probeComparisons;
import static io.trino.sql.planner.v2.normalization.ProjectionCleanup.mergeProjections;
import static java.util.Objects.requireNonNull;

/**
 * Turns outer joins into inner joins if the operators above drop the rows of nulls that they add. The search only finds these
 * joins if there is no other operator in between, such as a union.
 * <p>
 * This follows the conditions that the filters and joins of a plan have for the rows below them. It also removes projections
 * that return nothing but rows that a join above drops, because one of their columns is always null.
 */
final class OuterJoinReduction
{
    private final PlanNodeIdAllocator idAllocator;
    private final ConditionPushDown conditionPushDown;

    OuterJoinReduction(PlannerContext plannerContext, Session session, PlanNodeIdAllocator idAllocator)
    {
        this.idAllocator = requireNonNull(idAllocator, "idAllocator is null");
        this.conditionPushDown = new ConditionPushDown(new TypeCoercion(plannerContext.getTypeManager()::getType, getCharVarcharCoercion(session)));
    }

    PlanNode reduce(PlanNode plan)
    {
        return reduce(plan, RowConditions.none());
    }

    /**
     * Rows with a null in a column are not needed.
     *
     * @param input the column, or a cast of it
     */
    private record NotNull(Expression input)
            implements ColumnCondition<NotNull>
    {
        private NotNull
        {
            requireNonNull(input, "input is null");
        }

        @Override
        public NotNull withInput(Expression input)
        {
            return new NotNull(input);
        }
    }

    private PlanNode reduce(PlanNode node, RowConditions<NotNull> conditions)
    {
        return switch (node) {
            case JoinNode join -> reduceJoin(join, conditions, ImmutableList.of());
            // A join without equal columns has its comparisons in a filter above
            case FilterNode filter when filter.getSource() instanceof JoinNode join && join.isCrossJoin() -> replaceChildren(filter, ImmutableList.of(
                    reduceJoin(join, getOnlyElement(conditionPushDown.forSources(filter, conditions)), extractConjuncts(filter.getPredicate()))));
            case SemiJoinNode join when conditions.matches().contains(join.getSemiJoinOutput()) -> {
                List<RowConditions<NotNull>> inputConditions = conditionPushDown.forSources(join, conditions);
                yield replaceChildren(join, ImmutableList.of(
                        reduce(join.getSource(), inputConditions.getFirst().with(ImmutableList.of(new NotNull(join.getSourceJoinSymbol().toSymbolReference())))),
                        reduce(join.getFilteringSource(), inputConditions.getLast())));
            }
            case ProjectNode project when dropsAllRows(project, conditions) -> new ValuesNode(idAllocator.getNextId(), project.getOutputSymbols());
            // All readers of a shared read need equal sources, but only this one has the conditions
            case ExchangeNode exchange when exchange.isSharedRead() -> reduceSources(exchange, RowConditions.none());
            default -> reduceSources(node, conditions);
        };
    }

    private PlanNode reduceSources(PlanNode node, RowConditions<NotNull> conditions)
    {
        return replaceChildren(node, Streams.zip(node.getSources().stream(), conditionPushDown.forSources(node, conditions).stream(), this::reduce)
                .collect(toImmutableList()));
    }

    /**
     * Returns whether a column that must not be null always is, for example in an input of a union that does not have the column.
     */
    private static boolean dropsAllRows(ProjectNode node, RowConditions<NotNull> conditions)
    {
        return conditions.columnConditions().stream()
                .anyMatch(condition -> node.getAssignments().get(condition.column()) instanceof Constant constant && constant.value() == null);
    }

    /**
     * @param conditionsAbove the conditions of a filter above the join, if the join has none of its own
     */
    private PlanNode reduceJoin(JoinNode original, RowConditions<NotNull> conditions, List<Expression> conditionsAbove)
    {
        JoinNode node = withoutDroppedNulls(original, conditions);
        if (node.getType() == INNER && node.getCriteria().isEmpty() && (node.getFilter().isPresent() || !returnsAllColumns(node))) {
            return reduce(toCrossJoin(node), conditions);
        }
        List<RowConditions<NotNull>> inputConditions = conditionPushDown.forSources(node, conditions);
        List<NotNull> comparedColumns = probeComparisons(node, conditionsAbove).stream()
                .filter(comparison -> !comparison.nullAllowed())
                .map(comparison -> new NotNull(comparison.input()))
                .collect(toImmutableList());
        return replaceChildren(node, ImmutableList.of(
                reduce(node.getLeft(), inputConditions.getFirst().with(comparedColumns)),
                // This does not use yet that the build side does not need nulls in the compared columns either
                reduce(node.getRight(), inputConditions.getLast())));
    }

    /**
     * Returns the join without the sides whose rows of nulls are not needed.
     */
    private static JoinNode withoutDroppedNulls(JoinNode node, RowConditions<NotNull> conditions)
    {
        JoinType type = switch (node.getType()) {
            case LEFT -> dropsNulls(conditions, node.getRightOutputSymbols()) ? INNER : LEFT;
            case RIGHT -> dropsNulls(conditions, node.getLeftOutputSymbols()) ? INNER : RIGHT;
            case FULL -> {
                boolean needsLeftNulls = !dropsNulls(conditions, node.getLeftOutputSymbols());
                boolean needsRightNulls = !dropsNulls(conditions, node.getRightOutputSymbols());
                if (needsLeftNulls) {
                    yield needsRightNulls ? FULL : RIGHT;
                }
                yield needsRightNulls ? LEFT : INNER;
            }
            // A mark join that became an inner join would output all matches of a row instead of one
            case INNER, LEFT_SEMI, LEFT_ANTI, RIGHT_SEMI, RIGHT_ANTI, LEFT_MARK, RIGHT_MARK -> node.getType();
        };
        if (type == node.getType()) {
            return node;
        }
        // Without equal columns, an inner or left join runs where the whole build side is. Only the rows without a match need a partitioned one.
        Optional<DistributionType> distributionType = node.getDistributionType();
        if (node.getCriteria().isEmpty() && type != RIGHT) {
            distributionType = distributionType.map(_ -> REPLICATED);
        }
        return new JoinNode(
                node.getId(),
                type,
                node.getLeft(),
                node.getRight(),
                node.getCriteria(),
                node.getLeftOutputSymbols(),
                node.getRightOutputSymbols(),
                node.isMaySkipOutputDuplicates(),
                node.getFilter(),
                distributionType,
                node.isSpillable(),
                node.getDynamicFilters(),
                node.getReorderJoinStatsAndCost());
    }

    /**
     * Returns whether none of the needed rows has a null in all of the given columns.
     */
    private static boolean dropsNulls(RowConditions<NotNull> conditions, Collection<Symbol> columns)
    {
        return conditions.columnConditions().stream().anyMatch(condition -> columns.contains(condition.column()))
                || conditions.matches().stream().anyMatch(columns::contains);
    }

    private static boolean returnsAllColumns(JoinNode node)
    {
        return node.getLeftOutputSymbols().containsAll(node.getLeft().getOutputSymbols())
                && node.getRightOutputSymbols().containsAll(node.getRight().getOutputSymbols());
    }

    /**
     * Moves the filter and the choice of columns of an inner join without equal columns above it, because a nested loop join does
     * not support either.
     */
    private PlanNode toCrossJoin(JoinNode node)
    {
        PlanNode crossJoin = new JoinNode(
                node.getId(),
                INNER,
                node.getLeft(),
                node.getRight(),
                ImmutableList.of(),
                node.getLeft().getOutputSymbols(),
                node.getRight().getOutputSymbols(),
                node.isMaySkipOutputDuplicates(),
                Optional.empty(),
                node.getDistributionType(),
                node.isSpillable(),
                node.getDynamicFilters(),
                node.getReorderJoinStatsAndCost());
        PlanNode source = node.getFilter()
                .<PlanNode>map(filter -> new FilterNode(idAllocator.getNextId(), crossJoin, filter))
                .orElse(crossJoin);
        return mergeProjections(new ProjectNode(idAllocator.getNextId(), source, Assignments.identity(node.getOutputSymbols())));
    }
}
