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
import io.trino.spi.type.Type;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.IrUtils;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;

import java.util.List;
import java.util.Optional;

import static io.trino.spi.type.TypeUtils.isStructural;
import static io.trino.spi.type.TypeUtils.typeHasNaN;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static java.util.Objects.requireNonNull;

/**
 * A comparison that a row of the probe side of a join has to pass for at least one row of the build side, or the join drops it.
 *
 * @param nullAllowed whether a null passes the comparison if the build column has a null
 * @param input a column of the probe side, or a cast of it
 */
record ProbeComparison(ComparisonOperator operator, boolean nullAllowed, Expression input, Symbol buildColumn)
{
    ProbeComparison
    {
        requireNonNull(operator, "operator is null");
        requireNonNull(input, "input is null");
        requireNonNull(buildColumn, "buildColumn is null");
    }

    /**
     * @param conditionsAbove the conditions of a filter above the join, if the join has none of its own
     */
    static List<ProbeComparison> probeComparisons(JoinNode node, List<Expression> conditionsAbove)
    {
        if (!dropsUnmatchedProbeRows(node)) {
            return ImmutableList.of();
        }
        List<Symbol> probeSymbols = node.getLeft().getOutputSymbols();
        List<Symbol> buildSymbols = node.getRight().getOutputSymbols();
        ImmutableList.Builder<ProbeComparison> result = ImmutableList.builder();
        for (EquiJoinClause clause : node.getCriteria()) {
            result.add(new ProbeComparison(EQUAL, false, clause.getLeft().toSymbolReference(), clause.getRight()));
        }
        List<Expression> conditions = node.getFilter()
                .map(IrUtils::extractConjuncts)
                .orElse(conditionsAbove);
        for (Expression condition : conditions) {
            if (!(matchComparison(condition) instanceof Comparison comparison)) {
                continue;
            }
            ComparisonOperator operator = comparison.operator();
            boolean nullAllowed = false;
            switch (operator) {
                case EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL, GREATER_THAN, GREATER_THAN_OR_EQUAL -> {}
                case NOT_EQUAL -> {
                    continue;
                }
                case IDENTICAL -> {
                    // This is replaced with =, for which some values are not equal to themselves
                    Type type = comparison.left().type();
                    if (typeHasNaN(type) || isStructural(type)) {
                        continue;
                    }
                    operator = EQUAL;
                    nullAllowed = true;
                }
            }
            Optional<Symbol> leftColumn = columnOf(comparison.left());
            Optional<Symbol> rightColumn = columnOf(comparison.right());
            if (leftColumn.isEmpty() || rightColumn.isEmpty()) {
                continue;
            }
            // Only the values of a column can be collected
            if (probeSymbols.contains(leftColumn.get()) && buildSymbols.contains(rightColumn.get()) && comparison.right() instanceof Reference) {
                result.add(new ProbeComparison(operator, nullAllowed, comparison.left(), rightColumn.get()));
            }
            else if (probeSymbols.contains(rightColumn.get()) && buildSymbols.contains(leftColumn.get()) && comparison.left() instanceof Reference) {
                result.add(new ProbeComparison(operator.flip(), nullAllowed, comparison.right(), leftColumn.get()));
            }
        }
        return result.build();
    }

    private static boolean dropsUnmatchedProbeRows(JoinNode node)
    {
        return switch (node.getType()) {
            case INNER, RIGHT, LEFT_SEMI, RIGHT_SEMI, RIGHT_ANTI, RIGHT_MARK -> true;
            case LEFT, FULL, LEFT_ANTI, LEFT_MARK -> false;
        };
    }

    private static Optional<Symbol> columnOf(Expression expression)
    {
        return switch (expression) {
            case Reference reference -> Optional.of(Symbol.from(reference));
            case Cast cast when cast.expression() instanceof Reference reference -> Optional.of(Symbol.from(reference));
            default -> Optional.empty();
        };
    }
}
