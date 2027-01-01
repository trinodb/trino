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
package io.trino.sql.planner.v2.unnesting;

import com.google.common.collect.ImmutableBiMap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanNode;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrExpressions.constantNull;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static io.trino.sql.planner.v2.analysis.Correlations.isCorrelated;
import static java.util.Objects.requireNonNull;

/**
 * The expressions over the outer query that a subquery compares its own columns with, and its conditions on the outer
 * query alone. If the outer query computes them, the subquery is only correlated by columns that must be equal to
 * something, like for {@code inner.key = CAST(outer.key AS bigint) AND outer.value > 5}.
 *
 * @param outerQuery returns the values of the expressions as well
 * @param subquery reads them in place of the columns that they are computed from
 * @param conditions the columns for conditions on the outer query alone, which the subquery only compares with true
 */
record OuterExpressions(PlanNode outerQuery, PlanNode subquery, Set<Symbol> conditions)
{
    OuterExpressions
    {
        requireNonNull(outerQuery, "outerQuery is null");
        requireNonNull(subquery, "subquery is null");
        conditions = ImmutableSet.copyOf(conditions);
    }

    static OuterExpressions compute(PlanNode outerQuery, PlanNode subquery, Set<Symbol> correlation, UnnestingContext context)
    {
        Map<Expression, Symbol> columns = new LinkedHashMap<>();
        Map<Expression, Symbol> conditions = new LinkedHashMap<>();
        PlanNode rewritten = new Rewriter(correlation, columns, conditions, context).rewrite(subquery);
        PlanNode computed = context.append(outerQuery, ImmutableMap.<Symbol, Expression>builder()
                .putAll(ImmutableBiMap.copyOf(columns).inverse())
                .putAll(ImmutableBiMap.copyOf(conditions).inverse())
                .buildOrThrow());
        return new OuterExpressions(computed, rewritten, ImmutableSet.copyOf(conditions.values()));
    }

    /**
     * @param columns the column of the outer query for each expression, which the rewrite adds to
     * @param conditions the column of the outer query for each condition, which the rewrite adds to
     */
    private record Rewriter(Set<Symbol> correlation, Map<Expression, Symbol> columns, Map<Expression, Symbol> conditions, UnnestingContext context)
    {
        PlanNode rewrite(PlanNode node)
        {
            PlanNode rewritten = replaceChildren(node, node.getSources().stream()
                    .map(this::rewrite)
                    .collect(toImmutableList()));
            if (rewritten instanceof FilterNode filter) {
                List<Expression> conjuncts = extractConjuncts(filter.getPredicate());
                List<Expression> outerConditions = conjuncts.stream()
                        .filter(this::isOuterCondition)
                        .collect(toImmutableList());
                return new FilterNode(filter.getId(), filter.getSource(), combineConjuncts(conjuncts.stream()
                        .map(conjunct -> rewriteConjunct(conjunct, outerConditions))
                        .collect(toImmutableList())));
            }
            return rewritten;
        }

        private Expression rewriteConjunct(Expression conjunct, List<Expression> outerConditions)
        {
            if (isOuterCondition(conjunct)) {
                Symbol condition = conditions.computeIfAbsent(conjunct, _ -> context.symbolAllocator().newSymbol("condition", BOOLEAN));
                return context.comparison(EQUAL, condition.toSymbolReference(), TRUE);
            }
            // An equality can also be a condition that only reads the outer query, and may fail
            if (isComputable(conjunct) || !(matchComparison(conjunct) instanceof Comparison.Equal(Expression left, Expression right))) {
                return conjunct;
            }
            if (isComputable(left) && !isCorrelated(right, correlation)) {
                return context.comparison(EQUAL, column(compute(left, outerConditions)), right);
            }
            if (isComputable(right) && !isCorrelated(left, correlation)) {
                return context.comparison(EQUAL, left, column(compute(right, outerConditions)));
            }
            return conjunct;
        }

        /**
         * Returns whether a condition only reads the outer query. One that may fail stays in the subquery, because it must
         * not fail for a row of the outer query that the subquery has no other rows for.
         */
        private boolean isOuterCondition(Expression conjunct)
        {
            return isComputable(conjunct) && !context.mayFail(conjunct);
        }

        /**
         * Returns whether the outer query can compute an expression.
         */
        private boolean isComputable(Expression expression)
        {
            Set<Symbol> symbols = SymbolsExtractor.extractUnique(expression);
            return !symbols.isEmpty() && correlation.containsAll(symbols) && isDeterministic(expression);
        }

        /**
         * Returns the expression that the outer query computes for one side of an equality. It can fail for a row that the
         * subquery has no rows for, like in the default optimizer, but not if a condition next to it excludes the row.
         */
        private Expression compute(Expression expression, List<Expression> outerConditions)
        {
            if (outerConditions.isEmpty() || !context.mayFail(expression)) {
                return expression;
            }
            return ifExpression(combineConjuncts(outerConditions), expression, constantNull(expression.type()));
        }

        private Expression column(Expression expression)
        {
            if (expression instanceof Reference) {
                return expression;
            }
            return columns.computeIfAbsent(expression, _ -> context.symbolAllocator().newSymbol("outer", expression.type())).toSymbolReference();
        }
    }
}
