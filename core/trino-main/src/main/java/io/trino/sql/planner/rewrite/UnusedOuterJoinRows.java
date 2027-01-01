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
package io.trino.sql.planner.rewrite;

import io.trino.Session;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinType;

import java.util.Collection;
import java.util.Map;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

/**
 * Turns an outer join into an inner join, or a full join into a left or right join, if the predicate above it drops the rows
 * without a match.
 */
public final class UnusedOuterJoinRows
{
    private final PlannerContext plannerContext;
    private final Session session;
    private final SymbolAllocator symbolAllocator;

    public UnusedOuterJoinRows(PlannerContext plannerContext, Session session, SymbolAllocator symbolAllocator)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.session = requireNonNull(session, "session is null");
        this.symbolAllocator = requireNonNull(symbolAllocator, "symbolAllocator is null");
    }

    /**
     * Returns the join without the rows that the predicate drops because one side has no match
     */
    public JoinNode remove(JoinNode join, Expression predicate)
    {
        return switch (join.getType()) {
            case LEFT -> rejectsNulls(predicate, join.getRight().getOutputSymbols()) ? withType(join, INNER) : join;
            case RIGHT -> rejectsNulls(predicate, join.getLeft().getOutputSymbols()) ? withType(join, INNER) : join;
            case FULL -> {
                boolean rejectsLeftNulls = rejectsNulls(predicate, join.getLeft().getOutputSymbols());
                boolean rejectsRightNulls = rejectsNulls(predicate, join.getRight().getOutputSymbols());
                if (rejectsLeftNulls) {
                    yield withType(join, rejectsRightNulls ? INNER : LEFT);
                }
                yield rejectsRightNulls ? withType(join, RIGHT) : join;
            }
            // A mark join outputs one match of each row, so it does not become an inner join that outputs all of them
            case INNER, LEFT_SEMI, LEFT_ANTI, RIGHT_SEMI, RIGHT_ANTI, LEFT_MARK, RIGHT_MARK -> join;
        };
    }

    /**
     * Whether the predicate drops every row that has a null for all the given symbols
     */
    public boolean rejectsNulls(Expression predicate, Collection<Symbol> symbols)
    {
        if (predicate.equals(TRUE)) {
            return false;
        }
        Map<Symbol, Expression> nulls = symbols.stream()
                .distinct()
                .collect(toImmutableMap(identity(), symbol -> new Constant(symbol.type(), null)));
        // One conjunct that is never true for these rows is enough. A random conjunct says nothing about them.
        return extractConjuncts(predicate).stream()
                .filter(DeterminismEvaluator::isDeterministic)
                .anyMatch(conjunct -> plannerContext.getExpressionOptimizer().process(conjunct, session, symbolAllocator, nulls).orElse(conjunct) instanceof Constant constant
                        && (constant.value() == null || Boolean.FALSE.equals(constant.value())));
    }

    private static JoinNode withType(JoinNode join, JoinType type)
    {
        return new JoinNode(
                join.getId(),
                type,
                join.getLeft(),
                join.getRight(),
                join.getCriteria(),
                join.getLeftOutputSymbols(),
                join.getRightOutputSymbols(),
                join.isMaySkipOutputDuplicates(),
                join.getFilter(),
                join.getDistributionType(),
                join.isSpillable(),
                join.getDynamicFilters(),
                join.getReorderJoinStatsAndCost());
    }
}
