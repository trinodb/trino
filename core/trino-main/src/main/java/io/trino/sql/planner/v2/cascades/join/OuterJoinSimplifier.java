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
package io.trino.sql.planner.v2.cascades.join;

import io.trino.Session;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison.Equal;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinType;

import java.util.Collection;
import java.util.List;
import java.util.Map;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

/**
 * Turns an outer join into an inner join, or a full join into a left or right join, if the conditions
 * above it drop the rows of nulls that it adds.
 */
final class OuterJoinSimplifier
{
    private final PlannerContext plannerContext;
    private final Session session;
    private final SymbolAllocator symbolAllocator;

    OuterJoinSimplifier(PlannerContext plannerContext, Session session, SymbolAllocator symbolAllocator)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.session = requireNonNull(session, "session is null");
        this.symbolAllocator = requireNonNull(symbolAllocator, "symbolAllocator is null");
    }

    /**
     * Returns the type of a join after leaving out the rows of nulls that the conditions would drop.
     */
    JoinType simplify(JoinNode join, List<Expression> conditions)
    {
        boolean needsLeftNulls = switch (join.getType()) {
            case INNER, LEFT -> false;
            case RIGHT, FULL -> !rejectsNulls(conditions, join.getLeft().getOutputSymbols());
            case LEFT_SEMI, LEFT_ANTI, RIGHT_SEMI, RIGHT_ANTI, LEFT_MARK, RIGHT_MARK -> throw new IllegalArgumentException("not an inner or outer join: " + join.getType());
        };
        boolean needsRightNulls = switch (join.getType()) {
            case INNER, RIGHT -> false;
            case LEFT, FULL -> !rejectsNulls(conditions, join.getRight().getOutputSymbols());
            case LEFT_SEMI, LEFT_ANTI, RIGHT_SEMI, RIGHT_ANTI, LEFT_MARK, RIGHT_MARK -> throw new IllegalArgumentException("not an inner or outer join: " + join.getType());
        };
        if (needsLeftNulls) {
            return needsRightNulls ? FULL : RIGHT;
        }
        return needsRightNulls ? LEFT : INNER;
    }

    /**
     * Returns whether one of the conditions is never true if the given symbols are all null.
     */
    boolean rejectsNulls(List<Expression> conditions, Collection<Symbol> symbols)
    {
        if (conditions.isEmpty()) {
            return false;
        }
        Map<Symbol, Expression> nulls = symbols.stream()
                .collect(toImmutableMap(identity(), symbol -> new Constant(symbol.type(), null)));
        return conditions.stream()
                .anyMatch(condition -> {
                    if (matchComparison(condition) instanceof Equal(Reference left, Reference right)) {
                        return nulls.containsKey(Symbol.from(left)) || nulls.containsKey(Symbol.from(right));
                    }
                    return plannerContext.getExpressionOptimizer().process(condition, session, symbolAllocator, nulls).orElse(condition) instanceof Constant constant
                            && !TRUE.equals(constant);
                });
    }
}
