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
package io.trino.sql.ir.optimizer.rule;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.type.CharVarcharCoercion;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.sql.ir.IrExpressions.mayFail;
import static io.trino.sql.ir.IrUtils.and;
import static java.util.Objects.requireNonNull;

/// Flatten Case expressions nested inside another Case. E.g.,
/// - `Case([When(a, r1)], Case([When(b, r2)], d)) -> Case([When(a, r1), When(b, r2)], d)`
/// - `Case([When(a, Case([When(b, r)], d))], d) -> Case([When(And(a, b), r)], d)`
///
/// For the first pattern, the inner Case is reached exactly when no outer operand is true,
/// so appending its clauses preserves both the result and which operands get evaluated.
///
/// The second pattern applies only to the last clause (for an earlier clause, `a = true` and
/// `b` not true would fall through to the remaining clauses instead of producing `d`) and
/// requires the inner condition `b` to never fail: in SQL `AND` does not short-circuit on
/// `NULL` (so when `a` is `NULL`, `And(a, b)` evaluates `b` where the nested `CASE` did not),
/// and downstream planner passes may reorder `AND` conjuncts.
public class FlattenCase
        implements IrOptimizerRule
{
    private final PlannerContext plannerContext;

    public FlattenCase(PlannerContext plannerContext)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
    }

    @Override
    public Set<Class<? extends Expression>> expressionTypes()
    {
        return ImmutableSet.of(Case.class);
    }

    @Override
    public Optional<Expression> apply(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        if (!(expression instanceof Case(List<WhenClause> whenClauses, Expression defaultValue))) {
            return Optional.empty();
        }

        CharVarcharCoercion charVarcharCoercion = getCharVarcharCoercion(session);
        boolean changed = false;
        List<WhenClause> clauses = whenClauses;

        WhenClause lastClause = clauses.getLast();
        if (lastClause.result() instanceof Case(List<WhenClause> innerClauses, Expression innerDefault) &&
                innerClauses.size() == 1 &&
                innerDefault.equals(defaultValue) &&
                !mayFail(plannerContext, charVarcharCoercion, innerClauses.getFirst().operand())) {
            ImmutableList.Builder<Expression> conditions = ImmutableList.builder();
            conditions.add(lastClause.operand());
            Expression result = lastClause.result();
            while (result instanceof Case(List<WhenClause> nestedClauses, Expression nestedDefault) &&
                    nestedClauses.size() == 1 &&
                    nestedDefault.equals(defaultValue) &&
                    !mayFail(plannerContext, charVarcharCoercion, nestedClauses.getFirst().operand())) {
                WhenClause innerClause = nestedClauses.getFirst();
                conditions.add(innerClause.operand());
                result = innerClause.result();
            }
            clauses = ImmutableList.<WhenClause>builderWithExpectedSize(clauses.size())
                    .addAll(clauses.subList(0, clauses.size() - 1))
                    .add(new WhenClause(and(conditions.build()), result))
                    .build();
            changed = true;
        }

        if (defaultValue instanceof Case) {
            ImmutableList.Builder<WhenClause> flattened = ImmutableList.builder();
            flattened.addAll(clauses);
            Expression current = defaultValue;
            while (current instanceof Case(List<WhenClause> nestedClauses, Expression nestedDefault)) {
                flattened.addAll(nestedClauses);
                current = nestedDefault;
            }
            clauses = flattened.build();
            defaultValue = current;
            changed = true;
        }

        if (!changed) {
            return Optional.empty();
        }

        return Optional.of(new Case(clauses, defaultValue));
    }
}
