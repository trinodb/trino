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
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/// Flatten a Case nested in the default of another Case. E.g.,
/// - `Case([When(a, r1)], Case([When(b, r2)], d)) -> Case([When(a, r1), When(b, r2)], d)`
///
/// The inner Case is reached exactly when no outer operand is true, so appending its clauses
/// preserves both the result and which operands get evaluated.
public class FlattenCase
        implements IrOptimizerRule
{
    @Override
    public Set<Class<? extends Expression>> expressionTypes()
    {
        return ImmutableSet.of(Case.class);
    }

    @Override
    public Optional<Expression> apply(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        if (!(expression instanceof Case(_, Case _))) {
            return Optional.empty();
        }

        ImmutableList.Builder<WhenClause> whenClauses = ImmutableList.builder();
        Expression current = expression;
        while (current instanceof Case(List<WhenClause> clauses, Expression defaultValue)) {
            whenClauses.addAll(clauses);
            current = defaultValue;
        }

        return Optional.of(new Case(whenClauses.build(), current));
    }
}
