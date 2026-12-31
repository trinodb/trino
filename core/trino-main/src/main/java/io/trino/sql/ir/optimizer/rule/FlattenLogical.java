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

import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.sql.ir.IrUtils.extractPredicates;

/**
 * Flatten nested logical terms. E.g,
 * <ul>
 *     <li>{@code And(And(a, b), And(c, d), ...) -> And(a, b, c, d, ...)}
 *     <li>{@code Or(Or(a, b), Or(c, d), ...) -> Or(a, b, c, d, ...)}
 * </ul>
 */
public class FlattenLogical
        implements IrOptimizerRule
{
    @Override
    public Set<Class<? extends Expression>> expressionTypes()
    {
        return ImmutableSet.of(Logical.class);
    }

    @Override
    public Optional<Expression> apply(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        if (!(expression instanceof Logical logical)) {
            return Optional.empty();
        }

        List<Expression> flattened = extractPredicates(logical);
        if (flattened == logical.terms()) {
            return Optional.empty();
        }

        return Optional.of(new Logical(logical.operator(), flattened));
    }
}
