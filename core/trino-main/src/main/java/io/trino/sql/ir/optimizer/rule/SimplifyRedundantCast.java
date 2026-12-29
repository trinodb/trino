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
import io.trino.spi.type.Type;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Remove casts where the target type matches the type of the input expression. E.g,
 * <ul>
 *     <li>{@code Cast(x::bigint, bigint) -> x}
 * </ul>
 */
public class SimplifyRedundantCast
        implements IrOptimizerRule
{
    @Override
    public Set<Class<? extends Expression>> expressionTypes()
    {
        return ImmutableSet.of(Cast.class);
    }

    @Override
    public Optional<Expression> apply(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        if (expression instanceof Cast(Expression value, Type type, _) && type.equals(value.type())) {
            return Optional.of(value);
        }

        return Optional.empty();
    }
}
