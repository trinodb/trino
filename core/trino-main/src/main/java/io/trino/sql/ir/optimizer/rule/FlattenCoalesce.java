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
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Flatten nested coalesce expressions. E.g,
 * <ul>
 *     <li>{@code Coalesce(Coalesce(a, b), Coalesce(c, d), ...) -> Coalesce(a, b, c, d, ...)}
 * </ul>
 */
public class FlattenCoalesce
        implements IrOptimizerRule
{
    @Override
    public Set<Class<? extends Expression>> expressionTypes()
    {
        return ImmutableSet.of(Coalesce.class);
    }

    @Override
    public Optional<Expression> apply(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        if (!(expression instanceof Coalesce(List<Expression> operands))) {
            return Optional.empty();
        }

        boolean hasNested = false;
        for (Expression operand : operands) {
            if (operand instanceof Coalesce) {
                hasNested = true;
                break;
            }
        }
        if (!hasNested) {
            return Optional.empty();
        }

        Deque<Expression> stack = new ArrayDeque<>();
        for (int i = operands.size() - 1; i >= 0; i--) {
            stack.push(operands.get(i));
        }

        ImmutableList.Builder<Expression> builder = ImmutableList.builder();
        while (!stack.isEmpty()) {
            Expression current = stack.pop();
            if (current instanceof Coalesce nested) {
                List<Expression> nestedOperands = nested.operands();
                for (int i = nestedOperands.size() - 1; i >= 0; i--) {
                    stack.push(nestedOperands.get(i));
                }
            }
            else {
                builder.add(current);
            }
        }

        return Optional.of(new Coalesce(builder.build()));
    }
}
