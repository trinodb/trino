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
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.block.Block;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.NULL_BOOLEAN;
import static io.trino.sql.ir.IrExpressions.canNonNullValuesCompareNull;
import static io.trino.sql.ir.IrExpressions.ifExpression;

/**
 * Replaces a search of a constant array with an IN expression, which domain extraction can turn into
 * a predicate on the searched column. E.g,
 * <ul>
 *     <li>{@code contains(ARRAY[1, 5, null], x) -> $in(x, [1, 5, null])}
 *     <li>{@code contains(ARRAY[], x) -> if(x IS NULL, null, false)}
 * </ul>
 * Both compare with the EQUAL operator, and yield NULL when nothing matches and an element is NULL.
 * They differ when comparing an element yields NULL, which {@code contains} rejects, so arrays of such
 * types are left alone.
 */
public class SimplifyConstantArrayContains
        implements IrOptimizerRule
{
    // An array constant is one compact block, while every IN item is an expression of its own
    // that each later rule visits and that is serialized with the plan.
    private static final int MAX_ELEMENTS = 1000;

    @Override
    public Set<Class<? extends Expression>> expressionTypes()
    {
        return ImmutableSet.of(Call.class);
    }

    @Override
    public Optional<Expression> apply(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        if (!(expression instanceof Call(ResolvedFunction function, List<Expression> arguments))
                || !function.name().equals(builtinFunctionName("contains"))
                || arguments.size() != 2
                || !(arguments.get(0) instanceof Constant(ArrayType arrayType, Block elements))) {
            return Optional.empty();
        }

        Type elementType = arrayType.getElementType();
        if (canNonNullValuesCompareNull(elementType) || elements.getPositionCount() > MAX_ELEMENTS) {
            return Optional.empty();
        }

        Expression value = arguments.get(1);
        if (elements.getPositionCount() == 0) {
            // IN requires an item, and an empty one would not yield NULL for a NULL value
            return Optional.of(ifExpression(new IsNull(value), NULL_BOOLEAN, FALSE));
        }

        ImmutableList.Builder<Expression> items = ImmutableList.builderWithExpectedSize(elements.getPositionCount());
        for (int position = 0; position < elements.getPositionCount(); position++) {
            items.add(new Constant(elementType, readNativeValue(elementType, elements, position)));
        }
        return Optional.of(new In(value, items.build()));
    }
}
