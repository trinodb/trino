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
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.type.CharVarcharCoercion;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;

import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.scalar.TryFunction.TRY_FUNCTION_NAME;
import static io.trino.sql.ir.IrExpressions.mayFail;
import static io.trino.sql.ir.IrUtils.preOrder;

/// Remove a `$try` wrapper when its body can never fail. E.g,
///
/// - `$try(() -> a + b) -> a + b`  (when the body is infallible)
///
/// `TRY(e)` desugars to `$try(() -> e)`, which catches a [io.trino.spi.TrinoException] raised while
/// evaluating `e` and returns `NULL` instead.
public class RemoveRedundantTry
        implements IrOptimizerRule
{
    private final PlannerContext context;

    public RemoveRedundantTry(PlannerContext context)
    {
        this.context = context;
    }

    @Override
    public Set<Class<? extends Expression>> expressionTypes()
    {
        return ImmutableSet.of(Call.class);
    }

    @Override
    public Optional<Expression> apply(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        if (!(expression instanceof Call call) || !call.function().name().equals(builtinFunctionName(TRY_FUNCTION_NAME))) {
            return Optional.empty();
        }

        return switch (call.arguments().getFirst()) {
            case Lambda lambda -> canFail(getCharVarcharCoercion(session), lambda.body()) ? Optional.empty() : Optional.of(lambda.body());
            case Bind bind -> {
                Expression body = bind.function().body();
                if (canFail(getCharVarcharCoercion(session), body)) {
                    yield Optional.empty();
                }
                List<Symbol> parameters = bind.function().arguments();
                List<Expression> values = bind.values();
                Expression result = body;
                for (int i = values.size() - 1; i >= 0; i--) {
                    result = new Let(parameters.get(i), values.get(i), result);
                }
                yield Optional.of(result);
            }
            default -> Optional.empty();
        };
    }

    private boolean canFail(CharVarcharCoercion charVarcharCoercion, Expression expression)
    {
        // mayFail considers all coercions safe
        return mayFail(context, charVarcharCoercion, expression) ||
                preOrder(expression).anyMatch(node -> node instanceof Cast cast && canCoercionFail(charVarcharCoercion, cast.expression().type(), cast.type()));
    }

    private boolean canCoercionFail(CharVarcharCoercion charVarcharCoercion, Type source, Type target)
    {
        if (source.equals(target)) {
            return false;
        }
        return switch (target) {
            // The value may be out of range of the target type
            case TimestampType _ -> source instanceof DateType;
            case TimestampWithTimeZoneType _ -> source instanceof DateType || source instanceof TimestampType;
            // The target precision is capped, so there may be too few integer digits
            case DecimalType _ -> !context.getMetadata().getCoercion(charVarcharCoercion, source, target).neverFails();
            case ArrayType targetArray when source instanceof ArrayType sourceArray -> canCoercionFail(charVarcharCoercion, sourceArray.getElementType(), targetArray.getElementType());
            // Distinct keys may become equal, for example when integers are converted to real
            case MapType targetMap when source instanceof MapType sourceMap -> !sourceMap.getKeyType().equals(targetMap.getKeyType()) ||
                    canCoercionFail(charVarcharCoercion, sourceMap.getValueType(), targetMap.getValueType());
            case RowType targetRow when source instanceof RowType sourceRow -> IntStream.range(0, targetRow.getFields().size())
                    .anyMatch(field -> canCoercionFail(charVarcharCoercion, sourceRow.getFields().get(field).getType(), targetRow.getFields().get(field).getType()));
            default -> false;
        };
    }
}
