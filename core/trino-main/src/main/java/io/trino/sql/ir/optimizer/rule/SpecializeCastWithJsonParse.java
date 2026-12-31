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
import io.trino.metadata.Metadata;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.scalar.JsonStringToArrayCast.JSON_STRING_TO_ARRAY_NAME;
import static io.trino.operator.scalar.JsonStringToMapCast.JSON_STRING_TO_MAP_NAME;
import static io.trino.spi.type.TypeUtils.containsType;
import static io.trino.util.JsonUtil.canCastFromJson;

/// Streams `CAST(json_parse(x) AS T)` through the ordinary JSON cast converters,
/// avoiding intermediate JSON encoding. The adapters retry the unfused expression
/// on failure to preserve parse-first error precedence and diagnostics.
public class SpecializeCastWithJsonParse
        implements IrOptimizerRule
{
    private final Metadata metadata;

    public SpecializeCastWithJsonParse(PlannerContext context)
    {
        metadata = context.getMetadata();
    }

    @Override
    public Set<Class<? extends Expression>> expressionTypes()
    {
        return ImmutableSet.of(Cast.class);
    }

    @Override
    public Optional<Expression> apply(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        if (expression instanceof Cast(Call call, Type type, _) &&
                call.function().name().equals(builtinFunctionName("json_parse")) &&
                canCastFromJson(type) &&
                // The streaming cast implementation does not support rows, including nested rows.
                !containsType(type, RowType.class::isInstance)) {
            Expression string = call.arguments().getFirst();
            return switch (type) {
                case ArrayType arrayType -> Optional.of(new Call(metadata.getCoercion(getCharVarcharCoercion(session), builtinFunctionName(JSON_STRING_TO_ARRAY_NAME), string.type(), arrayType), call.arguments()));
                case MapType mapType -> Optional.of(new Call(metadata.getCoercion(getCharVarcharCoercion(session), builtinFunctionName(JSON_STRING_TO_MAP_NAME), string.type(), mapType), call.arguments()));
                default -> Optional.empty();
            };
        }

        return Optional.empty();
    }
}
