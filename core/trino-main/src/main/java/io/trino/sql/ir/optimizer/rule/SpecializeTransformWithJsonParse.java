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
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.scalar.ArrayTransformFunction.ARRAY_TRANSFORM_NAME;
import static io.trino.operator.scalar.JsonStringArrayExtractScalar.JSON_STRING_ARRAY_EXTRACT_SCALAR_NAME;
import static io.trino.operator.scalar.JsonStringToArrayCast.JSON_STRING_TO_ARRAY_NAME;
import static io.trino.type.JsonType.JSON;

/**
 * Optimize case of transformation with cast and json_extract_scalars E.g,
 *
 * <ul>
 *     <li>{@code transform(cast(json_parse(varchar_column) as array<json>), json -> json_extract_scalar(json, jsonPath)) -> $internal$json_string_array_extract_scalar(varchar_column, jsonPath)}</li>
 * </ul>
 */
public class SpecializeTransformWithJsonParse
        implements IrOptimizerRule
{
    private final Metadata metadata;

    public SpecializeTransformWithJsonParse(PlannerContext context)
    {
        metadata = context.getMetadata();
    }

    @Override
    public Set<Class<? extends Expression>> expressionTypes()
    {
        return ImmutableSet.of(Call.class);
    }

    @Override
    public Optional<Expression> apply(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        if (expression instanceof Call(ResolvedFunction function, List<Expression> arguments)
                && function.name().functionName().equals(ARRAY_TRANSFORM_NAME)) {
            Expression jsonData;
            if (arguments.getFirst() instanceof Cast(Call(ResolvedFunction innerFunction, List<Expression> innerArguments), _, _)
                    && innerFunction.name().equals(builtinFunctionName("json_parse"))) {
                jsonData = innerArguments.getFirst();
            }
            else if (arguments.getFirst() instanceof Call(ResolvedFunction innerFunction, List<Expression> innerArguments)
                    && innerFunction.name().equals(builtinFunctionName(JSON_STRING_TO_ARRAY_NAME))) {
                jsonData = innerArguments.getFirst();
            }
            else {
                return Optional.empty();
            }

            // The replacement extracts from the original JSON elements, so the lambda must do that too
            if (arguments.getLast() instanceof Lambda(List<Symbol> lambdaArguments, Call(ResolvedFunction innerTransformFunction, List<Expression> innerTransformArguments))
                    && innerTransformFunction.name().equals(builtinFunctionName("json_extract_scalar"))
                    && getOnlyElement(lambdaArguments).type().equals(JSON)
                    && innerTransformArguments.getFirst().equals(getOnlyElement(lambdaArguments).toSymbolReference())
                    && innerTransformArguments.getLast() instanceof Constant jsonPath) {
                Call newCall = new Call(
                        metadata.resolveBuiltinFunction(
                                getCharVarcharCoercion(session),
                                JSON_STRING_ARRAY_EXTRACT_SCALAR_NAME,
                                ImmutableList.of(jsonData.type(), jsonPath.type())),
                        ImmutableList.of(jsonData, jsonPath));
                return Optional.of(newCall);
            }
        }
        return Optional.empty();
    }
}
