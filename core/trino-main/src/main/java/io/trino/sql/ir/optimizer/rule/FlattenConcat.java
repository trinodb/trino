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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Collections.nCopies;

/// Flattens nested uniform variadic `concat` calls (`varchar`, `varbinary`, and `array`),
/// avoiding intermediate allocations. Argument order and null short-circuiting are preserved.
/// For `varchar` and `varbinary`, the final concat still enforces the output length limit,
/// but a later null or failure can now be reached before an oversized intermediate result
/// would have failed its length check.
///
/// Non-variadic overloads such as `char` concatenation and `element || array` / `array || element`
/// are left intact.
public class FlattenConcat
        implements IrOptimizerRule
{
    private static final CatalogSchemaFunctionName CONCAT_NAME = builtinFunctionName("concat");

    // Keep generated calls within the argument limit enforced by ExpressionAnalyzer.
    @VisibleForTesting
    public static final int MAX_ARGUMENTS = 127;

    private final Metadata metadata;

    public FlattenConcat(PlannerContext context)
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
        if (!(expression instanceof Call call) || !isFlattenableConcat(call)) {
            return Optional.empty();
        }

        Type returnType = call.type();
        int argumentCount = call.arguments().size();
        ImmutableList.Builder<Expression> builder = ImmutableList.builder();
        for (Expression argument : call.arguments()) {
            if (argument instanceof Call nested && isFlattenableConcat(nested) &&
                    nested.type().equals(returnType) &&
                    (argumentCount + (nested.arguments().size() - 1)) <= MAX_ARGUMENTS) {
                builder.addAll(nested.arguments());
                argumentCount += nested.arguments().size() - 1;
            }
            else {
                builder.add(argument);
            }
        }

        if (argumentCount == call.arguments().size()) {
            return Optional.empty();
        }

        List<Expression> arguments = builder.build();
        ResolvedFunction function = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "concat", nCopies(arguments.size(), returnType));
        return Optional.of(new Call(function, arguments));
    }

    private static boolean isFlattenableConcat(Call call)
    {
        Type returnType = call.type();
        return call.function().name().equals(CONCAT_NAME) &&
                (returnType.equals(VARCHAR) || returnType.equals(VARBINARY) || returnType instanceof ArrayType) &&
                call.arguments().size() >= 2 &&
                call.function().signature().getArgumentTypes().stream().allMatch(returnType::equals);
    }
}
