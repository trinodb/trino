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
package io.trino.sql.ir;

import com.google.common.collect.ImmutableList;
import io.trino.spi.type.FunctionType;
import io.trino.sql.planner.BuiltinFunctionCallBuilder;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.type.CharVarcharCoercion;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.operator.scalar.TryFunction.TRY_FUNCTION_NAME;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;

/// Test helpers for building IR expressions whose construction needs a function resolver.
public final class TestingIr
{
    private static final CharVarcharCoercion CHAR_VARCHAR_COERCION = getCharVarcharCoercion(TEST_SESSION);

    private TestingIr() {}

    /// Builds the canonical IR form of a comparison (a {@link Call} to the operator function),
    /// resolving the operator against the shared testing planner context. Comparison operators
    /// are builtin, so the resolved functions compare equal to those produced by any other
    /// metadata instance — expressions built here match those produced by production code under
    /// test.
    public static Expression comparison(ComparisonOperator operator, Expression left, Expression right)
    {
        return IrExpressions.comparison(PLANNER_CONTEXT.getMetadata(), CHAR_VARCHAR_COERCION, operator, left, right);
    }

    /// Builds the desugared IR form of a `value BETWEEN min AND max` predicate (see
    /// {@link IrExpressions#between}), resolving comparison operators against the shared testing
    /// planner context.
    public static Expression between(Expression value, Expression min, Expression max)
    {
        return IrExpressions.between(PLANNER_CONTEXT.getMetadata(), CHAR_VARCHAR_COERCION, emptySymbolAllocator(), value, min, max);
    }

    /// Builds the desugared IR form of `NULLIF(first, second)` (see {@link IrExpressions#nullIf}),
    /// resolving the equality operator against the shared testing planner context.
    public static Expression nullIf(SymbolAllocator allocator, Expression first, Expression second)
    {
        return IrExpressions.nullIf(PLANNER_CONTEXT.getMetadata(), PLANNER_CONTEXT.getTypeManager(), CHAR_VARCHAR_COERCION, allocator, first, second);
    }

    /// Builds the IR form of `TRY(expression)`.
    public static Expression tryExpression(Expression expression)
    {
        return BuiltinFunctionCallBuilder.resolve(PLANNER_CONTEXT.getMetadata(), CHAR_VARCHAR_COERCION)
                .setName(TRY_FUNCTION_NAME)
                .addArgument(new FunctionType(ImmutableList.of(), expression.type()), new Lambda(ImmutableList.of(), expression))
                .build();
    }
}
