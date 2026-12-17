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
package io.trino.operator.scalar;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.SqlScalarFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.PartialEvaluationContext;
import io.trino.spi.function.PartialEvaluationResult;
import io.trino.spi.function.ScalarFunctionAdapter;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.spi.function.Signature;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.FunctionType;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.ir.Array;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.optimizer.IrExpressionOptimizer;
import io.trino.sql.planner.ConnectorExpressionTranslator;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.TestingSession.testSession;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static io.trino.util.Reflection.methodHandle;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPartialEvaluation
{
    @Test
    public void testDirectProviderSharedStateAndTemplateSharing()
    {
        TestingFunctionResolution functions = new TestingFunctionResolution(
                InternalFunctionBundle.builder()
                        .function(new DirectAddFunction())
                        .build());
        IrExpressionOptimizer optimizer = IrExpressionOptimizer.newOptimizer(functions.getPlannerContext());
        PageFunctionCompiler compiler = functions.getPageFunctionCompiler(100);
        ResolvedFunction directAdd = functions.resolveFunction("direct_add", fromTypes(BIGINT, BIGINT));
        Reference input = new Reference(BIGINT, "x");
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "x"), 0);

        // Identity reduction when offset == 0
        Expression zeroCall = new Call(directAdd, List.of(input, new Constant(BIGINT, 0L)));
        assertThat(optimizer.process(zeroCall, testSession(), emptySymbolAllocator(), ImmutableMap.of()))
                .contains(input);

        // Partial evaluation binds constant into ResolvedFunction and shares compiled template
        Expression first = optimize(optimizer, new Call(directAdd, List.of(input, new Constant(BIGINT, 10L))));
        Expression second = optimize(optimizer, new Call(directAdd, List.of(input, new Constant(BIGINT, 25L))));
        assertThat(first).isInstanceOfSatisfying(Call.class, call -> {
            assertThat(call.arguments()).containsExactly(input);
            assertThat(call.function().partialApplication()).isPresent();
            assertThat(call.function().neverFails()).isTrue();
        });

        Page page = bigintPage(5L, 7L);
        assertThat(evaluateProjection(compiler, first, layout, page)).containsExactly(15L, 17L);
        assertThat(evaluateProjection(compiler, second, layout, page)).containsExactly(30L, 32L);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(1);
        assertThat(compiler.getProjectionTemplateCache().getHitRate()).isEqualTo(0.5);

        // Interpreter evaluates partially evaluated Call directly
        Object interpreted = functions.getPlannerContext().getExpressionEvaluator()
                .evaluate(first, testSession(), ImmutableMap.of("x", 5L));
        assertThat(interpreted).isEqualTo(15L);

        // ConnectorExpressionTranslator unbinds back to the original 2-argument call
        Optional<ConnectorExpression> translated = ConnectorExpressionTranslator.translate(testSession(), first);
        assertThat(translated).isPresent();
        assertThat(translated.orElseThrow()).isInstanceOfSatisfying(io.trino.spi.expression.Call.class, call -> {
            assertThat(call.getFunctionName().getName()).isEqualTo("direct_add");
            assertThat(call.getArguments()).hasSize(2);
            assertThat(call.getArguments().get(1)).isEqualTo(new io.trino.spi.expression.Constant(10L, BIGINT));
        });
    }

    @Test
    public void testDirectProviderDeclineOnInvalidConstantAndMalformedResultFailsPlanning()
    {
        TestingFunctionResolution functions = new TestingFunctionResolution(
                InternalFunctionBundle.builder()
                        .function(new DirectAddFunction())
                        .function(new MalformedPartialEvaluationFunction())
                        .build());
        IrExpressionOptimizer optimizer = IrExpressionOptimizer.newOptimizer(functions.getPlannerContext());
        Reference input = new Reference(BIGINT, "x");

        // Negative offset throws INVALID_FUNCTION_ARGUMENT in provider -> declined at planning, fails on evaluation
        ResolvedFunction directAdd = functions.resolveFunction("direct_add", fromTypes(BIGINT, BIGINT));
        Expression invalidCall = new Call(directAdd, List.of(input, new Constant(BIGINT, -5L)));
        assertThat(optimizer.process(invalidCall, testSession(), emptySymbolAllocator(), ImmutableMap.of()))
                .isEmpty();
        assertTrinoExceptionThrownBy(() -> functions.getPlannerContext().getExpressionEvaluator()
                .evaluate(invalidCall, testSession(), ImmutableMap.of("x", 1L)))
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT);

        // Malformed result (out-of-range position) fails planning with FUNCTION_IMPLEMENTATION_ERROR
        ResolvedFunction malformed = functions.resolveFunction("malformed_partial", fromTypes(BIGINT, BIGINT));
        Expression malformedCall = new Call(malformed, List.of(input, new Constant(BIGINT, 1L)));
        assertTrinoExceptionThrownBy(() -> optimizer.process(malformedCall, testSession(), emptySymbolAllocator(), ImmutableMap.of()))
                .hasErrorCode(FUNCTION_IMPLEMENTATION_ERROR);
    }

    @Test
    public void testEqualLambdasWithLiteralsDoNotPoisonTemplateCache()
    {
        TestingFunctionResolution functions = new TestingFunctionResolution(
                InternalFunctionBundle.builder()
                        .function(new DirectAddFunction())
                        .build());
        IrExpressionOptimizer optimizer = IrExpressionOptimizer.newOptimizer(functions.getPlannerContext());
        PageFunctionCompiler compiler = functions.getPageFunctionCompiler(100);
        ArrayType arrayType = new ArrayType(BIGINT);
        ResolvedFunction transform = functions.resolveFunction("transform", fromTypes(arrayType, new FunctionType(List.of(BIGINT), BIGINT)));
        ResolvedFunction add = functions.resolveOperator(ADD, List.of(BIGINT, BIGINT));
        ResolvedFunction directAdd = functions.resolveFunction("direct_add", fromTypes(BIGINT, BIGINT));

        Reference input = new Reference(arrayType, "a");
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(arrayType, "a"), 0);
        Symbol lambdaArg = new Symbol(BIGINT, "x");
        Reference lambdaRef = new Reference(BIGINT, "x");

        // Plain literals in two equal lambdas, then distinct literals in the second compile
        Expression samePlain = new Array(arrayType, List.of(
                new Call(transform, List.of(input, new Lambda(List.of(lambdaArg), new Call(add, List.of(lambdaRef, new Constant(BIGINT, 1000L)))))),
                new Call(transform, List.of(input, new Lambda(List.of(lambdaArg), new Call(add, List.of(lambdaRef, new Constant(BIGINT, 1000L))))))));
        Expression diffPlain = new Array(arrayType, List.of(
                new Call(transform, List.of(input, new Lambda(List.of(lambdaArg), new Call(add, List.of(lambdaRef, new Constant(BIGINT, 1000L)))))),
                new Call(transform, List.of(input, new Lambda(List.of(lambdaArg), new Call(add, List.of(lambdaRef, new Constant(BIGINT, 2000L))))))));

        Page page = singleElementBigintArrayPage(1L);
        assertThat(evaluateArrayOfBigintArrays(compiler, samePlain, layout, page))
                .containsExactly(List.of(1001L), List.of(1001L));
        assertThat(evaluateArrayOfBigintArrays(compiler, diffPlain, layout, page))
                .containsExactly(List.of(1001L), List.of(2001L));

        // Derived (partially evaluated) literals in two equal lambdas, then distinct literals
        Expression sameDerived = optimize(optimizer, new Array(arrayType, List.of(
                new Call(transform, List.of(input, new Lambda(List.of(lambdaArg), new Call(directAdd, List.of(lambdaRef, new Constant(BIGINT, 1000L)))))),
                new Call(transform, List.of(input, new Lambda(List.of(lambdaArg), new Call(directAdd, List.of(lambdaRef, new Constant(BIGINT, 1000L)))))))));
        Expression diffDerived = optimize(optimizer, new Array(arrayType, List.of(
                new Call(transform, List.of(input, new Lambda(List.of(lambdaArg), new Call(directAdd, List.of(lambdaRef, new Constant(BIGINT, 1000L)))))),
                new Call(transform, List.of(input, new Lambda(List.of(lambdaArg), new Call(directAdd, List.of(lambdaRef, new Constant(BIGINT, 2000L)))))))));

        assertThat(evaluateArrayOfBigintArrays(compiler, sameDerived, layout, page))
                .containsExactly(List.of(1001L), List.of(1001L));
        assertThat(evaluateArrayOfBigintArrays(compiler, diffDerived, layout, page))
                .containsExactly(List.of(1001L), List.of(2001L));
    }

    private static Expression optimize(IrExpressionOptimizer optimizer, Expression expression)
    {
        return optimizer.process(expression, testSession(), emptySymbolAllocator(), ImmutableMap.of()).orElse(expression);
    }

    private static Page bigintPage(long... values)
    {
        BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(values.length);
        for (long value : values) {
            BIGINT.writeLong(builder, value);
        }
        return new Page(builder.build());
    }

    private static Page singleElementBigintArrayPage(long element)
    {
        ArrayType arrayType = new ArrayType(BIGINT);
        ArrayBlockBuilder builder = arrayType.createBlockBuilder(null, 1);
        builder.buildEntry(elementBuilder -> BIGINT.writeLong(elementBuilder, element));
        return new Page(builder.build());
    }

    private static List<Long> evaluateProjection(PageFunctionCompiler compiler, Expression expression, Map<Symbol, Integer> layout, Page page)
    {
        PageProjection projection = compiler.compileProjection(expression, layout, SQL_STANDARD, Optional.empty()).get();
        Block result = projection.project(
                SESSION,
                projection.getInputChannels().getInputChannels(SourcePage.create(page)),
                SelectedPositions.positionsRange(0, page.getPositionCount()));
        ImmutableList.Builder<Long> values = ImmutableList.builder();
        for (int i = 0; i < result.getPositionCount(); i++) {
            values.add(BIGINT.getLong(result, i));
        }
        return values.build();
    }

    private static List<List<Long>> evaluateArrayOfBigintArrays(PageFunctionCompiler compiler, Expression expression, Map<Symbol, Integer> layout, Page page)
    {
        PageProjection projection = compiler.compileProjection(expression, layout, SQL_STANDARD, Optional.empty()).get();
        Block result = projection.project(
                SESSION,
                projection.getInputChannels().getInputChannels(SourcePage.create(page)),
                SelectedPositions.positionsRange(0, page.getPositionCount()));
        ArrayType innerType = new ArrayType(BIGINT);
        ArrayType outerType = new ArrayType(innerType);
        Block outer = outerType.getObject(result, 0);
        ImmutableList.Builder<List<Long>> values = ImmutableList.builder();
        for (int i = 0; i < outer.getPositionCount(); i++) {
            Block inner = innerType.getObject(outer, i);
            ImmutableList.Builder<Long> row = ImmutableList.builder();
            for (int j = 0; j < inner.getPositionCount(); j++) {
                row.add(BIGINT.getLong(inner, j));
            }
            values.add(row.build());
        }
        return values.build();
    }

    public static final class DirectAddFunction
            extends SqlScalarFunction
    {
        private static final MethodHandle CANONICAL = methodHandle(DirectAddFunction.class, "add", long.class, long.class);
        private static final MethodHandle PARTIAL = methodHandle(DirectAddFunction.class, "addWithState", Long.class, long.class);

        DirectAddFunction()
        {
            super(FunctionMetadata.scalarBuilder("direct_add")
                    .signature(Signature.builder()
                            .returnType(BIGINT)
                            .argumentType(BIGINT)
                            .argumentType(BIGINT)
                            .build())
                    .description("Direct provider test function")
                    .build());
        }

        @Override
        public boolean supportsPartialEvaluation()
        {
            return true;
        }

        @Override
        public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
        {
            return new SpecializedSqlScalarFunction()
            {
                @Override
                public ScalarFunctionImplementation getScalarFunctionImplementation(InvocationConvention invocationConvention)
                {
                    return new ChoicesSpecializedSqlScalarFunction(
                            boundSignature,
                            FAIL_ON_NULL,
                            ImmutableList.of(NEVER_NULL, NEVER_NULL),
                            CANONICAL)
                            .getScalarFunctionImplementation(invocationConvention);
                }

                @Override
                public Optional<PartialEvaluationResult> partiallyEvaluate(PartialEvaluationContext context)
                {
                    if (!context.isConstant(1)) {
                        return Optional.empty();
                    }
                    long offset = (long) context.getConstant(1).orElseThrow().getValue();
                    if (offset < 0) {
                        throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "offset must be non-negative");
                    }
                    if (offset == 0) {
                        return Optional.of(new PartialEvaluationResult.Identity(0));
                    }
                    return Optional.of(new PartialEvaluationResult.PartiallyEvaluated(Set.of(1), offset, true));
                }

                @Override
                public ScalarFunctionImplementation getPartiallyEvaluatedScalarFunctionImplementation(Set<Integer> constantPositions, InvocationConvention invocationConvention)
                {
                    InvocationConvention actualConvention = new InvocationConvention(
                            ImmutableList.of(NEVER_NULL),
                            FAIL_ON_NULL,
                            false,
                            true);
                    InvocationConvention targetConvention = new InvocationConvention(
                            invocationConvention.getArgumentConventions(),
                            invocationConvention.getReturnConvention(),
                            invocationConvention.supportsSession(),
                            true);
                    MethodHandle adapted = ScalarFunctionAdapter.adapt(
                            PARTIAL,
                            BIGINT,
                            ImmutableList.of(BIGINT),
                            actualConvention,
                            targetConvention);
                    return ScalarFunctionImplementation.builder()
                            .methodHandle(adapted)
                            .build();
                }
            };
        }

        public static long add(long value, long offset)
        {
            if (offset < 0) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "offset must be non-negative");
            }
            return value + offset;
        }

        public static long addWithState(Long offset, long value)
        {
            return value + offset;
        }
    }

    private static final class MalformedPartialEvaluationFunction
            extends SqlScalarFunction
    {
        private static final MethodHandle CANONICAL = methodHandle(DirectAddFunction.class, "add", long.class, long.class);

        MalformedPartialEvaluationFunction()
        {
            super(FunctionMetadata.scalarBuilder("malformed_partial")
                    .signature(Signature.builder()
                            .returnType(BIGINT)
                            .argumentType(BIGINT)
                            .argumentType(BIGINT)
                            .build())
                    .description("Malformed partial evaluation test function")
                    .build());
        }

        @Override
        public boolean supportsPartialEvaluation()
        {
            return true;
        }

        @Override
        public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
        {
            return new SpecializedSqlScalarFunction()
            {
                @Override
                public ScalarFunctionImplementation getScalarFunctionImplementation(InvocationConvention invocationConvention)
                {
                    return new ChoicesSpecializedSqlScalarFunction(
                            boundSignature,
                            FAIL_ON_NULL,
                            ImmutableList.of(NEVER_NULL, NEVER_NULL),
                            CANONICAL)
                            .getScalarFunctionImplementation(invocationConvention);
                }

                @Override
                public Optional<PartialEvaluationResult> partiallyEvaluate(PartialEvaluationContext context)
                {
                    return Optional.of(new PartialEvaluationResult.PartiallyEvaluated(Set.of(99), 1L, false));
                }
            };
        }
    }
}
