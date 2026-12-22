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
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.ColumnarScalar;
import io.trino.spi.function.ConstantArgument;
import io.trino.spi.function.OperatorType;
import io.trino.spi.function.PartialEvaluation;
import io.trino.spi.function.PartialEvaluationResult;
import io.trino.spi.function.PartialEvaluator;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.StandardTypes;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.gen.columnar.ColumnarFilter;
import io.trino.sql.gen.columnar.ColumnarFilterCompiler;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.optimizer.IrExpressionOptimizer;
import io.trino.sql.planner.BuiltinFunctionCallBuilder;
import io.trino.sql.planner.Symbol;
import io.trino.sql.query.QueryAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.operator.scalar.TryFunction.TRY_FUNCTION_NAME;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.spi.type.StandardTypes.BIGINT;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.TestingSession.testSession;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestPartiallyEvaluatedScalarFunction
{
    private static final AtomicInteger CONSTRUCTOR_CALLS = new AtomicInteger();
    private static final AtomicInteger EVALUATOR_CALLS = new AtomicInteger();
    private static final AtomicInteger SPECIALIZED_CALLS = new AtomicInteger();
    private static final AtomicInteger SECONDARY_SPECIALIZED_CALLS = new AtomicInteger();
    private static final AtomicInteger ROW_CALLS = new AtomicInteger();
    private static final AtomicInteger COLUMNAR_CALLS = new AtomicInteger();

    private QueryAssertions assertions;
    private TestingFunctionResolution functionResolution;
    private IrExpressionOptimizer optimizer;

    @BeforeAll
    public void init()
    {
        InternalFunctionBundle functions = InternalFunctionBundle.builder()
                .scalar(ConstantAdd.class)
                .scalar(PerInstanceConstantAdd.class)
                .scalar(PerInstanceNeverFailingConstantAdd.class)
                .scalar(BooleanConstantAdd.class)
                .scalar(NullableConstantAdd.class)
                .scalar(FailingConstantAdd.class)
                .scalar(ErrorThrowingConstantAdd.class)
                .scalar(ConstantGreaterThan.class)
                .scalar(PerInstanceConstantGreaterThan.class)
                .scalar(ConstantClamp.class)
                .scalar(ColumnarAndConstantAdd.class)
                .scalar(NeverFailingConstantAdd.class)
                .scalar(AlgebraicConstantAdd.class)
                .scalar(MixedNullableEvaluatorFunction.class)
                .scalar(GenericConstantEcho.class)
                .scalar(NonDeterministicConstantAdd.class)
                .scalars(FunctionSetConstantAdd.class)
                .build();
        assertions = new QueryAssertions();
        assertions.addFunctions(functions);

        functionResolution = new TestingFunctionResolution(functions);
        optimizer = IrExpressionOptimizer.newOptimizer(functionResolution.getPlannerContext());
    }

    @BeforeEach
    public void resetCounters()
    {
        CONSTRUCTOR_CALLS.set(0);
        EVALUATOR_CALLS.set(0);
        SPECIALIZED_CALLS.set(0);
        SECONDARY_SPECIALIZED_CALLS.set(0);
        ROW_CALLS.set(0);
        COLUMNAR_CALLS.set(0);
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
        assertions = null;
    }

    @Test
    public void testConstantSpecialization()
    {
        Block result = projectCall("constant_specialized_add", List.of(column(0), constant(7)), bigints(10L, 20L));
        assertThat(longs(result)).containsExactly(17L, 27L);
        assertThat(SPECIALIZED_CALLS).hasValue(2);
        assertThat(ROW_CALLS).hasValue(0);
    }

    @Test
    public void testPerInstanceConstantSpecialization()
    {
        Expression expression = optimizeCall("per_instance_constant_add", List.of(column(0), constant(77)));
        Block values = bigints(10L, 20L);
        Supplier<PageProjection> projectionFactory = functionResolution.getPageFunctionCompiler()
                .compileProjection(expression, layout(values), SQL_STANDARD, Optional.empty());

        int beforeProject = CONSTRUCTOR_CALLS.get();
        PageProjection first = projectionFactory.get();
        PageProjection second = projectionFactory.get();

        SourcePage inputPage = first.getInputChannels().getInputChannels(SourcePage.create(new Page(values)));
        assertThat(longs(first.project(SESSION, inputPage, SelectedPositions.positionsRange(0, 2)))).containsExactly(87L, 97L);
        assertThat(longs(second.project(SESSION, inputPage, SelectedPositions.positionsRange(0, 2)))).containsExactly(87L, 97L);
        // Each projection constructs its own per-instance state
        assertThat(CONSTRUCTOR_CALLS.get() - beforeProject).isEqualTo(2);
        assertThat(SPECIALIZED_CALLS).hasValue(4);
        assertThat(ROW_CALLS).hasValue(0);
    }

    @Test
    public void testFunctionSetConstantSpecialization()
    {
        Block result = projectCall("function_set_constant_add", List.of(column(0), constant(7)), bigints(10L, 20L));
        assertThat(longs(result)).containsExactly(17L, 27L);
        assertThat(SPECIALIZED_CALLS).hasValue(2);
        assertThat(ROW_CALLS).hasValue(0);
    }

    @Test
    public void testGenericObjectConstantArgumentWithPrimitiveBinding()
    {
        Block result = projectCall("generic_constant_echo", List.of(column(0), constant(42)), bigints(10L, 20L));
        assertThat(longs(result)).containsExactly(42L, 42L);
        assertThat(SPECIALIZED_CALLS).hasValue(2);
        assertThat(ROW_CALLS).hasValue(0);
    }

    @Test
    public void testInterpretedEvaluationUsesPartialEvaluation()
    {
        Expression stateless = optimizeCall("constant_specialized_add", List.of(column(0), constant(15)));
        Object result = functionResolution.getPlannerContext().getExpressionEvaluator()
                .evaluate(stateless, testSession(), Map.of("c0", 10L));
        assertThat(result).isEqualTo(25L);
        assertThat(SPECIALIZED_CALLS).hasValue(1);
        assertThat(ROW_CALLS).hasValue(0);

        resetCounters();
        Expression perInstance = optimizeCall("per_instance_constant_add", List.of(column(0), constant(15)));
        Object perInstanceResult = functionResolution.getPlannerContext().getExpressionEvaluator()
                .evaluate(perInstance, testSession(), Map.of("c0", 10L));
        assertThat(perInstanceResult).isEqualTo(25L);
        assertThat(SPECIALIZED_CALLS).hasValue(1);
        assertThat(ROW_CALLS).hasValue(0);

        // Interpreter memoizes both shared and per-instance state across lambda invocations
        Expression lambdaBody = optimizeCall("per_instance_constant_add", List.of(new Reference(BigintType.BIGINT, "x"), constant(15)));
        resetCounters();
        ResolvedFunction transform = functionResolution.resolveFunction(
                "transform",
                fromTypes(new ArrayType(BigintType.BIGINT), new FunctionType(List.of(BigintType.BIGINT), BigintType.BIGINT)));
        Call transformCall = new Call(
                transform,
                List.of(
                        new Constant(new ArrayType(BigintType.BIGINT), bigints(10L, 20L, 30L)),
                        new Lambda(List.of(new Symbol(BigintType.BIGINT, "x")), lambdaBody)));
        Block transformed = (Block) functionResolution.getPlannerContext().getExpressionEvaluator()
                .evaluate(transformCall, testSession(), Map.of());
        assertThat(longs(transformed)).containsExactly(25L, 35L, 45L);
        assertThat(CONSTRUCTOR_CALLS).hasValue(2); // 1 probe + 1 instance reused across all 3 array elements
        assertThat(SPECIALIZED_CALLS).hasValue(3);
        assertThat(ROW_CALLS).hasValue(0);
    }

    @Test
    public void testNonDeterministicFunctionSkipped()
    {
        ResolvedFunction function = functionResolution.resolveFunction("nondeterministic_constant_add", fromTypes(BigintType.BIGINT, BigintType.BIGINT));
        Call call = new Call(function, List.of(column(0), constant(0)));
        assertThat(optimize(call)).isEmpty();
    }

    @Test
    public void testMixedNullablePartialEvaluatorSkipsNullNonNullableParameter()
    {
        // Position 0 is @SqlNullable, position 1 is NOT @SqlNullable -> null at position 1 must not reach the evaluator
        ResolvedFunction function = functionResolution.resolveFunction("mixed_nullable_evaluator", fromTypes(BigintType.BIGINT, BigintType.BIGINT, BigintType.BIGINT));
        Expression nullAtNullable = new Call(function, List.of(new Constant(BigintType.BIGINT, null), constant(0), column(0)));
        assertThat(optimize(nullAtNullable)).contains(column(0));
        assertThat(EVALUATOR_CALLS).hasValue(1);

        EVALUATOR_CALLS.set(0);
        Expression nullAtNonNullable = new Call(function, List.of(constant(1), new Constant(BigintType.BIGINT, null), column(0)));
        assertThat(optimize(nullAtNonNullable)).isEmpty();
        assertThat(EVALUATOR_CALLS).hasValue(0);
    }

    @Test
    public void testNeverFailsRefinementRemovesTry()
    {
        ResolvedFunction function = functionResolution.resolveFunction("never_failing_constant_add", fromTypes(BigintType.BIGINT, BigintType.BIGINT));
        assertThat(function.neverFails()).isFalse();

        // Constant valid argument refines neverFails = true and removes $try
        Expression validTry = tryExpression(new Call(function, List.of(column(0), constant(5))));
        Expression optimizedValid = optimize(validTry).orElseThrow();
        assertThat(optimizedValid).isInstanceOfSatisfying(Call.class, call -> {
            assertThat(call.function().name().functionName()).isEqualTo("$partial$" + function.name().functionName());
            assertThat(call.function().neverFails()).isTrue();
            assertThat(call.function().partialApplication())
                    .hasValueSatisfying(partial -> assertThat(partial.boundArguments().keySet()).containsExactly(1));
            assertThat(call.arguments()).containsExactly(column(0));
        });

        // Declined (negative) constant leaves neverFails = false and preserves $try
        Expression invalidTry = tryExpression(new Call(function, List.of(column(0), constant(-5))));
        assertThat(optimize(invalidTry)).isEmpty();

        // Specialization with neverFails = false keeps $try
        ResolvedFunction mayFailFunction = functionResolution.resolveFunction("constant_specialized_add", fromTypes(BigintType.BIGINT, BigintType.BIGINT));
        Expression mayFailTry = tryExpression(new Call(mayFailFunction, List.of(column(0), constant(5))));
        Expression optimizedMayFail = optimize(mayFailTry).orElseThrow();
        assertThat(optimizedMayFail).isInstanceOfSatisfying(Call.class, call ->
                assertThat(call.function().name().functionName()).isEqualTo(TRY_FUNCTION_NAME));

        // @PartialEvaluation(perInstance = true, neverFails = true) removes $try and runs per-instance
        ResolvedFunction perInstanceFunction = functionResolution.resolveFunction("per_instance_never_failing_constant_add", fromTypes(BigintType.BIGINT, BigintType.BIGINT));
        assertThat(perInstanceFunction.neverFails()).isFalse();
        Expression perInstanceTry = tryExpression(new Call(perInstanceFunction, List.of(column(0), constant(5))));
        Expression optimizedPerInstance = optimize(perInstanceTry).orElseThrow();
        assertThat(optimizedPerInstance).isInstanceOfSatisfying(Call.class, call -> {
            assertThat(call.function().name().functionName()).isEqualTo("$partial$" + perInstanceFunction.name().functionName());
            assertThat(call.function().neverFails()).isTrue();
            assertThat(call.function().partialApplication())
                    .hasValueSatisfying(partial -> assertThat(partial.boundArguments().keySet()).containsExactly(1));
        });
        assertThat(longs(projectExpression(optimizedPerInstance, bigints(10L, 20L)))).containsExactly(15L, 25L);
        assertThat(SPECIALIZED_CALLS).hasValue(2);
        assertThat(ROW_CALLS).hasValue(0);
    }

    @Test
    public void testErrorPropagatesFromPartialEvaluation()
    {
        ResolvedFunction function = functionResolution.resolveFunction("error_throwing_constant_add", fromTypes(BigintType.BIGINT, BigintType.BIGINT));
        Expression evaluatorError = new Call(function, List.of(column(0), constant(1)));
        assertThatThrownBy(() -> optimize(evaluatorError))
                .isInstanceOf(AssertionError.class)
                .hasMessage("evaluator boom");

        Expression constructorError = new Call(function, List.of(column(0), constant(2)));
        assertThatThrownBy(() -> optimize(constructorError))
                .isInstanceOf(AssertionError.class)
                .hasMessage("constructor boom");

        Expression evaluatorImplError = new Call(function, List.of(column(0), constant(3)));
        assertTrinoExceptionThrownBy(() -> optimize(evaluatorImplError))
                .hasErrorCode(FUNCTION_IMPLEMENTATION_ERROR)
                .hasMessage("evaluator impl error");

        Expression constructorImplError = new Call(function, List.of(column(0), constant(4)));
        assertTrinoExceptionThrownBy(() -> optimize(constructorImplError))
                .hasErrorCode(FUNCTION_IMPLEMENTATION_ERROR)
                .hasMessage("constructor impl error");
    }

    @Test
    public void testPartialEvaluatorAlgebraicReductions()
    {
        // Adding 0 reduces to identity (c0), preserving NULL -> NULL
        Expression identity = optimizeCall("algebraic_constant_add", List.of(column(0), constant(0)));
        assertThat(identity).isEqualTo(column(0));
        assertThat(assertions.expression("algebraic_constant_add(CAST(NULL AS bigint), BIGINT '0')"))
                .isNull(BigintType.BIGINT);

        // Other constants specialize normally
        Expression specialized = optimizeCall("algebraic_constant_add", List.of(column(0), constant(5)));
        assertThat(specialized).isInstanceOfSatisfying(Call.class, call ->
                assertThat(call.function().partialApplication().orElseThrow().boundArguments().keySet()).containsExactly(1));
        assertThat(longs(projectExpression(specialized, bigints(10L, 20L)))).containsExactly(15L, 25L);
        assertThat(SPECIALIZED_CALLS).hasValue(2);
    }

    @Test
    public void testDifferentConstantsShareTemplate()
    {
        PageFunctionCompiler compiler = functionResolution.getPageFunctionCompiler(100);
        Block values = bigints(10L, 20L);
        Map<Symbol, Integer> layout = layout(values);

        // Stateless specialization shares a single template across different constant values
        Expression first = optimizeCall("constant_specialized_add", List.of(column(0), constant(101)));
        Expression second = optimizeCall("constant_specialized_add", List.of(column(0), constant(102)));
        Expression third = optimizeCall("constant_specialized_add", List.of(column(0), constant(103)));

        assertThat(longs(runProjection(compiler, first, layout, values))).containsExactly(111L, 121L);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(1);
        assertThat(longs(runProjection(compiler, second, layout, values))).containsExactly(112L, 122L);
        assertThat(longs(runProjection(compiler, third, layout, values))).containsExactly(113L, 123L);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(1);
        assertThat(compiler.getProjectionTemplateCache().getRequestCount()).isEqualTo(3);
        assertThat(compiler.getProjectionTemplateCache().getHitRate()).isEqualTo(2.0 / 3.0);
        assertThat(SPECIALIZED_CALLS).hasValue(6);
        assertThat(ROW_CALLS).hasValue(0);

        // Per-instance specialization also shares a single template across different constant values
        resetCounters();
        Expression perInstanceFirst = optimizeCall("per_instance_constant_add", List.of(column(0), constant(201)));
        Expression perInstanceSecond = optimizeCall("per_instance_constant_add", List.of(column(0), constant(202)));
        assertThat(longs(runProjection(compiler, perInstanceFirst, layout, values))).containsExactly(211L, 221L);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(2);
        assertThat(longs(runProjection(compiler, perInstanceSecond, layout, values))).containsExactly(212L, 222L);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(2);
        assertThat(compiler.getProjectionTemplateCache().getRequestCount()).isEqualTo(5);
        assertThat(SPECIALIZED_CALLS).hasValue(4);
        assertThat(ROW_CALLS).hasValue(0);
    }

    @Test
    public void testRepeatedResolvedFunctionDoesNotMisrouteTemplate()
    {
        PageFunctionCompiler compiler = functionResolution.getPageFunctionCompiler(100);
        ResolvedFunction subtractOperator = functionResolution.resolveOperator(OperatorType.SUBTRACT, List.of(BigintType.BIGINT, BigintType.BIGINT));
        Block leftValues = bigints(10L, 20L);
        Block rightValues = bigints(1L, 3L);
        Map<Symbol, Integer> layout = layout(leftValues, rightValues);

        // Reuse the exact same partially evaluated ResolvedFunction across two calls on distinct inputs
        Call sharedCall = assertPartiallyEvaluated(optimizeCall("constant_specialized_add", List.of(column(0), constant(5))));
        Expression first = new Call(subtractOperator, List.of(
                sharedCall,
                new Call(sharedCall.function(), List.of(column(1)))));
        assertThat(longs(runProjection(compiler, first, layout, leftValues, rightValues))).containsExactly(9L, 17L);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(1);
        assertThat(SPECIALIZED_CALLS).hasValue(4);
        assertThat(ROW_CALLS).hasValue(0);

        // Equal literals at both positions reuse the template safely: (c0 + 7) - (c1 + 7) == c0 - c1
        resetCounters();
        Expression sameLiterals = new Call(subtractOperator, List.of(
                assertPartiallyEvaluated(optimizeCall("constant_specialized_add", List.of(column(0), constant(7)))),
                assertPartiallyEvaluated(optimizeCall("constant_specialized_add", List.of(column(1), constant(7))))));
        assertThat(longs(runProjection(compiler, sameLiterals, layout, leftValues, rightValues))).containsExactly(9L, 17L);
        assertThat(compiler.getProjectionTemplateCache().getHitRate()).isEqualTo(0.5);
        assertThat(SPECIALIZED_CALLS).hasValue(4);
        assertThat(ROW_CALLS).hasValue(0);

        // Distinct literals at those two positions must NOT misroute or swap bindings: (c0 + 10) - (c1 + 20)
        resetCounters();
        Expression distinctLiterals = new Call(subtractOperator, List.of(
                assertPartiallyEvaluated(optimizeCall("constant_specialized_add", List.of(column(0), constant(10)))),
                assertPartiallyEvaluated(optimizeCall("constant_specialized_add", List.of(column(1), constant(20))))));
        assertThat(longs(runProjection(compiler, distinctLiterals, layout, leftValues, rightValues))).containsExactly(-1L, 7L);
        assertThat(SPECIALIZED_CALLS).hasValue(4);
        assertThat(ROW_CALLS).hasValue(0);
    }

    @Test
    public void testBooleanAndNullConstantTemplateReuse()
    {
        PageFunctionCompiler compiler = functionResolution.getPageFunctionCompiler(100);
        ResolvedFunction addOperator = functionResolution.resolveOperator(OperatorType.ADD, List.of(BigintType.BIGINT, BigintType.BIGINT));
        Block values = bigints(10L, 20L);
        Map<Symbol, Integer> layout = layout(values);

        // Boolean constants are part of the template key (DerivedArgument.Fixed)
        Expression negateTrue1 = assertPartiallyEvaluated(optimizeCall("boolean_constant_add", List.of(column(0), new Constant(BooleanType.BOOLEAN, true), constant(3))));
        Expression negateTrue2 = assertPartiallyEvaluated(optimizeCall("boolean_constant_add", List.of(column(0), new Constant(BooleanType.BOOLEAN, true), constant(4))));
        Expression negateFalse = assertPartiallyEvaluated(optimizeCall("boolean_constant_add", List.of(column(0), new Constant(BooleanType.BOOLEAN, false), constant(3))));
        assertThat(longs(runProjection(compiler, negateTrue1, layout, values))).containsExactly(7L, 17L);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(1);
        assertThat(longs(runProjection(compiler, negateTrue2, layout, values))).containsExactly(6L, 16L);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(1);
        assertThat(longs(runProjection(compiler, negateFalse, layout, values))).containsExactly(13L, 23L);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(2);
        assertThat(SPECIALIZED_CALLS).hasValue(6);
        assertThat(ROW_CALLS).hasValue(0);

        // Nullable null constant uses a separate template from non-null constants; vary an outer literal so projection cache misses and hits the template cache
        resetCounters();
        Expression nullFirst = new Call(addOperator, List.of(
                assertPartiallyEvaluated(optimizeCall("nullable_constant_specialized_add", List.of(column(0), new Constant(BigintType.BIGINT, null)))),
                constant(1)));
        Expression nullSecond = new Call(addOperator, List.of(
                assertPartiallyEvaluated(optimizeCall("nullable_constant_specialized_add", List.of(column(0), new Constant(BigintType.BIGINT, null)))),
                constant(2)));
        Expression nonNullFirst = new Call(addOperator, List.of(
                assertPartiallyEvaluated(optimizeCall("nullable_constant_specialized_add", List.of(column(0), constant(5)))),
                constant(1)));
        Expression nonNullSecond = new Call(addOperator, List.of(
                assertPartiallyEvaluated(optimizeCall("nullable_constant_specialized_add", List.of(column(0), constant(9)))),
                constant(2)));
        assertThat(longs(runProjection(compiler, nullFirst, layout, values))).containsExactly(111L, 121L);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(3);
        long requestsBeforeSecondNull = compiler.getProjectionTemplateCache().getRequestCount();
        assertThat(longs(runProjection(compiler, nullSecond, layout, values))).containsExactly(112L, 122L);
        assertThat(compiler.getProjectionTemplateCache().getRequestCount()).isEqualTo(requestsBeforeSecondNull + 1);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(3);
        assertThat(longs(runProjection(compiler, nonNullFirst, layout, values))).containsExactly(16L, 26L);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(4);
        assertThat(longs(runProjection(compiler, nonNullSecond, layout, values))).containsExactly(21L, 31L);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(4);
        assertThat(SPECIALIZED_CALLS).hasValue(8);
        assertThat(ROW_CALLS).hasValue(0);
    }

    @Test
    public void testDeclinedCallDoesNotPoisonTemplateCache()
    {
        PageFunctionCompiler compiler = functionResolution.getPageFunctionCompiler(100);
        Block values = bigints(10L, 20L);
        Map<Symbol, Integer> layout = layout(values);

        // First compile a call whose specialization was declined (-1)
        Expression declined = optimizeCall("failing_constant_specialized_add", List.of(column(0), constant(-1)));
        assertThat(declined).isInstanceOfSatisfying(Call.class, call ->
                assertThat(call.function().partialApplication()).isEmpty());
        assertThat(longs(runProjection(compiler, declined, layout, values))).containsExactly(9L, 19L);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(1);
        assertThat(SPECIALIZED_CALLS).hasValue(0);
        assertThat(ROW_CALLS).hasValue(2);

        // Subsequent valid constant (1) must NOT hit the unspecialized template and lose specialization
        resetCounters();
        Expression specialized = optimizeCall("failing_constant_specialized_add", List.of(column(0), constant(1)));
        assertThat(specialized).isInstanceOfSatisfying(Call.class, call ->
                assertThat(call.function().partialApplication().orElseThrow().boundArguments().keySet()).containsExactly(1));
        assertThat(longs(runProjection(compiler, specialized, layout, values))).containsExactly(11L, 21L);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(2);
        assertThat(SPECIALIZED_CALLS).hasValue(2);
        assertThat(ROW_CALLS).hasValue(0);

        // And a second valid constant (2) DOES share the specialized template
        resetCounters();
        Expression specializedSecond = optimizeCall("failing_constant_specialized_add", List.of(column(0), constant(2)));
        assertThat(longs(runProjection(compiler, specializedSecond, layout, values))).containsExactly(12L, 22L);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(2);
        assertThat(compiler.getProjectionTemplateCache().getRequestCount()).isEqualTo(3);
        assertThat(compiler.getProjectionTemplateCache().getHitRate()).isEqualTo(1.0 / 3.0);
        assertThat(SPECIALIZED_CALLS).hasValue(2);
        assertThat(ROW_CALLS).hasValue(0);
    }

    @Test
    public void testFallsBackForRuntimeArgument()
    {
        assertThat(assertions.query("SELECT constant_specialized_add(v, i) FROM (VALUES (BIGINT '10', BIGINT '7'), (BIGINT '20', BIGINT '8')) t(v, i) WHERE rand() >= 0"))
                .matches("VALUES BIGINT '17', BIGINT '28'");
        assertThat(CONSTRUCTOR_CALLS).hasValue(0);
        assertThat(SPECIALIZED_CALLS).hasValue(0);
        assertThat(ROW_CALLS).hasValue(2);
    }

    @Test
    public void testNullableAndNonNullableNullConstants()
    {
        Block nullable = projectCall("nullable_constant_specialized_add", List.of(column(0), new Constant(BigintType.BIGINT, null)), bigints(10L, 20L));
        assertThat(longs(nullable)).containsExactly(110L, 120L);
        assertThat(SPECIALIZED_CALLS).hasValue(2);
        assertThat(ROW_CALLS).hasValue(0);

        resetCounters();
        // Non-nullable null constant is folded to NULL by EvaluateCallWithNullInput
        Expression nonNullable = optimizeCall("constant_specialized_add", List.of(column(0), new Constant(BigintType.BIGINT, null)));
        assertThat(nonNullable).isEqualTo(new Constant(BigintType.BIGINT, null));
        assertThat(CONSTRUCTOR_CALLS).hasValue(0);
        assertThat(SPECIALIZED_CALLS).hasValue(0);
        assertThat(ROW_CALLS).hasValue(0);
    }

    @Test
    public void testNullRemainingArgumentSkipsSpecializedInvocation()
    {
        Block result = projectCall("constant_specialized_add", List.of(column(0), constant(7)), bigints(10L, null));
        assertThat(BigintType.BIGINT.getLong(result, 0)).isEqualTo(17);
        assertThat(result.isNull(1)).isTrue();
        assertThat(SPECIALIZED_CALLS).hasValue(1);
        assertThat(ROW_CALLS).hasValue(0);
    }

    @Test
    public void testColumnarFilter()
    {
        ColumnarFilterCompiler compiler = new ColumnarFilterCompiler(functionResolution.getPlannerContext(), 100);
        Block values = bigints(5L, 10L, 15L);
        Map<Symbol, Integer> layout = layout(values);

        // Two different constants share a single compiled template while evaluating with their own state
        Expression gt7Expr = optimizeCall("constant_specialized_greater_than", List.of(column(0), constant(7)));
        Expression gt12Expr = optimizeCall("constant_specialized_greater_than", List.of(column(0), constant(12)));
        ColumnarFilter gt7 = compiler.generateFilter(SQL_STANDARD, gt7Expr, layout).orElseThrow().get();
        assertThat(compiler.getFilterTemplateCache().size()).isEqualTo(1);
        ColumnarFilter gt12 = compiler.generateFilter(SQL_STANDARD, gt12Expr, layout).orElseThrow().get();
        assertThat(compiler.getFilterTemplateCache().size()).isEqualTo(1);
        assertThat(compiler.getFilterTemplateCache().getRequestCount()).isEqualTo(2);
        assertThat(compiler.getFilterTemplateCache().getHitRate()).isEqualTo(0.5);

        assertThat(runFilter(gt7, values)).containsExactly(1, 2);
        assertThat(runFilter(gt12, values)).containsExactly(2);
        assertThat(SPECIALIZED_CALLS).hasValue(6);
        assertThat(ROW_CALLS).hasValue(0);

        // Per-instance partial evaluation in ColumnarFilter also shares a single template
        resetCounters();
        Expression perInstanceGt7Expr = optimizeCall("per_instance_constant_greater_than", List.of(column(0), constant(7)));
        Expression perInstanceGt12Expr = optimizeCall("per_instance_constant_greater_than", List.of(column(0), constant(12)));
        ColumnarFilter perInstanceGt7 = compiler.generateFilter(SQL_STANDARD, perInstanceGt7Expr, layout).orElseThrow().get();
        assertThat(compiler.getFilterTemplateCache().size()).isEqualTo(2);
        ColumnarFilter perInstanceGt12 = compiler.generateFilter(SQL_STANDARD, perInstanceGt12Expr, layout).orElseThrow().get();
        assertThat(compiler.getFilterTemplateCache().size()).isEqualTo(2);
        assertThat(compiler.getFilterTemplateCache().getRequestCount()).isEqualTo(4);
        assertThat(runFilter(perInstanceGt7, values)).containsExactly(1, 2);
        assertThat(runFilter(perInstanceGt12, values)).containsExactly(2);
        assertThat(SPECIALIZED_CALLS).hasValue(6);
        assertThat(ROW_CALLS).hasValue(0);

        // Runtime second argument falls back to row implementation
        resetCounters();
        Block bounds = bigints(7L, 7L, 4L);
        Expression runtimeExpr = optimizeCall("constant_specialized_greater_than", List.of(column(0), column(1)));
        ColumnarFilter runtime = compiler.generateFilter(SQL_STANDARD, runtimeExpr, layout(values, bounds)).orElseThrow().get();
        assertThat(runFilter(runtime, values, bounds)).containsExactly(1, 2);
        assertThat(SPECIALIZED_CALLS).hasValue(0);
        assertThat(ROW_CALLS).hasValue(3);
    }

    @Test
    public void testMultipleSpecializationsSelection()
    {
        // ConstantLowAndHigh sorts alphabetically after ConstantLow, so selecting it proves ordering by constant count
        assertThat(longs(projectCall("constant_specialized_clamp", List.of(column(0), constant(1), constant(5)), bigints(10L, 0L, 3L))))
                .containsExactly(5L, 1L, 3L);
        assertThat(SPECIALIZED_CALLS).hasValue(3);
        assertThat(SECONDARY_SPECIALIZED_CALLS).hasValue(0);
        assertThat(ROW_CALLS).hasValue(0);

        resetCounters();
        assertThat(longs(projectCall("constant_specialized_clamp", List.of(column(0), constant(1), column(1)), bigints(10L, 0L), bigints(5L, 5L))))
                .containsExactly(5L, 1L);
        assertThat(SECONDARY_SPECIALIZED_CALLS).hasValue(2);
        assertThat(SPECIALIZED_CALLS).hasValue(0);
        assertThat(ROW_CALLS).hasValue(0);

        resetCounters();
        assertThat(longs(projectCall("constant_specialized_clamp", List.of(column(0), column(1), column(2)), bigints(10L), bigints(1L), bigints(5L))))
                .containsExactly(5L);
        assertThat(ROW_CALLS).hasValue(1);
        assertThat(SPECIALIZED_CALLS).hasValue(0);
        assertThat(SECONDARY_SPECIALIZED_CALLS).hasValue(0);
    }

    @Test
    public void testColumnarScalarAndConstantSpecializationCoexist()
    {
        assertThat(longs(projectCall("columnar_and_constant_add", List.of(column(0), constant(7)), bigints(10L, 20L))))
                .containsExactly(17L, 27L);
        assertThat(COLUMNAR_CALLS).hasValue(1);
        assertThat(SPECIALIZED_CALLS).hasValue(0);
        assertThat(ROW_CALLS).hasValue(0);

        resetCounters();
        ResolvedFunction function = functionResolution.resolveFunction("columnar_and_constant_add", fromTypes(BigintType.BIGINT, BigintType.BIGINT));
        Call nested = new Call(function, List.of(new Call(function, List.of(column(0), constant(7))), constant(3)));
        Expression optimizedNested = optimize(nested).orElse(nested);
        assertThat(longs(projectExpression(optimizedNested, bigints(10L, 20L)))).containsExactly(20L, 30L);
        assertThat(COLUMNAR_CALLS).hasValue(0);
        assertThat(SPECIALIZED_CALLS).hasValue(4);
        assertThat(ROW_CALLS).hasValue(0);
    }

    private Optional<Expression> optimize(Expression expression)
    {
        return optimizer.process(expression, testSession(), emptySymbolAllocator(), ImmutableMap.of());
    }

    private Expression tryExpression(Expression body)
    {
        return BuiltinFunctionCallBuilder.resolve(functionResolution.getPlannerContext().getMetadata(), getCharVarcharCoercion(testSession()))
                .setName(TRY_FUNCTION_NAME)
                .addArgument(new FunctionType(ImmutableList.of(), body.type()), new Lambda(ImmutableList.of(), body))
                .build();
    }

    private static Reference column(int channel)
    {
        return new Reference(BigintType.BIGINT, "c" + channel);
    }

    private static Constant constant(long value)
    {
        return new Constant(BigintType.BIGINT, value);
    }

    private static Block bigints(Long... values)
    {
        BlockBuilder builder = BigintType.BIGINT.createFixedSizeBlockBuilder(values.length);
        for (Long value : values) {
            if (value == null) {
                builder.appendNull();
            }
            else {
                BigintType.BIGINT.writeLong(builder, value);
            }
        }
        return builder.build();
    }

    private static List<Long> longs(Block block)
    {
        return IntStream.range(0, block.getPositionCount())
                .mapToObj(position -> BigintType.BIGINT.getLong(block, position))
                .toList();
    }

    private static Map<Symbol, Integer> layout(Block... columns)
    {
        return IntStream.range(0, columns.length)
                .boxed()
                .collect(toImmutableMap(channel -> new Symbol(BigintType.BIGINT, "c" + channel), channel -> channel));
    }

    private static Call assertPartiallyEvaluated(Expression expression)
    {
        assertThat(expression).isInstanceOf(Call.class);
        Call call = (Call) expression;
        assertThat(call.function().partialApplication()).isPresent();
        return call;
    }

    private Expression optimizeCall(String functionName, List<Expression> arguments)
    {
        ResolvedFunction function = functionResolution.resolveFunction(functionName, fromTypes(arguments.stream().map(Expression::type).toList()));
        Call call = new Call(function, arguments);
        return optimize(call).orElse(call);
    }

    private Block projectCall(String functionName, List<Expression> arguments, Block... columns)
    {
        return projectExpression(optimizeCall(functionName, arguments), columns);
    }

    private Block projectExpression(Expression expression, Block... columns)
    {
        return runProjection(functionResolution.getPageFunctionCompiler(), expression, layout(columns), columns);
    }

    private static Block runProjection(PageFunctionCompiler compiler, Expression expression, Map<Symbol, Integer> layout, Block... columns)
    {
        PageProjection projection = compiler.compileProjection(expression, layout, SQL_STANDARD, Optional.empty()).get();
        SourcePage inputPage = projection.getInputChannels().getInputChannels(SourcePage.create(new Page(columns)));
        return projection.project(SESSION, inputPage, SelectedPositions.positionsRange(0, columns[0].getPositionCount()));
    }

    private static int[] runFilter(ColumnarFilter filter, Block... columns)
    {
        SourcePage inputPage = filter.getInputChannels().getInputChannels(SourcePage.create(new Page(columns)));
        int[] outputPositions = new int[columns[0].getPositionCount()];
        int count = filter.filterPositionsRange(SESSION, outputPositions, 0, columns[0].getPositionCount(), inputPage);
        return Arrays.copyOf(outputPositions, count);
    }

    @ScalarFunction("constant_specialized_add")
    public static final class ConstantAdd
    {
        @SqlType(BIGINT)
        public static long add(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            ROW_CALLS.incrementAndGet();
            return value + increment;
        }

        @PartialEvaluation
        public static final class ConstantIncrement
        {
            private final long increment;

            public ConstantIncrement(@ConstantArgument(1) long increment)
            {
                CONSTRUCTOR_CALLS.incrementAndGet();
                this.increment = increment;
            }

            @SqlType(BIGINT)
            public long add(@SqlType(BIGINT) long value)
            {
                SPECIALIZED_CALLS.incrementAndGet();
                return value + increment;
            }
        }
    }

    @ScalarFunction("per_instance_constant_add")
    public static final class PerInstanceConstantAdd
    {
        @SqlType(BIGINT)
        public static long add(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            ROW_CALLS.incrementAndGet();
            return value + increment;
        }

        @PartialEvaluation(perInstance = true)
        public static final class ConstantIncrement
        {
            private final long increment;

            public ConstantIncrement(@ConstantArgument(1) long increment)
            {
                CONSTRUCTOR_CALLS.incrementAndGet();
                this.increment = increment;
            }

            @SqlType(BIGINT)
            public long add(@SqlType(BIGINT) long value)
            {
                SPECIALIZED_CALLS.incrementAndGet();
                return value + increment;
            }
        }
    }

    @ScalarFunction("never_failing_constant_add")
    public static final class NeverFailingConstantAdd
    {
        @SqlType(BIGINT)
        public static long add(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            if (increment < 0) {
                throw new IllegalArgumentException("negative increment");
            }
            ROW_CALLS.incrementAndGet();
            return value + increment;
        }

        @PartialEvaluation(neverFails = true)
        public record ConstantIncrement(@ConstantArgument(1) long increment)
        {
            public ConstantIncrement
            {
                if (increment < 0) {
                    throw new IllegalArgumentException("negative increment");
                }
            }

            @SqlType(BIGINT)
            public long add(@SqlType(BIGINT) long value)
            {
                SPECIALIZED_CALLS.incrementAndGet();
                return value + increment;
            }
        }
    }

    @ScalarFunction("algebraic_constant_add")
    public static final class AlgebraicConstantAdd
    {
        @SqlType(BIGINT)
        public static long add(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            ROW_CALLS.incrementAndGet();
            return value + increment;
        }

        @PartialEvaluator
        public static Optional<PartialEvaluationResult.Identity> partiallyEvaluate(@ConstantArgument(1) long increment)
        {
            if (increment == 0) {
                return Optional.of(new PartialEvaluationResult.Identity(0));
            }
            return Optional.empty();
        }

        @PartialEvaluation
        public record ConstantIncrement(@ConstantArgument(1) long increment)
        {
            @SqlType(BIGINT)
            public long add(@SqlType(BIGINT) long value)
            {
                SPECIALIZED_CALLS.incrementAndGet();
                return value + increment;
            }
        }
    }

    @ScalarFunction("mixed_nullable_evaluator")
    public static final class MixedNullableEvaluatorFunction
    {
        @SqlType(BIGINT)
        public static long apply(@SqlNullable @SqlType(BIGINT) Long a, @SqlNullable @SqlType(BIGINT) Long b, @SqlType(BIGINT) long value)
        {
            return value + (a == null ? 0 : a) + (b == null ? 0 : b);
        }

        @PartialEvaluator
        public static Optional<PartialEvaluationResult.Identity> partiallyEvaluate(@SqlNullable @ConstantArgument(0) Long a, @ConstantArgument(1) long b)
        {
            EVALUATOR_CALLS.incrementAndGet();
            if (a == null && b == 0) {
                return Optional.of(new PartialEvaluationResult.Identity(2));
            }
            return Optional.empty();
        }
    }

    @ScalarFunction("generic_constant_echo")
    public static final class GenericConstantEcho
    {
        @TypeParameter("T")
        @SqlType("T")
        public static Object echo(@SqlType("T") Object value, @SqlType("T") Object constant)
        {
            ROW_CALLS.incrementAndGet();
            return constant;
        }

        @PartialEvaluation
        public static final class ConstantValue
        {
            private final Object constant;

            @TypeParameter("T")
            public ConstantValue(@ConstantArgument(1) Object constant)
            {
                this.constant = constant;
            }

            @TypeParameter("T")
            @SqlType("T")
            public Object echo(@SqlType("T") Object value)
            {
                SPECIALIZED_CALLS.incrementAndGet();
                return constant;
            }
        }
    }

    public static final class FunctionSetConstantAdd
    {
        @ScalarFunction("function_set_constant_add")
        @SqlType(BIGINT)
        public static long add(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            ROW_CALLS.incrementAndGet();
            return value + increment;
        }

        @ScalarFunction("function_set_constant_add")
        @PartialEvaluation
        public record ConstantIncrement(@ConstantArgument(1) long increment)
        {
            public ConstantIncrement
            {
                CONSTRUCTOR_CALLS.incrementAndGet();
            }

            @SqlType(BIGINT)
            public long add(@SqlType(BIGINT) long value)
            {
                SPECIALIZED_CALLS.incrementAndGet();
                return value + increment;
            }
        }
    }

    @ScalarFunction("nullable_constant_specialized_add")
    public static final class NullableConstantAdd
    {
        @SqlType(BIGINT)
        public static long add(@SqlType(BIGINT) long value, @SqlNullable @SqlType(BIGINT) Long increment)
        {
            ROW_CALLS.incrementAndGet();
            return value + (increment == null ? 100 : increment);
        }

        @PartialEvaluation
        public static final class ConstantIncrement
        {
            private final Long increment;

            public ConstantIncrement(@ConstantArgument(1) Long increment)
            {
                CONSTRUCTOR_CALLS.incrementAndGet();
                this.increment = increment;
            }

            @SqlType(BIGINT)
            public long add(@SqlType(BIGINT) long value)
            {
                SPECIALIZED_CALLS.incrementAndGet();
                return value + (increment == null ? 100 : increment);
            }
        }
    }

    @ScalarFunction("failing_constant_specialized_add")
    public static final class FailingConstantAdd
    {
        @SqlType(BIGINT)
        public static long add(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            ROW_CALLS.incrementAndGet();
            return value + increment;
        }

        @PartialEvaluation
        public static final class ConstantIncrement
        {
            private final long increment;

            public ConstantIncrement(@ConstantArgument(1) long increment)
            {
                if (increment < 0) {
                    throw new IllegalArgumentException("negative increment");
                }
                this.increment = increment;
            }

            @SqlType(BIGINT)
            public long add(@SqlType(BIGINT) long value)
            {
                SPECIALIZED_CALLS.incrementAndGet();
                return value + increment;
            }
        }
    }

    @ScalarFunction("constant_specialized_greater_than")
    public static final class ConstantGreaterThan
    {
        @SqlType(StandardTypes.BOOLEAN)
        public static boolean greaterThan(@SqlType(BIGINT) long value, @SqlType(BIGINT) long bound)
        {
            ROW_CALLS.incrementAndGet();
            return value > bound;
        }

        @PartialEvaluation
        public record ConstantBound(@ConstantArgument(1) long bound)
        {
            @SqlType(StandardTypes.BOOLEAN)
            public boolean greaterThan(@SqlType(BIGINT) long value)
            {
                SPECIALIZED_CALLS.incrementAndGet();
                return value > bound;
            }
        }
    }

    @ScalarFunction("constant_specialized_clamp")
    public static final class ConstantClamp
    {
        @SqlType(BIGINT)
        public static long clamp(@SqlType(BIGINT) long value, @SqlType(BIGINT) long low, @SqlType(BIGINT) long high)
        {
            ROW_CALLS.incrementAndGet();
            return Math.min(Math.max(value, low), high);
        }

        @PartialEvaluation
        public record ConstantLow(@ConstantArgument(1) long low)
        {
            @SqlType(BIGINT)
            public long clamp(@SqlType(BIGINT) long value, @SqlType(BIGINT) long high)
            {
                SECONDARY_SPECIALIZED_CALLS.incrementAndGet();
                return Math.min(Math.max(value, low), high);
            }
        }

        @PartialEvaluation
        public record ConstantLowAndHigh(@ConstantArgument(1) long low, @ConstantArgument(2) long high)
        {
            @SqlType(BIGINT)
            public long clamp(@SqlType(BIGINT) long value)
            {
                SPECIALIZED_CALLS.incrementAndGet();
                return Math.min(Math.max(value, low), high);
            }
        }
    }

    @ScalarFunction("columnar_and_constant_add")
    public static final class ColumnarAndConstantAdd
    {
        @SqlType(BIGINT)
        public static long add(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            ROW_CALLS.incrementAndGet();
            return value + increment;
        }

        @ColumnarScalar
        @SqlType(BIGINT)
        public static Block addColumnar(io.trino.spi.function.SelectedPositions selectedPositions, @SqlType(BIGINT) Block values, @SqlType(BIGINT) Block increments)
        {
            COLUMNAR_CALLS.incrementAndGet();
            BlockBuilder builder = BigintType.BIGINT.createFixedSizeBlockBuilder(selectedPositions.size());
            for (int index = 0; index < selectedPositions.size(); index++) {
                int position = selectedPositions.position(index);
                BigintType.BIGINT.writeLong(builder, BigintType.BIGINT.getLong(values, position) + BigintType.BIGINT.getLong(increments, position));
            }
            return builder.build();
        }

        @PartialEvaluation
        public record ConstantIncrement(@ConstantArgument(1) long increment)
        {
            @SqlType(BIGINT)
            public long add(@SqlType(BIGINT) long value)
            {
                SPECIALIZED_CALLS.incrementAndGet();
                return value + increment;
            }
        }
    }

    @ScalarFunction("per_instance_never_failing_constant_add")
    public static final class PerInstanceNeverFailingConstantAdd
    {
        @SqlType(BIGINT)
        public static long add(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            if (increment < 0) {
                throw new IllegalArgumentException("negative increment");
            }
            ROW_CALLS.incrementAndGet();
            return value + increment;
        }

        @PartialEvaluation(perInstance = true, neverFails = true)
        public static final class ConstantIncrement
        {
            private final long increment;

            public ConstantIncrement(@ConstantArgument(1) long increment)
            {
                if (increment < 0) {
                    throw new IllegalArgumentException("negative increment");
                }
                this.increment = increment;
            }

            @SqlType(BIGINT)
            public long add(@SqlType(BIGINT) long value)
            {
                SPECIALIZED_CALLS.incrementAndGet();
                return value + increment;
            }
        }
    }

    @ScalarFunction("boolean_constant_add")
    public static final class BooleanConstantAdd
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(StandardTypes.BOOLEAN) boolean negate, @SqlType(BIGINT) long delta)
        {
            ROW_CALLS.incrementAndGet();
            return negate ? value - delta : value + delta;
        }

        @PartialEvaluation
        public record ConstantFlagAndDelta(@ConstantArgument(1) boolean negate, @ConstantArgument(2) long delta)
        {
            @SqlType(BIGINT)
            public long apply(@SqlType(BIGINT) long value)
            {
                SPECIALIZED_CALLS.incrementAndGet();
                return negate ? value - delta : value + delta;
            }
        }
    }

    @ScalarFunction("per_instance_constant_greater_than")
    public static final class PerInstanceConstantGreaterThan
    {
        @SqlType(StandardTypes.BOOLEAN)
        public static boolean greaterThan(@SqlType(BIGINT) long value, @SqlType(BIGINT) long bound)
        {
            ROW_CALLS.incrementAndGet();
            return value > bound;
        }

        @PartialEvaluation(perInstance = true)
        public static final class ConstantBound
        {
            private final long bound;

            public ConstantBound(@ConstantArgument(1) long bound)
            {
                this.bound = bound;
            }

            @SqlType(StandardTypes.BOOLEAN)
            public boolean greaterThan(@SqlType(BIGINT) long value)
            {
                SPECIALIZED_CALLS.incrementAndGet();
                return value > bound;
            }
        }
    }

    @ScalarFunction("error_throwing_constant_add")
    public static final class ErrorThrowingConstantAdd
    {
        @SqlType(BIGINT)
        public static long add(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluator
        public static Optional<PartialEvaluationResult.Identity> partiallyEvaluate(@ConstantArgument(1) long increment)
        {
            if (increment == 1) {
                throw new AssertionError("evaluator boom");
            }
            if (increment == 3) {
                throw new TrinoException(FUNCTION_IMPLEMENTATION_ERROR, "evaluator impl error");
            }
            return Optional.empty();
        }

        @PartialEvaluation
        public record ConstantIncrement(@ConstantArgument(1) long increment)
        {
            public ConstantIncrement
            {
                if (increment == 2) {
                    throw new AssertionError("constructor boom");
                }
                if (increment == 4) {
                    throw new TrinoException(FUNCTION_IMPLEMENTATION_ERROR, "constructor impl error");
                }
            }

            @SqlType(BIGINT)
            public long add(@SqlType(BIGINT) long value)
            {
                return value + increment;
            }
        }
    }

    @ScalarFunction(value = "nondeterministic_constant_add", deterministic = false)
    public static final class NonDeterministicConstantAdd
    {
        @SqlType(BIGINT)
        public static long add(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluator
        public static Optional<PartialEvaluationResult.Identity> partiallyEvaluate(@ConstantArgument(1) long increment)
        {
            return Optional.of(new PartialEvaluationResult.Identity(0));
        }
    }
}
