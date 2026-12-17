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
import com.google.common.hash.HashCode;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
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
import io.trino.sql.routine.SqlRoutineHash;
import io.trino.sql.routine.ir.IrReturn;
import io.trino.sql.routine.ir.IrRoutine;
import io.trino.sql.routine.ir.IrVariable;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongUnaryOperator;
import java.util.function.Supplier;

import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FUNCTION;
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
    public void testDirectProviderPartialEvaluation()
    {
        TestingFunctionResolution functions = new TestingFunctionResolution(
                InternalFunctionBundle.builder()
                        .function(new DirectAddFunction())
                        .build());
        IrExpressionOptimizer optimizer = IrExpressionOptimizer.newOptimizer(functions.getPlannerContext());
        ResolvedFunction directAdd = functions.resolveFunction("direct_add", fromTypes(BIGINT, BIGINT));
        Reference input = new Reference(BIGINT, "x");

        // Identity reduction when offset == 0
        Expression zeroCall = new Call(directAdd, List.of(input, new Constant(BIGINT, 0L)));
        assertThat(optimizer.process(zeroCall, testSession(), emptySymbolAllocator(), ImmutableMap.of()))
                .contains(input);

        // Partial evaluation binds constant into ResolvedFunction
        Expression bound = optimize(optimizer, new Call(directAdd, List.of(input, new Constant(BIGINT, 10L))));
        assertThat(bound).isInstanceOfSatisfying(Call.class, call -> {
            assertThat(call.arguments()).containsExactly(input);
            assertThat(call.function().partialApplication()).isPresent();
            assertThat(call.function().neverFails()).isTrue();
        });

        // Interpreter evaluates partially evaluated Call directly
        Object interpreted = functions.getPlannerContext().getExpressionEvaluator()
                .evaluate(bound, testSession(), ImmutableMap.of("x", 5L));
        assertThat(interpreted).isEqualTo(15L);

        // ConnectorExpressionTranslator unbinds back to the original 2-argument call
        assertThat(ConnectorExpressionTranslator.translate(testSession(), bound))
                .hasValueSatisfying(translated -> assertThat(translated).isInstanceOfSatisfying(io.trino.spi.expression.Call.class, call -> {
                    assertThat(call.getFunctionName().getName()).isEqualTo("direct_add");
                    assertThat(call.getArguments()).hasSize(2);
                    assertThat(call.getArguments().get(1)).isEqualTo(new io.trino.spi.expression.Constant(10L, BIGINT));
                }));
    }

    @Test
    public void testDirectProviderTemplateSharing()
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

        Expression first = optimize(optimizer, new Call(directAdd, List.of(input, new Constant(BIGINT, 10L))));
        Expression second = optimize(optimizer, new Call(directAdd, List.of(input, new Constant(BIGINT, 25L))));

        Page page = bigintPage(5L, 7L);
        assertThat(evaluateProjection(compiler, first, layout, page)).containsExactly(15L, 17L);
        assertThat(evaluateProjection(compiler, second, layout, page)).containsExactly(30L, 32L);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(1);
        assertThat(compiler.getProjectionTemplateCache().getHitRate()).isEqualTo(0.5);
    }

    @Test
    public void testDirectProviderDeclineOnInvalidConstant()
    {
        TestingFunctionResolution functions = new TestingFunctionResolution(
                InternalFunctionBundle.builder()
                        .function(new DirectAddFunction())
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
    }

    @Test
    public void testMalformedPartialEvaluationResultFailsPlanning()
    {
        TestingFunctionResolution functions = new TestingFunctionResolution(
                InternalFunctionBundle.builder()
                        .function(new MalformedPartialEvaluationFunction())
                        .build());
        IrExpressionOptimizer optimizer = IrExpressionOptimizer.newOptimizer(functions.getPlannerContext());
        Reference input = new Reference(BIGINT, "x");

        // Malformed result (out-of-range position) fails planning with FUNCTION_IMPLEMENTATION_ERROR
        ResolvedFunction malformed = functions.resolveFunction("malformed_partial", fromTypes(BIGINT, BIGINT));
        Expression malformedCall = new Call(malformed, List.of(input, new Constant(BIGINT, 1L)));
        assertTrinoExceptionThrownBy(() -> optimizer.process(malformedCall, testSession(), emptySymbolAllocator(), ImmutableMap.of()))
                .hasErrorCode(FUNCTION_IMPLEMENTATION_ERROR);
    }

    @Test
    public void testStateRebuildFailurePreservesCause()
    {
        AtomicBoolean failOnRebuild = new AtomicBoolean(false);
        TestingFunctionResolution functions = new TestingFunctionResolution(
                InternalFunctionBundle.builder()
                        .function(new FlakyPartialEvaluationFunction(failOnRebuild))
                        .build());
        IrExpressionOptimizer optimizer = IrExpressionOptimizer.newOptimizer(functions.getPlannerContext());
        ResolvedFunction flaky = functions.resolveFunction("flaky_partial", fromTypes(BIGINT, BIGINT));
        Expression bound = optimize(optimizer, new Call(flaky, List.of(new Reference(BIGINT, "x"), new Constant(BIGINT, 10L))));
        assertThat(bound).isInstanceOf(Call.class);
        ResolvedFunction boundFunction = ((Call) bound).function();
        assertThat(boundFunction.partialApplication()).isPresent();

        failOnRebuild.set(true);
        assertTrinoExceptionThrownBy(() -> functions.getPlannerContext().getFunctionManager().requirePartialEvaluationState(boundFunction))
                .hasErrorCode(FUNCTION_IMPLEMENTATION_ERROR)
                .hasCauseInstanceOf(IllegalStateException.class)
                .hasRootCauseMessage("rebuild failed");
    }

    @Test
    public void testSqlRoutineHashIncludesBoundConstants()
    {
        TestingFunctionResolution functions = new TestingFunctionResolution(
                InternalFunctionBundle.builder()
                        .function(new DirectAddFunction())
                        .build());
        IrExpressionOptimizer optimizer = IrExpressionOptimizer.newOptimizer(functions.getPlannerContext());
        ResolvedFunction directAdd = functions.resolveFunction("direct_add", fromTypes(BIGINT, BIGINT));
        Reference input = new Reference(BIGINT, "x");

        Expression boundTen = optimize(optimizer, new Call(directAdd, List.of(input, new Constant(BIGINT, 10L))));
        Expression boundTwenty = optimize(optimizer, new Call(directAdd, List.of(input, new Constant(BIGINT, 20L))));

        IrVariable parameter = new IrVariable(0, BIGINT, new Constant(BIGINT, null));
        IrRoutine routineTen = new IrRoutine(BIGINT, List.of(parameter), new IrReturn(boundTen));
        IrRoutine routineTwenty = new IrRoutine(BIGINT, List.of(parameter), new IrReturn(boundTwenty));

        Hasher hasherTen = Hashing.sha256().newHasher();
        SqlRoutineHash.hash(routineTen, hasherTen, TESTING_BLOCK_ENCODING_SERDE);
        Hasher hasherTwenty = Hashing.sha256().newHasher();
        SqlRoutineHash.hash(routineTwenty, hasherTwenty, TESTING_BLOCK_ENCODING_SERDE);
        HashCode hashTen = hasherTen.hash();
        HashCode hashTwenty = hasherTwenty.hash();
        assertThat(hashTen).isNotEqualTo(hashTwenty);
    }

    @Test
    public void testInterpreterPerInstanceStateIsolatedByCallSiteAndNullSkipsPrepare()
    {
        AtomicInteger prepareCalls = new AtomicInteger();
        TestingFunctionResolution functions = new TestingFunctionResolution(
                InternalFunctionBundle.builder()
                        .function(new StatefulCallbackFunction(prepareCalls))
                        .build());
        IrExpressionOptimizer optimizer = IrExpressionOptimizer.newOptimizer(functions.getPlannerContext());
        ResolvedFunction stateful = functions.resolveFunction(
                "stateful_apply",
                fromTypes(BIGINT, BIGINT, new FunctionType(List.of(BIGINT), BIGINT)));

        Reference input = new Reference(BIGINT, "x");
        Symbol y = new Symbol(BIGINT, "y");
        Symbol z = new Symbol(BIGINT, "z");

        // Nested call inside outer call's lambda shares the same derived ResolvedFunction but must use separate per-instance state
        Expression inner = new Call(stateful, List.of(new Reference(BIGINT, "y"), new Constant(BIGINT, 10L), new Lambda(List.of(z), new Reference(BIGINT, "z"))));
        Expression nested = new Call(stateful, List.of(input, new Constant(BIGINT, 10L), new Lambda(List.of(y), inner)));
        Expression optimized = optimize(optimizer, nested);
        assertThat(optimized).isInstanceOfSatisfying(Call.class, outerCall -> {
            assertThat(outerCall.function().partialApplication()).isPresent();
            assertThat(outerCall.arguments().get(1)).isInstanceOfSatisfying(Lambda.class, lambda ->
                    assertThat(lambda.body()).isInstanceOfSatisfying(Call.class, innerCall -> {
                        assertThat(innerCall.function()).isEqualTo(outerCall.function());
                        assertThat(innerCall).isNotSameAs(outerCall);
                    }));
        });

        // Outer saves input=7 in its scratch field, invokes callback which runs inner (saving 70 in its own scratch field),
        // then outer reads back its own scratch field (7) + callback result (70 * 10 + 70 = 770) = 777.
        Object result = functions.getPlannerContext().getExpressionEvaluator()
                .evaluate(optimized, testSession(), ImmutableMap.of("x", 7L));
        assertThat(result).isEqualTo(777L);

        // Null non-nullable argument must short-circuit before preparing state
        prepareCalls.set(0);
        Object nullResult = functions.getPlannerContext().getExpressionEvaluator()
                .evaluate(optimized, testSession(), ImmutableMap.of());
        assertThat(nullResult).isNull();
        assertThat(prepareCalls.get()).isEqualTo(0);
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

        assertDerivedLambdaCalls(sameDerived);
        assertDerivedLambdaCalls(diffDerived);

        assertThat(evaluateArrayOfBigintArrays(compiler, sameDerived, layout, page))
                .containsExactly(List.of(1001L), List.of(1001L));
        assertThat(evaluateArrayOfBigintArrays(compiler, diffDerived, layout, page))
                .containsExactly(List.of(1001L), List.of(2001L));
    }

    @Test
    public void testDeclinedConstantsAreNotReEvaluatedAcrossOptimizerPasses()
    {
        AtomicInteger partialEvalCalls = new AtomicInteger();
        TestingFunctionResolution functions = new TestingFunctionResolution(
                InternalFunctionBundle.builder()
                        .function(new CountingTwoArgBindOneFunction(partialEvalCalls))
                        .build());
        IrExpressionOptimizer optimizer = IrExpressionOptimizer.newOptimizer(functions.getPlannerContext());
        ResolvedFunction countingBindMiddle = functions.resolveFunction("counting_bind_middle", fromTypes(BIGINT, BIGINT, BIGINT));

        // Both arg 1 (bound) and arg 2 (declined) are constant initially
        Call callWithTwoConstants = new Call(countingBindMiddle, List.of(new Reference(BIGINT, "x"), new Constant(BIGINT, 10L), new Constant(BIGINT, 20L)));
        Expression optimized = optimize(optimizer, callWithTwoConstants);
        assertThat(partialEvalCalls.get()).isEqualTo(1);
        assertThat(optimized).isInstanceOfSatisfying(Call.class, call ->
                assertThat(call.function().partialApplication())
                        .hasValueSatisfying(partial -> {
                            assertThat(partial.boundArguments().keySet()).containsExactly(1);
                            assertThat(partial.declinedPositions()).containsExactly(2);
                        }));

        // Subsequent optimizer passes over the same call must not invoke partiallyEvaluate again
        assertThat(optimizer.process(optimized, testSession(), emptySymbolAllocator(), ImmutableMap.of())).isEmpty();
        assertThat(optimizer.process(optimized, testSession(), emptySymbolAllocator(), ImmutableMap.of())).isEmpty();
        assertThat(partialEvalCalls.get()).isEqualTo(1);

        // If arg 2 becomes constant in a later pass, partiallyEvaluate runs once to check it and then records position 2 as declined
        partialEvalCalls.set(0);
        Call callWithOneConstant = new Call(countingBindMiddle, List.of(new Reference(BIGINT, "x"), new Constant(BIGINT, 10L), new Reference(BIGINT, "y")));
        Expression firstPass = optimize(optimizer, callWithOneConstant);
        assertThat(partialEvalCalls.get()).isEqualTo(1);
        Expression withNewConstant = optimizer.process(
                        firstPass,
                        testSession(),
                        emptySymbolAllocator(),
                        ImmutableMap.of(new Symbol(BIGINT, "y"), new Constant(BIGINT, 20L)))
                .orElseThrow();
        assertThat(partialEvalCalls.get()).isEqualTo(2);
        assertThat(optimizer.process(withNewConstant, testSession(), emptySymbolAllocator(), ImmutableMap.of())).isEmpty();
        assertThat(partialEvalCalls.get()).isEqualTo(2);
    }

    @Test
    public void testGeneratedPageProjectionCreatesCachedInstancesOncePerProjection()
    {
        AtomicInteger instanceCreations = new AtomicInteger();
        TestingFunctionResolution functions = new TestingFunctionResolution(
                InternalFunctionBundle.builder()
                        .function(new CountingPerInstanceAddFunction(instanceCreations))
                        .build());
        IrExpressionOptimizer optimizer = IrExpressionOptimizer.newOptimizer(functions.getPlannerContext());
        PageFunctionCompiler compiler = functions.getPageFunctionCompiler(100);
        ResolvedFunction countingAdd = functions.resolveFunction("counting_per_instance_add", fromTypes(BIGINT, BIGINT));
        Reference input = new Reference(BIGINT, "x");
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "x"), 0);

        Expression addTen = optimize(optimizer, new Call(countingAdd, List.of(input, new Constant(BIGINT, 10L))));
        Expression addTwenty = optimize(optimizer, new Call(countingAdd, List.of(input, new Constant(BIGINT, 20L))));

        Supplier<PageProjection> projectionSupplier = compiler.compileProjection(addTen, layout, SQL_STANDARD, Optional.empty());
        assertThat(instanceCreations.get()).isEqualTo(0);

        PageProjection firstProjection = projectionSupplier.get();
        assertThat(instanceCreations.get()).isEqualTo(1);

        // Projecting multiple pages on the same projection reuses the cached instance
        for (int pageIndex = 0; pageIndex < 5; pageIndex++) {
            BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(2);
            BIGINT.writeLong(builder, pageIndex);
            BIGINT.writeLong(builder, pageIndex + 100L);
            Page page = new Page(builder.build());
            Block result = firstProjection.project(SESSION, SourcePage.create(page), SelectedPositions.positionsRange(0, 2));
            assertThat(BIGINT.getLong(result, 0)).isEqualTo(pageIndex + 10L);
            assertThat(BIGINT.getLong(result, 1)).isEqualTo(pageIndex + 110L);
        }
        assertThat(instanceCreations.get()).isEqualTo(1);

        // A second projection from the same supplier creates its own cached instance
        PageProjection secondProjection = projectionSupplier.get();
        assertThat(instanceCreations.get()).isEqualTo(2);
        BlockBuilder secondInput = BIGINT.createFixedSizeBlockBuilder(1);
        BIGINT.writeLong(secondInput, 7L);
        Page singleRowPage = new Page(secondInput.build());
        Block secondResult = secondProjection.project(SESSION, SourcePage.create(singleRowPage), SelectedPositions.positionsRange(0, 1));
        assertThat(BIGINT.getLong(secondResult, 0)).isEqualTo(17L);
        assertThat(instanceCreations.get()).isEqualTo(2);

        // Reusing the compiled template with a different constant creates an instance bound to the new constant
        PageProjection twentyProjection = compiler.compileProjection(addTwenty, layout, SQL_STANDARD, Optional.empty()).get();
        assertThat(instanceCreations.get()).isEqualTo(3);
        Block twentyResult = twentyProjection.project(SESSION, SourcePage.create(singleRowPage), SelectedPositions.positionsRange(0, 1));
        assertThat(BIGINT.getLong(twentyResult, 0)).isEqualTo(27L);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(1);
    }

    private static void assertDerivedLambdaCalls(Expression arrayExpression)
    {
        assertThat(arrayExpression).isInstanceOfSatisfying(Array.class, array ->
                assertThat(array.elements()).allSatisfy(element ->
                        assertThat(element).isInstanceOfSatisfying(Call.class, transformCall ->
                                assertThat(transformCall.arguments().get(1)).isInstanceOfSatisfying(Lambda.class, lambda ->
                                        assertThat(lambda.body()).isInstanceOfSatisfying(Call.class, innerCall ->
                                                assertThat(innerCall.function().partialApplication()).isPresent())))));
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

        public DirectAddFunction()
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
                    Optional<io.trino.spi.expression.Constant> offsetConstant = context.constant(1);
                    if (offsetConstant.isEmpty()) {
                        return Optional.empty();
                    }
                    long offset = (long) offsetConstant.orElseThrow().getValue();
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

    private static final class FlakyPartialEvaluationFunction
            extends SqlScalarFunction
    {
        private static final MethodHandle CANONICAL = methodHandle(DirectAddFunction.class, "add", long.class, long.class);
        private final AtomicBoolean fail;

        FlakyPartialEvaluationFunction(AtomicBoolean fail)
        {
            super(FunctionMetadata.scalarBuilder("flaky_partial")
                    .signature(Signature.builder()
                            .returnType(BIGINT)
                            .argumentType(BIGINT)
                            .argumentType(BIGINT)
                            .build())
                    .description("Flaky partial evaluation test function")
                    .build());
            this.fail = fail;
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
                    if (fail.get()) {
                        throw new IllegalStateException("rebuild failed");
                    }
                    return context.constant(1)
                            .map(constant -> new PartialEvaluationResult.PartiallyEvaluated(Set.of(1), constant.getValue(), false));
                }
            };
        }
    }

    public static final class StatefulCallbackFunction
            extends SqlScalarFunction
    {
        private static final MethodHandle CANONICAL = methodHandle(StatefulCallbackFunction.class, "apply", long.class, long.class, LongUnaryOperator.class);
        private static final MethodHandle INSTANCE_FACTORY = methodHandle(StatefulCallbackInstance.class, "create", Long.class);
        private static final MethodHandle PARTIAL = methodHandle(StatefulCallbackInstance.class, "apply", long.class, LongUnaryOperator.class);

        private final AtomicInteger prepareCalls;

        StatefulCallbackFunction(AtomicInteger prepareCalls)
        {
            super(FunctionMetadata.scalarBuilder("stateful_apply")
                    .signature(Signature.builder()
                            .returnType(BIGINT)
                            .argumentType(BIGINT)
                            .argumentType(BIGINT)
                            .argumentType(new FunctionType(List.of(BIGINT), BIGINT))
                            .build())
                    .description("Per-instance callback test function")
                    .build());
            this.prepareCalls = prepareCalls;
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
                    return ScalarFunctionImplementation.builder()
                            .methodHandle(ScalarFunctionAdapter.adapt(
                                    CANONICAL,
                                    BIGINT,
                                    boundSignature.getArgumentTypes(),
                                    new InvocationConvention(ImmutableList.of(NEVER_NULL, NEVER_NULL, FUNCTION), FAIL_ON_NULL, false, false),
                                    invocationConvention))
                            .lambdaInterfaces(ImmutableList.of(LongUnaryOperator.class))
                            .build();
                }

                @Override
                public Optional<PartialEvaluationResult> partiallyEvaluate(PartialEvaluationContext context)
                {
                    prepareCalls.incrementAndGet();
                    return context.constant(1)
                            .map(constant -> new PartialEvaluationResult.PartiallyEvaluated(Set.of(1), constant.getValue(), false));
                }

                @Override
                public ScalarFunctionImplementation getPartiallyEvaluatedScalarFunctionImplementation(Set<Integer> constantPositions, InvocationConvention invocationConvention)
                {
                    InvocationConvention actualConvention = new InvocationConvention(
                            ImmutableList.of(NEVER_NULL, FUNCTION),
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
                            ImmutableList.of(BIGINT, new FunctionType(List.of(BIGINT), BIGINT)),
                            actualConvention,
                            targetConvention);
                    return ScalarFunctionImplementation.builder()
                            .methodHandle(adapted)
                            .instanceFactory(INSTANCE_FACTORY)
                            .lambdaInterfaces(ImmutableList.of(LongUnaryOperator.class))
                            .build();
                }
            };
        }

        public static long apply(long value, long multiplier, LongUnaryOperator callback)
        {
            return value + callback.applyAsLong(value * multiplier);
        }

        public static final class StatefulCallbackInstance
        {
            private final long multiplier;
            private long scratch;

            private StatefulCallbackInstance(long multiplier)
            {
                this.multiplier = multiplier;
            }

            public static StatefulCallbackInstance create(Long multiplier)
            {
                return new StatefulCallbackInstance(multiplier);
            }

            public long apply(long value, LongUnaryOperator callback)
            {
                scratch = value;
                long callbackResult = callback.applyAsLong(value * multiplier);
                return scratch + callbackResult;
            }
        }
    }

    public static final class CountingTwoArgBindOneFunction
            extends SqlScalarFunction
    {
        private static final MethodHandle CANONICAL = methodHandle(CountingTwoArgBindOneFunction.class, "apply", long.class, long.class, long.class);
        private static final MethodHandle PARTIAL = methodHandle(CountingTwoArgBindOneFunction.class, "applyPartial", Long.class, long.class, long.class);

        private final AtomicInteger partialEvalCalls;

        private CountingTwoArgBindOneFunction(AtomicInteger partialEvalCalls)
        {
            super(FunctionMetadata.scalarBuilder("counting_bind_middle")
                    .signature(Signature.builder()
                            .returnType(BIGINT)
                            .argumentType(BIGINT)
                            .argumentType(BIGINT)
                            .argumentType(BIGINT)
                            .build())
                    .description("Declined constant test function")
                    .build());
            this.partialEvalCalls = partialEvalCalls;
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
                            ImmutableList.of(NEVER_NULL, NEVER_NULL, NEVER_NULL),
                            CANONICAL).getScalarFunctionImplementation(invocationConvention);
                }

                @Override
                public Optional<PartialEvaluationResult> partiallyEvaluate(PartialEvaluationContext context)
                {
                    partialEvalCalls.incrementAndGet();
                    return context.constant(1)
                            .map(constant -> new PartialEvaluationResult.PartiallyEvaluated(Set.of(1), constant.getValue(), false));
                }

                @Override
                public ScalarFunctionImplementation getPartiallyEvaluatedScalarFunctionImplementation(Set<Integer> constantPositions, InvocationConvention invocationConvention)
                {
                    InvocationConvention actualConvention = new InvocationConvention(
                            ImmutableList.of(NEVER_NULL, NEVER_NULL),
                            FAIL_ON_NULL,
                            false,
                            false);
                    MethodHandle adapted = ScalarFunctionAdapter.adapt(
                            PARTIAL,
                            BIGINT,
                            ImmutableList.of(BIGINT, BIGINT),
                            actualConvention,
                            invocationConvention);
                    return ScalarFunctionImplementation.builder()
                            .methodHandle(adapted)
                            .build();
                }
            };
        }

        public static long apply(long x, long middle, long y)
        {
            return x + middle + y;
        }

        public static long applyPartial(Long middle, long x, long y)
        {
            return x + middle + y;
        }
    }

    public static final class CountingPerInstanceAddFunction
            extends SqlScalarFunction
    {
        private static final MethodHandle CANONICAL = methodHandle(CountingPerInstanceAddFunction.class, "apply", long.class, long.class);
        private static final MethodHandle INSTANCE_FACTORY = methodHandle(CountingPerInstanceAddInstance.class, "create", AtomicInteger.class, Long.class);
        private static final MethodHandle PARTIAL = methodHandle(CountingPerInstanceAddInstance.class, "apply", long.class);

        private final AtomicInteger instanceCreations;

        private CountingPerInstanceAddFunction(AtomicInteger instanceCreations)
        {
            super(FunctionMetadata.scalarBuilder("counting_per_instance_add")
                    .signature(Signature.builder()
                            .returnType(BIGINT)
                            .argumentType(BIGINT)
                            .argumentType(BIGINT)
                            .build())
                    .description("Per-instance projection test function")
                    .build());
            this.instanceCreations = instanceCreations;
        }

        @Override
        public boolean supportsPartialEvaluation()
        {
            return true;
        }

        @Override
        public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
        {
            MethodHandle factory = INSTANCE_FACTORY.bindTo(instanceCreations);
            return new SpecializedSqlScalarFunction()
            {
                @Override
                public ScalarFunctionImplementation getScalarFunctionImplementation(InvocationConvention invocationConvention)
                {
                    return new ChoicesSpecializedSqlScalarFunction(
                            boundSignature,
                            FAIL_ON_NULL,
                            ImmutableList.of(NEVER_NULL, NEVER_NULL),
                            CANONICAL).getScalarFunctionImplementation(invocationConvention);
                }

                @Override
                public Optional<PartialEvaluationResult> partiallyEvaluate(PartialEvaluationContext context)
                {
                    return context.constant(1)
                            .map(constant -> new PartialEvaluationResult.PartiallyEvaluated(Set.of(1), constant.getValue(), false));
                }

                @Override
                public ScalarFunctionImplementation getPartiallyEvaluatedScalarFunctionImplementation(Set<Integer> constantPositions, InvocationConvention invocationConvention)
                {
                    InvocationConvention actualConvention = new InvocationConvention(
                            ImmutableList.of(NEVER_NULL),
                            FAIL_ON_NULL,
                            false,
                            true);
                    InvocationConvention adapterTarget = new InvocationConvention(
                            invocationConvention.getArgumentConventions(),
                            invocationConvention.getReturnConvention(),
                            invocationConvention.supportsSession(),
                            true);
                    MethodHandle adapted = ScalarFunctionAdapter.adapt(
                            PARTIAL,
                            BIGINT,
                            ImmutableList.of(BIGINT),
                            actualConvention,
                            adapterTarget);
                    return ScalarFunctionImplementation.builder()
                            .methodHandle(adapted)
                            .instanceFactory(factory)
                            .build();
                }
            };
        }

        public static long apply(long value, long offset)
        {
            return value + offset;
        }

        public static final class CountingPerInstanceAddInstance
        {
            private final long offset;

            private CountingPerInstanceAddInstance(long offset)
            {
                this.offset = offset;
            }

            public static CountingPerInstanceAddInstance create(AtomicInteger instanceCreations, Long offset)
            {
                instanceCreations.incrementAndGet();
                return new CountingPerInstanceAddInstance(offset);
            }

            public long apply(long value)
            {
                return value + offset;
            }
        }
    }
}
