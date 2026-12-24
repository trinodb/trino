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
package io.trino.sql.routine;

import com.google.common.collect.ImmutableList;
import com.google.common.hash.Hashing;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.StandardClassDefiner;
import io.airlift.slice.Slice;
import io.trino.Session;
import io.trino.execution.warnings.WarningCollector;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.SqlScalarFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.scalar.ChoicesSpecializedSqlScalarFunction;
import io.trino.operator.scalar.SpecializedSqlScalarFunction;
import io.trino.security.AllowAllAccessControl;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.OperatorType;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.spi.function.Signature;
import io.trino.spi.security.Identity;
import io.trino.spi.type.AbstractVariableWidthType;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Array;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.parser.SqlParser;
import io.trino.sql.planner.Symbol;
import io.trino.sql.routine.ir.IrBlock;
import io.trino.sql.routine.ir.IrBreak;
import io.trino.sql.routine.ir.IrContinue;
import io.trino.sql.routine.ir.IrIf;
import io.trino.sql.routine.ir.IrLabel;
import io.trino.sql.routine.ir.IrLoop;
import io.trino.sql.routine.ir.IrRepeat;
import io.trino.sql.routine.ir.IrReturn;
import io.trino.sql.routine.ir.IrRoutine;
import io.trino.sql.routine.ir.IrSet;
import io.trino.sql.routine.ir.IrStatement;
import io.trino.sql.routine.ir.IrVariable;
import io.trino.sql.routine.ir.IrWhile;
import io.trino.sql.tree.FunctionSpecification;
import io.trino.transaction.TransactionManager;
import io.trino.util.Reflection;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.newInstance;
import static io.airlift.classfile.DescriptorUtils.methodType;
import static io.airlift.classfile.Parameter.arg;
import static io.airlift.slice.Slices.allocate;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.spi.StandardErrorCode.DIVISION_BY_ZERO;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BOXED_NULLABLE;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.BLOCK_BUILDER;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.LESS_THAN;
import static io.trino.spi.function.OperatorType.LESS_THAN_OR_EQUAL;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.IrExpressions.constantNull;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.TestingPlannerContext.plannerContextBuilder;
import static io.trino.sql.routine.SqlRoutinePlanner.variableReferenceName;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.TransactionBuilder.transaction;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.transaction.InMemoryTransactionManager.createTestTransactionManager;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static io.trino.util.Reflection.constructorMethodHandle;
import static io.trino.util.Reflection.field;
import static io.trino.util.Reflection.methodHandle;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.lang.reflect.AccessFlag.STATIC;
import static java.util.Arrays.stream;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestSqlRoutineCompiler
{
    private static final Session TEST_SESSION = testSessionBuilder().build();
    private static final SqlParser SQL_PARSER = new SqlParser();
    private static final TransactionManager TRANSACTION_MANAGER = createTestTransactionManager();
    private static final PlannerContext TRANSACTIONAL_PLANNER_CONTEXT = plannerContextBuilder()
            .withTransactionManager(TRANSACTION_MANAGER)
            .build();
    private final SqlRoutineCompiler compiler = new SqlRoutineCompiler(PLANNER_CONTEXT.getFunctionManager(), PLANNER_CONTEXT.getMetadata(), PLANNER_CONTEXT.getTypeManager());

    @Test
    public void testSimpleExpression()
            throws Throwable
    {
        // CREATE FUNCTION test(a bigint)
        // RETURNS bigint
        // BEGIN
        //   DECLARE x bigint DEFAULT 99;
        //   RETURN x * a;
        // END

        IrVariable arg = new IrVariable(0, BIGINT, constantNull(BIGINT));
        IrVariable variable = new IrVariable(1, BIGINT, new Constant(BIGINT, 99L));

        ResolvedFunction multiply = operator(MULTIPLY, BIGINT, BIGINT);

        IrRoutine routine = new IrRoutine(
                BIGINT,
                parameters(arg),
                new IrBlock(variables(variable), statements(
                        new IrSet(variable, call(multiply, reference(variable), reference(arg))),
                        new IrReturn(reference(variable)))));

        MethodHandle handle = compile(routine);

        assertThat(handle.invoke(0L)).isEqualTo(0L);
        assertThat(handle.invoke(1L)).isEqualTo(99L);
        assertThat(handle.invoke(42L)).isEqualTo(42L * 99);
        assertThat(handle.invoke(123L)).isEqualTo(123L * 99);
    }

    @Test
    public void testFibonacciWhileLoop()
            throws Throwable
    {
        // CREATE FUNCTION fib(n bigint)
        // RETURNS bigint
        // BEGIN
        //   DECLARE a bigint DEFAULT 1;
        //   DECLARE b bigint DEFAULT 1;
        //   DECLARE c bigint;
        //
        //   IF n <= 2 THEN
        //     RETURN 1;
        //   END IF;
        //
        //   WHILE n > 2 DO
        //     SET n = n - 1;
        //     SET c = a + b;
        //     SET a = b;
        //     SET b = c;
        //   END WHILE;
        //
        //   RETURN c;
        // END

        IrVariable n = new IrVariable(0, BIGINT, constantNull(BIGINT));
        IrVariable a = new IrVariable(1, BIGINT, new Constant(BIGINT, 1L));
        IrVariable b = new IrVariable(2, BIGINT, new Constant(BIGINT, 1L));
        IrVariable c = new IrVariable(3, BIGINT, constantNull(BIGINT));

        ResolvedFunction add = operator(ADD, BIGINT, BIGINT);
        ResolvedFunction subtract = operator(SUBTRACT, BIGINT, BIGINT);
        ResolvedFunction lessThan = operator(LESS_THAN, BIGINT, BIGINT);
        ResolvedFunction lessThanOrEqual = operator(LESS_THAN_OR_EQUAL, BIGINT, BIGINT);

        IrRoutine routine = new IrRoutine(
                BIGINT,
                parameters(n),
                new IrBlock(variables(a, b, c), statements(
                        new IrIf(
                                call(lessThanOrEqual, reference(n), new Constant(BIGINT, 2L)),
                                new IrReturn(new Constant(BIGINT, 1L)),
                                Optional.empty()),
                        new IrWhile(
                                Optional.empty(),
                                call(lessThan, new Constant(BIGINT, 2L), reference(n)),
                                new IrBlock(
                                        variables(),
                                        statements(
                                                new IrSet(n, call(subtract, reference(n), new Constant(BIGINT, 1L))),
                                                new IrSet(c, call(add, reference(a), reference(b))),
                                                new IrSet(a, reference(b)),
                                                new IrSet(b, reference(c))))),
                        new IrReturn(reference(c)))));

        MethodHandle handle = compile(routine);

        assertThat(handle.invoke(1L)).isEqualTo(1L);
        assertThat(handle.invoke(2L)).isEqualTo(1L);
        assertThat(handle.invoke(3L)).isEqualTo(2L);
        assertThat(handle.invoke(4L)).isEqualTo(3L);
        assertThat(handle.invoke(5L)).isEqualTo(5L);
        assertThat(handle.invoke(6L)).isEqualTo(8L);
        assertThat(handle.invoke(7L)).isEqualTo(13L);
        assertThat(handle.invoke(8L)).isEqualTo(21L);
    }

    @Test
    public void testBreakContinue()
            throws Throwable
    {
        // CREATE FUNCTION test()
        // RETURNS bigint
        // BEGIN
        //   DECLARE a bigint DEFAULT 0;
        //   DECLARE b bigint DEFAULT 0;
        //
        //   top: WHILE a < 10 DO
        //     SET a = a + 1;
        //     IF a < 3 THEN
        //       ITERATE top;
        //     END IF;
        //     SET b = b + 1;
        //     IF a > 6 THEN
        //       LEAVE top;
        //     END IF;
        //   END WHILE;
        //
        //   RETURN b;
        // END

        IrVariable a = new IrVariable(0, BIGINT, new Constant(BIGINT, 0L));
        IrVariable b = new IrVariable(1, BIGINT, new Constant(BIGINT, 0L));

        ResolvedFunction add = operator(ADD, BIGINT, BIGINT);
        ResolvedFunction lessThan = operator(LESS_THAN, BIGINT, BIGINT);

        IrLabel label = new IrLabel("test");

        IrRoutine routine = new IrRoutine(
                BIGINT,
                parameters(),
                new IrBlock(variables(a, b), statements(
                        new IrWhile(
                                Optional.of(label),
                                call(lessThan, reference(a), new Constant(BIGINT, 10L)),
                                new IrBlock(variables(), statements(
                                        new IrSet(a, call(add, reference(a), new Constant(BIGINT, 1L))),
                                        new IrIf(
                                                call(lessThan, reference(a), new Constant(BIGINT, 3L)),
                                                new IrContinue(label),
                                                Optional.empty()),
                                        new IrSet(b, call(add, reference(b), new Constant(BIGINT, 1L))),
                                        new IrIf(
                                                call(lessThan, new Constant(BIGINT, 6L), reference(a)),
                                                new IrBreak(label),
                                                Optional.empty())))),
                        new IrReturn(reference(b)))));

        MethodHandle handle = compile(routine);

        assertThat(handle.invoke()).isEqualTo(5L);
    }

    @Test
    public void testInterruptionWhile()
            throws Throwable
    {
        assertRoutineInterruption(() -> new IrWhile(
                Optional.empty(),
                new Constant(BOOLEAN, true),
                new IrBlock(variables(), statements())));
    }

    @Test
    public void testInterruptionRepeat()
            throws Throwable
    {
        assertRoutineInterruption(() -> new IrRepeat(
                Optional.empty(),
                new Constant(BOOLEAN, false),
                new IrBlock(variables(), statements())));
    }

    @Test
    public void testInterruptionLoop()
            throws Throwable
    {
        assertRoutineInterruption(() -> new IrLoop(
                Optional.empty(),
                new IrBlock(variables(), statements())));
    }

    @Test
    public void testLambdaCachingRebindsAcrossSessions()
            throws Throwable
    {
        // Build the routine IR directly so IrExpressionOptimizer does not constant-fold $current_user
        // using the planning session, ensuring the capture-free lambda reads ConnectorSession at runtime.
        TestingFunctionResolution functions = new TestingFunctionResolution();
        ArrayType arrayType = new ArrayType(BIGINT);
        ResolvedFunction currentUser = functions.resolveFunction("$current_user", fromTypes());
        ResolvedFunction length = functions.resolveFunction("length", fromTypes(VARCHAR));
        ResolvedFunction add = operator(ADD, BIGINT, BIGINT);
        ResolvedFunction transform = functions.resolveFunction("transform", fromTypes(arrayType, new FunctionType(ImmutableList.of(BIGINT), BIGINT)));
        ResolvedFunction subscript = operator(OperatorType.SUBSCRIPT, arrayType, BIGINT);

        IrVariable parameter = new IrVariable(0, BIGINT, constantNull(BIGINT));
        Symbol element = new Symbol(BIGINT, "x");
        Lambda lambda = new Lambda(
                ImmutableList.of(element),
                call(add, new Reference(BIGINT, element.name()), call(length, call(currentUser))));
        Expression body = call(
                subscript,
                call(transform, new Array(BIGINT, ImmutableList.of(reference(parameter))), lambda),
                new Constant(BIGINT, 1L));
        IrRoutine routine = new IrRoutine(BIGINT, parameters(parameter), new IrReturn(body));

        Class<?> clazz = compiler.compileClass(SQL_STANDARD, routine);
        Method run = stream(clazz.getMethods())
                .filter(method -> method.getName().equals("run"))
                .collect(onlyElement());
        Object instance = constructorMethodHandle(clazz).invoke();
        MethodHandle boundInstance = Reflection.methodHandle(run).bindTo(instance);

        // Default session user is "user" (length 4): 7 + 4 = 11
        ConnectorSession firstSession = TEST_SESSION.toConnectorSession();
        assertThat(boundInstance.invoke(firstSession, 7L)).isEqualTo(11L);
        assertThat(boundInstance.invoke(firstSession, 7L)).isEqualTo(11L);

        // Different user ("different_user", length 14) must rebind the cached lambda: 7 + 14 = 21
        ConnectorSession otherSession = testSessionBuilder()
                .setIdentity(Identity.ofUser("different_user"))
                .build()
                .toConnectorSession();
        assertThat(boundInstance.invoke(otherSession, 7L)).isEqualTo(21L);
        assertThat(boundInstance.invoke(firstSession, 7L)).isEqualTo(11L);
    }

    @Test
    public void testRuntimeExceptionPropagatesErrorCode()
            throws Throwable
    {
        IrRoutine routine = plan(
                """
                FUNCTION fail_in_routine(p BIGINT)
                RETURNS BIGINT
                RETURN 10 / p
                """);
        MethodHandle handle = compile(routine);

        assertTrinoExceptionThrownBy(() -> handle.invoke(0L))
                .hasErrorCode(DIVISION_BY_ZERO);
    }

    @Test
    public void testWideRoutine()
            throws Throwable
    {
        int statementCount = 512;
        IrVariable value = new IrVariable(0, BIGINT, new Constant(BIGINT, 0L));
        ResolvedFunction add = operator(ADD, BIGINT, BIGINT);
        List<IrStatement> statements = new ArrayList<>(statementCount + 1);
        for (int index = 0; index < statementCount; index++) {
            statements.add(new IrSet(value, call(add, reference(value), new Constant(BIGINT, 1L))));
        }
        statements.add(new IrReturn(reference(value)));
        IrRoutine routine = new IrRoutine(BIGINT, parameters(), new IrBlock(variables(value), statements));

        assertThat(compile(routine).invoke()).isEqualTo((long) statementCount);
    }

    @Test
    public void testWideCaseInRoutine()
            throws Throwable
    {
        int armCount = 250;
        IrVariable k = new IrVariable(0, BIGINT, constantNull(BIGINT));
        IrVariable a = new IrVariable(1, BIGINT, constantNull(BIGINT));
        IrVariable b = new IrVariable(2, BIGINT, constantNull(BIGINT));
        IrVariable c = new IrVariable(3, BIGINT, constantNull(BIGINT));
        IrVariable d = new IrVariable(4, BIGINT, constantNull(BIGINT));

        ResolvedFunction add = operator(ADD, BIGINT, BIGINT);
        ResolvedFunction lessThan = operator(LESS_THAN, BIGINT, BIGINT);
        ImmutableList.Builder<WhenClause> clauses = ImmutableList.builderWithExpectedSize(armCount);
        for (int i = 0; i < armCount; i++) {
            Expression sum = call(
                    add,
                    call(add, call(add, call(add, reference(a), reference(b)), reference(c)), reference(d)),
                    new Constant(BIGINT, (long) i));
            clauses.add(new WhenClause(
                    call(lessThan, reference(k), new Constant(BIGINT, (long) i)),
                    sum));
        }
        IrRoutine routine = new IrRoutine(
                BIGINT,
                parameters(k, a, b, c, d),
                new IrReturn(new Case(clauses.build(), new Constant(BIGINT, -1L))));

        MethodHandle handle = compile(routine);
        assertThat(handle.invoke(-1L, 1L, 2L, 3L, 4L)).isEqualTo(10L);
        assertThat(handle.invoke(120L, 1L, 2L, 3L, 4L)).isEqualTo(131L);
        assertThat(handle.invoke(248L, 1L, 2L, 3L, 4L)).isEqualTo(259L);
        assertThat(handle.invoke(250L, 1L, 2L, 3L, 4L)).isEqualTo(-1L);
        assertThat(handle.invoke(null, 1L, 2L, 3L, 4L)).isEqualTo(-1L);
    }

    @Test
    public void testLambdaCaptureBoundary()
            throws Throwable
    {
        MethodHandle supported = compile(capturedLambdaRoutine(251));
        Block result = (Block) supported.invoke();
        assertThat(BIGINT.getLong(result, 0)).isEqualTo(37L);

        assertTrinoExceptionThrownBy(() -> compiler.compileClass(SQL_STANDARD, capturedLambdaRoutine(252)))
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessageContaining("Too many arguments for lambda expression");
    }

    @Test
    public void testPluginInaccessibleParameterAndReturnType()
            throws Throwable
    {
        // Define a Java type in a child classloader invisible from io.trino.$gen to prove
        // SqlRoutineCompiler adapts the erased Object signature back to the plugin Java type
        // before calling ScalarFunctionAdapter.adapt.
        ClassDefinition hiddenValueDefinition = ClassDefinition.define(makeClassDesc("RoutineHiddenValue"))
                .access(PUBLIC, FINAL);
        FieldDefinition valueField = hiddenValueDefinition.field("value", int.class).access(PUBLIC, FINAL).build();
        Parameter valueArg = arg("value", int.class);
        MethodDefinition constructor = hiddenValueDefinition.constructor(valueArg).access(PUBLIC);
        constructor.body()
                .invokeSuperConstructor()
                .append(constructor.thisVariable().setField(valueField, valueArg))
                .ret();
        Parameter inputArg = arg("input", hiddenValueDefinition.type());
        MethodDefinition increment = hiddenValueDefinition.method("increment", hiddenValueDefinition.type(), inputArg).access(PUBLIC, STATIC);
        increment.body()
                .ret(newInstance(hiddenValueDefinition.type(), methodType(void.class, int.class), inputArg.getField(valueField).add(constantInt(1))));

        Class<?> hiddenJavaClass = StandardClassDefiner.builder(TestSqlRoutineCompiler.class.getClassLoader())
                .build()
                .defineClass(hiddenValueDefinition.build());
        RoutineHiddenType hiddenType = new RoutineHiddenType(hiddenJavaClass);
        MethodHandle incrementHandle = methodHandle(hiddenJavaClass, "increment", hiddenJavaClass);

        TransactionManager transactionManager = createTestTransactionManager();
        PlannerContext plannerContext = plannerContextBuilder()
                .withTransactionManager(transactionManager)
                .addType(hiddenType)
                .addFunctions(InternalFunctionBundle.builder()
                        .function(new RoutineHiddenIncrementFunction(hiddenType, incrementHandle))
                        .build())
                .build();
        TestingFunctionResolution resolution = new TestingFunctionResolution(transactionManager, plannerContext);
        ResolvedFunction resolvedIncrement = resolution.resolveFunction("test_routine_hidden_inc", fromTypes(hiddenType));

        IrVariable parameter = new IrVariable(0, hiddenType, constantNull(hiddenType));
        IrRoutine routine = new IrRoutine(
                hiddenType,
                ImmutableList.of(parameter),
                new IrReturn(call(resolvedIncrement, reference(parameter))));

        SqlRoutineCompiler routineCompiler = new SqlRoutineCompiler(
                plannerContext.getFunctionManager(),
                plannerContext.getMetadata(),
                plannerContext.getTypeManager());
        SpecializedSqlScalarFunction specialized = routineCompiler.compile(SQL_STANDARD, routine);

        ConnectorSession session = TEST_SESSION.toConnectorSession();
        Object hidden41 = hiddenJavaClass.getConstructor(int.class).newInstance(41);

        // 1. BOXED_NULLABLE -> NULLABLE_RETURN
        ScalarFunctionImplementation boxedImpl = specialized.getScalarFunctionImplementation(new InvocationConvention(
                ImmutableList.of(BOXED_NULLABLE),
                NULLABLE_RETURN,
                true,
                true));
        assertThat(boxedImpl.getMethodHandle().type().returnType()).isEqualTo(hiddenJavaClass);
        assertThat(boxedImpl.getMethodHandle().type().parameterType(2)).isEqualTo(hiddenJavaClass);
        Object boxedInstance = boxedImpl.getInstanceFactory().orElseThrow().invoke();
        Object boxedResult = boxedImpl.getMethodHandle().invokeWithArguments(boxedInstance, session, hidden41);
        assertThat(hiddenJavaClass.getField("value").getInt(boxedResult)).isEqualTo(42);
        assertThat(boxedImpl.getMethodHandle().invokeWithArguments(boxedInstance, session, null)).isNull();

        // 2. NEVER_NULL -> NULLABLE_RETURN
        ScalarFunctionImplementation neverNullImpl = specialized.getScalarFunctionImplementation(new InvocationConvention(
                ImmutableList.of(NEVER_NULL),
                NULLABLE_RETURN,
                true,
                true));
        Object neverNullInstance = neverNullImpl.getInstanceFactory().orElseThrow().invoke();
        Object neverNullResult = neverNullImpl.getMethodHandle().invokeWithArguments(neverNullInstance, session, hidden41);
        assertThat(hiddenJavaClass.getField("value").getInt(neverNullResult)).isEqualTo(42);

        // 3. VALUE_BLOCK_POSITION -> BLOCK_BUILDER (adapts both input and output through Type operators)
        ScalarFunctionImplementation blockImpl = specialized.getScalarFunctionImplementation(new InvocationConvention(
                ImmutableList.of(VALUE_BLOCK_POSITION),
                BLOCK_BUILDER,
                true,
                true));
        Object blockInstance = blockImpl.getInstanceFactory().orElseThrow().invoke();
        BlockBuilder inputBuilder = hiddenType.createBlockBuilder(null, 2);
        hiddenType.writeObject(inputBuilder, hidden41);
        inputBuilder.appendNull();
        ValueBlock inputBlock = inputBuilder.buildValueBlock();
        BlockBuilder outputBuilder = hiddenType.createBlockBuilder(null, 2);
        blockImpl.getMethodHandle().invokeWithArguments(blockInstance, session, inputBlock, 0, outputBuilder);
        blockImpl.getMethodHandle().invokeWithArguments(blockInstance, session, inputBlock, 1, outputBuilder);
        Block outputBlock = outputBuilder.build();
        assertThat(hiddenType.getObjectValue(outputBlock, 0)).isEqualTo(42);
        assertThat(outputBlock.isNull(1)).isTrue();
    }

    private void assertRoutineInterruption(Supplier<IrStatement> loopFactory)
            throws Throwable
    {
        IrRoutine routine = new IrRoutine(
                BIGINT,
                parameters(),
                new IrBlock(variables(), statements(
                        loopFactory.get(),
                        new IrReturn(constantNull(BIGINT)))));

        MethodHandle handle = compile(routine);

        AtomicBoolean interrupted = new AtomicBoolean();
        Thread thread = new Thread(() -> {
            assertThatThrownBy(handle::invoke)
                    .hasMessageContaining("Thread interrupted");
            interrupted.set(true);
        });
        thread.start();
        thread.interrupt();
        thread.join(TimeUnit.SECONDS.toMillis(10));
        assertThat(interrupted).isTrue();
    }

    private MethodHandle compile(IrRoutine routine)
            throws Throwable
    {
        // verify routine hash does not fail
        SqlRoutineHash.hash(routine, Hashing.sha256().newHasher(), TESTING_BLOCK_ENCODING_SERDE);

        Class<?> clazz = compiler.compileClass(getCharVarcharCoercion(TEST_SESSION), routine);

        MethodHandle handle = stream(clazz.getMethods())
                .filter(method -> method.getName().equals("run"))
                .map(Reflection::methodHandle)
                .collect(onlyElement());

        Object instance = constructorMethodHandle(clazz).invoke();

        return handle.bindTo(instance).bindTo(TEST_SESSION.toConnectorSession());
    }

    private static IrRoutine plan(@Language("SQL") String sql)
    {
        IrRoutine[] result = new IrRoutine[1];
        transaction(TRANSACTION_MANAGER, TRANSACTIONAL_PLANNER_CONTEXT.getMetadata(), new AllowAllAccessControl())
                .singleStatement()
                .execute(TEST_SESSION, session -> {
                    FunctionSpecification function = SQL_PARSER.createFunctionSpecification(sql);
                    SqlRoutineAnalyzer analyzer = new SqlRoutineAnalyzer(TRANSACTIONAL_PLANNER_CONTEXT, WarningCollector.NOOP);
                    SqlRoutineAnalysis analysis = analyzer.analyze(session, new AllowAllAccessControl(), function);
                    result[0] = new SqlRoutinePlanner(TRANSACTIONAL_PLANNER_CONTEXT).planSqlFunction(session, analysis);
                });
        return requireNonNull(result[0], "routine was not planned");
    }

    private static IrRoutine capturedLambdaRoutine(int captures)
    {
        TestingFunctionResolution functions = new TestingFunctionResolution();
        ImmutableList.Builder<Symbol> arguments = ImmutableList.builderWithExpectedSize(captures + 1);
        ImmutableList.Builder<Expression> values = ImmutableList.builderWithExpectedSize(captures);
        for (int index = 0; index < captures; index++) {
            arguments.add(new Symbol(BIGINT, "capture_" + index));
            values.add(new Constant(BIGINT, (long) index));
        }
        Symbol value = new Symbol(BIGINT, "value");
        arguments.add(value);

        Lambda lambda = new Lambda(arguments.build(), new Reference(BIGINT, value.name()));
        Bind bind = new Bind(values.build(), lambda);
        ArrayType arrayType = new ArrayType(BIGINT);
        FunctionType unaryFunction = new FunctionType(ImmutableList.of(BIGINT), BIGINT);
        ResolvedFunction transform = functions.resolveFunction("transform", fromTypes(arrayType, unaryFunction));
        Expression expression = call(transform, new Array(BIGINT, ImmutableList.of(new Constant(BIGINT, 37L))), bind);
        return new IrRoutine(arrayType, ImmutableList.of(), new IrReturn(expression));
    }

    private static List<IrVariable> parameters(IrVariable... variables)
    {
        return ImmutableList.copyOf(variables);
    }

    private static List<IrVariable> variables(IrVariable... variables)
    {
        return ImmutableList.copyOf(variables);
    }

    private static List<IrStatement> statements(IrStatement... statements)
    {
        return ImmutableList.copyOf(statements);
    }

    private static Expression reference(IrVariable variable)
    {
        return new Reference(variable.type(), variableReferenceName(variable));
    }

    private static ResolvedFunction operator(OperatorType operator, Type... argumentTypes)
    {
        return PLANNER_CONTEXT.getMetadata().resolveOperator(getCharVarcharCoercion(TEST_SESSION), operator, ImmutableList.copyOf(argumentTypes));
    }

    private static final class RoutineHiddenIncrementFunction
            extends SqlScalarFunction
    {
        private final MethodHandle methodHandle;

        private RoutineHiddenIncrementFunction(Type hiddenType, MethodHandle methodHandle)
        {
            super(FunctionMetadata.scalarBuilder("test_routine_hidden_inc")
                    .signature(Signature.builder()
                            .returnType(hiddenType)
                            .argumentType(hiddenType)
                            .build())
                    .hidden()
                    .description("increment hidden value")
                    .build());
            this.methodHandle = requireNonNull(methodHandle, "methodHandle is null");
        }

        @Override
        public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
        {
            return new ChoicesSpecializedSqlScalarFunction(boundSignature, FAIL_ON_NULL, ImmutableList.of(NEVER_NULL), methodHandle);
        }
    }

    private static final class RoutineHiddenType
            extends AbstractVariableWidthType
    {
        private static final TypeDescriptor TYPE_SIGNATURE = new TypeDescriptor("test_routine_hidden");

        private final Constructor<?> constructor;
        private final Field valueField;

        private RoutineHiddenType(Class<?> javaType)
        {
            super(TYPE_SIGNATURE, javaType);
            try {
                constructor = javaType.getConstructor(int.class);
            }
            catch (NoSuchMethodException e) {
                throw new RuntimeException(e);
            }
            valueField = field(javaType, "value");
        }

        @Override
        public Object getObjectValue(Block block, int position)
        {
            if (block.isNull(position)) {
                return null;
            }
            return getSlice(block, position).getInt(0);
        }

        @Override
        public Object getObject(Block block, int position)
        {
            try {
                return constructor.newInstance(getSlice(block, position).getInt(0));
            }
            catch (ReflectiveOperationException e) {
                throw new RuntimeException(e);
            }
        }

        @Override
        public Slice getSlice(Block block, int position)
        {
            VariableWidthBlock valueBlock = (VariableWidthBlock) block.getUnderlyingValueBlock();
            return valueBlock.getSlice(block.getUnderlyingValuePosition(position));
        }

        @Override
        public void writeSlice(BlockBuilder blockBuilder, Slice value)
        {
            writeSlice(blockBuilder, value, 0, value.length());
        }

        @Override
        public void writeSlice(BlockBuilder blockBuilder, Slice value, int offset, int length)
        {
            ((VariableWidthBlockBuilder) blockBuilder).writeEntry(value, offset, length);
        }

        @Override
        public void writeObject(BlockBuilder blockBuilder, Object value)
        {
            try {
                Slice slice = allocate(Integer.BYTES);
                slice.setInt(0, valueField.getInt(value));
                writeSlice(blockBuilder, slice);
            }
            catch (IllegalAccessException e) {
                throw new RuntimeException(e);
            }
        }
    }
}
