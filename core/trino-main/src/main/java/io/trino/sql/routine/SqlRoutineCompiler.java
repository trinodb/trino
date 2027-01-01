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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.VerifyException;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.CodeLabel;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Statement;
import io.airlift.classfile.Variable;
import io.airlift.classfile.WhileLoop;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Metadata;
import io.trino.operator.scalar.SpecializedSqlScalarFunction;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.ScalarFunctionAdapter;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.sql.gen.CachedInstanceBinder;
import io.trino.sql.gen.ExpressionBytecodeCompiler;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Reference;
import io.trino.sql.routine.ir.DefaultIrNodeVisitor;
import io.trino.sql.routine.ir.IrBlock;
import io.trino.sql.routine.ir.IrBreak;
import io.trino.sql.routine.ir.IrContinue;
import io.trino.sql.routine.ir.IrIf;
import io.trino.sql.routine.ir.IrLabel;
import io.trino.sql.routine.ir.IrLoop;
import io.trino.sql.routine.ir.IrNode;
import io.trino.sql.routine.ir.IrNodeVisitor;
import io.trino.sql.routine.ir.IrRepeat;
import io.trino.sql.routine.ir.IrReturn;
import io.trino.sql.routine.ir.IrRoutine;
import io.trino.sql.routine.ir.IrSet;
import io.trino.sql.routine.ir.IrStatement;
import io.trino.sql.routine.ir.IrVariable;
import io.trino.sql.routine.ir.IrWhile;
import io.trino.type.CharVarcharCoercion;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.primitives.Primitives.wrap;
import static io.airlift.classfile.BytecodeExpressions.constantFalse;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantNull;
import static io.airlift.classfile.BytecodeExpressions.constantString;
import static io.airlift.classfile.BytecodeExpressions.constantTrue;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.BytecodeExpressions.newInstance;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.spi.StandardErrorCode.QUERY_EXCEEDED_COMPILER_LIMIT;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BOXED_NULLABLE;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.sql.gen.ExpressionCompilerUtils.boxIfNecessary;
import static io.trino.sql.gen.ExpressionCompilerUtils.unboxIfNecessary;
import static io.trino.sql.gen.LambdaBytecodeGenerator.generateMethodsForLambda;
import static io.trino.sql.gen.LambdaExpressionExtractor.extractLambdaExpressions;
import static io.trino.util.CompilerUtils.accessibleType;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.isClassDumpEnabled;
import static io.trino.util.CompilerUtils.isCompilerLimitExceeded;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static io.trino.util.Reflection.constructorMethodHandle;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.util.Objects.requireNonNull;

public final class SqlRoutineCompiler
{
    private final FunctionManager functionManager;
    private final Metadata metadata;
    private final TypeManager typeManager;

    public SqlRoutineCompiler(FunctionManager functionManager, Metadata metadata, TypeManager typeManager)
    {
        this.functionManager = requireNonNull(functionManager, "functionManager is null");
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
    }

    public SpecializedSqlScalarFunction compile(CharVarcharCoercion charVarcharCoercion, IrRoutine routine)
    {
        Type returnType = routine.returnType();
        List<Type> parameterTypes = routine.parameters().stream()
                .map(IrVariable::type)
                .collect(toImmutableList());

        InvocationConvention callingConvention = new InvocationConvention(
                // todo this should be based on the declared nullability of the parameters
                Collections.nCopies(parameterTypes.size(), BOXED_NULLABLE),
                NULLABLE_RETURN,
                true,
                true);

        Class<?> clazz = compileClass(charVarcharCoercion, routine);
        MethodType runType = MethodType.methodType(
                compilerType(returnType),
                ImmutableList.<Class<?>>builder()
                        .add(ConnectorSession.class)
                        .addAll(parameterTypes.stream().map(SqlRoutineCompiler::compilerType).collect(toImmutableList()))
                        .build());

        MethodHandle handle;
        try {
            handle = MethodHandles.publicLookup().findVirtual(clazz, "run", runType);
        }
        catch (NoSuchMethodException | IllegalAccessException e) {
            throw new RuntimeException(e);
        }
        MethodHandle instanceFactory = constructorMethodHandle(clazz);

        // Adapt from erased accessible compilerType(...) signature back to exact boxed SQL Java types
        // so ScalarFunctionAdapter.adapt works for plugin-defined types inaccessible from io.trino.$gen.
        MethodType adaptedRunType = MethodType.methodType(
                wrap(returnType.getJavaType()),
                ImmutableList.<Class<?>>builder()
                        .add(Object.class)
                        .add(ConnectorSession.class)
                        .addAll(parameterTypes.stream().map(type -> wrap(type.getJavaType())).collect(toImmutableList()))
                        .build());
        MethodHandle objectHandle = handle.asType(adaptedRunType);
        MethodHandle objectInstanceFactory = instanceFactory.asType(instanceFactory.type().changeReturnType(Object.class));

        return invocationConvention -> {
            MethodHandle adapted = ScalarFunctionAdapter.adapt(
                    objectHandle,
                    returnType,
                    parameterTypes,
                    callingConvention,
                    invocationConvention);
            return ScalarFunctionImplementation.builder()
                    .methodHandle(adapted)
                    .instanceFactory(objectInstanceFactory)
                    .build();
        };
    }

    @VisibleForTesting
    public Class<?> compileClass(CharVarcharCoercion charVarcharCoercion, IrRoutine routine)
    {
        try {
            ClassDefinition definition = ClassDefinition.define(makeClassDesc("SqlRoutine"))
                    .access(PUBLIC, FINAL);
            CachedInstanceBinder cachedInstances = new CachedInstanceBinder(definition);
            Map<Lambda, MethodDefinition> compiledLambdas = generateMethodsForLambda(
                    definition,
                    cachedInstances,
                    extractLambda(routine),
                    functionManager,
                    metadata,
                    typeManager,
                    charVarcharCoercion,
                    null);
            generateRunMethod(definition, cachedInstances, compiledLambdas, routine, charVarcharCoercion);
            declareConstructor(definition, cachedInstances);
            return defineHiddenClass(definition.build(), Object.class);
        }
        catch (RuntimeException e) {
            if (isCompilerLimitExceeded(e)) {
                throw new TrinoException(
                        QUERY_EXCEEDED_COMPILER_LIMIT,
                        "Failed to compile SQL routine; the routine may be too large or complex",
                        e);
            }
            throw e;
        }
    }

    private void generateRunMethod(
            ClassDefinition classDefinition,
            CachedInstanceBinder cachedInstanceBinder,
            Map<Lambda, MethodDefinition> compiledLambdaMap,
            IrRoutine routine,
            CharVarcharCoercion charVarcharCoercion)
    {
        ImmutableList.Builder<Parameter> parameterBuilder = ImmutableList.builder();
        parameterBuilder.add(arg("session", ConnectorSession.class));
        for (IrVariable sqlVariable : routine.parameters()) {
            parameterBuilder.add(arg("arg_" + name(sqlVariable), compilerType(sqlVariable.type())));
        }

        List<Parameter> parameters = parameterBuilder.build();
        MethodDefinition method = classDefinition.method(
                        "run",
                        compilerType(routine.returnType()),
                        parameters.toArray(Parameter[]::new))
                .access(PUBLIC);

        CodeBlock.Builder body = method.body();
        Variable wasNull = body.declare("wasNull", constantFalse());
        Map<Integer, Variable> variables = new HashMap<>();
        for (int index = 0; index < routine.parameters().size(); index++) {
            IrVariable variable = routine.parameters().get(index);
            variables.put(variable.field(), body.declare(name(variable), parameters.get(index + 1)));
        }
        for (IrVariable variable : VariableExtractor.extract(routine)) {
            variables.computeIfAbsent(variable.field(), _ -> body.declare(name(variable), constantNull(compilerType(variable.type()))));
        }

        BytecodeVisitor visitor = new BytecodeVisitor(
                classDefinition,
                cachedInstanceBinder,
                compiledLambdaMap,
                variables,
                method.thisVariable(),
                parameters.getFirst(),
                wasNull,
                charVarcharCoercion,
                hasRawJumps(routine));
        body.append(visitor.process(routine, body));
    }

    private static Statement throwIfInterrupted()
    {
        return IfStatement.builder()
                .condition(invokeStatic(Thread.class, "currentThread", Thread.class).invoke("isInterrupted", boolean.class))
                .then(block(newInstance(RuntimeException.class, constantString("Thread interrupted")).throwObject()))
                .build();
    }

    private static void declareConstructor(ClassDefinition classDefinition, CachedInstanceBinder cachedInstanceBinder)
    {
        MethodDefinition constructorDefinition = classDefinition.constructor().access(PUBLIC);
        CodeBlock.Builder body = constructorDefinition.body();
        body.invokeSuperConstructor();
        cachedInstanceBinder.generateInitializations(constructorDefinition.thisVariable(), body);
        body.ret();
    }

    private static Class<?> compilerType(Type type)
    {
        return accessibleType(wrap(type.getJavaType()));
    }

    private static String name(IrVariable variable)
    {
        return name(variable.field());
    }

    private static String name(int field)
    {
        return "v" + field;
    }

    private class BytecodeVisitor
            implements IrNodeVisitor<CodeBlock.Builder, Statement>
    {
        private final Map<Integer, Variable> variables;
        private final Map<String, Variable> referenceVariables;
        private final Variable wasNull;
        private final ExpressionBytecodeCompiler expressionCompiler;
        private final Map<IrLabel, Supplier<Statement>> continueTargets = new HashMap<>();
        private final Map<IrLabel, Supplier<Statement>> breakTargets = new HashMap<>();

        public BytecodeVisitor(
                ClassDefinition classDefinition,
                CachedInstanceBinder cachedInstanceBinder,
                Map<Lambda, MethodDefinition> compiledLambdaMap,
                Map<Integer, Variable> variables,
                Variable thisVariable,
                Parameter session,
                Variable wasNull,
                CharVarcharCoercion charVarcharCoercion,
                boolean methodHasRawJumps)
        {
            this.variables = ImmutableMap.copyOf(requireNonNull(variables, "variables is null"));
            this.referenceVariables = variables.entrySet().stream()
                    .collect(toImmutableMap(entry -> SqlRoutinePlanner.variableReferenceName(entry.getKey()), Map.Entry::getValue));
            this.wasNull = requireNonNull(wasNull, "wasNull is null");
            BiFunction<Reference, Variable, BytecodeExpression> referenceCompiler = (reference, referenceWasNull) -> {
                Variable variable = referenceVariables.get(reference.name());
                if (variable == null) {
                    throw new UnsupportedOperationException("Reference not found in routine variables: " + reference.name());
                }
                return unboxIfNecessary(variable, compilerType(reference.type()), referenceWasNull);
            };
            this.expressionCompiler = new ExpressionBytecodeCompiler(
                    classDefinition,
                    cachedInstanceBinder,
                    referenceCompiler,
                    functionManager,
                    metadata,
                    typeManager,
                    charVarcharCoercion,
                    null,
                    compiledLambdaMap,
                    thisVariable,
                    session,
                    methodHasRawJumps);
        }

        @Override
        public Statement visitNode(IrNode node, CodeBlock.Builder context)
        {
            throw new VerifyException("Unsupported node: " + node.getClass().getSimpleName());
        }

        @Override
        public Statement visitRoutine(IrRoutine node, CodeBlock.Builder context)
        {
            if (node.body() instanceof IrBlock block && block.label().isEmpty()) {
                appendBlockContents(block, context);
                return block();
            }
            return process(node.body(), context);
        }

        @Override
        public Statement visitSet(IrSet node, CodeBlock.Builder context)
        {
            CodeBlock.Builder block = blockBuilder();
            BytecodeExpression value = compile(node.value(), block);
            block.append(variables.get(node.target().field()).set(value));
            return block.build();
        }

        @Override
        public Statement visitBlock(IrBlock node, CodeBlock.Builder context)
        {
            CodeBlock.Builder block = blockBuilder();
            appendBlockContents(node, block);
            return block.build();
        }

        private void appendBlockContents(IrBlock node, CodeBlock.Builder block)
        {
            for (IrVariable sqlVariable : node.variables()) {
                CodeBlock.Builder init = blockBuilder();
                BytecodeExpression defaultValue = compile(sqlVariable.defaultValue(), init);
                init.append(variables.get(sqlVariable.field()).set(defaultValue));
                block.append(init.build());
            }

            Optional<CodeLabel> breakLabel = bindBlockLabels(node.label(), block);
            for (IrStatement statement : node.statements()) {
                block.append(process(statement, block));
            }
            breakLabel.ifPresent(block::mark);
        }

        @Override
        public Statement visitReturn(IrReturn node, CodeBlock.Builder context)
        {
            CodeBlock.Builder block = blockBuilder();
            block.ret(compile(node.value(), block));
            return block.build();
        }

        @Override
        public Statement visitContinue(IrContinue node, CodeBlock.Builder context)
        {
            Supplier<Statement> target = continueTargets.get(node.target());
            verify(target != null, "continue target does not exist");
            return target.get();
        }

        @Override
        public Statement visitBreak(IrBreak node, CodeBlock.Builder context)
        {
            Supplier<Statement> target = breakTargets.get(node.target());
            verify(target != null, "break target does not exist");
            return target.get();
        }

        @Override
        public Statement visitIf(IrIf node, CodeBlock.Builder context)
        {
            CodeBlock.Builder block = blockBuilder();
            IfStatement.Builder statement = IfStatement.builder()
                    .condition(compileBoolean(node.condition(), block))
                    .then(process(node.ifTrue(), context));
            node.ifFalse().ifPresent(ifFalse -> statement.otherwise(process(ifFalse, context)));
            block.append(statement.build());
            return block.build();
        }

        @Override
        public Statement visitWhile(IrWhile node, CodeBlock.Builder context)
        {
            WhileLoop.Builder loop = WhileLoop.builder()
                    .condition(constantTrue());
            return compileStructuredLoop(node.label(), loop::continueLoop, loop::breakLoop, interruption -> {
                CodeBlock.Builder loopBody = blockBuilder();
                BytecodeExpression condition = compileBoolean(node.condition(), loopBody);
                loopBody.append(IfStatement.builder()
                        .condition(condition.not())
                        .then(loop.breakLoop())
                        .build());
                loopBody.append(interruption);
                loopBody.append(process(node.body(), context));
                return loop.body(loopBody.build()).build();
            });
        }

        @Override
        public Statement visitRepeat(IrRepeat node, CodeBlock.Builder context)
        {
            // Keep continueCodeLabel BEFORE the loop so SQL ITERATE re-enters the body without
            // evaluating UNTIL.
            return compileLabeledLoop(node.label(), interruption -> {
                WhileLoop.Builder loop = WhileLoop.builder()
                        .condition(constantTrue());
                CodeBlock.Builder loopBody = blockBuilder();
                loopBody.append(interruption);
                loopBody.append(process(node.block(), context));
                BytecodeExpression condition = compileBoolean(node.condition(), loopBody);
                loopBody.append(IfStatement.builder()
                        .condition(condition)
                        .then(loop.breakLoop())
                        .build());
                return loop.body(loopBody.build()).build();
            });
        }

        @Override
        public Statement visitLoop(IrLoop node, CodeBlock.Builder context)
        {
            WhileLoop.Builder loop = WhileLoop.builder()
                    .condition(constantTrue());
            return compileStructuredLoop(node.label(), loop::continueLoop, loop::breakLoop, interruption -> loop
                    .body(block(interruption, process(node.block(), context)))
                    .build());
        }

        private Statement compileStructuredLoop(
                Optional<IrLabel> label,
                Supplier<Statement> continueAction,
                Supplier<Statement> breakAction,
                Function<Statement, Statement> loop)
        {
            CodeBlock.Builder block = blockBuilder();
            Statement interruption = createInterruptionCheck(block);

            label.ifPresent(value -> registerLabels(value, continueAction, breakAction));

            block.append(loop.apply(interruption));
            return block.build();
        }

        private Statement compileLabeledLoop(Optional<IrLabel> label, Function<Statement, Statement> loop)
        {
            CodeBlock.Builder block = blockBuilder();
            Statement interruption = createInterruptionCheck(block);

            Optional<CodeLabel> breakLabel = bindBlockLabels(label, block);
            block.append(loop.apply(interruption));
            breakLabel.ifPresent(block::mark);
            return block.build();
        }

        private Optional<CodeLabel> bindBlockLabels(Optional<IrLabel> label, CodeBlock.Builder block)
        {
            if (label.isEmpty()) {
                return Optional.empty();
            }
            CodeLabel continueCodeLabel = block.label("continue");
            CodeLabel breakCodeLabel = block.label("break");
            registerLabels(
                    label.orElseThrow(),
                    () -> blockBuilder().jump(continueCodeLabel).build(),
                    () -> blockBuilder().jump(breakCodeLabel).build());
            block.mark(continueCodeLabel);
            return Optional.of(breakCodeLabel);
        }

        private void registerLabels(IrLabel label, Supplier<Statement> continueAction, Supplier<Statement> breakAction)
        {
            verify(continueTargets.putIfAbsent(label, continueAction) == null, "continue label for loop label %s already exists", label);
            verify(breakTargets.putIfAbsent(label, breakAction) == null, "break label for loop label %s already exists", label);
        }

        private static Statement createInterruptionCheck(CodeBlock.Builder block)
        {
            Variable interruptionCounter = block.declare("interruptionCounter", constantInt(0));
            return block(
                    interruptionCounter.increment(),
                    IfStatement.builder()
                            .condition(interruptionCounter.greaterThanOrEqual(constantInt(1000)))
                            .then(block(interruptionCounter.set(constantInt(0)), throwIfInterrupted()))
                            .build());
        }

        private BytecodeExpression compile(Expression expression, CodeBlock.Builder block)
        {
            Class<?> resultType = compilerType(expression.type());
            block.append(wasNull.set(constantFalse()));
            if (isClassDumpEnabled()) {
                block.comment("expression: " + expression);
            }
            BytecodeExpression value = expressionCompiler.compile(expression, block, wasNull);
            Variable result = value instanceof Variable variable ? variable : block.declare("expressionResult", value);
            return boxIfNecessary(result, resultType, wasNull);
        }

        private BytecodeExpression compileBoolean(Expression expression, CodeBlock.Builder block)
        {
            checkArgument(expression.type().equals(BooleanType.BOOLEAN), "type must be boolean");
            block.append(wasNull.set(constantFalse()));
            if (isClassDumpEnabled()) {
                block.comment("expression: " + expression);
            }
            BytecodeExpression value = expressionCompiler.compile(expression, block, wasNull);
            Variable result = value instanceof Variable variable ? variable : block.declare("condition", value);
            return wasNull.not().and(result);
        }
    }

    /**
     * Whether {@link BytecodeVisitor#bindBlockLabels} binds any labels. Other loops use structured jumps.
     */
    private static boolean hasRawJumps(IrRoutine routine)
    {
        AtomicBoolean result = new AtomicBoolean();
        routine.accept(new DefaultIrNodeVisitor()
        {
            @Override
            public Void visitBlock(IrBlock node, Void context)
            {
                if (node.label().isPresent()) {
                    result.set(true);
                }
                return super.visitBlock(node, context);
            }

            @Override
            public Void visitRepeat(IrRepeat node, Void context)
            {
                if (node.label().isPresent()) {
                    result.set(true);
                }
                return super.visitRepeat(node, context);
            }
        }, null);
        return result.get();
    }

    private static List<Lambda> extractLambda(IrNode node)
    {
        ImmutableList.Builder<Lambda> lambdas = ImmutableList.builder();
        node.accept(new DefaultIrNodeVisitor()
        {
            @Override
            public void visitRowExpression(Expression expression)
            {
                lambdas.addAll(extractLambdaExpressions(expression));
            }
        }, null);
        return lambdas.build();
    }

    private static class VariableExtractor
            extends DefaultIrNodeVisitor
    {
        private final List<IrVariable> variables = new ArrayList<>();

        @Override
        public Void visitVariable(IrVariable node, Void context)
        {
            variables.add(node);
            return null;
        }

        public static List<IrVariable> extract(IrNode node)
        {
            VariableExtractor extractor = new VariableExtractor();
            extractor.process(node, null);
            return extractor.variables;
        }
    }
}
