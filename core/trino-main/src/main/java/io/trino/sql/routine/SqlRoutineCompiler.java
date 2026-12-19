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
import com.google.common.collect.ImmutableSet;
import io.airlift.bytecode.BytecodeBlock;
import io.airlift.bytecode.BytecodeNode;
import io.airlift.bytecode.ClassDefinition;
import io.airlift.bytecode.MethodDefinition;
import io.airlift.bytecode.Parameter;
import io.airlift.bytecode.ParameterizedType;
import io.airlift.bytecode.Scope;
import io.airlift.bytecode.Variable;
import io.airlift.bytecode.control.DoWhileLoop;
import io.airlift.bytecode.control.IfStatement;
import io.airlift.bytecode.control.WhileLoop;
import io.airlift.bytecode.instruction.LabelNode;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Metadata;
import io.trino.operator.scalar.SpecializedSqlScalarFunction;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.ScalarFunctionAdapter;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.sql.gen.CachedInstanceBinder;
import io.trino.sql.gen.CallSiteBinder;
import io.trino.sql.gen.ExpressionBytecodeCompiler;
import io.trino.sql.gen.LambdaBytecodeGenerator.CompiledLambda;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.SymbolsExtractor;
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
import io.trino.util.Reflection;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static com.google.common.primitives.Primitives.wrap;
import static io.airlift.bytecode.Access.FINAL;
import static io.airlift.bytecode.Access.PUBLIC;
import static io.airlift.bytecode.Access.a;
import static io.airlift.bytecode.Parameter.arg;
import static io.airlift.bytecode.ParameterizedType.type;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantInt;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantString;
import static io.airlift.bytecode.expression.BytecodeExpressions.greaterThanOrEqual;
import static io.airlift.bytecode.expression.BytecodeExpressions.invokeStatic;
import static io.airlift.bytecode.expression.BytecodeExpressions.newInstance;
import static io.airlift.bytecode.instruction.Constant.loadBoolean;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BOXED_NULLABLE;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.sql.gen.BytecodeUtils.boxPrimitiveIfNecessary;
import static io.trino.sql.gen.BytecodeUtils.unboxPrimitiveIfNecessary;
import static io.trino.sql.gen.LambdaBytecodeGenerator.preGenerateLambdaExpression;
import static io.trino.sql.gen.LambdaExpressionExtractor.extractLambdaExpressions;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.isClassDumpEnabled;
import static io.trino.util.CompilerUtils.makeClassName;
import static io.trino.util.Reflection.constructorMethodHandle;
import static java.util.Arrays.stream;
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

        MethodHandle handle = stream(clazz.getMethods())
                .filter(method -> method.getName().equals("run"))
                .map(Reflection::methodHandle)
                .collect(onlyElement());

        MethodHandle instanceFactory = constructorMethodHandle(clazz);

        MethodHandle objectHandle = handle.asType(handle.type().changeParameterType(0, Object.class));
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
        ClassDefinition classDefinition = new ClassDefinition(
                a(PUBLIC, FINAL),
                makeClassName("SqlRoutine"),
                type(Object.class));

        CallSiteBinder callSiteBinder = new CallSiteBinder();
        CachedInstanceBinder cachedInstanceBinder = new CachedInstanceBinder(classDefinition, callSiteBinder);

        Map<Lambda, CompiledLambda> compiledLambdaMap = generateMethodsForLambda(classDefinition, cachedInstanceBinder, routine, charVarcharCoercion);

        generateRunMethod(classDefinition, cachedInstanceBinder, compiledLambdaMap, routine, charVarcharCoercion);

        declareConstructor(classDefinition, cachedInstanceBinder);

        return defineHiddenClass(classDefinition, Object.class, callSiteBinder.getClassData());
    }

    private Map<Lambda, CompiledLambda> generateMethodsForLambda(
            ClassDefinition containerClassDefinition,
            CachedInstanceBinder cachedInstanceBinder,
            IrNode node,
            CharVarcharCoercion charVarcharCoercion)
    {
        Set<Lambda> lambdaExpressions = extractLambda(node);
        ImmutableMap.Builder<Lambda, CompiledLambda> compiledLambdaMap = ImmutableMap.builder();
        int counter = 0;
        for (Lambda lambdaExpression : lambdaExpressions) {
            CompiledLambda compiledLambda = preGenerateLambdaExpression(
                    lambdaExpression,
                    "lambda_" + counter,
                    containerClassDefinition,
                    compiledLambdaMap.buildOrThrow(),
                    cachedInstanceBinder.getCallSiteBinder(),
                    cachedInstanceBinder,
                    functionManager,
                    metadata,
                    typeManager,
                    charVarcharCoercion);
            compiledLambdaMap.put(lambdaExpression, compiledLambda);
            counter++;
        }
        return compiledLambdaMap.buildOrThrow();
    }

    private void generateRunMethod(
            ClassDefinition classDefinition,
            CachedInstanceBinder cachedInstanceBinder,
            Map<Lambda, CompiledLambda> compiledLambdaMap,
            IrRoutine routine,
            CharVarcharCoercion charVarcharCoercion)
    {
        ImmutableList.Builder<Parameter> parameterBuilder = ImmutableList.builder();
        parameterBuilder.add(arg("session", ConnectorSession.class));
        for (IrVariable sqlVariable : routine.parameters()) {
            parameterBuilder.add(arg(name(sqlVariable), compilerType(sqlVariable.type())));
        }

        MethodDefinition method = classDefinition.declareMethod(
                a(PUBLIC),
                "run",
                compilerType(routine.returnType()),
                parameterBuilder.build());

        Scope scope = method.getScope();

        scope.declareVariable(boolean.class, "wasNull");

        Map<Integer, Variable> variables = VariableExtractor.extract(routine).stream()
                .collect(toImmutableMap(IrVariable::field, variable -> getOrDeclareVariable(scope, variable), (a, _) -> a));

        // Build mapping from reference names (used in Expression) to scope variable names (used in bytecode)
        Map<String, String> referenceNameToScopeName = variables.keySet().stream()
                .collect(toImmutableMap(SqlRoutinePlanner::variableReferenceName, SqlRoutineCompiler::name));

        BytecodeVisitor visitor = new BytecodeVisitor(classDefinition, cachedInstanceBinder, compiledLambdaMap, variables, referenceNameToScopeName, charVarcharCoercion);
        method.getBody().append(visitor.process(routine, scope));
    }

    private static BytecodeNode throwIfInterrupted()
    {
        return new IfStatement()
                .condition(invokeStatic(Thread.class, "currentThread", Thread.class)
                        .invoke("isInterrupted", boolean.class))
                .ifTrue(new BytecodeBlock()
                        .append(newInstance(RuntimeException.class, constantString("Thread interrupted")))
                        .throwObject());
    }

    private static void declareConstructor(ClassDefinition classDefinition, CachedInstanceBinder cachedInstanceBinder)
    {
        MethodDefinition constructorDefinition = classDefinition.declareConstructor(a(PUBLIC));
        BytecodeBlock body = constructorDefinition.getBody();
        body.append(constructorDefinition.getThis())
                .invokeConstructor(Object.class);
        cachedInstanceBinder.generateInitializations(constructorDefinition.getThis(), body);
        body.ret();
    }

    private static Variable getOrDeclareVariable(Scope scope, IrVariable variable)
    {
        return getOrDeclareVariable(scope, compilerType(variable.type()), name(variable));
    }

    private static Variable getOrDeclareVariable(Scope scope, ParameterizedType type, String name)
    {
        try {
            return scope.getVariable(name);
        }
        catch (IllegalArgumentException e) {
            return scope.declareVariable(type, name);
        }
    }

    private static ParameterizedType compilerType(Type type)
    {
        return type(wrap(type.getJavaType()));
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
            implements IrNodeVisitor<Scope, BytecodeNode>
    {
        private final ClassDefinition classDefinition;
        private final CachedInstanceBinder cachedInstanceBinder;
        private final Map<Lambda, CompiledLambda> compiledLambdaMap;
        private final Map<Integer, Variable> variables;
        private final Map<String, String> referenceNameToScopeName;
        private final CharVarcharCoercion charVarcharCoercion;

        private final Map<IrLabel, LabelNode> continueLabels = new HashMap<>();
        private final Map<IrLabel, LabelNode> breakLabels = new HashMap<>();

        public BytecodeVisitor(
                ClassDefinition classDefinition,
                CachedInstanceBinder cachedInstanceBinder,
                Map<Lambda, CompiledLambda> compiledLambdaMap,
                Map<Integer, Variable> variables,
                Map<String, String> referenceNameToScopeName,
                CharVarcharCoercion charVarcharCoercion)
        {
            this.classDefinition = requireNonNull(classDefinition, "classDefinition is null");
            this.cachedInstanceBinder = requireNonNull(cachedInstanceBinder, "cachedInstanceBinder is null");
            this.compiledLambdaMap = requireNonNull(compiledLambdaMap, "compiledLambdaMap is null");
            this.variables = requireNonNull(variables, "variables is null");
            this.referenceNameToScopeName = requireNonNull(referenceNameToScopeName, "referenceNameToScopeName is null");
            this.charVarcharCoercion = requireNonNull(charVarcharCoercion, "charVarcharCoercion is null");
        }

        @Override
        public BytecodeNode visitNode(IrNode node, Scope context)
        {
            throw new VerifyException("Unsupported node: " + node.getClass().getSimpleName());
        }

        @Override
        public BytecodeNode visitRoutine(IrRoutine node, Scope scope)
        {
            return process(node.body(), scope);
        }

        @Override
        public BytecodeNode visitSet(IrSet node, Scope scope)
        {
            return new BytecodeBlock()
                    .append(compile(node.value(), scope))
                    .putVariable(variables.get(node.target().field()));
        }

        @Override
        public BytecodeNode visitBlock(IrBlock node, Scope scope)
        {
            BytecodeBlock block = new BytecodeBlock();

            for (IrVariable sqlVariable : node.variables()) {
                block.append(compile(sqlVariable.defaultValue(), scope))
                        .putVariable(variables.get(sqlVariable.field()));
            }

            LabelNode continueLabel = new LabelNode("continue");
            LabelNode breakLabel = new LabelNode("break");

            node.label().ifPresent(label -> {
                verify(continueLabels.putIfAbsent(label, continueLabel) == null, "continue label for loop label %s already exists", label);
                verify(breakLabels.putIfAbsent(label, breakLabel) == null, "break label for loop label %s already exists", label);
                block.visitLabel(continueLabel);
            });

            for (IrStatement statement : node.statements()) {
                block.append(process(statement, scope));
            }

            if (node.label().isPresent()) {
                block.visitLabel(breakLabel);
            }

            return block;
        }

        @Override
        public BytecodeNode visitReturn(IrReturn node, Scope scope)
        {
            Expression value = node.value();
            return new BytecodeBlock()
                    .append(compile(value, scope))
                    .ret(wrap(value.type().getJavaType()));
        }

        @Override
        public BytecodeNode visitContinue(IrContinue node, Scope scope)
        {
            LabelNode label = continueLabels.get(node.target());
            verify(label != null, "continue target does not exist");
            return new BytecodeBlock()
                    .gotoLabel(label);
        }

        @Override
        public BytecodeNode visitBreak(IrBreak node, Scope scope)
        {
            LabelNode label = breakLabels.get(node.target());
            verify(label != null, "break target does not exist");
            return new BytecodeBlock()
                    .gotoLabel(label);
        }

        @Override
        public BytecodeNode visitIf(IrIf node, Scope scope)
        {
            IfStatement ifStatement = new IfStatement()
                    .condition(compileBoolean(node.condition(), scope))
                    .ifTrue(process(node.ifTrue(), scope));

            if (node.ifFalse().isPresent()) {
                ifStatement.ifFalse(process(node.ifFalse().get(), scope));
            }

            return ifStatement;
        }

        @Override
        public BytecodeNode visitWhile(IrWhile node, Scope scope)
        {
            return compileLoop(scope, node.label(), interruption -> new WhileLoop()
                    .condition(compileBoolean(node.condition(), scope))
                    .body(new BytecodeBlock()
                            .append(interruption)
                            .append(process(node.body(), scope))));
        }

        @Override
        public BytecodeNode visitRepeat(IrRepeat node, Scope scope)
        {
            return compileLoop(scope, node.label(), interruption -> new DoWhileLoop()
                    .condition(not(compileBoolean(node.condition(), scope)))
                    .body(new BytecodeBlock()
                            .append(interruption)
                            .append(process(node.block(), scope))));
        }

        @Override
        public BytecodeNode visitLoop(IrLoop node, Scope scope)
        {
            return compileLoop(scope, node.label(), interruption -> new WhileLoop()
                    .condition(loadBoolean(true))
                    .body(new BytecodeBlock()
                            .append(interruption)
                            .append(process(node.block(), scope))));
        }

        private BytecodeNode compileLoop(Scope scope, Optional<IrLabel> label, Function<BytecodeBlock, BytecodeNode> loop)
        {
            BytecodeBlock block = new BytecodeBlock();

            Variable interruption = scope.getOrCreateTempVariable(int.class);
            block.putVariable(interruption, 0);

            BytecodeBlock interruptionBlock = new BytecodeBlock()
                    .append(interruption.increment())
                    .append(new IfStatement()
                            .condition(greaterThanOrEqual(interruption, constantInt(1000)))
                            .ifTrue(new BytecodeBlock()
                                    .append(interruption.set(constantInt(0)))
                                    .append(throwIfInterrupted())));

            LabelNode continueLabel = new LabelNode("continue");
            LabelNode breakLabel = new LabelNode("break");

            if (label.isPresent()) {
                verify(continueLabels.putIfAbsent(label.get(), continueLabel) == null, "continue label for loop label %s already exists", label.get());
                verify(breakLabels.putIfAbsent(label.get(), breakLabel) == null, "break label for loop label %s already exists", label.get());
                block.visitLabel(continueLabel);
            }

            block.append(loop.apply(interruptionBlock));

            if (label.isPresent()) {
                block.visitLabel(breakLabel);
            }

            scope.releaseTempVariableForReuse(interruption);

            return block;
        }

        private BytecodeNode compile(Expression expression, Scope scope)
        {
            BiFunction<Reference, Scope, BytecodeNode> routineReferenceCompiler = (reference, refScope) -> {
                String scopeName = referenceNameToScopeName.get(reference.name());
                if (scopeName != null) {
                    Class<?> boxedType = wrap(reference.type().getJavaType());
                    return new BytecodeBlock()
                            .append(refScope.getVariable(scopeName))
                            .append(unboxPrimitiveIfNecessary(refScope, boxedType));
                }
                throw new UnsupportedOperationException("Reference not found in routine variables: " + reference.name());
            };

            ExpressionBytecodeCompiler expressionCompiler = new ExpressionBytecodeCompiler(
                    classDefinition,
                    cachedInstanceBinder.getCallSiteBinder(),
                    cachedInstanceBinder,
                    routineReferenceCompiler,
                    functionManager,
                    metadata,
                    typeManager,
                    charVarcharCoercion,
                    compiledLambdaMap,
                    contextArguments(expression, scope));

            BytecodeBlock block = new BytecodeBlock()
                    .comment("boolean wasNull = false;")
                    .putVariable(scope.getVariable("wasNull"), expression.type().getJavaType() == void.class);
            if (isClassDumpEnabled()) {
                block.comment("expression: " + expression);
            }
            return block
                    .append(expressionCompiler.compile(expression, scope))
                    .append(boxPrimitiveIfNecessary(scope, wrap(expression.type().getJavaType())));
        }

        private List<Parameter> contextArguments(Expression expression, Scope scope)
        {
            ImmutableList.Builder<Parameter> arguments = ImmutableList.builder();
            arguments.add(arg("session", ConnectorSession.class));
            SymbolsExtractor.extractUnique(expression).stream()
                    .map(symbol -> referenceNameToScopeName.get(symbol.name()))
                    .filter(Objects::nonNull)
                    .distinct()
                    .map(name -> arg(name, scope.getVariable(name).getType()))
                    .forEach(arguments::add);
            return arguments.build();
        }

        private BytecodeNode compileBoolean(Expression expression, Scope scope)
        {
            checkArgument(expression.type().equals(BooleanType.BOOLEAN), "type must be boolean");

            LabelNode notNull = new LabelNode("notNull");
            LabelNode done = new LabelNode("done");

            return new BytecodeBlock()
                    .append(compile(expression, scope))
                    .comment("if value is null, return false, otherwise unbox")
                    .dup()
                    .ifNotNullGoto(notNull)
                    .pop()
                    .push(false)
                    .gotoLabel(done)
                    .visitLabel(notNull)
                    .invokeVirtual(Boolean.class, "booleanValue", boolean.class)
                    .visitLabel(done);
        }

        private static BytecodeNode not(BytecodeNode node)
        {
            LabelNode trueLabel = new LabelNode("true");
            LabelNode endLabel = new LabelNode("end");
            return new BytecodeBlock()
                    .append(node)
                    .comment("boolean not")
                    .ifTrueGoto(trueLabel)
                    .push(true)
                    .gotoLabel(endLabel)
                    .visitLabel(trueLabel)
                    .push(false)
                    .visitLabel(endLabel);
        }
    }

    private static Set<Lambda> extractLambda(IrNode node)
    {
        ImmutableSet.Builder<Lambda> lambdas = ImmutableSet.builder();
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
