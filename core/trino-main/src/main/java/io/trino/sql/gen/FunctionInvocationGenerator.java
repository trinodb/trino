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
package io.trino.sql.gen;

import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Primitives;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.Variable;
import io.trino.connector.CatalogHandle;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.FunctionNullability;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.InvocationConvention.InvocationArgumentConvention;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.spi.type.FunctionType;
import io.trino.sql.gen.ExpressionBytecodeCompiler.CallTarget;
import io.trino.sql.gen.InputReferenceExpression.ValueBlockPosition;
import io.trino.sql.ir.Expression;
import jakarta.annotation.Nullable;

import java.lang.constant.ClassDesc;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodType;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.constantFalse;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantTrue;
import static io.airlift.classfile.BytecodeExpressions.defaultValue;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.DescriptorUtils.classDesc;
import static io.trino.metadata.FunctionManager.FunctionSource.CONNECTOR;
import static io.trino.metadata.FunctionManager.sourceOf;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BOXED_NULLABLE;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FUNCTION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NULL_FLAG;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.sql.gen.ExpressionCompilerUtils.boxIfNecessary;
import static io.trino.sql.gen.ExpressionCompilerUtils.castIfNeeded;
import static io.trino.sql.gen.ExpressionCompilerUtils.unboxIfNecessary;
import static io.trino.util.CompilerUtils.accessibleType;
import static java.util.Objects.requireNonNull;

final class FunctionInvocationGenerator
{
    private FunctionInvocationGenerator() {}

    record ShortCircuitGuard(Variable variable, boolean shared)
    {
        ShortCircuitGuard
        {
            requireNonNull(variable, "variable is null");
        }
    }

    private sealed interface ArgumentSource
    {
        boolean supportsInstanceFactory();
    }

    private record ExpressionArguments(List<Expression> arguments)
            implements ArgumentSource
    {
        @Override
        public boolean supportsInstanceFactory()
        {
            return true;
        }
    }

    private record BytecodeArguments(List<BytecodeExpression> arguments)
            implements ArgumentSource
    {
        @Override
        public boolean supportsInstanceFactory()
        {
            return false;
        }
    }

    static BytecodeExpression generateBytecodeCall(
            ExpressionGeneratorContext context,
            FunctionManager functionManager,
            ResolvedFunction function,
            List<BytecodeExpression> arguments)
    {
        FunctionNullability nullability = function.functionNullability();
        int argumentCount = arguments.size();
        List<InvocationArgumentConvention> argumentConventions = new ArrayList<>(argumentCount);
        InputReferenceExpression[] inputReferences = new InputReferenceExpression[argumentCount];
        for (int index = 0; index < argumentCount; index++) {
            if (arguments.get(index) instanceof InputReferenceExpression input) {
                inputReferences[index] = input;
            }
            argumentConventions.add(preferredConvention(inputReferences[index] != null, argumentCount, nullability.isArgumentNullable(index)));
        }

        CallFrame frame = createFrame(
                context,
                functionManager,
                function,
                argumentConventions,
                new BytecodeArguments(arguments),
                inputReferences,
                new BytecodeExpression[argumentCount]);
        CallTarget child = frame.advance(null);
        checkState(child == null, "Pre-compiled bytecode call cannot defer child expressions");
        return frame.finish();
    }

    static BytecodeExpression generateExpressionCall(
            ExpressionGeneratorContext rootContext,
            FunctionManager functionManager,
            ResolvedFunction rootFunction,
            List<Expression> rootArguments)
    {
        // Evaluate nested Call/Cast chains iteratively using an explicit stack so deeply nested
        // arithmetic or coercion trees (left-deep, right-deep, or mixed) use O(1) JVM stack depth.
        Deque<CallFrame> stack = new ArrayDeque<>();
        stack.push(createExpressionFrame(rootContext, functionManager, rootFunction, rootArguments));
        BytecodeExpression completedChild = null;

        while (!stack.isEmpty()) {
            CallFrame frame = stack.peek();
            CallTarget childTarget = frame.advance(completedChild);
            completedChild = null;
            if (childTarget != null) {
                stack.push(createExpressionFrame(frame.pendingChildContext(), functionManager, childTarget.function(), childTarget.arguments()));
            }
            else {
                completedChild = frame.finish();
                stack.pop();
            }
        }
        return requireNonNull(completedChild, "completedChild is null");
    }

    private static CallFrame createExpressionFrame(
            ExpressionGeneratorContext context,
            FunctionManager functionManager,
            ResolvedFunction function,
            List<Expression> arguments)
    {
        context.recordExpressionComplexity(1);
        Optional<MethodHandle> boundPattern = RegulatorExpressionCompiler.bindPattern(context.templateBindings(), function, arguments);
        if (boundPattern.isPresent()) {
            Expression input = arguments.getFirst();
            return createBoundFrame(
                    context,
                    new FunctionNullability(false, ImmutableList.of(false)),
                    new InvocationConvention(ImmutableList.of(NEVER_NULL), FAIL_ON_NULL, true, false),
                    boundPattern.orElseThrow(),
                    null,
                    null,
                    null,
                    ImmutableList.of(),
                    new ExpressionArguments(ImmutableList.of(input)),
                    new InputReferenceExpression[1],
                    new BytecodeExpression[] {context.tryNonNullConstant(input).orElse(null)});
        }

        FunctionNullability nullability = function.functionNullability();
        int argumentCount = arguments.size();
        List<InvocationArgumentConvention> argumentConventions = new ArrayList<>(argumentCount);
        InputReferenceExpression[] inputReferences = new InputReferenceExpression[argumentCount];
        BytecodeExpression[] nonNullConstants = new BytecodeExpression[argumentCount];
        for (int index = 0; index < argumentCount; index++) {
            Expression argument = arguments.get(index);
            if (function.signature().getArgumentTypes().get(index) instanceof FunctionType) {
                argumentConventions.add(FUNCTION);
                continue;
            }
            InputReferenceExpression inputReference = context.tryInputReference(argument).orElse(null);
            inputReferences[index] = inputReference;
            if (inputReference == null) {
                nonNullConstants[index] = context.tryNonNullConstant(argument).orElse(null);
            }
            argumentConventions.add(preferredConvention(inputReference != null, argumentCount, nullability.isArgumentNullable(index)));
        }

        return createFrame(
                context,
                functionManager,
                function,
                argumentConventions,
                new ExpressionArguments(arguments),
                inputReferences,
                nonNullConstants);
    }

    private static CallFrame createFrame(
            ExpressionGeneratorContext context,
            FunctionManager functionManager,
            ResolvedFunction function,
            List<InvocationArgumentConvention> argumentConventions,
            ArgumentSource argumentSource,
            InputReferenceExpression[] inputReferences,
            BytecodeExpression[] nonNullConstants)
    {
        FunctionNullability nullability = function.functionNullability();
        boolean supportsInstanceFactory = argumentSource.supportsInstanceFactory();
        InvocationConvention convention = new InvocationConvention(
                argumentConventions,
                nullability.isReturnNullable() ? NULLABLE_RETURN : FAIL_ON_NULL,
                true,
                supportsInstanceFactory);
        ScalarFunctionImplementation implementation = functionManager.getScalarFunctionImplementation(function, convention);
        MethodHandle instanceFactory = implementation.getInstanceFactory().orElse(null);
        BytecodeExpression instance = instanceFactory != null ? context.cachedInstance(instanceFactory) : null;
        if (instance != null && !supportsInstanceFactory) {
            throw new IllegalArgumentException("Simple method invocation can not use an instance factory");
        }
        return createBoundFrame(
                context,
                nullability,
                convention,
                implementation.getMethodHandle(),
                instance,
                instanceFactory != null ? accessibleType(instanceFactory.type().returnType()) : null,
                sourceOf(function) == CONNECTOR ? function.catalogHandle() : null,
                implementation.getLambdaInterfaces(),
                argumentSource,
                inputReferences,
                nonNullConstants);
    }

    private static CallFrame createBoundFrame(
            ExpressionGeneratorContext context,
            FunctionNullability nullability,
            InvocationConvention convention,
            MethodHandle methodHandle,
            @Nullable BytecodeExpression instance,
            @Nullable Class<?> instanceType,
            @Nullable CatalogHandle connectorCatalogHandle,
            List<Class<?>> lambdaInterfaces,
            ArgumentSource argumentSource,
            InputReferenceExpression[] inputReferences,
            BytecodeExpression[] nonNullConstants)
    {
        List<InvocationArgumentConvention> argumentConventions = convention.getArgumentConventions();
        MethodType methodType = methodHandle.type();
        Class<?> accessibleReturnType = accessibleType(methodType.returnType());
        Class<?> expressionType = accessibleType(Primitives.unwrap(methodType.returnType()));

        int shortCircuitableCount = 0;
        int lastShortCircuitableIndex = -1;
        for (int index = 0; index < argumentConventions.size(); index++) {
            if (canShortCircuit(argumentConventions.get(index), nonNullConstants[index])) {
                shortCircuitableCount++;
                lastShortCircuitableIndex = index;
            }
        }
        boolean mayShortCircuit = shortCircuitableCount > 0;
        ShortCircuitGuard outerGuard = context.shortCircuitGuard();

        // Common fast path: one potentially-null short-circuitable argument with only pure constants
        // after it (e.g. col = 'x', x + 1, CAST(x AS ...)). Avoids allocating a callShortCircuited
        // boolean and extra guard branches.
        boolean singleShortCircuit = outerGuard == null
                && shortCircuitableCount == 1
                && allNonNullConstantsAfter(nonNullConstants, lastShortCircuitableIndex);

        CodeBlock.Builder setup;
        CodeBlock.Builder outerSetup = null;
        Variable outerGuardWrapper = null;
        ExpressionGeneratorContext frameContext;
        Variable result = null;
        Variable shortCircuited = null;

        if (outerGuard != null && !mayShortCircuit) {
            outerSetup = context.block();
            outerGuardWrapper = outerGuard.variable();
            result = outerSetup.declare(context.uniqueName("result"), defaultValue(expressionType));
            setup = blockBuilder();
            frameContext = context.withBlock(setup);
        }
        else {
            setup = context.block();
            frameContext = context;
            if (outerGuard != null) {
                // Reuse the parent's guard directly when our null short-circuits the parent too;
                // otherwise copy it so a null in this call does not short-circuit a nullable parent argument.
                shortCircuited = outerGuard.shared()
                        ? outerGuard.variable()
                        : setup.declare(context.uniqueName("callShortCircuited"), outerGuard.variable());
            }
        }

        return new CallFrame(
                frameContext,
                setup,
                outerSetup,
                outerGuardWrapper,
                nullability,
                convention,
                methodHandle,
                methodType,
                accessibleReturnType,
                expressionType,
                instance,
                instanceType,
                connectorCatalogHandle,
                lambdaInterfaces,
                argumentSource,
                inputReferences,
                nonNullConstants,
                mayShortCircuit,
                singleShortCircuit,
                result,
                shortCircuited);
    }

    private static final class CallFrame
    {
        private final ExpressionGeneratorContext context;
        private final CodeBlock.Builder setup;
        @Nullable
        private final CodeBlock.Builder outerSetup;
        @Nullable
        private final Variable outerGuardWrapper;
        private final FunctionNullability nullability;
        private final InvocationConvention convention;
        private final MethodHandle methodHandle;
        private final MethodType methodType;
        private final Class<?> accessibleReturnType;
        private final Class<?> expressionType;
        @Nullable
        private final BytecodeExpression instance;
        @Nullable
        private final Class<?> instanceType;
        @Nullable
        private final CatalogHandle connectorCatalogHandle;
        private final List<Class<?>> lambdaInterfaces;
        private final ArgumentSource argumentSource;
        private final InputReferenceExpression[] inputReferences;
        private final BytecodeExpression[] nonNullConstants;
        private final boolean mayShortCircuit;
        private final boolean singleShortCircuit;
        @Nullable
        private final Variable result;
        private final List<BytecodeExpression> invocationArguments;

        @Nullable
        private Variable shortCircuited;
        private int parameterIndex;
        private int argumentIndex;
        private int lambdaIndex;
        private boolean instanceBound;
        @Nullable
        private BytecodeExpression nullBlockCondition;
        @Nullable
        private ExpressionGeneratorContext pendingChildContext;

        private CallFrame(
                ExpressionGeneratorContext context,
                CodeBlock.Builder setup,
                @Nullable CodeBlock.Builder outerSetup,
                @Nullable Variable outerGuardWrapper,
                FunctionNullability nullability,
                InvocationConvention convention,
                MethodHandle methodHandle,
                MethodType methodType,
                Class<?> accessibleReturnType,
                Class<?> expressionType,
                @Nullable BytecodeExpression instance,
                @Nullable Class<?> instanceType,
                @Nullable CatalogHandle connectorCatalogHandle,
                List<Class<?>> lambdaInterfaces,
                ArgumentSource argumentSource,
                InputReferenceExpression[] inputReferences,
                BytecodeExpression[] nonNullConstants,
                boolean mayShortCircuit,
                boolean singleShortCircuit,
                @Nullable Variable result,
                @Nullable Variable shortCircuited)
        {
            this.context = context;
            this.setup = setup;
            this.outerSetup = outerSetup;
            this.outerGuardWrapper = outerGuardWrapper;
            this.nullability = nullability;
            this.convention = convention;
            this.methodHandle = methodHandle;
            this.methodType = methodType;
            this.accessibleReturnType = accessibleReturnType;
            this.expressionType = expressionType;
            this.instance = instance;
            this.instanceType = instanceType;
            this.connectorCatalogHandle = connectorCatalogHandle;
            this.lambdaInterfaces = lambdaInterfaces;
            this.argumentSource = argumentSource;
            this.inputReferences = inputReferences;
            this.nonNullConstants = nonNullConstants;
            this.mayShortCircuit = mayShortCircuit;
            this.singleShortCircuit = singleShortCircuit;
            this.result = result;
            this.shortCircuited = shortCircuited;
            this.invocationArguments = new ArrayList<>(methodType.parameterCount());
        }

        private ExpressionGeneratorContext pendingChildContext()
        {
            ExpressionGeneratorContext childContext = requireNonNull(pendingChildContext, "pendingChildContext is null");
            pendingChildContext = null;
            return childContext;
        }

        @Nullable
        private CallTarget advance(@Nullable BytecodeExpression resumedValue)
        {
            while (parameterIndex < methodType.parameterCount()) {
                Class<?> parameterType = accessibleType(methodType.parameterType(parameterIndex));
                if (instance != null && !instanceBound) {
                    checkState(parameterType.isAssignableFrom(requireNonNull(instanceType, "instanceType is null")), "Mismatched instance parameter");
                    invocationArguments.add(castIfNeeded(instance, parameterType));
                    instanceBound = true;
                    parameterIndex++;
                    continue;
                }
                if (parameterType == ConnectorSession.class) {
                    invocationArguments.add(connectorCatalogHandle == null ? context.session() : context.connectorSession(connectorCatalogHandle));
                    parameterIndex++;
                    continue;
                }

                InvocationArgumentConvention argumentConvention = convention.getArgumentConvention(argumentIndex);
                BytecodeExpression nonNullConstant = nonNullConstants[argumentIndex];
                switch (argumentConvention) {
                    case NEVER_NULL -> {
                        checkArgument(!Primitives.isWrapperType(parameterType), "Non-nullable argument must not be primitive wrapper type");
                        if (nonNullConstant != null) {
                            invocationArguments.add(castIfNeeded(nonNullConstant, parameterType));
                            parameterIndex++;
                            argumentIndex++;
                            break;
                        }
                        if (resumedValue == null) {
                            ShortCircuitGuard childGuard = shortCircuited != null ? new ShortCircuitGuard(shortCircuited, true) : null;
                            CallTarget child = tryPushChild(childGuard);
                            if (child != null) {
                                return child;
                            }
                        }
                        if (singleShortCircuit) {
                            BytecodeExpression value = resumedValue != null ? resumedValue : compileDirect(setup, Optional.empty());
                            invocationArguments.add(assignIfNeeded(setup, context, value, parameterType));
                        }
                        else if (shortCircuited == null) {
                            BytecodeExpression value = resumedValue != null ? resumedValue : compileDirect(setup, Optional.empty());
                            invocationArguments.add(assignIfNeeded(setup, context, value, parameterType));
                            // Declare lazily after the first argument so left-deep call chains do not keep
                            // pending guard locals live across earlier subexpressions.
                            shortCircuited = setup.declare(context.uniqueName("callShortCircuited"), context.wasNull());
                        }
                        else if (resumedValue instanceof Variable variable && variable.type().equals(classDesc(parameterType))) {
                            invocationArguments.add(variable);
                            setup.append(IfStatement.builder()
                                    .condition(context.wasNull())
                                    .then(block(shortCircuited.set(constantTrue())))
                                    .build());
                        }
                        else {
                            Variable local = setup.declare(context.uniqueName("argument"), defaultValue(parameterType));
                            CodeBlock.Builder eval = blockBuilder();
                            BytecodeExpression value = resumedValue != null ? resumedValue : compileDirect(eval, Optional.empty());
                            eval.append(local.set(castIfNeeded(value, parameterType)));
                            eval.append(IfStatement.builder()
                                    .condition(context.wasNull())
                                    .then(block(shortCircuited.set(constantTrue())))
                                    .build());
                            setup.append(IfStatement.builder()
                                    .condition(shortCircuited.not())
                                    .then(eval.build())
                                    .build());
                            invocationArguments.add(local);
                        }
                        resumedValue = null;
                        parameterIndex++;
                        argumentIndex++;
                    }
                    case NULL_FLAG -> {
                        if (nonNullConstant != null) {
                            invocationArguments.add(castIfNeeded(nonNullConstant, parameterType));
                            invocationArguments.add(constantFalse());
                            parameterIndex += 2;
                            argumentIndex++;
                            break;
                        }
                        if (resumedValue == null) {
                            ShortCircuitGuard childGuard = shortCircuited != null ? new ShortCircuitGuard(shortCircuited, false) : null;
                            CallTarget child = tryPushChild(childGuard);
                            if (child != null) {
                                return child;
                            }
                        }
                        BytecodeExpression value;
                        Variable nullFlag;
                        if (shortCircuited == null) {
                            BytecodeExpression compiled = resumedValue != null ? resumedValue : compileDirect(setup, Optional.empty());
                            value = assignIfNeeded(setup, context, compiled, parameterType);
                            nullFlag = setup.declare(context.uniqueName("argumentWasNull"), context.wasNull());
                            setup.append(context.wasNull().set(constantFalse()));
                        }
                        else {
                            Variable local = setup.declare(context.uniqueName("argument"), defaultValue(parameterType));
                            nullFlag = setup.declare(context.uniqueName("argumentWasNull"), constantFalse());
                            CodeBlock.Builder eval = blockBuilder();
                            BytecodeExpression compiled = resumedValue != null ? resumedValue : compileDirect(eval, Optional.empty());
                            eval.append(local.set(castIfNeeded(compiled, parameterType)));
                            eval.append(nullFlag.set(context.wasNull()));
                            eval.append(context.wasNull().set(constantFalse()));
                            setup.append(IfStatement.builder()
                                    .condition(shortCircuited.not())
                                    .then(eval.build())
                                    .build());
                            value = local;
                        }
                        resumedValue = null;
                        invocationArguments.add(value);
                        invocationArguments.add(nullFlag);
                        parameterIndex += 2;
                        argumentIndex++;
                    }
                    case BOXED_NULLABLE -> {
                        if (nonNullConstant != null) {
                            invocationArguments.add(boxNonNullConstant(nonNullConstant, parameterType));
                            parameterIndex++;
                            argumentIndex++;
                            break;
                        }
                        if (resumedValue == null) {
                            ShortCircuitGuard childGuard = shortCircuited != null ? new ShortCircuitGuard(shortCircuited, false) : null;
                            CallTarget child = tryPushChild(childGuard);
                            if (child != null) {
                                return child;
                            }
                        }
                        Variable value;
                        if (shortCircuited == null) {
                            BytecodeExpression compiled = resumedValue != null ? resumedValue : compileDirect(setup, Optional.empty());
                            value = setup.declare(context.uniqueName("argument"), boxIfNecessary(compiled, parameterType, context.wasNull()));
                            setup.append(context.wasNull().set(constantFalse()));
                        }
                        else {
                            value = setup.declare(context.uniqueName("argument"), defaultValue(parameterType));
                            CodeBlock.Builder eval = blockBuilder();
                            BytecodeExpression compiled = resumedValue != null ? resumedValue : compileDirect(eval, Optional.empty());
                            eval.append(value.set(boxIfNecessary(compiled, parameterType, context.wasNull())));
                            eval.append(context.wasNull().set(constantFalse()));
                            setup.append(IfStatement.builder()
                                    .condition(shortCircuited.not())
                                    .then(eval.build())
                                    .build());
                        }
                        resumedValue = null;
                        invocationArguments.add(value);
                        parameterIndex++;
                        argumentIndex++;
                    }
                    case VALUE_BLOCK_POSITION, VALUE_BLOCK_POSITION_NOT_NULL -> {
                        boolean checkNotNull = argumentConvention == VALUE_BLOCK_POSITION_NOT_NULL;
                        InputReferenceExpression input = requireInputReference(inputReferences[argumentIndex], argumentConvention);
                        if (singleShortCircuit && checkNotNull) {
                            ValueBlockPosition leaf = input.loadValueBlockAndPosition(setup, context::uniqueName);
                            invocationArguments.add(castIfNeeded(leaf.valueBlock(), parameterType));
                            invocationArguments.add(leaf.valuePosition());
                            nullBlockCondition = leaf.isNull();
                        }
                        else if (shortCircuited == null) {
                            ValueBlockPosition leaf = input.loadValueBlockAndPosition(setup, context::uniqueName);
                            Variable valueBlock = setup.declare(context.uniqueName("argumentBlock"), castIfNeeded(leaf.valueBlock(), parameterType));
                            if (checkNotNull) {
                                shortCircuited = setup.declare(context.uniqueName("callShortCircuited"), leaf.isNull());
                                setup.append(IfStatement.builder()
                                        .condition(shortCircuited)
                                        .then(block(context.wasNull().set(constantTrue())))
                                        .build());
                            }
                            invocationArguments.add(valueBlock);
                            invocationArguments.add(leaf.valuePosition());
                        }
                        else {
                            Variable valueBlock = setup.declare(context.uniqueName("argumentBlock"), defaultValue(parameterType));
                            Variable valuePosition = setup.declare(context.uniqueName("argumentPosition"), constantInt(0));
                            CodeBlock.Builder eval = blockBuilder();
                            ValueBlockPosition leaf = input.loadValueBlockAndPosition(eval, context::uniqueName);
                            eval.append(valueBlock.set(castIfNeeded(leaf.valueBlock(), parameterType)));
                            eval.append(valuePosition.set(leaf.valuePosition()));
                            if (checkNotNull) {
                                eval.append(IfStatement.builder()
                                        .condition(leaf.isNull())
                                        .then(block(context.wasNull().set(constantTrue()), shortCircuited.set(constantTrue())))
                                        .build());
                            }
                            setup.append(IfStatement.builder()
                                    .condition(shortCircuited.not())
                                    .then(eval.build())
                                    .build());
                            invocationArguments.add(valueBlock);
                            invocationArguments.add(valuePosition);
                        }
                        parameterIndex += 2;
                        argumentIndex++;
                    }
                    case FUNCTION -> {
                        Class<?> lambdaInterface = lambdaInterfaces.get(lambdaIndex);
                        BytecodeExpression value;
                        if (shortCircuited == null) {
                            BytecodeExpression lambdaExpression = compileDirect(setup, Optional.of(lambdaInterface));
                            value = assignIfNeeded(setup, context, lambdaExpression, parameterType);
                        }
                        else {
                            Variable local = setup.declare(context.uniqueName("argument"), defaultValue(parameterType));
                            CodeBlock.Builder eval = blockBuilder();
                            // Compile eagerly so any cached instances or lambda cache fields are declared before constructor generation
                            BytecodeExpression lambdaExpression = compileDirect(eval, Optional.of(lambdaInterface));
                            eval.append(local.set(castIfNeeded(lambdaExpression, parameterType)));
                            setup.append(IfStatement.builder()
                                    .condition(shortCircuited.not())
                                    .then(eval.build())
                                    .build());
                            value = local;
                        }
                        invocationArguments.add(value);
                        parameterIndex++;
                        argumentIndex++;
                        lambdaIndex++;
                    }
                    case BLOCK_POSITION, BLOCK_POSITION_NOT_NULL, FLAT, IN_OUT -> throw new UnsupportedOperationException("Unsupported argument convention: " + argumentConvention);
                }
            }
            return null;
        }

        private BytecodeExpression finish()
        {
            Variable wasNull = context.wasNull();
            if (singleShortCircuit) {
                Variable singleResult = setup.declare(context.uniqueName("result"), defaultValue(expressionType));
                BytecodeExpression invocation = buildInvocation(methodHandle, invocationArguments, nullability, accessibleReturnType, wasNull, singleResult.type());
                if (nullBlockCondition != null) {
                    setup.append(IfStatement.builder()
                            .condition(nullBlockCondition)
                            .then(block(wasNull.set(constantTrue())))
                            .otherwise(block(singleResult.set(invocation)))
                            .build());
                }
                else {
                    setup.append(IfStatement.builder()
                            .condition(wasNull.not())
                            .then(block(singleResult.set(invocation)))
                            .build());
                }
                return singleResult;
            }

            if (outerGuardWrapper != null) {
                BytecodeExpression invocation = buildInvocation(methodHandle, invocationArguments, nullability, accessibleReturnType, wasNull, result.type());
                setup.append(result.set(invocation));
                outerSetup.append(IfStatement.builder()
                        .condition(outerGuardWrapper.not())
                        .then(setup.build())
                        .build());
                return result;
            }

            if (mayShortCircuit) {
                Variable callResult = setup.declare(context.uniqueName("result"), defaultValue(expressionType));
                BytecodeExpression invocation = buildInvocation(methodHandle, invocationArguments, nullability, accessibleReturnType, wasNull, callResult.type());
                setup.append(IfStatement.builder()
                        .condition(requireNonNull(shortCircuited, "shortCircuited is null").not())
                        .then(block(callResult.set(invocation)))
                        .build());
                return callResult;
            }

            Variable callResult = setup.declare(expressionType, context.uniqueName("result"));
            BytecodeExpression invocation = buildInvocation(methodHandle, invocationArguments, nullability, accessibleReturnType, wasNull, callResult.type());
            setup.append(callResult.set(invocation));
            return callResult;
        }

        @Nullable
        private CallTarget tryPushChild(@Nullable ShortCircuitGuard guard)
        {
            if (!(argumentSource instanceof ExpressionArguments(List<Expression> arguments))) {
                return null;
            }
            CallTarget childTarget = context.tryCallTarget(arguments.get(argumentIndex));
            if (childTarget == null) {
                return null;
            }
            pendingChildContext = context.withBlockAndGuard(setup, guard);
            return childTarget;
        }

        private BytecodeExpression compileDirect(CodeBlock.Builder targetBlock, Optional<Class<?>> lambdaInterface)
        {
            return switch (argumentSource) {
                case ExpressionArguments(List<Expression> arguments) -> context.compile(arguments.get(argumentIndex), targetBlock, lambdaInterface);
                case BytecodeArguments(List<BytecodeExpression> arguments) -> {
                    checkArgument(lambdaInterface.isEmpty(), "Simple method invocation can not use lambda arguments");
                    yield arguments.get(argumentIndex);
                }
            };
        }
    }

    private static BytecodeExpression buildInvocation(
            MethodHandle methodHandle,
            List<BytecodeExpression> invocationArguments,
            FunctionNullability nullability,
            Class<?> accessibleReturnType,
            Variable wasNull,
            ClassDesc resultType)
    {
        BytecodeExpression invocation = boundMethodHandle(methodHandle)
                .invoke(invocationArguments.toArray(BytecodeExpression[]::new));
        if (nullability.isReturnNullable()) {
            invocation = unboxIfNecessary(invocation, accessibleReturnType, wasNull);
        }
        return castIfNeeded(invocation, resultType);
    }

    private static BytecodeExpression boxNonNullConstant(BytecodeExpression value, Class<?> targetType)
    {
        if (!Primitives.isWrapperType(targetType)) {
            return castIfNeeded(value, targetType);
        }
        Class<?> primitiveType = Primitives.unwrap(targetType);
        return invokeStatic(targetType, "valueOf", targetType, castIfNeeded(value, primitiveType));
    }

    private static boolean canShortCircuit(InvocationArgumentConvention convention, @Nullable BytecodeExpression nonNullConstant)
    {
        return (convention == NEVER_NULL && nonNullConstant == null) || convention == VALUE_BLOCK_POSITION_NOT_NULL;
    }

    private static boolean allNonNullConstantsAfter(BytecodeExpression[] nonNullConstants, int index)
    {
        for (int next = index + 1; next < nonNullConstants.length; next++) {
            if (nonNullConstants[next] == null) {
                return false;
            }
        }
        return true;
    }

    private static InputReferenceExpression requireInputReference(@Nullable InputReferenceExpression inputReference, InvocationArgumentConvention convention)
    {
        if (inputReference == null) {
            throw new IllegalArgumentException(convention + " requires an input reference");
        }
        return inputReference;
    }

    private static BytecodeExpression assignIfNeeded(
            CodeBlock.Builder setup,
            ExpressionGeneratorContext context,
            BytecodeExpression expression,
            Class<?> parameterType)
    {
        if (expression instanceof Variable variable && variable.type().equals(classDesc(parameterType))) {
            return variable;
        }
        Variable local = setup.declare(parameterType, context.uniqueName("argument"));
        setup.append(local.set(castIfNeeded(expression, parameterType)));
        return local;
    }

    private static InvocationArgumentConvention preferredConvention(boolean isInputReference, int argumentCount, boolean nullable)
    {
        // A Java method can take at most 255 parameter slots, so only use two-slot conventions when argument count is low
        if (argumentCount <= 64) {
            if (isInputReference) {
                return nullable ? VALUE_BLOCK_POSITION : VALUE_BLOCK_POSITION_NOT_NULL;
            }
            if (nullable) {
                return NULL_FLAG;
            }
        }
        return nullable ? BOXED_NULLABLE : NEVER_NULL;
    }
}
