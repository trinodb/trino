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

import com.google.common.base.VerifyException;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.primitives.Primitives;
import io.airlift.bytecode.Access;
import io.airlift.bytecode.BytecodeBlock;
import io.airlift.bytecode.BytecodeNode;
import io.airlift.bytecode.ClassDefinition;
import io.airlift.bytecode.FieldDefinition;
import io.airlift.bytecode.MethodDefinition;
import io.airlift.bytecode.Parameter;
import io.airlift.bytecode.ParameterizedType;
import io.airlift.bytecode.Scope;
import io.airlift.bytecode.Variable;
import io.airlift.bytecode.control.IfStatement;
import io.airlift.bytecode.expression.BytecodeExpression;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Metadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.type.TypeManager;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;
import org.objectweb.asm.Type;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.bytecode.Access.FINAL;
import static io.airlift.bytecode.Access.PRIVATE;
import static io.airlift.bytecode.Access.PUBLIC;
import static io.airlift.bytecode.Access.a;
import static io.airlift.bytecode.Parameter.arg;
import static io.airlift.bytecode.ParameterizedType.type;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantFalse;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantNull;
import static io.airlift.bytecode.expression.BytecodeExpressions.invokeDynamic;
import static io.airlift.bytecode.expression.BytecodeExpressions.newInstance;
import static io.airlift.bytecode.expression.BytecodeExpressions.notEqual;
import static io.trino.spi.StandardErrorCode.COMPILER_ERROR;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.sql.gen.BytecodeUtils.boxPrimitiveIfNecessary;
import static io.trino.sql.gen.BytecodeUtils.unboxPrimitiveIfNecessary;
import static io.trino.sql.gen.LambdaCapture.LAMBDA_CAPTURE_METHOD;
import static io.trino.sql.gen.LambdaExpressionExtractor.extractLambdaExpressions;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.makeClassName;
import static io.trino.util.Failures.checkCondition;
import static java.util.Objects.requireNonNull;
import static org.objectweb.asm.Type.getMethodType;
import static org.objectweb.asm.Type.getType;

public final class LambdaBytecodeGenerator
{
    private LambdaBytecodeGenerator() {}

    public static Map<Lambda, CompiledLambda> generateMethodsForLambda(
            ClassDefinition containerClassDefinition,
            CallSiteBinder callSiteBinder,
            CachedInstanceBinder cachedInstanceBinder,
            Expression expression,
            FunctionManager functionManager,
            Metadata metadata,
            TypeManager typeManager,
            CharVarcharCoercion charVarcharCoercion)
    {
        Set<Lambda> lambdaExpressions = ImmutableSet.copyOf(extractLambdaExpressions(expression));
        ImmutableMap.Builder<Lambda, CompiledLambda> compiledLambdaMap = ImmutableMap.builder();

        int counter = 0;
        for (Lambda lambdaExpression : lambdaExpressions) {
            CompiledLambda compiledLambda = preGenerateLambdaExpression(
                    lambdaExpression,
                    "lambda_" + counter,
                    containerClassDefinition,
                    compiledLambdaMap.buildOrThrow(),
                    callSiteBinder,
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

    /**
     * @return a MethodHandle field that represents the lambda expression
     */
    public static CompiledLambda preGenerateLambdaExpression(
            Lambda lambdaExpression,
            String methodName,
            ClassDefinition classDefinition,
            Map<Lambda, CompiledLambda> compiledLambdaMap,
            CallSiteBinder callSiteBinder,
            CachedInstanceBinder cachedInstanceBinder,
            FunctionManager functionManager,
            Metadata metadata,
            TypeManager typeManager,
            CharVarcharCoercion charVarcharCoercion)
    {
        ImmutableList.Builder<Parameter> parameters = ImmutableList.builder();
        ImmutableMap.Builder<String, ParameterAndType> parameterMapBuilder = ImmutableMap.builder();

        parameters.add(arg("session", ConnectorSession.class));
        for (int i = 0; i < lambdaExpression.arguments().size(); i++) {
            Symbol argument = lambdaExpression.arguments().get(i);
            Class<?> type = callSiteBinder.getAccessibleType(Primitives.wrap(argument.type().getJavaType()));
            String argumentName = argument.name();
            Parameter arg = arg("lambda_" + i + "_" + BytecodeUtils.sanitizeName(argumentName), type);
            parameters.add(arg);
            parameterMapBuilder.put(argumentName, new ParameterAndType(arg, type));
        }

        BiFunction<Reference, Scope, BytecodeNode> lambdaReferenceCompiler =
                lambdaParameterReferenceCompiler(parameterMapBuilder.buildOrThrow());

        ExpressionBytecodeCompiler innerExpressionCompiler = new ExpressionBytecodeCompiler(
                classDefinition,
                callSiteBinder,
                cachedInstanceBinder,
                lambdaReferenceCompiler,
                functionManager,
                metadata,
                typeManager,
                charVarcharCoercion,
                compiledLambdaMap,
                parameters.build());

        return defineLambdaMethod(
                innerExpressionCompiler,
                classDefinition,
                methodName,
                parameters.build(),
                callSiteBinder,
                lambdaExpression);
    }

    private static CompiledLambda defineLambdaMethod(
            ExpressionBytecodeCompiler innerExpressionCompiler,
            ClassDefinition classDefinition,
            String methodName,
            List<Parameter> inputParameters,
            CallSiteBinder callSiteBinder,
            Lambda lambda)
    {
        checkCondition(inputParameters.size() <= 254, NOT_SUPPORTED, "Too many arguments for lambda expression");
        Class<?> returnType = callSiteBinder.getAccessibleType(Primitives.wrap(lambda.body().type().getJavaType()));
        MethodDefinition method = classDefinition.declareMethod(a(PUBLIC), methodName, type(returnType), inputParameters);

        Scope scope = method.getScope();
        Variable wasNull = scope.declareVariable(boolean.class, "wasNull");
        BytecodeNode compiledBody = innerExpressionCompiler.compile(lambda.body(), scope);
        method.getBody()
                .putVariable(wasNull, false)
                .append(compiledBody)
                .append(boxPrimitiveIfNecessary(scope, returnType))
                .ret(returnType);

        return new CompiledLambda(
                method.getName(),
                getMethodType(method.getMethodDescriptor()),
                method.getReturnType(),
                method.getParameterTypes());
    }

    public static BytecodeNode generateLambda(
            BytecodeGeneratorContext context,
            List<Expression> captureExpressions,
            CompiledLambda compiledLambda,
            Class<?> lambdaInterface)
    {
        if (!lambdaInterface.isAnnotationPresent(FunctionalInterface.class)) {
            // lambdaInterface is checked to be annotated with FunctionalInterface when generating ScalarFunctionImplementation
            throw new VerifyException("lambda should be generated as class annotated with FunctionalInterface");
        }

        BytecodeBlock block = new BytecodeBlock().setDescription("Partial apply");
        Scope scope = context.getScope();

        Variable wasNull = scope.getVariable("wasNull");

        // generate values to be captured
        ImmutableList.Builder<BytecodeExpression> captureVariableBuilder = ImmutableList.builderWithExpectedSize(captureExpressions.size());
        List<Variable> captureTempVariables = new ArrayList<>(captureExpressions.size());
        for (Expression captureExpression : captureExpressions) {
            Class<?> valueType = context.getCallSiteBinder().getAccessibleType(Primitives.wrap(captureExpression.type().getJavaType()));
            Variable valueVariable = scope.getOrCreateTempVariable(valueType);
            captureTempVariables.add(valueVariable);
            block.append(context.generate(captureExpression));
            block.append(boxPrimitiveIfNecessary(scope, valueType));
            block.putVariable(valueVariable);
            block.append(wasNull.set(constantFalse()));
            captureVariableBuilder.add(valueVariable);
        }

        // `this` is captured as Object: a hidden class cannot mention its own name in the
        // invokedynamic descriptor, so the bootstrap re-casts the receiver via MethodHandle.asType
        List<BytecodeExpression> captureVariables = ImmutableList.<BytecodeExpression>builder()
                .add(scope.getThis().cast(Object.class), scope.getVariable("session"))
                .addAll(captureVariableBuilder.build())
                .build();

        Type instantiatedMethodAsmType = getMethodType(
                compiledLambda.getReturnType().getAsmType(),
                compiledLambda.getParameterTypes().stream()
                        .skip(captureExpressions.size() + 1) // skip capture variables and ConnectorSession
                        .map(ParameterizedType::getAsmType)
                        .toArray(Type[]::new));

        BytecodeExpression createLambda = invokeDynamic(
                LAMBDA_CAPTURE_METHOD,
                ImmutableList.of(
                        getType(getSingleApplyMethod(lambdaInterface)),
                        compiledLambda.getMethodName(),
                        compiledLambda.getMethodAsmType(),
                        instantiatedMethodAsmType),
                "apply",
                type(lambdaInterface),
                captureVariables);

        if (captureExpressions.isEmpty()) {
            block.append(cachedLambda(context, compiledLambda, lambdaInterface, createLambda));
        }
        else {
            block.append(createLambda);
        }
        captureTempVariables.forEach(scope::releaseTempVariableForReuse);
        return block;
    }

    /**
     * A lambda that captures nothing beyond the receiver and the session is the same instance
     * for every evaluation of the class that builds it, but the call site allocates one on
     * each execution, since it links to a constructor rather than to a singleton. Hold it in
     * a field instead, so a projection over a page builds one lambda rather than one per
     * position.
     *
     * <p>The field is read and written without synchronization. The classes this runs in
     * already carry per-evaluation state, so an instance belongs to the single driver thread
     * that evaluates it.
     */
    private static BytecodeNode cachedLambda(
            BytecodeGeneratorContext context,
            CompiledLambda compiledLambda,
            Class<?> lambdaInterface,
            BytecodeExpression createLambda)
    {
        Scope scope = context.getScope();
        ClassDefinition classDefinition = context.getClassDefinition();
        // the lambda method name is unique within the class, and two call sites of one lambda
        // want the same instance, so they share the fields
        FieldDefinition instanceField = declareOnce(classDefinition, compiledLambda.getMethodName() + "_instance", type(lambdaInterface));
        FieldDefinition sessionField = declareOnce(classDefinition, compiledLambda.getMethodName() + "_session", type(ConnectorSession.class));

        Variable thisVariable = scope.getThis();
        Variable session = scope.getVariable("session");
        return new BytecodeBlock()
                .append(new IfStatement()
                        .condition(notEqual(thisVariable.getField(sessionField), session))
                        .ifTrue(new BytecodeBlock()
                                .append(thisVariable.setField(instanceField, createLambda))
                                .append(thisVariable.setField(sessionField, session))))
                .append(thisVariable.getField(instanceField));
    }

    private static FieldDefinition declareOnce(ClassDefinition classDefinition, String name, ParameterizedType type)
    {
        for (FieldDefinition field : classDefinition.getFields()) {
            if (field.getName().equals(name)) {
                return field;
            }
        }
        return classDefinition.declareField(a(PRIVATE), name, type);
    }

    public static Class<? extends Supplier<Object>> compileLambdaProvider(Lambda lambdaExpression, FunctionManager functionManager, Metadata metadata, TypeManager typeManager, CharVarcharCoercion charVarcharCoercion, Class<?> lambdaInterface)
    {
        ClassDefinition lambdaProviderClassDefinition = new ClassDefinition(
                a(PUBLIC, Access.FINAL),
                makeClassName("LambdaProvider"),
                type(Object.class),
                type(Supplier.class, Object.class));

        FieldDefinition lambdaField = lambdaProviderClassDefinition.declareField(a(PRIVATE, Access.FINAL), "lambda", type(lambdaInterface));

        CallSiteBinder callSiteBinder = new CallSiteBinder();
        CachedInstanceBinder cachedInstanceBinder = new CachedInstanceBinder(lambdaProviderClassDefinition, callSiteBinder);

        Map<Lambda, CompiledLambda> compiledLambdaMap = generateMethodsForLambda(
                lambdaProviderClassDefinition,
                callSiteBinder,
                cachedInstanceBinder,
                lambdaExpression,
                functionManager,
                metadata,
                typeManager,
                charVarcharCoercion);

        CompiledLambda compiledLambda = compiledLambdaMap.get(lambdaExpression);
        Type instantiatedMethodAsmType = getMethodType(
                compiledLambda.getReturnType().getAsmType(),
                compiledLambda.getParameterTypes().stream()
                        .skip(1) // skip ConnectorSession; the provider never captures anything else
                        .map(ParameterizedType::getAsmType)
                        .toArray(Type[]::new));

        if (cachedInstanceBinder.hasCachedInstances()) {
            // The provider is shared across every driver thread that owns an accumulator built from it.
            // When the lambda body holds per-instance cached state, each get() call constructs a fresh
            // instance with its own cached fields so drivers never share mutable state.
            FieldDefinition sessionField = lambdaProviderClassDefinition.declareField(a(PRIVATE, FINAL), "session", type(ConnectorSession.class));

            Parameter sessionParameter = arg("session", ConnectorSession.class);
            MethodDefinition publicConstructor = lambdaProviderClassDefinition.declareConstructor(a(PUBLIC), sessionParameter);
            publicConstructor.getBody()
                    .comment("super();")
                    .append(publicConstructor.getThis())
                    .invokeConstructor(Object.class)
                    .append(publicConstructor.getThis().setField(sessionField, sessionParameter))
                    .append(publicConstructor.getThis().setField(lambdaField, constantNull(lambdaInterface)))
                    .ret();

            Parameter instanceSessionParameter = arg("session", ConnectorSession.class);
            Parameter markerParameter = arg("marker", Void.class);
            MethodDefinition instanceConstructor = lambdaProviderClassDefinition.declareConstructor(a(PRIVATE), instanceSessionParameter, markerParameter);
            Variable instanceThis = instanceConstructor.getThis();
            BytecodeBlock instanceConstructorBody = instanceConstructor.getBody();
            instanceConstructorBody.comment("super();")
                    .append(instanceThis)
                    .invokeConstructor(Object.class)
                    .append(instanceThis.setField(sessionField, instanceSessionParameter));
            cachedInstanceBinder.generateInitializations(instanceThis, instanceConstructorBody);
            BytecodeExpression createLambda = invokeDynamic(
                    LAMBDA_CAPTURE_METHOD,
                    ImmutableList.of(
                            getType(getSingleApplyMethod(lambdaInterface)),
                            compiledLambda.getMethodName(),
                            compiledLambda.getMethodAsmType(),
                            instantiatedMethodAsmType),
                    "apply",
                    type(lambdaInterface),
                    ImmutableList.of(instanceThis.cast(Object.class), instanceSessionParameter));
            instanceConstructorBody.append(instanceThis.setField(lambdaField, createLambda));
            instanceConstructorBody.ret();

            MethodDefinition method = lambdaProviderClassDefinition.declareMethod(
                    a(PUBLIC),
                    "get",
                    type(Object.class),
                    ImmutableList.of());
            method.getBody()
                    .append(newInstance(
                            lambdaProviderClassDefinition.getType(),
                            method.getThis().getField(sessionField),
                            constantNull(Void.class))
                            .getField(lambdaField))
                    .retObject();
        }
        else {
            MethodDefinition method = lambdaProviderClassDefinition.declareMethod(
                    a(PUBLIC),
                    "get",
                    type(Object.class),
                    ImmutableList.of());
            method.getBody()
                    .append(method.getThis().getField(lambdaField))
                    .retObject();

            // constructor
            Parameter sessionParameter = arg("session", ConnectorSession.class);

            MethodDefinition constructorDefinition = lambdaProviderClassDefinition.declareConstructor(a(PUBLIC), sessionParameter);
            BytecodeBlock constructorBody = constructorDefinition.getBody();
            Variable constructorThisVariable = constructorDefinition.getThis();

            constructorBody.comment("super();")
                    .append(constructorThisVariable)
                    .invokeConstructor(Object.class);

            // Built once here into a final field, rather than through generateLambda's own
            // captureless-lambda field cache: the provider's session never changes after
            // construction, but the instance is shared across every driver thread that owns an
            // accumulator built from it, and that cache's unsynchronized field reads/writes are
            // only safe for the single-threaded instances the rest of this class produces.
            BytecodeExpression createLambda = invokeDynamic(
                    LAMBDA_CAPTURE_METHOD,
                    ImmutableList.of(
                            getType(getSingleApplyMethod(lambdaInterface)),
                            compiledLambda.getMethodName(),
                            compiledLambda.getMethodAsmType(),
                            instantiatedMethodAsmType),
                    "apply",
                    type(lambdaInterface),
                    ImmutableList.of(constructorThisVariable.cast(Object.class), sessionParameter));
            constructorBody.append(constructorThisVariable.setField(lambdaField, createLambda));

            constructorBody.ret();
        }

        //noinspection unchecked
        return (Class<? extends Supplier<Object>>) defineHiddenClass(lambdaProviderClassDefinition, Supplier.class, callSiteBinder.getClassData());
    }

    private static Method getSingleApplyMethod(Class<?> lambdaFunctionInterface)
    {
        checkCondition(lambdaFunctionInterface.isAnnotationPresent(FunctionalInterface.class), COMPILER_ERROR, "Lambda function interface is required to be annotated with FunctionalInterface");

        List<Method> applyMethods = Arrays.stream(lambdaFunctionInterface.getMethods())
                .filter(method -> method.getName().equals("apply"))
                .collect(toImmutableList());

        checkCondition(applyMethods.size() == 1, COMPILER_ERROR, "Expect to have exactly 1 method with name 'apply' in interface %s", lambdaFunctionInterface.getName());
        return applyMethods.get(0);
    }

    static BiFunction<Reference, Scope, BytecodeNode> lambdaParameterReferenceCompiler(Map<String, ParameterAndType> parameterMap)
    {
        return (reference, scope) -> {
            ParameterAndType parameterAndType = parameterMap.get(reference.name());
            if (parameterAndType == null) {
                throw new UnsupportedOperationException("Reference not found in lambda parameters: " + reference.name());
            }
            Parameter parameter = parameterAndType.getParameter();
            Class<?> type = parameterAndType.getType();
            return new BytecodeBlock()
                    .append(parameter)
                    .append(unboxPrimitiveIfNecessary(scope, type));
        };
    }

    public static class CompiledLambda
    {
        // lambda method information
        private final String methodName;
        private final Type methodAsmType;
        private final ParameterizedType returnType;
        private final List<ParameterizedType> parameterTypes;

        public CompiledLambda(
                String methodName,
                Type methodAsmType,
                ParameterizedType returnType,
                List<ParameterizedType> parameterTypes)
        {
            this.methodName = requireNonNull(methodName, "methodName is null");
            this.methodAsmType = requireNonNull(methodAsmType, "methodAsmType is null");
            this.returnType = requireNonNull(returnType, "returnType is null");
            this.parameterTypes = ImmutableList.copyOf(requireNonNull(parameterTypes, "parameterTypes is null"));
        }

        public String getMethodName()
        {
            return methodName;
        }

        public Type getMethodAsmType()
        {
            return methodAsmType;
        }

        public ParameterizedType getReturnType()
        {
            return returnType;
        }

        public List<ParameterizedType> getParameterTypes()
        {
            return parameterTypes;
        }
    }
}
