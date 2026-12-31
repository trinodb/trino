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
import com.google.common.primitives.Primitives;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Variable;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Metadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.type.TypeManager;
import io.trino.sql.gen.CachedInstanceBinder.LambdaCacheFields;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;
import jakarta.annotation.Nullable;

import java.lang.constant.MethodTypeDesc;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import static io.airlift.classfile.BytecodeExpressions.constantFalse;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.spi.StandardErrorCode.COMPILER_ERROR;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.sql.gen.ExpressionCompilerUtils.boxIfNecessary;
import static io.trino.sql.gen.ExpressionCompilerUtils.unboxIfNecessary;
import static io.trino.sql.gen.LambdaExpressionExtractor.extractLambdaExpressions;
import static io.trino.sql.gen.LambdaMetafactoryGenerator.generateMetafactory;
import static io.trino.util.CompilerUtils.accessibleType;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static io.trino.util.CompilerUtils.toJavaIdentifierString;
import static io.trino.util.Failures.checkCondition;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.util.Collections.unmodifiableMap;

public final class LambdaBytecodeGenerator
{
    // A hidden-class LambdaMetafactory adapter passes the target MethodHandle (1 slot) plus receiver `this`
    // (1 slot) alongside the method's parameters, so at most 253 parameters fit within the JVM's 255-slot limit.
    private static final int MAX_LAMBDA_METHOD_PARAMETERS = 253;

    private LambdaBytecodeGenerator() {}

    public static Map<Lambda, MethodDefinition> generateMethodsForLambda(
            ClassDefinition definition,
            CachedInstanceBinder cachedInstances,
            Expression expression,
            FunctionManager functionManager,
            Metadata metadata,
            TypeManager typeManager,
            CharVarcharCoercion charVarcharCoercion,
            @Nullable ClassTemplateCache.Bindings templateBindings)
    {
        return generateMethodsForLambda(
                definition,
                cachedInstances,
                extractLambdaExpressions(expression),
                functionManager,
                metadata,
                typeManager,
                charVarcharCoercion,
                templateBindings);
    }

    public static Map<Lambda, MethodDefinition> generateMethodsForLambda(
            ClassDefinition definition,
            CachedInstanceBinder cachedInstances,
            List<Lambda> lambdas,
            FunctionManager functionManager,
            Metadata metadata,
            TypeManager typeManager,
            CharVarcharCoercion charVarcharCoercion,
            @Nullable ClassTemplateCache.Bindings templateBindings)
    {
        // Compile each lambda node once by identity so equal lambdas with distinct constant
        // objects bind their own constants and remain safe for class template reuse
        Map<Lambda, MethodDefinition> compiled = new IdentityHashMap<>();
        int counter = 0;
        for (Lambda lambda : lambdas) {
            if (compiled.containsKey(lambda)) {
                continue;
            }
            compiled.put(lambda, defineLambdaMethod(
                    definition,
                    cachedInstances,
                    lambda,
                    "lambda_" + counter,
                    unmodifiableMap(compiled),
                    functionManager,
                    metadata,
                    typeManager,
                    charVarcharCoercion,
                    templateBindings));
            counter++;
        }
        return unmodifiableMap(compiled);
    }

    private static MethodDefinition defineLambdaMethod(
            ClassDefinition definition,
            CachedInstanceBinder cachedInstances,
            Lambda lambda,
            String methodName,
            Map<Lambda, MethodDefinition> compiledLambdas,
            FunctionManager functionManager,
            Metadata metadata,
            TypeManager typeManager,
            CharVarcharCoercion charVarcharCoercion,
            @Nullable ClassTemplateCache.Bindings templateBindings)
    {
        List<Parameter> parameters = new ArrayList<>(lambda.arguments().size() + 1);
        parameters.add(arg("session", ConnectorSession.class));
        Map<String, Parameter> parameterMap = new LinkedHashMap<>();
        Map<String, Class<?>> parameterTypes = new LinkedHashMap<>();
        for (int index = 0; index < lambda.arguments().size(); index++) {
            Symbol argument = lambda.arguments().get(index);
            Class<?> type = accessibleType(Primitives.wrap(argument.type().getJavaType()));
            Parameter parameter = arg("lambda_" + index + "_" + toJavaIdentifierString(argument.name()), type);
            parameters.add(parameter);
            parameterMap.put(argument.name(), parameter);
            parameterTypes.put(argument.name(), type);
        }
        checkCondition(parameters.size() <= MAX_LAMBDA_METHOD_PARAMETERS, NOT_SUPPORTED, "Too many arguments for lambda expression");

        Class<?> returnType = accessibleType(Primitives.wrap(lambda.body().type().getJavaType()));
        MethodDefinition method = definition.method(methodName, returnType, parameters.toArray(Parameter[]::new)).access(PRIVATE);
        CodeBlock.Builder body = method.body();
        Variable wasNull = body.declare("wasNull", constantFalse());
        BiFunction<Reference, Variable, BytecodeExpression> referenceCompiler = (reference, referenceWasNull) -> {
            Parameter parameter = parameterMap.get(reference.name());
            if (parameter == null) {
                throw new UnsupportedOperationException("Reference not found in lambda parameters: " + reference.name());
            }
            return unboxIfNecessary(parameter, parameterTypes.get(reference.name()), referenceWasNull);
        };
        ExpressionBytecodeCompiler compiler = new ExpressionBytecodeCompiler(
                definition,
                cachedInstances,
                referenceCompiler,
                functionManager,
                metadata,
                typeManager,
                charVarcharCoercion,
                templateBindings,
                compiledLambdas,
                method.thisVariable(),
                parameters.getFirst());
        BytecodeExpression valueExpression = compiler.compile(lambda.body(), body, wasNull);
        Variable value = valueExpression instanceof Variable variable ? variable : body.declare("lambdaResult", valueExpression);
        body.ret(boxIfNecessary(value, returnType, wasNull));
        return method;
    }

    static BytecodeExpression generateLambda(
            ExpressionGeneratorContext context,
            List<Expression> captures,
            MethodDefinition targetMethod,
            Class<?> lambdaInterface)
    {
        if (!lambdaInterface.isAnnotationPresent(FunctionalInterface.class)) {
            throw new VerifyException("lambda should be generated as class annotated with FunctionalInterface");
        }
        CodeBlock.Builder setup = context.block();
        List<BytecodeExpression> capturedValues = new ArrayList<>(captures.size() + 2);
        capturedValues.add(context.thisVariable());
        capturedValues.add(context.session());
        for (Expression capture : captures) {
            Class<?> captureType = accessibleType(Primitives.wrap(capture.type().getJavaType()));
            Variable value = setup.declare(context.uniqueName("capture"), boxIfNecessary(context.generate(capture), captureType, context.wasNull()));
            setup.append(context.wasNull().set(constantFalse()));
            capturedValues.add(value);
        }

        // Skip leading session parameter (1) and bound capture parameters so the instantiated type matches the SAM signature
        MethodTypeDesc instantiatedMethodType = MethodTypeDesc.of(
                targetMethod.returnType(),
                targetMethod.methodType().parameterList().subList(captures.size() + 1, targetMethod.methodType().parameterCount()));
        BytecodeExpression lambda = generateMetafactory(
                context.classDefinition().type(),
                lambdaInterface,
                instantiatedMethodType,
                targetMethod,
                capturedValues);
        if (captures.isEmpty()) {
            // Capture-free lambdas depend only on the receiver and session, so cache one per
            // instance rather than allocating per row. Unsynchronized field access is safe
            // because generated projection/filter instances carry per-evaluation state and
            // belong to a single driver thread.
            LambdaCacheFields cache = context.captureFreeLambdaFields(targetMethod.name(), lambdaInterface);
            setup.append(IfStatement.builder()
                    .condition(context.thisVariable().getField(cache.instanceField()).isNull()
                            .or(context.thisVariable().getField(cache.sessionField()).notEqual(context.session())))
                    .then(block(
                            context.thisVariable().setField(cache.instanceField(), lambda),
                            context.thisVariable().setField(cache.sessionField(), context.session())))
                    .build());
            return context.thisVariable().getField(cache.instanceField());
        }
        return lambda;
    }

    public static Class<? extends Supplier<Object>> compileLambdaProvider(
            Lambda lambda,
            FunctionManager functionManager,
            Metadata metadata,
            TypeManager typeManager,
            CharVarcharCoercion charVarcharCoercion,
            Class<?> lambdaInterface)
    {
        checkCondition(
                lambdaInterface.isAnnotationPresent(FunctionalInterface.class),
                COMPILER_ERROR,
                "Lambda function interface is required to be annotated with FunctionalInterface");
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("LambdaProvider"))
                .access(PUBLIC, FINAL)
                .addInterface(Supplier.class);
        FieldDefinition lambdaField = definition.field("lambda", lambdaInterface).access(PRIVATE, FINAL).build();
        CachedInstanceBinder cachedInstances = new CachedInstanceBinder(definition);
        Map<Lambda, MethodDefinition> compiled = generateMethodsForLambda(
                definition,
                cachedInstances,
                lambda,
                functionManager,
                metadata,
                typeManager,
                charVarcharCoercion,
                null);

        MethodDefinition get = definition.method("get", Object.class).access(PUBLIC);
        get.body().ret(get.thisVariable().getField(lambdaField));

        // Do not route through generateLambda: a single LambdaProvider instance is shared across
        // driver threads that construct accumulators from it, whereas generateLambda's capture-free
        // cache uses unsynchronized field writes that are only safe for single-threaded instances.
        Parameter session = arg("session", ConnectorSession.class);
        MethodDefinition constructor = definition.constructor(session).access(PUBLIC);
        constructor.body().invokeSuperConstructor();
        cachedInstances.generateInitializations(constructor.thisVariable(), constructor.body());
        MethodDefinition targetMethod = compiled.get(lambda);
        // Skip the leading ConnectorSession parameter; LambdaProvider binds no additional captures
        MethodTypeDesc instantiatedMethodType = MethodTypeDesc.of(
                targetMethod.returnType(),
                targetMethod.methodType().parameterList().subList(1, targetMethod.methodType().parameterCount()));
        BytecodeExpression lambdaInstance = generateMetafactory(
                definition.type(),
                lambdaInterface,
                instantiatedMethodType,
                targetMethod,
                ImmutableList.of(constructor.thisVariable(), session));
        constructor.body().append(constructor.thisVariable().setField(lambdaField, lambdaInstance));
        constructor.body().ret();

        //noinspection unchecked
        return (Class<? extends Supplier<Object>>) (Class<?>) defineHiddenClass(definition.build(), Supplier.class);
    }
}
