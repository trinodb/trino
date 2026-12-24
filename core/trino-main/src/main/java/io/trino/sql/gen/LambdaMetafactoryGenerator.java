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
import io.airlift.bytecode.Access;
import io.airlift.bytecode.ParameterizedType;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassKind;
import io.airlift.classfile.MethodDefinition;
import org.objectweb.asm.Handle;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

import java.lang.constant.ClassDesc;
import java.lang.constant.ConstantDescs;
import java.lang.constant.DirectMethodHandleDesc;
import java.lang.constant.DynamicCallSiteDesc;
import java.lang.constant.MethodHandleDesc;
import java.lang.constant.MethodTypeDesc;
import java.lang.invoke.LambdaMetafactory;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.bytecode.ParameterizedType.type;
import static io.airlift.classfile.BytecodeExpressions.invokeDynamic;
import static io.airlift.classfile.DescriptorUtils.classDesc;
import static io.airlift.classfile.DescriptorUtils.methodType;
import static io.trino.sql.gen.LambdaCapture.LAMBDA_CAPTURE_METHOD;
import static io.trino.util.CompilerUtils.getSingleAbstractMethod;
import static java.lang.constant.ConstantDescs.CD_CallSite;
import static java.lang.constant.ConstantDescs.CD_MethodHandle;
import static java.lang.constant.ConstantDescs.CD_MethodType;
import static java.lang.constant.ConstantDescs.CD_void;
import static java.lang.constant.DirectMethodHandleDesc.Kind.INTERFACE_STATIC;
import static java.lang.constant.DirectMethodHandleDesc.Kind.INTERFACE_VIRTUAL;
import static java.lang.constant.DirectMethodHandleDesc.Kind.STATIC;
import static java.lang.constant.DirectMethodHandleDesc.Kind.VIRTUAL;
import static java.util.Objects.requireNonNull;
import static org.objectweb.asm.Type.getMethodType;
import static org.objectweb.asm.Type.getType;

public final class LambdaMetafactoryGenerator
{
    private static final Method METAFACTORY;
    private static final DirectMethodHandleDesc METAFACTORY_HANDLE = ConstantDescs.ofCallsiteBootstrap(
            classDesc(LambdaMetafactory.class),
            "metafactory",
            CD_CallSite,
            CD_MethodType,
            CD_MethodHandle,
            CD_MethodType);

    static {
        try {
            METAFACTORY = LambdaMetafactory.class.getMethod("metafactory", MethodHandles.Lookup.class, String.class, MethodType.class, MethodType.class, MethodHandle.class, MethodType.class);
        }
        catch (NoSuchMethodException e) {
            throw new AssertionError(e);
        }
    }

    private LambdaMetafactoryGenerator() {}

    public static <T> io.airlift.bytecode.expression.BytecodeExpression generateMetafactory(
            Class<T> interfaceType,
            io.airlift.bytecode.MethodDefinition targetMethod,
            List<io.airlift.bytecode.expression.BytecodeExpression> additionalArguments)
    {
        Method interfaceMethod = getSingleAbstractMethod(interfaceType);

        // verify target method has signature of additionalArguments + interfaceMethod
        List<ParameterizedType> expectedTypes = new ArrayList<>();
        if (targetMethod.getAccess().contains(Access.STATIC)) {
            additionalArguments.forEach(argument -> expectedTypes.add(argument.getType()));
        }
        else {
            checkArgument(!additionalArguments.isEmpty() && additionalArguments.getFirst().getType().equals(targetMethod.getDeclaringClass().getType()),
                    "Expected first additional argument to be 'this' for non-static method");
            additionalArguments
                    .subList(1, additionalArguments.size())
                    .forEach(argument -> expectedTypes.add(argument.getType()));
        }
        Arrays.stream(interfaceMethod.getParameterTypes()).forEach(type -> expectedTypes.add(type(type)));
        checkArgument(expectedTypes.equals(targetMethod.getParameterTypes()),
                "Expected target method to have parameter types %s, but has %s",
                expectedTypes,
                targetMethod.getParameterTypes());

        Type interfaceMethodType = toMethodType(interfaceMethod);

        if (!targetMethod.getAccess().contains(Access.STATIC)) {
            List<io.airlift.bytecode.expression.BytecodeExpression> arguments = new ArrayList<>();
            arguments.add(additionalArguments.getFirst().cast(Object.class));
            arguments.addAll(additionalArguments.subList(1, additionalArguments.size()));
            return io.airlift.bytecode.expression.BytecodeExpressions.invokeDynamic(
                    LAMBDA_CAPTURE_METHOD,
                    ImmutableList.of(
                            interfaceMethodType,
                            targetMethod.getName(),
                            getMethodType(targetMethod.getMethodDescriptor()),
                            interfaceMethodType),
                    interfaceMethod.getName(),
                    type(interfaceType),
                    arguments);
        }

        return io.airlift.bytecode.expression.BytecodeExpressions.invokeDynamic(
                METAFACTORY,
                ImmutableList.of(
                        interfaceMethodType,
                        new Handle(
                                Opcodes.H_INVOKESTATIC,
                                targetMethod.getDeclaringClass().getName(),
                                targetMethod.getName(),
                                targetMethod.getMethodDescriptor(),
                                false),
                        interfaceMethodType),
                "build",
                type(interfaceType),
                additionalArguments);
    }

    private static Type toMethodType(Method interfaceMethod)
    {
        return getMethodType(
                getType(interfaceMethod.getReturnType()),
                Arrays.stream(interfaceMethod.getParameterTypes()).map(Type::getType).toArray(Type[]::new));
    }

    public static <T> BytecodeExpression generateMetafactory(
            ClassDesc definingClass,
            Class<T> interfaceType,
            MethodDefinition targetMethod,
            List<BytecodeExpression> additionalArguments)
    {
        Method interfaceMethod = getSingleAbstractMethod(interfaceType);
        return generateMetafactory(definingClass, interfaceType, interfaceMethod, methodType(interfaceMethod), targetMethod, additionalArguments);
    }

    public static <T> BytecodeExpression generateMetafactory(
            ClassDesc definingClass,
            Class<T> interfaceType,
            MethodTypeDesc instantiatedMethodType,
            MethodDefinition targetMethod,
            List<BytecodeExpression> additionalArguments)
    {
        return generateMetafactory(definingClass, interfaceType, getSingleAbstractMethod(interfaceType), instantiatedMethodType, targetMethod, additionalArguments);
    }

    private static <T> BytecodeExpression generateMetafactory(
            ClassDesc definingClass,
            Class<T> interfaceType,
            Method interfaceMethod,
            MethodTypeDesc instantiatedMethodType,
            MethodDefinition targetMethod,
            List<BytecodeExpression> additionalArguments)
    {
        requireNonNull(definingClass, "definingClass is null");
        requireNonNull(instantiatedMethodType, "instantiatedMethodType is null");
        requireNonNull(targetMethod, "targetMethod is null");
        requireNonNull(additionalArguments, "additionalArguments is null");
        checkArgument(instantiatedMethodType.parameterCount() == interfaceMethod.getParameterCount(),
                "Expected instantiated method type to have %s parameters for %s, but has %s",
                interfaceMethod.getParameterCount(),
                interfaceMethod,
                instantiatedMethodType.parameterCount());

        // verify target method has signature of captured arguments (excluding the receiver)
        // followed by the instantiated interface method parameters
        List<ClassDesc> expectedTypes = new ArrayList<>();
        if (targetMethod.isStatic()) {
            additionalArguments.forEach(argument -> expectedTypes.add(argument.type()));
        }
        else {
            checkArgument(targetMethod.declaringType().equals(definingClass),
                    "Expected non-static target method to be declared on %s, but was declared on %s",
                    definingClass.displayName(),
                    targetMethod.declaringType().displayName());
            checkArgument(!additionalArguments.isEmpty() && additionalArguments.getFirst().type().equals(targetMethod.declaringType()),
                    "Expected first additional argument to be 'this' for non-static method");
            additionalArguments
                    .subList(1, additionalArguments.size())
                    .forEach(argument -> expectedTypes.add(argument.type()));
        }
        expectedTypes.addAll(instantiatedMethodType.parameterList());
        checkArgument(expectedTypes.equals(targetMethod.methodType().parameterList()),
                "Expected target method to have parameter types %s, but has %s",
                expectedTypes,
                targetMethod.methodType().parameterList());
        checkArgument(interfaceMethod.getReturnType() == void.class || !targetMethod.returnType().equals(CD_void),
                "Expected target method to return a value for %s, but returns void",
                interfaceMethod);

        MethodTypeDesc interfaceMethodType = methodType(interfaceMethod);
        DirectMethodHandleDesc.Kind handleKind;
        if (targetMethod.declaringKind() == ClassKind.INTERFACE) {
            handleKind = targetMethod.isStatic() ? INTERFACE_STATIC : INTERFACE_VIRTUAL;
        }
        else {
            handleKind = targetMethod.isStatic() ? STATIC : VIRTUAL;
        }
        DirectMethodHandleDesc implMethodHandle = MethodHandleDesc.ofMethod(
                handleKind,
                targetMethod.declaringType(),
                targetMethod.name(),
                targetMethod.methodType());
        MethodTypeDesc invokedType = MethodTypeDesc.of(
                classDesc(interfaceType),
                additionalArguments.stream()
                        .map(BytecodeExpression::type)
                        .collect(toImmutableList()));

        // airlift/classfile rewrites LambdaMetafactory sites on hidden classes automatically
        // when the implementation method is owned by the hidden class being defined, handling
        // both static and instance implementation methods with JIT-inlineable adapters
        DynamicCallSiteDesc callSiteDesc = DynamicCallSiteDesc.of(
                METAFACTORY_HANDLE,
                interfaceMethod.getName(),
                invokedType,
                interfaceMethodType,
                implMethodHandle,
                instantiatedMethodType);

        return invokeDynamic(
                callSiteDesc,
                additionalArguments.toArray(BytecodeExpression[]::new));
    }
}
