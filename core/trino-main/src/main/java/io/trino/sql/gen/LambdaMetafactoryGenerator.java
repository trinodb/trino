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
import io.airlift.bytecode.MethodDefinition;
import io.airlift.bytecode.ParameterizedType;
import io.airlift.bytecode.expression.BytecodeExpression;
import io.airlift.classfile.BytecodeExpressions;
import io.airlift.classfile.ClassKind;
import org.objectweb.asm.Handle;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

import java.lang.constant.ClassDesc;
import java.lang.constant.DirectMethodHandleDesc;
import java.lang.constant.DynamicCallSiteDesc;
import java.lang.constant.MethodHandleDesc;
import java.lang.constant.MethodTypeDesc;
import java.lang.invoke.LambdaMetafactory;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.bytecode.ParameterizedType.type;
import static io.airlift.bytecode.expression.BytecodeExpressions.invokeDynamic;
import static io.airlift.classfile.DescriptorUtils.classDesc;
import static io.airlift.classfile.DescriptorUtils.methodType;
import static io.trino.sql.gen.LambdaCapture.LAMBDA_CAPTURE_METHOD;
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
    private static final DirectMethodHandleDesc METAFACTORY_HANDLE;

    static {
        try {
            METAFACTORY = LambdaMetafactory.class.getMethod("metafactory", MethodHandles.Lookup.class, String.class, MethodType.class, MethodType.class, MethodHandle.class, MethodType.class);
        }
        catch (NoSuchMethodException e) {
            throw new AssertionError(e);
        }
        METAFACTORY_HANDLE = MethodHandleDesc.ofMethod(
                STATIC,
                classDesc(LambdaMetafactory.class),
                "metafactory",
                methodType(METAFACTORY));
    }

    private LambdaMetafactoryGenerator() {}

    public static <T> BytecodeExpression generateMetafactory(Class<T> interfaceType, MethodDefinition targetMethod, List<BytecodeExpression> additionalArguments)
    {
        Method interfaceMethod = getSingleAbstractMethod(interfaceType);

        // verify target method has signature of additionalArguments + interfaceMethod
        List<ParameterizedType> expectedTypes = new ArrayList<>();
        if (targetMethod.getAccess().contains(Access.STATIC)) {
            additionalArguments.forEach(argument -> expectedTypes.add(argument.getType()));
        }
        else {
            checkArgument(!additionalArguments.isEmpty() && additionalArguments.get(0).getType().equals(targetMethod.getDeclaringClass().getType()),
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
            // LambdaMetafactory cannot reference an instance method of a hidden class from
            // the proxy it spins, so instance targets link through LambdaCapture, which
            // generates the proxy itself. The receiver is passed as Object because the
            // invoked type cannot name the hidden class either.
            List<BytecodeExpression> arguments = new ArrayList<>();
            arguments.add(additionalArguments.get(0).cast(Object.class));
            arguments.addAll(additionalArguments.subList(1, additionalArguments.size()));
            return invokeDynamic(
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

        // the metafactory supports static implementation methods of hidden classes directly:
        // it passes the implementation to the proxy as class data instead of naming the class
        return invokeDynamic(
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

    public static <T> io.airlift.classfile.BytecodeExpression generateMetafactory(
            ClassDesc definingClass,
            Class<T> interfaceType,
            io.airlift.classfile.MethodDefinition targetMethod,
            List<io.airlift.classfile.BytecodeExpression> additionalArguments)
    {
        requireNonNull(definingClass, "definingClass is null");
        Method interfaceMethod = getSingleAbstractMethod(interfaceType);

        // verify target method has signature of captured arguments (excluding the receiver)
        // followed by the interface method parameters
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
        Arrays.stream(interfaceMethod.getParameterTypes()).forEach(type -> expectedTypes.add(classDesc(type)));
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
                        .map(io.airlift.classfile.BytecodeExpression::type)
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
                interfaceMethodType);

        return BytecodeExpressions.invokeDynamic(
                callSiteDesc,
                additionalArguments.toArray(io.airlift.classfile.BytecodeExpression[]::new));
    }

    private static Type toMethodType(Method interfaceMethod)
    {
        return getMethodType(
                getType(interfaceMethod.getReturnType()),
                Arrays.stream(interfaceMethod.getParameterTypes()).map(Type::getType).toArray(Type[]::new));
    }

    private static <T> Method getSingleAbstractMethod(Class<T> interfaceType)
    {
        List<Method> interfaceMethods = Arrays.stream(interfaceType.getMethods())
                .filter(m -> Modifier.isAbstract(m.getModifiers()))
                .filter(m -> Modifier.isPublic(m.getModifiers()))
                .filter(LambdaMetafactoryGenerator::notJavaObjectMethod)
                .collect(toImmutableList());
        if (interfaceMethods.size() != 1) {
            throw new IllegalArgumentException(interfaceType.getSimpleName() + "  does not have a single abstract method");
        }
        return interfaceMethods.get(0);
    }

    private static boolean notJavaObjectMethod(Method method)
    {
        return !methodMatches(method, "toString", String.class) &&
                !methodMatches(method, "hashCode", int.class) &&
                !methodMatches(method, "equals", boolean.class, Object.class);
    }

    private static boolean methodMatches(Method method, String name, Class<?> returnType, Class<?>... parameterTypes)
    {
        return method.getParameterCount() == parameterTypes.length &&
                method.getReturnType() == returnType &&
                name.equals(method.getName()) &&
                Arrays.equals(method.getParameterTypes(), parameterTypes);
    }
}
