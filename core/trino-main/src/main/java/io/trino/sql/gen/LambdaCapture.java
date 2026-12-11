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

import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;

import java.lang.invoke.CallSite;
import java.lang.invoke.ConstantCallSite;
import java.lang.invoke.LambdaConversionException;
import java.lang.invoke.LambdaMetafactory;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;

import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static java.lang.invoke.MethodType.methodType;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;

public final class LambdaCapture
{
    public static final Method LAMBDA_CAPTURE_METHOD;

    static {
        try {
            LAMBDA_CAPTURE_METHOD = LambdaCapture.class.getMethod("lambdaCapture", MethodHandles.Lookup.class, String.class, MethodType.class, MethodType.class, String.class, MethodType.class, MethodType.class);
        }
        catch (NoSuchMethodException e) {
            throw new RuntimeException(e);
        }
    }

    private LambdaCapture() {}

    public static CallSite lambdaCapture(
            MethodHandles.Lookup callerLookup,
            String name,
            MethodType type,
            MethodType samMethodType,
            String implMethodName,
            MethodType implMethodType,
            MethodType instantiatedMethodType)
    {
        try {
            // The implementation method is identified by name and type instead of a constant
            // method handle: a hidden class cannot resolve a constant pool entry that names
            // itself, but the full-privilege caller lookup can always find its own methods.
            Class<?> callerClass = callerLookup.lookupClass();
            MethodHandle implMethod = callerLookup.findVirtual(callerClass, implMethodName, implMethodType);

            if (callerClass.isHidden()) {
                // LambdaMetafactory cannot name a hidden implementation class in the proxy
                // it spins, so generate the proxy ourselves around the method handle
                return generateLambdaProxy(callerLookup, name, type, samMethodType, implMethod);
            }

            // The receiver is captured as Object in the invoked type. The metafactory
            // requires the precise receiver type, so restore it and adapt the resulting
            // factory back to the call site type.
            MethodType factoryType = type.changeParameterType(0, callerClass);
            // delegate to metafactory, we may choose to generate code ourselves in the future.
            CallSite callSite = LambdaMetafactory.metafactory(
                    callerLookup,
                    name,
                    factoryType,
                    samMethodType,
                    implMethod,
                    instantiatedMethodType);
            return new ConstantCallSite(callSite.getTarget().asType(type));
        }
        catch (ReflectiveOperationException | LambdaConversionException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Generates a hidden class implementing the functional interface. Captured values are
     * stored in fields, and the interface method invokes the adapted implementation handle,
     * which is attached as runtime data and loaded as a dynamic constant, so the JIT can
     * inline through it just like a metafactory proxy.
     */
    private static CallSite generateLambdaProxy(
            MethodHandles.Lookup callerLookup,
            String name,
            MethodType type,
            MethodType samMethodType,
            MethodHandle implMethod)
            throws ReflectiveOperationException
    {
        Class<?> lambdaInterface = type.returnType();
        List<Class<?>> captureTypes = type.parameterList();

        // (captures..., interface method arguments...) -> interface method return type
        MethodType adaptedType = methodType(samMethodType.returnType(), captureTypes)
                .appendParameterTypes(samMethodType.parameterList());
        MethodHandle adaptedImplMethod = implMethod.asType(adaptedType);

        ClassDefinition proxy = ClassDefinition.define(makeClassDesc(lambdaInterface.getSimpleName() + "Lambda"))
                .access(PUBLIC, FINAL)
                .addInterface(lambdaInterface);

        List<FieldDefinition> captureFields = new ArrayList<>();
        Parameter[] constructorParameters = new Parameter[captureTypes.size()];
        for (int i = 0; i < captureTypes.size(); i++) {
            captureFields.add(proxy.field("capture_" + i, captureTypes.get(i))
                    .access(PRIVATE, FINAL)
                    .build());
            constructorParameters[i] = arg("capture_" + i, captureTypes.get(i));
        }

        MethodDefinition constructor = proxy.constructor(constructorParameters)
                .access(PUBLIC);
        CodeBlock.Builder constructorBody = constructor.body()
                .invokeSuperConstructor();
        for (int i = 0; i < captureTypes.size(); i++) {
            constructorBody.append(constructor.thisVariable().setField(captureFields.get(i), constructorParameters[i]));
        }
        constructorBody.ret();

        Parameter[] methodParameters = new Parameter[samMethodType.parameterCount()];
        for (int i = 0; i < samMethodType.parameterCount(); i++) {
            methodParameters[i] = arg("argument_" + i, samMethodType.parameterType(i));
        }
        MethodDefinition method = proxy.method(name, samMethodType.returnType(), methodParameters)
                .access(PUBLIC);

        BytecodeExpression[] invocationArguments = new BytecodeExpression[captureFields.size() + methodParameters.length];
        int argIndex = 0;
        for (FieldDefinition captureField : captureFields) {
            invocationArguments[argIndex++] = method.thisVariable().getField(captureField);
        }
        for (Parameter methodParameter : methodParameters) {
            invocationArguments[argIndex++] = methodParameter;
        }

        BytecodeExpression invocation = boundMethodHandle(adaptedImplMethod).invoke(invocationArguments);
        if (samMethodType.returnType() == void.class) {
            method.body().append(invocation).ret();
        }
        else {
            method.body().ret(invocation);
        }

        Class<?> proxyClass = defineHiddenClass(proxy.build(), lambdaInterface);
        MethodHandle constructorHandle = callerLookup.findConstructor(proxyClass, methodType(void.class, captureTypes));
        return new ConstantCallSite(constructorHandle.asType(type));
    }
}
