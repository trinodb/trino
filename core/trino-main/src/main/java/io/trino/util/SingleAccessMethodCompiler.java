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
package io.trino.util;

import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.TryCatch;

import java.lang.invoke.MethodHandle;
import java.lang.reflect.Method;
import java.lang.reflect.UndeclaredThrowableException;
import java.util.ArrayList;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.newInstance;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.getSingleAbstractMethod;
import static io.trino.util.CompilerUtils.isPublicAccessible;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static io.trino.util.CompilerUtils.returnExpression;
import static java.lang.invoke.MethodType.methodType;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.lang.reflect.AccessFlag.SYNTHETIC;
import static java.util.Objects.requireNonNull;

public final class SingleAccessMethodCompiler
{
    private SingleAccessMethodCompiler() {}

    // Note: this currently only handles interfaces, and has no mechanism to declare generic types.
    public static <T> T compileSingleAccessMethod(String suggestedClassName, Class<T> interfaceType, MethodHandle methodHandle)
    {
        requireNonNull(suggestedClassName, "suggestedClassName is null");
        requireNonNull(interfaceType, "interfaceType is null");
        requireNonNull(methodHandle, "methodHandle is null");
        checkArgument(interfaceType.isInterface(), "%s is not an interface", interfaceType.getName());
        checkArgument(isPublicAccessible(interfaceType), "%s is not public or not exported", interfaceType.getName());

        ClassDefinition classDefinition = ClassDefinition.define(makeClassDesc(suggestedClassName))
                .access(PUBLIC, FINAL, SYNTHETIC)
                .addInterface(interfaceType);

        classDefinition.defaultConstructor().access(PUBLIC);

        Method method = getSingleAbstractMethod(interfaceType);
        Class<?>[] parameterTypes = method.getParameterTypes();
        MethodHandle adaptedMethodHandle = methodHandle.asType(methodType(method.getReturnType(), parameterTypes));

        Parameter[] parameters = new Parameter[parameterTypes.length];
        for (int i = 0; i < parameterTypes.length; i++) {
            parameters[i] = arg("arg" + i, parameterTypes[i]);
        }

        MethodDefinition methodDefinition = classDefinition.method(
                        method.getName(),
                        method.getReturnType(),
                        parameters)
                .access(PUBLIC);

        List<Class<? extends Throwable>> declaredCheckedExceptions = new ArrayList<>();
        boolean declaresThrowable = false;
        for (Class<?> exceptionType : method.getExceptionTypes()) {
            Class<? extends Throwable> throwableType = exceptionType.asSubclass(Throwable.class);
            methodDefinition.addException(throwableType);
            if (throwableType == Throwable.class) {
                declaresThrowable = true;
            }
            else if (!RuntimeException.class.isAssignableFrom(throwableType) && !Error.class.isAssignableFrom(throwableType)) {
                declaredCheckedExceptions.add(throwableType);
            }
        }

        BytecodeExpression invocation = boundMethodHandle(adaptedMethodHandle).invoke(parameters);
        if (declaresThrowable) {
            returnExpression(methodDefinition.body(), invocation);
        }
        else {
            CodeBlock.Builder tryBody = blockBuilder();
            returnExpression(tryBody, invocation);

            // Reproduce MethodHandleProxies rethrow-or-wrap semantics: rethrow unchecked and declared exceptions, wrap all others
            TryCatch.Builder tryCatch = TryCatch.builder()
                    .tryBlock(tryBody.build())
                    .catching(RuntimeException.class, "e", (catchBody, e) -> catchBody.throwObject(e))
                    .catching(Error.class, "e", (catchBody, e) -> catchBody.throwObject(e));
            for (Class<? extends Throwable> declaredException : declaredCheckedExceptions.stream().distinct().toList()) {
                tryCatch.catching(declaredException, "e", (catchBody, e) -> catchBody.throwObject(e));
            }
            tryCatch.catching(Throwable.class, "e", (catchBody, e) ->
                    catchBody.throwObject(newInstance(UndeclaredThrowableException.class, e)));
            methodDefinition.body().append(tryCatch.build());
        }

        Class<? extends T> newClass = defineHiddenClass(classDefinition.build(), interfaceType, interfaceType);
        try {
            return newClass
                    .getDeclaredConstructor()
                    .newInstance();
        }
        catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }
}
