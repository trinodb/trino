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
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Variable;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.util.Reflection;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodType;
import java.lang.reflect.Array;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.newArray;
import static io.airlift.classfile.BytecodeExpressions.newInstance;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static io.trino.util.CompilerUtils.returnExpression;
import static io.trino.util.Failures.checkCondition;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.lang.reflect.AccessFlag.STATIC;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;

public final class VarArgsToArrayAdapterGenerator
{
    private VarArgsToArrayAdapterGenerator() {}

    public static class MethodHandleAndConstructor
    {
        private final MethodHandle methodHandle;
        private final MethodHandle constructor;

        private MethodHandleAndConstructor(MethodHandle methodHandle, MethodHandle constructor)
        {
            this.methodHandle = requireNonNull(methodHandle, "methodHandle is null");
            this.constructor = requireNonNull(constructor, "constructor is null");
        }

        public MethodHandle getMethodHandle()
        {
            return methodHandle;
        }

        public MethodHandle getConstructor()
        {
            return constructor;
        }
    }

    @UsedByGeneratedCode
    public static final class VarArgsToArrayAdapterState
    {
        /**
         * User state created by provided user state factory
         */
        public final Object userState;

        /**
         * Array of argument, such as long[], Block[]
         */
        public final Object args;

        public VarArgsToArrayAdapterState(Object userState, Object args)
        {
            this.userState = userState;
            this.args = requireNonNull(args, "args is null");
        }
    }

    public static MethodHandleAndConstructor generateVarArgsToArrayAdapter(
            Class<?> returnType,
            Class<?> javaType,
            int argsLength,
            MethodHandle function,
            MethodHandle userStateFactory)
    {
        requireNonNull(returnType, "returnType is null");
        requireNonNull(javaType, "javaType is null");
        requireNonNull(function, "function is null");
        requireNonNull(userStateFactory, "userStateFactory is null");

        checkArgument(argsLength >= 0, "argsLength must be non-negative");
        checkCondition(argsLength <= 253, NOT_SUPPORTED, "Too many arguments for vararg function");

        MethodType methodType = function.type();
        Class<?> javaArrayType = toArrayClass(javaType);
        checkArgument(methodType.returnType() == returnType, "returnType does not match");
        checkArgument(methodType.parameterList().equals(ImmutableList.of(Object.class, javaArrayType)), "parameter types do not match");
        checkArgument(userStateFactory.type().equals(MethodType.methodType(Object.class)), "userStateFactory type does not match");

        ClassDefinition classDefinition = ClassDefinition.define(makeClassDesc("VarArgsToArrayAdapter"))
                .access(PUBLIC, FINAL);
        classDefinition.defaultConstructor().access(PRIVATE);

        // generate userState constructor
        MethodDefinition stateFactoryDefinition = classDefinition.method("createState", VarArgsToArrayAdapterState.class)
                .access(PUBLIC, STATIC);
        stateFactoryDefinition.body()
                .ret(newInstance(
                        VarArgsToArrayAdapterState.class,
                        boundMethodHandle(userStateFactory).invoke(),
                        newArray(javaArrayType, argsLength)));

        // generate adapter method
        Parameter[] parameters = new Parameter[argsLength + 1];
        parameters[0] = arg("userState", VarArgsToArrayAdapterState.class);
        for (int i = 0; i < argsLength; i++) {
            parameters[i + 1] = arg("input_" + i, javaType);
        }

        MethodDefinition methodDefinition = classDefinition.method("varArgsToArray", returnType, parameters)
                .access(PUBLIC, STATIC);
        CodeBlock.Builder body = methodDefinition.body();

        BytecodeExpression userState = parameters[0].getField("userState", Object.class);
        Variable args = body.declare("args", parameters[0].getField("args", Object.class).cast(javaArrayType));
        for (int i = 0; i < argsLength; i++) {
            body.append(args.setElement(i, parameters[i + 1]));
        }

        returnExpression(body, boundMethodHandle(function).invoke(userState, args));

        // define class
        Class<?> generatedClass = defineHiddenClass(classDefinition.build(), Object.class);
        return new MethodHandleAndConstructor(
                Reflection.methodHandle(
                        generatedClass,
                        "varArgsToArray",
                        ImmutableList.builder()
                                .add(VarArgsToArrayAdapterState.class)
                                .addAll(nCopies(argsLength, javaType))
                                .build()
                                .toArray(Class<?>[]::new)),
                Reflection.methodHandle(generatedClass, "createState"));
    }

    private static Class<?> toArrayClass(Class<?> elementType)
    {
        return Array.newInstance(elementType, 0).getClass();
    }
}
