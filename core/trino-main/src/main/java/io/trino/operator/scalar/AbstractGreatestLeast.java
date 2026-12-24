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
package io.trino.operator.scalar;

import com.google.common.annotations.VisibleForTesting;
import io.airlift.classfile.BoundMethodHandle;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Variable;
import io.trino.metadata.SqlScalarFunction;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionDependencyDeclaration;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.Signature;
import io.trino.spi.type.Type;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.primitives.Primitives.wrap;
import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.constantNull;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BOXED_NULLABLE;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.TypeTemplates.typeVariable;
import static io.trino.util.CompilerUtils.accessibleType;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static io.trino.util.Failures.checkCondition;
import static io.trino.util.MinMaxCompare.getMinMaxCompare;
import static io.trino.util.MinMaxCompare.getMinMaxCompareFunctionDependencies;
import static io.trino.util.Reflection.methodHandle;
import static java.lang.invoke.MethodType.methodType;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.lang.reflect.AccessFlag.STATIC;
import static java.util.Collections.nCopies;

public abstract class AbstractGreatestLeast
        extends SqlScalarFunction
{
    private final boolean min;

    protected AbstractGreatestLeast(boolean min, String description)
    {
        super(FunctionMetadata.scalarBuilder(min ? "least" : "greatest")
                .signature(Signature.builder()
                        .orderableTypeParameter("E")
                        .returnType(typeVariable("E"))
                        .argumentType(typeVariable("E"))
                        .variableArity()
                        .build())
                .nullable()
                .neverFails()
                .argumentNullability(true)
                .description(description)
                .build());
        this.min = min;
    }

    @Override
    public FunctionDependencyDeclaration getFunctionDependencies()
    {
        return getMinMaxCompareFunctionDependencies(typeVariable("E"), min);
    }

    @Override
    public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        Type type = boundSignature.getReturnType();
        checkArgument(type.isOrderable(), "Type must be orderable");

        MethodHandle compareMethod = getMinMaxCompare(functionDependencies, type, simpleConvention(FAIL_ON_NULL, NEVER_NULL, NEVER_NULL), min);

        int arity = boundSignature.getArity();
        MethodHandle methodHandle = generate(boundSignature.getName().functionName(), wrap(type.getJavaType()), arity, compareMethod);

        return new ChoicesSpecializedSqlScalarFunction(
                boundSignature,
                NULLABLE_RETURN,
                nCopies(arity, BOXED_NULLABLE),
                methodHandle);
    }

    @VisibleForTesting
    static MethodHandle generate(String functionName, Class<?> javaType, int arity, MethodHandle compareMethod)
    {
        checkArgument(arity > 0, "arity must be positive: %s", arity);
        checkArgument(!javaType.isPrimitive(), "javaType must be boxed: %s", javaType);
        checkCondition(arity <= 127, NOT_SUPPORTED, "Too many arguments for function call %s()", functionName);

        Class<?> accessibleJavaType = accessibleType(javaType);
        String javaTypeName = accessibleJavaType.getSimpleName() + arity;

        ClassDefinition definition = ClassDefinition.define(makeClassDesc(javaTypeName + "$" + functionName))
                .access(PUBLIC, FINAL);
        definition.defaultConstructor().access(PRIVATE);

        List<Parameter> parameters = IntStream.range(0, arity)
                .mapToObj(i -> arg("arg" + i, accessibleJavaType))
                .collect(toImmutableList());

        MethodDefinition method = definition.method(functionName, accessibleJavaType, parameters.toArray(Parameter[]::new))
                .access(PUBLIC, STATIC);
        CodeBlock.Builder body = method.body();

        if (parameters.size() == 1) {
            body.ret(parameters.getFirst());
        }
        else {
            body.append(IfStatement.builder()
                    .condition(parameters.getFirst().isNull())
                    .then(block(constantNull(accessibleJavaType).ret()))
                    .build());
            Variable value = body.declare("value", parameters.getFirst());

            compareMethod = compareMethod.asType(methodType(boolean.class, accessibleJavaType, accessibleJavaType));
            BoundMethodHandle comparison = boundMethodHandle(compareMethod);
            for (int i = 1; i < parameters.size(); i++) {
                Parameter parameter = parameters.get(i);
                CodeBlock.Builder argument = blockBuilder();
                argument.append(IfStatement.builder()
                        .condition(parameter.isNull())
                        .then(block(constantNull(accessibleJavaType).ret()))
                        .build());
                argument.append(IfStatement.builder()
                        .condition(comparison.invoke(parameter, value))
                        .then(block(value.set(parameter)))
                        .build());
                body.append(argument.build());
            }
            body.ret(value);
        }

        Class<?> generatedClass = defineHiddenClass(definition.build(), Object.class);
        MethodHandle generatedMethod = methodHandle(generatedClass, method.name(), nCopies(arity, accessibleJavaType).toArray(Class<?>[]::new));
        return generatedMethod.asType(methodType(javaType, nCopies(arity, javaType)));
    }
}
