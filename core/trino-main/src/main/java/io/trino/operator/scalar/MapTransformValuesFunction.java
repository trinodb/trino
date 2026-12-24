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

import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Primitives;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.ForLoop;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Statement;
import io.airlift.classfile.TryCatch;
import io.airlift.classfile.Variable;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.metadata.SqlScalarFunction;
import io.trino.spi.StandardErrorCode;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.BufferedMapValueBuilder;
import io.trino.spi.block.MapValueBuilder;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.Signature;
import io.trino.spi.type.MapType;
import io.trino.spi.type.Type;
import io.trino.sql.gen.lambda.BinaryFunctionInterface;

import java.lang.invoke.MethodHandle;
import java.util.Optional;

import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantString;
import static io.airlift.classfile.BytecodeExpressions.getStatic;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.BytecodeExpressions.newInstance;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.DescriptorUtils.methodType;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FUNCTION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.type.TypeTemplates.functionType;
import static io.trino.spi.type.TypeTemplates.mapType;
import static io.trino.spi.type.TypeTemplates.typeVariable;
import static io.trino.sql.gen.ExpressionCompilerUtils.loadBoxedElement;
import static io.trino.sql.gen.ExpressionCompilerUtils.loadNonNullBoxedElement;
import static io.trino.sql.gen.LambdaMetafactoryGenerator.generateMetafactory;
import static io.trino.sql.gen.SqlTypeExpression.constantType;
import static io.trino.type.UnknownType.UNKNOWN;
import static io.trino.util.CompilerUtils.accessibleType;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static io.trino.util.Reflection.methodHandle;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.lang.reflect.AccessFlag.STATIC;

public final class MapTransformValuesFunction
        extends SqlScalarFunction
{
    public static final MapTransformValuesFunction MAP_TRANSFORM_VALUES_FUNCTION = new MapTransformValuesFunction();
    private static final MethodHandle STATE_FACTORY = methodHandle(MapTransformValuesFunction.class, "createState", MapType.class);

    private MapTransformValuesFunction()
    {
        super(FunctionMetadata.scalarBuilder("transform_values")
                .signature(Signature.builder()
                        .typeVariable("K")
                        .typeVariable("V1")
                        .typeVariable("V2")
                        .returnType(mapType(typeVariable("K"), typeVariable("V2")))
                        .argumentType(mapType(typeVariable("K"), typeVariable("V1")))
                        .argumentType(functionType(typeVariable("K"), typeVariable("V1"), typeVariable("V2")))
                        .build())
                .description("Apply lambda to each entry of the map and transform the value")
                .build());
    }

    @Override
    public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        MapType inputMapType = (MapType) boundSignature.getArgumentType(0);
        Type inputValueType = inputMapType.getValueType();
        MapType outputMapType = (MapType) boundSignature.getReturnType();
        Type keyType = outputMapType.getKeyType();
        Type outputValueType = outputMapType.getValueType();

        return new ChoicesSpecializedSqlScalarFunction(
                boundSignature,
                FAIL_ON_NULL,
                ImmutableList.of(NEVER_NULL, FUNCTION),
                ImmutableList.of(BinaryFunctionInterface.class),
                generateTransform(keyType, inputValueType, outputValueType),
                Optional.of(STATE_FACTORY.bindTo(outputMapType)));
    }

    @UsedByGeneratedCode
    public static Object createState(MapType mapType)
    {
        return BufferedMapValueBuilder.createBuffered(mapType);
    }

    private static MethodHandle generateTransform(Type keyType, Type valueType, Type transformedValueType)
    {
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("MapTransformValue"))
                .access(PUBLIC, FINAL);
        definition.defaultConstructor().access(PRIVATE);

        MethodDefinition transformMap = generateTransformInner(definition, keyType, valueType, transformedValueType);

        Parameter state = arg("state", Object.class);
        Parameter map = arg("map", SqlMap.class);
        Parameter function = arg("function", BinaryFunctionInterface.class);
        MethodDefinition method = definition.method("transform", SqlMap.class, state, map, function)
                .access(PUBLIC, STATIC);
        CodeBlock.Builder body = method.body();

        Variable mapValueBuilder = body.declare("mapValueBuilder", state.cast(BufferedMapValueBuilder.class));
        BytecodeExpression mapEntryBuilder = generateMetafactory(
                definition.type(),
                MapValueBuilder.class,
                transformMap,
                ImmutableList.of(map, function));
        body.ret(mapValueBuilder.invoke("build", SqlMap.class, map.invoke("getSize", int.class), mapEntryBuilder));

        Class<?> generatedClass = defineHiddenClass(definition.build(), Object.class);
        return methodHandle(generatedClass, "transform", Object.class, SqlMap.class, BinaryFunctionInterface.class);
    }

    private static MethodDefinition generateTransformInner(ClassDefinition definition, Type keyType, Type valueType, Type transformedValueType)
    {
        Parameter map = arg("map", SqlMap.class);
        Parameter function = arg("function", BinaryFunctionInterface.class);
        Parameter keyBuilder = arg("keyBuilder", BlockBuilder.class);
        Parameter valueBuilder = arg("valueBuilder", BlockBuilder.class);
        MethodDefinition method = definition.method("transform", void.class, map, function, keyBuilder, valueBuilder)
                .access(PRIVATE, STATIC);
        CodeBlock.Builder body = method.body();

        Variable size = body.declare("size", map.invoke("getSize", int.class));
        if (keyType.equals(UNKNOWN)) {
            body.append(IfStatement.builder()
                    .condition(size.greaterThan(constantInt(0)))
                    .then(blockBuilder()
                            .throwObject(newInstance(
                                    TrinoException.class,
                                    getStatic(StandardErrorCode.class, "INVALID_FUNCTION_ARGUMENT"),
                                    constantString("map key cannot be null")))
                            .build())
                    .build());
            body.ret();
            return method;
        }

        Variable rawOffset = body.declare("rawOffset", map.invoke("getRawOffset", int.class));
        Variable rawKeyBlock = body.declare("rawKeyBlock", map.invoke("getRawKeyBlock", Block.class));
        Variable rawValueBlock = body.declare("rawValueBlock", map.invoke("getRawValueBlock", Block.class));
        Variable index = body.declare(int.class, "index");

        CodeBlock.Builder loopBody = blockBuilder();
        Variable rawIndex = loopBody.declare("rawIndex", index.add(rawOffset));
        BytecodeExpression keyElement = loadNonNullBoxedElement(loopBody, keyType, rawKeyBlock, rawIndex, "keyElement");
        BytecodeExpression valueElement = loadBoxedElement(loopBody, valueType, rawValueBlock, rawIndex, "valueElement");

        BytecodeExpression apply = function.invoke("apply", methodType(Object.class, Object.class, Object.class), keyElement, valueElement);
        BytecodeExpression appendKey = keyBuilder.invoke(
                "append",
                void.class,
                rawKeyBlock.invoke("getUnderlyingValueBlock", ValueBlock.class),
                rawKeyBlock.invoke("getUnderlyingValuePosition", int.class, rawIndex));

        Statement tryBody;
        Statement appendValue;
        if (transformedValueType.equals(UNKNOWN)) {
            tryBody = apply;
            appendValue = valueBuilder.invoke("appendNull", BlockBuilder.class);
        }
        else {
            Class<?> transformedValueJavaType = accessibleType(Primitives.wrap(transformedValueType.getJavaType()));
            Variable transformedValueElement = loopBody.declare(transformedValueJavaType, "transformedValueElement");
            tryBody = transformedValueElement.set(apply.cast(transformedValueJavaType));
            appendValue = IfStatement.builder()
                    .condition(transformedValueElement.isNull())
                    .then(block(valueBuilder.invoke("appendNull", BlockBuilder.class)))
                    .otherwise(block(constantType(transformedValueType).writeValue(valueBuilder, transformedValueElement)))
                    .build();
        }

        loopBody.append(TryCatch.builder()
                .tryBlock(tryBody)
                .catching(Throwable.class, "transformationException", (catchBody, exception) -> catchBody
                        .append(invokeStatic(Throwables.class, "throwIfUnchecked", void.class, exception))
                        .throwObject(newInstance(RuntimeException.class, exception)))
                .build());
        loopBody.append(appendKey);
        loopBody.append(appendValue);

        body.append(ForLoop.builder()
                .initialize(index.set(constantInt(0)))
                .condition(index.lessThan(size))
                .update(index.increment())
                .body(loopBody.build())
                .build());
        body.ret();
        return method;
    }
}
