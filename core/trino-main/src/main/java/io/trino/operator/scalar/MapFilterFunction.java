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

import com.google.common.collect.ImmutableList;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.ForLoop;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Variable;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.metadata.SqlScalarFunction;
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
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.DescriptorUtils.methodType;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FUNCTION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.TypeTemplates.fromTypeDescriptor;
import static io.trino.spi.type.TypeTemplates.functionType;
import static io.trino.spi.type.TypeTemplates.mapType;
import static io.trino.spi.type.TypeTemplates.typeVariable;
import static io.trino.sql.gen.ExpressionCompilerUtils.loadBoxedElement;
import static io.trino.sql.gen.ExpressionCompilerUtils.loadNonNullBoxedElement;
import static io.trino.sql.gen.LambdaMetafactoryGenerator.generateMetafactory;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static io.trino.util.Reflection.methodHandle;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.lang.reflect.AccessFlag.STATIC;

public final class MapFilterFunction
        extends SqlScalarFunction
{
    public static final MapFilterFunction MAP_FILTER_FUNCTION = new MapFilterFunction();
    private static final MethodHandle STATE_FACTORY = methodHandle(MapFilterFunction.class, "createState", MapType.class);

    private MapFilterFunction()
    {
        super(FunctionMetadata.scalarBuilder("map_filter")
                .signature(Signature.builder()
                        .typeVariable("K")
                        .typeVariable("V")
                        .returnType(mapType(typeVariable("K"), typeVariable("V")))
                        .argumentType(mapType(typeVariable("K"), typeVariable("V")))
                        .argumentType(functionType(typeVariable("K"), typeVariable("V"), fromTypeDescriptor(BOOLEAN.getTypeDescriptor())))
                        .build())
                .description("return map containing entries that match the given predicate")
                .build());
    }

    @Override
    public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        MapType mapType = (MapType) boundSignature.getReturnType();
        return new ChoicesSpecializedSqlScalarFunction(
                boundSignature,
                FAIL_ON_NULL,
                ImmutableList.of(NEVER_NULL, FUNCTION),
                ImmutableList.of(BinaryFunctionInterface.class),
                generateFilter(mapType),
                Optional.of(STATE_FACTORY.bindTo(mapType)));
    }

    @UsedByGeneratedCode
    public static Object createState(MapType mapType)
    {
        return BufferedMapValueBuilder.createBuffered(mapType);
    }

    private static MethodHandle generateFilter(MapType mapType)
    {
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("MapFilter"))
                .access(PUBLIC, FINAL);
        definition.defaultConstructor().access(PRIVATE);

        MethodDefinition filterKeyValue = generateFilterInner(definition, mapType);

        Parameter state = arg("state", Object.class);
        Parameter map = arg("map", SqlMap.class);
        Parameter function = arg("function", BinaryFunctionInterface.class);
        MethodDefinition method = definition.method("filter", SqlMap.class, state, map, function)
                .access(PUBLIC, STATIC);
        CodeBlock.Builder body = method.body();

        Variable mapValueBuilder = body.declare("mapValueBuilder", state.cast(BufferedMapValueBuilder.class));
        BytecodeExpression mapEntryBuilder = generateMetafactory(
                definition.type(),
                MapValueBuilder.class,
                filterKeyValue,
                ImmutableList.of(map, function));
        body.ret(mapValueBuilder.invoke("build", SqlMap.class, map.invoke("getSize", int.class), mapEntryBuilder));

        Class<?> generatedClass = defineHiddenClass(definition.build(), Object.class);
        return methodHandle(generatedClass, "filter", Object.class, SqlMap.class, BinaryFunctionInterface.class);
    }

    private static MethodDefinition generateFilterInner(ClassDefinition definition, MapType mapType)
    {
        Parameter map = arg("map", SqlMap.class);
        Parameter function = arg("function", BinaryFunctionInterface.class);
        Parameter keyBuilder = arg("keyBuilder", BlockBuilder.class);
        Parameter valueBuilder = arg("valueBuilder", BlockBuilder.class);
        MethodDefinition method = definition.method("filter", void.class, map, function, keyBuilder, valueBuilder)
                .access(PRIVATE, STATIC);
        CodeBlock.Builder body = method.body();

        Type keyType = mapType.getKeyType();
        Type valueType = mapType.getValueType();

        Variable size = body.declare("size", map.invoke("getSize", int.class));
        Variable rawOffset = body.declare("rawOffset", map.invoke("getRawOffset", int.class));
        Variable rawKeyBlock = body.declare("rawKeyBlock", map.invoke("getRawKeyBlock", Block.class));
        Variable rawValueBlock = body.declare("rawValueBlock", map.invoke("getRawValueBlock", Block.class));
        Variable index = body.declare(int.class, "index");

        CodeBlock.Builder loopBody = blockBuilder();
        Variable rawIndex = loopBody.declare("rawIndex", index.add(rawOffset));

        BytecodeExpression keyElement = loadNonNullBoxedElement(loopBody, keyType, rawKeyBlock, rawIndex, "keyElement");
        BytecodeExpression valueElement = loadBoxedElement(loopBody, valueType, rawValueBlock, rawIndex, "valueElement");

        Variable keep = loopBody.declare("keep", function.invoke("apply", methodType(Object.class, Object.class, Object.class), keyElement, valueElement).cast(Boolean.class));
        loopBody.append(IfStatement.builder()
                .condition(keep.isNotNull().and(keep.cast(boolean.class)))
                .then(blockBuilder()
                        .append(keyBuilder.invoke(
                                "append",
                                void.class,
                                rawKeyBlock.invoke("getUnderlyingValueBlock", ValueBlock.class),
                                rawKeyBlock.invoke("getUnderlyingValuePosition", int.class, rawIndex)))
                        .append(valueBuilder.invoke(
                                "append",
                                void.class,
                                rawValueBlock.invoke("getUnderlyingValueBlock", ValueBlock.class),
                                rawValueBlock.invoke("getUnderlyingValuePosition", int.class, rawIndex)))
                        .build())
                .build());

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
