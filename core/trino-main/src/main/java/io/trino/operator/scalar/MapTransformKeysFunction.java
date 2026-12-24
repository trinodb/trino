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
import com.google.common.primitives.Primitives;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.ForLoop;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.TryCatch;
import io.airlift.classfile.Variable;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.metadata.SqlScalarFunction;
import io.trino.spi.StandardErrorCode;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.BufferedMapValueBuilder;
import io.trino.spi.block.DuplicateMapKeyException;
import io.trino.spi.block.MapValueBuilder;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.Signature;
import io.trino.spi.type.MapType;
import io.trino.spi.type.Type;
import io.trino.sql.gen.lambda.BinaryFunctionInterface;
import io.trino.type.BlockTypeOperators;

import java.lang.invoke.MethodHandle;
import java.util.Optional;

import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantString;
import static io.airlift.classfile.BytecodeExpressions.getStatic;
import static io.airlift.classfile.BytecodeExpressions.newInstance;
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

public final class MapTransformKeysFunction
        extends SqlScalarFunction
{
    public static final String NAME = "transform_keys";
    private static final MethodHandle STATE_FACTORY = methodHandle(MapTransformKeysFunction.class, "createState", MapType.class);

    public MapTransformKeysFunction(BlockTypeOperators blockTypeOperators)
    {
        super(FunctionMetadata.scalarBuilder(NAME)
                .signature(Signature.builder()
                        .typeVariable("K1")
                        .typeVariable("K2")
                        .typeVariable("V")
                        .returnType(mapType(typeVariable("K2"), typeVariable("V")))
                        .argumentType(mapType(typeVariable("K1"), typeVariable("V")))
                        .argumentType(functionType(typeVariable("K1"), typeVariable("V"), typeVariable("K2")))
                        .build())
                .description("Apply lambda to each entry of the map and transform the key")
                .build());
    }

    @Override
    public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        MapType inputMapType = (MapType) boundSignature.getArgumentType(0);
        Type inputKeyType = inputMapType.getKeyType();
        MapType outputMapType = (MapType) boundSignature.getReturnType();
        Type outputKeyType = outputMapType.getKeyType();
        Type valueType = outputMapType.getValueType();

        return new ChoicesSpecializedSqlScalarFunction(
                boundSignature,
                FAIL_ON_NULL,
                ImmutableList.of(NEVER_NULL, FUNCTION),
                ImmutableList.of(BinaryFunctionInterface.class),
                generateTransformKey(inputKeyType, outputKeyType, valueType),
                Optional.of(STATE_FACTORY.bindTo(outputMapType)));
    }

    @UsedByGeneratedCode
    public static Object createState(MapType mapType)
    {
        return BufferedMapValueBuilder.createBufferedDistinctStrict(mapType);
    }

    private static MethodHandle generateTransformKey(Type keyType, Type transformedKeyType, Type valueType)
    {
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("MapTransformKey"))
                .access(PUBLIC, FINAL);
        definition.defaultConstructor().access(PRIVATE);

        MethodDefinition transformMap = generateTransformKeyInner(definition, keyType, transformedKeyType, valueType);

        Parameter state = arg("state", Object.class);
        Parameter session = arg("session", ConnectorSession.class);
        Parameter map = arg("map", SqlMap.class);
        Parameter function = arg("function", BinaryFunctionInterface.class);
        MethodDefinition method = definition.method("transform", SqlMap.class, state, session, map, function)
                .access(PUBLIC, STATIC);
        CodeBlock.Builder body = method.body();

        Variable mapValueBuilder = body.declare("mapValueBuilder", state.cast(BufferedMapValueBuilder.class));
        BytecodeExpression mapEntryBuilder = generateMetafactory(
                definition.type(),
                MapValueBuilder.class,
                transformMap,
                ImmutableList.of(map, function));
        body.append(TryCatch.builder()
                .tryBlock(blockBuilder()
                        .ret(mapValueBuilder.invoke("build", SqlMap.class, map.invoke("getSize", int.class), mapEntryBuilder))
                        .build())
                .catching(DuplicateMapKeyException.class, "duplicateKeyException", (catchBody, exception) -> catchBody
                        .throwObject(exception.invoke(
                                "withDetailedMessage",
                                DuplicateMapKeyException.class,
                                constantType(transformedKeyType).expression(),
                                session)))
                .build());

        Class<?> generatedClass = defineHiddenClass(definition.build(), Object.class);
        return methodHandle(generatedClass, "transform", Object.class, ConnectorSession.class, SqlMap.class, BinaryFunctionInterface.class);
    }

    private static MethodDefinition generateTransformKeyInner(ClassDefinition definition, Type keyType, Type transformedKeyType, Type valueType)
    {
        Parameter map = arg("map", SqlMap.class);
        Parameter function = arg("function", BinaryFunctionInterface.class);
        Parameter keyBuilder = arg("keyBuilder", BlockBuilder.class);
        Parameter valueBuilder = arg("valueBuilder", BlockBuilder.class);
        MethodDefinition method = definition.method("transform", void.class, map, function, keyBuilder, valueBuilder)
                .access(PRIVATE, STATIC);
        CodeBlock.Builder body = method.body();

        BytecodeExpression nullKeyException = newInstance(
                TrinoException.class,
                getStatic(StandardErrorCode.class, "INVALID_FUNCTION_ARGUMENT"),
                constantString("map key cannot be null"));

        Variable size = body.declare("size", map.invoke("getSize", int.class));
        if (keyType.equals(UNKNOWN) || transformedKeyType.equals(UNKNOWN)) {
            body.append(IfStatement.builder()
                    .condition(size.greaterThan(constantInt(0)))
                    .then(blockBuilder().throwObject(nullKeyException).build())
                    .build());
            body.ret();
            return method;
        }

        Variable rawOffset = body.declare("rawOffset", map.invoke("getRawOffset", int.class));
        Variable rawKeyBlock = body.declare("rawKeyBlock", map.invoke("getRawKeyBlock", Block.class));
        Variable rawValueBlock = body.declare("rawValueBlock", map.invoke("getRawValueBlock", Block.class));

        Class<?> transformedKeyJavaType = accessibleType(Primitives.wrap(transformedKeyType.getJavaType()));
        Variable index = body.declare(int.class, "index");

        CodeBlock.Builder loopBody = blockBuilder();
        Variable rawIndex = loopBody.declare("rawIndex", index.add(rawOffset));
        BytecodeExpression keyElement = loadNonNullBoxedElement(loopBody, keyType, rawKeyBlock, rawIndex, "keyElement");
        BytecodeExpression valueElement = loadBoxedElement(loopBody, valueType, rawValueBlock, rawIndex, "valueElement");
        Variable transformedKeyElement = loopBody.declare(
                "transformedKeyElement",
                function.invoke("apply", methodType(Object.class, Object.class, Object.class), keyElement, valueElement).cast(transformedKeyJavaType));
        loopBody.append(IfStatement.builder()
                .condition(transformedKeyElement.isNull())
                .then(blockBuilder().throwObject(nullKeyException).build())
                .otherwise(blockBuilder()
                        .append(constantType(transformedKeyType).writeValue(keyBuilder, transformedKeyElement))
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
