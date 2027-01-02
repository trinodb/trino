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
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.metadata.SqlScalarFunction;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.Signature;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.spi.variant.Variant;
import io.trino.spi.variant.VariantDecoder;
import io.trino.spi.variant.VariantDecoder.ArrayLayout;
import io.trino.util.variant.VariantUtil.BlockBuilderAppender;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.StandardErrorCode.INVALID_CAST_ARGUMENT;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.function.OperatorType.CAST;
import static io.trino.spi.type.TypeTemplates.arrayType;
import static io.trino.spi.type.TypeTemplates.typeVariable;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.util.Failures.checkCondition;
import static io.trino.util.variant.VariantUtil.appendArrayElements;
import static io.trino.util.variant.VariantUtil.canCastFromVariant;
import static java.lang.invoke.MethodType.methodType;

public class VariantToArrayCast
        extends SqlScalarFunction
{
    public static final VariantToArrayCast VARIANT_TO_ARRAY = new VariantToArrayCast();

    private static final MethodHandle METHOD_HANDLE;

    static {
        try {
            METHOD_HANDLE = MethodHandles.lookup().findStatic(VariantToArrayCast.class, "toArray", methodType(Block.class, Type.class, BlockBuilderAppender.class, ConnectorSession.class, Variant.class));
        }
        catch (IllegalAccessException | NoSuchMethodException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private VariantToArrayCast()
    {
        super(FunctionMetadata.operatorBuilder(CAST)
                .signature(Signature.builder()
                        // TODO: add a scalar cast from VARIANT to varchar(n), so casts to nested varchar(n) types work
                        .castableFromTypeParameter("T", VARIANT.getTypeDescriptor())
                        .returnType(arrayType(typeVariable("T")))
                        .argumentType(VARIANT)
                        .build())
                .nullable()
                .build());
    }

    @Override
    public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        checkArgument(boundSignature.getArity() == 1, "Expected arity to be 1");
        ArrayType arrayType = (ArrayType) boundSignature.getReturnType();
        checkCondition(canCastFromVariant(arrayType), INVALID_CAST_ARGUMENT, "Cannot cast VARIANT to %s", arrayType);

        Type elementType = arrayType.getElementType();
        BlockBuilderAppender arrayAppender = BlockBuilderAppender.createBlockBuilderAppender(elementType);
        MethodHandle methodHandle = METHOD_HANDLE.bindTo(elementType).bindTo(arrayAppender);
        return new ChoicesSpecializedSqlScalarFunction(
                boundSignature,
                NULLABLE_RETURN,
                ImmutableList.of(NEVER_NULL),
                methodHandle);
    }

    @UsedByGeneratedCode
    public static Block toArray(Type elementType, BlockBuilderAppender elementAppender, ConnectorSession connectorSession, Variant variant)
    {
        if (variant.isNull()) {
            return null;
        }

        ArrayLayout array = VariantDecoder.decodeArray(variant.data(), 0);
        BlockBuilder blockBuilder = elementType.createBlockBuilder(null, array.count());
        appendArrayElements(variant.metadata(), array, elementAppender, blockBuilder);
        return blockBuilder.build();
    }
}
