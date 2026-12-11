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
import io.airlift.slice.Slice;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.Type;

import static io.airlift.classfile.BytecodeExpressions.boundConstant;
import static io.airlift.classfile.DescriptorUtils.classDesc;
import static io.airlift.classfile.DescriptorUtils.methodType;
import static io.trino.util.CompilerUtils.accessibleType;
import static java.util.Objects.requireNonNull;

public final class SqlTypeExpressions
{
    private final Type type;
    private final Class<?> accessibleJavaElementType;
    private final BytecodeExpression expression;

    private SqlTypeExpressions(Type type, Class<?> accessibleJavaElementType, BytecodeExpression expression)
    {
        this.type = requireNonNull(type, "type is null");
        this.accessibleJavaElementType = requireNonNull(accessibleJavaElementType, "accessibleJavaElementType is null");
        this.expression = requireNonNull(expression, "expression is null");
    }

    public static SqlTypeExpressions constantType(Type type)
    {
        requireNonNull(type, "type is null");
        return new SqlTypeExpressions(type, accessibleType(type.getJavaType()), boundConstant(type, Type.class));
    }

    public static SqlTypeExpressions typeExpression(Type type, BytecodeExpression expression)
    {
        requireNonNull(type, "type is null");
        requireNonNull(expression, "expression is null");
        return new SqlTypeExpressions(type, accessibleType(type.getJavaType()), expression);
    }

    public BytecodeExpression expression()
    {
        return expression;
    }

    public BytecodeExpression getValue(BytecodeExpression block, BytecodeExpression position)
    {
        Class<?> fromJavaElementType = type.getJavaType();
        if (fromJavaElementType == boolean.class) {
            return expression.invokeInterface(classDesc(Type.class), "getBoolean", methodType(boolean.class, Block.class, int.class), block, position);
        }
        if (fromJavaElementType == long.class) {
            return expression.invokeInterface(classDesc(Type.class), "getLong", methodType(long.class, Block.class, int.class), block, position);
        }
        if (fromJavaElementType == double.class) {
            return expression.invokeInterface(classDesc(Type.class), "getDouble", methodType(double.class, Block.class, int.class), block, position);
        }
        if (fromJavaElementType == Slice.class) {
            return expression.invokeInterface(classDesc(Type.class), "getSlice", methodType(Slice.class, Block.class, int.class), block, position);
        }
        return expression.invokeInterface(classDesc(Type.class), "getObject", methodType(Object.class, Block.class, int.class), block, position)
                .cast(accessibleJavaElementType);
    }

    public BytecodeExpression writeValue(BytecodeExpression blockBuilder, BytecodeExpression value)
    {
        Class<?> fromJavaElementType = type.getJavaType();
        if (fromJavaElementType == boolean.class) {
            return expression.invokeInterface(classDesc(Type.class), "writeBoolean", methodType(void.class, BlockBuilder.class, boolean.class), blockBuilder, value.cast(boolean.class));
        }
        if (fromJavaElementType == long.class) {
            return expression.invokeInterface(classDesc(Type.class), "writeLong", methodType(void.class, BlockBuilder.class, long.class), blockBuilder, value.cast(long.class));
        }
        if (fromJavaElementType == double.class) {
            return expression.invokeInterface(classDesc(Type.class), "writeDouble", methodType(void.class, BlockBuilder.class, double.class), blockBuilder, value.cast(double.class));
        }
        if (fromJavaElementType == Slice.class) {
            return expression.invokeInterface(classDesc(Type.class), "writeSlice", methodType(void.class, BlockBuilder.class, Slice.class), blockBuilder, value.cast(Slice.class));
        }
        return expression.invokeInterface(classDesc(Type.class), "writeObject", methodType(void.class, BlockBuilder.class, Object.class), blockBuilder, value.cast(Object.class));
    }
}
