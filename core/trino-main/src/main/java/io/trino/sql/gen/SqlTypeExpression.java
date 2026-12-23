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

import java.lang.constant.ClassDesc;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.classfile.BytecodeExpressions.boundConstant;
import static io.airlift.classfile.DescriptorUtils.classDesc;
import static io.airlift.classfile.DescriptorUtils.methodType;
import static io.trino.util.CompilerUtils.accessibleType;
import static java.util.Objects.requireNonNull;

public final class SqlTypeExpression
{
    private static final ClassDesc TYPE = classDesc(Type.class);

    private final Type type;
    private final Class<?> accessibleJavaElementType;
    private final BytecodeExpression expression;

    private SqlTypeExpression(Type type, Class<?> accessibleJavaElementType, BytecodeExpression expression)
    {
        this.type = requireNonNull(type, "type is null");
        this.accessibleJavaElementType = requireNonNull(accessibleJavaElementType, "accessibleJavaElementType is null");
        this.expression = requireNonNull(expression, "expression is null");
    }

    public static SqlTypeExpression constantType(Type type)
    {
        requireNonNull(type, "type is null");
        return new SqlTypeExpression(type, accessibleType(type.getJavaType()), boundConstant(type, Type.class));
    }

    public static SqlTypeExpression typeExpression(Type type, BytecodeExpression expression)
    {
        requireNonNull(type, "type is null");
        requireNonNull(expression, "expression is null");
        checkArgument(isTypeExpression(expression.type()), "Expected Type expression, got %s", expression.type());
        return new SqlTypeExpression(type, accessibleType(type.getJavaType()), expression);
    }

    private static boolean isTypeExpression(ClassDesc type)
    {
        if (type.equals(TYPE)) {
            return true;
        }
        if (type.isPrimitive() || type.isArray()) {
            return false;
        }
        String binaryName = type.packageName().isEmpty() ? type.displayName() : type.packageName() + "." + type.displayName();
        try {
            return Type.class.isAssignableFrom(Class.forName(binaryName, false, SqlTypeExpression.class.getClassLoader()));
        }
        catch (ClassNotFoundException | LinkageError _) {
            return false;
        }
    }

    public BytecodeExpression expression()
    {
        return expression;
    }

    public BytecodeExpression getValue(BytecodeExpression block, BytecodeExpression position)
    {
        Class<?> fromJavaElementType = type.getJavaType();
        if (fromJavaElementType == boolean.class) {
            return invokeGet("getBoolean", boolean.class, block, position);
        }
        if (fromJavaElementType == long.class) {
            return invokeGet("getLong", long.class, block, position);
        }
        if (fromJavaElementType == double.class) {
            return invokeGet("getDouble", double.class, block, position);
        }
        if (fromJavaElementType == Slice.class) {
            return invokeGet("getSlice", Slice.class, block, position);
        }
        return castIfNeeded(invokeGet("getObject", Object.class, block, position), accessibleJavaElementType);
    }

    public BytecodeExpression writeValue(BytecodeExpression blockBuilder, BytecodeExpression value)
    {
        Class<?> fromJavaElementType = type.getJavaType();
        if (fromJavaElementType == boolean.class) {
            return invokeWrite("writeBoolean", boolean.class, blockBuilder, value);
        }
        if (fromJavaElementType == long.class) {
            return invokeWrite("writeLong", long.class, blockBuilder, value);
        }
        if (fromJavaElementType == double.class) {
            return invokeWrite("writeDouble", double.class, blockBuilder, value);
        }
        if (fromJavaElementType == Slice.class) {
            return invokeWrite("writeSlice", Slice.class, blockBuilder, value);
        }
        return invokeWrite("writeObject", Object.class, blockBuilder, value);
    }

    private BytecodeExpression invokeGet(String methodName, Class<?> returnType, BytecodeExpression block, BytecodeExpression position)
    {
        return expression.invokeInterface(TYPE, methodName, methodType(returnType, Block.class, int.class), block, position);
    }

    private BytecodeExpression invokeWrite(String methodName, Class<?> valueType, BytecodeExpression blockBuilder, BytecodeExpression value)
    {
        return expression.invokeInterface(TYPE, methodName, methodType(void.class, BlockBuilder.class, valueType), blockBuilder, castIfNeeded(value, valueType));
    }

    private static BytecodeExpression castIfNeeded(BytecodeExpression value, Class<?> targetType)
    {
        ClassDesc target = classDesc(targetType);
        if (value.type().equals(target)) {
            return value;
        }
        if (targetType == Object.class && !value.type().isPrimitive()) {
            return value;
        }
        return value.cast(target);
    }
}
