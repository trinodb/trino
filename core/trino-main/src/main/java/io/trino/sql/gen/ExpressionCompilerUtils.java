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

import com.google.common.primitives.Primitives;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.ExpansionContext;
import io.airlift.classfile.ExpressionPlan;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.SyntheticExpression;
import io.airlift.classfile.Variable;
import io.trino.spi.type.Type;

import java.lang.constant.ClassDesc;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.classfile.BytecodeExpressions.boundConstant;
import static io.airlift.classfile.BytecodeExpressions.constantBoolean;
import static io.airlift.classfile.BytecodeExpressions.constantDouble;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantLong;
import static io.airlift.classfile.BytecodeExpressions.constantNull;
import static io.airlift.classfile.BytecodeExpressions.constantTrue;
import static io.airlift.classfile.BytecodeExpressions.defaultValue;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.DescriptorUtils.classDesc;
import static io.trino.sql.gen.SqlTypeExpression.constantType;
import static io.trino.type.UnknownType.UNKNOWN;
import static io.trino.util.CompilerUtils.accessibleType;
import static java.lang.constant.ConstantDescs.CD_Object;
import static java.util.Objects.requireNonNull;

public final class ExpressionCompilerUtils
{
    private ExpressionCompilerUtils() {}

    public static BytecodeExpression syntheticExpression(Class<?> type, String description, Function<ExpansionContext, ExpressionPlan> expander)
    {
        return syntheticExpression(classDesc(type), description, expander);
    }

    public static BytecodeExpression syntheticExpression(ClassDesc type, String description, Function<ExpansionContext, ExpressionPlan> expander)
    {
        return new TrinoSyntheticExpression(type, description, expander);
    }

    public static BytecodeExpression castIfNeeded(BytecodeExpression expression, Class<?> targetType)
    {
        requireNonNull(targetType, "targetType is null");
        return castIfNeeded(expression, classDesc(targetType));
    }

    public static BytecodeExpression castIfNeeded(BytecodeExpression expression, ClassDesc target)
    {
        requireNonNull(expression, "expression is null");
        requireNonNull(target, "target is null");
        if (expression.type().equals(target)) {
            return expression;
        }
        if (target.equals(CD_Object) && !expression.type().isPrimitive()) {
            return expression;
        }
        return expression.cast(target);
    }

    public static BytecodeExpression nonNullConstant(Object value, Class<?> javaType)
    {
        requireNonNull(value, "value is null");
        requireNonNull(javaType, "javaType is null");
        Class<?> accessible = accessibleType(javaType);
        if (accessible == boolean.class) {
            return constantBoolean((Boolean) value);
        }
        if (accessible == long.class) {
            return constantLong((Long) value);
        }
        if (accessible == double.class) {
            return constantDouble((Double) value);
        }
        if (accessible == int.class) {
            return constantInt((Integer) value);
        }
        return boundConstant(value, accessible);
    }

    public static BytecodeExpression constant(Object value, Type type, Variable wasNull)
    {
        requireNonNull(type, "type is null");
        requireNonNull(wasNull, "wasNull is null");
        if (value == null) {
            Class<?> javaType = accessibleType(type.getJavaType());
            return syntheticExpression(javaType, "null(" + type + ")", _ -> new ExpressionPlan(
                    block(wasNull.set(constantTrue())),
                    defaultValue(javaType)));
        }
        return nonNullConstant(value, type.getJavaType());
    }

    public static BytecodeExpression loadNonNullBoxedElement(
            CodeBlock.Builder block,
            Type elementType,
            BytecodeExpression sourceBlock,
            BytecodeExpression position,
            String variableName)
    {
        return loadBoxedElement(block, elementType, sourceBlock, position, variableName, false);
    }

    public static BytecodeExpression loadBoxedElement(
            CodeBlock.Builder block,
            Type elementType,
            BytecodeExpression sourceBlock,
            BytecodeExpression position,
            String variableName)
    {
        return loadBoxedElement(block, elementType, sourceBlock, position, variableName, true);
    }

    private static BytecodeExpression loadBoxedElement(
            CodeBlock.Builder block,
            Type elementType,
            BytecodeExpression sourceBlock,
            BytecodeExpression position,
            String variableName,
            boolean checkNull)
    {
        requireNonNull(block, "block is null");
        requireNonNull(elementType, "elementType is null");
        requireNonNull(sourceBlock, "sourceBlock is null");
        requireNonNull(position, "position is null");
        requireNonNull(variableName, "variableName is null");
        if (elementType.equals(UNKNOWN)) {
            return constantNull(Object.class);
        }
        Class<?> boxedJavaType = accessibleType(Primitives.wrap(elementType.getJavaType()));
        if (!checkNull) {
            return block.declare(variableName, constantType(elementType).getValue(sourceBlock, position).cast(boxedJavaType));
        }
        Variable element = block.declare(boxedJavaType, variableName);
        block.append(IfStatement.builder()
                .condition(sourceBlock.invoke("isNull", boolean.class, position))
                .then(block(element.set(constantNull(boxedJavaType))))
                .otherwise(block(element.set(constantType(elementType).getValue(sourceBlock, position).cast(boxedJavaType))))
                .build());
        return element;
    }

    public static BytecodeExpression boxIfNecessary(BytecodeExpression value, Class<?> targetType, Variable wasNull)
    {
        requireNonNull(value, "value is null");
        requireNonNull(targetType, "targetType is null");
        requireNonNull(wasNull, "wasNull is null");
        checkArgument(!targetType.isPrimitive(), "cannot box into primitive type: %s", targetType);
        checkArgument(targetType != Void.class, "cannot box into Void");
        if (!Primitives.isWrapperType(targetType)) {
            return castIfNeeded(value, targetType);
        }
        Class<?> primitiveType = Primitives.unwrap(targetType);
        BytecodeExpression primitiveExpression = castIfNeeded(value, primitiveType);
        return syntheticExpression(targetType, "box(" + targetType.getSimpleName() + ")", _ -> {
            CodeBlock.Builder setup = CodeBlock.blockBuilder();
            Variable primitiveValue = setup.declare("primitiveValue", primitiveExpression);
            Variable result = setup.declare(targetType, "boxed");
            setup.append(IfStatement.builder()
                    .condition(wasNull)
                    .then(block(result.set(constantNull(targetType))))
                    .otherwise(block(result.set(invokeStatic(targetType, "valueOf", targetType, primitiveValue))))
                    .build());
            return new ExpressionPlan(setup.build(), result);
        });
    }

    public static BytecodeExpression unboxIfNecessary(BytecodeExpression value, Class<?> declaredType, Variable wasNull)
    {
        requireNonNull(value, "value is null");
        requireNonNull(declaredType, "declaredType is null");
        requireNonNull(wasNull, "wasNull is null");
        if (declaredType.isPrimitive()) {
            return value;
        }
        BytecodeExpression typedValue = castIfNeeded(value, declaredType);
        Class<?> primitiveType = Primitives.unwrap(declaredType);
        if (!primitiveType.isPrimitive()) {
            return syntheticExpression(declaredType, "checkNull(" + declaredType.getSimpleName() + ")", _ -> {
                CodeBlock.Builder setup = CodeBlock.blockBuilder();
                Variable result = setup.declare(declaredType, "nullableResult");
                setup.append(result.set(typedValue));
                setup.append(IfStatement.builder()
                        .condition(result.isNull())
                        .then(block(wasNull.set(constantTrue())))
                        .build());
                return new ExpressionPlan(setup.build(), result);
            });
        }

        if (primitiveType != long.class && primitiveType != double.class && primitiveType != boolean.class) {
            throw new UnsupportedOperationException("Unsupported primitive wrapper: " + declaredType);
        }
        String methodName = primitiveType.getName() + "Value";

        return syntheticExpression(primitiveType, "unbox(" + declaredType.getSimpleName() + ")", _ -> {
            CodeBlock.Builder setup = CodeBlock.blockBuilder();
            Variable boxed = setup.declare("boxedResult", typedValue);
            Variable result = setup.declare(primitiveType, "unboxedResult");
            setup.append(IfStatement.builder()
                    .condition(boxed.isNull())
                    .then(block(wasNull.set(constantTrue()), result.set(defaultValue(primitiveType))))
                    .otherwise(block(result.set(boxed.invoke(methodName, primitiveType))))
                    .build());
            return new ExpressionPlan(setup.build(), result);
        });
    }

    private record TrinoSyntheticExpression(ClassDesc type, String description, Function<ExpansionContext, ExpressionPlan> expander)
            implements SyntheticExpression
    {
        private TrinoSyntheticExpression
        {
            requireNonNull(type, "type is null");
            requireNonNull(description, "description is null");
            requireNonNull(expander, "expander is null");
        }

        @Override
        public ExpressionPlan expansion(ExpansionContext context)
        {
            return requireNonNull(expander.apply(context), "expander returned null");
        }

        @Override
        public String toString()
        {
            return description;
        }
    }
}
