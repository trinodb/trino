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
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.ExpansionContext;
import io.airlift.classfile.ExpressionPlan;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.SyntheticExpression;
import io.airlift.classfile.Variable;
import io.airlift.slice.Slice;
import io.trino.spi.block.Block;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;

import java.lang.constant.ClassDesc;
import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.function.UnaryOperator;

import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.constantFalse;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantTrue;
import static io.airlift.classfile.BytecodeExpressions.defaultValue;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.DescriptorUtils.classDesc;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.sql.gen.ExpressionCompilerUtils.castIfNeeded;
import static io.trino.sql.gen.SqlTypeExpression.constantType;
import static io.trino.util.CompilerUtils.accessibleType;
import static java.util.Objects.requireNonNull;

/**
 * Generates bytecode to read a value from a {@link Block} at a given position, optionally
 * descending through nested {@link RowBlock} fields along a field path without allocating
 * intermediate {@code SqlRow} wrappers.
 */
record InputReferenceExpression(
        TypeOperators typeOperators,
        Type sqlType,
        BytecodeExpression inputBlock,
        BytecodeExpression position,
        List<Integer> fieldPath,
        Variable wasNull)
        implements SyntheticExpression
{
    InputReferenceExpression(
            TypeOperators typeOperators,
            Type sqlType,
            BytecodeExpression inputBlock,
            BytecodeExpression position,
            Variable wasNull)
    {
        this(typeOperators, sqlType, inputBlock, position, ImmutableList.of(), wasNull);
    }

    InputReferenceExpression
    {
        requireNonNull(typeOperators, "typeOperators is null");
        requireNonNull(sqlType, "sqlType is null");
        requireNonNull(inputBlock, "inputBlock is null");
        requireNonNull(position, "position is null");
        fieldPath = ImmutableList.copyOf(requireNonNull(fieldPath, "fieldPath is null"));
        requireNonNull(wasNull, "wasNull is null");
    }

    @Override
    public ClassDesc type()
    {
        return classDesc(accessibleType(sqlType.getJavaType()));
    }

    InputReferenceExpression dereference(Type fieldType, List<Integer> additionalFields)
    {
        return new InputReferenceExpression(
                typeOperators,
                fieldType,
                inputBlock,
                position,
                ImmutableList.<Integer>builderWithExpectedSize(fieldPath.size() + additionalFields.size())
                        .addAll(fieldPath)
                        .addAll(additionalFields)
                        .build(),
                wasNull);
    }

    ValueBlockPosition loadValueBlockAndPosition(CodeBlock.Builder setup, UnaryOperator<String> uniqueName)
    {
        Variable currentBlock = setup.declare(Block.class, uniqueName.apply("inputBlock"));
        setup.append(currentBlock.set(inputBlock));
        Variable valuePosition = setup.declare(int.class, uniqueName.apply("valuePosition"));
        setup.append(valuePosition.set(position));
        // Descends nested RowBlock field blocks without allocating intermediate SqlRow wrappers,
        // relying on the RowBlock invariant that field values at null row positions are themselves null.
        for (int index = 0; index < fieldPath.size(); index++) {
            Variable rowBlock = setup.declare(uniqueName.apply("rowBlock_" + index), currentBlock.invoke("getUnderlyingValueBlock", ValueBlock.class).cast(RowBlock.class));
            setup.append(valuePosition.set(currentBlock.invoke("getUnderlyingValuePosition", int.class, valuePosition)
                    .add(rowBlock.invoke("getOffsetBase", int.class))));
            setup.append(currentBlock.set(rowBlock.invoke("getRawFieldBlock", Block.class, constantInt(fieldPath.get(index)))));
        }
        Variable valueBlock = setup.declare(uniqueName.apply("valueBlock"), currentBlock.invoke("getUnderlyingValueBlock", ValueBlock.class));
        setup.append(valuePosition.set(currentBlock.invoke("getUnderlyingValuePosition", int.class, valuePosition)));
        return new ValueBlockPosition(valueBlock, valuePosition);
    }

    BytecodeExpression generateIsNull(CodeBlock.Builder setup, UnaryOperator<String> uniqueName)
    {
        ValueBlockPosition leaf = loadValueBlockAndPosition(setup, uniqueName);
        setup.append(wasNull.set(constantFalse()));
        return setup.declare(uniqueName.apply("inputIsNull"), leaf.isNull());
    }

    @Override
    public ExpressionPlan expansion(ExpansionContext context)
    {
        CodeBlock.Builder setup = blockBuilder();
        ValueBlockPosition leaf = loadValueBlockAndPosition(setup, UnaryOperator.identity());
        Variable result = setup.declare(type(), "inputValue");
        setup.append(IfStatement.builder()
                .condition(leaf.isNull())
                .then(block(wasNull.set(constantTrue()), result.set(defaultValue(type()))))
                .otherwise(block(result.set(readValue(leaf.valueBlock(), leaf.valuePosition()))))
                .build());
        return new ExpressionPlan(setup.build(), result);
    }

    private BytecodeExpression readValue(Variable valueBlock, Variable valuePosition)
    {
        Class<?> callType = sqlType.getJavaType();
        if (!callType.isPrimitive() && callType != Slice.class) {
            callType = Object.class;
        }

        BytecodeExpression value;
        if (callType == Object.class) {
            value = constantType(sqlType).getValue(valueBlock, valuePosition);
        }
        else {
            MethodHandle readValue = typeOperators.getReadValueOperator(sqlType, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL));
            readValue = readValue.asType(readValue.type().changeReturnType(callType));
            value = boundMethodHandle(readValue).invoke(valueBlock, valuePosition);
        }

        return castIfNeeded(value, type());
    }

    @Override
    public String toString()
    {
        return "input(" + sqlType + (fieldPath.isEmpty() ? "" : ", fields=" + fieldPath) + ")";
    }

    record ValueBlockPosition(Variable valueBlock, Variable valuePosition)
    {
        BytecodeExpression isNull()
        {
            return valueBlock.invoke("isNull", boolean.class, valuePosition);
        }
    }
}
