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
import io.airlift.bytecode.BytecodeBlock;
import io.airlift.bytecode.BytecodeNode;
import io.airlift.bytecode.BytecodeVisitor;
import io.airlift.bytecode.MethodGenerationContext;
import io.airlift.bytecode.Scope;
import io.airlift.bytecode.Variable;
import io.airlift.bytecode.control.IfStatement;
import io.airlift.bytecode.expression.BytecodeExpression;
import io.airlift.slice.Slice;
import io.trino.spi.block.Block;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import jakarta.annotation.Nullable;
import org.objectweb.asm.MethodVisitor;

import java.lang.invoke.MethodHandle;
import java.util.List;

import static io.airlift.bytecode.expression.BytecodeExpressions.add;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantInt;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.sql.gen.BytecodeUtils.invoke;
import static io.trino.sql.gen.SqlTypeBytecodeExpression.constantType;

/**
 * Generates bytecode to read a value from a Block at a given position, optionally
 * descending through nested {@link RowBlock} fields along a field path.
 */
final class InputReferenceCompiler
{
    private InputReferenceCompiler() {}

    public static BytecodeNode generateInputReference(TypeOperators typeOperators, CallSiteBinder callSiteBinder, Scope scope, Type type, BytecodeExpression block, BytecodeExpression position)
    {
        return generateInputReference(typeOperators, callSiteBinder, scope, type, block, position, ImmutableList.of());
    }

    public static BytecodeNode generateInputReference(
            TypeOperators typeOperators,
            CallSiteBinder callSiteBinder,
            Scope scope,
            Type type,
            BytecodeExpression block,
            BytecodeExpression position,
            List<Integer> fieldPath)
    {
        return new InputReferenceNode(typeOperators, callSiteBinder, scope, type, block, position, fieldPath);
    }

    static class InputReferenceNode
            implements BytecodeNode
    {
        private final TypeOperators typeOperators;
        private final CallSiteBinder callSiteBinder;
        private final Scope scope;
        private final BytecodeBlock body;
        private final Variable inputBlock;
        private final BytecodeExpression block;
        private final BytecodeExpression position;
        private final List<Integer> fieldPath;
        @Nullable
        private final Variable rowBlock;
        private final Variable valueBlock;
        private final Variable valuePosition;

        private InputReferenceNode(
                TypeOperators typeOperators,
                CallSiteBinder callSiteBinder,
                Scope scope,
                Type type,
                BytecodeExpression block,
                BytecodeExpression position,
                List<Integer> fieldPath)
        {
            this.typeOperators = typeOperators;
            this.callSiteBinder = callSiteBinder;
            this.scope = scope;
            this.block = block;
            this.position = position;
            this.fieldPath = ImmutableList.copyOf(fieldPath);

            // Generate body based on block, position, and optional nested row field path
            Variable wasNullVariable = scope.getVariable("wasNull");
            Class<?> callType = type.getJavaType();
            if (!callType.isPrimitive() && callType != Slice.class) {
                callType = Object.class;
            }

            // Temps are written immediately before every read, so all input references can share the same slots
            this.inputBlock = scope.getOrCreateTempVariable(Block.class);
            this.rowBlock = this.fieldPath.isEmpty() ? null : scope.getOrCreateTempVariable(RowBlock.class);
            this.valueBlock = scope.getOrCreateTempVariable(ValueBlock.class);
            this.valuePosition = scope.getOrCreateTempVariable(int.class);

            IfStatement ifStatement = new IfStatement();
            ifStatement.condition(valueBlock.invoke("isNull", boolean.class, valuePosition));

            ifStatement.ifTrue()
                    .putVariable(wasNullVariable, true)
                    .pushJavaDefault(callType);

            BytecodeExpression value;
            if (callType == Object.class) {
                value = constantType(callSiteBinder, type).invoke("getObject", Object.class, valueBlock.cast(Block.class), valuePosition);
            }
            else {
                MethodHandle readValue = typeOperators.getReadValueOperator(type, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL));
                readValue = readValue.asType(readValue.type().changeReturnType(callType));
                value = invoke(callSiteBinder.bind(readValue), "readValue", valueBlock, valuePosition);
            }
            Class<?> expectedType = callSiteBinder.getAccessibleType(type.getJavaType());
            if (callType != expectedType) {
                value = value.cast(expectedType);
            }
            ifStatement.ifFalse(value);

            this.body = loadValueBlockAndPosition()
                    .append(ifStatement);

            scope.releaseTempVariableForReuse(inputBlock);
            if (rowBlock != null) {
                scope.releaseTempVariableForReuse(rowBlock);
            }
            scope.releaseTempVariableForReuse(valueBlock);
            scope.releaseTempVariableForReuse(valuePosition);
        }

        public InputReferenceNode dereference(Type fieldType, List<Integer> additionalFields)
        {
            return new InputReferenceNode(
                    typeOperators,
                    callSiteBinder,
                    scope,
                    fieldType,
                    block,
                    position,
                    ImmutableList.<Integer>builderWithExpectedSize(fieldPath.size() + additionalFields.size())
                            .addAll(fieldPath)
                            .addAll(additionalFields)
                            .build());
        }

        @Override
        public List<BytecodeNode> getChildNodes()
        {
            return ImmutableList.of();
        }

        @Override
        public void accept(MethodVisitor visitor, MethodGenerationContext generationContext)
        {
            body.accept(visitor, generationContext);
        }

        @Override
        public <T> T accept(BytecodeNode parent, BytecodeVisitor<T> visitor)
        {
            return visitor.visitBlock(parent, body);
        }

        public BytecodeNode produceValueBlockAndPosition()
        {
            return loadValueBlockAndPosition()
                    .append(valueBlock)
                    .append(valuePosition);
        }

        public BytecodeNode generateIsNull()
        {
            return loadValueBlockAndPosition()
                    .append(valueBlockPositionIsNull());
        }

        private BytecodeBlock loadValueBlockAndPosition()
        {
            BytecodeBlock result = new BytecodeBlock()
                    .append(inputBlock.set(block))
                    .append(valuePosition.set(position));
            // Descends nested RowBlock field blocks without allocating intermediate SqlRow wrappers,
            // relying on the RowBlock invariant that field values at null row positions are themselves null.
            for (int field : fieldPath) {
                result.append(rowBlock.set(inputBlock.invoke("getUnderlyingValueBlock", ValueBlock.class).cast(RowBlock.class)))
                        .append(valuePosition.set(add(
                                inputBlock.invoke("getUnderlyingValuePosition", int.class, valuePosition),
                                rowBlock.invoke("getOffsetBase", int.class))))
                        .append(inputBlock.set(rowBlock.invoke("getRawFieldBlock", Block.class, constantInt(field))));
            }
            return result
                    .append(valueBlock.set(inputBlock.invoke("getUnderlyingValueBlock", ValueBlock.class)))
                    .append(valuePosition.set(inputBlock.invoke("getUnderlyingValuePosition", int.class, valuePosition)));
        }

        public BytecodeExpression valueBlockPositionIsNull()
        {
            return valueBlock.invoke("isNull", boolean.class, valuePosition);
        }
    }
}
