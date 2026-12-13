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
package io.trino.operator.project;

import io.trino.operator.project.ColumnarScalarFunctionPageProjection.Argument;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Coalesce;

import java.util.ArrayList;
import java.util.List;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

public final class CoalescePageProjection
        implements PageProjection
{
    private final Coalesce expression;
    private final Type type;
    private final InputChannels inputChannels;
    private final List<Argument> arguments;

    public CoalescePageProjection(Coalesce expression, InputChannels inputChannels, List<Argument> arguments)
    {
        this.expression = requireNonNull(expression, "expression is null");
        this.type = expression.type();
        this.inputChannels = requireNonNull(inputChannels, "inputChannels is null");
        this.arguments = List.copyOf(arguments);

        for (Argument argument : this.arguments) {
            if (argument.isInput()) {
                checkArgument(argument.inputChannel() < inputChannels.size(), "Invalid input channel: %s", argument.inputChannel());
            }
        }
    }

    @Override
    public boolean isDeterministic()
    {
        return true;
    }

    @Override
    public InputChannels getInputChannels()
    {
        return inputChannels;
    }

    @Override
    public Block project(ConnectorSession session, SourcePage page, SelectedPositions selectedPositions)
    {
        int positionCount = selectedPositions.size();
        if (positionCount == 0) {
            return type.createBlockBuilder(null, 0).build();
        }

        List<ActiveOperand> activeOperands = null;
        int[] unresolvedPositions = null;
        int unresolvedCount = 0;

        for (int argumentIndex = 0; argumentIndex < arguments.size(); argumentIndex++) {
            Argument argument = arguments.get(argumentIndex);
            if (!argument.isInput()) {
                Block constant = argument.constant();
                if (constant.isNull(0)) {
                    continue;
                }
                if (activeOperands == null) {
                    return RunLengthEncodedBlock.create(constant, positionCount);
                }
                // Span the whole page because mergeOperands indexes by page position
                activeOperands.add(new ActiveOperand(RunLengthEncodedBlock.create(constant, page.getPositionCount())));
                break;
            }

            Block block = page.getBlock(argument.inputChannel());
            if (block instanceof RunLengthEncodedBlock run && run.isNull(0)) {
                continue;
            }
            if (!block.mayHaveNull()) {
                if (activeOperands == null) {
                    return selectedPositions.select(block);
                }
                activeOperands.add(new ActiveOperand(block));
                break;
            }

            if (activeOperands == null) {
                NullState nullState = selectedNullState(block, selectedPositions);
                if (nullState == NullState.NONE) {
                    return selectedPositions.select(block);
                }
                if (nullState == NullState.ALL) {
                    continue;
                }
                activeOperands = new ArrayList<>(arguments.size() - argumentIndex);
                activeOperands.add(new ActiveOperand(block));
                continue;
            }

            if (argumentIndex == arguments.size() - 1) {
                activeOperands.add(new ActiveOperand(block));
                break;
            }

            if (unresolvedPositions == null) {
                unresolvedPositions = collectNullPositions(activeOperands.getFirst(), selectedPositions);
                unresolvedCount = unresolvedPositions.length;
            }
            ValueBlock valueBlock = block.getUnderlyingValueBlock();
            int remainingCount = 0;
            boolean filledAny = false;
            for (int index = 0; index < unresolvedCount; index++) {
                int position = unresolvedPositions[index];
                if (valueBlock.isNull(block.getUnderlyingValuePosition(position))) {
                    unresolvedPositions[remainingCount++] = position;
                }
                else {
                    filledAny = true;
                }
            }
            if (filledAny) {
                activeOperands.add(new ActiveOperand(block));
            }
            unresolvedCount = remainingCount;
            if (unresolvedCount == 0) {
                break;
            }
        }

        if (activeOperands == null) {
            return RunLengthEncodedBlock.create(type, null, positionCount);
        }
        if (activeOperands.size() == 1) {
            return selectedPositions.select(activeOperands.getFirst().block());
        }
        return mergeOperands(activeOperands, selectedPositions);
    }

    private Block mergeOperands(List<ActiveOperand> activeOperands, SelectedPositions selectedPositions)
    {
        int positionCount = selectedPositions.size();
        int offset = selectedPositions.getOffset();
        BlockBuilder builder = type.createBlockBuilder(null, positionCount);
        if (selectedPositions.isList()) {
            int[] positions = selectedPositions.getPositions();
            for (int index = 0; index < positionCount; index++) {
                appendFirstNonNull(activeOperands, positions[offset + index], builder);
            }
        }
        else {
            for (int index = 0; index < positionCount; index++) {
                appendFirstNonNull(activeOperands, offset + index, builder);
            }
        }
        return builder.build();
    }

    private static void appendFirstNonNull(List<ActiveOperand> activeOperands, int position, BlockBuilder builder)
    {
        for (int operandIndex = 0; operandIndex < activeOperands.size(); operandIndex++) {
            ActiveOperand operand = activeOperands.get(operandIndex);
            int valuePosition = operand.block().getUnderlyingValuePosition(position);
            ValueBlock valueBlock = operand.valueBlock();
            if (!valueBlock.isNull(valuePosition)) {
                builder.append(valueBlock, valuePosition);
                return;
            }
        }
        builder.appendNull();
    }

    private static NullState selectedNullState(Block block, SelectedPositions selectedPositions)
    {
        ValueBlock valueBlock = block.getUnderlyingValueBlock();
        int positionCount = selectedPositions.size();
        int offset = selectedPositions.getOffset();
        boolean sawNull = false;
        boolean sawNonNull = false;
        if (selectedPositions.isList()) {
            int[] positions = selectedPositions.getPositions();
            for (int index = 0; index < positionCount; index++) {
                if (valueBlock.isNull(block.getUnderlyingValuePosition(positions[offset + index]))) {
                    sawNull = true;
                }
                else {
                    sawNonNull = true;
                }
                if (sawNull && sawNonNull) {
                    return NullState.SOME;
                }
            }
        }
        else {
            for (int index = 0; index < positionCount; index++) {
                if (valueBlock.isNull(block.getUnderlyingValuePosition(offset + index))) {
                    sawNull = true;
                }
                else {
                    sawNonNull = true;
                }
                if (sawNull && sawNonNull) {
                    return NullState.SOME;
                }
            }
        }
        return sawNull ? NullState.ALL : NullState.NONE;
    }

    private static int[] collectNullPositions(ActiveOperand operand, SelectedPositions selectedPositions)
    {
        Block block = operand.block();
        ValueBlock valueBlock = operand.valueBlock();
        int positionCount = selectedPositions.size();
        int offset = selectedPositions.getOffset();
        int[] nullPositions = new int[positionCount];
        int count = 0;
        if (selectedPositions.isList()) {
            int[] positions = selectedPositions.getPositions();
            for (int index = 0; index < positionCount; index++) {
                int position = positions[offset + index];
                if (valueBlock.isNull(block.getUnderlyingValuePosition(position))) {
                    nullPositions[count++] = position;
                }
            }
        }
        else {
            for (int index = 0; index < positionCount; index++) {
                int position = offset + index;
                if (valueBlock.isNull(block.getUnderlyingValuePosition(position))) {
                    nullPositions[count++] = position;
                }
            }
        }
        int[] trimmed = new int[count];
        System.arraycopy(nullPositions, 0, trimmed, 0, count);
        return trimmed;
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("expression", expression)
                .toString();
    }

    private enum NullState
    {
        NONE,
        ALL,
        SOME,
    }

    private record ActiveOperand(Block block, ValueBlock valueBlock)
    {
        private ActiveOperand(Block block)
        {
            this(block, block.getUnderlyingValueBlock());
        }
    }
}
