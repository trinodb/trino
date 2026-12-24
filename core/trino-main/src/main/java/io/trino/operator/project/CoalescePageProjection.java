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
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Coalesce;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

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
        // All operands have the same type, so their values are stored in the same way
        return switch (activeOperands.getFirst().valueBlock()) {
            case IntArrayBlock _ -> {
                int[] values = new int[positionCount];
                Optional<long[]> valueIsValid = mergeRawValues(activeOperands, selectedPositions, values);
                yield new IntArrayBlock(positionCount, valueIsValid, values);
            }
            case LongArrayBlock _ -> {
                long[] values = new long[positionCount];
                Optional<long[]> valueIsValid = mergeRawValues(activeOperands, selectedPositions, values);
                yield new LongArrayBlock(positionCount, valueIsValid, values);
            }
            case Int128ArrayBlock _ -> {
                long[] values = new long[positionCount * 2];
                Optional<long[]> valueIsValid = mergeRawValues(activeOperands, selectedPositions, values);
                yield new Int128ArrayBlock(positionCount, valueIsValid, values);
            }
            default -> mergeOperands(activeOperands, selectedPositions);
        };
    }

    /// Merges one operand at a time, and passes only the rows that are still null to the next operand.
    ///
    /// Returns the validity of the output, or empty if no row is null.
    private static Optional<long[]> mergeRawValues(List<ActiveOperand> activeOperands, SelectedPositions selectedPositions, Object output)
    {
        int nullCount = selectedPositions.size();
        int[] nullRows = new int[nullCount];
        for (int row = 0; row < nullCount; row++) {
            nullRows[row] = row;
        }

        int[] valuePositions = new int[nullCount];
        for (ActiveOperand operand : activeOperands) {
            collectValuePositions(operand.block(), selectedPositions, nullRows, nullCount, valuePositions);
            nullCount = mergeRawOperand(operand.valueBlock(), valuePositions, nullRows, nullCount, output);
            if (nullCount == 0) {
                return Optional.empty();
            }
        }

        long[] outputIsValid = Bitmap.allocateWords(selectedPositions.size(), true);
        for (int index = 0; index < nullCount; index++) {
            Bitmap.clear(outputIsValid, 0, nullRows[index]);
        }
        return Optional.of(outputIsValid);
    }

    /// Copies the values of the rows to the output, and retains the rows that are still null.
    ///
    /// This also copies the values of null positions, which the next operand overwrites or the validity hides.
    private static int mergeRawOperand(ValueBlock block, int[] valuePositions, int[] rows, int rowCount, Object output)
    {
        return switch (block) {
            case IntArrayBlock ints -> {
                int offset = ints.getRawValuesOffset();
                copyInts(ints.getRawValues(), offset, valuePositions, rows, rowCount, (int[]) output);
                yield retainNullRows(ints.getRawValueIsValid(), offset, valuePositions, rows, rowCount);
            }
            case LongArrayBlock longs -> {
                int offset = longs.getRawValuesOffset();
                copyLongs(longs.getRawValues(), offset, valuePositions, rows, rowCount, (long[]) output);
                yield retainNullRows(longs.getRawValueIsValid(), offset, valuePositions, rows, rowCount);
            }
            case Int128ArrayBlock int128s -> {
                int offset = int128s.getRawOffset();
                copyInt128s(int128s.getRawValues(), offset, valuePositions, rows, rowCount, (long[]) output);
                yield retainNullRows(int128s.getRawValueIsValid(), offset, valuePositions, rows, rowCount);
            }
            default -> throw new IllegalArgumentException("Unsupported block: " + block.getClass().getName());
        };
    }

    /// Moves the rows with a null value to the front of the rows, and returns their count.
    private static int retainNullRows(@Nullable long[] valueIsValid, int offset, int[] valuePositions, int[] rows, int rowCount)
    {
        if (valueIsValid == null) {
            return 0;
        }
        int nullCount = 0;
        for (int index = 0; index < rowCount; index++) {
            // This writes every row, because a branch on unpredictable nulls is slower
            rows[nullCount] = rows[index];
            nullCount += Bitmap.isSet(valueIsValid, offset, valuePositions[index]) ? 0 : 1;
        }
        return nullCount;
    }

    /// Finds the position of each row in the underlying value block.
    private static void collectValuePositions(Block block, SelectedPositions selectedPositions, int[] rows, int rowCount, int[] valuePositions)
    {
        if (block instanceof RunLengthEncodedBlock) {
            Arrays.fill(valuePositions, 0, rowCount, 0);
            return;
        }

        int offset = selectedPositions.getOffset();
        if (selectedPositions.isList()) {
            int[] positions = selectedPositions.getPositions();
            for (int index = 0; index < rowCount; index++) {
                valuePositions[index] = positions[offset + rows[index]];
            }
        }
        else {
            for (int index = 0; index < rowCount; index++) {
                valuePositions[index] = offset + rows[index];
            }
        }

        if (block instanceof DictionaryBlock dictionaryBlock) {
            int[] ids = dictionaryBlock.getRawIds();
            int idsOffset = dictionaryBlock.getRawIdsOffset();
            for (int index = 0; index < rowCount; index++) {
                valuePositions[index] = ids[idsOffset + valuePositions[index]];
            }
        }
    }

    private static void copyInts(int[] values, int offset, int[] valuePositions, int[] rows, int rowCount, int[] output)
    {
        for (int index = 0; index < rowCount; index++) {
            output[rows[index]] = values[offset + valuePositions[index]];
        }
    }

    private static void copyLongs(long[] values, int offset, int[] valuePositions, int[] rows, int rowCount, long[] output)
    {
        for (int index = 0; index < rowCount; index++) {
            output[rows[index]] = values[offset + valuePositions[index]];
        }
    }

    private static void copyInt128s(long[] values, int offset, int[] valuePositions, int[] rows, int rowCount, long[] output)
    {
        for (int index = 0; index < rowCount; index++) {
            int outputIndex = rows[index] * 2;
            int valueIndex = (offset + valuePositions[index]) * 2;
            output[outputIndex] = values[valueIndex];
            output[outputIndex + 1] = values[valueIndex + 1];
        }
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
