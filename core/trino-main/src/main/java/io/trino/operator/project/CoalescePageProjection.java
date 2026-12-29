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
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.Fixed12Block;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Coalesce;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.util.Bitmaps.filterUnsetBitsRange;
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

        Block first = null;
        for (int argumentIndex = 0; argumentIndex < arguments.size(); argumentIndex++) {
            Argument argument = arguments.get(argumentIndex);
            if (first == null && !argument.isInput() && !argument.constant().isNull(0)) {
                return RunLengthEncodedBlock.create(argument.constant(), positionCount);
            }
            Block block = loadOperand(argument, page);
            if (block == null) {
                continue;
            }

            if (first == null) {
                if (!block.mayHaveNull()) {
                    return selectedPositions.select(block);
                }
                NullState nullState = selectedNullState(block, selectedPositions);
                if (nullState == NullState.NONE) {
                    return selectedPositions.select(block);
                }
                if (nullState == NullState.SOME) {
                    first = block;
                }
                continue;
            }

            Block merged = mergeRawOperands(first, block, argumentIndex + 1, page, selectedPositions);
            if (merged != null) {
                return merged;
            }
            return mergeOperands(first, block, argumentIndex + 1, page, selectedPositions);
        }

        if (first == null) {
            return RunLengthEncodedBlock.create(type, null, positionCount);
        }
        return selectedPositions.select(first);
    }

    /// Returns the operand, or null if it is a null constant or run.
    ///
    /// A constant spans the whole page because the merges index by page position.
    @Nullable
    private static Block loadOperand(Argument argument, SourcePage page)
    {
        if (!argument.isInput()) {
            Block constant = argument.constant();
            if (constant.isNull(0)) {
                return null;
            }
            return RunLengthEncodedBlock.create(constant, page.getPositionCount());
        }

        Block block = page.getBlock(argument.inputChannel());
        if (block instanceof RunLengthEncodedBlock run && run.isNull(0)) {
            return null;
        }
        return block;
    }

    /// Merges the operands in raw arrays, or returns null if the type is not stored in a supported array.
    ///
    /// The caller passes the second operand, because it can return the first without a copy until it finds one that is
    /// not a null run.
    @Nullable
    private Block mergeRawOperands(Block first, Block second, int nextArgumentIndex, SourcePage page, SelectedPositions selectedPositions)
    {
        int positionCount = selectedPositions.size();
        // All operands have the same type, so their values are stored in the same way
        return switch (first.getUnderlyingValueBlock()) {
            case ByteArrayBlock _ -> {
                byte[] values = new byte[positionCount];
                Optional<long[]> valueIsValid = mergeRawValues(first, second, nextArgumentIndex, page, selectedPositions, values);
                yield new ByteArrayBlock(positionCount, valueIsValid, values);
            }
            case ShortArrayBlock _ -> {
                short[] values = new short[positionCount];
                Optional<long[]> valueIsValid = mergeRawValues(first, second, nextArgumentIndex, page, selectedPositions, values);
                yield new ShortArrayBlock(positionCount, valueIsValid, values);
            }
            case IntArrayBlock _ -> {
                int[] values = new int[positionCount];
                Optional<long[]> valueIsValid = mergeRawValues(first, second, nextArgumentIndex, page, selectedPositions, values);
                yield new IntArrayBlock(positionCount, valueIsValid, values);
            }
            case LongArrayBlock _ -> {
                long[] values = new long[positionCount];
                Optional<long[]> valueIsValid = mergeRawValues(first, second, nextArgumentIndex, page, selectedPositions, values);
                yield new LongArrayBlock(positionCount, valueIsValid, values);
            }
            case Int128ArrayBlock _ -> {
                long[] values = new long[positionCount * 2];
                Optional<long[]> valueIsValid = mergeRawValues(first, second, nextArgumentIndex, page, selectedPositions, values);
                yield new Int128ArrayBlock(positionCount, valueIsValid, values);
            }
            case Fixed12Block _ -> {
                int[] values = new int[positionCount * 3];
                Optional<long[]> valueIsValid = mergeRawValues(first, second, nextArgumentIndex, page, selectedPositions, values);
                yield new Fixed12Block(positionCount, valueIsValid, values);
            }
            default -> null;
        };
    }

    /// Merges one operand at a time, and passes only the rows that are still null to the next operand.
    /// The first operand is copied without a list of its rows.
    /// The operands after the second are loaded only while a row is still null.
    ///
    /// Returns the validity of the output, or empty if no row is null.
    private Optional<long[]> mergeRawValues(Block first, Block second, int nextArgumentIndex, SourcePage page, SelectedPositions selectedPositions, Object output)
    {
        int positionCount = selectedPositions.size();
        int[] nullRows = new int[positionCount];
        int nullCount = copyFirstOperand(first, selectedPositions, nullRows, output);
        nullCount = mergeRawOperand(second, selectedPositions, nullRows, nullCount, output);
        for (int argumentIndex = nextArgumentIndex; nullCount > 0 && argumentIndex < arguments.size(); argumentIndex++) {
            Block block = loadOperand(arguments.get(argumentIndex), page);
            if (block != null) {
                nullCount = mergeRawOperand(block, selectedPositions, nullRows, nullCount, output);
            }
        }
        if (nullCount == 0) {
            return Optional.empty();
        }

        long[] outputIsValid = Bitmap.allocateWords(positionCount, true);
        for (int index = 0; index < nullCount; index++) {
            Bitmap.clear(outputIsValid, 0, nullRows[index]);
        }
        return Optional.of(outputIsValid);
    }

    /// Copies the values of all rows to the output, collects the rows with a null value, and returns their count.
    ///
    /// The merge starts only if some selected values are null and some are not. So the operand is not a run, and its
    /// value block has a validity bitmap.
    private static int copyFirstOperand(Block first, SelectedPositions selectedPositions, int[] nullRows, Object output)
    {
        int offset = selectedPositions.getOffset();
        int length = selectedPositions.size();
        return switch (first) {
            case ValueBlock block -> {
                if (selectedPositions.isList()) {
                    yield copyRawPositions(block, selectedPositions.getPositions(), offset, length, nullRows, output);
                }
                yield copyRawRange(block, offset, length, nullRows, output);
            }
            case DictionaryBlock dictionaryBlock -> {
                ValueBlock dictionary = dictionaryBlock.getDictionary();
                int[] ids = dictionaryBlock.getRawIds();
                int idsOffset = dictionaryBlock.getRawIdsOffset();
                if (selectedPositions.isList()) {
                    int[] positions = selectedPositions.getPositions();
                    // The ids can share the array with the null rows, because all values are copied before the first
                    // null row is written, and each null row then replaces an id that was already read
                    for (int row = 0; row < length; row++) {
                        nullRows[row] = ids[idsOffset + positions[offset + row]];
                    }
                    yield copyRawPositions(dictionary, nullRows, 0, length, nullRows, output);
                }
                yield copyRawPositions(dictionary, ids, idsOffset + offset, length, nullRows, output);
            }
            case RunLengthEncodedBlock _ -> throw new IllegalArgumentException("First operand is a run");
        };
    }

    /// Copies a range of values to the start of the output, collects the rows with a null value, and returns their count.
    ///
    /// This also copies the values of null positions, like [#mergeRawOperand].
    /// The range must have a null, so the block has a validity bitmap.
    private static int copyRawRange(ValueBlock block, int position, int length, int[] nullRows, Object output)
    {
        switch (block) {
            case ByteArrayBlock bytes -> System.arraycopy(bytes.getRawValues(), bytes.getRawValuesOffset() + position, output, 0, length);
            case ShortArrayBlock shorts -> System.arraycopy(shorts.getRawValues(), shorts.getRawValuesOffset() + position, output, 0, length);
            case IntArrayBlock ints -> System.arraycopy(ints.getRawValues(), ints.getRawValuesOffset() + position, output, 0, length);
            case LongArrayBlock longs -> System.arraycopy(longs.getRawValues(), longs.getRawValuesOffset() + position, output, 0, length);
            case Int128ArrayBlock int128s -> System.arraycopy(int128s.getRawValues(), (int128s.getRawOffset() + position) * 2, output, 0, length * 2);
            case Fixed12Block fixed12s -> System.arraycopy(fixed12s.getRawValues(), (fixed12s.getRawOffset() + position) * 3, output, 0, length * 3);
            default -> throw new IllegalArgumentException("Unsupported block: " + block.getClass().getName());
        }

        Bitmap validity = block.getValidityBitmap().orElseThrow();
        // The position is part of the bit offset, so the result has output rows, which start at zero, and not block positions
        return filterUnsetBitsRange(validity.getRawWords(), validity.getRawBitOffset() + position, 0, length, nullRows);
    }

    /// Copies the values of a list of positions to the start of the output, collects the rows with a null value, and
    /// returns their count.
    ///
    /// Like [#copyRawRange], this needs a null at one of the positions.
    private static int copyRawPositions(ValueBlock block, int[] positions, int start, int length, int[] nullRows, Object output)
    {
        switch (block) {
            case ByteArrayBlock bytes -> gatherBytes(bytes.getRawValues(), bytes.getRawValuesOffset(), positions, start, length, (byte[]) output);
            case ShortArrayBlock shorts -> gatherShorts(shorts.getRawValues(), shorts.getRawValuesOffset(), positions, start, length, (short[]) output);
            case IntArrayBlock ints -> gatherInts(ints.getRawValues(), ints.getRawValuesOffset(), positions, start, length, (int[]) output);
            case LongArrayBlock longs -> gatherLongs(longs.getRawValues(), longs.getRawValuesOffset(), positions, start, length, (long[]) output);
            case Int128ArrayBlock int128s -> gatherInt128s(int128s.getRawValues(), int128s.getRawOffset(), positions, start, length, (long[]) output);
            case Fixed12Block fixed12s -> gatherFixed12s(fixed12s.getRawValues(), fixed12s.getRawOffset(), positions, start, length, (int[]) output);
            default -> throw new IllegalArgumentException("Unsupported block: " + block.getClass().getName());
        }

        Bitmap validity = block.getValidityBitmap().orElseThrow();
        return collectNullRows(validity.getRawWords(), validity.getRawBitOffset(), positions, start, length, nullRows);
    }

    /// Collects the rows with a null value at their position, and returns their count.
    private static int collectNullRows(long[] valueIsValid, int offset, int[] positions, int start, int length, int[] nullRows)
    {
        int nullCount = 0;
        for (int row = 0; row < length; row++) {
            // The positions can be the same array as the null rows, so this reads the position before it writes the row
            int bitIndex = offset + positions[start + row];
            nullRows[nullCount] = row;
            nullCount += nullBit(valueIsValid, bitIndex);
        }
        return nullCount;
    }

    /// Copies the values of the rows to the output, and retains the rows that are still null.
    ///
    /// This also copies the values of null positions, which the next operand overwrites or the validity hides.
    private static int mergeRawOperand(Block operand, SelectedPositions selectedPositions, int[] rows, int rowCount, Object output)
    {
        if (operand instanceof RunLengthEncodedBlock run) {
            // The run is not null, because loadOperand skips null runs
            fillRows(run.getUnderlyingValueBlock(), rows, rowCount, output);
            return 0;
        }

        int[] valuePositions;
        int selectionOffset;
        if (operand instanceof DictionaryBlock || selectedPositions.isList()) {
            valuePositions = collectValuePositions(operand, selectedPositions, rows, rowCount);
            selectionOffset = 0;
        }
        else {
            // The value positions are the rows plus an offset
            valuePositions = rows;
            selectionOffset = selectedPositions.getOffset();
        }
        return switch (operand.getUnderlyingValueBlock()) {
            case ByteArrayBlock bytes -> {
                int offset = bytes.getRawValuesOffset() + selectionOffset;
                copyBytes(bytes.getRawValues(), offset, valuePositions, rows, rowCount, (byte[]) output);
                yield retainNullRows(bytes.getRawValueIsValid(), offset, valuePositions, rows, rowCount);
            }
            case ShortArrayBlock shorts -> {
                int offset = shorts.getRawValuesOffset() + selectionOffset;
                copyShorts(shorts.getRawValues(), offset, valuePositions, rows, rowCount, (short[]) output);
                yield retainNullRows(shorts.getRawValueIsValid(), offset, valuePositions, rows, rowCount);
            }
            case IntArrayBlock ints -> {
                int offset = ints.getRawValuesOffset() + selectionOffset;
                copyInts(ints.getRawValues(), offset, valuePositions, rows, rowCount, (int[]) output);
                yield retainNullRows(ints.getRawValueIsValid(), offset, valuePositions, rows, rowCount);
            }
            case LongArrayBlock longs -> {
                int offset = longs.getRawValuesOffset() + selectionOffset;
                copyLongs(longs.getRawValues(), offset, valuePositions, rows, rowCount, (long[]) output);
                yield retainNullRows(longs.getRawValueIsValid(), offset, valuePositions, rows, rowCount);
            }
            case Int128ArrayBlock int128s -> {
                int offset = int128s.getRawOffset() + selectionOffset;
                copyInt128s(int128s.getRawValues(), offset, valuePositions, rows, rowCount, (long[]) output);
                yield retainNullRows(int128s.getRawValueIsValid(), offset, valuePositions, rows, rowCount);
            }
            case Fixed12Block fixed12s -> {
                int offset = fixed12s.getRawOffset() + selectionOffset;
                copyFixed12s(fixed12s.getRawValues(), offset, valuePositions, rows, rowCount, (int[]) output);
                yield retainNullRows(fixed12s.getRawValueIsValid(), offset, valuePositions, rows, rowCount);
            }
            default -> throw new IllegalArgumentException("Unsupported block: " + operand.getUnderlyingValueBlock().getClass().getName());
        };
    }

    /// Copies the first value of the block to each of the rows.
    private static void fillRows(ValueBlock block, int[] rows, int rowCount, Object output)
    {
        switch (block) {
            case ByteArrayBlock bytes -> fillBytes(bytes.getRawValues(), bytes.getRawValuesOffset(), rows, rowCount, (byte[]) output);
            case ShortArrayBlock shorts -> fillShorts(shorts.getRawValues(), shorts.getRawValuesOffset(), rows, rowCount, (short[]) output);
            case IntArrayBlock ints -> fillInts(ints.getRawValues(), ints.getRawValuesOffset(), rows, rowCount, (int[]) output);
            case LongArrayBlock longs -> fillLongs(longs.getRawValues(), longs.getRawValuesOffset(), rows, rowCount, (long[]) output);
            case Int128ArrayBlock int128s -> fillInt128s(int128s.getRawValues(), int128s.getRawOffset(), rows, rowCount, (long[]) output);
            case Fixed12Block fixed12s -> fillFixed12s(fixed12s.getRawValues(), fixed12s.getRawOffset(), rows, rowCount, (int[]) output);
            default -> throw new IllegalArgumentException("Unsupported block: " + block.getClass().getName());
        }
    }

    /// Moves the rows with a null value to the front of the rows, and returns their count.
    private static int retainNullRows(@Nullable long[] valueIsValid, int offset, int[] valuePositions, int[] rows, int rowCount)
    {
        if (valueIsValid == null) {
            return 0;
        }
        int nullCount = 0;
        for (int index = 0; index < rowCount; index++) {
            // The value positions can be the same array as the rows, because no write changes a row that is still to be read
            int bitIndex = offset + valuePositions[index];
            // This writes every row, because a branch on unpredictable nulls is slower
            rows[nullCount] = rows[index];
            nullCount += nullBit(valueIsValid, bitIndex);
        }
        return nullCount;
    }

    /// Returns 1 for a null and 0 for a value, so that callers can count nulls without a branch.
    ///
    /// The word is inverted first on purpose, because inverting the extracted bit compiled to a much slower loop on Intel.
    private static int nullBit(long[] valueIsValid, int bitIndex)
    {
        return (int) (~valueIsValid[bitIndex >>> 6] >>> bitIndex) & 1;
    }

    /// Finds the position of each row in the underlying value block.
    private static int[] collectValuePositions(Block block, SelectedPositions selectedPositions, int[] rows, int rowCount)
    {
        int[] valuePositions = new int[rowCount];
        int offset = selectedPositions.getOffset();
        if (block instanceof DictionaryBlock dictionaryBlock) {
            int[] ids = dictionaryBlock.getRawIds();
            int idsOffset = dictionaryBlock.getRawIdsOffset();
            if (selectedPositions.isList()) {
                int[] positions = selectedPositions.getPositions();
                for (int index = 0; index < rowCount; index++) {
                    valuePositions[index] = ids[idsOffset + positions[offset + rows[index]]];
                }
            }
            else {
                for (int index = 0; index < rowCount; index++) {
                    valuePositions[index] = ids[idsOffset + offset + rows[index]];
                }
            }
        }
        else {
            // The selection is a list, because a range of a flat operand uses the rows as the value positions
            int[] positions = selectedPositions.getPositions();
            for (int index = 0; index < rowCount; index++) {
                valuePositions[index] = positions[offset + rows[index]];
            }
        }
        return valuePositions;
    }

    private static void copyBytes(byte[] values, int offset, int[] valuePositions, int[] rows, int rowCount, byte[] output)
    {
        for (int index = 0; index < rowCount; index++) {
            output[rows[index]] = values[offset + valuePositions[index]];
        }
    }

    private static void copyShorts(short[] values, int offset, int[] valuePositions, int[] rows, int rowCount, short[] output)
    {
        for (int index = 0; index < rowCount; index++) {
            output[rows[index]] = values[offset + valuePositions[index]];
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

    private static void copyFixed12s(int[] values, int offset, int[] valuePositions, int[] rows, int rowCount, int[] output)
    {
        for (int index = 0; index < rowCount; index++) {
            int outputIndex = rows[index] * 3;
            int valueIndex = (offset + valuePositions[index]) * 3;
            output[outputIndex] = values[valueIndex];
            output[outputIndex + 1] = values[valueIndex + 1];
            output[outputIndex + 2] = values[valueIndex + 2];
        }
    }

    private static void gatherBytes(byte[] values, int offset, int[] positions, int start, int length, byte[] output)
    {
        for (int row = 0; row < length; row++) {
            output[row] = values[offset + positions[start + row]];
        }
    }

    private static void gatherShorts(short[] values, int offset, int[] positions, int start, int length, short[] output)
    {
        for (int row = 0; row < length; row++) {
            output[row] = values[offset + positions[start + row]];
        }
    }

    private static void gatherInts(int[] values, int offset, int[] positions, int start, int length, int[] output)
    {
        for (int row = 0; row < length; row++) {
            output[row] = values[offset + positions[start + row]];
        }
    }

    private static void gatherLongs(long[] values, int offset, int[] positions, int start, int length, long[] output)
    {
        for (int row = 0; row < length; row++) {
            output[row] = values[offset + positions[start + row]];
        }
    }

    private static void gatherInt128s(long[] values, int offset, int[] positions, int start, int length, long[] output)
    {
        for (int row = 0; row < length; row++) {
            int valueIndex = (offset + positions[start + row]) * 2;
            output[row * 2] = values[valueIndex];
            output[row * 2 + 1] = values[valueIndex + 1];
        }
    }

    private static void gatherFixed12s(int[] values, int offset, int[] positions, int start, int length, int[] output)
    {
        for (int row = 0; row < length; row++) {
            int valueIndex = (offset + positions[start + row]) * 3;
            output[row * 3] = values[valueIndex];
            output[row * 3 + 1] = values[valueIndex + 1];
            output[row * 3 + 2] = values[valueIndex + 2];
        }
    }

    private static void fillBytes(byte[] values, int offset, int[] rows, int rowCount, byte[] output)
    {
        byte value = values[offset];
        for (int index = 0; index < rowCount; index++) {
            output[rows[index]] = value;
        }
    }

    private static void fillShorts(short[] values, int offset, int[] rows, int rowCount, short[] output)
    {
        short value = values[offset];
        for (int index = 0; index < rowCount; index++) {
            output[rows[index]] = value;
        }
    }

    private static void fillInts(int[] values, int offset, int[] rows, int rowCount, int[] output)
    {
        int value = values[offset];
        for (int index = 0; index < rowCount; index++) {
            output[rows[index]] = value;
        }
    }

    private static void fillLongs(long[] values, int offset, int[] rows, int rowCount, long[] output)
    {
        long value = values[offset];
        for (int index = 0; index < rowCount; index++) {
            output[rows[index]] = value;
        }
    }

    private static void fillInt128s(long[] values, int offset, int[] rows, int rowCount, long[] output)
    {
        long first = values[offset * 2];
        long second = values[offset * 2 + 1];
        for (int index = 0; index < rowCount; index++) {
            int outputIndex = rows[index] * 2;
            output[outputIndex] = first;
            output[outputIndex + 1] = second;
        }
    }

    private static void fillFixed12s(int[] values, int offset, int[] rows, int rowCount, int[] output)
    {
        int first = values[offset * 3];
        int second = values[offset * 3 + 1];
        int third = values[offset * 3 + 2];
        for (int index = 0; index < rowCount; index++) {
            int outputIndex = rows[index] * 3;
            output[outputIndex] = first;
            output[outputIndex + 1] = second;
            output[outputIndex + 2] = third;
        }
    }

    /// Merges the operands row by row in a block builder, for types without a raw merge.
    ///
    /// Operands that fill no row are left out, except the last one. An operand is loaded only while a row is still null.
    private Block mergeOperands(Block first, Block second, int nextArgumentIndex, SourcePage page, SelectedPositions selectedPositions)
    {
        List<ActiveOperand> activeOperands = new ArrayList<>(arguments.size() - nextArgumentIndex + 2);
        activeOperands.add(new ActiveOperand(first));
        int[] unresolvedPositions = null;
        int unresolvedCount = 0;

        // The second operand is already loaded, and is the argument before the next one
        for (int argumentIndex = nextArgumentIndex - 1; argumentIndex < arguments.size(); argumentIndex++) {
            Block block = argumentIndex < nextArgumentIndex ? second : loadOperand(arguments.get(argumentIndex), page);
            if (block == null) {
                continue;
            }

            if (!block.mayHaveNull() || argumentIndex == arguments.size() - 1) {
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

        if (activeOperands.size() == 1) {
            return selectedPositions.select(first);
        }
        return buildFirstNonNull(activeOperands, selectedPositions);
    }

    private Block buildFirstNonNull(List<ActiveOperand> activeOperands, SelectedPositions selectedPositions)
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
