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

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.operator.scalar.BlockProjectionUtil.VariableWidthInput;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.ColumnarArray;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.SelectedPositions;
import jakarta.annotation.Nullable;

import java.util.Arrays;

import static io.trino.operator.scalar.BlockProjectionUtil.compactValidBitmap;
import static io.trino.operator.scalar.BlockProjectionUtil.constantSlice;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.toIntExact;

final class ConcatWsBlockProjection
{
    private ConcatWsBlockProjection() {}

    public static Block projectArgs(SelectedPositions selectedPositions, SourcePage arguments, int maxOutputLength)
    {
        int positionCount = selectedPositions.size();
        Block separatorColumn = arguments.getBlock(0);
        if (isNullRun(separatorColumn)) {
            return RunLengthEncodedBlock.create(VARCHAR, null, positionCount);
        }

        Slice constantSeparator = constantSlice(separatorColumn);
        VariableWidthInput separatorInput = constantSeparator == null ? VariableWidthInput.from(separatorColumn) : null;

        int arity = arguments.getChannelCount();
        long[] lengths = new long[positionCount];
        int[] nonNullCounts = new int[positionCount];
        long[] resultIsValid = separatorInput != null && separatorInput.valueIsValid() != null ? allocateWords(positionCount, false) : null;

        if (resultIsValid != null) {
            for (int index = 0; index < positionCount; index++) {
                int separatorPosition = separatorInput.valuePosition(separatorColumn, selectedPositions.position(index));
                if (!separatorInput.isNull(separatorPosition)) {
                    set(resultIsValid, 0, index);
                }
            }
        }

        for (int argumentIndex = 1; argumentIndex < arity; argumentIndex++) {
            Block column = arguments.getBlock(argumentIndex);
            if (isNullRun(column)) {
                continue;
            }
            if (column instanceof RunLengthEncodedBlock run) {
                int length = ((VariableWidthBlock) run.getValue()).getSliceLength(0);
                for (int index = 0; index < positionCount; index++) {
                    if (resultIsValid == null || isSet(resultIsValid, 0, index)) {
                        lengths[index] += length;
                        nonNullCounts[index]++;
                    }
                }
                continue;
            }
            VariableWidthInput argumentInput = VariableWidthInput.from(column);
            for (int index = 0; index < positionCount; index++) {
                if (resultIsValid != null && !isSet(resultIsValid, 0, index)) {
                    continue;
                }
                int valuePosition = argumentInput.valuePosition(column, selectedPositions.position(index));
                if (argumentInput.isNull(valuePosition)) {
                    continue;
                }
                lengths[index] += argumentInput.length(valuePosition);
                nonNullCounts[index]++;
            }
        }

        int[] resultOffsets = new int[positionCount + 1];
        long totalBytes = 0;
        for (int index = 0; index < positionCount; index++) {
            if (resultIsValid != null && !isSet(resultIsValid, 0, index)) {
                resultOffsets[index + 1] = resultOffsets[index];
                continue;
            }
            long rowLength = lengths[index];
            int count = nonNullCounts[index];
            if (count > 1) {
                int separatorLength;
                if (constantSeparator != null) {
                    separatorLength = constantSeparator.length();
                }
                else {
                    int separatorPosition = separatorInput.valuePosition(separatorColumn, selectedPositions.position(index));
                    separatorLength = separatorInput.length(separatorPosition);
                }
                rowLength += (long) (count - 1) * separatorLength;
            }
            if (rowLength > maxOutputLength) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Concatenated string is too large");
            }
            totalBytes += rowLength;
            if (totalBytes > Integer.MAX_VALUE) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Concatenated string is too large");
            }
            resultOffsets[index + 1] = (int) totalBytes;
        }

        byte[] output = new byte[resultOffsets[positionCount]];
        int[] writeOffsets = Arrays.copyOf(resultOffsets, positionCount);
        boolean[] hasWritten = new boolean[positionCount];

        for (int argumentIndex = 1; argumentIndex < arity; argumentIndex++) {
            Block column = arguments.getBlock(argumentIndex);
            if (isNullRun(column)) {
                continue;
            }
            Slice constantArgument = constantSlice(column);
            VariableWidthInput argumentInput = constantArgument == null ? VariableWidthInput.from(column) : null;

            for (int index = 0; index < positionCount; index++) {
                if (resultIsValid != null && !isSet(resultIsValid, 0, index)) {
                    continue;
                }
                int position = selectedPositions.position(index);
                int valuePosition = argumentInput == null ? 0 : argumentInput.valuePosition(column, position);
                if (argumentInput != null && argumentInput.isNull(valuePosition)) {
                    continue;
                }
                int outputOffset = writeOffsets[index];
                if (hasWritten[index]) {
                    if (constantSeparator != null) {
                        constantSeparator.getBytes(0, output, outputOffset, constantSeparator.length());
                        outputOffset += constantSeparator.length();
                    }
                    else {
                        int separatorPosition = separatorInput.valuePosition(separatorColumn, position);
                        int separatorLength = separatorInput.length(separatorPosition);
                        System.arraycopy(separatorInput.bytes(), separatorInput.start(separatorPosition), output, outputOffset, separatorLength);
                        outputOffset += separatorLength;
                    }
                }
                if (constantArgument != null) {
                    constantArgument.getBytes(0, output, outputOffset, constantArgument.length());
                    outputOffset += constantArgument.length();
                }
                else {
                    int length = argumentInput.length(valuePosition);
                    System.arraycopy(argumentInput.bytes(), argumentInput.start(valuePosition), output, outputOffset, length);
                    outputOffset += length;
                }
                writeOffsets[index] = outputOffset;
                hasWritten[index] = true;
            }
        }

        return new VariableWidthBlock(positionCount, Slices.wrappedBuffer(output), resultOffsets, compactValidBitmap(resultIsValid, positionCount));
    }

    public static Block projectArray(SelectedPositions selectedPositions, Block separatorColumn, Block arrayColumn, int maxOutputLength)
    {
        return joinArray(selectedPositions, arrayColumn, separatorColumn, null, maxOutputLength, true);
    }

    public static Block joinVarcharArray(
            SelectedPositions selectedPositions,
            Block arrayColumn,
            Block delimiterColumn,
            @Nullable Block nullReplacementColumn)
    {
        return joinArray(selectedPositions, arrayColumn, delimiterColumn, nullReplacementColumn, Integer.MAX_VALUE, false);
    }

    private static Block joinArray(
            SelectedPositions selectedPositions,
            Block arrayColumn,
            Block separatorColumn,
            @Nullable Block nullReplacementColumn,
            int maxOutputLength,
            boolean failWithInvalidArgumentOnOverflow)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(arrayColumn) || isNullRun(separatorColumn) || isNullRun(nullReplacementColumn)) {
            return RunLengthEncodedBlock.create(VARCHAR, null, positionCount);
        }

        ColumnarArray arrays = ColumnarArray.toColumnarArray(arrayColumn.getUnderlyingValueBlock());
        Block elements = arrays.getElementsBlock();
        VariableWidthInput elementInput = VariableWidthInput.from(elements);
        byte[] elementBytes = elementInput.bytes();

        Slice constantSeparator = constantSlice(separatorColumn);
        VariableWidthInput separatorInput = constantSeparator == null ? VariableWidthInput.from(separatorColumn) : null;

        Slice constantNullReplacement = constantSlice(nullReplacementColumn);
        VariableWidthInput nullReplacementInput = nullReplacementColumn != null && constantNullReplacement == null
                ? VariableWidthInput.from(nullReplacementColumn)
                : null;

        int[] resultOffsets = new int[positionCount + 1];
        boolean hasNulls = arrays.mayHaveNull()
                || (separatorInput != null && separatorInput.valueIsValid() != null)
                || (nullReplacementInput != null && nullReplacementInput.valueIsValid() != null);
        long[] resultIsValid = hasNulls ? allocateWords(positionCount, false) : null;
        long totalBytes = 0;

        for (int index = 0; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            int arrayPosition = arrayColumn.getUnderlyingValuePosition(position);
            int separatorPosition = separatorInput == null ? 0 : separatorInput.valuePosition(separatorColumn, position);
            int nullReplacementPosition = nullReplacementInput == null ? 0 : nullReplacementInput.valuePosition(nullReplacementColumn, position);
            if (arrays.isNull(arrayPosition)
                    || (separatorInput != null && separatorInput.isNull(separatorPosition))
                    || (nullReplacementInput != null && nullReplacementInput.isNull(nullReplacementPosition))) {
                resultOffsets[index + 1] = (int) totalBytes;
                continue;
            }
            if (resultIsValid != null) {
                set(resultIsValid, 0, index);
            }
            int separatorLength = constantSeparator != null ? constantSeparator.length() : separatorInput.length(separatorPosition);
            int nullReplacementLength;
            if (nullReplacementColumn == null) {
                nullReplacementLength = -1;
            }
            else if (constantNullReplacement != null) {
                nullReplacementLength = constantNullReplacement.length();
            }
            else {
                nullReplacementLength = nullReplacementInput.length(nullReplacementPosition);
            }

            int start = arrays.getOffset(arrayPosition);
            int end = start + arrays.getLength(arrayPosition);
            long rowLength = 0;
            boolean hasElement = false;
            for (int elementIndex = start; elementIndex < end; elementIndex++) {
                int elementPosition = elementInput.valuePosition(elements, elementIndex);
                int pieceLength;
                if (elementInput.isNull(elementPosition)) {
                    if (nullReplacementLength < 0) {
                        continue;
                    }
                    pieceLength = nullReplacementLength;
                }
                else {
                    pieceLength = elementInput.length(elementPosition);
                }
                if (hasElement) {
                    rowLength += separatorLength;
                }
                rowLength += pieceLength;
                hasElement = true;
                if (rowLength > maxOutputLength) {
                    if (failWithInvalidArgumentOnOverflow) {
                        throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Concatenated string is too large");
                    }
                    throw new ArithmeticException("integer overflow");
                }
            }
            totalBytes += rowLength;
            if (totalBytes > Integer.MAX_VALUE) {
                if (failWithInvalidArgumentOnOverflow) {
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Concatenated string is too large");
                }
                throw new ArithmeticException("integer overflow");
            }
            resultOffsets[index + 1] = toIntExact(totalBytes);
        }

        byte[] output = new byte[resultOffsets[positionCount]];
        for (int index = 0; index < positionCount; index++) {
            if (resultOffsets[index + 1] == resultOffsets[index]) {
                continue;
            }
            int position = selectedPositions.position(index);
            int arrayPosition = arrayColumn.getUnderlyingValuePosition(position);
            int separatorPosition = separatorInput == null ? 0 : separatorInput.valuePosition(separatorColumn, position);
            int separatorStart = separatorInput == null ? 0 : separatorInput.start(separatorPosition);
            int separatorLength = constantSeparator != null ? constantSeparator.length() : separatorInput.length(separatorPosition);
            int nullReplacementPosition = nullReplacementInput == null ? 0 : nullReplacementInput.valuePosition(nullReplacementColumn, position);
            int nullReplacementStart = nullReplacementInput == null ? 0 : nullReplacementInput.start(nullReplacementPosition);
            int nullReplacementLength;
            if (nullReplacementColumn == null) {
                nullReplacementLength = -1;
            }
            else if (constantNullReplacement != null) {
                nullReplacementLength = constantNullReplacement.length();
            }
            else {
                nullReplacementLength = nullReplacementInput.length(nullReplacementPosition);
            }

            int start = arrays.getOffset(arrayPosition);
            int end = start + arrays.getLength(arrayPosition);
            int outputOffset = resultOffsets[index];
            boolean hasElement = false;
            for (int elementIndex = start; elementIndex < end; elementIndex++) {
                int elementPosition = elementInput.valuePosition(elements, elementIndex);
                boolean elementIsNull = elementInput.isNull(elementPosition);
                if (elementIsNull && nullReplacementLength < 0) {
                    continue;
                }
                if (hasElement && separatorLength > 0) {
                    if (constantSeparator != null) {
                        constantSeparator.getBytes(0, output, outputOffset, separatorLength);
                    }
                    else {
                        System.arraycopy(separatorInput.bytes(), separatorStart, output, outputOffset, separatorLength);
                    }
                    outputOffset += separatorLength;
                }
                if (elementIsNull) {
                    if (nullReplacementLength > 0) {
                        if (constantNullReplacement != null) {
                            constantNullReplacement.getBytes(0, output, outputOffset, nullReplacementLength);
                        }
                        else {
                            System.arraycopy(nullReplacementInput.bytes(), nullReplacementStart, output, outputOffset, nullReplacementLength);
                        }
                        outputOffset += nullReplacementLength;
                    }
                }
                else {
                    int elementLength = elementInput.length(elementPosition);
                    System.arraycopy(elementBytes, elementInput.start(elementPosition), output, outputOffset, elementLength);
                    outputOffset += elementLength;
                }
                hasElement = true;
            }
        }

        return new VariableWidthBlock(positionCount, Slices.wrappedBuffer(output), resultOffsets, compactValidBitmap(resultIsValid, positionCount));
    }
}
