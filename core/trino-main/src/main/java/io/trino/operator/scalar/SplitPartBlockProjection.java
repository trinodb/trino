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
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.function.SelectedPositions;

import static io.trino.operator.scalar.BlockProjectionUtil.MAX_INITIAL_RESULT_SIZE;
import static io.trino.operator.scalar.BlockProjectionUtil.buildVariableWidthBlock;
import static io.trino.operator.scalar.BlockProjectionUtil.compactValidBitmap;
import static io.trino.operator.scalar.BlockProjectionUtil.constantSlice;
import static io.trino.operator.scalar.BlockProjectionUtil.ensureCapacity;
import static io.trino.operator.scalar.BlockProjectionUtil.indexOfByte;
import static io.trino.operator.scalar.BlockProjectionUtil.indexOfBytes;
import static io.trino.operator.scalar.BlockProjectionUtil.isNonNullRun;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.clear;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.util.Failures.checkCondition;
import static java.lang.Math.addExact;
import static java.lang.Math.toIntExact;

final class SplitPartBlockProjection
{
    private SplitPartBlockProjection() {}

    public static Block project(SelectedPositions selectedPositions, Block column, Block delimiters, Block indexes)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(column) || isNullRun(delimiters) || isNullRun(indexes)) {
            return RunLengthEncodedBlock.create(VARCHAR, null, positionCount);
        }

        // Read the values under a dictionary or a run, so only the selected values are resolved
        VariableWidthBlock values = (VariableWidthBlock) column.getUnderlyingValueBlock();
        Slice constantDelimiter = constantSlice(delimiters);
        boolean indexIsConstant = isNonNullRun(indexes);
        long constantIndex = indexIsConstant ? BIGINT.getLong(indexes, 0) : 0;

        if (constantDelimiter != null && constantDelimiter.length() == 1 && indexIsConstant && constantIndex > 0) {
            return projectSingleByteDelimiter(
                    selectedPositions,
                    column,
                    values,
                    constantDelimiter.byteArray()[constantDelimiter.byteArrayOffset()],
                    constantIndex);
        }

        return projectGeneral(selectedPositions, column, values, delimiters, indexes, constantDelimiter, indexIsConstant, constantIndex);
    }

    private static Block projectSingleByteDelimiter(
            SelectedPositions selectedPositions,
            Block column,
            VariableWidthBlock values,
            byte delimiter,
            long splitIndex)
    {
        int positionCount = selectedPositions.size();
        int[] offsets = values.getRawOffsets();
        int arrayBase = values.getRawArrayBase();
        long[] valueIsValid = values.getRawValueIsValid();
        Slice slice = values.getRawSlice();
        byte[] bytes = slice.byteArray();
        int bytesOffset = slice.byteArrayOffset();

        int[] resultOffsets = new int[positionCount + 1];
        long[] resultIsValid = null;
        byte[] result = new byte[toIntExact(Math.min(Math.max((long) positionCount * 8, 16), MAX_INITIAL_RESULT_SIZE))];
        int size = 0;

        for (int index = 0; index < positionCount; index++) {
            int valuePosition = arrayBase + column.getUnderlyingValuePosition(selectedPositions.position(index));
            if (valueIsValid != null && !isSet(valueIsValid, 0, valuePosition)) {
                if (resultIsValid == null) {
                    resultIsValid = allocateWords(positionCount, true);
                }
                clear(resultIsValid, 0, index);
                resultOffsets[index + 1] = size;
                continue;
            }

            int valueStart = bytesOffset + offsets[valuePosition];
            int valueEnd = bytesOffset + offsets[valuePosition + 1];
            int matchCount = 0;
            int partStart = valueStart;
            int partEnd = -1;
            for (int cursor = valueStart; cursor < valueEnd; cursor++) {
                if (bytes[cursor] == delimiter) {
                    if (++matchCount == splitIndex) {
                        partEnd = cursor;
                        break;
                    }
                    partStart = cursor + 1;
                }
            }
            if (partEnd < 0) {
                if (matchCount != splitIndex - 1) {
                    if (resultIsValid == null) {
                        resultIsValid = allocateWords(positionCount, true);
                    }
                    clear(resultIsValid, 0, index);
                    resultOffsets[index + 1] = size;
                    continue;
                }
                partEnd = valueEnd;
            }

            int partLength = partEnd - partStart;
            if (partLength > 0) {
                result = ensureCapacity(result, (long) size + partLength);
                if (partLength <= 16) {
                    for (int i = 0; i < partLength; i++) {
                        result[size + i] = bytes[partStart + i];
                    }
                }
                else {
                    System.arraycopy(bytes, partStart, result, size, partLength);
                }
                size += partLength;
            }
            resultOffsets[index + 1] = size;
        }

        return buildVariableWidthBlock(result, size, resultOffsets, resultIsValid, positionCount);
    }

    private static Block projectGeneral(
            SelectedPositions selectedPositions,
            Block column,
            VariableWidthBlock values,
            Block delimiters,
            Block indexes,
            Slice constantDelimiter,
            boolean indexIsConstant,
            long constantIndex)
    {
        int positionCount = selectedPositions.size();
        int[] offsets = values.getRawOffsets();
        int arrayBase = values.getRawArrayBase();
        long[] valueIsValid = values.getRawValueIsValid();
        Slice slice = values.getRawSlice();
        byte[] bytes = slice.byteArray();
        int bytesOffset = slice.byteArrayOffset();

        byte[] constantDelimiterBytes = constantDelimiter != null ? constantDelimiter.byteArray() : null;
        int constantDelimiterOffset = constantDelimiter != null ? constantDelimiter.byteArrayOffset() : 0;
        int constantDelimiterLength = constantDelimiter != null ? constantDelimiter.length() : 0;

        int[] resultOffsets = new int[positionCount + 1];
        long[] resultIsValid = null;
        byte[] result = null;
        int size = 0;

        for (int index = 0; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            int valuePosition = arrayBase + column.getUnderlyingValuePosition(position);
            if ((valueIsValid != null && !isSet(valueIsValid, 0, valuePosition))
                    || (constantDelimiter == null && delimiters.isNull(position))
                    || (!indexIsConstant && indexes.isNull(position))) {
                if (resultIsValid == null) {
                    resultIsValid = allocateWords(positionCount, true);
                }
                clear(resultIsValid, 0, index);
                resultOffsets[index + 1] = size;
                continue;
            }

            long splitIndex = indexIsConstant ? constantIndex : BIGINT.getLong(indexes, position);
            checkCondition(splitIndex > 0, INVALID_FUNCTION_ARGUMENT, "Index must be greater than zero");

            int valueStart = bytesOffset + offsets[valuePosition];
            int valueEnd = bytesOffset + offsets[valuePosition + 1];

            byte[] delimiterBytes;
            int delimiterOffset;
            int delimiterLength;
            Slice delimiterSlice = constantDelimiter;
            if (constantDelimiter != null) {
                delimiterBytes = constantDelimiterBytes;
                delimiterOffset = constantDelimiterOffset;
                delimiterLength = constantDelimiterLength;
            }
            else {
                delimiterSlice = VARCHAR.getSlice(delimiters, position);
                delimiterBytes = delimiterSlice.byteArray();
                delimiterOffset = delimiterSlice.byteArrayOffset();
                delimiterLength = delimiterSlice.length();
            }

            int partStart = -1;
            int partEnd = -1;
            if (delimiterLength == 0) {
                Slice part = StringFunctions.splitPart(Slices.wrappedBuffer(bytes, valueStart, valueEnd - valueStart), delimiterSlice, splitIndex);
                if (part != null) {
                    partStart = part.byteArrayOffset();
                    partEnd = partStart + part.length();
                }
            }
            else if (delimiterLength == 1) {
                byte target = delimiterBytes[delimiterOffset];
                int matchCount = 0;
                int previous = valueStart;
                while (previous < valueEnd) {
                    int match = indexOfByte(bytes, previous, valueEnd, target);
                    if (match < 0) {
                        break;
                    }
                    if (++matchCount == splitIndex) {
                        partStart = previous;
                        partEnd = match;
                        break;
                    }
                    previous = match + 1;
                }
                if (partStart < 0 && matchCount == splitIndex - 1) {
                    partStart = previous;
                    partEnd = valueEnd;
                }
            }
            else {
                int matchCount = 0;
                int previous = valueStart;
                while (previous < valueEnd) {
                    int match = indexOfBytes(bytes, previous, valueEnd, delimiterBytes, delimiterOffset, delimiterLength);
                    if (match < 0) {
                        break;
                    }
                    if (++matchCount == splitIndex) {
                        partStart = previous;
                        partEnd = match;
                        break;
                    }
                    previous = match + delimiterLength;
                }
                if (partStart < 0 && matchCount == splitIndex - 1) {
                    partStart = previous;
                    partEnd = valueEnd;
                }
            }

            if (partStart < 0) {
                if (resultIsValid == null) {
                    resultIsValid = allocateWords(positionCount, true);
                }
                clear(resultIsValid, 0, index);
                resultOffsets[index + 1] = size;
                continue;
            }

            int partLength = partEnd - partStart;
            if (partLength > 0) {
                if (result == null) {
                    long estimatedSize = (long) positionCount * ((long) partLength + (partLength >> 2) + 4);
                    result = new byte[toIntExact(Math.max(Math.min(estimatedSize, MAX_INITIAL_RESULT_SIZE), partLength))];
                }
                else {
                    result = ensureCapacity(result, (long) size + partLength);
                }
                System.arraycopy(bytes, partStart, result, size, partLength);
                size = addExact(size, partLength);
            }
            resultOffsets[index + 1] = size;
        }

        if (result == null) {
            return new VariableWidthBlock(positionCount, Slices.EMPTY_SLICE, resultOffsets, compactValidBitmap(resultIsValid, positionCount));
        }
        return buildVariableWidthBlock(result, size, resultOffsets, resultIsValid, positionCount);
    }
}
