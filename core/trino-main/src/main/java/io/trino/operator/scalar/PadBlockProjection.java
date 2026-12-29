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
import io.airlift.slice.SliceUtf8;
import io.trino.operator.scalar.BlockProjectionUtil.VariableWidthBuffer;
import io.trino.operator.scalar.BlockProjectionUtil.VariableWidthInput;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.function.SelectedPositions;

import java.util.Arrays;

import static io.airlift.slice.SliceUtf8.countCodePoints;
import static io.airlift.slice.SliceUtf8.isAscii;
import static io.airlift.slice.SliceUtf8.lengthOfCodePointSafe;
import static io.trino.operator.scalar.BlockProjectionUtil.constantSlice;
import static io.trino.operator.scalar.BlockProjectionUtil.isNonNullRun;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.clear;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.util.Failures.checkCondition;

final class PadBlockProjection
{
    private PadBlockProjection() {}

    public static Block lpadVarchar(SelectedPositions selectedPositions, Block column, Block lengthColumn, Block padColumn)
    {
        return project(selectedPositions, column, lengthColumn, padColumn, true, true);
    }

    public static Block rpadVarchar(SelectedPositions selectedPositions, Block column, Block lengthColumn, Block padColumn)
    {
        return project(selectedPositions, column, lengthColumn, padColumn, false, true);
    }

    public static Block lpadVarbinary(SelectedPositions selectedPositions, Block column, Block lengthColumn, Block padColumn)
    {
        return project(selectedPositions, column, lengthColumn, padColumn, true, false);
    }

    public static Block rpadVarbinary(SelectedPositions selectedPositions, Block column, Block lengthColumn, Block padColumn)
    {
        return project(selectedPositions, column, lengthColumn, padColumn, false, false);
    }

    private static Block project(SelectedPositions selectedPositions, Block column, Block lengthColumn, Block padColumn, boolean left, boolean utf8)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(column) || isNullRun(lengthColumn) || isNullRun(padColumn)) {
            return RunLengthEncodedBlock.create(utf8 ? VARCHAR : VARBINARY, null, positionCount);
        }

        VariableWidthInput input = VariableWidthInput.from(column);
        byte[] bytes = input.bytes();

        boolean constantLength = isNonNullRun(lengthColumn);
        long constantLengthValue = constantLength ? BIGINT.getLong(lengthColumn, 0) : 0;
        Slice constantPad = constantSlice(padColumn);
        boolean constantPadIsAscii = constantPad != null && (!utf8 || isAscii(constantPad));
        int[] constantPadPrefixBytes = null;
        if (utf8 && constantPad != null && !constantPadIsAscii && constantPad.length() > 0) {
            constantPadPrefixBytes = codePointPrefixByteLengths(constantPad);
        }

        int[] valuePositions = new int[positionCount];
        int[] textLengths = new int[positionCount];
        int[] targetLengths = new int[positionCount];
        long[] resultIsValid = input.valueIsValid() == null ? null : allocateWords(positionCount, true);
        boolean changed = false;
        long totalEstimated = 0;

        for (int index = 0; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            int valuePosition = input.valuePosition(column, position);
            valuePositions[index] = valuePosition;
            if (input.isNull(valuePosition)) {
                clear(resultIsValid, 0, index);
                continue;
            }
            if ((!constantLength && lengthColumn.isNull(position)) || (constantPad == null && padColumn.isNull(position))) {
                if (resultIsValid == null) {
                    resultIsValid = allocateWords(positionCount, true);
                }
                clear(resultIsValid, 0, index);
                changed = true;
                continue;
            }

            long targetLength = constantLength ? constantLengthValue : BIGINT.getLong(lengthColumn, position);
            Slice padSlice = constantPad != null ? constantPad : VARCHAR.getSlice(padColumn, position);
            if (utf8) {
                StringFunctions.validatePadArguments(targetLength, padSlice);
            }
            else {
                VarbinaryFunctions.validatePadArguments(targetLength, padSlice);
            }

            int valueStart = input.start(valuePosition);
            int valueLength = input.length(valuePosition);
            int textLength = utf8 ? countCodePoints(bytes, valueStart, valueLength) : valueLength;
            textLengths[index] = textLength;
            targetLengths[index] = (int) targetLength;
            if (textLength != targetLength) {
                changed = true;
            }
            totalEstimated += Math.max(valueLength, targetLength);
        }

        if (!changed) {
            return selectedPositions.select(column);
        }

        VariableWidthBuffer buffer = new VariableWidthBuffer(positionCount, totalEstimated);
        for (int index = 0; index < positionCount; index++) {
            if (resultIsValid == null || isSet(resultIsValid, 0, index)) {
                int valuePosition = valuePositions[index];
                int valueStart = input.start(valuePosition);
                int valueLength = input.length(valuePosition);
                int textLength = textLengths[index];
                int targetLength = targetLengths[index];

                if (textLength == targetLength) {
                    buffer.appendBytes(bytes, valueStart, valueLength);
                }
                else if (textLength > targetLength) {
                    if (!utf8 || textLength == valueLength) {
                        buffer.appendBytes(bytes, valueStart, targetLength);
                    }
                    else {
                        buffer.appendSlice(SliceUtf8.substring(bytes, valueStart, valueLength, 0, targetLength));
                    }
                }
                else {
                    int padNeeded = targetLength - textLength;
                    Slice padSlice = constantPad != null ? constantPad : VARCHAR.getSlice(padColumn, selectedPositions.position(index));
                    boolean padAscii = constantPad != null ? constantPadIsAscii : (!utf8 || isAscii(padSlice));
                    long padByteLength;
                    if (padAscii) {
                        padByteLength = padNeeded;
                    }
                    else {
                        int[] prefixBytes = constantPadPrefixBytes != null ? constantPadPrefixBytes : codePointPrefixByteLengths(padSlice);
                        int padCodePointCount = prefixBytes.length - 1;
                        padByteLength = (long) (padNeeded / padCodePointCount) * prefixBytes[padCodePointCount] + prefixBytes[padNeeded % padCodePointCount];
                    }

                    checkCondition(valueLength + padByteLength <= Integer.MAX_VALUE, INVALID_FUNCTION_ARGUMENT, "Padded string is too large");
                    int padBytes = (int) padByteLength;
                    int rowBytes = (int) (valueLength + padByteLength);
                    byte[] result = buffer.ensureWritable(rowBytes);
                    int size = buffer.size();
                    int textDestination = left ? size + padBytes : size;
                    int padDestination = left ? size : size + valueLength;
                    System.arraycopy(bytes, valueStart, result, textDestination, valueLength);
                    fillPadBytes(result, padDestination, padBytes, padSlice);
                    buffer.advance(rowBytes);
                }
            }
            buffer.finishEntry();
        }
        return buffer.build(resultIsValid);
    }

    private static void fillPadBytes(byte[] destination, int offset, int length, Slice pad)
    {
        int padLength = pad.length();
        if (padLength == 1) {
            Arrays.fill(destination, offset, offset + length, pad.getByte(0));
            return;
        }
        int position = offset;
        int end = offset + length;
        while (position + padLength <= end) {
            pad.getBytes(0, destination, position, padLength);
            position += padLength;
        }
        if (position < end) {
            pad.getBytes(0, destination, position, end - position);
        }
    }

    private static int[] codePointPrefixByteLengths(Slice slice)
    {
        int codePointCount = countCodePoints(slice);
        int[] prefixBytes = new int[codePointCount + 1];
        int sliceLength = slice.length();
        int prefixLength = 0;
        int codePointIndex = 0;
        for (int byteOffset = 0; byteOffset < sliceLength && codePointIndex < codePointCount; byteOffset++) {
            // Skip stray continuation bytes to match countCodePoints / offsetOfCodePoint in scalar pad
            if ((slice.getByte(byteOffset) & 0xC0) != 0x80) {
                prefixLength += lengthOfCodePointSafe(slice, byteOffset);
                prefixBytes[++codePointIndex] = prefixLength;
            }
        }
        return prefixBytes;
    }
}
