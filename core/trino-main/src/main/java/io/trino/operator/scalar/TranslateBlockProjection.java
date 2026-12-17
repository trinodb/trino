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
import io.trino.operator.scalar.BlockProjectionUtil.VariableWidthBuffer;
import io.trino.operator.scalar.BlockProjectionUtil.VariableWidthInput;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.function.SelectedPositions;
import it.unimi.dsi.fastutil.ints.Int2IntOpenHashMap;

import java.util.Arrays;

import static io.airlift.slice.SliceUtf8.isAscii;
import static io.airlift.slice.SliceUtf8.setCodePointAt;
import static io.trino.operator.scalar.BlockProjectionUtil.constantSlice;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.operator.scalar.StringFunctions.TRANSLATE_DELETED;
import static io.trino.operator.scalar.StringFunctions.TRANSLATE_UNCHANGED;
import static io.trino.operator.scalar.StringFunctions.translateWithMap;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.clear;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.type.VarcharType.VARCHAR;

final class TranslateBlockProjection
{
    private TranslateBlockProjection() {}

    public static Block project(SelectedPositions selectedPositions, Block column, Block fromColumn, Block toColumn)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(column) || isNullRun(fromColumn) || isNullRun(toColumn)) {
            return RunLengthEncodedBlock.create(VARCHAR, null, positionCount);
        }

        VariableWidthInput input = VariableWidthInput.from(column);
        byte[] bytes = input.bytes();

        Slice constantFrom = constantSlice(fromColumn);
        Slice constantTo = constantSlice(toColumn);
        boolean constantMapping = constantFrom != null && constantTo != null;
        if (constantMapping && constantFrom.length() == 0) {
            return selectedPositions.select(column);
        }

        // Build constant translation tables lazily on the first non-null selected row so all-null selections do not fail
        int[] asciiMap = null;
        Int2IntOpenHashMap fullMap = null;
        boolean asciiOnlyOutput = true;

        int[] valuePositions = new int[positionCount];
        boolean[] nonAsciiValues = null;
        long[] resultIsValid = input.valueIsValid() == null ? null : allocateWords(positionCount, true);
        boolean changed = false;
        long inputLength = 0;

        for (int index = 0; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            int valuePosition = input.valuePosition(column, position);
            valuePositions[index] = valuePosition;
            if (input.isNull(valuePosition)) {
                clear(resultIsValid, 0, index);
                continue;
            }
            if ((constantFrom == null && fromColumn.isNull(position)) || (constantTo == null && toColumn.isNull(position))) {
                if (resultIsValid == null) {
                    resultIsValid = allocateWords(positionCount, true);
                }
                clear(resultIsValid, 0, index);
                changed = true;
                continue;
            }

            if (constantMapping && asciiMap == null) {
                int[] fromCodePoints = StringFunctions.castToCodePoints(constantFrom);
                int[] toCodePoints = StringFunctions.castToCodePoints(constantTo);
                asciiMap = new int[128];
                Arrays.fill(asciiMap, TRANSLATE_UNCHANGED);
                fullMap = new Int2IntOpenHashMap(fromCodePoints.length);
                fullMap.defaultReturnValue(TRANSLATE_UNCHANGED);
                for (int i = 0; i < fromCodePoints.length; i++) {
                    int fromCodePoint = fromCodePoints[i];
                    int toCodePoint = i < toCodePoints.length ? toCodePoints[i] : TRANSLATE_DELETED;
                    if (fullMap.putIfAbsent(fromCodePoint, toCodePoint) == TRANSLATE_UNCHANGED) {
                        if (fromCodePoint < 128) {
                            asciiMap[fromCodePoint] = toCodePoint;
                            if (toCodePoint >= 128) {
                                asciiOnlyOutput = false;
                            }
                        }
                    }
                }
            }

            int start = input.start(valuePosition);
            int length = input.length(valuePosition);
            int end = start + length;
            inputLength += length;
            if (!constantMapping) {
                changed = true;
            }
            else if (!isAscii(bytes, start, length)) {
                if (nonAsciiValues == null) {
                    nonAsciiValues = new boolean[positionCount];
                }
                nonAsciiValues[index] = true;
                changed = true;
            }
            else if (!changed) {
                for (int offset = start; offset < end; offset++) {
                    if (asciiMap[bytes[offset]] != TRANSLATE_UNCHANGED) {
                        changed = true;
                        break;
                    }
                }
            }
        }

        if (!changed) {
            return selectedPositions.select(column);
        }

        VariableWidthBuffer buffer = new VariableWidthBuffer(positionCount, inputLength);
        for (int index = 0; index < positionCount; index++) {
            if (resultIsValid == null || isSet(resultIsValid, 0, index)) {
                int valuePosition = valuePositions[index];
                int valueStart = input.start(valuePosition);
                int valueLength = input.length(valuePosition);
                if (!constantMapping) {
                    int position = selectedPositions.position(index);
                    Slice value = Slices.wrappedBuffer(bytes, valueStart, valueLength);
                    Slice from = constantFrom != null ? constantFrom : VARCHAR.getSlice(fromColumn, position);
                    Slice to = constantTo != null ? constantTo : VARCHAR.getSlice(toColumn, position);
                    buffer.appendSlice(StringFunctions.translate(value, from, to));
                }
                else if (nonAsciiValues != null && nonAsciiValues[index]) {
                    buffer.appendSlice(translateWithMap(Slices.wrappedBuffer(bytes, valueStart, valueLength), fullMap));
                }
                else if (asciiOnlyOutput) {
                    byte[] result = buffer.ensureWritable(valueLength);
                    int outputOffset = buffer.size();
                    for (int offset = valueStart; offset < valueStart + valueLength; offset++) {
                        int valueByte = bytes[offset];
                        int mapped = asciiMap[valueByte];
                        if (mapped == TRANSLATE_UNCHANGED) {
                            result[outputOffset++] = (byte) valueByte;
                        }
                        else if (mapped != TRANSLATE_DELETED) {
                            result[outputOffset++] = (byte) mapped;
                        }
                    }
                    buffer.advance(outputOffset - buffer.size());
                }
                else {
                    // Each ASCII byte maps to at most one UTF-8 code point (<= 4 bytes), so reserve once per value
                    byte[] result = buffer.ensureWritable(valueLength * 4L);
                    int outputOffset = buffer.size();
                    for (int offset = valueStart; offset < valueStart + valueLength; offset++) {
                        int valueByte = bytes[offset];
                        int mapped = asciiMap[valueByte];
                        if (mapped == TRANSLATE_UNCHANGED) {
                            result[outputOffset++] = (byte) valueByte;
                        }
                        else if (mapped != TRANSLATE_DELETED) {
                            outputOffset += setCodePointAt(mapped, result, 0, result.length, outputOffset);
                        }
                    }
                    buffer.advance(outputOffset - buffer.size());
                }
            }
            buffer.finishEntry();
        }
        return buffer.build(resultIsValid);
    }
}
