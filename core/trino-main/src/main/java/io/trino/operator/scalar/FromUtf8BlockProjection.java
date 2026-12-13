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
import jakarta.annotation.Nullable;

import java.util.OptionalInt;

import static io.airlift.slice.SliceUtf8.isAscii;
import static io.trino.operator.scalar.BlockProjectionUtil.constantSlice;
import static io.trino.operator.scalar.BlockProjectionUtil.isNonNullRun;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.operator.scalar.StringFunctions.parseFromUtf8CodePointReplacement;
import static io.trino.operator.scalar.StringFunctions.parseFromUtf8StringReplacement;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.clear;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;

final class FromUtf8BlockProjection
{
    private FromUtf8BlockProjection() {}

    public static Block project(SelectedPositions selectedPositions, Block column)
    {
        return project(selectedPositions, column, null, false);
    }

    public static Block projectWithStringReplacement(SelectedPositions selectedPositions, Block column, Block replacement)
    {
        return project(selectedPositions, column, replacement, false);
    }

    public static Block projectWithCodePointReplacement(SelectedPositions selectedPositions, Block column, Block replacement)
    {
        return project(selectedPositions, column, replacement, true);
    }

    private static Block project(SelectedPositions selectedPositions, Block column, @Nullable Block replacement, boolean codePointReplacement)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(column) || isNullRun(replacement)) {
            return RunLengthEncodedBlock.create(VARCHAR, null, positionCount);
        }

        VariableWidthInput input = VariableWidthInput.from(column);
        byte[] bytes = input.bytes();

        boolean constantReplacement = isNonNullRun(replacement);
        // Parse the constant replacement lazily on the first non-null selected row so all-null selections do not fail
        OptionalInt parsedConstantReplacement = null;
        Slice constantStringReplacement = !codePointReplacement && constantReplacement ? constantSlice(replacement) : null;
        long constantCodePoint = codePointReplacement && constantReplacement ? BIGINT.getLong(replacement, 0) : 0;

        int[] valuePositions = new int[positionCount];
        boolean[] nonAsciiValues = null;
        long[] resultIsValid = input.valueIsValid() == null ? null : allocateWords(positionCount, true);
        boolean nullified = false;
        long inputLength = 0;

        for (int index = 0; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            int valuePosition = input.valuePosition(column, position);
            valuePositions[index] = valuePosition;
            if (input.isNull(valuePosition)) {
                clear(resultIsValid, 0, index);
                continue;
            }
            if (replacement != null && !constantReplacement && replacement.isNull(position)) {
                if (resultIsValid == null) {
                    resultIsValid = allocateWords(positionCount, true);
                }
                clear(resultIsValid, 0, index);
                nullified = true;
                continue;
            }

            if (replacement != null) {
                if (constantReplacement) {
                    if (parsedConstantReplacement == null) {
                        parsedConstantReplacement = codePointReplacement
                                ? parseFromUtf8CodePointReplacement(constantCodePoint)
                                : parseFromUtf8StringReplacement(constantStringReplacement);
                    }
                }
                else {
                    // Validate non-constant replacement for every non-null selected row even when the input is ASCII
                    if (codePointReplacement) {
                        parseFromUtf8CodePointReplacement(BIGINT.getLong(replacement, position));
                    }
                    else {
                        parseFromUtf8StringReplacement(VARCHAR.getSlice(replacement, position));
                    }
                }
            }

            int start = input.start(valuePosition);
            int length = input.length(valuePosition);
            inputLength += length;
            if (!isAscii(bytes, start, length)) {
                if (nonAsciiValues == null) {
                    nonAsciiValues = new boolean[positionCount];
                }
                nonAsciiValues[index] = true;
            }
        }

        // Pure ASCII values are valid UTF-8, so return the input without copying when no row became null
        if (nonAsciiValues == null && !nullified) {
            return selectedPositions.select(column);
        }

        VariableWidthBuffer buffer = new VariableWidthBuffer(positionCount, inputLength);
        for (int index = 0; index < positionCount; index++) {
            if (resultIsValid == null || isSet(resultIsValid, 0, index)) {
                int valuePosition = valuePositions[index];
                int valueStart = input.start(valuePosition);
                int valueLength = input.length(valuePosition);
                if (nonAsciiValues != null && nonAsciiValues[index]) {
                    Slice fixed;
                    if (replacement == null) {
                        fixed = SliceUtf8.fixInvalidUtf8(bytes, valueStart, valueLength);
                    }
                    else if (constantReplacement) {
                        fixed = SliceUtf8.fixInvalidUtf8(bytes, valueStart, valueLength, parsedConstantReplacement);
                    }
                    else {
                        int position = selectedPositions.position(index);
                        OptionalInt replacementCodePoint = codePointReplacement
                                ? parseFromUtf8CodePointReplacement(BIGINT.getLong(replacement, position))
                                : parseFromUtf8StringReplacement(VARCHAR.getSlice(replacement, position));
                        fixed = SliceUtf8.fixInvalidUtf8(bytes, valueStart, valueLength, replacementCodePoint);
                    }
                    buffer.appendSlice(fixed);
                }
                else {
                    buffer.appendBytes(bytes, valueStart, valueLength);
                }
            }
            buffer.finishEntry();
        }
        return buffer.build(resultIsValid);
    }
}
