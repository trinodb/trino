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

import com.google.common.primitives.Ints;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.operator.scalar.BlockProjectionUtil.VariableWidthInput;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.function.SelectedPositions;
import jakarta.annotation.Nullable;

import static io.airlift.slice.SliceUtf8.isAscii;
import static io.trino.operator.scalar.BlockProjectionUtil.buildSlicePartsBlock;
import static io.trino.operator.scalar.BlockProjectionUtil.isNonNullRun;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.operator.scalar.VarbinaryFunctions.byteSubstringRange;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.clear;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.addExact;

final class SubstringBlockProjection
{
    private SubstringBlockProjection() {}

    /// Selects the substring of each selected value. The length is null when the substring extends to the end of the value.
    public static Block project(SelectedPositions selectedPositions, Block column, Block start, @Nullable Block length)
    {
        return project(selectedPositions, column, start, length, true);
    }

    public static Block projectVarbinary(SelectedPositions selectedPositions, Block column, Block start, @Nullable Block length)
    {
        return project(selectedPositions, column, start, length, false);
    }

    private static Block project(SelectedPositions selectedPositions, Block column, Block start, @Nullable Block length, boolean utf8)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(column) || isNullRun(start) || isNullRun(length)) {
            return RunLengthEncodedBlock.create(utf8 ? VARCHAR : VARBINARY, null, positionCount);
        }

        // Read the values under a dictionary or a run, so only the selected values are resolved
        VariableWidthInput input = VariableWidthInput.from(column);
        byte[] bytes = input.bytes();

        // Read constant arguments once, so only the values are read at each position
        boolean startIsConstant = isNonNullRun(start);
        long constantStart = startIsConstant ? BIGINT.getLong(start, 0) : 0;
        boolean lengthIsConstant = isNonNullRun(length);
        long constantLength = lengthIsConstant ? BIGINT.getLong(length, 0) : 0;

        // A substring is a part of its value, so only the start of each substring in the bytes of the values is
        // recorded first, and the substrings are copied to a single buffer after their total length is known
        int[] substringStarts = new int[positionCount];
        int[] resultOffsets = new int[positionCount + 1];
        long[] resultIsValid = null;
        if (input.valueIsValid() != null || (!startIsConstant && start.mayHaveNull()) || (length != null && !lengthIsConstant && length.mayHaveNull())) {
            resultIsValid = allocateWords(positionCount, true);
        }

        for (int index = 0; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            int valuePosition = input.valuePosition(column, position);
            if (input.isNull(valuePosition)
                    || (!startIsConstant && start.isNull(position))
                    || (length != null && !lengthIsConstant && length.isNull(position))) {
                clear(resultIsValid, 0, index);
                resultOffsets[index + 1] = resultOffsets[index];
                continue;
            }

            int valueStart = input.start(valuePosition);
            int valueLength = input.length(valuePosition);
            long startValue = startIsConstant ? constantStart : BIGINT.getLong(start, position);
            long lengthValue;
            if (length == null) {
                lengthValue = (long) valueLength - startValue + 1;
            }
            else if (lengthIsConstant) {
                lengthValue = constantLength;
            }
            else {
                lengthValue = BIGINT.getLong(length, position);
            }

            if (!utf8 || canUseAsciiFastPath(bytes, valueStart, valueLength, startValue, length == null, lengthValue)) {
                long range = byteSubstringRange(valueLength, startValue, lengthValue);
                int substringOffset = (int) (range >>> 32);
                int substringLength = (int) range;
                substringStarts[index] = valueStart + substringOffset;
                resultOffsets[index + 1] = addExact(resultOffsets[index], substringLength);
            }
            else {
                Slice value = Slices.wrappedBuffer(bytes, valueStart, valueLength);
                Slice substring = length == null
                        ? StringFunctions.substring(value, startValue)
                        : StringFunctions.substring(value, startValue, lengthValue);
                substringStarts[index] = substring.byteArrayOffset();
                resultOffsets[index + 1] = addExact(resultOffsets[index], substring.length());
            }
        }

        return buildSlicePartsBlock(bytes, substringStarts, resultOffsets, resultIsValid, positionCount);
    }

    private static boolean canUseAsciiFastPath(byte[] bytes, int valueStart, int valueLength, long startValue, boolean toEnd, long lengthValue)
    {
        if (startValue == 0 || valueLength == 0 || (!toEnd && lengthValue <= 0)) {
            return true;
        }
        if (startValue < 0) {
            return isAscii(bytes, valueStart, valueLength);
        }
        int startIndex = Ints.saturatedCast(startValue) - 1;
        if (startIndex >= valueLength) {
            return true;
        }
        int asciiPrefixLength;
        if (toEnd) {
            // Check through startIndex so the starting byte itself cannot be a stray UTF-8 continuation byte
            asciiPrefixLength = Math.min(valueLength, startIndex + 1);
        }
        else {
            // Include the byte at startIndex + length when present so a trailing UTF-8 continuation byte falls back to scalar offsetOfCodePoint
            asciiPrefixLength = (int) Math.min((long) startIndex + Ints.saturatedCast(lengthValue) + 1, valueLength);
        }
        return isAscii(bytes, valueStart, asciiPrefixLength);
    }
}
