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
import io.trino.operator.scalar.BlockProjectionUtil.VariableWidthInput;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.function.SelectedPositions;
import io.trino.type.CodePoints;
import jakarta.annotation.Nullable;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.operator.scalar.BlockProjectionUtil.buildSlicePartsBlock;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.CodePointsType.CODE_POINTS;
import static java.lang.Math.addExact;

final class TrimBlockProjection
{
    private TrimBlockProjection() {}

    public static Block project(SelectedPositions selectedPositions, Block column, Trim trim)
    {
        return project(selectedPositions, column, null, trim);
    }

    public static Block project(SelectedPositions selectedPositions, Block column, @Nullable Block codePointsColumn, Trim trim)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(column) || isNullRun(codePointsColumn)) {
            return RunLengthEncodedBlock.create(VARCHAR, null, positionCount);
        }
        if (positionCount == 0) {
            return selectedPositions.select(column);
        }

        // A per-row character set arrives as CAST(varchar AS CodePoints) and is not dispatched columnar,
        // so codePointsColumn is always a constant (either RLE or a single-position ValueBlock)
        int[] constantCodePoints = null;
        if (codePointsColumn != null) {
            checkArgument(
                    codePointsColumn instanceof RunLengthEncodedBlock || codePointsColumn.getPositionCount() == 1,
                    "codePointsColumn must be constant");
            if (codePointsColumn.isNull(0)) {
                return RunLengthEncodedBlock.create(VARCHAR, null, positionCount);
            }
            constantCodePoints = ((CodePoints) CODE_POINTS.getObject(codePointsColumn, 0)).codePoints();
        }

        // Read the values under a dictionary or a run, so only the selected values are resolved
        VariableWidthInput input = VariableWidthInput.from(column);
        byte[] bytes = input.bytes();

        // A trimmed value is a part of its value, so only the start of each trimmed value in the bytes of the values
        // is recorded first, and the trimmed values are copied to a single buffer after their total length is known
        int[] trimmedStarts = new int[positionCount];
        int[] resultOffsets = new int[positionCount + 1];
        long[] resultIsValid = input.valueIsValid() != null ? allocateWords(positionCount, false) : null;
        boolean changed = false;
        for (int index = 0; index < positionCount; index++) {
            int valuePosition = input.valuePosition(column, selectedPositions.position(index));
            if (input.isNull(valuePosition)) {
                resultOffsets[index + 1] = resultOffsets[index];
                continue;
            }
            if (resultIsValid != null) {
                set(resultIsValid, 0, index);
            }

            int valueStart = input.start(valuePosition);
            int valueLength = input.length(valuePosition);
            Slice trimmedValue;
            if (constantCodePoints == null) {
                // The switch stays in the loop, as the trim is a constant of the query
                trimmedValue = switch (trim) {
                    case BOTH -> SliceUtf8.trim(bytes, valueStart, valueLength);
                    case LEFT -> SliceUtf8.leftTrim(bytes, valueStart, valueLength);
                    case RIGHT -> SliceUtf8.rightTrim(bytes, valueStart, valueLength);
                };
            }
            else {
                trimmedValue = switch (trim) {
                    case BOTH -> SliceUtf8.trim(bytes, valueStart, valueLength, constantCodePoints);
                    case LEFT -> SliceUtf8.leftTrim(bytes, valueStart, valueLength, constantCodePoints);
                    case RIGHT -> SliceUtf8.rightTrim(bytes, valueStart, valueLength, constantCodePoints);
                };
            }
            changed |= trimmedValue.length() != valueLength;
            trimmedStarts[index] = trimmedValue.byteArrayOffset();
            resultOffsets[index + 1] = addExact(resultOffsets[index], trimmedValue.length());
        }

        // No value changed, so the input is returned without a copy
        if (!changed) {
            return selectedPositions.select(column);
        }

        return buildSlicePartsBlock(bytes, trimmedStarts, resultOffsets, resultIsValid, positionCount);
    }

    enum Trim
    {
        BOTH,
        LEFT,
        RIGHT,
    }
}
