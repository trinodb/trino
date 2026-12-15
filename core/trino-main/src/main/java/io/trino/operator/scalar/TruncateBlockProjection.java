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
import io.trino.spi.block.Block;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.function.SelectedPositions;

import static io.trino.operator.scalar.BlockProjectionUtil.buildSlicePartsBlock;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.type.Chars.byteCountWithoutTrailingSpace;
import static io.trino.spi.type.Varchars.byteCount;
import static java.lang.Math.addExact;

final class TruncateBlockProjection
{
    private TruncateBlockProjection() {}

    public static Block project(SelectedPositions selectedPositions, Block column, int maxLength, Mode mode)
    {
        // Read the values under a dictionary or a run, so only the selected values are resolved
        VariableWidthBlock values = (VariableWidthBlock) column.getUnderlyingValueBlock();
        int[] offsets = values.getRawOffsets();
        int arrayBase = values.getRawArrayBase();
        long[] valueIsValid = values.getRawValueIsValid();
        Slice slice = values.getRawSlice();
        byte[] bytes = slice.byteArray();
        int bytesOffset = slice.byteArrayOffset();

        // A truncated value is a prefix of its value, so record each value's start and length first
        // and defer copying to a new buffer until at least one value actually changes
        int positionCount = selectedPositions.size();
        int[] valueStarts = new int[positionCount];
        int[] resultOffsets = new int[positionCount + 1];
        long[] resultIsValid = valueIsValid == null ? null : allocateWords(positionCount, false);
        boolean modified = false;
        for (int index = 0; index < positionCount; index++) {
            int valuePosition = arrayBase + column.getUnderlyingValuePosition(selectedPositions.position(index));
            if (valueIsValid != null) {
                if (!isSet(valueIsValid, 0, valuePosition)) {
                    resultOffsets[index + 1] = resultOffsets[index];
                    continue;
                }
                set(resultIsValid, 0, index);
            }

            int valueStart = offsets[valuePosition];
            int valueLength = offsets[valuePosition + 1] - valueStart;
            // The switch stays in the loop, as the mode is a constant of the query
            int newLength = switch (mode) {
                case TRUNCATE -> byteCount(slice, valueStart, valueLength, maxLength);
                case TRIM_TRAILING_SPACES -> byteCountWithoutTrailingSpace(slice, valueStart, valueLength, maxLength);
            };
            modified |= newLength != valueLength;
            valueStarts[index] = bytesOffset + valueStart;
            resultOffsets[index + 1] = addExact(resultOffsets[index], newLength);
        }

        // No value changed, so the input is returned without a copy
        if (!modified) {
            return selectedPositions.select(column);
        }

        return buildSlicePartsBlock(bytes, valueStarts, resultOffsets, resultIsValid, positionCount);
    }

    enum Mode
    {
        TRUNCATE,
        TRIM_TRAILING_SPACES,
    }
}
