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

import io.airlift.slice.SliceUtf8;
import io.trino.operator.scalar.BlockProjectionUtil.VariableWidthInput;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.function.SelectedPositions;

import static io.trino.operator.scalar.BlockProjectionUtil.compactValidBitmap;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.copyBits;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.type.BigintType.BIGINT;

final class LengthBlockProjection
{
    private LengthBlockProjection() {}

    public static Block byteLength(SelectedPositions selectedPositions, Block column)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(column)) {
            return RunLengthEncodedBlock.create(BIGINT, null, positionCount);
        }

        VariableWidthInput input = VariableWidthInput.from(column);
        int[] offsets = input.offsets();
        long[] valueIsValid = input.valueIsValid();

        long[] lengths = new long[positionCount];
        long[] resultIsValid = valueIsValid == null ? null : allocateWords(positionCount, false);
        if (column instanceof VariableWidthBlock && !selectedPositions.isList()) {
            int start = input.arrayBase() + selectedPositions.offset();
            for (int index = 0; index < positionCount; index++) {
                lengths[index] = offsets[start + index + 1] - offsets[start + index];
            }
            if (resultIsValid != null) {
                copyBits(valueIsValid, start, resultIsValid, 0, positionCount);
            }
        }
        else {
            for (int index = 0; index < positionCount; index++) {
                int valuePosition = input.valuePosition(column, selectedPositions.position(index));
                lengths[index] = input.length(valuePosition);
                if (resultIsValid != null && !input.isNull(valuePosition)) {
                    set(resultIsValid, 0, index);
                }
            }
        }
        return new LongArrayBlock(positionCount, compactValidBitmap(resultIsValid, positionCount), lengths);
    }

    public static Block codePointLength(SelectedPositions selectedPositions, Block column)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(column)) {
            return RunLengthEncodedBlock.create(BIGINT, null, positionCount);
        }

        VariableWidthInput input = VariableWidthInput.from(column);
        byte[] bytes = input.bytes();
        long[] lengths = new long[positionCount];
        long[] resultIsValid = input.valueIsValid() == null ? null : allocateWords(positionCount, false);
        for (int index = 0; index < positionCount; index++) {
            int valuePosition = input.valuePosition(column, selectedPositions.position(index));
            if (input.isNull(valuePosition)) {
                continue;
            }
            if (resultIsValid != null) {
                set(resultIsValid, 0, index);
            }
            lengths[index] = SliceUtf8.countCodePoints(bytes, input.start(valuePosition), input.length(valuePosition));
        }
        return new LongArrayBlock(positionCount, compactValidBitmap(resultIsValid, positionCount), lengths);
    }
}
