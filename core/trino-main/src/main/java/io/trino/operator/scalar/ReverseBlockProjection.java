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
import io.airlift.slice.Slices;
import io.trino.operator.scalar.BlockProjectionUtil.VariableWidthInput;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.function.SelectedPositions;

import static io.airlift.slice.SliceUtf8.isAscii;
import static io.trino.operator.scalar.BlockProjectionUtil.compactValidBitmap;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.addExact;

final class ReverseBlockProjection
{
    private ReverseBlockProjection() {}

    public static Block reverseVarchar(SelectedPositions selectedPositions, Block column)
    {
        return project(selectedPositions, column, true);
    }

    public static Block reverseVarbinary(SelectedPositions selectedPositions, Block column)
    {
        return project(selectedPositions, column, false);
    }

    private static Block project(SelectedPositions selectedPositions, Block column, boolean utf8)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(column)) {
            return RunLengthEncodedBlock.create(utf8 ? VARCHAR : VARBINARY, null, positionCount);
        }

        VariableWidthInput input = VariableWidthInput.from(column);
        int[] valuePositions = new int[positionCount];
        int[] resultOffsets = new int[positionCount + 1];
        long[] resultIsValid = input.valueIsValid() == null ? null : allocateWords(positionCount, false);
        int totalBytes = 0;

        for (int index = 0; index < positionCount; index++) {
            int valuePosition = input.valuePosition(column, selectedPositions.position(index));
            valuePositions[index] = valuePosition;
            if (input.isNull(valuePosition)) {
                resultOffsets[index + 1] = totalBytes;
                continue;
            }
            if (resultIsValid != null) {
                set(resultIsValid, 0, index);
            }
            totalBytes = addExact(totalBytes, input.length(valuePosition));
            resultOffsets[index + 1] = totalBytes;
        }

        byte[] bytes = input.bytes();
        byte[] result = new byte[totalBytes];
        for (int index = 0; index < positionCount; index++) {
            int outputStart = resultOffsets[index];
            int length = resultOffsets[index + 1] - outputStart;
            if (length == 0) {
                continue;
            }
            int sourceStart = input.start(valuePositions[index]);
            if (!utf8 || isAscii(bytes, sourceStart, length)) {
                for (int i = 0; i < length; i++) {
                    result[outputStart + i] = bytes[sourceStart + length - 1 - i];
                }
            }
            else {
                Slice reversed = SliceUtf8.reverse(bytes, sourceStart, length);
                reversed.getBytes(0, result, outputStart, length);
            }
        }

        return new VariableWidthBlock(positionCount, Slices.wrappedBuffer(result), resultOffsets, compactValidBitmap(resultIsValid, positionCount));
    }
}
