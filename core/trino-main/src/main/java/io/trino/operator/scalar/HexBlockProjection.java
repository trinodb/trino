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

import io.airlift.slice.Slices;
import io.trino.operator.scalar.BlockProjectionUtil.VariableWidthBuffer;
import io.trino.operator.scalar.BlockProjectionUtil.VariableWidthInput;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.function.SelectedPositions;

import static io.trino.operator.scalar.BlockProjectionUtil.compactValidBitmap;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.operator.scalar.VarbinaryFunctions.decodeHex;
import static io.trino.operator.scalar.VarbinaryFunctions.decodeHexLength;
import static io.trino.operator.scalar.VarbinaryFunctions.encodeHex;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.addExact;

final class HexBlockProjection
{
    private HexBlockProjection() {}

    public static Block toHex(SelectedPositions selectedPositions, Block column)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(column)) {
            return RunLengthEncodedBlock.create(VARCHAR, null, positionCount);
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
            totalBytes = addExact(totalBytes, Math.multiplyExact(input.length(valuePosition), 2));
            resultOffsets[index + 1] = totalBytes;
        }

        byte[] bytes = input.bytes();
        byte[] result = new byte[totalBytes];
        for (int index = 0; index < positionCount; index++) {
            int outputOffset = resultOffsets[index];
            if (outputOffset == resultOffsets[index + 1]) {
                continue;
            }
            int valuePosition = valuePositions[index];
            encodeHex(bytes, input.start(valuePosition), result, outputOffset, input.length(valuePosition));
        }

        return new VariableWidthBlock(positionCount, Slices.wrappedBuffer(result), resultOffsets, compactValidBitmap(resultIsValid, positionCount));
    }

    public static Block fromHex(SelectedPositions selectedPositions, Block column)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(column)) {
            return RunLengthEncodedBlock.create(VARBINARY, null, positionCount);
        }

        VariableWidthInput input = VariableWidthInput.from(column);
        byte[] bytes = input.bytes();
        long[] resultIsValid = input.valueIsValid() == null ? null : allocateWords(positionCount, false);
        VariableWidthBuffer buffer = new VariableWidthBuffer(positionCount, (long) positionCount * 16);

        // Validate length and decode row by row so error precedence matches scalar from_hex
        for (int index = 0; index < positionCount; index++) {
            int valuePosition = input.valuePosition(column, selectedPositions.position(index));
            if (input.isNull(valuePosition)) {
                buffer.finishEntry();
                continue;
            }
            if (resultIsValid != null) {
                set(resultIsValid, 0, index);
            }
            int outputLength = decodeHexLength(input.length(valuePosition));
            byte[] result = buffer.ensureWritable(outputLength);
            decodeHex(bytes, input.start(valuePosition), result, buffer.size(), outputLength);
            buffer.advance(outputLength);
            buffer.finishEntry();
        }

        return buffer.build(resultIsValid);
    }
}
