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
import io.trino.operator.scalar.BlockProjectionUtil.VariableWidthInput;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.function.SelectedPositions;

import static io.trino.operator.scalar.BlockProjectionUtil.compactValidBitmap;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.addExact;
import static java.nio.charset.StandardCharsets.US_ASCII;

final class Base64BlockProjection
{
    private static final byte[] STANDARD_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/".getBytes(US_ASCII);
    private static final byte[] URL_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_".getBytes(US_ASCII);

    private Base64BlockProjection() {}

    public static Block toBase64(SelectedPositions selectedPositions, Block column)
    {
        return encode(selectedPositions, column, STANDARD_ALPHABET);
    }

    public static Block toBase64Url(SelectedPositions selectedPositions, Block column)
    {
        return encode(selectedPositions, column, URL_ALPHABET);
    }

    private static Block encode(SelectedPositions selectedPositions, Block column, byte[] alphabet)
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
            int encodedLength = Math.multiplyExact((input.length(valuePosition) + 2) / 3, 4);
            totalBytes = addExact(totalBytes, encodedLength);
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
            encodeBase64(bytes, input.start(valuePosition), input.length(valuePosition), result, outputOffset, alphabet);
        }

        return new VariableWidthBlock(positionCount, Slices.wrappedBuffer(result), resultOffsets, compactValidBitmap(resultIsValid, positionCount));
    }

    private static void encodeBase64(byte[] source, int sourceOffset, int length, byte[] destination, int destinationOffset, byte[] alphabet)
    {
        int sourceEnd = sourceOffset + length;
        int sourcePosition = sourceOffset;
        int destinationPosition = destinationOffset;
        int alignedEnd = sourceOffset + (length / 3) * 3;
        while (sourcePosition < alignedEnd) {
            int bits = ((source[sourcePosition++] & 0xFF) << 16) | ((source[sourcePosition++] & 0xFF) << 8) | (source[sourcePosition++] & 0xFF);
            destination[destinationPosition++] = alphabet[(bits >>> 18) & 0x3F];
            destination[destinationPosition++] = alphabet[(bits >>> 12) & 0x3F];
            destination[destinationPosition++] = alphabet[(bits >>> 6) & 0x3F];
            destination[destinationPosition++] = alphabet[bits & 0x3F];
        }
        if (sourcePosition < sourceEnd) {
            int firstByte = source[sourcePosition++] & 0xFF;
            destination[destinationPosition++] = alphabet[firstByte >> 2];
            if (sourcePosition == sourceEnd) {
                destination[destinationPosition++] = alphabet[(firstByte << 4) & 0x3F];
                destination[destinationPosition++] = '=';
                destination[destinationPosition] = '=';
            }
            else {
                int secondByte = source[sourcePosition] & 0xFF;
                destination[destinationPosition++] = alphabet[((firstByte << 4) & 0x3F) | (secondByte >> 4)];
                destination[destinationPosition++] = alphabet[(secondByte << 2) & 0x3F];
                destination[destinationPosition] = '=';
            }
        }
    }
}
