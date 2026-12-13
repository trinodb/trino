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
import io.trino.operator.scalar.BlockProjectionUtil.VariableWidthInput;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.function.SelectedPositions;
import jakarta.annotation.Nullable;

import static com.google.common.math.LongMath.saturatedAdd;
import static io.airlift.slice.SliceUtf8.countCodePoints;
import static io.airlift.slice.SliceUtf8.isAscii;
import static io.trino.operator.scalar.BlockProjectionUtil.compactValidBitmap;
import static io.trino.operator.scalar.BlockProjectionUtil.constantSlice;
import static io.trino.operator.scalar.BlockProjectionUtil.isNonNullRun;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.operator.scalar.StringFunctions.validateOverlayStart;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.clear;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.addExact;
import static java.lang.Math.max;

final class OverlayBlockProjection
{
    private OverlayBlockProjection() {}

    public static Block project(SelectedPositions selectedPositions, Block sourceColumn, Block replacementColumn, Block startColumn, @Nullable Block lengthColumn)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(sourceColumn) || isNullRun(replacementColumn) || isNullRun(startColumn) || isNullRun(lengthColumn)) {
            return RunLengthEncodedBlock.create(VARCHAR, null, positionCount);
        }

        VariableWidthInput input = VariableWidthInput.from(sourceColumn);
        byte[] sourceBytes = input.bytes();

        Slice constantReplacement = constantSlice(replacementColumn);
        long constantReplacementCodePoints = constantReplacement != null && lengthColumn == null ? countCodePoints(constantReplacement) : 0;
        boolean constantStart = isNonNullRun(startColumn);
        long constantStartValue = constantStart ? BIGINT.getLong(startColumn, 0) : 0;
        boolean constantLength = isNonNullRun(lengthColumn);
        long constantLengthValue = constantLength ? BIGINT.getLong(lengthColumn, 0) : 0;

        int[] prefixStarts = new int[positionCount];
        int[] prefixLengths = new int[positionCount];
        int[] suffixStarts = new int[positionCount];
        int[] suffixLengths = new int[positionCount];
        int[] resultOffsets = new int[positionCount + 1];
        long[] resultIsValid = input.valueIsValid() != null
                || (constantReplacement == null && replacementColumn.mayHaveNull())
                || (!constantStart && startColumn.mayHaveNull())
                || (lengthColumn != null && !constantLength && lengthColumn.mayHaveNull())
                ? allocateWords(positionCount, true)
                : null;

        int totalBytes = 0;
        for (int index = 0; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            int sourcePosition = input.valuePosition(sourceColumn, position);
            if (input.isNull(sourcePosition)
                    || (constantReplacement == null && replacementColumn.isNull(position))
                    || (!constantStart && startColumn.isNull(position))
                    || (lengthColumn != null && !constantLength && lengthColumn.isNull(position))) {
                clear(resultIsValid, 0, index);
                resultOffsets[index + 1] = totalBytes;
                continue;
            }

            long start = constantStart ? constantStartValue : BIGINT.getLong(startColumn, position);
            validateOverlayStart(start);
            Slice replacement = constantReplacement != null ? constantReplacement : VARCHAR.getSlice(replacementColumn, position);
            long length;
            if (lengthColumn == null) {
                length = constantReplacement != null ? constantReplacementCodePoints : countCodePoints(replacement);
            }
            else if (constantLength) {
                length = constantLengthValue;
            }
            else {
                length = BIGINT.getLong(lengthColumn, position);
            }

            int sourceStart = input.start(sourcePosition);
            int sourceLength = input.length(sourcePosition);
            int prefixLength;
            int suffixStart;
            int suffixLength;
            if (isAscii(sourceBytes, sourceStart, sourceLength)) {
                prefixLength = (int) Math.min(start - 1, sourceLength);
                long suffixIndex = saturatedAdd(start, max(0, length)) - 1;
                if (suffixIndex < sourceLength) {
                    suffixStart = sourceStart + (int) suffixIndex;
                    suffixLength = sourceLength - (int) suffixIndex;
                }
                else {
                    suffixStart = sourceStart;
                    suffixLength = 0;
                }
                prefixStarts[index] = sourceStart;
            }
            else {
                Slice source = Slices.wrappedBuffer(sourceBytes, sourceStart, sourceLength);
                Slice prefix = StringFunctions.substring(source, 1, start - 1);
                Slice suffix = StringFunctions.substring(source, saturatedAdd(start, max(0, length)));
                prefixStarts[index] = prefix.byteArrayOffset();
                prefixLength = prefix.length();
                suffixStart = suffix.byteArrayOffset();
                suffixLength = suffix.length();
            }

            prefixLengths[index] = prefixLength;
            suffixStarts[index] = suffixStart;
            suffixLengths[index] = suffixLength;
            totalBytes = addExact(totalBytes, addExact(addExact(prefixLength, replacement.length()), suffixLength));
            resultOffsets[index + 1] = totalBytes;
        }

        byte[] result = new byte[totalBytes];
        for (int index = 0; index < positionCount; index++) {
            if (resultIsValid != null && !isSet(resultIsValid, 0, index)) {
                continue;
            }
            int outputOffset = resultOffsets[index];
            int prefixLength = prefixLengths[index];
            if (prefixLength > 0) {
                System.arraycopy(sourceBytes, prefixStarts[index], result, outputOffset, prefixLength);
                outputOffset += prefixLength;
            }
            Slice replacement = constantReplacement != null ? constantReplacement : VARCHAR.getSlice(replacementColumn, selectedPositions.position(index));
            if (replacement.length() > 0) {
                replacement.getBytes(0, result, outputOffset, replacement.length());
                outputOffset += replacement.length();
            }
            int suffixLength = suffixLengths[index];
            if (suffixLength > 0) {
                System.arraycopy(sourceBytes, suffixStarts[index], result, outputOffset, suffixLength);
            }
        }

        return new VariableWidthBlock(positionCount, Slices.wrappedBuffer(result), resultOffsets, compactValidBitmap(resultIsValid, positionCount));
    }
}
