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
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.function.SelectedPositions;
import io.trino.spi.type.Type;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import jakarta.annotation.Nullable;

import static io.trino.operator.scalar.BlockProjectionUtil.buildSlicePartsBlock;
import static io.trino.operator.scalar.BlockProjectionUtil.compactValidBitmap;
import static io.trino.operator.scalar.BlockProjectionUtil.constantSlice;
import static io.trino.operator.scalar.BlockProjectionUtil.isNonNullRun;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.operator.scalar.StringFunctions.validateSplitArguments;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.addExact;

final class SplitBlockProjection
{
    private SplitBlockProjection() {}

    public static Block project(Type returnType, SelectedPositions selectedPositions, Block column, Block delimiters, @Nullable Block limits)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(column) || isNullRun(delimiters) || isNullRun(limits)) {
            return RunLengthEncodedBlock.create(returnType, null, positionCount);
        }

        VariableWidthInput input = VariableWidthInput.from(column);
        byte[] bytes = input.bytes();

        Slice constantDelimiter = constantSlice(delimiters);
        boolean constantLimit = isNonNullRun(limits);
        long constantLimitValue = constantLimit ? BIGINT.getLong(limits, 0) : 0;

        int[] arrayOffsets = new int[positionCount + 1];
        long[] resultIsValid = input.valueIsValid() != null
                || (constantDelimiter == null && delimiters.mayHaveNull())
                || (limits != null && !constantLimit && limits.mayHaveNull())
                ? allocateWords(positionCount, false)
                : null;
        IntArrayList partStarts = new IntArrayList(positionCount * 2);
        IntArrayList elementOffsets = new IntArrayList(positionCount * 2 + 1);
        elementOffsets.add(0);
        int totalBytes = 0;

        for (int index = 0; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            int valuePosition = input.valuePosition(column, position);
            if (input.isNull(valuePosition)
                    || (constantDelimiter == null && delimiters.isNull(position))
                    || (limits != null && !constantLimit && limits.isNull(position))) {
                arrayOffsets[index + 1] = arrayOffsets[index];
                continue;
            }
            if (resultIsValid != null) {
                set(resultIsValid, 0, index);
            }

            Slice delimiter = constantDelimiter != null ? constantDelimiter : VARCHAR.getSlice(delimiters, position);
            int valueStart = input.start(valuePosition);
            int valueLength = input.length(valuePosition);
            long limit;
            if (limits == null) {
                limit = (long) valueLength + 1;
            }
            else if (constantLimit) {
                limit = constantLimitValue;
            }
            else {
                limit = BIGINT.getLong(limits, position);
            }
            validateSplitArguments(limit, delimiter);

            int maxParts = (int) limit;
            int parts = 0;
            int partStart = 0;
            if (delimiter.length() == 1) {
                byte delimiterByte = delimiter.getByte(0);
                for (int i = 0; i < valueLength && parts + 1 < maxParts; i++) {
                    if (bytes[valueStart + i] == delimiterByte) {
                        int partLength = i - partStart;
                        partStarts.add(valueStart + partStart);
                        totalBytes = addExact(totalBytes, partLength);
                        elementOffsets.add(totalBytes);
                        parts++;
                        partStart = i + 1;
                    }
                }
            }
            else {
                Slice value = Slices.wrappedBuffer(bytes, valueStart, valueLength);
                int delimiterLength = delimiter.length();
                while (parts + 1 < maxParts && partStart < valueLength) {
                    int splitIndex = value.indexOf(delimiter, partStart);
                    if (splitIndex < 0) {
                        break;
                    }
                    int partLength = splitIndex - partStart;
                    partStarts.add(valueStart + partStart);
                    totalBytes = addExact(totalBytes, partLength);
                    elementOffsets.add(totalBytes);
                    parts++;
                    partStart = splitIndex + delimiterLength;
                }
            }
            int lastLength = valueLength - partStart;
            partStarts.add(valueStart + partStart);
            totalBytes = addExact(totalBytes, lastLength);
            elementOffsets.add(totalBytes);
            arrayOffsets[index + 1] = partStarts.size();
        }

        Block elements = buildSlicePartsBlock(bytes, partStarts.elements(), elementOffsets.toIntArray(), null, partStarts.size());
        return ArrayBlock.fromElementBlock(positionCount, compactValidBitmap(resultIsValid, positionCount), arrayOffsets, elements);
    }
}
