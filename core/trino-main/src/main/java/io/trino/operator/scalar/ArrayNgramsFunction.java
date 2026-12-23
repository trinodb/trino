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

import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.ColumnarArray;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.function.ColumnarScalar;
import io.trino.spi.function.Description;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SelectedPositions;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.Type;

import java.util.Optional;

import static io.trino.operator.scalar.BlockProjectionUtil.compactValidBitmap;
import static io.trino.operator.scalar.BlockProjectionUtil.isNonNullRun;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.type.StandardTypes.INTEGER;
import static io.trino.util.Failures.checkCondition;
import static java.lang.Math.addExact;
import static java.lang.Math.min;
import static java.lang.StrictMath.toIntExact;

@ScalarFunction("ngrams")
@Description("Return N-grams for the input")
public final class ArrayNgramsFunction
{
    // the result holds one position id per element in an int array, so this bounds that array at about 4 MB,
    // in line with the 4 MB result budget the repeat function applies
    private static final int MAX_RESULT_ELEMENTS = 1_000_000;

    private ArrayNgramsFunction() {}

    @ColumnarScalar
    @TypeParameter("T")
    @SqlType("array(array(T))")
    public static Block ngramsColumnar(
            @TypeParameter("array(array(T))") Type returnType,
            SelectedPositions selectedPositions,
            @SqlType("array(T)") Block arrayColumn,
            @SqlType(StandardTypes.INTEGER) Block nColumn)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(arrayColumn) || isNullRun(nColumn)) {
            return RunLengthEncodedBlock.create(returnType, null, positionCount);
        }

        ColumnarArray arrays = ColumnarArray.toColumnarArray(arrayColumn.getUnderlyingValueBlock());
        boolean constantN = isNonNullRun(nColumn);
        int constantNValue = constantN ? IntegerType.INTEGER.getInt(nColumn, 0) : 0;

        int[] outerOffsets = new int[positionCount + 1];
        int[] elementsPerRecordPerRow = new int[positionCount];
        long[] valueIsValid = arrays.mayHaveNull() || (!constantN && nColumn.mayHaveNull()) ? allocateWords(positionCount, false) : null;
        int totalInnerElements = 0;

        for (int index = 0; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            int arrayPosition = arrayColumn.getUnderlyingValuePosition(position);
            if (arrays.isNull(arrayPosition) || (!constantN && nColumn.isNull(position))) {
                outerOffsets[index + 1] = outerOffsets[index];
                continue;
            }
            int n = constantN ? constantNValue : IntegerType.INTEGER.getInt(nColumn, position);
            checkCondition(n > 0, INVALID_FUNCTION_ARGUMENT, "N must be positive");

            int arrayLength = arrays.getLength(arrayPosition);
            int elementsPerRecord = min(arrayLength, n);
            int totalRecords = arrayLength - elementsPerRecord + 1;
            long rowElements = (long) totalRecords * elementsPerRecord;
            checkCondition(
                    rowElements <= MAX_RESULT_ELEMENTS,
                    INVALID_FUNCTION_ARGUMENT,
                    "ngrams result would have %s elements, which exceeds the maximum of %s",
                    rowElements,
                    MAX_RESULT_ELEMENTS);

            elementsPerRecordPerRow[index] = elementsPerRecord;
            outerOffsets[index + 1] = addExact(outerOffsets[index], totalRecords);
            totalInnerElements = addExact(totalInnerElements, (int) rowElements);
            if (valueIsValid != null) {
                set(valueIsValid, 0, index);
            }
        }

        int totalInnerRecords = outerOffsets[positionCount];
        int[] innerOffsets = new int[totalInnerRecords + 1];
        int[] ids = new int[totalInnerElements];
        int nextInnerRecord = 0;
        int nextId = 0;
        for (int index = 0; index < positionCount; index++) {
            int recordCount = outerOffsets[index + 1] - outerOffsets[index];
            if (recordCount == 0) {
                continue;
            }
            int arrayPosition = arrayColumn.getUnderlyingValuePosition(selectedPositions.position(index));
            int sourceOffset = arrays.getOffset(arrayPosition);
            int elementsPerRecord = elementsPerRecordPerRow[index];
            for (int record = 0; record < recordCount; record++) {
                for (int element = 0; element < elementsPerRecord; element++) {
                    ids[nextId++] = sourceOffset + record + element;
                }
                innerOffsets[++nextInnerRecord] = nextId;
            }
        }

        Block innerElements = DictionaryBlock.create(ids.length, arrays.getElementsBlock(), ids);
        Block innerArrays = ArrayBlock.fromElementBlock(totalInnerRecords, Optional.empty(), innerOffsets, innerElements);
        return ArrayBlock.fromElementBlock(positionCount, compactValidBitmap(valueIsValid, positionCount), outerOffsets, innerArrays);
    }

    @TypeParameter("T")
    @SqlType("array(array(T))")
    public static Block ngrams(@SqlType("array(T)") Block array, @SqlType(INTEGER) long n)
    {
        checkCondition(n > 0, INVALID_FUNCTION_ARGUMENT, "N must be positive");

        // n should not be larger than the array length
        int elementsPerRecord = toIntExact(min(array.getPositionCount(), n));
        int totalRecords = array.getPositionCount() - elementsPerRecord + 1;
        long totalElements = (long) totalRecords * elementsPerRecord;
        checkCondition(
                totalElements <= MAX_RESULT_ELEMENTS,
                INVALID_FUNCTION_ARGUMENT,
                "ngrams result would have %s elements, which exceeds the maximum of %s",
                totalElements,
                MAX_RESULT_ELEMENTS);
        int[] ids = new int[(int) totalElements];
        int[] offset = new int[totalRecords + 1];
        for (int recordIndex = 0; recordIndex < totalRecords; recordIndex++) {
            for (int elementIndex = 0; elementIndex < elementsPerRecord; elementIndex++) {
                ids[recordIndex * elementsPerRecord + elementIndex] = recordIndex + elementIndex;
            }
            offset[recordIndex + 1] = (recordIndex + 1) * elementsPerRecord;
        }

        return ArrayBlock.fromElementBlock(totalRecords, Optional.empty(), offset, array.getPositions(ids, 0, ids.length));
    }
}
