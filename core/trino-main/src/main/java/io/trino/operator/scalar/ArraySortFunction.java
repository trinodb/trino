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

import io.trino.spi.block.Block;
import io.trino.spi.block.ColumnarArray;
import io.trino.spi.function.ColumnarScalar;
import io.trino.spi.function.Convention;
import io.trino.spi.function.Description;
import io.trino.spi.function.OperatorDependency;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SelectedPositions;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.type.BlockTypeOperators.BlockPositionComparison;
import it.unimi.dsi.fastutil.ints.IntArrays;
import it.unimi.dsi.fastutil.ints.IntComparator;

import static io.trino.operator.scalar.BlockProjectionUtil.buildArrayFromElementIds;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.OperatorType.COMPARISON_UNORDERED_LAST;
import static java.lang.Math.addExact;

@ScalarFunction(value = "array_sort", neverFails = true)
@Description("Sorts the given array in ascending order according to the natural ordering of its elements.")
public final class ArraySortFunction
{
    public static final String NAME = "array_sort";

    private ArraySortFunction() {}

    @ColumnarScalar
    @TypeParameter("E")
    @SqlType("array(E)")
    public static Block sortColumnar(
            @OperatorDependency(
                    operator = COMPARISON_UNORDERED_LAST,
                    argumentTypes = {"E", "E"},
                    convention = @Convention(arguments = {BLOCK_POSITION_NOT_NULL, BLOCK_POSITION_NOT_NULL}, result = FAIL_ON_NULL))
            BlockPositionComparison comparisonOperator,
            SelectedPositions selectedPositions,
            @SqlType("array(E)") Block arrayColumn)
    {
        ColumnarArray arrays = ColumnarArray.toColumnarArray(arrayColumn.getUnderlyingValueBlock());
        Block elements = arrays.getElementsBlock();
        int positionCount = selectedPositions.size();
        int[] offsets = new int[positionCount + 1];
        long[] valueIsValid = arrays.mayHaveNull() ? allocateWords(positionCount, false) : null;
        for (int index = 0; index < positionCount; index++) {
            int arrayPosition = arrayColumn.getUnderlyingValuePosition(selectedPositions.position(index));
            offsets[index + 1] = addExact(offsets[index], arrays.getLength(arrayPosition));
            if (valueIsValid != null && !arrays.isNull(arrayPosition)) {
                set(valueIsValid, 0, index);
            }
        }

        IntComparator comparator = (left, right) -> {
            boolean nullLeft = elements.isNull(left);
            boolean nullRight = elements.isNull(right);
            if (nullLeft && nullRight) {
                return 0;
            }
            if (nullLeft) {
                return 1;
            }
            if (nullRight) {
                return -1;
            }
            return (int) comparisonOperator.compare(elements, left, elements, right);
        };

        int[] ids = new int[offsets[positionCount]];
        boolean sorted = true;
        for (int index = 0; index < positionCount; index++) {
            int arrayPosition = arrayColumn.getUnderlyingValuePosition(selectedPositions.position(index));
            int sourceOffset = arrays.getOffset(arrayPosition);
            int length = arrays.getLength(arrayPosition);
            int outputOffset = offsets[index];
            boolean rowSorted = true;
            for (int element = 0; element < length; element++) {
                ids[outputOffset + element] = sourceOffset + element;
                if (element > 0 && rowSorted && comparator.compare(sourceOffset + element - 1, sourceOffset + element) > 0) {
                    rowSorted = false;
                }
            }
            if (!rowSorted) {
                sorted = false;
                IntArrays.stableSort(ids, outputOffset, outputOffset + length, comparator);
            }
        }

        if (sorted) {
            return selectedPositions.select(arrayColumn);
        }

        return buildArrayFromElementIds(elements, ids, offsets, valueIsValid, positionCount);
    }

    @TypeParameter("E")
    @SqlType("array(E)")
    public static Block sort(
            @OperatorDependency(
                    operator = COMPARISON_UNORDERED_LAST,
                    argumentTypes = {"E", "E"},
                    convention = @Convention(arguments = {BLOCK_POSITION_NOT_NULL, BLOCK_POSITION_NOT_NULL}, result = FAIL_ON_NULL))
            BlockPositionComparison comparisonOperator,
            @SqlType("array(E)") Block block)
    {
        int arrayLength = block.getPositionCount();
        int[] positions = new int[arrayLength];
        for (int i = 0; i < arrayLength; i++) {
            positions[i] = i;
        }

        IntArrays.stableSort(positions, (left, right) -> {
            boolean nullLeft = block.isNull(left);
            boolean nullRight = block.isNull(right);
            if (nullLeft && nullRight) {
                return 0;
            }
            if (nullLeft) {
                return 1;
            }
            if (nullRight) {
                return -1;
            }

            return (int) comparisonOperator.compare(block, left, block, right);
        });

        return block.copyPositions(positions, 0, arrayLength);
    }
}
