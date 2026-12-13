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
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.function.ColumnarScalar;
import io.trino.spi.function.Convention;
import io.trino.spi.function.Description;
import io.trino.spi.function.OperatorDependency;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SelectedPositions;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.type.Type;
import io.trino.type.BlockTypeOperators.BlockPositionHashCode;
import io.trino.type.BlockTypeOperators.BlockPositionIsIdentical;
import it.unimi.dsi.fastutil.ints.IntArrayList;

import static io.trino.operator.scalar.BlockProjectionUtil.buildArrayFromElementIds;
import static io.trino.operator.scalar.BlockProjectionUtil.isNonNullRun;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.OperatorType.HASH_CODE;
import static io.trino.spi.function.OperatorType.IDENTICAL;
import static java.lang.Math.min;

@ScalarFunction(value = "array_except", neverFails = true)
@Description("Returns an array of elements that are in the first array but not the second, without duplicates.")
public final class ArrayExceptFunction
{
    private ArrayExceptFunction() {}

    @ColumnarScalar
    @TypeParameter("E")
    @SqlType("array(E)")
    public static Block exceptColumnar(
            @TypeParameter("array(E)") Type returnType,
            @OperatorDependency(
                    operator = IDENTICAL,
                    argumentTypes = {"E", "E"},
                    convention = @Convention(arguments = {BLOCK_POSITION, BLOCK_POSITION}, result = FAIL_ON_NULL))
            BlockPositionIsIdentical identicalOperator,
            @OperatorDependency(
                    operator = HASH_CODE,
                    argumentTypes = "E",
                    convention = @Convention(arguments = BLOCK_POSITION_NOT_NULL, result = FAIL_ON_NULL))
            BlockPositionHashCode elementHashCode,
            SelectedPositions selectedPositions,
            @SqlType("array(E)") Block leftColumn,
            @SqlType("array(E)") Block rightColumn)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(leftColumn) || isNullRun(rightColumn)) {
            return RunLengthEncodedBlock.create(returnType, null, positionCount);
        }

        ColumnarArray leftArrays = ColumnarArray.toColumnarArray(leftColumn.getUnderlyingValueBlock());
        ColumnarArray rightArrays = ColumnarArray.toColumnarArray(rightColumn.getUnderlyingValueBlock());
        Block leftElements = leftArrays.getElementsBlock();
        Block rightElements = rightArrays.getElementsBlock();

        boolean constantRight = isNonNullRun(rightColumn);
        BlockSet constantRightSet = null;
        if (constantRight) {
            int rightLength = rightArrays.getLength(0);
            if (rightLength == 0) {
                // Mirrors scalar except(), which returns the left array unchanged without deduplicating when the right side is empty
                return selectedPositions.select(leftColumn);
            }
            int rightOffset = rightArrays.getOffset(0);
            constantRightSet = new BlockSet(identicalOperator, elementHashCode, rightLength);
            for (int i = 0; i < rightLength; i++) {
                constantRightSet.add(rightElements, rightOffset + i);
            }
        }

        int[] offsets = new int[positionCount + 1];
        long[] valueIsValid = leftArrays.mayHaveNull() || (!constantRight && rightArrays.mayHaveNull()) ? allocateWords(positionCount, false) : null;
        IntArrayList ids = new IntArrayList();
        boolean changed = false;

        for (int index = 0; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            int leftPosition = leftColumn.getUnderlyingValuePosition(position);
            if (leftArrays.isNull(leftPosition)) {
                offsets[index + 1] = offsets[index];
                continue;
            }
            int rightPosition = constantRight ? 0 : rightColumn.getUnderlyingValuePosition(position);
            if (!constantRight && rightArrays.isNull(rightPosition)) {
                changed = true;
                offsets[index + 1] = offsets[index];
                continue;
            }
            if (valueIsValid != null) {
                set(valueIsValid, 0, index);
            }

            int leftStart = leftArrays.getOffset(leftPosition);
            int leftLength = leftArrays.getLength(leftPosition);
            if (leftLength == 0) {
                offsets[index + 1] = ids.size();
                continue;
            }

            if (constantRightSet != null) {
                if (leftLength == 1) {
                    if (!constantRightSet.contains(leftElements, leftStart)) {
                        ids.add(leftStart);
                    }
                    else {
                        changed = true;
                    }
                }
                else {
                    BlockSet seen = new BlockSet(identicalOperator, elementHashCode, leftLength);
                    for (int i = 0; i < leftLength; i++) {
                        int elementPosition = leftStart + i;
                        if (!constantRightSet.contains(leftElements, elementPosition) && seen.add(leftElements, elementPosition)) {
                            ids.add(elementPosition);
                        }
                        else {
                            changed = true;
                        }
                    }
                }
            }
            else {
                int rightLength = rightArrays.getLength(rightPosition);
                if (rightLength == 0) {
                    // Mirrors scalar except(), which returns the left array unchanged without deduplicating when the right side is empty
                    for (int i = 0; i < leftLength; i++) {
                        ids.add(leftStart + i);
                    }
                }
                else {
                    int rightStart = rightArrays.getOffset(rightPosition);
                    BlockSet set = new BlockSet(identicalOperator, elementHashCode, rightLength + leftLength);
                    for (int i = 0; i < rightLength; i++) {
                        set.add(rightElements, rightStart + i);
                    }
                    for (int i = 0; i < leftLength; i++) {
                        int elementPosition = leftStart + i;
                        if (set.add(leftElements, elementPosition)) {
                            ids.add(elementPosition);
                        }
                        else {
                            changed = true;
                        }
                    }
                }
            }
            offsets[index + 1] = ids.size();
        }

        if (!changed) {
            return selectedPositions.select(leftColumn);
        }

        return buildArrayFromElementIds(leftElements, ids.toIntArray(), offsets, valueIsValid, positionCount);
    }

    @TypeParameter("E")
    @SqlType("array(E)")
    public static Block except(
            @TypeParameter("E") Type type,
            @OperatorDependency(
                    operator = IDENTICAL,
                    argumentTypes = {"E", "E"},
                    convention = @Convention(arguments = {BLOCK_POSITION, BLOCK_POSITION}, result = FAIL_ON_NULL))
            BlockPositionIsIdentical identicalOperator,
            @OperatorDependency(
                    operator = HASH_CODE,
                    argumentTypes = "E",
                    convention = @Convention(arguments = BLOCK_POSITION_NOT_NULL, result = FAIL_ON_NULL))
            BlockPositionHashCode elementHashCode,
            @SqlType("array(E)") Block leftArray,
            @SqlType("array(E)") Block rightArray)
    {
        int leftPositionCount = leftArray.getPositionCount();
        int rightPositionCount = rightArray.getPositionCount();

        if (leftPositionCount == 0 || rightPositionCount == 0) {
            return leftArray;
        }

        BlockSet set = new BlockSet(identicalOperator, elementHashCode, rightPositionCount + leftPositionCount);
        for (int i = 0; i < rightPositionCount; i++) {
            set.add(rightArray, i);
        }
        IntArrayList distinctPositions = new IntArrayList(min(64, leftPositionCount));
        for (int i = 0; i < leftPositionCount; i++) {
            if (set.add(leftArray, i)) {
                distinctPositions.add(i);
            }
        }
        return leftArray.copyPositions(distinctPositions.elements(), 0, distinctPositions.size());
    }
}
