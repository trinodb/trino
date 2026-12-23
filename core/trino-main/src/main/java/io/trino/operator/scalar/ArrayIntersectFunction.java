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
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.BufferedArrayValueBuilder;
import io.trino.spi.block.ColumnarArray;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.function.ColumnarScalar;
import io.trino.spi.function.Convention;
import io.trino.spi.function.Description;
import io.trino.spi.function.OperatorDependency;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SelectedPositions;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.type.BlockTypeOperators.BlockPositionHashCode;
import io.trino.type.BlockTypeOperators.BlockPositionIsIdentical;
import it.unimi.dsi.fastutil.ints.IntArrayList;

import static io.trino.operator.scalar.BlockProjectionUtil.buildArrayFromElementIds;
import static io.trino.operator.scalar.BlockProjectionUtil.compactValidBitmap;
import static io.trino.operator.scalar.BlockProjectionUtil.isNonNullRun;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.operator.scalar.BlockSet.MAX_FUNCTION_MEMORY;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.OperatorType.HASH_CODE;
import static io.trino.spi.function.OperatorType.IDENTICAL;

@ScalarFunction(value = "array_intersect")
@Description("Intersects elements of the two given arrays")
public final class ArrayIntersectFunction
{
    private final BufferedArrayValueBuilder arrayValueBuilder;

    @TypeParameter("E")
    public ArrayIntersectFunction(@TypeParameter("E") Type elementType)
    {
        arrayValueBuilder = BufferedArrayValueBuilder.createBuffered(new ArrayType(elementType));
    }

    @ColumnarScalar
    @TypeParameter("E")
    @SqlType("array(E)")
    public static Block intersectColumnar(
            @TypeParameter("E") Type elementType,
            @TypeParameter("array(E)") Type returnType,
            @OperatorDependency(
                    operator = IDENTICAL,
                    argumentTypes = {"E", "E"},
                    convention = @Convention(arguments = {BLOCK_POSITION, BLOCK_POSITION}, result = FAIL_ON_NULL))
            BlockPositionIsIdentical elementIdentical,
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
            int rightOffset = rightArrays.getOffset(0);
            constantRightSet = new BlockSet(elementIdentical, elementHashCode, rightLength);
            for (int i = 0; i < rightLength; i++) {
                constantRightSet.add(rightElements, rightOffset + i);
            }
        }

        int[] offsets = new int[positionCount + 1];
        long[] valueIsValid = leftArrays.mayHaveNull() || (!constantRight && rightArrays.mayHaveNull()) ? allocateWords(positionCount, false) : null;
        // Non-negative ids reference leftElements; bitwise-inverted (~pos < 0) ids reference rightElements
        IntArrayList ids = new IntArrayList();
        boolean hasLeftElements = false;
        boolean hasRightElements = false;

        for (int index = 0; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            int leftPosition = leftColumn.getUnderlyingValuePosition(position);
            int rightPosition = constantRight ? 0 : rightColumn.getUnderlyingValuePosition(position);
            if (leftArrays.isNull(leftPosition) || (!constantRight && rightArrays.isNull(rightPosition))) {
                offsets[index + 1] = offsets[index];
                continue;
            }
            if (valueIsValid != null) {
                set(valueIsValid, 0, index);
            }

            int leftStart = leftArrays.getOffset(leftPosition);
            int leftLength = leftArrays.getLength(leftPosition);
            int rightStart = rightArrays.getOffset(rightPosition);
            int rightLength = rightArrays.getLength(rightPosition);
            if (leftLength == 0 || rightLength == 0) {
                offsets[index + 1] = ids.size();
                continue;
            }

            if (leftLength >= rightLength) {
                BlockSet rightSet;
                if (constantRightSet != null) {
                    rightSet = constantRightSet;
                }
                else {
                    rightSet = new BlockSet(elementIdentical, elementHashCode, rightLength);
                    for (int i = 0; i < rightLength; i++) {
                        rightSet.add(rightElements, rightStart + i);
                    }
                }
                BlockSet emitted = new BlockSet(elementIdentical, elementHashCode, rightSet.size());
                for (int i = 0; i < leftLength; i++) {
                    int elementPosition = leftStart + i;
                    if (rightSet.contains(leftElements, elementPosition) && emitted.add(leftElements, elementPosition)) {
                        ids.add(elementPosition);
                        hasLeftElements = true;
                    }
                }
            }
            else {
                // Match scalar: swap so we iterate the larger (right) array and emit its element instances
                BlockSet leftSet = new BlockSet(elementIdentical, elementHashCode, leftLength);
                for (int i = 0; i < leftLength; i++) {
                    leftSet.add(leftElements, leftStart + i);
                }
                BlockSet emitted = new BlockSet(elementIdentical, elementHashCode, leftSet.size());
                for (int i = 0; i < rightLength; i++) {
                    int elementPosition = rightStart + i;
                    if (leftSet.contains(rightElements, elementPosition) && emitted.add(rightElements, elementPosition)) {
                        ids.add(~elementPosition);
                        hasRightElements = true;
                    }
                }
            }
            offsets[index + 1] = ids.size();
        }

        if (!hasRightElements) {
            return buildArrayFromElementIds(leftElements, ids.toIntArray(), offsets, valueIsValid, positionCount);
        }
        if (!hasLeftElements) {
            int[] rightIds = ids.toIntArray();
            for (int i = 0; i < rightIds.length; i++) {
                rightIds[i] = ~rightIds[i];
            }
            return buildArrayFromElementIds(rightElements, rightIds, offsets, valueIsValid, positionCount);
        }

        ValueBlock leftValues = leftElements.getUnderlyingValueBlock();
        ValueBlock rightValues = rightElements.getUnderlyingValueBlock();
        BlockBuilder elementBuilder = elementType.createBlockBuilder(null, ids.size());
        for (int i = 0; i < ids.size(); i++) {
            int id = ids.getInt(i);
            if (id >= 0) {
                elementBuilder.append(leftValues, leftElements.getUnderlyingValuePosition(id));
            }
            else {
                elementBuilder.append(rightValues, rightElements.getUnderlyingValuePosition(~id));
            }
        }
        return ArrayBlock.fromElementBlock(positionCount, compactValidBitmap(valueIsValid, positionCount), offsets, elementBuilder.build());
    }

    @TypeParameter("E")
    @SqlType("array(E)")
    public Block intersect(
            @OperatorDependency(
                    operator = IDENTICAL,
                    argumentTypes = {"E", "E"},
                    convention = @Convention(arguments = {BLOCK_POSITION, BLOCK_POSITION}, result = FAIL_ON_NULL))
            BlockPositionIsIdentical elementIdentical,
            @OperatorDependency(
                    operator = HASH_CODE,
                    argumentTypes = "E",
                    convention = @Convention(arguments = BLOCK_POSITION_NOT_NULL, result = FAIL_ON_NULL))
            BlockPositionHashCode elementHashCode,
            @SqlType("array(E)") Block leftArray,
            @SqlType("array(E)") Block rightArray)
    {
        if (leftArray.getPositionCount() < rightArray.getPositionCount()) {
            Block tempArray = leftArray;
            leftArray = rightArray;
            rightArray = tempArray;
        }

        int leftPositionCount = leftArray.getPositionCount();
        int rightPositionCount = rightArray.getPositionCount();

        if (rightPositionCount == 0) {
            return rightArray;
        }

        BlockSet rightSet = new BlockSet(elementIdentical, elementHashCode, rightPositionCount);
        for (int i = 0; i < rightPositionCount; i++) {
            rightSet.add(rightArray, i);
        }

        // The intersected set can have at most rightPositionCount elements
        BlockSet intersectSet = new BlockSet(elementIdentical, elementHashCode, rightSet.size());
        for (int i = 0; i < leftPositionCount; i++) {
            if (rightSet.contains(leftArray, i)) {
                intersectSet.add(leftArray, i);
            }
        }

        return arrayValueBuilder.build(
                intersectSet.size(),
                blockBuilder -> intersectSet.getAllWithSizeLimit(blockBuilder, "array_intersect", MAX_FUNCTION_MEMORY));
    }
}
