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

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.spi.block.Block;
import io.trino.spi.block.ColumnarArray;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.ColumnarScalarFunction;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.SelectedPositions;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;

import java.lang.invoke.MethodHandle;
import java.util.Optional;

import static io.trino.operator.scalar.ArrayElementBlockProjection.selectElements;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.function.OperatorType.COMPARISON_UNORDERED_FIRST;
import static io.trino.spi.function.OperatorType.COMPARISON_UNORDERED_LAST;
import static io.trino.util.Failures.internalError;

final class ArrayMinMaxBlockProjection
{
    private ArrayMinMaxBlockProjection() {}

    public static Optional<ColumnarScalarFunction> specializeMin(BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        return specialize(boundSignature, functionDependencies, true);
    }

    public static Optional<ColumnarScalarFunction> specializeMax(BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        return specialize(boundSignature, functionDependencies, false);
    }

    private static Optional<ColumnarScalarFunction> specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies, boolean min)
    {
        Type returnType = boundSignature.getReturnType();
        if (returnType instanceof FixedWidthType) {
            // Fixed-width elements avoid Slice allocations and nested copies in the generated row loop, so keep it there
            return Optional.empty();
        }
        if (returnType instanceof VarcharType || returnType instanceof VarbinaryType) {
            return Optional.of((_, arguments, selectedPositions) ->
                    projectSlice(selectedPositions, arguments.getBlock(0), returnType, min));
        }
        MethodHandle compare = functionDependencies.getOperatorImplementation(
                min ? COMPARISON_UNORDERED_LAST : COMPARISON_UNORDERED_FIRST,
                ImmutableList.of(returnType, returnType),
                simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL, BLOCK_POSITION_NOT_NULL)).getMethodHandle();
        return Optional.of((_, arguments, selectedPositions) ->
                project(selectedPositions, arguments.getBlock(0), returnType, compare, min));
    }

    private static Block projectSlice(SelectedPositions selectedPositions, Block arrayColumn, Type returnType, boolean min)
    {
        ColumnarArray arrays = ColumnarArray.toColumnarArray(arrayColumn.getUnderlyingValueBlock());
        Block elements = arrays.getElementsBlock();
        VariableWidthBlock sliceElements = (VariableWidthBlock) elements.getUnderlyingValueBlock();
        int[] ids = new int[selectedPositions.size()];
        int missingCount = 0;

        for (int index = 0; index < ids.length; index++) {
            int arrayPosition = arrayColumn.getUnderlyingValuePosition(selectedPositions.position(index));
            if (arrays.isNull(arrayPosition)) {
                ids[index] = -1;
                missingCount++;
                continue;
            }
            int start = arrays.getOffset(arrayPosition);
            int end = start + arrays.getLength(arrayPosition);
            int selectedPosition = -1;
            Slice selectedSlice = null;
            for (int elementPosition = start; elementPosition < end; elementPosition++) {
                int valuePosition = elements.getUnderlyingValuePosition(elementPosition);
                if (sliceElements.isNull(valuePosition)) {
                    selectedPosition = -1;
                    break;
                }
                Slice candidate = sliceElements.getSlice(valuePosition);
                if (selectedPosition < 0) {
                    selectedPosition = elementPosition;
                    selectedSlice = candidate;
                }
                else {
                    int comparison = candidate.compareTo(selectedSlice);
                    if (min ? comparison < 0 : comparison > 0) {
                        selectedPosition = elementPosition;
                        selectedSlice = candidate;
                    }
                }
            }
            if (selectedPosition < 0) {
                ids[index] = -1;
                missingCount++;
            }
            else {
                ids[index] = selectedPosition;
            }
        }

        if (missingCount == ids.length) {
            return RunLengthEncodedBlock.create(returnType, null, ids.length);
        }
        return selectElements(elements, ids, missingCount);
    }

    private static Block project(SelectedPositions selectedPositions, Block arrayColumn, Type returnType, MethodHandle compare, boolean min)
    {
        ColumnarArray arrays = ColumnarArray.toColumnarArray(arrayColumn.getUnderlyingValueBlock());
        Block elements = arrays.getElementsBlock();
        int[] ids = new int[selectedPositions.size()];
        int missingCount = 0;

        for (int index = 0; index < ids.length; index++) {
            int arrayPosition = arrayColumn.getUnderlyingValuePosition(selectedPositions.position(index));
            if (arrays.isNull(arrayPosition)) {
                ids[index] = -1;
                missingCount++;
                continue;
            }
            int start = arrays.getOffset(arrayPosition);
            int end = start + arrays.getLength(arrayPosition);
            int selectedPosition = -1;
            for (int elementPosition = start; elementPosition < end; elementPosition++) {
                if (elements.isNull(elementPosition)) {
                    selectedPosition = -1;
                    break;
                }
                if (selectedPosition < 0) {
                    selectedPosition = elementPosition;
                }
                else {
                    long comparison;
                    try {
                        comparison = (long) compare.invokeExact(elements, elementPosition, elements, selectedPosition);
                    }
                    catch (Throwable t) {
                        throw internalError(t);
                    }
                    if (min ? comparison < 0 : comparison > 0) {
                        selectedPosition = elementPosition;
                    }
                }
            }
            if (selectedPosition < 0) {
                ids[index] = -1;
                missingCount++;
            }
            else {
                ids[index] = selectedPosition;
            }
        }

        if (missingCount == ids.length) {
            return RunLengthEncodedBlock.create(returnType, null, ids.length);
        }
        return selectElements(elements, ids, missingCount);
    }
}
