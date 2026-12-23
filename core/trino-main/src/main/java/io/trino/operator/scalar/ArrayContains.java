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

import io.trino.operator.scalar.BlockProjectionUtil.ArrayElementMatcher;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.ColumnarArray;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.ColumnarScalarFunction;
import io.trino.spi.function.ColumnarScalarSpecializer;
import io.trino.spi.function.Convention;
import io.trino.spi.function.Description;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.OperatorDependency;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SelectedPositions;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.Type;

import java.lang.invoke.MethodHandle;
import java.util.Optional;

import static io.trino.operator.scalar.BlockProjectionUtil.compactValidBitmap;
import static io.trino.operator.scalar.BlockProjectionUtil.createElementMatcher;
import static io.trino.operator.scalar.BlockProjectionUtil.hasFastElementEquality;
import static io.trino.operator.scalar.BlockProjectionUtil.isNonNullRun;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.util.Failures.internalError;

@Description("Determines whether given value exists in the array")
@ScalarFunction("contains")
public final class ArrayContains
{
    private ArrayContains() {}

    @ColumnarScalarSpecializer
    public static Optional<ColumnarScalarFunction> specializeColumnar(BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        Type elementType = boundSignature.getArgumentType(1);
        if (!hasFastElementEquality(elementType)) {
            return Optional.empty();
        }
        return Optional.of((_, arguments, selectedPositions) ->
                containsColumnar(elementType, selectedPositions, arguments.getBlock(0), arguments.getBlock(1)));
    }

    private static Block containsColumnar(Type elementType, SelectedPositions selectedPositions, Block arrayColumn, Block valueColumn)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(arrayColumn) || isNullRun(valueColumn)) {
            return RunLengthEncodedBlock.create(BOOLEAN, null, positionCount);
        }

        ColumnarArray arrays = ColumnarArray.toColumnarArray(arrayColumn.getUnderlyingValueBlock());
        Block elements = arrays.getElementsBlock();
        Block values = valueColumn.getUnderlyingValueBlock();
        boolean constantValue = isNonNullRun(valueColumn);
        int constantValuePosition = constantValue ? valueColumn.getUnderlyingValuePosition(0) : 0;
        ArrayElementMatcher matcher = createElementMatcher(elementType, elements, values);

        long[] results = allocateWords(positionCount, false);
        long[] valueIsValid = allocateWords(positionCount, false);
        for (int index = 0; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            int arrayPosition = arrayColumn.getUnderlyingValuePosition(position);
            if (arrays.isNull(arrayPosition) || (!constantValue && valueColumn.isNull(position))) {
                continue;
            }
            int valuePosition = constantValue ? constantValuePosition : valueColumn.getUnderlyingValuePosition(position);
            int start = arrays.getOffset(arrayPosition);
            int end = start + arrays.getLength(arrayPosition);
            boolean foundNull = false;
            boolean matched = false;
            for (int elementPosition = start; elementPosition < end; elementPosition++) {
                if (elements.isNull(elementPosition)) {
                    foundNull = true;
                }
                else if (matcher.matches(elementPosition, valuePosition)) {
                    matched = true;
                    break;
                }
            }
            if (matched) {
                set(results, 0, index);
                set(valueIsValid, 0, index);
            }
            else if (!foundNull) {
                set(valueIsValid, 0, index);
            }
        }
        return new BitArrayBlock(positionCount, compactValidBitmap(valueIsValid, positionCount), results);
    }

    @TypeParameter("T")
    @SqlType(StandardTypes.BOOLEAN)
    @SqlNullable
    public static Boolean contains(
            @OperatorDependency(
                    operator = EQUAL,
                    argumentTypes = {"T", "T"},
                    convention = @Convention(arguments = {BLOCK_POSITION_NOT_NULL, NEVER_NULL}, result = NULLABLE_RETURN))
            MethodHandle equals,
            @SqlType("array(T)") Block arrayBlock,
            @SqlType("T") Object value)
    {
        boolean foundNull = false;
        for (int i = 0; i < arrayBlock.getPositionCount(); i++) {
            if (arrayBlock.isNull(i)) {
                foundNull = true;
                continue;
            }
            try {
                Boolean result = (Boolean) equals.invoke(arrayBlock, i, value);
                checkNotIndeterminate(result);
                if (result) {
                    return true;
                }
            }
            catch (Throwable t) {
                throw internalError(t);
            }
        }
        if (foundNull) {
            return null;
        }
        return false;
    }

    @TypeParameter("T")
    @SqlType(StandardTypes.BOOLEAN)
    @SqlNullable
    public static Boolean contains(
            @OperatorDependency(
                    operator = EQUAL,
                    argumentTypes = {"T", "T"},
                    convention = @Convention(arguments = {BLOCK_POSITION_NOT_NULL, NEVER_NULL}, result = NULLABLE_RETURN))
            MethodHandle equals,
            @SqlType("array(T)") Block arrayBlock,
            @SqlType("T") long value)
    {
        boolean foundNull = false;
        for (int i = 0; i < arrayBlock.getPositionCount(); i++) {
            if (arrayBlock.isNull(i)) {
                foundNull = true;
                continue;
            }
            try {
                Boolean result = (Boolean) equals.invokeExact(arrayBlock, i, value);
                checkNotIndeterminate(result);
                if (result) {
                    return true;
                }
            }
            catch (Throwable t) {
                throw internalError(t);
            }
        }
        if (foundNull) {
            return null;
        }
        return false;
    }

    @TypeParameter("T")
    @SqlType(StandardTypes.BOOLEAN)
    @SqlNullable
    public static Boolean contains(
            @OperatorDependency(
                    operator = EQUAL,
                    argumentTypes = {"T", "T"},
                    convention = @Convention(arguments = {BLOCK_POSITION_NOT_NULL, NEVER_NULL}, result = NULLABLE_RETURN))
            MethodHandle equals,
            @SqlType("array(T)") Block arrayBlock,
            @SqlType("T") boolean value)
    {
        boolean foundNull = false;
        for (int i = 0; i < arrayBlock.getPositionCount(); i++) {
            if (arrayBlock.isNull(i)) {
                foundNull = true;
                continue;
            }
            try {
                Boolean result = (Boolean) equals.invokeExact(arrayBlock, i, value);
                checkNotIndeterminate(result);
                if (result) {
                    return true;
                }
            }
            catch (Throwable t) {
                throw internalError(t);
            }
        }
        if (foundNull) {
            return null;
        }
        return false;
    }

    @TypeParameter("T")
    @SqlType(StandardTypes.BOOLEAN)
    @SqlNullable
    public static Boolean contains(
            @OperatorDependency(
                    operator = EQUAL,
                    argumentTypes = {"T", "T"},
                    convention = @Convention(arguments = {BLOCK_POSITION_NOT_NULL, NEVER_NULL}, result = NULLABLE_RETURN))
            MethodHandle equals,
            @SqlType("array(T)") Block arrayBlock,
            @SqlType("T") double value)
    {
        boolean foundNull = false;
        for (int i = 0; i < arrayBlock.getPositionCount(); i++) {
            if (arrayBlock.isNull(i)) {
                foundNull = true;
                continue;
            }
            try {
                Boolean result = (Boolean) equals.invokeExact(arrayBlock, i, value);
                checkNotIndeterminate(result);
                if (result) {
                    return true;
                }
            }
            catch (Throwable t) {
                throw internalError(t);
            }
        }
        if (foundNull) {
            return null;
        }
        return false;
    }

    private static void checkNotIndeterminate(Boolean equalsResult)
    {
        if (equalsResult == null) {
            throw new TrinoException(NOT_SUPPORTED, "contains does not support arrays with elements that are null or contain null");
        }
    }
}
