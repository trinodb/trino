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

import io.airlift.units.DataSize;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.ColumnarScalarFunction;
import io.trino.spi.function.ColumnarScalarSpecializer;
import io.trino.spi.function.Description;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SelectedPositions;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.Type;
import it.unimi.dsi.fastutil.ints.Int2LongOpenHashMap;

import java.util.Arrays;
import java.util.Optional;

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.operator.scalar.BlockProjectionUtil.buildArrayFromElementIds;
import static io.trino.operator.scalar.BlockProjectionUtil.isNonNullRun;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.type.UnknownType.UNKNOWN;
import static io.trino.util.Failures.checkCondition;
import static java.lang.Math.addExact;
import static java.lang.Math.toIntExact;

@ScalarFunction("repeat")
@Description("Repeat an element for a given number of times")
public final class RepeatFunction
{
    private static final long MAX_RESULT_ENTRIES = 100_000;
    private static final long MAX_SIZE_IN_BYTES = DataSize.of(4, MEGABYTE).toBytes();

    private RepeatFunction() {}

    @ColumnarScalarSpecializer
    public static Optional<ColumnarScalarFunction> specializeColumnar(BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        Type elementType = boundSignature.getArgumentType(0);
        Type returnType = boundSignature.getReturnType();
        boolean checkSize = !elementType.getJavaType().isPrimitive() && !elementType.equals(UNKNOWN);
        return Optional.of((_, arguments, selectedPositions) ->
                repeatColumnar(elementType, returnType, checkSize, selectedPositions, arguments.getBlock(0), arguments.getBlock(1)));
    }

    private static Block repeatColumnar(Type elementType, Type returnType, boolean checkSize, SelectedPositions selectedPositions, Block elementColumn, Block countColumn)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(countColumn)) {
            return RunLengthEncodedBlock.create(returnType, null, positionCount);
        }

        ValueBlock values = elementColumn.getUnderlyingValueBlock();
        boolean constantCount = isNonNullRun(countColumn);
        long constantCountValue = constantCount ? BIGINT.getLong(countColumn, 0) : 0;
        if (constantCount && positionCount > 0) {
            checkCountConditions(constantCountValue);
        }

        int[] offsets = new int[positionCount + 1];
        long[] valueIsValid = !constantCount && countColumn.mayHaveNull() ? allocateWords(positionCount, false) : null;
        boolean directSizeAvailable = !(values instanceof ArrayBlock || values instanceof MapBlock || values instanceof RowBlock);
        Int2LongOpenHashMap cachedEntrySizes = null;
        for (int index = 0; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            if (!constantCount && countColumn.isNull(position)) {
                offsets[index + 1] = offsets[index];
                continue;
            }
            long count = constantCount ? constantCountValue : BIGINT.getLong(countColumn, position);
            if (!constantCount) {
                checkCountConditions(count);
            }
            if (checkSize && count > 0) {
                int elementPosition = elementColumn.getUnderlyingValuePosition(position);
                long entrySize;
                if (directSizeAvailable) {
                    entrySize = values.getRegionSizeInBytes(elementPosition, 1);
                }
                else {
                    // Nested blocks can wrap dictionary-encoded children whose getRegionSizeInBytes estimates using average dictionary size;
                    // measure the flattened single-entry size once per distinct underlying position to match scalar repeat.
                    if (cachedEntrySizes == null) {
                        cachedEntrySizes = new Int2LongOpenHashMap();
                        cachedEntrySizes.defaultReturnValue(-1L);
                    }
                    entrySize = cachedEntrySizes.get(elementPosition);
                    if (entrySize < 0) {
                        BlockBuilder singleEntry = elementType.createBlockBuilder(null, 1);
                        singleEntry.append(values, elementPosition);
                        entrySize = singleEntry.build().getSizeInBytes();
                        cachedEntrySizes.put(elementPosition, entrySize);
                    }
                }
                checkCondition(
                        entrySize <= MAX_SIZE_IN_BYTES / count,
                        INVALID_FUNCTION_ARGUMENT,
                        "result of repeat function must not take more than %s bytes",
                        MAX_SIZE_IN_BYTES);
            }
            offsets[index + 1] = addExact(offsets[index], (int) count);
            if (valueIsValid != null) {
                set(valueIsValid, 0, index);
            }
        }

        int[] ids = new int[offsets[positionCount]];
        for (int index = 0; index < positionCount; index++) {
            int start = offsets[index];
            int end = offsets[index + 1];
            if (start < end) {
                int elementPosition = elementColumn.getUnderlyingValuePosition(selectedPositions.position(index));
                Arrays.fill(ids, start, end, elementPosition);
            }
        }
        return buildArrayFromElementIds(values, ids, offsets, valueIsValid, positionCount);
    }

    @SqlType("array(unknown)")
    public static Block repeat(
            @SqlNullable @SqlType("unknown") Boolean element,
            @SqlType(StandardTypes.BIGINT) long count)
    {
        checkCondition(element == null, INVALID_FUNCTION_ARGUMENT, "expect null values");
        checkCountConditions(count);
        return repeatNullValues(UNKNOWN, count);
    }

    @TypeParameter("T")
    @SqlType("array(T)")
    public static Block repeat(
            @TypeParameter("T") Type type,
            @SqlNullable @SqlType("T") Object element,
            @SqlType(StandardTypes.BIGINT) long count)
    {
        Block result = repeatValue(type, element, count);
        checkMaxSize(result);
        return result;
    }

    @TypeParameter("T")
    @SqlType("array(T)")
    public static Block repeat(
            @TypeParameter("T") Type type,
            @SqlNullable @SqlType("T") Long element,
            @SqlType(StandardTypes.BIGINT) long count)
    {
        return repeatValue(type, element, count);
    }

    @TypeParameter("T")
    @SqlType("array(T)")
    public static Block repeat(
            @TypeParameter("T") Type type,
            @SqlNullable @SqlType("T") Boolean element,
            @SqlType(StandardTypes.BIGINT) long count)
    {
        return repeatValue(type, element, count);
    }

    @TypeParameter("T")
    @SqlType("array(T)")
    public static Block repeat(
            @TypeParameter("T") Type type,
            @SqlNullable @SqlType("T") Double element,
            @SqlType(StandardTypes.BIGINT) long count)
    {
        return repeatValue(type, element, count);
    }

    private static Block repeatValue(Type type, Object element, long count)
    {
        checkCountConditions(count);
        if (element == null) {
            return repeatNullValues(type, count);
        }
        return RunLengthEncodedBlock.create(type, element, toIntExact(count));
    }

    private static void checkCountConditions(long count)
    {
        checkCondition(count <= MAX_RESULT_ENTRIES, INVALID_FUNCTION_ARGUMENT, "count argument of repeat function must be less than or equal to %s", MAX_RESULT_ENTRIES);
        checkCondition(count >= 0, INVALID_FUNCTION_ARGUMENT, "count argument of repeat function must be greater than or equal to 0");
    }

    private static Block repeatNullValues(Type type, long count)
    {
        return RunLengthEncodedBlock.create(type, null, toIntExact(count));
    }

    private static void checkMaxSize(Block block)
    {
        checkCondition(
                block.getSizeInBytes() <= MAX_SIZE_IN_BYTES,
                INVALID_FUNCTION_ARGUMENT,
                "result of repeat function must not take more than %s bytes",
                MAX_SIZE_IN_BYTES);
    }
}
