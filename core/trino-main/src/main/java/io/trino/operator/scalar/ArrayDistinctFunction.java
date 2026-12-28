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
import io.trino.spi.block.BufferedArrayValueBuilder;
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
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.type.BlockTypeOperators.BlockPositionHashCode;
import io.trino.type.BlockTypeOperators.BlockPositionIsIdentical;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongSet;

import static io.trino.operator.scalar.BlockProjectionUtil.buildArrayFromElementIds;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.operator.scalar.BlockSet.MAX_FUNCTION_MEMORY;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.OperatorType.HASH_CODE;
import static io.trino.spi.function.OperatorType.IDENTICAL;
import static io.trino.spi.type.BigintType.BIGINT;
import static it.unimi.dsi.fastutil.Hash.DEFAULT_LOAD_FACTOR;
import static it.unimi.dsi.fastutil.HashCommon.arraySize;

@ScalarFunction(value = "array_distinct")
@Description("Remove duplicate values from the given array")
public final class ArrayDistinctFunction
{
    public static final String NAME = "array_distinct";
    private final BufferedArrayValueBuilder arrayValueBuilder;

    @TypeParameter("E")
    public ArrayDistinctFunction(@TypeParameter("E") Type elementType)
    {
        arrayValueBuilder = BufferedArrayValueBuilder.createBuffered(new ArrayType(elementType));
    }

    @ColumnarScalar
    @TypeParameter("E")
    @SqlType("array(E)")
    public static Block distinctColumnar(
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
            @SqlType("array(E)") Block arrayColumn)
    {
        if (elementType.equals(BIGINT)) {
            return bigintDistinctColumnar(selectedPositions, arrayColumn);
        }
        int positionCount = selectedPositions.size();
        if (isNullRun(arrayColumn)) {
            return RunLengthEncodedBlock.create(returnType, null, positionCount);
        }

        ColumnarArray arrays = ColumnarArray.toColumnarArray(arrayColumn.getUnderlyingValueBlock());
        Block elements = arrays.getElementsBlock();
        int[] offsets = new int[positionCount + 1];
        long[] valueIsValid = arrays.mayHaveNull() ? allocateWords(positionCount, false) : null;
        IntArrayList ids = new IntArrayList();
        boolean removed = false;

        for (int index = 0; index < positionCount; index++) {
            int arrayPosition = arrayColumn.getUnderlyingValuePosition(selectedPositions.position(index));
            if (arrays.isNull(arrayPosition)) {
                offsets[index + 1] = offsets[index];
                continue;
            }
            if (valueIsValid != null) {
                set(valueIsValid, 0, index);
            }
            int start = arrays.getOffset(arrayPosition);
            int length = arrays.getLength(arrayPosition);
            if (length < 2) {
                for (int i = 0; i < length; i++) {
                    ids.add(start + i);
                }
            }
            else if (length == 2) {
                ids.add(start);
                if (elementIdentical.isIdentical(elements, start, elements, start + 1)) {
                    removed = true;
                }
                else {
                    ids.add(start + 1);
                }
            }
            else {
                BlockSet distinctElements = new BlockSet(elementIdentical, elementHashCode, length);
                for (int i = 0; i < length; i++) {
                    if (distinctElements.add(elements, start + i)) {
                        ids.add(start + i);
                    }
                    else {
                        removed = true;
                    }
                }
            }
            offsets[index + 1] = ids.size();
        }

        if (!removed) {
            return selectedPositions.select(arrayColumn);
        }

        return buildArrayFromElementIds(elements, ids.toIntArray(), offsets, valueIsValid, positionCount);
    }

    private static Block bigintDistinctColumnar(SelectedPositions selectedPositions, Block arrayColumn)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(arrayColumn)) {
            return RunLengthEncodedBlock.create(new ArrayType(BIGINT), null, positionCount);
        }

        ColumnarArray arrays = ColumnarArray.toColumnarArray(arrayColumn.getUnderlyingValueBlock());
        Block elements = arrays.getElementsBlock();
        int[] offsets = new int[positionCount + 1];
        long[] valueIsValid = arrays.mayHaveNull() ? allocateWords(positionCount, false) : null;
        IntArrayList ids = new IntArrayList();
        boolean removed = false;
        LongSetCache seenCache = null;

        for (int index = 0; index < positionCount; index++) {
            int arrayPosition = arrayColumn.getUnderlyingValuePosition(selectedPositions.position(index));
            if (arrays.isNull(arrayPosition)) {
                offsets[index + 1] = offsets[index];
                continue;
            }
            if (valueIsValid != null) {
                set(valueIsValid, 0, index);
            }
            int start = arrays.getOffset(arrayPosition);
            int length = arrays.getLength(arrayPosition);
            if (length < 2) {
                for (int i = 0; i < length; i++) {
                    ids.add(start + i);
                }
            }
            else if (length == 2) {
                ids.add(start);
                boolean firstNull = elements.isNull(start);
                boolean secondNull = elements.isNull(start + 1);
                if (firstNull == secondNull && (firstNull || BIGINT.getLong(elements, start) == BIGINT.getLong(elements, start + 1))) {
                    removed = true;
                }
                else {
                    ids.add(start + 1);
                }
            }
            else {
                boolean containsNull = false;
                if (seenCache == null) {
                    seenCache = new LongSetCache();
                }
                LongOpenHashSet seen = seenCache.acquire(length);
                for (int i = 0; i < length; i++) {
                    int elementPosition = start + i;
                    if (elements.isNull(elementPosition)) {
                        if (!containsNull) {
                            containsNull = true;
                            ids.add(elementPosition);
                        }
                        else {
                            removed = true;
                        }
                    }
                    else if (seen.add(BIGINT.getLong(elements, elementPosition))) {
                        ids.add(elementPosition);
                    }
                    else {
                        removed = true;
                    }
                }
            }
            offsets[index + 1] = ids.size();
        }

        if (!removed) {
            return selectedPositions.select(arrayColumn);
        }

        return buildArrayFromElementIds(elements, ids.toIntArray(), offsets, valueIsValid, positionCount);
    }

    /**
     * Caches reusable {@link LongOpenHashSet} instances bucketed by exact backing table size.
     * {@link LongOpenHashSet#clear()} zeroes the entire backing array without shrinking it,
     * so reusing a single oversized set across skewed array lengths degrades to O(rows * maxArrayLength).
     * Each small table size up to 16,384 slots is cached and only the latest large size is kept,
     * keeping clear/allocation work O(length) per row while bounding retained memory.
     */
    private static final class LongSetCache
    {
        // Minimum table size for length >= 3 at DEFAULT_LOAD_FACTOR (0.75f) is 4 (1 << 2).
        private static final int MIN_SMALL_TABLE_SIZE_SHIFT = 2;
        // Cache power-of-two table sizes up to 16,384 slots (~128 KB; sum of all small buckets is about 256 KB).
        private static final int MAX_SMALL_TABLE_SIZE_SHIFT = 14;
        private static final int MAX_SMALL_TABLE_SIZE = 1 << MAX_SMALL_TABLE_SIZE_SHIFT;
        private static final int SMALL_BUCKET_COUNT = MAX_SMALL_TABLE_SIZE_SHIFT - MIN_SMALL_TABLE_SIZE_SHIFT + 1;

        private LongOpenHashSet[] smallSets;
        private LongOpenHashSet largeSet;
        private int largeSetTableSize;
        private LongOpenHashSet currentSet;
        private int currentMinElements;
        private int currentMaxElements;

        public LongOpenHashSet acquire(int expectedElements)
        {
            if (expectedElements <= currentMaxElements && expectedElements >= currentMinElements) {
                currentSet.clear();
                return currentSet;
            }

            int tableSize = arraySize(expectedElements, DEFAULT_LOAD_FACTOR);
            currentMinElements = (tableSize >>> 3) * 3 + 1;
            currentMaxElements = (tableSize >>> 2) * 3;
            if (tableSize <= MAX_SMALL_TABLE_SIZE) {
                if (smallSets == null) {
                    smallSets = new LongOpenHashSet[SMALL_BUCKET_COUNT];
                }
                int bucket = Integer.numberOfTrailingZeros(tableSize) - MIN_SMALL_TABLE_SIZE_SHIFT;
                LongOpenHashSet set = smallSets[bucket];
                if (set == null) {
                    set = new LongOpenHashSet(expectedElements);
                    smallSets[bucket] = set;
                }
                else {
                    set.clear();
                }
                currentSet = set;
                return set;
            }
            if (largeSet != null && largeSetTableSize == tableSize) {
                largeSet.clear();
            }
            else {
                largeSet = new LongOpenHashSet(expectedElements);
                largeSetTableSize = tableSize;
            }
            currentSet = largeSet;
            return largeSet;
        }
    }

    @TypeParameter("E")
    @SqlType("array(E)")
    public Block distinct(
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
            @SqlType("array(E)") Block array)
    {
        if (array.getPositionCount() < 2) {
            return array;
        }

        if (array.getPositionCount() == 2) {
            boolean identical = elementIdentical.isIdentical(array, 0, array, 1);
            if (!identical) {
                return array;
            }
            return array.getSingleValueBlock(0);
        }

        BlockSet distinctElements = new BlockSet(
                elementIdentical,
                elementHashCode,
                array.getPositionCount());

        for (int i = 0; i < array.getPositionCount(); i++) {
            distinctElements.add(array, i);
        }

        return arrayValueBuilder.build(
                distinctElements.size(),
                blockBuilder -> distinctElements.getAllWithSizeLimit(blockBuilder, "array_distinct", MAX_FUNCTION_MEMORY));
    }

    @SqlType("array(bigint)")
    public Block bigintDistinct(@SqlType("array(bigint)") Block array)
    {
        if (array.getPositionCount() == 0) {
            return array;
        }

        return arrayValueBuilder.build(array.getPositionCount(), distinctElementBlockBuilder -> {
            boolean containsNull = false;
            LongSet set = new LongOpenHashSet(array.getPositionCount());

            for (int i = 0; i < array.getPositionCount(); i++) {
                if (array.isNull(i)) {
                    if (!containsNull) {
                        containsNull = true;
                        distinctElementBlockBuilder.appendNull();
                    }
                    continue;
                }
                long value = BIGINT.getLong(array, i);
                if (set.add(value)) {
                    BIGINT.writeLong(distinctElementBlockBuilder, value);
                }
            }
        });
    }
}
