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
package io.trino.operator.aggregation.minmaxbyn;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FLAT;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.BLOCK_BUILDER;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FLAT_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Comparator.comparing;

public class TestTypedKeyValueHeap
{
    private static final int INPUT_SIZE = 1_000_000;
    private static final int OUTPUT_SIZE = 1_000;

    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();

    @Test
    public void testAscending()
    {
        test(IntStream.range(0, INPUT_SIZE).boxed().toList());
    }

    @Test
    public void testDescending()
    {
        test(IntStream.range(0, INPUT_SIZE).map(x -> INPUT_SIZE - 1 - x).boxed().toList());
    }

    @Test
    public void testShuffled()
    {
        List<Integer> list = IntStream.range(0, INPUT_SIZE).boxed().collect(Collectors.toList());
        Collections.shuffle(list);
        test(list);
    }

    private static void test(List<Integer> testData)
    {
        List<Long> bigintData = testData.stream()
                .map(Long::valueOf)
                .toList();
        List<Slice> varcharData = testData.stream()
                .map(String::valueOf)
                .map(Slices::utf8Slice)
                .toList();

        ValueBlock bigintBlock = toBlock(BIGINT, bigintData);
        ValueBlock varcharBlock = toBlock(VARCHAR, varcharData);

        test(BIGINT, BIGINT, bigintData, bigintData, bigintBlock, bigintBlock, Comparator.naturalOrder(), OUTPUT_SIZE);
        test(BIGINT, VARCHAR, bigintData, varcharData, bigintBlock, varcharBlock, Comparator.naturalOrder(), OUTPUT_SIZE);
        test(VARCHAR, BIGINT, varcharData, bigintData, varcharBlock, bigintBlock, Comparator.naturalOrder(), OUTPUT_SIZE);
        test(VARCHAR, VARCHAR, varcharData, varcharData, varcharBlock, varcharBlock, Comparator.naturalOrder(), OUTPUT_SIZE);
    }

    @Test
    public void testEmptyVariableWidth()
    {
        List<Slice> emptyData = Collections.nCopies(INPUT_SIZE, EMPTY_SLICE);
        ValueBlock emptyBlock = toBlock(VARCHAR, emptyData);
        test(VARCHAR, VARCHAR, emptyData, emptyData, emptyBlock, emptyBlock, Comparator.naturalOrder(), OUTPUT_SIZE);
    }

    @Test
    public void testNulls()
    {
        test(BIGINT,
                BIGINT,
                LongStream.range(0, 25).boxed()
                        .map(value -> new Entry<>(value, value == 5 ? null : value))
                        .toList(),
                Comparator.naturalOrder(),
                10_000);
    }

    @Test
    public void testX()
    {
        test(VARCHAR,
                DOUBLE,
                ImmutableList.<Entry<Slice, Double>>builder()
                        .add(new Entry<>(utf8Slice("z"), 1.0))
                        .add(new Entry<>(utf8Slice("a"), 2.0))
                        .add(new Entry<>(utf8Slice("x"), 2.0))
                        .add(new Entry<>(utf8Slice("b"), 3.0))
                        .build(),
                Comparator.naturalOrder(),
                2);
    }

    private static <K, V> void test(Type keyType, Type valueType, List<Entry<K, V>> testData, Comparator<K> comparator, int capacity)
    {
        List<K> keys = testData.stream().map(Entry::key).toList();
        List<V> values = testData.stream().map(Entry::value).toList();
        ValueBlock inputKeys = toBlock(keyType, keys);
        ValueBlock inputValues = toBlock(valueType, values);
        test(keyType, valueType, keys, values, inputKeys, inputValues, comparator, capacity);
    }

    private static <K, V> void test(
            Type keyType,
            Type valueType,
            List<K> keys,
            List<V> values,
            ValueBlock inputKeys,
            ValueBlock inputValues,
            Comparator<K> comparator,
            int capacity)
    {
        test(keyType, valueType, true, keys, values, inputKeys, inputValues, comparator, capacity);
        test(keyType, valueType, false, keys, values, inputKeys, inputValues, comparator, capacity);
    }

    private static <K, V> void test(
            Type keyType,
            Type valueType,
            boolean min,
            List<K> keys,
            List<V> values,
            ValueBlock inputKeys,
            ValueBlock inputValues,
            Comparator<K> comparator,
            int capacity)
    {
        MethodHandle keyReadFlat = TYPE_OPERATORS.getReadValueOperator(keyType, simpleConvention(BLOCK_BUILDER, FLAT));
        MethodHandle keyWriteFlat = TYPE_OPERATORS.getReadValueOperator(keyType, simpleConvention(FLAT_RETURN, VALUE_BLOCK_POSITION_NOT_NULL));
        MethodHandle valueReadFlat = TYPE_OPERATORS.getReadValueOperator(valueType, simpleConvention(BLOCK_BUILDER, FLAT));
        MethodHandle valueWriteFlat = TYPE_OPERATORS.getReadValueOperator(valueType, simpleConvention(FLAT_RETURN, VALUE_BLOCK_POSITION_NOT_NULL));
        MethodHandle comparisonFlatFlat;
        MethodHandle comparisonFlatBlock;
        if (min) {
            comparisonFlatFlat = TYPE_OPERATORS.getComparisonUnorderedLastOperator(keyType, simpleConvention(FAIL_ON_NULL, FLAT, FLAT));
            comparisonFlatBlock = TYPE_OPERATORS.getComparisonUnorderedLastOperator(keyType, simpleConvention(FAIL_ON_NULL, FLAT, VALUE_BLOCK_POSITION_NOT_NULL));
        }
        else {
            comparisonFlatFlat = TYPE_OPERATORS.getComparisonUnorderedFirstOperator(keyType, simpleConvention(FAIL_ON_NULL, FLAT, FLAT));
            comparisonFlatBlock = TYPE_OPERATORS.getComparisonUnorderedFirstOperator(keyType, simpleConvention(FAIL_ON_NULL, FLAT, VALUE_BLOCK_POSITION_NOT_NULL));
            comparator = comparator.reversed();
        }

        ValueBlock expected = toBlock(valueType, topKValues(keys, values, comparator, capacity));

        // verify basic build
        TypedKeyValueHeap heap = new TypedKeyValueHeap(min, keyReadFlat, keyWriteFlat, valueReadFlat, valueWriteFlat, comparisonFlatFlat, comparisonFlatBlock, keyType, valueType, capacity);
        getAddAll(heap, inputKeys, inputValues);
        assertEqual(heap, valueType, expected);

        // verify copy constructor
        assertEqual(new TypedKeyValueHeap(heap), valueType, expected);

        // build in two parts and merge together
        TypedKeyValueHeap part1 = new TypedKeyValueHeap(min, keyReadFlat, keyWriteFlat, valueReadFlat, valueWriteFlat, comparisonFlatFlat, comparisonFlatBlock, keyType, valueType, capacity);
        int splitPoint = inputKeys.getPositionCount() / 2;
        getAddAll(part1, inputKeys.getRegion(0, splitPoint), inputValues.getRegion(0, splitPoint));
        ValueBlock remainingKeys = inputKeys.getRegion(splitPoint, inputKeys.getPositionCount() - splitPoint);
        ValueBlock remainingValues = inputValues.getRegion(splitPoint, inputValues.getPositionCount() - splitPoint);
        TypedKeyValueHeap copy = new TypedKeyValueHeap(part1);
        getAddAll(copy, remainingKeys, remainingValues);
        assertEqual(copy, valueType, expected);

        BlockBuilder part1KeyBlockBuilder = keyType.createBlockBuilder(null, part1.getCapacity());
        BlockBuilder part1ValueBlockBuilder = valueType.createBlockBuilder(null, part1.getCapacity());
        part1.writeAllUnsorted(part1KeyBlockBuilder, part1ValueBlockBuilder);
        ValueBlock part1KeyBlock = part1KeyBlockBuilder.buildValueBlock();
        ValueBlock part1ValueBlock = part1ValueBlockBuilder.buildValueBlock();

        TypedKeyValueHeap part2 = new TypedKeyValueHeap(min, keyReadFlat, keyWriteFlat, valueReadFlat, valueWriteFlat, comparisonFlatFlat, comparisonFlatBlock, keyType, valueType, capacity);
        getAddAll(part2, remainingKeys, remainingValues);
        BlockBuilder part2KeyBlockBuilder = keyType.createBlockBuilder(null, part2.getCapacity());
        BlockBuilder part2ValueBlockBuilder = valueType.createBlockBuilder(null, part2.getCapacity());
        part2.writeAllUnsorted(part2KeyBlockBuilder, part2ValueBlockBuilder);
        ValueBlock part2KeyBlock = part2KeyBlockBuilder.buildValueBlock();
        ValueBlock part2ValueBlock = part2ValueBlockBuilder.buildValueBlock();

        TypedKeyValueHeap merged = new TypedKeyValueHeap(min, keyReadFlat, keyWriteFlat, valueReadFlat, valueWriteFlat, comparisonFlatFlat, comparisonFlatBlock, keyType, valueType, capacity);
        getAddAll(merged, part1KeyBlock, part1ValueBlock);
        getAddAll(merged, part2KeyBlock, part2ValueBlock);
        assertEqual(merged, valueType, expected);
    }

    private static void getAddAll(TypedKeyValueHeap heap, ValueBlock inputKeys, ValueBlock inputValues)
    {
        for (int i = 0; i < inputKeys.getPositionCount(); i++) {
            heap.add(inputKeys, i, inputValues, i);
        }
    }

    private static void assertEqual(TypedKeyValueHeap heap, Type valueType, ValueBlock expected)
    {
        BlockBuilder resultBlockBuilder = valueType.createBlockBuilder(null, OUTPUT_SIZE);
        heap.writeValuesSorted(resultBlockBuilder);
        ValueBlock actual = resultBlockBuilder.buildValueBlock();
        assertBlockEquals(valueType, actual, expected);
    }

    private static <K, V> List<V> topKValues(List<K> keys, List<V> values, Comparator<K> comparator, int capacity)
    {
        Comparator<Integer> heapOrder = (left, right) -> comparator.compare(keys.get(right), keys.get(left));
        PriorityQueue<Integer> heap = new PriorityQueue<>(capacity + 1, heapOrder);
        for (int i = 0; i < keys.size(); i++) {
            if (heap.size() < capacity) {
                heap.add(i);
            }
            else if (comparator.compare(keys.get(i), keys.get(heap.peek())) < 0) {
                heap.poll();
                heap.add(i);
            }
        }
        List<Integer> topIndices = new ArrayList<>(heap);
        topIndices.sort(comparing(keys::get, comparator));
        List<V> result = new ArrayList<>(topIndices.size());
        for (int index : topIndices) {
            result.add(values.get(index));
        }
        return result;
    }

    private static <T> ValueBlock toBlock(Type type, List<T> inputStream)
    {
        BlockBuilder blockBuilder = type.createBlockBuilder(null, inputStream.size());
        inputStream.forEach(value -> writeNativeValue(type, blockBuilder, value));
        return blockBuilder.buildValueBlock();
    }

    private record Entry<K, V>(K key, V value) {}
}
