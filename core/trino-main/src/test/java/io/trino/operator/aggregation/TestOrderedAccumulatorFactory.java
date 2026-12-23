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
package io.trino.operator.aggregation;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.FlatSortCodecCompiler;
import io.trino.operator.PagesIndex;
import io.trino.operator.UpdateMemory;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.stream.LongStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.block.BlockAssertions.createArrayBigintBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createRowBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_FIRST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static java.lang.Math.min;
import static java.util.Comparator.comparing;
import static java.util.Comparator.naturalOrder;
import static java.util.Comparator.nullsFirst;
import static java.util.Comparator.nullsLast;
import static java.util.Comparator.reverseOrder;
import static java.util.stream.Collectors.groupingBy;
import static java.util.stream.Collectors.mapping;
import static java.util.stream.Collectors.toList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestOrderedAccumulatorFactory
{
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();
    private static final FlatSortCodecCompiler FLAT_SORT_CODEC_COMPILER = new FlatSortCodecCompiler(new TypeOperators());
    private static final int POSITIONS_PER_INPUT_PAGE = 10_000;
    // matches the orderings of createKeyOrderedFactory
    private static final Comparator<Row> KEY_ORDERING = comparing(Row::key, nullsFirst(reverseOrder()))
            .thenComparing(Row::value, nullsLast(naturalOrder()));

    // strings ordered by a key that is not an argument, with mixed sort orders, nulls, empty groups and groups spanning
    // several sorted pages, evaluate correctly at any batch size
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testGroupedEvaluatesInBatches(boolean flatSortBufferEnabled)
    {
        TestingAggregationFunction arrayAgg = FUNCTION_RESOLUTION.getAggregateFunction("array_agg", fromTypes(VARCHAR));
        int groupCount = 1_000;
        List<Row> rows = new ArrayList<>();
        for (int group = 0; group < groupCount; group++) {
            int valueCount = valueCount(group);
            for (long value = 0; value < valueCount; value++) {
                rows.add(new Row(group, value / 2, value));
            }
            if (valueCount > 0) {
                rows.add(new Row(group, null, (long) valueCount));
                rows.add(new Row(group, 0L, null));
            }
        }
        Map<Integer, List<String>> expected = rows.stream()
                .sorted(KEY_ORDERING)
                .collect(groupingBy(Row::groupId, mapping(Row::stringValue, toList())));

        List<Row> input = new ArrayList<>(rows);
        input.addAll(rows);
        Collections.shuffle(input, new Random(42));
        int[] groupIds = input.stream().mapToInt(Row::groupId).toArray();
        Block values = createStringsBlock(input.stream().map(Row::stringValue).toList());
        Block keys = createLongsBlock(input.stream().map(Row::key).toList());

        for (DataSize maxBatchSize : ImmutableList.of(DataSize.ofBytes(1), DataSize.of(64, KILOBYTE), DataSize.of(1, GIGABYTE))) {
            GroupedAccumulator accumulator = createKeyOrderedFactory(arrayAgg, VARCHAR, maxBatchSize, flatSortBufferEnabled).createGroupedAccumulator(ImmutableList.of());
            accumulator.setGroupCount(groupCount);
            addInput(accumulator, groupIds, values, keys);
            accumulator.prepareFinal(UpdateMemory.NOOP);
            assertGroupValues(arrayAgg, evaluateFinal(arrayAgg, accumulator, groupCount), expected);
        }
    }

    // masked rows of many small groups ordered by a low-cardinality key evaluate correctly at any batch size
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testGroupedEvaluatesMaskedSmallGroups(boolean flatSortBufferEnabled)
    {
        TestingAggregationFunction arrayAgg = FUNCTION_RESOLUTION.getAggregateFunction("array_agg", fromTypes(BIGINT));
        int groupCount = 20_000;
        List<Row> rows = new ArrayList<>();
        for (int group = 0; group < groupCount; group++) {
            for (long value = 0; value < group % 20; value++) {
                rows.add(new Row(group, value % 3, value));
            }
        }
        Collections.shuffle(rows, new Random(42));
        boolean[] selected = new boolean[rows.size()];
        List<Row> selectedRows = new ArrayList<>();
        for (int index = 0; index < rows.size(); index++) {
            selected[index] = isSelected(index);
            if (selected[index]) {
                selectedRows.add(rows.get(index));
            }
        }
        Map<Integer, List<Long>> expected = selectedRows.stream()
                .sorted(KEY_ORDERING)
                .collect(groupingBy(Row::groupId, mapping(Row::value, toList())));

        int[] groupIds = rows.stream().mapToInt(Row::groupId).toArray();
        Block values = createLongsBlock(rows.stream().map(Row::value).toList());
        Block keys = createLongsBlock(rows.stream().map(Row::key).toList());
        for (DataSize maxBatchSize : ImmutableList.of(DataSize.ofBytes(1), DataSize.of(64, KILOBYTE), DataSize.of(1, GIGABYTE))) {
            GroupedAccumulator accumulator = createKeyOrderedFactory(arrayAgg, BIGINT, maxBatchSize, flatSortBufferEnabled).createGroupedAccumulator(ImmutableList.of());
            accumulator.setGroupCount(groupCount);
            addInput(accumulator, groupIds, selected, values, keys);
            accumulator.prepareFinal(UpdateMemory.NOOP);
            assertGroupValues(arrayAgg, evaluateFinal(arrayAgg, accumulator, groupCount), expected);
        }
    }

    // the sort's working memory is held only while sorting, and only the buffered rows and one batch of group state are
    // live while groups are evaluated
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testGroupedEvaluationHoldsOneBatch(boolean flatSortBufferEnabled)
    {
        TestingAggregationFunction arrayAgg = FUNCTION_RESOLUTION.getAggregateFunction("array_agg", fromTypes(BIGINT));
        int groupCount = 20_000;
        int valuesPerGroup = 20;
        int[] groupIds = new int[2 * groupCount * valuesPerGroup];
        long[] values = new long[groupIds.length];
        int row = 0;
        for (int copy = 0; copy < 2; copy++) {
            for (int group = 0; group < groupCount; group++) {
                for (int value = 0; value < valuesPerGroup; value++) {
                    groupIds[row] = group;
                    values[row] = value;
                    row++;
                }
            }
        }
        Block valueBlock = new LongArrayBlock(values.length, Optional.empty(), values);

        GroupedAccumulator allGroups = arrayAgg.getDistinctFactory().createGroupedAccumulator(ImmutableList.of());
        allGroups.setGroupCount(groupCount);
        addInput(allGroups, groupIds, valueBlock);
        long allGroupsSize = allGroups.getEstimatedSize();

        GroupedAccumulator accumulator = createKeyOrderedFactory(arrayAgg, BIGINT, DataSize.of(1, MEGABYTE), flatSortBufferEnabled).createGroupedAccumulator(ImmutableList.of());
        accumulator.setGroupCount(groupCount);
        addInput(accumulator, groupIds, valueBlock, valueBlock);

        List<Long> sizeAtUpdate = new ArrayList<>();
        accumulator.prepareFinal(() -> {
            sizeAtUpdate.add(accumulator.getEstimatedSize());
            return true;
        });
        long bufferedRowsSize = accumulator.getEstimatedSize();
        evaluateFinal(arrayAgg, accumulator, groupCount);

        assertThat(accumulator.getEstimatedSize()).isLessThan(bufferedRowsSize);
        // the first update reports the sort's working memory before sorting, and the next reports the first batch
        assertThat(sizeAtUpdate).hasSizeGreaterThan(2);
        assertThat(sizeAtUpdate.subList(0, 2)).allSatisfy(size -> assertThat(size).isGreaterThan(bufferedRowsSize));
        assertThat(sizeAtUpdate).allSatisfy(size -> assertThat(size).isLessThan(bufferedRowsSize + allGroupsSize / 2));
    }

    // a group before the current batch is rejected
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testGroupedEvaluationRejectsEarlierGroup(boolean flatSortBufferEnabled)
    {
        TestingAggregationFunction arrayAgg = FUNCTION_RESOLUTION.getAggregateFunction("array_agg", fromTypes(BIGINT));
        int[] groupIds = new int[100_001];
        groupIds[groupIds.length - 1] = 1;
        Block values = new LongArrayBlock(groupIds.length, Optional.empty(), LongStream.range(0, groupIds.length).toArray());

        GroupedAccumulator accumulator = createKeyOrderedFactory(arrayAgg, BIGINT, DataSize.ofBytes(1), flatSortBufferEnabled).createGroupedAccumulator(ImmutableList.of());
        accumulator.setGroupCount(2);
        addInput(accumulator, groupIds, values, values);
        accumulator.prepareFinal(UpdateMemory.NOOP);
        BlockBuilder output = arrayAgg.getFinalType().createBlockBuilder(null, 2);
        accumulator.evaluateFinal(1, output);

        assertThatThrownBy(() -> accumulator.evaluateFinal(0, output))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("groupId 0 precedes the current batch starting at 1");
    }

    // prepareFinal reports memory while it replays the buffered rows into the delegate
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testNonGroupedPrepareFinalReportsMemoryWhileReplaying(boolean flatSortBufferEnabled)
    {
        TestingAggregationFunction arrayAgg = FUNCTION_RESOLUTION.getAggregateFunction("array_agg", fromTypes(BIGINT));
        Accumulator accumulator = createValueOrderedFactory(arrayAgg, flatSortBufferEnabled).createAccumulator(ImmutableList.of());

        int positionsPerPage = 100_000;
        for (int page = 0; page < 4; page++) {
            long[] values = new long[positionsPerPage];
            for (int i = 0; i < positionsPerPage; i++) {
                values[i] = ((long) page * positionsPerPage) + i;
            }
            accumulator.addInput(
                    new Page(new LongArrayBlock(positionsPerPage, Optional.empty(), values)),
                    AggregationMask.createSelectAll(positionsPerPage));
        }
        long bufferedPagesSize = accumulator.getEstimatedSize();

        List<Long> sizeAtUpdate = new ArrayList<>();
        UpdateMemory updateMemory = () -> {
            sizeAtUpdate.add(accumulator.getEstimatedSize());
            return true;
        };
        accumulator.prepareFinal(updateMemory);

        // at most one update is before the replay, for the sort's working memory
        assertThat(sizeAtUpdate).hasSizeGreaterThan(2);
        assertThat(sizeAtUpdate.subList(0, sizeAtUpdate.size() - 1)).allSatisfy(size -> assertThat(size).isGreaterThan(bufferedPagesSize));
        // the last update reports the size after the buffered pages are released
        assertThat(sizeAtUpdate.getLast())
                .isEqualTo(accumulator.getEstimatedSize())
                .isLessThan(bufferedPagesSize);
    }

    // prepareFinal resumes from the next sorted page after each yield
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testNonGroupedPrepareFinalResumesAfterYield(boolean flatSortBufferEnabled)
    {
        TestingAggregationFunction arrayAgg = FUNCTION_RESOLUTION.getAggregateFunction("array_agg", fromTypes(BIGINT));
        Accumulator accumulator = createValueOrderedFactory(arrayAgg, flatSortBufferEnabled).createAccumulator(ImmutableList.of());

        int positionsPerPage = 100_000;
        int pageCount = 4;
        long rows = (long) pageCount * positionsPerPage;
        for (int page = 0; page < pageCount; page++) {
            long[] values = new long[positionsPerPage];
            for (int i = 0; i < positionsPerPage; i++) {
                values[i] = rows - 1 - ((long) page * positionsPerPage) - i;
            }
            accumulator.addInput(
                    new Page(new LongArrayBlock(positionsPerPage, Optional.empty(), values)),
                    AggregationMask.createSelectAll(positionsPerPage));
        }

        // one yield after each sorted page but the last, then one after the buffered pages are released, and the flat sort
        // also yields before sorting
        int yields = 0;
        while (!accumulator.prepareFinal(() -> false)) {
            yields++;
        }
        assertThat(yields).isGreaterThan(2);

        BlockBuilder output = arrayAgg.getFinalType().createBlockBuilder(null, 1);
        accumulator.evaluateFinal(output);
        Block values = (Block) arrayAgg.getFinalType().getObject(output.build(), 0);
        assertThat(toValues(BIGINT, values)).isEqualTo(LongStream.range(0, rows).boxed().collect(toImmutableList()));
    }

    // the sort's working memory is reported before sorting, when prepareFinal can yield, and released with the buffered rows
    @Test
    public void testNonGroupedReportsSortWorkingMemory()
    {
        TestingAggregationFunction arrayAgg = FUNCTION_RESOLUTION.getAggregateFunction("array_agg", fromTypes(BIGINT));
        Accumulator accumulator = createValueOrderedFactory(arrayAgg, true).createAccumulator(ImmutableList.of());

        // enough rows for the radix sort, few enough for one sorted page
        int rows = 10_000;
        AggregationMask mask = AggregationMask.createSelectAll(rows);
        accumulator.addInput(new Page(new LongArrayBlock(rows, Optional.empty(), LongStream.range(0, rows).map(value -> rows - 1 - value).toArray())), mask);
        long bufferedRowsSize = accumulator.getEstimatedSize();

        List<Long> sizeAtUpdate = new ArrayList<>();
        UpdateMemory blockedMemory = () -> {
            sizeAtUpdate.add(accumulator.getEstimatedSize());
            return false;
        };
        assertThat(accumulator.prepareFinal(blockedMemory)).isFalse();
        assertThat(sizeAtUpdate).singleElement().satisfies(size -> assertThat(size).isGreaterThan(bufferedRowsSize));
        assertThatThrownBy(() -> accumulator.addInput(new Page(createLongsBlock(0)), AggregationMask.createSelectAll(1)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("prepareFinal() already called");
        assertThat(accumulator.prepareFinal(UpdateMemory.NOOP)).isTrue();

        // only the state of the sorted values is left
        Block sortedValues = new LongArrayBlock(rows, Optional.empty(), LongStream.range(0, rows).toArray());
        Accumulator expected = arrayAgg.getFactory().createAccumulator(ImmutableList.of());
        expected.addInput(new Page(sortedValues), mask);
        assertThat(accumulator.getEstimatedSize()).isEqualTo(expected.getEstimatedSize());

        BlockBuilder output = arrayAgg.getFinalType().createBlockBuilder(null, 1);
        accumulator.evaluateFinal(output);
        assertThat(toValues(BIGINT, (Block) arrayAgg.getFinalType().getObject(output.build(), 0))).isEqualTo(toValues(BIGINT, sortedValues));
    }

    // without input, the result without groups is null, and there is no group to evaluate
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testNoInputRows(boolean flatSortBufferEnabled)
    {
        TestingAggregationFunction arrayAgg = FUNCTION_RESOLUTION.getAggregateFunction("array_agg", fromTypes(BIGINT));
        OrderedAccumulatorFactory factory = createValueOrderedFactory(arrayAgg, flatSortBufferEnabled);

        Accumulator accumulator = factory.createAccumulator(ImmutableList.of());
        assertThat(accumulator.prepareFinal(UpdateMemory.NOOP)).isTrue();
        BlockBuilder output = arrayAgg.getFinalType().createBlockBuilder(null, 1);
        accumulator.evaluateFinal(output);
        assertThat(output.build().isNull(0)).isTrue();

        GroupedAccumulator groupedAccumulator = factory.createGroupedAccumulator(ImmutableList.of());
        groupedAccumulator.setGroupCount(0);
        groupedAccumulator.prepareFinal(UpdateMemory.NOOP);
        assertThatThrownBy(() -> groupedAccumulator.evaluateFinal(0, output))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("groupId 0 is not below group count 0");
    }

    // rows ordered by a ROW or an ARRAY are sorted with a pages index even when the flat sort buffer is enabled
    @Test
    public void testRowAndArrayKeysUsePagesIndex()
    {
        TestingAggregationFunction arrayAgg = FUNCTION_RESOLUTION.getAggregateFunction("array_agg", fromTypes(BIGINT));
        int groupCount = 10;
        List<Row> rows = new ArrayList<>();
        for (long value = 0; value < 1_000; value++) {
            long key = value % 7;
            rows.add(new Row((int) (value % groupCount), key == 0 ? null : key, value));
        }
        List<Row> sortedRows = rows.stream()
                .sorted(KEY_ORDERING)
                .collect(toImmutableList());
        Collections.shuffle(rows, new Random(42));
        int[] groupIds = rows.stream().mapToInt(Row::groupId).toArray();
        Block values = createLongsBlock(rows.stream().map(Row::value).toList());
        Map<Type, Block> keysByType = ImmutableMap.of(
                RowType.anonymousRow(BIGINT), createRowBlock(ImmutableList.of(BIGINT), rows.stream().map(row -> row.key() == null ? null : new Object[] {row.key()}).toArray(Object[][]::new)),
                new ArrayType(BIGINT), createArrayBigintBlock(rows.stream().map(row -> row.key() == null ? null : ImmutableList.of(row.key())).toList()));

        keysByType.forEach((keyType, keys) -> {
            OrderedAccumulatorFactory factory = createKeyOrderedFactory(arrayAgg, BIGINT, keyType, DataSize.of(1, MEGABYTE), true);
            assertThat(factory.usesFlatSortBuffer()).isFalse();

            Accumulator accumulator = factory.createAccumulator(ImmutableList.of());
            accumulator.addInput(new Page(values, keys), AggregationMask.createSelectAll(rows.size()));
            assertThat(accumulator.prepareFinal(UpdateMemory.NOOP)).isTrue();
            BlockBuilder output = arrayAgg.getFinalType().createBlockBuilder(null, 1);
            accumulator.evaluateFinal(output);
            assertThat(toValues(BIGINT, (Block) arrayAgg.getFinalType().getObject(output.build(), 0))).isEqualTo(sortedRows.stream().map(Row::value).toList());

            GroupedAccumulator groupedAccumulator = factory.createGroupedAccumulator(ImmutableList.of());
            groupedAccumulator.setGroupCount(groupCount);
            addInput(groupedAccumulator, groupIds, values, keys);
            groupedAccumulator.prepareFinal(UpdateMemory.NOOP);
            assertGroupValues(
                    arrayAgg,
                    evaluateFinal(arrayAgg, groupedAccumulator, groupCount),
                    sortedRows.stream().collect(groupingBy(Row::groupId, mapping(Row::value, toList()))));
        });
    }

    private static int valueCount(int group)
    {
        // groups ending in 0 or 9 are empty, and group 501 spans several sorted pages
        if (group % 10 == 0 || group % 10 == 9) {
            return 0;
        }
        if (group == 501) {
            return 100_000;
        }
        return 50;
    }

    private static boolean isSelected(int index)
    {
        // the second input page selects no rows, the third selects every row and the rest select two of every three rows
        int page = index / POSITIONS_PER_INPUT_PAGE;
        return page == 2 || (page != 1 && index % 3 != 0);
    }

    private static void addInput(GroupedAccumulator accumulator, int[] groupIds, Block... columns)
    {
        boolean[] selected = new boolean[groupIds.length];
        Arrays.fill(selected, true);
        addInput(accumulator, groupIds, selected, columns);
    }

    private static void addInput(GroupedAccumulator accumulator, int[] groupIds, boolean[] selected, Block... columns)
    {
        for (int start = 0; start < groupIds.length; start += POSITIONS_PER_INPUT_PAGE) {
            int positionCount = min(POSITIONS_PER_INPUT_PAGE, groupIds.length - start);
            int[] selectedPositions = new int[positionCount];
            int selectedPositionCount = 0;
            for (int position = 0; position < positionCount; position++) {
                if (selected[start + position]) {
                    selectedPositions[selectedPositionCount] = position;
                    selectedPositionCount++;
                }
            }
            // the pages index retains the input, so each page gets its own copy
            Block[] pageColumns = new Block[columns.length];
            for (int channel = 0; channel < columns.length; channel++) {
                pageColumns[channel] = columns[channel].copyRegion(start, positionCount);
            }
            accumulator.addInput(
                    Arrays.copyOfRange(groupIds, start, start + positionCount),
                    new Page(positionCount, pageColumns),
                    AggregationMask.createSelectedPositions(positionCount, selectedPositions, selectedPositionCount));
        }
    }

    private static Block evaluateFinal(TestingAggregationFunction arrayAgg, GroupedAccumulator accumulator, int groupCount)
    {
        BlockBuilder output = arrayAgg.getFinalType().createBlockBuilder(null, groupCount);
        for (int group = 0; group < groupCount; group++) {
            accumulator.evaluateFinal(group, output);
        }
        return output.build();
    }

    private static void assertGroupValues(TestingAggregationFunction arrayAgg, Block result, Map<Integer, ? extends List<?>> expected)
    {
        Type elementType = ((ArrayType) arrayAgg.getFinalType()).getElementType();
        for (int group = 0; group < result.getPositionCount(); group++) {
            if (expected.containsKey(group)) {
                assertThat(toValues(elementType, (Block) arrayAgg.getFinalType().getObject(result, group))).isEqualTo(expected.get(group));
            }
            else {
                assertThat(result.isNull(group)).isTrue();
            }
        }
    }

    private static List<Object> toValues(Type type, Block block)
    {
        List<Object> values = new ArrayList<>();
        for (int position = 0; position < block.getPositionCount(); position++) {
            values.add(type.getObjectValue(block, position));
        }
        return values;
    }

    // array_agg(value ORDER BY value) over a page of (value)
    private static OrderedAccumulatorFactory createValueOrderedFactory(TestingAggregationFunction arrayAgg, boolean flatSortBufferEnabled)
    {
        OrderedAccumulatorFactory factory = new OrderedAccumulatorFactory(
                arrayAgg.getFactory(),
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),      // argument channels
                ImmutableList.of(0),      // order-by channels
                ImmutableList.of(ASC_NULLS_LAST),
                new PagesIndex.TestingFactory(false),
                flatSortBufferEnabled,
                FLAT_SORT_CODEC_COMPILER);
        assertThat(factory.usesFlatSortBuffer()).isEqualTo(flatSortBufferEnabled);
        return factory;
    }

    // array_agg(DISTINCT value ORDER BY key DESC NULLS FIRST, value ASC NULLS LAST) over a page of (value, key)
    private static OrderedAccumulatorFactory createKeyOrderedFactory(TestingAggregationFunction arrayAgg, Type valueType, DataSize maxBatchSize, boolean flatSortBufferEnabled)
    {
        OrderedAccumulatorFactory factory = createKeyOrderedFactory(arrayAgg, valueType, BIGINT, maxBatchSize, flatSortBufferEnabled);
        assertThat(factory.usesFlatSortBuffer()).isEqualTo(flatSortBufferEnabled);
        return factory;
    }

    private static OrderedAccumulatorFactory createKeyOrderedFactory(TestingAggregationFunction arrayAgg, Type valueType, Type keyType, DataSize maxBatchSize, boolean flatSortBufferEnabled)
    {
        return new OrderedAccumulatorFactory(
                arrayAgg.getDistinctFactory(),
                ImmutableList.of(valueType, keyType),
                ImmutableList.of(0),      // argument channels
                ImmutableList.of(1, 0),   // order-by channels
                ImmutableList.of(DESC_NULLS_FIRST, ASC_NULLS_LAST),
                new PagesIndex.TestingFactory(false),
                flatSortBufferEnabled,
                FLAT_SORT_CODEC_COMPILER,
                maxBatchSize);
    }

    private record Row(int groupId, Long key, Long value)
    {
        // sorts like the value
        public String stringValue()
        {
            return value == null ? null : "value %06d".formatted(value);
        }
    }
}
