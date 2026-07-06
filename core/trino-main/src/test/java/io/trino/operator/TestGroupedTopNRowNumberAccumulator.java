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
package io.trino.operator;

import io.trino.array.LongBigArray;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongArraySet;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

public class TestGroupedTopNRowNumberAccumulator
{
    @Test
    public void testSingleGroupTopN1()
    {
        testSingleGroupTopN1(false);
        testSingleGroupTopN1(true);
    }

    private void testSingleGroupTopN1(boolean usePrefixes)
    {
        int topN = 1;
        List<Long> evicted = new LongArrayList();
        GroupedTopNRowNumberAccumulator accumulator = new GroupedTopNRowNumberAccumulator(Long::compare, topN, evicted::add, usePrefixes);
        accumulator.verifyIntegrity();

        TestingRowReference rowReference = new TestingRowReference();

        // Add one row to fill the group
        rowReference.setRowId(0);
        assertThat(accumulator.add(0, rowReference, coarsePrefix(0))).isTrue();
        accumulator.verifyIntegrity();
        assertThat(rowReference.isRowIdExtracted()).isTrue();
        assertThat(evicted).isEmpty();

        // Add a row which should be ignored because it is not in the topN and group is full
        rowReference.setRowId(1);
        assertThat(accumulator.add(0, rowReference, coarsePrefix(1))).isFalse();
        accumulator.verifyIntegrity();
        assertThat(rowReference.isRowIdExtracted()).isFalse();
        assertThat(evicted).isEmpty();

        // Add a row which should replace the existing buffered row
        rowReference.setRowId(-1);
        assertThat(accumulator.add(0, rowReference, coarsePrefix(-1))).isTrue();
        accumulator.verifyIntegrity();
        assertThat(rowReference.isRowIdExtracted()).isTrue();
        assertThat(evicted).isEqualTo(Arrays.asList(0L));

        LongBigArray rowIdOutput = new LongBigArray();
        assertThat(accumulator.drainTo(0, rowIdOutput)).isEqualTo(1);
        accumulator.verifyIntegrity();
        assertThat(rowIdOutput.get(0)).isEqualTo(-1);
    }

    @Test
    public void testSingleGroupTopN2()
    {
        testSingleGroupTopN2(false);
        testSingleGroupTopN2(true);
    }

    private void testSingleGroupTopN2(boolean usePrefixes)
    {
        int topN = 2;
        List<Long> evicted = new LongArrayList();
        GroupedTopNRowNumberAccumulator accumulator = new GroupedTopNRowNumberAccumulator(Long::compare, topN, evicted::add, usePrefixes);
        accumulator.verifyIntegrity();

        TestingRowReference rowReference = new TestingRowReference();

        // Add one row to the group
        rowReference.setRowId(0);
        assertThat(accumulator.add(0, rowReference, coarsePrefix(0))).isTrue();
        accumulator.verifyIntegrity();
        assertThat(rowReference.isRowIdExtracted()).isTrue();
        assertThat(evicted).isEmpty();

        // Add another row to fill the group
        rowReference.setRowId(1);
        assertThat(accumulator.add(0, rowReference, coarsePrefix(1))).isTrue();
        accumulator.verifyIntegrity();
        assertThat(rowReference.isRowIdExtracted()).isTrue();
        assertThat(evicted).isEmpty();

        // Add a row which should be ignored because it is not in the topN and group is full
        rowReference.setRowId(2);
        assertThat(accumulator.add(0, rowReference, coarsePrefix(2))).isFalse();
        accumulator.verifyIntegrity();
        assertThat(rowReference.isRowIdExtracted()).isFalse();
        assertThat(evicted).isEmpty();

        // Add a row which should replace the leaf of the heap
        rowReference.setRowId(-2);
        assertThat(accumulator.add(0, rowReference, coarsePrefix(-2))).isTrue();
        accumulator.verifyIntegrity();
        assertThat(rowReference.isRowIdExtracted()).isTrue();
        assertThat(evicted).isEqualTo(Arrays.asList(1L));

        // Add a row which should replace the root of the heap
        rowReference.setRowId(-1);
        assertThat(accumulator.add(0, rowReference, coarsePrefix(-1))).isTrue();
        accumulator.verifyIntegrity();
        assertThat(rowReference.isRowIdExtracted()).isTrue();
        assertThat(evicted).isEqualTo(Arrays.asList(1L, 0L));

        LongBigArray rowIdOutput = new LongBigArray();
        assertThat(accumulator.drainTo(0, rowIdOutput)).isEqualTo(2);
        accumulator.verifyIntegrity();
        assertThat(rowIdOutput.get(0)).isEqualTo(-2);
        assertThat(rowIdOutput.get(1)).isEqualTo(-1);
    }

    @Test
    public void testSingleGroupTopN2PartialFill()
    {
        int topN = 2;
        List<Long> evicted = new LongArrayList();
        GroupedTopNRowNumberAccumulator accumulator = new GroupedTopNRowNumberAccumulator(Long::compare, topN, evicted::add, false);
        accumulator.verifyIntegrity();

        // Add 1 row to partially fill the top N of 2 before draining
        TestingRowReference rowReference = new TestingRowReference();
        rowReference.setRowId(0);
        assertThat(accumulator.add(0, rowReference, 0)).isTrue();
        accumulator.verifyIntegrity();
        assertThat(rowReference.isRowIdExtracted()).isTrue();
        assertThat(evicted).isEmpty();

        LongBigArray rowIdOutput = new LongBigArray();
        assertThat(accumulator.drainTo(0, rowIdOutput)).isEqualTo(1);
        accumulator.verifyIntegrity();
        assertThat(rowIdOutput.get(0)).isEqualTo(0);
    }

    @Test
    public void testSingleGroupTopN4PartialFill()
    {
        int topN = 4;
        List<Long> evicted = new LongArrayList();
        GroupedTopNRowNumberAccumulator accumulator = new GroupedTopNRowNumberAccumulator(Long::compare, topN, evicted::add, false);
        accumulator.verifyIntegrity();

        // Add 2 rows to partially fill the top N of 4 before draining
        TestingRowReference rowReference = new TestingRowReference();
        rowReference.setRowId(0);
        assertThat(accumulator.add(0, rowReference, 0)).isTrue();
        accumulator.verifyIntegrity();
        rowReference.setRowId(1);
        assertThat(accumulator.add(0, rowReference, 0)).isTrue();
        accumulator.verifyIntegrity();
        assertThat(rowReference.isRowIdExtracted()).isTrue();
        assertThat(evicted).isEmpty();

        LongBigArray rowIdOutput = new LongBigArray();
        assertThat(accumulator.drainTo(0, rowIdOutput)).isEqualTo(2);
        accumulator.verifyIntegrity();
        assertThat(rowIdOutput.get(0)).isEqualTo(0);
        assertThat(rowIdOutput.get(1)).isEqualTo(1);
    }

    @Test
    public void testMultipleGroups()
    {
        testMultipleGroups(false);
        testMultipleGroups(true);
    }

    private void testMultipleGroups(boolean usePrefixes)
    {
        int groupCount = 10;
        int topN = 100;
        Set<Long> evicted = new LongArraySet();
        GroupedTopNRowNumberAccumulator accumulator = new GroupedTopNRowNumberAccumulator(Long::compare, topN, evicted::add, usePrefixes);
        accumulator.verifyIntegrity();

        // Fill every group with monotonically increasing elements
        TestingRowReference rowReference = new TestingRowReference();
        int bulkInsertionCount = topN * groupCount;
        Set<Long> firstInsertionBatch = new LongArraySet();
        for (int i = bulkInsertionCount; i < bulkInsertionCount * 2; i++) {
            rowReference.setRowId(i);
            int groupId = i % groupCount;
            assertThat(accumulator.add(groupId, rowReference, coarsePrefix(i))).isTrue();
            accumulator.verifyIntegrity();
            assertThat(rowReference.isRowIdExtracted()).isTrue();
            assertThat(evicted).isEmpty();
            firstInsertionBatch.add((long) i);
        }

        // Larger elements will be rejected at add() time
        for (int i = bulkInsertionCount * 2; i < bulkInsertionCount * 3; i++) {
            rowReference.setRowId(i);
            int groupId = i % groupCount;
            assertThat(accumulator.add(groupId, rowReference, coarsePrefix(i))).isFalse();
            accumulator.verifyIntegrity();
            assertThat(rowReference.isRowIdExtracted()).isFalse();
            assertThat(evicted).isEmpty();
        }

        // Add monotonically decreasing smaller elements to force every group to be fully replaced
        for (int i = bulkInsertionCount - 1; i >= 0; i--) {
            rowReference.setRowId(i);
            int groupId = i % groupCount;
            assertThat(accumulator.add(groupId, rowReference, coarsePrefix(i))).isTrue();
            accumulator.verifyIntegrity();
            assertThat(rowReference.isRowIdExtracted()).isTrue();
        }

        // Everything from the first insertion batch should now be evicted.
        assertThat(evicted).isEqualTo(firstInsertionBatch);

        // Verify that draining produces the expected data in sorted order
        LongBigArray rowIdOutput = new LongBigArray();
        for (int i = 0; i < groupCount; i++) {
            assertThat(accumulator.drainTo(i, rowIdOutput)).isEqualTo(topN);
            accumulator.verifyIntegrity();
            for (int j = 0; j < topN; j++) {
                assertThat(rowIdOutput.get(j)).isEqualTo(j * groupCount + i);
            }
        }
    }

    @Test
    public void testEmptyDrain()
    {
        int topN = 1;
        List<Long> evicted = new LongArrayList();
        GroupedTopNRowNumberAccumulator accumulator = new GroupedTopNRowNumberAccumulator(Long::compare, topN, evicted::add, false);
        accumulator.verifyIntegrity();

        TestingRowReference rowReference = new TestingRowReference();
        rowReference.setRowId(0);
        // Adding groupId 1 implies that groupId 0 also exists, but has no data yet.
        accumulator.add(1, rowReference, 0);
        accumulator.verifyIntegrity();

        LongBigArray rowIdOutput = new LongBigArray();
        assertThat(accumulator.drainTo(0, rowIdOutput)).isEqualTo(0);
        accumulator.verifyIntegrity();
    }

    @Test
    public void testDisableSortKeyPrefixesMidStream()
    {
        // Use enough nodes that 4 longs/node exceeds one LongBigArray segment (1024 longs) while 3 longs/node fits in one
        int topN = 300;
        List<Long> evicted = new LongArrayList();
        GroupedTopNRowNumberAccumulator accumulator = new GroupedTopNRowNumberAccumulator(Long::compare, topN, evicted::add, true);
        TestingRowReference rowReference = new TestingRowReference();

        for (long i = topN; i < topN * 2L; i++) {
            rowReference.setRowId(i);
            accumulator.add(0, rowReference, coarsePrefix(i));
        }
        long sizeWithPrefixes = accumulator.sizeOf();

        accumulator.disableSortKeyPrefixes();
        assertThat(accumulator.sizeOf()).isLessThan(sizeWithPrefixes);
        accumulator.verifyIntegrity();

        for (long i = 0; i < topN; i++) {
            rowReference.setRowId(i);
            accumulator.add(0, rowReference, 0);
            accumulator.verifyIntegrity();
        }

        LongBigArray rowIdOutput = new LongBigArray();
        assertThat(accumulator.drainTo(0, rowIdOutput)).isEqualTo(topN);
        for (int i = 0; i < topN; i++) {
            assertThat(rowIdOutput.get(i)).isEqualTo(i);
        }
    }

    @Test
    public void testSortKeyPrefixDecidesTiesSkipsComparator()
    {
        int topN = 3;
        List<Long> evicted = new LongArrayList();
        RowIdComparisonStrategy throwingStrategy = (_, _) -> {
            throw new AssertionError("Comparator must not be called when sortKeyPrefixDecidesTies is true");
        };
        GroupedTopNRowNumberAccumulator accumulator = new GroupedTopNRowNumberAccumulator(throwingStrategy, topN, evicted::add, true, true);
        TestingRowReference rowReference = new TestingRowReference();

        for (long i = 0; i < 20; i++) {
            rowReference.setRowId(i);
            accumulator.add(0, rowReference, (i % 4) ^ Long.MIN_VALUE);
            accumulator.verifyIntegrity();
        }

        LongBigArray rowIdOutput = new LongBigArray();
        assertThat(accumulator.drainTo(0, rowIdOutput)).isEqualTo(topN);
        for (int i = 0; i < topN; i++) {
            assertThat(rowIdOutput.get(i) % 4).isEqualTo(0);
        }
    }

    private static long coarsePrefix(long rowId)
    {
        // Deliberately coarse order-preserving prefix so adjacent row IDs collide on prefix and exercise comparator tie-breaking
        return (rowId >> 2) ^ Long.MIN_VALUE;
    }

    private static class TestingRowReference
            implements RowReference
    {
        private long rowId;
        private boolean rowIdExtracted;

        public void setRowId(long rowId)
        {
            this.rowId = rowId;
            rowIdExtracted = false;
        }

        public boolean isRowIdExtracted()
        {
            return rowIdExtracted;
        }

        @Override
        public int compareTo(RowIdComparisonStrategy strategy, long otherRowId)
        {
            return strategy.compare(rowId, otherRowId);
        }

        @Override
        public boolean equals(RowIdHashStrategy strategy, long otherRowId)
        {
            return strategy.equals(rowId, otherRowId);
        }

        @Override
        public long hash(RowIdHashStrategy strategy)
        {
            return strategy.hashCode(rowId);
        }

        @Override
        public long allocateRowId()
        {
            rowIdExtracted = true;
            return rowId;
        }
    }
}
