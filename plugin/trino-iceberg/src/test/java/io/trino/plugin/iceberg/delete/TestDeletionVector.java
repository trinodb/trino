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
package io.trino.plugin.iceberg.delete;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.connector.SourcePage;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;

class TestDeletionVector
{
    @Test
    void testEmptyBuilder()
    {
        assertThat(DeletionVector.builder().build()).isEmpty();
    }

    @Test
    void testBasicOperations()
    {
        DeletionVector vector = DeletionVector.builder()
                .add(0)
                .add(5)
                .add(100)
                .build()
                .orElseThrow();

        assertThat(vector.isRowDeleted(0)).isTrue();
        assertThat(vector.isRowDeleted(5)).isTrue();
        assertThat(vector.isRowDeleted(100)).isTrue();
        assertThat(vector.isRowDeleted(1)).isFalse();
        assertThat(vector.isRowDeleted(99)).isFalse();
        assertThat(vector.cardinality()).isEqualTo(3);
    }

    @Test
    void testLargePositions()
    {
        long largePos = (1L << 33) + 42;
        DeletionVector vector = DeletionVector.builder()
                .add(largePos)
                .add(10)
                .build()
                .orElseThrow();

        assertThat(vector.isRowDeleted(largePos)).isTrue();
        assertThat(vector.isRowDeleted(10)).isTrue();
        assertThat(vector.isRowDeleted(42)).isFalse();
        assertThat(vector.cardinality()).isEqualTo(2);
    }

    @Test
    void testForEachDeletedRow()
    {
        DeletionVector vector = DeletionVector.builder()
                .add(1)
                .add(3)
                .add(5)
                .build()
                .orElseThrow();

        List<Long> deletedRows = new ArrayList<>();
        vector.forEachDeletedRow(deletedRows::add);

        assertThat(deletedRows).containsExactly(1L, 3L, 5L);
    }

    @Test
    void testSerializeDeserialize()
    {
        DeletionVector original = DeletionVector.builder()
                .add(1)
                .add(100)
                .add(1000)
                .build()
                .orElseThrow();

        Slice serialized = original.serialize();
        DeletionVector deserialized = DeletionVector.builder()
                .deserialize(serialized)
                .build()
                .orElseThrow();

        assertThat(deserialized.cardinality()).isEqualTo(original.cardinality());
        assertThat(deserialized.isRowDeleted(1)).isTrue();
        assertThat(deserialized.isRowDeleted(100)).isTrue();
        assertThat(deserialized.isRowDeleted(1000)).isTrue();
        assertThat(deserialized.isRowDeleted(2)).isFalse();
    }

    @Test
    void testDeserializeSliceWithNonZeroOffset()
    {
        DeletionVector original = DeletionVector.builder()
                .add(1)
                .add(100)
                .add(1000)
                .build()
                .orElseThrow();

        Slice serialized = original.serialize();
        Slice buffer = Slices.allocate(serialized.length() + 10);
        buffer.setBytes(7, serialized);
        DeletionVector deserialized = DeletionVector.builder()
                .deserialize(buffer.slice(7, serialized.length()))
                .build()
                .orElseThrow();

        assertThat(deserialized.cardinality()).isEqualTo(3);
        assertThat(deserialized.isRowDeleted(1)).isTrue();
        assertThat(deserialized.isRowDeleted(100)).isTrue();
        assertThat(deserialized.isRowDeleted(1000)).isTrue();
    }

    @Test
    void testSerializeDeserializeMultiplePositionsSameKey()
    {
        // Multiple positions in the same bitmap (same high 32 bits)
        DeletionVector original = DeletionVector.builder()
                .add(1)
                .add(2)
                .add(3)
                .add(100)
                .add(1000)
                .add(10000)
                .build()
                .orElseThrow();

        Slice serialized = original.serialize();
        DeletionVector deserialized = DeletionVector.builder()
                .deserialize(serialized)
                .build()
                .orElseThrow();

        assertThat(deserialized.cardinality()).isEqualTo(6);
        assertThat(deserialized.isRowDeleted(1)).isTrue();
        assertThat(deserialized.isRowDeleted(2)).isTrue();
        assertThat(deserialized.isRowDeleted(3)).isTrue();
        assertThat(deserialized.isRowDeleted(100)).isTrue();
        assertThat(deserialized.isRowDeleted(1000)).isTrue();
        assertThat(deserialized.isRowDeleted(10000)).isTrue();
        assertThat(deserialized.isRowDeleted(4)).isFalse();
    }

    @Test
    void testAddAllDeletionVector()
    {
        DeletionVector first = DeletionVector.builder()
                .add(1)
                .add(2)
                .build()
                .orElseThrow();

        DeletionVector second = DeletionVector.builder()
                .add(3)
                .add(4)
                .build()
                .orElseThrow();

        DeletionVector merged = DeletionVector.builder()
                .addAll(first)
                .addAll(second)
                .build()
                .orElseThrow();

        assertThat(merged.cardinality()).isEqualTo(4);
        assertThat(merged.isRowDeleted(1)).isTrue();
        assertThat(merged.isRowDeleted(2)).isTrue();
        assertThat(merged.isRowDeleted(3)).isTrue();
        assertThat(merged.isRowDeleted(4)).isTrue();
    }

    @Test
    void testAddAllBuilder()
    {
        DeletionVector.Builder first = DeletionVector.builder()
                .add(10)
                .add(20);

        DeletionVector.Builder second = DeletionVector.builder()
                .add(30)
                .add(40);

        DeletionVector merged = first.addAll(second).build().orElseThrow();

        assertThat(merged.cardinality()).isEqualTo(4);
        assertThat(merged.isRowDeleted(10)).isTrue();
        assertThat(merged.isRowDeleted(20)).isTrue();
        assertThat(merged.isRowDeleted(30)).isTrue();
        assertThat(merged.isRowDeleted(40)).isTrue();
    }

    @Test
    void testSparseArrayKeys()
    {
        long key0Pos = 100;
        long key3Pos = (3L << 32) + 200;

        DeletionVector vector = DeletionVector.builder()
                .add(key0Pos)
                .add(key3Pos)
                .build()
                .orElseThrow();

        assertThat(vector.isRowDeleted(key0Pos)).isTrue();
        assertThat(vector.isRowDeleted(key3Pos)).isTrue();
        assertThat(vector.isRowDeleted((1L << 32) + 100)).isFalse();
        assertThat(vector.isRowDeleted((2L << 32) + 100)).isFalse();
        assertThat(vector.cardinality()).isEqualTo(2);

        List<Long> deletedRows = new ArrayList<>();
        vector.forEachDeletedRow(deletedRows::add);
        assertThat(deletedRows).containsExactly(key0Pos, key3Pos);
    }

    @Test
    void testSerializeDeserializeLargePositions()
    {
        long key0Pos = 42;
        long key2Pos = (2L << 32) + 100;
        long key2Pos2 = (2L << 32) + 1000;
        long key2Pos3 = (2L << 32) + 10000;
        long key5Pos = (5L << 32) + 999;
        long key5Pos2 = (5L << 32) + 1000;
        long key5Pos3 = (5L << 32) + 1111;

        DeletionVector original = DeletionVector.builder()
                .add(key0Pos)
                .add(key2Pos)
                .add(key2Pos2)
                .add(key2Pos3)
                .add(key5Pos)
                .add(key5Pos2)
                .add(key5Pos3)
                .build()
                .orElseThrow();

        Slice serialized = original.serialize();
        DeletionVector deserialized = DeletionVector.builder()
                .deserialize(serialized)
                .build()
                .orElseThrow();

        assertThat(deserialized.cardinality()).isEqualTo(7);
        assertThat(deserialized.isRowDeleted(key0Pos)).isTrue();

        assertThat(deserialized.isRowDeleted(key2Pos - 1)).isFalse();
        assertThat(deserialized.isRowDeleted(key2Pos)).isTrue();
        assertThat(deserialized.isRowDeleted(key2Pos2)).isTrue();
        assertThat(deserialized.isRowDeleted(key2Pos3)).isTrue();
        assertThat(deserialized.isRowDeleted(key2Pos3 + 1)).isFalse();

        assertThat(deserialized.isRowDeleted(key5Pos - 1)).isFalse();
        assertThat(deserialized.isRowDeleted(key5Pos)).isTrue();
        assertThat(deserialized.isRowDeleted(key5Pos2)).isTrue();
        assertThat(deserialized.isRowDeleted(key5Pos3)).isTrue();
        assertThat(deserialized.isRowDeleted(key5Pos3 + 1)).isFalse();

        assertThat(deserialized.isRowDeleted((1L << 32) + 100)).isFalse();
    }

    @Test
    void testPageFilter()
    {
        long key1 = 1L << 32;

        // no deleted row on the page, so its positions pass through untouched
        Positions positions = Positions.range(8192);
        assertThat(deletionVector(LongStream.of(100_000)).createPageFilter(0).filterPositions(page(range(0, 8192)), positions)).isSameAs(positions);
        // every row on the page deleted
        assertPageFilter(deletionVector(LongStream.range(0, 8192)), range(0, 8192));
        // only the last row on the page deleted
        assertPageFilter(deletionVector(LongStream.of(8191)), range(0, 8192));
        // every row on the page deleted except the last
        assertPageFilter(deletionVector(LongStream.range(0, 8191)), range(0, 8192));
        // a few rows deleted
        assertPageFilter(deletionVector(LongStream.of(3, 700, 8191, 9000)), range(0, 8192));
        // many rows deleted, too many and too scattered for anything but a dense bitmap
        assertPageFilter(deletionVector(LongStream.range(0, 30_000).filter(position -> position % 3 == 0)), range(8192, 16_384));
        // a run of deleted rows that crosses from one page to the next, and from one bitmap container to the next
        assertPageFilter(deletionVector(LongStream.range(65_000, 66_000)), range(57_344, 65_536), range(65_536, 73_728));
        // gapped file positions, with deletes on rows of the page and on rows skipped between them
        assertPageFilter(deletionVector(LongStream.of(1, 3, 4, 101, 102, 16_382)), range(0, 16_384, 2));
        // gapped file positions, with deletes only on rows skipped between them
        assertPageFilter(deletionVector(LongStream.of(1, 3, 101, 16_381)), range(0, 16_384, 2));
        // file positions out of order
        assertPageFilter(deletionVector(LongStream.of(0, 5, 6, 99)), new long[] {7, 5, 99, 0, 3, 100, 6});
        // a page with positions selected by an earlier filter
        assertPageFilter(deletionVector(LongStream.of(6, 50, 99)), range(0, 100), new int[] {0, 1, 5, 7, 50, 99});
        // file positions that cross from one key to the next, deleted on both sides of the boundary
        assertPageFilter(deletionVector(LongStream.of(key1 - 50, key1 + 50, (3L << 32) + 5)), range(key1 - 100, key1 + 100));
        // file positions that cross from one key to the next, every row deleted
        assertPageFilter(deletionVector(LongStream.range(key1 - 100, key1 + 100)), range(key1 - 100, key1 + 100));
        // file positions that cross from one key to the next, deletes only after the crossing
        assertPageFilter(deletionVector(LongStream.of(key1 + 50)), range(key1 - 100, key1 + 100));
        // file positions that cross from one key to the next, every row before the crossing deleted and one after it
        assertPageFilter(deletionVector(LongStream.concat(LongStream.range(key1 - 100, key1), LongStream.of(key1 + 50))), range(key1 - 100, key1 + 100));
        // file positions that cross from one key to the next, deletes only outside the page, in keys 0 and 2
        assertPageFilter(deletionVector(LongStream.of(5, (2L << 32) + 5)), range(key1 - 100, key1 + 100));
        // file positions that cross past the last key of the vector, deletes only before the page
        assertPageFilter(deletionVector(LongStream.of(5)), range(key1 - 100, key1 + 100));
        // file positions that cross past the last key of the vector, every row before the crossing deleted
        assertPageFilter(deletionVector(LongStream.range(key1 - 100, key1)), range(key1 - 100, key1 + 100));
        // the largest file position, past the last deleted row
        assertPageFilter(deletionVector(LongStream.of(0)), new long[] {0, 1, Long.MAX_VALUE});
    }

    @Test
    void testPageFilterBlockLayouts()
    {
        DeletionVector deletionVector = deletionVector(LongStream.of(3, 100, 105));
        Block filePositions = new LongArrayBlock(110, Optional.empty(), range(0, 110));

        // a region that starts past the first value of its array
        assertThat(retainedPositions(deletionVector, filePositions.getRegion(100, 10))).containsExactly(1, 2, 3, 4, 6, 7, 8, 9);
        // a dictionary block
        assertThat(retainedPositions(deletionVector, DictionaryBlock.create(4, filePositions, new int[] {100, 101, 105, 106}))).containsExactly(1, 3);
    }

    @Test
    void testRetainedSizeInBytes()
    {
        assertThat(DeletionVector.builder().add(1).build().orElseThrow().retainedSizeInBytes()).isEqualTo(64);
        // a single high position grows the bitmap array to key + 1 slots, exercising the array size term
        assertThat(DeletionVector.builder().add(1).add(1024L << 32).build().orElseThrow().retainedSizeInBytes()).isEqualTo(4176);
        assertThat(DeletionVector.builder().add(1).retainedSizeInBytes()).isEqualTo(64);
    }

    @Test
    void testDeserializeThenAdd()
    {
        DeletionVector original = DeletionVector.builder()
                .add(1)
                .add(2)
                .build()
                .orElseThrow();

        Slice serialized = original.serialize();
        DeletionVector merged = DeletionVector.builder()
                .deserialize(serialized)
                .add(3)
                .add(4)
                .build()
                .orElseThrow();

        assertThat(merged.cardinality()).isEqualTo(4);
        assertThat(merged.isRowDeleted(1)).isTrue();
        assertThat(merged.isRowDeleted(2)).isTrue();
        assertThat(merged.isRowDeleted(3)).isTrue();
        assertThat(merged.isRowDeleted(4)).isTrue();
    }

    /**
     * Filters each page with one filter, as a split does, and checks the rows it retains against checking each row.
     */
    private static void assertPageFilter(DeletionVector deletionVector, long[]... pages)
    {
        PageFilter pageFilter = deletionVector.createPageFilter(0);
        for (long[] filePositions : pages) {
            assertPageFilter(deletionVector, pageFilter, filePositions, Positions.range(filePositions.length));
        }
    }

    private static void assertPageFilter(DeletionVector deletionVector, long[] filePositions, int[] selectedPositions)
    {
        assertPageFilter(deletionVector, deletionVector.createPageFilter(0), filePositions, Positions.list(selectedPositions.clone(), selectedPositions.length));
    }

    private static void assertPageFilter(DeletionVector deletionVector, PageFilter pageFilter, long[] filePositions, Positions positions)
    {
        List<Integer> expected = IntStream.range(0, positions.size())
                .map(positions::position)
                .filter(position -> !deletionVector.isRowDeleted(filePositions[position]))
                .boxed()
                .toList();

        Positions retained = pageFilter.filterPositions(page(filePositions), positions);
        assertThat(IntStream.range(0, retained.size()).map(retained::position).boxed().toList()).isEqualTo(expected);
    }

    /**
     * Builds the vector deserialized from its serialized form, as a split reads it.
     */
    private static DeletionVector deletionVector(LongStream deletedRows)
    {
        DeletionVector.Builder builder = DeletionVector.builder();
        deletedRows.forEach(builder::add);
        return DeletionVector.builder()
                .deserialize(builder.build().orElseThrow().serialize())
                .build()
                .orElseThrow();
    }

    private static int[] retainedPositions(DeletionVector deletionVector, Block filePositions)
    {
        Positions retained = deletionVector.createPageFilter(0)
                .filterPositions(SourcePage.create(new Page(filePositions)), Positions.range(filePositions.getPositionCount()));
        return IntStream.range(0, retained.size()).map(retained::position).toArray();
    }

    private static SourcePage page(long[] filePositions)
    {
        return SourcePage.create(new Page(new LongArrayBlock(filePositions.length, Optional.empty(), filePositions)));
    }

    private static long[] range(long start, long end)
    {
        return range(start, end, 1);
    }

    private static long[] range(long start, long end, long step)
    {
        return LongStream.iterate(start, position -> position < end, position -> position + step).toArray();
    }
}
