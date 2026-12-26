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

import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.toIntExact;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestRowReferencePageManager
{
    @Test
    public void testEmptyPage()
    {
        RowReferencePageManager pageManager = new RowReferencePageManager();
        Page page = createBigIntSingleBlockPage(0, 0);
        try (RowReferencePageManager.LoadCursor cursor = pageManager.add(page)) {
            assertThat(cursor.advance()).isFalse();
            assertThatThrownBy(cursor::allocateRowId)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("Not yet advanced");
        }
        assertThat(pageManager.getPageBytes()).isEqualTo(0);
    }

    @Test
    public void testSinglePageRowIds()
    {
        RowReferencePageManager pageManager = new RowReferencePageManager();

        RowIdComparisonStrategy strategy = (rowId1, rowId2) -> {
            long value1 = extractValue(pageManager, rowId1);
            long value2 = extractValue(pageManager, rowId2);
            return Long.compare(value1, value2);
        };

        long id0;
        long id1;
        long id3;
        Page page = createBigIntSingleBlockPage(0, 4);
        try (RowReferencePageManager.LoadCursor cursor = pageManager.add(page)) {
            assertThat(cursor.advance()).isTrue();
            id0 = cursor.allocateRowId();
            assertThat(extractValue(pageManager, id0)).isEqualTo(0L);

            assertThat(cursor.advance()).isTrue();
            assertThat(cursor.compareTo(strategy, id0) > 0).isTrue();
            id1 = cursor.allocateRowId();
            assertThat(extractValue(pageManager, id1)).isEqualTo(1L);

            assertThat(cursor.advance()).isTrue();
            assertThat(cursor.compareTo(strategy, id0) > 0).isTrue();
            assertThat(cursor.compareTo(strategy, id1) > 0).isTrue();
            // Skip this row by not allocating an ID

            assertThat(cursor.advance()).isTrue();
            assertThat(cursor.compareTo(strategy, id0) > 0).isTrue();
            assertThat(cursor.compareTo(strategy, id1) > 0).isTrue();
            id3 = cursor.allocateRowId();
            assertThat(extractValue(pageManager, id3)).isEqualTo(3L);

            // Page size accounting happens after closing the cursor
            assertThat(pageManager.getPageBytes()).isEqualTo(0);
        }
        assertThat(pageManager.getPageBytes() > 0).isTrue();

        // Should still be able to extract values for allocated IDs outside of cursor scope
        assertThat(extractValue(pageManager, id0)).isEqualTo(0L);
        assertThat(extractValue(pageManager, id1)).isEqualTo(1L);
        assertThat(extractValue(pageManager, id3)).isEqualTo(3L);
    }

    @Test
    public void testMultiplePageRowIds()
    {
        RowReferencePageManager pageManager = new RowReferencePageManager();

        RowIdComparisonStrategy strategy = (rowId1, rowId2) -> {
            long value1 = extractValue(pageManager, rowId1);
            long value2 = extractValue(pageManager, rowId2);
            return Long.compare(value1, value2);
        };

        long id0;
        Page page = createBigIntSingleBlockPage(0, 1);
        try (RowReferencePageManager.LoadCursor cursor = pageManager.add(page)) {
            assertThat(cursor.advance()).isTrue();
            id0 = cursor.allocateRowId();
            assertThat(extractValue(pageManager, id0)).isEqualTo(0L);

            assertThat(cursor.advance()).isFalse();

            // Page size accounting happens after closing the cursor
            assertThat(pageManager.getPageBytes()).isEqualTo(0);
        }
        long pageBytes1 = pageManager.getPageBytes();
        assertThat(pageBytes1 > 0).isTrue();

        // Should still be able to extract values for allocated IDs outside of cursor scope
        assertThat(extractValue(pageManager, id0)).isEqualTo(0L);

        long id1;
        page = createBigIntSingleBlockPage(1, 2);
        try (RowReferencePageManager.LoadCursor cursor = pageManager.add(page)) {
            assertThat(cursor.advance()).isTrue();
            assertThat(cursor.compareTo(strategy, id0) > 0).isTrue();
            id1 = cursor.allocateRowId();
            assertThat(extractValue(pageManager, id1)).isEqualTo(1L);
            assertThat(cursor.advance()).isFalse();

            // Page size accounting happens after closing the cursor
            assertThat(pageManager.getPageBytes()).isEqualTo(pageBytes1);
        }
        // Another page added, so should be larger
        assertThat(pageManager.getPageBytes() > pageBytes1).isTrue();

        // Should still be able to extract values for allocated IDs outside of cursor scopes
        assertThat(extractValue(pageManager, id0)).isEqualTo(0L);
        assertThat(extractValue(pageManager, id1)).isEqualTo(1L);
    }

    @Test
    public void testSkipCompaction()
    {
        RowReferencePageManager pageManager = new RowReferencePageManager();

        long id0;
        Page page = createBigIntSingleBlockPage(0, 100);
        try (RowReferencePageManager.LoadCursor cursor = pageManager.add(page)) {
            assertThat(cursor.advance()).isTrue();
            id0 = cursor.allocateRowId();
            assertThat(extractValue(pageManager, id0)).isEqualTo(0L);

            // No compaction candidates until after the cursor is closed
            assertThat(pageManager.getCompactionCandidateCount()).isEqualTo(0);

            // Ignore the remaining positions, which means they should remain unreferenced
        }

        // Should still be able to extract values for allocated IDs outside of cursor scope
        assertThat(extractValue(pageManager, id0)).isEqualTo(0L);

        // Page should have some size before compaction
        long pageBytesBeforeCompaction = pageManager.getPageBytes();
        assertThat(pageBytesBeforeCompaction > 0).isTrue();

        // With a 1% fill, this page will certainly require compaction
        assertThat(pageManager.getCompactionCandidateCount()).isEqualTo(1);
        pageManager.compactIfNeeded();
        assertThat(pageManager.getCompactionCandidateCount()).isEqualTo(0);

        // Page size should shrink after compaction
        assertThat(pageManager.getPageBytes() < pageBytesBeforeCompaction).isTrue();

        // Should still be able to extract same value after compaction
        assertThat(extractValue(pageManager, id0)).isEqualTo(0L);
    }

    @Test
    public void testDereferenceCompaction()
    {
        RowReferencePageManager pageManager = new RowReferencePageManager();

        long id0;
        List<Long> rowIdsToDereference = new ArrayList<>();
        Page page = createBigIntSingleBlockPage(0, 100);
        try (RowReferencePageManager.LoadCursor cursor = pageManager.add(page)) {
            assertThat(cursor.advance()).isTrue();
            id0 = cursor.allocateRowId();
            assertThat(extractValue(pageManager, id0)).isEqualTo(0L);

            // Collect the remaining rowIds
            while (cursor.advance()) {
                rowIdsToDereference.add(cursor.allocateRowId());
            }
        }

        // No compaction candidates since all rows should be referenced
        assertThat(pageManager.getCompactionCandidateCount()).isEqualTo(0);

        // Dereference 99% of row IDs
        for (long rowId : rowIdsToDereference) {
            pageManager.dereference(rowId);
        }

        // Page should have some size before compaction
        long pageBytesBeforeCompaction = pageManager.getPageBytes();
        assertThat(pageBytesBeforeCompaction > 0).isTrue();

        // With a 1% fill, this page will certainly require compaction
        assertThat(pageManager.getCompactionCandidateCount()).isEqualTo(1);
        pageManager.compactIfNeeded();
        assertThat(pageManager.getCompactionCandidateCount()).isEqualTo(0);

        // Page size should shrink after compaction
        assertThat(pageManager.getPageBytes() < pageBytesBeforeCompaction).isTrue();

        // Should still be able to extract same value after compaction
        assertThat(extractValue(pageManager, id0)).isEqualTo(0L);
    }

    @Test
    public void testSkipFullPage()
    {
        RowReferencePageManager pageManager = new RowReferencePageManager();

        Page page = createBigIntSingleBlockPage(0, 100);
        try (RowReferencePageManager.LoadCursor cursor = pageManager.add(page)) {
            // Close the cursor without any row ID allocations
        }

        // No compaction candidates since page is no longer needed
        assertThat(pageManager.getCompactionCandidateCount()).isEqualTo(0);

        // Should not have any page bytes since page was skipped
        assertThat(pageManager.getPageBytes()).isEqualTo(0);
    }

    @Test
    public void testDereferenceFullPage()
    {
        RowReferencePageManager pageManager = new RowReferencePageManager();

        List<Long> rowIdsToDereference = new ArrayList<>();
        Page page = createBigIntSingleBlockPage(0, 100);
        try (RowReferencePageManager.LoadCursor cursor = pageManager.add(page)) {
            while (cursor.advance()) {
                rowIdsToDereference.add(cursor.allocateRowId());
            }
        }

        // Dereference all row IDs
        for (long rowId : rowIdsToDereference) {
            pageManager.dereference(rowId);
        }

        // No compaction candidates since page is no longer needed
        assertThat(pageManager.getCompactionCandidateCount()).isEqualTo(0);

        // Should not have any page bytes since page was fully dereferenced
        assertThat(pageManager.getPageBytes()).isEqualTo(0);
    }

    @Test
    public void testInlineDereferenceFullPage()
    {
        RowReferencePageManager pageManager = new RowReferencePageManager();

        Page page = createBigIntSingleBlockPage(0, 100);
        try (RowReferencePageManager.LoadCursor cursor = pageManager.add(page)) {
            while (cursor.advance()) {
                pageManager.dereference(cursor.allocateRowId());
            }
        }

        // No compaction candidates since page is no longer needed
        assertThat(pageManager.getCompactionCandidateCount()).isEqualTo(0);

        // Should not have any page bytes since page was fully dereferenced
        assertThat(pageManager.getPageBytes()).isEqualTo(0);
    }

    @Test
    public void testRowIdRecycling()
    {
        RowReferencePageManager pageManager = new RowReferencePageManager();

        Page page = createBigIntSingleBlockPage(0, 3);
        try (RowReferencePageManager.LoadCursor cursor = pageManager.add(page)) {
            assertThat(cursor.advance()).isTrue();
            long id0 = cursor.allocateRowId();
            assertThat(extractValue(pageManager, id0)).isEqualTo(0L);

            assertThat(cursor.advance()).isTrue();
            long id1 = cursor.allocateRowId();
            assertThat(extractValue(pageManager, id1)).isEqualTo(1L);

            pageManager.dereference(id0);

            // Since id0 was dereferenced, the system can recycle that id for reuse
            assertThat(cursor.advance()).isTrue();
            long id2 = cursor.allocateRowId();
            assertThat(extractValue(pageManager, id2)).isEqualTo(2L);
            assertThat(id0).isEqualTo(id2);
        }
    }

    @Test
    public void testRetainedSizeAccounting()
    {
        RowReferencePageManager pageManager = new RowReferencePageManager();

        BlockBuilder blockBuilder = VARCHAR.createBlockBuilder(null, 2, 1_000_000);
        VARCHAR.writeString(blockBuilder, "a");
        VARCHAR.writeString(blockBuilder, "b");
        Page page = new Page(blockBuilder.build());
        long retainedBefore = page.getRetainedSizeInBytes();
        assertThat(retainedBefore).isGreaterThan(1_000_000);

        long id0;
        long id1;
        try (RowReferencePageManager.LoadCursor cursor = pageManager.add(page)) {
            assertThat(cursor.advance()).isTrue();
            id0 = cursor.allocateRowId();
            assertThat(cursor.advance()).isTrue();
            id1 = cursor.allocateRowId();
        }
        assertThat(pageManager.getPageBytes()).isGreaterThanOrEqualTo(retainedBefore);

        // Fully referenced page is still a compaction candidate because of the slack
        assertThat(pageManager.getCompactionCandidateCount()).isEqualTo(1);
        pageManager.compactIfNeeded();
        assertThat(pageManager.getCompactionCandidateCount()).isEqualTo(0);
        assertThat(pageManager.getPageBytes()).isLessThan(retainedBefore / 100);
        assertThat(extractString(pageManager, id0)).isEqualTo("a");
        assertThat(extractString(pageManager, id1)).isEqualTo("b");

        pageManager.dereference(id0);
        assertThat(pageManager.getCompactionCandidateCount()).isEqualTo(0);
        assertThat(extractString(pageManager, id1)).isEqualTo("b");

        pageManager.dereference(id1);
        assertThat(pageManager.getPageBytes()).isEqualTo(0);
    }

    @Test
    public void testBuilderResetSkewCompaction()
    {
        RowReferencePageManager pageManager = new RowReferencePageManager();

        // Builder sized to 1.25x the value, matching the block builder reset skew
        int valueLength = 1_000_000;
        BlockBuilder blockBuilder = VARCHAR.createBlockBuilder(null, 1, valueLength * 5 / 4);
        VARCHAR.writeString(blockBuilder, "z".repeat(valueLength));
        Page page = new Page(blockBuilder.build());
        long retainedBefore = page.getRetainedSizeInBytes();
        assertThat(retainedBefore).isGreaterThan(valueLength * 5L / 4);

        long id;
        try (RowReferencePageManager.LoadCursor cursor = pageManager.add(page)) {
            assertThat(cursor.advance()).isTrue();
            id = cursor.allocateRowId();
        }
        assertThat(pageManager.getPageBytes()).isGreaterThanOrEqualTo(retainedBefore);

        assertThat(pageManager.getCompactionCandidateCount()).isEqualTo(1);
        pageManager.compactIfNeeded();
        assertThat(pageManager.getCompactionCandidateCount()).isEqualTo(0);
        assertThat(pageManager.getPageBytes()).isLessThan(valueLength + 4096);
        assertThat(extractString(pageManager, id)).hasSize(valueLength);
    }

    @Test
    public void testSharedDictionaryPages()
    {
        RowReferencePageManager pageManager = new RowReferencePageManager();

        BlockBuilder blockBuilder = VARCHAR.createBlockBuilder(null, 2);
        VARCHAR.writeString(blockBuilder, "x".repeat(100_000));
        VARCHAR.writeString(blockBuilder, "y".repeat(100_000));
        Block dictionary = blockBuilder.build();
        Page page0 = new Page(DictionaryBlock.create(1, dictionary, new int[] {0}));
        Page page1 = new Page(DictionaryBlock.create(1, dictionary, new int[] {1}));

        long id0;
        long id1;
        try (RowReferencePageManager.LoadCursor cursor = pageManager.add(page0)) {
            assertThat(cursor.advance()).isTrue();
            id0 = cursor.allocateRowId();
        }
        try (RowReferencePageManager.LoadCursor cursor = pageManager.add(page1)) {
            assertThat(cursor.advance()).isTrue();
            id1 = cursor.allocateRowId();
        }

        // Each page is charged for the whole shared dictionary until it is copied
        long pageBytesBeforeCompaction = pageManager.getPageBytes();
        assertThat(pageBytesBeforeCompaction).isGreaterThanOrEqualTo(2 * dictionary.getRetainedSizeInBytes());
        assertThat(pageManager.getCompactionCandidateCount()).isEqualTo(2);
        pageManager.compactIfNeeded();
        assertThat(pageManager.getCompactionCandidateCount()).isEqualTo(0);
        assertThat(pageManager.getPageBytes()).isLessThan(pageBytesBeforeCompaction / 2 + 1024);
        assertThat(extractString(pageManager, id0)).isEqualTo("x".repeat(100_000));
        assertThat(extractString(pageManager, id1)).isEqualTo("y".repeat(100_000));
    }

    @Test
    public void testBorrowedPages()
    {
        RowReferencePageManager pageManager = new RowReferencePageManager();
        Page borrowed = createBigIntSingleBlockPage(0, 100);
        List<Integer> copies = new ArrayList<>();
        RowReferencePageManager.PageDetacher detacher = positions -> {
            copies.add(positions.length);
            return borrowed.copyPositions(positions, 0, positions.length);
        };

        // A page whose rows were all evicted is dropped without a copy
        try (RowReferencePageManager.LoadCursor cursor = pageManager.addBorrowed(borrowed, 0, detacher)) {
            assertThat(cursor.advance()).isTrue();
            pageManager.dereference(cursor.allocateRowId());
        }
        assertThat(copies).isEmpty();
        assertThat(pageManager.getPageBytes()).isZero();

        // Only the referenced rows are copied, and they are read from the copy
        long id3;
        long id50;
        try (RowReferencePageManager.LoadCursor cursor = pageManager.addBorrowed(borrowed, 3, detacher)) {
            assertThat(cursor.advance()).isTrue();
            id3 = cursor.allocateRowId();
            for (int position = 4; position <= 50; position++) {
                assertThat(cursor.advance()).isTrue();
            }
            id50 = cursor.allocateRowId();
            while (cursor.advance()) {
                // Skip the remaining rows
            }
        }
        assertThat(copies).containsExactly(2);
        assertThat(pageManager.getPage(id3)).isNotSameAs(borrowed);
        assertThat(extractValue(pageManager, id3)).isEqualTo(3L);
        assertThat(extractValue(pageManager, id50)).isEqualTo(50L);

        // A borrowed page is copied even when every row is referenced
        long id0;
        try (RowReferencePageManager.LoadCursor cursor = pageManager.addBorrowed(borrowed, 0, detacher)) {
            assertThat(cursor.advance()).isTrue();
            id0 = cursor.allocateRowId();
            while (cursor.advance()) {
                cursor.allocateRowId();
            }
        }
        assertThat(copies).containsExactly(2, 100);
        assertThat(pageManager.getPage(id0)).isNotSameAs(borrowed);
        assertThat(extractValue(pageManager, id0)).isEqualTo(0L);
        assertThat(pageManager.getCompactionCandidateCount()).isZero();
    }

    private static String extractString(RowReferencePageManager pageManager, long rowId)
    {
        Page page = pageManager.getPage(rowId);
        int position = pageManager.getPosition(rowId);
        return VARCHAR.getSlice(page.getBlock(0), position).toStringUtf8();
    }

    private static long extractValue(RowReferencePageManager pageManager, long rowId)
    {
        Page page = pageManager.getPage(rowId);
        int position = pageManager.getPosition(rowId);
        return BIGINT.getLong(page.getBlock(0), position);
    }

    private static Page createBigIntSingleBlockPage(long startInclusive, long endExclusive)
    {
        BlockBuilder blockBuilder = BIGINT.createFixedSizeBlockBuilder(toIntExact(endExclusive - startInclusive));
        for (long i = startInclusive; i < endExclusive; i++) {
            BIGINT.writeLong(blockBuilder, i);
        }
        Block block = blockBuilder.build();
        return new Page(block);
    }
}
