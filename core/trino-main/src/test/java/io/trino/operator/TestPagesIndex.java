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

import com.google.common.collect.ImmutableList;
import io.trino.operator.join.JoinFilterFunction;
import io.trino.operator.join.LookupSource;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import io.trino.sql.gen.JoinFilterFunctionCompiler;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.SequencePageBuilder.createSequencePage;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.operator.HashArraySizeSupplier.defaultHashArraySizeSupplier;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.data.Percentage.withPercentage;

public class TestPagesIndex
{
    private static final int SPARSE_PAGE_RETAINED_POSITIONS = 8192;
    private static final int SPARSE_PAGE_POSITIONS = 16;
    private static final long COMPACT_BLOCK_MAX_RETAINED_BYTES = 2048;

    @Test
    public void testEstimatedSize()
    {
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);

        PagesIndex pagesIndex = newPagesIndex(types, 30, false);
        long initialEstimatedSize = pagesIndex.getEstimatedSize().toBytes();
        assertThat(initialEstimatedSize > 0)
                .describedAs(format("Initial estimated size must be positive, got %s", initialEstimatedSize))
                .isTrue();

        pagesIndex.addPage(somePage(types));
        long estimatedSizeWithOnePage = pagesIndex.getEstimatedSize().toBytes();
        assertThat(estimatedSizeWithOnePage > initialEstimatedSize)
                .describedAs("Estimated size should grow after adding a page")
                .isTrue();

        pagesIndex.addPage(somePage(types));
        long estimatedSizeWithTwoPages = pagesIndex.getEstimatedSize().toBytes();
        assertThat(estimatedSizeWithTwoPages)
                .describedAs("Estimated size should grow linearly as long as we don't pass expectedPositions")
                .isEqualTo(initialEstimatedSize + (estimatedSizeWithOnePage - initialEstimatedSize) * 2);

        pagesIndex.compact();
        long estimatedSizeAfterCompact = pagesIndex.getEstimatedSize().toBytes();
        // We can expect compact to reduce size because VARCHAR sequence pages are compactable.
        assertThat(estimatedSizeAfterCompact < estimatedSizeWithTwoPages)
                .describedAs(format(
                        "Compact should reduce (or retain) size, but changed from %s to %s",
                        estimatedSizeWithTwoPages,
                        estimatedSizeAfterCompact))
                .isTrue();
    }

    @Test
    public void testEagerCompact()
    {
        List<Type> types = ImmutableList.of(VARCHAR);

        PagesIndex lazyCompactPagesIndex = newPagesIndex(types, 50, false);
        PagesIndex eagerCompactPagesIndex = newPagesIndex(types, 50, true);

        for (int i = 0; i < 5; i++) {
            lazyCompactPagesIndex.addPage(somePage(types));
            eagerCompactPagesIndex.addPage(somePage(types));

            // We can expect eagerCompactPagesIndex retained less data than lazyCompactPagesIndex because
            // the pages used in the test (VARCHAR sequence pages) are compactable.
            assertThat(eagerCompactPagesIndex.getEstimatedSize().toBytes() < lazyCompactPagesIndex.getEstimatedSize().toBytes())
                    .describedAs("Expect eagerCompactPagesIndex retained less data than lazyCompactPagesIndex after adding the page, because the pages used in the test are compactable.")
                    .isTrue();
        }

        lazyCompactPagesIndex.compact();
        assertThat(lazyCompactPagesIndex.getEstimatedSize()).isEqualTo(eagerCompactPagesIndex.getEstimatedSize());
    }

    @Test
    public void testAddPageCompactingSparseBlocks()
    {
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
        Page sparsePage = sparsePage(types, 0);

        PagesIndex pagesIndex = newPagesIndex(types, 50, false);
        pagesIndex.addPageCompactingSparseBlocks(sparsePage);

        for (int channel = 0; channel < types.size(); channel++) {
            Block sparseBlock = sparsePage.getBlock(channel);
            Block block = pagesIndex.getChannel(channel).get(0);
            assertThat(sparseBlock.getRetainedSizeInBytes()).isGreaterThan(10 * COMPACT_BLOCK_MAX_RETAINED_BYTES);
            assertThat(block.getRetainedSizeInBytes()).isLessThan(COMPACT_BLOCK_MAX_RETAINED_BYTES);
            assertBlockEquals(types.get(channel), block, sparseBlock);
        }
    }

    @Test
    public void testAddPageCompactingSparseBlocksKeepsCompactBlocks()
    {
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
        Page compactPage = compactPage(sparsePage(types, 0));

        PagesIndex pagesIndex = newPagesIndex(types, 50, false);
        pagesIndex.addPageCompactingSparseBlocks(compactPage);

        for (int channel = 0; channel < types.size(); channel++) {
            assertThat(pagesIndex.getChannel(channel).get(0)).isSameAs(compactPage.getBlock(channel));
        }
    }

    @Test
    public void testAddPageCompactingSparseBlocksKeepsBlocksWithSmallSlack()
    {
        List<Type> types = ImmutableList.of(BIGINT);
        // retains over 4 KB but under 12.5% more than its data
        Block block = createSequencePage(types, SPARSE_PAGE_RETAINED_POSITIONS).getBlock(0).getRegion(0, 6600);
        long slackBytes = block.getRetainedSizeInBytes() - block.getSizeInBytes();
        assertThat(slackBytes).isBetween(4096L, block.getSizeInBytes() / 8);

        PagesIndex pagesIndex = newPagesIndex(types, 50, false);
        pagesIndex.addPageCompactingSparseBlocks(new Page(block));

        assertThat(pagesIndex.getChannel(0).get(0)).isSameAs(block);
    }

    @Test
    public void testAddPageCompactingSparseBlocksCopiesOnlySparseBlocks()
    {
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
        Page sparsePage = sparsePage(types, 0);
        Block sparseBlock = sparsePage.getBlock(0);
        Block compactBlock = compactPage(sparsePage).getBlock(1);

        PagesIndex pagesIndex = newPagesIndex(types, 50, false);
        pagesIndex.addPageCompactingSparseBlocks(new Page(sparseBlock, compactBlock));

        assertThat(pagesIndex.getChannel(0).get(0)).isNotSameAs(sparseBlock);
        assertThat(pagesIndex.getChannel(0).get(0).getRetainedSizeInBytes()).isLessThan(COMPACT_BLOCK_MAX_RETAINED_BYTES);
        assertThat(pagesIndex.getChannel(1).get(0)).isSameAs(compactBlock);
    }

    @Test
    public void testAddPageKeepsSparseBlocks()
    {
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
        Page sparsePage = sparsePage(types, 0);

        PagesIndex pagesIndex = newPagesIndex(types, 50, false);
        pagesIndex.addPage(sparsePage);

        for (int channel = 0; channel < types.size(); channel++) {
            assertThat(pagesIndex.getChannel(channel).get(0)).isSameAs(sparsePage.getBlock(channel));
        }
    }

    @Test
    public void testCompactSparseDictionaryBlocks()
    {
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
        for (boolean uniqueIds : new boolean[] {true, false}) {
            Page dictionaryPage = sparseDictionaryPage(types, uniqueIds);

            PagesIndex pagesIndex = newPagesIndex(types, 50, false);
            pagesIndex.addPageCompactingSparseBlocks(dictionaryPage);
            assertCompactBlocks(types, pagesIndex, dictionaryPage);

            PagesIndex eagerCompactPagesIndex = newPagesIndex(types, 50, true);
            eagerCompactPagesIndex.addPage(dictionaryPage);
            assertCompactBlocks(types, eagerCompactPagesIndex, dictionaryPage);

            PagesIndex lazyCompactPagesIndex = newPagesIndex(types, 50, false);
            lazyCompactPagesIndex.addPage(dictionaryPage);
            assertThat(lazyCompactPagesIndex.getChannel(0).get(0)).isSameAs(dictionaryPage.getBlock(0));
            lazyCompactPagesIndex.compact();
            assertCompactBlocks(types, lazyCompactPagesIndex, dictionaryPage);
        }
    }

    @Test
    public void testLookupSourceFromSparseBlocks()
    {
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
        PagesIndex sparsePagesIndex = newPagesIndex(types, 50, false);
        PagesIndex compactPagesIndex = newPagesIndex(types, 50, false);
        for (int i = 0; i < 10; i++) {
            Page sparsePage = sparsePage(types, i * SPARSE_PAGE_RETAINED_POSITIONS);
            sparsePagesIndex.addPageCompactingSparseBlocks(sparsePage);
            compactPagesIndex.addPage(compactPage(sparsePage));
        }
        Page dictionaryPage = sparseDictionaryPage(types, false);
        sparsePagesIndex.addPageCompactingSparseBlocks(dictionaryPage);
        compactPagesIndex.addPage(compactPage(dictionaryPage));

        // keys of the first, the second and the last sparse page, keys of the dictionary page, and keys that are not in the index
        Page probe = new Page(createLongsBlock(0, 15, 16, 8192, 8200, 73_728, 73_743, 100_000, 100_007, 100_008, -1));
        Page sparseMatches = lookup(sparsePagesIndex, types, probe);
        Page compactMatches = lookup(compactPagesIndex, types, probe);

        assertThat(sparseMatches.getPositionCount()).isEqualTo(10);
        assertPageEquals(types, sparseMatches, compactMatches);
    }

    @Test
    public void testCompactWithNoColumns()
    {
        PagesIndex index = newPagesIndex(ImmutableList.of(), 50, false);
        index.addPage(new Page(10));
        index.addPage(new Page(20));

        index.compact();

        assertThat(index.getPositionCount()).isEqualTo(30);
    }

    @Test
    public void testGetPagesWithNoColumns()
    {
        PagesIndex index = newPagesIndex(ImmutableList.of(), 50, false);
        index.addPage(new Page(10));
        index.addPage(new Page(20));

        Iterator<Page> pages = index.getPages();
        assertThat(pages.next().getPositionCount()).isEqualTo(10);
        assertThat(pages.next().getPositionCount()).isEqualTo(20);
        assertThat(pages.hasNext()).isFalse();
    }

    @Test
    public void testGetEstimatedLookupSourceSizeInBytes()
    {
        for (OptionalInt sortChannel : Arrays.asList(OptionalInt.empty(), OptionalInt.of(0), OptionalInt.of(1))) {
            for (int joinChannel : Arrays.asList(0, 1)) {
                List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
                PagesIndex pagesIndex = newPagesIndex(types, 50, false);
                int pageCount = 100;
                for (int i = 0; i < pageCount; i++) {
                    pagesIndex.addPage(somePage(types));
                }
                long pageIndexSize = pagesIndex.getEstimatedSize().toBytes();
                long estimatedMemoryRequiredToCreateLookupSource = pagesIndex.getEstimatedMemoryRequiredToCreateLookupSource(
                        defaultHashArraySizeSupplier(),
                        sortChannel,
                        ImmutableList.of(joinChannel));
                assertThat(estimatedMemoryRequiredToCreateLookupSource).isGreaterThan(pageIndexSize);
                long estimatedLookupSourceSize = estimatedMemoryRequiredToCreateLookupSource -
                        // subtract size of page positions
                        sizeOfIntArray(pageCount);
                long estimatedAdditionalSize = estimatedMemoryRequiredToCreateLookupSource - pageIndexSize;

                JoinFilterFunctionCompiler.JoinFilterFunctionFactory filterFunctionFactory = (_, _, _) -> (JoinFilterFunction) (_, _, _) -> false;
                LookupSource lookupSource = pagesIndex.createLookupSourceSupplier(
                        TEST_SESSION,
                        ImmutableList.of(joinChannel),
                        sortChannel.isPresent() ? Optional.of(filterFunctionFactory) : Optional.empty(),
                        sortChannel,
                        ImmutableList.of(filterFunctionFactory),
                        Optional.of(ImmutableList.of(0, 1)),
                        defaultHashArraySizeSupplier()).get();
                long actualLookupSourceSize = lookupSource.getInMemorySizeInBytes();
                assertThat(estimatedLookupSourceSize).isGreaterThanOrEqualTo(actualLookupSourceSize);
                assertThat(estimatedLookupSourceSize).isCloseTo(actualLookupSourceSize, withPercentage(1));

                long addressesSize = sizeOf(pagesIndex.getValueAddresses().elements());
                long channelsArraySize = sizeOf(pagesIndex.getChannel(0).elements()) * types.size();
                long blocksSize = 0;
                for (int channel = 0; channel < 2; channel++) {
                    blocksSize += pagesIndex.getChannel(channel).stream()
                            .mapToLong(Block::getRetainedSizeInBytes)
                            .sum();
                }
                long actualAdditionalSize = actualLookupSourceSize - (addressesSize + channelsArraySize + blocksSize);
                assertThat(estimatedAdditionalSize).isCloseTo(actualAdditionalSize, withPercentage(2));
            }
        }
    }

    @Test
    public void testAppendRows()
    {
        Block strings = createStringsBlock("a", null, "ccc", "", "eeeee", "ff", null, "h", "i", "jjjj", "", "l");
        Block longs = createLongsBlock(0L, null, 2L, 3L, 4L, 5L, null, 7L, 8L, 9L, 10L, 11L);
        int[] ids = {7, 7, 1, 4, 0, 2, 3, 6, 9, 11, 11, 5};
        PagesIndex pagesIndex = newPagesIndex(ImmutableList.of(BIGINT, VARCHAR), 50, false);
        pagesIndex.addPage(new Page(longs, strings));
        pagesIndex.addPage(new Page(DictionaryBlock.create(12, longs, ids), DictionaryBlock.create(12, strings, ids)).getRegion(1, 11));
        pagesIndex.addPage(new Page(RunLengthEncodedBlock.create(longs.getSingleValueBlock(4), 12), RunLengthEncodedBlock.create(strings.getSingleValueBlock(4), 12)));

        // rows in input order, with ranges that cross pages
        assertAppendRows(pagesIndex);

        // the first and the last row of a possible range match, but not the rows between them
        pagesIndex.swap(1, 2);
        assertAppendRows(pagesIndex);

        // short ranges between scattered rows
        for (int position = 0; position < pagesIndex.getPositionCount(); position += 4) {
            pagesIndex.swap(position, pagesIndex.getPositionCount() - position - 1);
        }
        assertAppendRows(pagesIndex);
    }

    private static void assertAppendRows(PagesIndex pagesIndex)
    {
        // a value that leaves 60 bytes of the page
        Block filler = createStringsBlock("x".repeat(DEFAULT_MAX_PAGE_SIZE_IN_BYTES - 60 - Integer.BYTES - Byte.BYTES));

        for (int start = 0; start < pagesIndex.getPositionCount(); start++) {
            for (int end = start; end <= pagesIndex.getPositionCount(); end++) {
                BlockBuilder expectedLongs = BIGINT.createBlockBuilder(null, 10);
                BlockBuilder expectedStrings = VARCHAR.createBlockBuilder(null, 10);
                // the last row is the one that fills the page
                for (int position = start; position < end && expectedStrings.getSizeInBytes() < 60; position++) {
                    pagesIndex.appendTo(0, position, expectedLongs);
                    pagesIndex.appendTo(1, position, expectedStrings);
                }

                PageBuilder pageBuilder = new PageBuilder(ImmutableList.of(BIGINT, VARCHAR, VARCHAR));
                pageBuilder.getBlockBuilder(2).appendBlockRange(filler, 0, 1);
                int rowCount = pagesIndex.appendRows(new int[] {0, 1}, start, end - start, pageBuilder);
                assertThat(rowCount).isEqualTo(expectedStrings.getPositionCount());
                assertThat(pageBuilder.getPositionCount()).isEqualTo(rowCount);
                assertBlockEquals(BIGINT, pageBuilder.getBlockBuilder(0).build(), expectedLongs.build());
                assertBlockEquals(VARCHAR, pageBuilder.getBlockBuilder(1).build(), expectedStrings.build());
            }
        }
    }

    private static void assertCompactBlocks(List<Type> types, PagesIndex pagesIndex, Page expected)
    {
        for (int channel = 0; channel < types.size(); channel++) {
            Block block = pagesIndex.getChannel(channel).get(0);
            assertThat(block.getRetainedSizeInBytes()).isLessThan(COMPACT_BLOCK_MAX_RETAINED_BYTES);
            assertBlockEquals(types.get(channel), block, expected.getBlock(channel));
        }
    }

    private static Page lookup(PagesIndex pagesIndex, List<Type> types, Page probe)
    {
        PageBuilder pageBuilder = new PageBuilder(types);
        try (LookupSource lookupSource = pagesIndex.createLookupSourceSupplier(
                TEST_SESSION,
                ImmutableList.of(0),
                Optional.empty(),
                OptionalInt.empty(),
                ImmutableList.of(),
                Optional.of(ImmutableList.of(0, 1)),
                defaultHashArraySizeSupplier()).get()) {
            for (int position = 0; position < probe.getPositionCount(); position++) {
                long joinPosition = lookupSource.getJoinPosition(position, probe, probe);
                while (joinPosition >= 0) {
                    pageBuilder.declarePosition();
                    lookupSource.appendTo(joinPosition, pageBuilder, 0);
                    joinPosition = lookupSource.getNextJoinPosition(joinPosition, position, probe);
                }
            }
        }
        return pageBuilder.build();
    }

    // A region of a page keeps the arrays of the whole page reachable
    private static Page sparsePage(List<Type> types, int initialValue)
    {
        int[] initialValues = new int[types.size()];
        Arrays.fill(initialValues, initialValue);
        return createSequencePage(types, SPARSE_PAGE_RETAINED_POSITIONS, initialValues).getRegion(0, SPARSE_PAGE_POSITIONS);
    }

    // Dictionary blocks over a few entries of a large dictionary, with an ids array of exactly the position count
    private static Page sparseDictionaryPage(List<Type> types, boolean uniqueIds)
    {
        int[] initialValues = new int[types.size()];
        Arrays.fill(initialValues, 100_000);
        Page dictionary = createSequencePage(types, SPARSE_PAGE_RETAINED_POSITIONS, initialValues);
        int[] ids = new int[SPARSE_PAGE_POSITIONS];
        for (int i = 0; i < ids.length; i++) {
            if (uniqueIds) {
                ids[i] = i;
            }
            else {
                ids[i] = i / 2;
            }
        }
        Block[] blocks = new Block[types.size()];
        for (int channel = 0; channel < blocks.length; channel++) {
            blocks[channel] = DictionaryBlock.create(ids.length, dictionary.getBlock(channel), ids);
        }
        return new Page(blocks);
    }

    private static Page compactPage(Page page)
    {
        Block[] blocks = new Block[page.getChannelCount()];
        for (int channel = 0; channel < blocks.length; channel++) {
            blocks[channel] = page.getBlock(channel).copyPositions(positions(page.getPositionCount()), 0, page.getPositionCount());
        }
        return new Page(blocks);
    }

    private static int[] positions(int positionCount)
    {
        int[] positions = new int[positionCount];
        Arrays.setAll(positions, position -> position);
        return positions;
    }

    private static PagesIndex newPagesIndex(List<Type> types, int expectedPositions, boolean eagerCompact)
    {
        return new PagesIndex.TestingFactory(eagerCompact).newPagesIndex(types, expectedPositions);
    }

    private static Page somePage(List<Type> types)
    {
        int[] initialValues = new int[types.size()];
        Arrays.setAll(initialValues, i -> 100 * i);
        return createSequencePage(types, 7, initialValues);
    }
}
