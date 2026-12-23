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
package io.trino.operator.output;

import io.airlift.slice.Slices;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.type.BlockTypeOperators;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createRandomBlockForType;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.operator.output.PositionsAppenderPageBuilder.isFullPage;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.toIntExact;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPositionsAppenderPageBuilder
{
    private static final PositionsAppenderFactory POSITIONS_APPENDER_FACTORY = new PositionsAppenderFactory(new BlockTypeOperators());

    @Test
    public void testFullOnPositionCountLimit()
    {
        int maxPageBytes = 1024 * 1024;
        int maxDirectSize = maxPageBytes * 10;
        PositionsAppenderPageBuilder pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                maxPageBytes,
                maxDirectSize,
                List.of(VARCHAR),
                new PositionsAppenderFactory(new BlockTypeOperators()));

        RunLengthEncodedBlock rleBlock = (RunLengthEncodedBlock) RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("test"), 10);
        Page inputPage = new Page(rleBlock);

        IntArrayList positions = IntArrayList.wrap(new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9});
        // Append 32760 positions, just less than MAX_POSITION_COUNT
        assertThat(PositionsAppenderPageBuilder.MAX_POSITION_COUNT)
                .as("expected MAX_POSITION_COUNT to be 32768")
                .isEqualTo(32768);
        for (int i = 0; i < 3276; i++) {
            pageBuilder.appendToOutputPartition(inputPage, positions);
        }
        assertThat(pageBuilder.isFull())
                .as("pageBuilder should still not be full")
                .isFalse();
        // Append 10 more positions, crossing the threshold on position count
        pageBuilder.appendToOutputPartition(inputPage, positions);
        assertThat(pageBuilder.isFull())
                .as("pageBuilder should be full")
                .isTrue();
        PositionsAppenderSizeAccumulator sizeAccumulator = pageBuilder.computeAppenderSizes();
        assertThat(sizeAccumulator.getSizeInBytes()).isEqualTo(rleBlock.getValue().getSizeInBytes());
        assertThat(sizeAccumulator.getDirectSizeInBytes() < maxDirectSize)
                .as("direct size should still be below threshold")
                .isTrue();
        assertThat(pageBuilder.getSizeInBytes())
                .as("pageBuilder sizeInBytes must match sizeAccumulator value")
                .isEqualTo(sizeAccumulator.getSizeInBytes());
    }

    @Test
    public void testFullOnDirectSizeInBytes()
    {
        int maxPageBytes = 100;
        int maxDirectSize = 1000;
        PositionsAppenderPageBuilder pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                maxPageBytes,
                maxDirectSize,
                List.of(VARCHAR),
                new PositionsAppenderFactory(new BlockTypeOperators()));

        PositionsAppenderSizeAccumulator sizeAccumulator = pageBuilder.computeAppenderSizes();
        assertThat(sizeAccumulator.getSizeInBytes()).isEqualTo(0L);
        assertThat(sizeAccumulator.getDirectSizeInBytes()).isEqualTo(0L);
        assertThat(pageBuilder.isFull()).isFalse();

        RunLengthEncodedBlock rleBlock = (RunLengthEncodedBlock) RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("test"), 10);
        Page inputPage = new Page(rleBlock);

        IntArrayList positions = IntArrayList.wrap(new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9});
        pageBuilder.appendToOutputPartition(inputPage, positions);
        // 10 positions inserted, size in bytes is still the same since we're in RLE mode but direct size is 10x
        sizeAccumulator = pageBuilder.computeAppenderSizes();
        assertThat(sizeAccumulator.getSizeInBytes()).isEqualTo(rleBlock.getValue().getSizeInBytes());
        assertThat(pageBuilder.getSizeInBytes())
                .as("pageBuilder sizeInBytes must match sizeAccumulator value")
                .isEqualTo(sizeAccumulator.getSizeInBytes());
        assertThat(sizeAccumulator.getDirectSizeInBytes()).isEqualTo(rleBlock.getValue().getSizeInBytes() * 10);
        assertThat(pageBuilder.isFull()).isFalse();

        // Keep inserting until the direct size limit is reached
        while (pageBuilder.computeAppenderSizes().getDirectSizeInBytes() < maxDirectSize) {
            pageBuilder.appendToOutputPartition(inputPage, positions);
        }
        // size in bytes is unchanged
        sizeAccumulator = pageBuilder.computeAppenderSizes();
        assertThat(sizeAccumulator.getSizeInBytes())
                .as("sizeInBytes must still report the RLE block size only")
                .isEqualTo(rleBlock.getValue().getSizeInBytes());
        assertThat(pageBuilder.getSizeInBytes())
                .as("pageBuilder sizeInBytes must match sizeAccumulator value")
                .isEqualTo(sizeAccumulator.getSizeInBytes());
        // builder reports full due to maximum size in bytes reached
        assertThat(pageBuilder.isFull()).isTrue();
        Page result = pageBuilder.build();
        assertThat(result.getPositionCount())
                .as("result positions should be below the 8192 maximum")
                .isEqualTo(120);
        assertThat(result.getBlock(0) instanceof RunLengthEncodedBlock)
                .as("result block is RLE encoded")
                .isTrue();
    }

    @Test
    public void testFullOnDictionaryDirectSizeInBytes()
    {
        int maxPageBytes = 1000;
        int maxDirectSize = 1000;
        PositionsAppenderPageBuilder pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                maxPageBytes,
                maxDirectSize,
                List.of(VARCHAR),
                new PositionsAppenderFactory(new BlockTypeOperators()));

        BlockBuilder dictionaryBuilder = VARCHAR.createBlockBuilder(null, 2);
        VARCHAR.writeString(dictionaryBuilder, "first");
        VARCHAR.writeString(dictionaryBuilder, "second");
        Block valueBlock = dictionaryBuilder.build();
        Block dictionaryBlock = DictionaryBlock.create(10, valueBlock, new int[] {0, 1, 0, 1, 0, 1, 0, 1, 0, 1});
        Page inputPage = new Page(dictionaryBlock);

        IntArrayList positions = IntArrayList.wrap(new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9});
        pageBuilder.appendToOutputPartition(inputPage, positions);
        PositionsAppenderSizeAccumulator sizeAccumulator = pageBuilder.computeAppenderSizes();
        assertThat(sizeAccumulator.getSizeInBytes())
                .as("dictionary mode reports the ids size only")
                .isEqualTo(Integer.BYTES * 10);
        assertThat(sizeAccumulator.getDirectSizeInBytes())
                .as("direct size is the average dictionary entry size per buffered id")
                .isEqualTo(valueBlock.getSizeInBytes() * 10 / valueBlock.getPositionCount());
        assertThat(pageBuilder.isFull()).isFalse();

        // Keep inserting until the direct size limit is reached
        while (pageBuilder.computeAppenderSizes().getDirectSizeInBytes() < maxDirectSize) {
            pageBuilder.appendToOutputPartition(inputPage, positions);
        }
        assertThat(pageBuilder.isFull()).isTrue();

        Page result = pageBuilder.build();
        assertThat(result.getPositionCount())
                .as("builder is full well before the position count limit")
                .isLessThan(PositionsAppenderPageBuilder.MAX_POSITION_COUNT);
        assertThat(result.getBlock(0))
                .as("flushing preserves the dictionary encoding")
                .isInstanceOf(DictionaryBlock.class);
    }

    @Test
    public void testFlushDictionaryBeforeFlattening()
    {
        int maxPageBytes = 100;
        int maxDirectSize = 1000;
        PositionsAppenderPageBuilder pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                maxPageBytes,
                maxDirectSize,
                List.of(VARCHAR),
                new PositionsAppenderFactory(new BlockTypeOperators()));

        int[] ids = new int[] {0, 1, 0, 1, 0, 1, 0, 1, 0, 1};
        Page inputPage = new Page(DictionaryBlock.create(10, createVarcharDictionary(), ids));
        pageBuilder.appendToOutputPartition(inputPage, IntArrayList.wrap(new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}));

        assertThat(pageBuilder.isFull()).isFalse();
        assertThat(pageBuilder.flushOrFlattenStaleDictionaries(inputPage))
                .as("appending the same dictionary does not flatten")
                .isEmpty();

        Page pageWithOtherDictionary = new Page(DictionaryBlock.create(10, createVarcharDictionary(), ids));
        // the 10 buffered ids flatten to 105 bytes, more than the 100 byte page
        Optional<Page> flushedPage = pageBuilder.flushOrFlattenStaleDictionaries(pageWithOtherDictionary);
        assertThat(flushedPage)
                .as("pageBuilder should flush before flattening the dictionary")
                .isPresent();
        assertThat(flushedPage.get().getPositionCount()).isEqualTo(10);
        assertThat(flushedPage.get().getBlock(0) instanceof DictionaryBlock)
                .as("result should be dictionary encoded")
                .isTrue();
    }

    @Test
    public void testFlattenSmallDictionaryWithoutFlushing()
    {
        int maxPageBytes = 1000;
        int maxDirectSize = maxPageBytes * 8;
        PositionsAppenderPageBuilder pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                maxPageBytes,
                maxDirectSize,
                List.of(VARCHAR, VARCHAR),
                new PositionsAppenderFactory(new BlockTypeOperators()));

        int[] ids = new int[] {0, 1, 0, 1, 0, 1, 0, 1, 0, 1};
        Block continuedDictionary = createVarcharDictionary();
        Page inputPage = new Page(DictionaryBlock.create(10, createVarcharDictionary(), ids), DictionaryBlock.create(10, continuedDictionary, ids));
        pageBuilder.appendToOutputPartition(inputPage, IntArrayList.wrap(new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}));

        // the next page continues only the second channel's dictionary
        Page pageWithOtherDictionary = new Page(DictionaryBlock.create(10, createVarcharDictionary(), ids), DictionaryBlock.create(10, continuedDictionary, ids));
        // the 10 buffered ids of the first channel flatten to 105 bytes, less than the 1000 byte page
        assertThat(pageBuilder.flushOrFlattenStaleDictionaries(pageWithOtherDictionary))
                .as("flattening a dictionary that fits in the current page does not flush")
                .isEmpty();

        Page result = pageBuilder.build();
        assertThat(result.getBlock(0) instanceof DictionaryBlock)
                .as("the dictionary the next page does not continue should be flattened")
                .isFalse();
        assertThat(result.getBlock(1) instanceof DictionaryBlock)
                .as("the dictionary the next page continues should stay encoded")
                .isTrue();
        assertThat(((DictionaryBlock) result.getBlock(1)).getDictionary()).isSameAs(continuedDictionary);
    }

    @Test
    public void testFlushSkewedDictionaryBeforeFlattening()
    {
        int maxPageBytes = 1000;
        int maxDirectSize = maxPageBytes * 8;
        PositionsAppenderPageBuilder pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                maxPageBytes,
                maxDirectSize,
                List.of(VARCHAR),
                new PositionsAppenderFactory(new BlockTypeOperators()));

        // the average entry estimates the 4 buffered ids at 510 bytes, but each references the 250 byte entry
        // (245 bytes plus 5 bytes of offset and null flag), so together they reach exactly the 1000 byte page
        Block dictionary = createStringsBlock("", "a".repeat(245));
        int[] ids = new int[] {1, 1, 1, 1};
        pageBuilder.appendToOutputPartition(new Page(DictionaryBlock.create(4, dictionary, ids)), IntArrayList.wrap(new int[] {0, 1, 2, 3}));
        assertThat(pageBuilder.isFull()).isFalse();

        Page pageWithOtherDictionary = new Page(DictionaryBlock.create(4, createVarcharDictionary(), ids));
        assertThat(pageBuilder.flushOrFlattenStaleDictionaries(pageWithOtherDictionary))
                .as("flattened size is measured from the referenced entries, not the average entry")
                .isPresent();

        // the average entry estimates 8 buffered ids at 1020 bytes, but each references the 5 byte empty entry
        pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                maxPageBytes,
                maxDirectSize,
                List.of(VARCHAR),
                new PositionsAppenderFactory(new BlockTypeOperators()));
        int[] smallEntryIds = new int[8];
        pageBuilder.appendToOutputPartition(new Page(DictionaryBlock.create(8, dictionary, smallEntryIds)), IntArrayList.wrap(new int[] {0, 1, 2, 3, 4, 5, 6, 7}));
        assertThat(pageBuilder.isFull()).isFalse();

        Optional<Page> flushedPage = pageBuilder.flushOrFlattenStaleDictionaries(new Page(DictionaryBlock.create(8, createVarcharDictionary(), smallEntryIds)));
        assertThat(flushedPage)
                .as("flushed when the average entry estimate fills the page, even though the referenced entries are small")
                .isPresent();
        assertThat(flushedPage.get().getBlock(0)).isInstanceOf(DictionaryBlock.class);
    }

    private static Block createVarcharDictionary()
    {
        BlockBuilder dictionaryBuilder = VARCHAR.createBlockBuilder(null, 2);
        VARCHAR.writeString(dictionaryBuilder, "first");
        VARCHAR.writeString(dictionaryBuilder, "second");
        return dictionaryBuilder.build();
    }

    @Test
    public void testFlushUsefulDictionariesOnRelease()
    {
        int maxPageBytes = 100;
        int maxDirectSize = 1000;
        PositionsAppenderPageBuilder pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                maxPageBytes,
                maxDirectSize,
                List.of(VARCHAR),
                new PositionsAppenderFactory(new BlockTypeOperators()));

        BlockBuilder dictionaryBuilder = VARCHAR.createBlockBuilder(null, 2);
        VARCHAR.writeString(dictionaryBuilder, "first");
        VARCHAR.writeString(dictionaryBuilder, "second");
        Block valueBlock = dictionaryBuilder.build();
        Block dictionaryBlock = DictionaryBlock.create(10, valueBlock, new int[] {0, 1, 0, 1, 0, 1, 0, 1, 0, 1});
        Page inputPage = new Page(dictionaryBlock);

        pageBuilder.appendToOutputPartition(inputPage, IntArrayList.wrap(new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}));
        // Dictionary mode appender should report the size of the ID's, but doesn't currently track
        // the per-position size at all because it would be inefficient
        assertThat(pageBuilder.getSizeInBytes()).isEqualTo(Integer.BYTES * 10);
        assertThat(pageBuilder.isFull()).isFalse();

        Optional<Page> flushedPage = pageBuilder.flushOrFlattenBeforeRelease();
        assertThat(flushedPage.isPresent())
                .as("pageBuilder should force flush the dictionary")
                .isTrue();
        assertThat(flushedPage.get().getBlock(0) instanceof DictionaryBlock)
                .as("result should be dictionary encoded")
                .isTrue();

        // Reusing the builder must not overwrite the ids in the flushed page.
        pageBuilder.appendToOutputPartition(inputPage, IntArrayList.of(1, 1, 0));
        assertBlockEquals(VARCHAR, pageBuilder.build().getBlock(0), createStringsBlock("second", "second", "first"));
        assertBlockEquals(VARCHAR, flushedPage.orElseThrow().getBlock(0), dictionaryBlock);

        // a dictionary in a row field is flushed with its encoding preserved
        PositionsAppenderPageBuilder rowPageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                maxPageBytes,
                maxDirectSize,
                List.of(RowType.anonymous(List.of(VARCHAR))),
                new PositionsAppenderFactory(new BlockTypeOperators()));
        rowPageBuilder.appendToOutputPartition(new Page(RowBlock.fromFieldBlocks(10, new Block[] {dictionaryBlock})), IntArrayList.wrap(new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}));
        assertThat(rowPageBuilder.isFull()).isFalse();

        Block flushedField = ((RowBlock) rowPageBuilder.flushOrFlattenBeforeRelease().orElseThrow().getBlock(0)).getFieldBlock(0);
        assertThat(flushedField).isInstanceOf(DictionaryBlock.class);
        assertBlockEquals(VARCHAR, flushedField, dictionaryBlock);
    }

    @Test
    public void testFlattenUnhelpfulDictionariesOnRelease()
    {
        // Create unhelpful dictionary wrapping
        Block valueBlock = createRandomBlockForType(VARCHAR, 10, 0.25f);
        Block dictionaryBlock = DictionaryBlock.create(10, valueBlock, new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9});
        Page inputPage = new Page(dictionaryBlock);

        // Ensure the builder allows the entire value block to be inserted without being full
        int maxPageBytes = toIntExact(valueBlock.getSizeInBytes() * 10);
        int maxDirectSize = maxPageBytes * 10;
        PositionsAppenderPageBuilder pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                maxPageBytes,
                maxDirectSize,
                List.of(VARCHAR),
                new PositionsAppenderFactory(new BlockTypeOperators()));

        pageBuilder.appendToOutputPartition(inputPage, IntArrayList.wrap(new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}));
        assertThat(pageBuilder.getSizeInBytes()).isEqualTo(Integer.BYTES * 10);
        assertThat(pageBuilder.isFull()).isFalse();

        assertThat(pageBuilder.flushOrFlattenBeforeRelease())
                .as("pageBuilder should not force a flush")
                .isEqualTo(Optional.empty());
        assertThat(pageBuilder.isFull()).isFalse();
        assertThat(pageBuilder.getSizeInBytes())
                .as("pageBuilder should have transitioned to direct mode").isEqualTo(valueBlock.getSizeInBytes());

        Page result = pageBuilder.build();
        assertThat(result.getBlock(0) instanceof ValueBlock)
                .as("result should not be a dictionary block")
                .isTrue();

        // a dictionary in a row field is flattened too
        PositionsAppenderPageBuilder rowPageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                maxPageBytes,
                maxDirectSize,
                List.of(RowType.anonymous(List.of(VARCHAR))),
                new PositionsAppenderFactory(new BlockTypeOperators()));
        rowPageBuilder.appendToOutputPartition(new Page(RowBlock.fromFieldBlocks(10, new Block[] {dictionaryBlock})), IntArrayList.wrap(new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}));

        assertThat(rowPageBuilder.flushOrFlattenBeforeRelease()).isEmpty();
        Block flattenedField = ((RowBlock) rowPageBuilder.build().getBlock(0)).getFieldBlock(0);
        assertThat(flattenedField).isInstanceOf(ValueBlock.class);
        assertBlockEquals(VARCHAR, flattenedField, dictionaryBlock);
    }

    @Test
    public void testIsFullPage()
    {
        int maxPageBytes = 1000;

        // Zero-channel page depends only on MAX_POSITION_COUNT
        assertThat(isFullPage(new Page(PositionsAppenderPageBuilder.MAX_POSITION_COUNT - 1), maxPageBytes)).isFalse();
        assertThat(isFullPage(new Page(PositionsAppenderPageBuilder.MAX_POSITION_COUNT), maxPageBytes)).isTrue();

        // ValueBlock page matches maxPageBytes threshold
        Page smallValuePage = new Page(createLongsBlock(1, 2, 3));
        assertThat(smallValuePage.getSizeInBytes()).isLessThan(maxPageBytes);
        assertFullness(smallValuePage, BIGINT, maxPageBytes, false);

        Page exactLimitValuePage = new Page(createStringsBlock("a".repeat(maxPageBytes - Integer.BYTES - Byte.BYTES)));
        assertThat(exactLimitValuePage.getSizeInBytes()).isEqualTo(maxPageBytes);
        assertFullness(exactLimitValuePage, VARCHAR, maxPageBytes, true);

        Page largeValuePage = new Page(createStringsBlock("a".repeat(maxPageBytes)));
        assertFullness(largeValuePage, VARCHAR, maxPageBytes, true);

        // RLE page with a small value buffers until direct size reaches 8 * maxPageBytes, while a value at maxPageBytes is full immediately
        Page belowDirectLimitRlePage = new Page(RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("a".repeat(200)), 10));
        assertThat(belowDirectLimitRlePage.getSizeInBytes()).isGreaterThanOrEqualTo(maxPageBytes);
        assertFullness(belowDirectLimitRlePage, VARCHAR, maxPageBytes, false);

        Page aboveDirectLimitRlePage = new Page(RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("a".repeat(200)), 50));
        assertFullness(aboveDirectLimitRlePage, VARCHAR, maxPageBytes, true);

        Page largeValueRlePage = new Page(RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("a".repeat(maxPageBytes)), 2));
        assertThat(largeValueRlePage.getSizeInBytes()).isLessThan(maxPageBytes * 8L);
        assertFullness(largeValueRlePage, VARCHAR, maxPageBytes, true);

        // Dictionary page is full when ids reach maxPageBytes or direct size reaches 8 * maxPageBytes
        Block dictionary = createStringsBlock("a".repeat(200), "b".repeat(200));
        Page belowDirectLimitDictionaryPage = new Page(DictionaryBlock.create(10, dictionary, new int[] {0, 1, 0, 1, 0, 1, 0, 1, 0, 1}));
        assertThat(belowDirectLimitDictionaryPage.getSizeInBytes()).isGreaterThanOrEqualTo(maxPageBytes);
        assertFullness(belowDirectLimitDictionaryPage, VARCHAR, maxPageBytes, false);

        int[] largeIds = new int[50];
        for (int i = 0; i < largeIds.length; i++) {
            largeIds[i] = i % 2;
        }
        Page aboveDirectLimitDictionaryPage = new Page(DictionaryBlock.create(largeIds.length, dictionary, largeIds));
        assertFullness(aboveDirectLimitDictionaryPage, VARCHAR, maxPageBytes, true);

        Block shortDictionary = createStringsBlock("a", "b");
        Page belowIdsLimitDictionaryPage = new Page(DictionaryBlock.create(249, shortDictionary, new int[249]));
        assertThat(belowIdsLimitDictionaryPage.getSizeInBytes()).isLessThan(maxPageBytes * 8L);
        assertFullness(belowIdsLimitDictionaryPage, VARCHAR, maxPageBytes, false);

        Page atIdsLimitDictionaryPage = new Page(DictionaryBlock.create(250, shortDictionary, new int[250]));
        assertThat(atIdsLimitDictionaryPage.getSizeInBytes()).isLessThan(maxPageBytes * 8L);
        assertFullness(atIdsLimitDictionaryPage, VARCHAR, maxPageBytes, true);

        // RowBlock with nested RLE field stays compact in RowPositionsAppender even though RowBlock.getSizeInBytes() counts expanded size
        RowType rowType = RowType.anonymous(List.of(VARCHAR));
        Page rowWithNestedRlePage = new Page(RowBlock.fromFieldBlocks(50, new Block[] {RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("a".repeat(200)), 50)}));
        assertThat(rowWithNestedRlePage.getSizeInBytes()).isGreaterThanOrEqualTo(maxPageBytes * 8L);
        assertFullness(rowWithNestedRlePage, rowType, maxPageBytes, false);

        Page largeRowWithNestedRlePage = new Page(RowBlock.fromFieldBlocks(200, new Block[] {RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("a".repeat(200)), 200)}));
        assertFullness(largeRowWithNestedRlePage, rowType, maxPageBytes, true);

        // RowBlock with nested dictionary field also matches RowPositionsAppender compactness
        Page rowWithNestedDictionaryPage = new Page(RowBlock.fromFieldBlocks(50, new Block[] {DictionaryBlock.create(largeIds.length, dictionary, largeIds)}));
        assertThat(rowWithNestedDictionaryPage.getSizeInBytes()).isGreaterThanOrEqualTo(maxPageBytes * 8L);
        assertFullness(rowWithNestedDictionaryPage, rowType, maxPageBytes, false);

        // Nested RowBlock inside RowBlock with non-zero region offsets counts only the visible region
        RowType twoFieldRowType = RowType.anonymous(List.of(VARCHAR, VARCHAR));
        RowType nestedRowType = RowType.anonymous(List.of(twoFieldRowType));
        String[] offsetValues = new String[60];
        for (int i = 0; i < offsetValues.length; i++) {
            offsetValues[i] = (i >= 15 && i < 35) ? "a" : "x".repeat(500);
        }
        Block innerRow = RowBlock.fromFieldBlocks(
                        60,
                        new Block[] {
                                RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("a".repeat(200)), 60),
                                createStringsBlock(offsetValues),
                        })
                .getRegion(5, 50);
        Page nestedRowPage = new Page(RowBlock.fromFieldBlocks(50, new Block[] {innerRow}).getRegion(10, 20));
        assertThat(nestedRowPage.getSizeInBytes()).isGreaterThanOrEqualTo(maxPageBytes);
        assertFullness(nestedRowPage, nestedRowType, maxPageBytes, false);
    }

    private static void assertFullness(Page page, Type type, int maxPageBytes, boolean expected)
    {
        assertThat(isFullPage(page, maxPageBytes)).isEqualTo(expected);
        PositionsAppenderPageBuilder builder = PositionsAppenderPageBuilder.withMaxPageSize(maxPageBytes, List.of(type), POSITIONS_APPENDER_FACTORY);
        builder.appendToOutputPartition(page);
        assertThat(builder.isFull()).isEqualTo(expected);
    }
}
