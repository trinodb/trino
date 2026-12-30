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

import com.google.common.collect.ImmutableList;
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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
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
    private static final PositionsAppenderFactory POSITIONS_APPENDER_FACTORY = new PositionsAppenderFactory();

    @Test
    public void testFullOnPositionCountLimit()
    {
        int maxPageBytes = 1024 * 1024;
        int maxDirectSize = maxPageBytes * 10;
        PositionsAppenderPageBuilder pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                maxPageBytes,
                maxDirectSize,
                List.of(VARCHAR),
                POSITIONS_APPENDER_FACTORY);

        RunLengthEncodedBlock rleBlock = (RunLengthEncodedBlock) RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("test"), 10);
        Page inputPage = new Page(rleBlock);

        int[] positions = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
        // Append 32760 positions, just less than MAX_POSITION_COUNT
        assertThat(PositionsAppenderPageBuilder.MAX_POSITION_COUNT)
                .as("expected MAX_POSITION_COUNT to be 32768")
                .isEqualTo(32768);
        for (int i = 0; i < 3276; i++) {
            pageBuilder.appendToOutputPartition(inputPage, positions, 0, positions.length);
        }
        assertThat(pageBuilder.isFull())
                .as("pageBuilder should still not be full")
                .isFalse();
        // Append 10 more positions, crossing the threshold on position count
        pageBuilder.appendToOutputPartition(inputPage, positions, 0, positions.length);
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
                POSITIONS_APPENDER_FACTORY);

        PositionsAppenderSizeAccumulator sizeAccumulator = pageBuilder.computeAppenderSizes();
        assertThat(sizeAccumulator.getSizeInBytes()).isEqualTo(0L);
        assertThat(sizeAccumulator.getDirectSizeInBytes()).isEqualTo(0L);
        assertThat(pageBuilder.isFull()).isFalse();

        RunLengthEncodedBlock rleBlock = (RunLengthEncodedBlock) RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("test"), 10);
        Page inputPage = new Page(rleBlock);

        int[] positions = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
        pageBuilder.appendToOutputPartition(inputPage, positions, 0, positions.length);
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
            pageBuilder.appendToOutputPartition(inputPage, positions, 0, positions.length);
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
        Page result = pageBuilder.build(new DictionarySealScratch());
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
                POSITIONS_APPENDER_FACTORY);

        BlockBuilder dictionaryBuilder = VARCHAR.createBlockBuilder(null, 2);
        VARCHAR.writeString(dictionaryBuilder, "first");
        VARCHAR.writeString(dictionaryBuilder, "second");
        Block valueBlock = dictionaryBuilder.build();
        Block dictionaryBlock = DictionaryBlock.create(10, valueBlock, new int[] {0, 1, 0, 1, 0, 1, 0, 1, 0, 1});
        Page inputPage = new Page(dictionaryBlock);

        int[] positions = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
        pageBuilder.appendToOutputPartition(inputPage, positions, 0, positions.length);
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
            pageBuilder.appendToOutputPartition(inputPage, positions, 0, positions.length);
        }
        assertThat(pageBuilder.isFull()).isTrue();

        Page result = pageBuilder.build(new DictionarySealScratch());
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
                POSITIONS_APPENDER_FACTORY);

        int[] ids = new int[] {0, 1, 0, 1, 0, 1, 0, 1, 0, 1};
        Page inputPage = new Page(DictionaryBlock.create(10, createVarcharDictionary(), ids));
        pageBuilder.appendToOutputPartition(inputPage, new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, 0, 10);

        assertThat(pageBuilder.isFull()).isFalse();
        assertThat(pageBuilder.flushOrSealStaleDictionaries(inputPage, new DictionarySealScratch()))
                .as("appending the same dictionary does not flatten")
                .isEmpty();

        Page pageWithOtherDictionary = new Page(DictionaryBlock.create(10, createVarcharDictionary(), ids));
        // the 10 buffered ids flatten to 105 bytes, more than the 100 byte page
        Optional<Page> flushedPage = pageBuilder.flushOrSealStaleDictionaries(pageWithOtherDictionary, new DictionarySealScratch());
        assertThat(flushedPage)
                .as("pageBuilder should flush before sealing or flattening")
                .isPresent();
        assertThat(flushedPage.get().getPositionCount()).isEqualTo(10);
        assertThat(flushedPage.get().getBlock(0) instanceof DictionaryBlock)
                .as("result should be dictionary encoded")
                .isTrue();
    }

    @Test
    public void testSealSmallDictionaryWithoutFlushing()
    {
        int maxPageBytes = 1000;
        int maxDirectSize = maxPageBytes * 8;
        PositionsAppenderPageBuilder pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                maxPageBytes,
                maxDirectSize,
                List.of(VARCHAR, VARCHAR),
                POSITIONS_APPENDER_FACTORY);
        DictionarySealScratch scratch = new DictionarySealScratch();

        // each page has a new dictionary in the first channel, whose 10 rows reference 2 of its 3 entries and flatten to
        // 105 bytes, less than the 1000 byte page, and continues the dictionary of the second channel
        int[] ids = new int[] {1, 2, 1, 2, 1, 2, 1, 2, 1, 2};
        Block continuedDictionary = createVarcharDictionary();
        Block previousDictionary = null;
        for (int page = 0; page < 3; page++) {
            Block dictionary = createStringsBlock("unused", "first", "second");
            Page inputPage = new Page(DictionaryBlock.create(10, dictionary, ids), DictionaryBlock.create(10, continuedDictionary, new int[10]));
            assertThat(pageBuilder.flushOrSealStaleDictionaries(inputPage, scratch))
                    .as("sealing a dictionary that fits in the current page does not flush")
                    .isEmpty();
            if (previousDictionary != null) {
                assertThat(pageBuilder.retainsDictionary(previousDictionary))
                        .as("the sealed dictionary is no longer referenced")
                        .isFalse();
            }
            pageBuilder.appendToOutputPartition(inputPage, new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, 0, 10);
            previousDictionary = dictionary;
        }

        Page result = pageBuilder.build(scratch);
        assertThat(result.getBlock(0)).isInstanceOf(DictionaryBlock.class);
        DictionaryBlock sealedBlock = (DictionaryBlock) result.getBlock(0);
        assertBlockEquals(VARCHAR, sealedBlock, createStringsBlock(IntStream.range(0, 30).mapToObj(position -> position % 2 == 0 ? "first" : "second").toList()));
        // the local dictionary holds the 2 entries each page references, in first reference order, so compacting keeps it
        assertThat(sealedBlock.getDictionary().getPositionCount()).isEqualTo(6);
        assertThat(sealedBlock.compact()).isSameAs(sealedBlock);
        assertThat(((DictionaryBlock) result.getBlock(1)).getDictionary())
                .as("the dictionary every page continues stays encoded")
                .isSameAs(continuedDictionary);
    }

    @Test
    public void testFlushSealedRowsThatFillPageOnceFlattened()
    {
        PositionsAppenderPageBuilder pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(1000, 8000, List.of(VARCHAR), POSITIONS_APPENDER_FACTORY);
        DictionarySealScratch scratch = new DictionarySealScratch();
        List<Page> pages = new ArrayList<>();
        // the 10 rows of each run flatten to 105 bytes, so 9 sealed runs and the open one fill the page once flattened
        for (int run = 0; run < 11; run++) {
            appendAsPartitioner(pageBuilder, new Page(DictionaryBlock.create(10, createStringsBlock("first", "second"), new int[] {0, 1, 0, 1, 0, 1, 0, 1, 0, 1})), scratch, pages);
        }

        assertThat(pages).hasSize(1);
        assertThat(pages.getFirst().getPositionCount()).isEqualTo(100);
        assertThat(pages.getFirst().getBlock(0)).isInstanceOf(DictionaryBlock.class);
        assertBlockEquals(VARCHAR, pages.getFirst().getBlock(0), createStringsBlock(IntStream.range(0, 100).mapToObj(position -> position % 2 == 0 ? "first" : "second").toList()));
    }

    @Test
    public void testKeepRleRunsInLocalDictionary()
    {
        PositionsAppenderPageBuilder pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                10_000,
                80_000,
                List.of(VARCHAR),
                POSITIONS_APPENDER_FACTORY);
        DictionarySealScratch scratch = new DictionarySealScratch();
        List<Page> pages = new ArrayList<>();

        String first = "a".repeat(200);
        String second = "b".repeat(200);
        String third = "c".repeat(200);
        ValueBlock secondValue = createStringsBlock(second);
        ValueBlock thirdValue = createStringsBlock(third);

        // first, second, second, third, third verifies that rleValue updates on each new entry and reuses the last entry
        // even when equal values arrive in separate blocks
        appendAsPartitioner(pageBuilder, new Page(RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice(first), 20)), scratch, pages);
        appendAsPartitioner(pageBuilder, new Page(RunLengthEncodedBlock.create(secondValue, 20)), scratch, pages);
        appendAsPartitioner(pageBuilder, new Page(RunLengthEncodedBlock.create(createStringsBlock(second), 20)), scratch, pages);
        appendAsPartitioner(pageBuilder, new Page(RunLengthEncodedBlock.create(thirdValue, 20)), scratch, pages);
        appendAsPartitioner(pageBuilder, new Page(RunLengthEncodedBlock.create(createStringsBlock(third), 20)), scratch, pages);
        assertThat(pages).isEmpty();

        // 3 entries of 205 bytes + 100 ids of 4 bytes = 1,015 bytes vs 20,500 bytes flattened
        PositionsAppenderSizeAccumulator sizes = pageBuilder.computeAppenderSizes();
        assertThat(sizes.getSizeInBytes()).isEqualTo(3 * 205L + 100 * Integer.BYTES);
        assertThat(sizes.getDirectSizeInBytes()).isEqualTo(100 * 205L);

        // a fully sealed local dictionary holds no open input dictionary and stays buffered across release
        assertThat(pageBuilder.flushOrFlattenBeforeRelease(scratch)).isEmpty();

        Block built = pageBuilder.build(scratch).getBlock(0);
        assertThat(built).isInstanceOf(DictionaryBlock.class);
        DictionaryBlock dictionaryBlock = (DictionaryBlock) built;
        assertThat(dictionaryBlock.getDictionary().getPositionCount()).isEqualTo(3);

        ImmutableList.Builder<String> expected = ImmutableList.builder();
        IntStream.range(0, 20).forEach(_ -> expected.add(first));
        IntStream.range(0, 40).forEach(_ -> expected.add(second));
        IntStream.range(0, 40).forEach(_ -> expected.add(third));
        assertBlockEquals(VARCHAR, dictionaryBlock, createStringsBlock(expected.build()));
    }

    @Test
    public void testRleFollowedByDictionary()
    {
        PositionsAppenderPageBuilder pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                10_000,
                80_000,
                List.of(VARCHAR),
                POSITIONS_APPENDER_FACTORY);
        DictionarySealScratch scratch = new DictionarySealScratch();
        List<Page> pages = new ArrayList<>();

        String first = "a".repeat(100);
        String second = "b".repeat(100);
        String third = "c".repeat(100);
        appendAsPartitioner(pageBuilder, new Page(RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice(first), 20)), scratch, pages);
        Block dictionaryBlock = DictionaryBlock.create(20, createStringsBlock(second, third), IntStream.range(0, 20).map(i -> i % 2).toArray());
        assertThat(dictionaryBlock).isInstanceOf(DictionaryBlock.class);
        appendAsPartitioner(pageBuilder, new Page(dictionaryBlock), scratch, pages);
        assertThat(pages).isEmpty();

        Block result = pageBuilder.build(scratch).getBlock(0);
        assertThat(result).isInstanceOf(DictionaryBlock.class);
        assertThat(((DictionaryBlock) result).getDictionary().getPositionCount()).isEqualTo(3);

        ImmutableList.Builder<String> expected = ImmutableList.builder();
        IntStream.range(0, 20).forEach(_ -> expected.add(first));
        IntStream.range(0, 20).mapToObj(i -> i % 2 == 0 ? second : third).forEach(expected::add);
        assertBlockEquals(VARCHAR, result, createStringsBlock(expected.build()));
    }

    @ParameterizedTest
    @CsvSource({
            "100000, 255, true, true",
            "100000, 256, true, false",
            "100000, 255, false, false",
            "16000, 100, true, false",
    })
    public void testRleLocalDictionaryFallback(int maxPageBytes, int uniqueRunCount, boolean appendRepeatedRun, boolean encoded)
    {
        // distinct 1-row runs of 40-byte strings cost 49 bytes/row as local dictionary vs 45 bytes/row flat, so fallback
        // triggers once buffered rows reach 256 or the local dictionary's encoded size reaches a quarter of maxPageBytes;
        // without a later repeated run, finishing the page also flattens the local dictionary
        PositionsAppenderPageBuilder pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                maxPageBytes,
                maxPageBytes * 8L,
                List.of(VARCHAR),
                POSITIONS_APPENDER_FACTORY);
        DictionarySealScratch scratch = new DictionarySealScratch();
        List<Page> pages = new ArrayList<>();
        ImmutableList.Builder<String> expected = ImmutableList.builder();
        int[] firstPosition = {0};
        for (int i = 0; i < uniqueRunCount; i++) {
            String value = "%040d".formatted(i);
            Page page = new Page(RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice(value), 2));
            pageBuilder.flushOrSealStaleDictionaries(page, scratch).ifPresent(pages::add);
            pageBuilder.appendToOutputPartition(page, firstPosition, 0, 1);
            expected.add(value);
        }
        if (appendRepeatedRun) {
            String repeated = "r".repeat(40);
            appendAsPartitioner(pageBuilder, new Page(RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice(repeated), 200)), scratch, pages);
            IntStream.range(0, 200).forEach(_ -> expected.add(repeated));
        }

        assertThat(pages).isEmpty();
        Block result = pageBuilder.build(scratch).getBlock(0);
        assertThat(result).isInstanceOf(encoded ? DictionaryBlock.class : ValueBlock.class);
        assertBlockEquals(VARCHAR, result, createStringsBlock(expected.build()));
    }

    @Test
    public void testMixedDictionaryAndRleRunsInLocalDictionary()
    {
        PositionsAppenderPageBuilder pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                10_000,
                80_000,
                List.of(VARCHAR),
                POSITIONS_APPENDER_FACTORY);
        DictionarySealScratch scratch = new DictionarySealScratch();
        List<Page> pages = new ArrayList<>();

        String first = "a".repeat(100);
        String second = "b".repeat(100);
        String third = "c".repeat(100);
        String fourth = "d".repeat(100);

        // open dictionary run -> sealed on RLE -> RLE run -> reopened dictionary run -> repeat earlier RLE block (must not
        // reuse the dictionary run's entry because startDictionary cleared rleValue)
        Block firstDictionary = createStringsBlock(first, second);
        appendAsPartitioner(pageBuilder, new Page(DictionaryBlock.create(10, firstDictionary, new int[] {0, 1, 0, 1, 0, 1, 0, 1, 0, 1})), scratch, pages);
        ValueBlock thirdValue = createStringsBlock(third);
        appendAsPartitioner(pageBuilder, new Page(RunLengthEncodedBlock.create(thirdValue, 10)), scratch, pages);
        assertThat(pageBuilder.retainsDictionary(firstDictionary)).isFalse();
        Block fourthBlock = DictionaryBlock.create(10, createStringsBlock(fourth, "unused"), new int[10]);
        assertThat(fourthBlock).isInstanceOf(DictionaryBlock.class);
        appendAsPartitioner(pageBuilder, new Page(fourthBlock), scratch, pages);
        appendAsPartitioner(pageBuilder, new Page(RunLengthEncodedBlock.create(thirdValue, 10)), scratch, pages);

        assertThat(pages).isEmpty();
        Block result = pageBuilder.build(scratch).getBlock(0);
        assertThat(result).isInstanceOf(DictionaryBlock.class);
        assertThat(((DictionaryBlock) result).getDictionary().getPositionCount()).isEqualTo(5);

        ImmutableList.Builder<String> expected = ImmutableList.builder();
        IntStream.range(0, 10).mapToObj(i -> i % 2 == 0 ? first : second).forEach(expected::add);
        IntStream.range(0, 10).forEach(_ -> expected.add(third));
        IntStream.range(0, 10).forEach(_ -> expected.add(fourth));
        IntStream.range(0, 10).forEach(_ -> expected.add(third));
        assertBlockEquals(VARCHAR, result, createStringsBlock(expected.build()));
    }

    @ParameterizedTest
    @CsvSource({"100000, 3, 4, false", "100000, 3, 3, false", "16000, 1, 2, false", "100000, 1, 4, true"})
    public void testLocalDictionaryFallback(int maxPageBytes, int uniquePageCount, int pageCount, boolean encoded)
    {
        int maxDirectSize = maxPageBytes * 8;
        PositionsAppenderPageBuilder pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                maxPageBytes,
                maxDirectSize,
                List.of(VARCHAR),
                POSITIONS_APPENDER_FACTORY);
        DictionarySealScratch scratch = new DictionarySealScratch();

        // each row of the unique pages references its own 40 byte entry, so the local dictionary is larger than the flat rows,
        // and a seal falls back to flat once it reaches 256 rows or a quarter of the page. At a 100,000 byte page, the seals of
        // 100 and 200 rows are kept, too few to judge, and the seal that would reach 300 rows falls back, at the switch to the
        // last page or when the page is built. At a 16,000 byte page, the first seal of 100 rows takes 4,900 bytes and falls
        // back at once. The repeated ids of the last page, which a kept local dictionary would encode cheaply, do not undo it.
        // At a 100,000 byte page with one unique page, its seal of 100 rows is kept, too few to judge, and each later seal
        // adds one entry, so the page builds dictionary encoded.
        int[] uniqueIds = IntStream.range(0, 100).toArray();
        int[] repeatedIds = new int[100];
        ImmutableList.Builder<String> expectedValues = ImmutableList.builder();
        for (int page = 0; page < pageCount; page++) {
            List<String> entries = IntStream.range(page * 100, (page + 1) * 100).mapToObj(value -> "%040d".formatted(value)).toList();
            int[] ids = page < uniquePageCount ? uniqueIds : repeatedIds;
            Page inputPage = new Page(DictionaryBlock.create(100, createStringsBlock(entries), ids));
            assertThat(pageBuilder.flushOrSealStaleDictionaries(inputPage, scratch)).isEmpty();
            pageBuilder.appendToOutputPartition(inputPage, IntStream.range(0, 100).toArray(), 0, 100);
            Arrays.stream(ids).mapToObj(entries::get).forEach(expectedValues::add);
        }

        Block result = pageBuilder.build(scratch).getBlock(0);
        assertThat(result).isInstanceOf(encoded ? DictionaryBlock.class : ValueBlock.class);
        assertBlockEquals(VARCHAR, result, createStringsBlock(expectedValues.build()));
    }

    @Test
    public void testFlattenBesideDictionaryTooLargeToSeal()
    {
        int maxPageBytes = 1000;
        int maxDirectSize = maxPageBytes * 8;
        // the large dictionary has more than 65,536 entries, so its runs cannot be sealed, and its rows reference only its
        // 3 entries of 205 bytes, which the average entry of about 5 bytes underestimates
        Block largeDictionary = createStringsBlock(IntStream.range(0, 65_537).mapToObj(id -> id < 3 ? "%0200d".formatted(id) : "").toList());
        Page smallDictionaryPage = new Page(DictionaryBlock.create(4, createVarcharDictionary(), new int[] {0, 1, 0, 1}));
        // the small dictionary's run is sealed by a page whose rows the partition receives, or by one that sends it none
        for (boolean idle : List.of(false, true)) {
            PositionsAppenderPageBuilder pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                    maxPageBytes,
                    maxDirectSize,
                    List.of(VARCHAR),
                    POSITIONS_APPENDER_FACTORY);
            DictionarySealScratch scratch = new DictionarySealScratch();
            List<Page> pages = new ArrayList<>();
            appendAsPartitioner(pageBuilder, smallDictionaryPage, scratch, pages);
            Page otherSmallDictionaryPage = new Page(DictionaryBlock.create(4, createVarcharDictionary(), new int[] {0, 1, 0, 1}));
            if (idle) {
                assertThat(pageBuilder.flushOrSealStaleDictionaries(otherSmallDictionaryPage, scratch)).isEmpty();
            }
            else {
                appendAsPartitioner(pageBuilder, otherSmallDictionaryPage, scratch, pages);
            }
            for (int page = 0; page < 200; page++) {
                appendAsPartitioner(pageBuilder, new Page(DictionaryBlock.create(4, largeDictionary, new int[] {0, 1, 2, 0})), scratch, pages);
            }
            pages.add(pageBuilder.build(scratch));

            // the sealed rows are flattened with the first rows of the large dictionary, so the page fills while flat
            assertThat(pages.getFirst().getBlock(0)).isInstanceOf(ValueBlock.class);
            assertThat(pages.getFirst().getSizeInBytes())
                    .as("flat page, idle partition: %s", idle)
                    .isLessThan(2L * maxPageBytes);
            // once flushed, the large dictionary's rows stay encoded
            assertThat(pages.subList(1, pages.size()))
                    .hasSizeGreaterThan(1)
                    .allSatisfy(page -> assertThat(page.getBlock(0)).isInstanceOf(DictionaryBlock.class));
        }
    }

    @Test
    public void testFlattenFirstRunOfDictionaryTooLargeToSeal()
    {
        PositionsAppenderPageBuilder pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(100_000, 800_000, List.of(VARCHAR), POSITIONS_APPENDER_FACTORY);
        DictionarySealScratch scratch = new DictionarySealScratch();
        List<Page> pages = new ArrayList<>();
        Block largeDictionary = createStringsBlock(IntStream.range(0, 65_537).mapToObj("%040d"::formatted).toList());
        appendAsPartitioner(pageBuilder, new Page(DictionaryBlock.create(100, largeDictionary, new int[100])), scratch, pages);
        appendAsPartitioner(pageBuilder, new Page(DictionaryBlock.create(100, createStringsBlock("a".repeat(40), "b".repeat(40)), new int[100])), scratch, pages);

        assertThat(pages).isEmpty();
        assertThat(pageBuilder.build(scratch).getBlock(0)).isInstanceOf(ValueBlock.class);
    }

    @Test
    public void testFlattenFinishedLocalDictionaryLargerThanFlatRows()
    {
        // 100 BIGINT rows reference 99 entries of two dictionaries, so the local dictionary takes 99 entries of 9 bytes and
        // 100 ids, 1,291 bytes, more than the 900 bytes of flat rows; with too few rows to judge while the page fills, it
        // is kept until the page is finished
        Page firstPage = new Page(DictionaryBlock.create(50, createLongSequenceBlock(0, 50), IntStream.range(0, 50).map(id -> id % 49).toArray()));
        Page secondPage = new Page(DictionaryBlock.create(50, createLongSequenceBlock(50, 100), IntStream.range(0, 50).toArray()));
        Block expected = createLongsBlock(LongStream.concat(IntStream.range(0, 50).map(id -> id % 49).asLongStream(), LongStream.range(50, 100)).boxed().toList());
        for (boolean release : List.of(false, true)) {
            PositionsAppenderPageBuilder pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                    100_000,
                    800_000,
                    List.of(BIGINT),
                    POSITIONS_APPENDER_FACTORY);
            DictionarySealScratch scratch = new DictionarySealScratch();
            List<Page> pages = new ArrayList<>();
            appendAsPartitioner(pageBuilder, firstPage, scratch, pages);
            appendAsPartitioner(pageBuilder, secondPage, scratch, pages);
            assertThat(pages).isEmpty();
            if (release) {
                assertThat(pageBuilder.flushOrFlattenBeforeRelease(scratch))
                        .as("a local dictionary larger than its flat rows does not force a flush")
                        .isEmpty();
            }

            Block result = pageBuilder.build(scratch).getBlock(0);
            assertThat(result).isInstanceOf(ValueBlock.class);
            assertBlockEquals(BIGINT, result, expected);
        }
    }

    /**
     * Appends every row of {@code page} the way {@link PagePartitioner} does, adding each page flushed to {@code pages}.
     */
    private static void appendAsPartitioner(PositionsAppenderPageBuilder pageBuilder, Page page, DictionarySealScratch scratch, List<Page> pages)
    {
        pageBuilder.flushOrSealStaleDictionaries(page, scratch).ifPresent(pages::add);
        pageBuilder.appendToOutputPartition(page, IntStream.range(0, page.getPositionCount()).toArray(), 0, page.getPositionCount());
        if (pageBuilder.isFull()) {
            pages.add(pageBuilder.build(scratch));
        }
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
                POSITIONS_APPENDER_FACTORY);

        // the average entry estimates the 4 buffered ids at 510 bytes, but each references the 250 byte entry
        // (245 bytes plus 5 bytes of offset and null flag), so together they reach exactly the 1000 byte page
        Block dictionary = createStringsBlock("", "a".repeat(245));
        int[] ids = new int[] {1, 1, 1, 1};
        pageBuilder.appendToOutputPartition(new Page(DictionaryBlock.create(4, dictionary, ids)), new int[] {0, 1, 2, 3}, 0, 4);
        assertThat(pageBuilder.isFull()).isFalse();

        Page pageWithOtherDictionary = new Page(DictionaryBlock.create(4, createVarcharDictionary(), ids));
        assertThat(pageBuilder.flushOrSealStaleDictionaries(pageWithOtherDictionary, new DictionarySealScratch()))
                .as("flattened size is measured from the referenced entries, not the average entry")
                .isPresent();

        // the average entry estimates 8 buffered ids at 1020 bytes, but each references the 5 byte empty entry
        pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                maxPageBytes,
                maxDirectSize,
                List.of(VARCHAR),
                POSITIONS_APPENDER_FACTORY);
        int[] smallEntryIds = new int[8];
        pageBuilder.appendToOutputPartition(new Page(DictionaryBlock.create(8, dictionary, smallEntryIds)), new int[] {0, 1, 2, 3, 4, 5, 6, 7}, 0, 8);
        assertThat(pageBuilder.isFull()).isFalse();

        Optional<Page> flushedPage = pageBuilder.flushOrSealStaleDictionaries(new Page(DictionaryBlock.create(8, createVarcharDictionary(), smallEntryIds)), new DictionarySealScratch());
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
                POSITIONS_APPENDER_FACTORY);

        BlockBuilder dictionaryBuilder = VARCHAR.createBlockBuilder(null, 2);
        VARCHAR.writeString(dictionaryBuilder, "first");
        VARCHAR.writeString(dictionaryBuilder, "second");
        Block valueBlock = dictionaryBuilder.build();
        Block dictionaryBlock = DictionaryBlock.create(10, valueBlock, new int[] {0, 1, 0, 1, 0, 1, 0, 1, 0, 1});
        Page inputPage = new Page(dictionaryBlock);

        pageBuilder.appendToOutputPartition(inputPage, new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, 0, 10);
        // Dictionary mode appender should report the size of the ID's, but doesn't currently track
        // the per-position size at all because it would be inefficient
        assertThat(pageBuilder.getSizeInBytes()).isEqualTo(Integer.BYTES * 10);
        assertThat(pageBuilder.isFull()).isFalse();

        Optional<Page> flushedPage = pageBuilder.flushOrFlattenBeforeRelease(new DictionarySealScratch());
        assertThat(flushedPage.isPresent())
                .as("pageBuilder should force flush the dictionary")
                .isTrue();
        assertThat(flushedPage.get().getBlock(0) instanceof DictionaryBlock)
                .as("result should be dictionary encoded")
                .isTrue();

        // Reusing the builder must not overwrite the ids in the flushed page.
        pageBuilder.appendToOutputPartition(inputPage, new int[] {1, 1, 0}, 0, 3);
        assertBlockEquals(VARCHAR, pageBuilder.build(new DictionarySealScratch()).getBlock(0), createStringsBlock("second", "second", "first"));
        assertBlockEquals(VARCHAR, flushedPage.orElseThrow().getBlock(0), dictionaryBlock);

        // a dictionary in a row field is flushed with its encoding preserved
        PositionsAppenderPageBuilder rowPageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                maxPageBytes,
                maxDirectSize,
                List.of(RowType.anonymous(List.of(VARCHAR))),
                POSITIONS_APPENDER_FACTORY);
        rowPageBuilder.appendToOutputPartition(new Page(RowBlock.fromFieldBlocks(10, new Block[] {dictionaryBlock})), new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, 0, 10);
        assertThat(rowPageBuilder.isFull()).isFalse();

        Block flushedField = ((RowBlock) rowPageBuilder.flushOrFlattenBeforeRelease(new DictionarySealScratch()).orElseThrow().getBlock(0)).getFieldBlock(0);
        assertThat(flushedField).isInstanceOf(DictionaryBlock.class);
        assertBlockEquals(VARCHAR, flushedField, dictionaryBlock);

        // the runs of two dictionaries are sealed into a local dictionary of 122 bytes, less than the 210 bytes of flat rows,
        // and hold no references to input pages, so release keeps them buffered without flushing
        PositionsAppenderPageBuilder localDictionaryPageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                1000,
                8000,
                List.of(VARCHAR),
                POSITIONS_APPENDER_FACTORY);
        DictionarySealScratch scratch = new DictionarySealScratch();
        List<Page> pages = new ArrayList<>();
        Block secondDictionary = createVarcharDictionary();
        appendAsPartitioner(localDictionaryPageBuilder, inputPage, scratch, pages);
        appendAsPartitioner(localDictionaryPageBuilder, new Page(DictionaryBlock.create(10, secondDictionary, new int[] {0, 1, 0, 1, 0, 1, 0, 1, 0, 1})), scratch, pages);
        assertThat(pages).isEmpty();

        assertThat(localDictionaryPageBuilder.flushOrFlattenBeforeRelease(scratch)).isEmpty();
        assertThat(localDictionaryPageBuilder.retainsDictionary(valueBlock)).isFalse();
        assertThat(localDictionaryPageBuilder.retainsDictionary(secondDictionary)).isFalse();
        Block builtLocalDictionary = localDictionaryPageBuilder.build(scratch).getBlock(0);
        assertThat(builtLocalDictionary).isInstanceOf(DictionaryBlock.class);
        assertBlockEquals(VARCHAR, builtLocalDictionary, createStringsBlock(IntStream.range(0, 20).mapToObj(position -> position % 2 == 0 ? "first" : "second").toList()));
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
                POSITIONS_APPENDER_FACTORY);

        pageBuilder.appendToOutputPartition(inputPage, new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, 0, 10);
        assertThat(pageBuilder.getSizeInBytes()).isEqualTo(Integer.BYTES * 10);
        assertThat(pageBuilder.isFull()).isFalse();

        assertThat(pageBuilder.flushOrFlattenBeforeRelease(new DictionarySealScratch()))
                .as("pageBuilder should not force a flush")
                .isEqualTo(Optional.empty());
        assertThat(pageBuilder.isFull()).isFalse();
        assertThat(pageBuilder.getSizeInBytes())
                .as("pageBuilder should have transitioned to direct mode").isEqualTo(valueBlock.getSizeInBytes());

        Page result = pageBuilder.build(new DictionarySealScratch());
        assertThat(result.getBlock(0) instanceof ValueBlock)
                .as("result should not be a dictionary block")
                .isTrue();

        // a dictionary in a row field is flattened too
        PositionsAppenderPageBuilder rowPageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(
                maxPageBytes,
                maxDirectSize,
                List.of(RowType.anonymous(List.of(VARCHAR))),
                POSITIONS_APPENDER_FACTORY);
        rowPageBuilder.appendToOutputPartition(new Page(RowBlock.fromFieldBlocks(10, new Block[] {dictionaryBlock})), new int[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, 0, 10);

        assertThat(rowPageBuilder.flushOrFlattenBeforeRelease(new DictionarySealScratch())).isEmpty();
        Block flattenedField = ((RowBlock) rowPageBuilder.build(new DictionarySealScratch()).getBlock(0)).getFieldBlock(0);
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
