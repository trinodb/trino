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
package io.trino.execution.buffer;

import com.google.common.collect.ImmutableList;
import io.airlift.compress.v3.Compressor;
import io.airlift.compress.v3.lz4.Lz4JavaCompressor;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceInput;
import io.airlift.slice.SliceOutput;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.metadata.InternalBlockEncodingSerde;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.Type;
import io.trino.tpch.LineItem;
import io.trino.tpch.LineItemGenerator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import javax.crypto.SecretKey;

import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongRepeatBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.CompressionCodec.ZSTD;
import static io.trino.execution.buffer.PageSplitterUtil.estimateSerializedSizeInBytes;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_HEADER_SIZE;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPagePositionCount;
import static io.trino.execution.buffer.PagesSerdeUtil.readPages;
import static io.trino.execution.buffer.PagesSerdeUtil.writePages;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.PlanTester.TESTING_BLOCK_ENCODING_MANAGER;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static io.trino.util.Ciphers.createRandomAesEncryptionKey;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;
import static org.junit.jupiter.params.provider.Arguments.arguments;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestPagesSerde
{
    private BlockEncodingSerde blockEncodingSerde;

    @BeforeAll
    public void setup()
    {
        blockEncodingSerde = new InternalBlockEncodingSerde(TESTING_BLOCK_ENCODING_MANAGER, TESTING_TYPE_MANAGER);
    }

    @AfterAll
    public void teardown()
    {
        blockEncodingSerde = null;
    }

    @ParameterizedTest
    @MethodSource("roundTripCases")
    public void testRoundTrip(List<Type> types, int rowCount)
    {
        LineItemGenerator lineItemGenerator = new LineItemGenerator(1, 1, 1);
        Iterator<LineItem> iterator = lineItemGenerator.iterator();
        int pageCount = 3;
        List<Page> pages = IntStream.range(0, pageCount)
                .mapToObj(_ -> generatePage(types, rowCount, iterator))
                .collect(toImmutableList());
        // Tiny 107-byte blocks are covered on empty through medium pages (up to 12,000 rows);
        // skip them on jumbo pages where they split a single page into >100k encrypted/compressed blocks.
        if (rowCount < 15_000) {
            testRoundTrip(types, pages, 107);
        }
        testRoundTrip(types, pages, 1009);
        testRoundTrip(types, pages, 64 * 1024);
        testRoundTrip(types, pages, 128 * 1024);
    }

    private static Stream<Arguments> roundTripCases()
    {
        return Stream.of(
                // empty pages
                arguments(ImmutableList.of(), 0),
                arguments(ImmutableList.of(BIGINT), 0),
                // tiny pages
                arguments(ImmutableList.of(BIGINT), 1),
                arguments(ImmutableList.of(VARCHAR), 1),
                arguments(ImmutableList.of(VARCHAR, DOUBLE), 1),
                arguments(ImmutableList.of(BIGINT), 30),
                arguments(ImmutableList.of(VARCHAR), 20),
                arguments(ImmutableList.of(VARCHAR, DOUBLE), 15),
                // small pages
                arguments(ImmutableList.of(BIGINT), 300),
                arguments(ImmutableList.of(VARCHAR), 200),
                arguments(ImmutableList.of(VARCHAR, DOUBLE), 150),
                arguments(ImmutableList.of(BIGINT, VARCHAR, DOUBLE), 300),
                arguments(ImmutableList.of(VARCHAR, VARCHAR, DOUBLE), 200),
                arguments(ImmutableList.of(VARCHAR, VARCHAR, VARCHAR, VARCHAR), 150),
                // medium pages
                arguments(ImmutableList.of(BIGINT, VARCHAR, DOUBLE), 3000),
                arguments(ImmutableList.of(VARCHAR, VARCHAR, DOUBLE), 2000),
                arguments(ImmutableList.of(VARCHAR, VARCHAR, VARCHAR, VARCHAR), 1500),
                arguments(ImmutableList.of(BIGINT, VARCHAR, DOUBLE), 12000),
                arguments(ImmutableList.of(VARCHAR, VARCHAR, DOUBLE), 9000),
                arguments(ImmutableList.of(VARCHAR, VARCHAR, VARCHAR, VARCHAR, VARCHAR, BIGINT), 8000),
                // jumbo pages
                arguments(ImmutableList.of(BIGINT, VARCHAR, DOUBLE), 30000),
                arguments(ImmutableList.of(VARCHAR, VARCHAR, DOUBLE), 20000),
                arguments(ImmutableList.of(VARCHAR, VARCHAR, VARCHAR, VARCHAR), 15000),
                arguments(ImmutableList.of(BIGINT, VARCHAR, DOUBLE), 120000),
                arguments(ImmutableList.of(VARCHAR, VARCHAR, DOUBLE), 90000),
                arguments(ImmutableList.of(VARCHAR, VARCHAR, VARCHAR, VARCHAR, VARCHAR, BIGINT), 80000));
    }

    private void testRoundTrip(List<Type> types, List<Page> pages)
    {
        // small blocks (to test corner cases)
        testRoundTrip(types, pages, 107);
        testRoundTrip(types, pages, 1009);
        // large blocks (to test real world scenario)
        testRoundTrip(types, pages, 64 * 1024);
        testRoundTrip(types, pages, 128 * 1024);
    }

    private void testRoundTrip(List<Type> types, List<Page> pages, int blockSizeInBytes)
    {
        // without encryption
        testRoundTrip(types, pages, false, blockSizeInBytes);
        // with encryption
        testRoundTrip(types, pages, true, blockSizeInBytes);
    }

    private void testRoundTrip(List<Type> types, List<Page> pages, boolean encryptionEnabled, int blockSizeInBytes)
    {
        Optional<SecretKey> encryptionKey = encryptionEnabled ? Optional.of(createRandomAesEncryptionKey()) : Optional.empty();
        for (CompressionCodec compressionCodec : CompressionCodec.values()) {
            PagesSerdeFactory pagesSerdeFactory = new PagesSerdeFactory(blockEncodingSerde, compressionCodec, blockSizeInBytes);
            PageSerializer serializer = pagesSerdeFactory.createSerializer(encryptionKey);
            PageDeserializer deserializer = pagesSerdeFactory.createDeserializer(encryptionKey);

            for (Page page : pages) {
                Slice serialized = serializer.serialize(page);
                Page deserialized = deserializer.deserialize(serialized);
                assertPageEquals(types, deserialized, page);
            }
        }
    }

    private static Page generatePage(List<Type> types, int rowCount, Iterator<LineItem> iterator)
    {
        PageBuilder pageBuilder = new PageBuilder(types);
        for (int row = 0; row < rowCount; row++) {
            pageBuilder.declarePosition();
            LineItem lineItem = iterator.next();
            for (int column = 0; column < types.size(); column++) {
                Type type = types.get(column);
                if (BIGINT.equals(type)) {
                    BIGINT.writeLong(pageBuilder.getBlockBuilder(column), lineItem.orderKey());
                }
                else if (VARCHAR.equals(type)) {
                    VARCHAR.writeString(pageBuilder.getBlockBuilder(column), lineItem.comment());
                }
                else if (DOUBLE.equals(type)) {
                    DOUBLE.writeDouble(pageBuilder.getBlockBuilder(column), lineItem.extendedPrice());
                }
            }
        }

        return pageBuilder.build();
    }

    @Test
    public void testSmallPageWithEncryption()
    {
        // Regression test for https://github.com/trinodb/trino/issues/23531
        // Small pages that fit within a single encrypted block caused IndexOutOfBoundsException
        // because decrypt() unconditionally read the next block header after all blocks were consumed.
        SecretKey encryptionKey = createRandomAesEncryptionKey();
        for (CompressionCodec compressionCodec : CompressionCodec.values()) {
            // Use a large block size so the page fits in a single encrypted block
            PagesSerdeFactory serdeFactory = new PagesSerdeFactory(blockEncodingSerde, compressionCodec, 64 * 1024);
            PageSerializer serializer = serdeFactory.createSerializer(Optional.of(encryptionKey));
            PageDeserializer deserializer = serdeFactory.createDeserializer(Optional.of(encryptionKey));

            // Single-row page is small enough to fit in one encrypted block
            BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(1);
            BIGINT.writeLong(builder, 42);
            Page page = new Page(builder.build());

            Slice serialized = serializer.serialize(page);
            Page deserialized = deserializer.deserialize(serialized);
            assertPageEquals(ImmutableList.of(BIGINT), deserialized, page);
        }
    }

    @Test
    public void testRoundTripMixedPageSizes()
    {
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR, DOUBLE);
        Iterator<LineItem> iterator = new LineItemGenerator(1, 1, 1).iterator();
        List<Page> pages = ImmutableList.of(
                generatePage(types, 1, iterator),
                generatePage(types, 300, iterator),
                generatePage(types, 450, iterator),
                generatePage(types, 30000, iterator),
                generatePage(types, 20, iterator),
                generatePage(types, 3000, iterator));
        testRoundTrip(types, pages);
    }

    @Test
    public void testRetainedSizeIncludesCompressor()
    {
        int blockSizeInBytes = 64 * 1024;
        Compressor compressor = new Lz4JavaCompressor();
        PageSerializer serializer = new CompressingEncryptingPageSerializer(blockEncodingSerde, Optional.of(compressor), Optional.empty(), blockSizeInBytes);
        // with no page in progress, the compressor is counted at the size it needs for a full block
        assertThat(serializer.getRetainedSizeInBytes()).isGreaterThanOrEqualTo(compressor.getRetainedSizeInBytes(blockSizeInBytes));
    }

    @Test
    public void testSmallPageBuffersIndependentOfBlockSize()
    {
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR, DOUBLE);
        Page page = generatePage(types, 10, new LineItemGenerator(1, 1, 1).iterator());
        for (Optional<SecretKey> encryptionKey : ImmutableList.of(Optional.<SecretKey>empty(), Optional.of(createRandomAesEncryptionKey()))) {
            for (CompressionCodec compressionCodec : CompressionCodec.values()) {
                assertThat(retainedSizesAfterRoundTrip(types, page, compressionCodec, encryptionKey, 1024 * 1024))
                        .isEqualTo(retainedSizesAfterRoundTrip(types, page, compressionCodec, encryptionKey, 64 * 1024));
            }
        }
    }

    @Test
    public void testRetainedMemoryBounded()
    {
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR, DOUBLE);
        Iterator<LineItem> iterator = new LineItemGenerator(1, 1, 1).iterator();
        Page smallPage = generatePage(types, 10, iterator);
        Page largePage = generatePage(types, 39_000, iterator);
        // a large page, close to the size at which PageSplitterUtil splits pages, gets a buffer over 2 MB
        assertThat(estimateSerializedSizeInBytes(largePage)).isBetween(DataSize.of(1750, KILOBYTE).toBytes(), DataSize.of(2, MEGABYTE).toBytes());
        // a huge page gets a buffer over the 4 MB the serializer keeps
        Page hugePage = generatePage(types, 100_000, iterator);
        assertThat(estimateSerializedSizeInBytes(hugePage)).isGreaterThan(DataSize.of(4, MEGABYTE).toBytes());
        Page hugeCompressiblePage = new Page(createLongRepeatBlock(0, 600_000));
        assertThat(estimateSerializedSizeInBytes(hugeCompressiblePage)).isGreaterThan(DataSize.of(4, MEGABYTE).toBytes());
        int blockSizeInBytes = 1009;
        for (Optional<SecretKey> encryptionKey : ImmutableList.of(Optional.<SecretKey>empty(), Optional.of(createRandomAesEncryptionKey()))) {
            for (CompressionCodec compressionCodec : CompressionCodec.values()) {
                PagesSerdeFactory serdeFactory = new PagesSerdeFactory(blockEncodingSerde, compressionCodec, blockSizeInBytes);
                PageSerializer serializer = serdeFactory.createSerializer(encryptionKey);
                PageDeserializer deserializer = serdeFactory.createDeserializer(encryptionKey);
                long serializerBlockBuffersBound = serializer.getRetainedSizeInBytes() + 3L * blockSizeInBytes;
                long deserializerBlockBuffersBound = deserializer.getRetainedSizeInBytes() + 3L * blockSizeInBytes;

                // the serializer keeps the page buffer of a large page, and reuses it for the next page
                assertCompactRoundTrip(types, serializer, deserializer, largePage);
                long serializerRetainedSize = serializer.getRetainedSizeInBytes();
                assertThat(serializerRetainedSize).isGreaterThan(DataSize.of(2, MEGABYTE).toBytes());
                assertCompactRoundTrip(types, serializer, deserializer, smallPage);
                assertThat(serializer.getRetainedSizeInBytes()).isEqualTo(serializerRetainedSize);

                // the serializer does not keep the page buffer of a huge page, and hands the buffer out as the page when
                // the page fills at least half of it, as an uncompressed page does; a compressed page may be copied out instead
                Slice serializedHugePage = serializer.serialize(hugePage);
                if (compressionCodec == NONE) {
                    assertThat(serializedHugePage.isCompact()).isFalse();
                }
                assertThat(serializer.getRetainedSizeInBytes()).isLessThanOrEqualTo(serializerBlockBuffersBound);
                // the next page does not overwrite the buffer handed out with the huge page
                assertCompactRoundTrip(types, serializer, deserializer, smallPage);
                assertPageEquals(types, deserializer.deserialize(serializedHugePage), hugePage);
                // a compressed huge page that fills less than half of its buffer is copied out
                if (compressionCodec != NONE) {
                    assertCompactRoundTrip(ImmutableList.of(BIGINT), serializer, deserializer, hugeCompressiblePage);
                }

                assertThat(deserializer.getRetainedSizeInBytes()).isLessThanOrEqualTo(deserializerBlockBuffersBound);
            }
        }
    }

    private static void assertCompactRoundTrip(List<Type> types, PageSerializer serializer, PageDeserializer deserializer, Page page)
    {
        Slice serialized = serializer.serialize(page);
        // the serialized page holds no unused buffer space
        assertThat(serialized.isCompact()).isTrue();
        assertPageEquals(types, deserializer.deserialize(serialized), page);
    }

    @Test
    public void testSerializeAfterFailedPage()
    {
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR, DOUBLE);
        // the failure comes after the first column is written, which spans several compression blocks
        Page page = generatePage(types, 3000, new LineItemGenerator(1, 1, 1).iterator());
        int blockSizeInBytes = 1009;
        for (Optional<SecretKey> encryptionKey : ImmutableList.of(Optional.<SecretKey>empty(), Optional.of(createRandomAesEncryptionKey()))) {
            for (CompressionCodec compressionCodec : CompressionCodec.values()) {
                PageSerializer serializer = new PagesSerdeFactory(new FailOnceBlockEncodingSerde(blockEncodingSerde), compressionCodec, blockSizeInBytes).createSerializer(encryptionKey);
                PageDeserializer deserializer = new PagesSerdeFactory(blockEncodingSerde, compressionCodec, blockSizeInBytes).createDeserializer(encryptionKey);

                assertThatThrownBy(() -> serializer.serialize(page))
                        .hasMessage("Injected failure");
                // the next page does not see the partially written page
                assertPageEquals(types, deserializer.deserialize(serializer.serialize(page)), page);
            }
        }
    }

    @Test
    public void testInvalidEncryptedBlockSize()
    {
        Optional<SecretKey> encryptionKey = Optional.of(createRandomAesEncryptionKey());
        PagesSerdeFactory serdeFactory = new PagesSerdeFactory(blockEncodingSerde, NONE);
        Page page = generatePage(ImmutableList.of(BIGINT), 10, new LineItemGenerator(1, 1, 1).iterator());
        Slice serialized = serdeFactory.createSerializer(encryptionKey).serialize(page).copy();
        serialized.setInt(SERIALIZED_PAGE_HEADER_SIZE, 1 << 30);

        PageDeserializer deserializer = serdeFactory.createDeserializer(encryptionKey);
        assertThatThrownBy(() -> deserializer.deserialize(serialized))
                .isInstanceOf(TrinoException.class)
                .hasMessageContaining("Invalid encrypted block size 1073741824");
    }

    @Test
    @Timeout(30)
    public void testBlockLongerThanPage()
    {
        // bulk reads, over a page without its last 1000 values and part of one more
        assertTruncatedPageFails(blockEncodingSerde, new Page(createLongSequenceBlock(0, 3000)), 1000 * Long.BYTES + 3);
        // single-value reads; 1009 values in 1009-byte blocks leave the last value alone in the last block, and dropping 3 bytes cuts it to 5
        assertTruncatedPageFails(new RolloverBlockSerde(), createTestPage(1009), 3);
    }

    private static void assertTruncatedPageFails(BlockEncodingSerde serde, Page page, int droppedBytes)
    {
        // the page spans several compression blocks
        int blockSizeInBytes = 1009;
        BlockEncodingSerde truncatingSerde = new TruncatingBlockEncodingSerde(serde, droppedBytes);
        for (Optional<SecretKey> encryptionKey : ImmutableList.of(Optional.<SecretKey>empty(), Optional.of(createRandomAesEncryptionKey()))) {
            for (CompressionCodec compressionCodec : CompressionCodec.values()) {
                Slice serialized = new PagesSerdeFactory(truncatingSerde, compressionCodec, blockSizeInBytes).createSerializer(encryptionKey).serialize(page);
                PageDeserializer deserializer = new PagesSerdeFactory(serde, compressionCodec, blockSizeInBytes).createDeserializer(encryptionKey);
                assertThatThrownBy(() -> deserializer.deserialize(serialized))
                        .isInstanceOf(TrinoException.class)
                        .hasMessageContaining("Cannot read");
            }
        }
    }

    @Test
    public void testPageCutInsideCompressedBlock()
    {
        Page page = new Page(createLongSequenceBlock(0, 3000));
        // only compressed pages have block markers, and an encrypted page would fail its own size check first
        for (CompressionCodec compressionCodec : ImmutableList.of(LZ4, ZSTD)) {
            PagesSerdeFactory serdeFactory = new PagesSerdeFactory(blockEncodingSerde, compressionCodec);
            Slice serialized = serdeFactory.createSerializer(Optional.empty()).serialize(page);
            // cut inside the page's only compressed block; a view keeps the cut bytes in memory after the page, as in a larger exchange buffer
            Slice truncated = serialized.slice(0, serialized.length() - 10);
            PageDeserializer deserializer = serdeFactory.createDeserializer(Optional.empty());
            assertThatThrownBy(() -> deserializer.deserialize(truncated))
                    .isInstanceOf(TrinoException.class)
                    .hasMessageContaining("Invalid compressed block size");
        }
    }

    @Test
    public void testLargeLogicalSizeEncodedPages()
    {
        int positionCount = 25_000;
        String valueA = "a".repeat(100_000);
        String valueB = "b".repeat(100_000);

        Page rlePage = new Page(RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice(valueA), positionCount));
        assertThat(rlePage.getSizeInBytes()).isGreaterThan(Integer.MAX_VALUE);

        Block dictionary = createStringsBlock(valueA, valueB);
        int[] ids = new int[positionCount];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = i % 2;
        }
        Page dictionaryPage = new Page(DictionaryBlock.create(positionCount, dictionary, ids));
        assertThat(dictionaryPage.getSizeInBytes()).isGreaterThan(Integer.MAX_VALUE);

        for (CompressionCodec compressionCodec : CompressionCodec.values()) {
            PagesSerdeFactory serdeFactory = new PagesSerdeFactory(blockEncodingSerde, compressionCodec);
            PageSerializer serializer = serdeFactory.createSerializer(Optional.empty());
            PageDeserializer deserializer = serdeFactory.createDeserializer(Optional.empty());

            Page deserializedRle = deserializer.deserialize(serializer.serialize(rlePage));
            assertThat(deserializedRle.getPositionCount()).isEqualTo(positionCount);
            assertThat(deserializedRle.getBlock(0)).isInstanceOf(RunLengthEncodedBlock.class);
            assertBlockEquals(VARCHAR, ((RunLengthEncodedBlock) deserializedRle.getBlock(0)).getValue(), ((RunLengthEncodedBlock) rlePage.getBlock(0)).getValue());

            Slice serializedDictionary = serializer.serialize(dictionaryPage);
            assertThat(getSerializedPagePositionCount(serializedDictionary)).isEqualTo(positionCount);
            assertThat(serializedDictionary.length()).isLessThan(400_000);

            Page deserializedDictionary = deserializer.deserialize(serializedDictionary);
            assertThat(deserializedDictionary.getPositionCount()).isEqualTo(positionCount);
            assertThat(deserializedDictionary.getBlock(0)).isInstanceOf(DictionaryBlock.class);
            assertBlockEquals(VARCHAR, ((DictionaryBlock) deserializedDictionary.getBlock(0)).getDictionary(), dictionary);
            assertThat(deserializedDictionary.getRetainedSizeInBytes()).isLessThan(1_000_000);
        }
    }

    private List<Long> retainedSizesAfterRoundTrip(List<Type> types, Page page, CompressionCodec compressionCodec, Optional<SecretKey> encryptionKey, int blockSizeInBytes)
    {
        PagesSerdeFactory serdeFactory = new PagesSerdeFactory(blockEncodingSerde, compressionCodec, blockSizeInBytes);
        PageSerializer serializer = serdeFactory.createSerializer(encryptionKey);
        PageDeserializer deserializer = serdeFactory.createDeserializer(encryptionKey);
        assertPageEquals(types, deserializer.deserialize(serializer.serialize(page)), page);
        return ImmutableList.of(serializer.getRetainedSizeInBytes(), deserializer.getRetainedSizeInBytes());
    }

    @Test
    public void testBigintSerializedSize()
    {
        BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(5);

        // empty page
        Page page = new Page(builder.build());
        int pageSize = serializedSize(ImmutableList.of(BIGINT), page);
        assertThat(pageSize).isEqualTo(35);

        // page with one value
        BIGINT.writeLong(builder, 123);
        pageSize = 35; // Now we have moved to the normal block implementation so the page size overhead is 35
        page = new Page(builder.build());
        int firstValueSize = serializedSize(ImmutableList.of(BIGINT), page) - pageSize;
        assertThat(firstValueSize).isEqualTo(8); // value size + value overhead

        // page with two values
        BIGINT.writeLong(builder, 456);
        page = new Page(builder.build());
        int secondValueSize = serializedSize(ImmutableList.of(BIGINT), page) - (pageSize + firstValueSize);
        assertThat(secondValueSize).isEqualTo(8); // value size (value overhead is shared with previous value)
    }

    @Test
    public void testVarcharSerializedSize()
    {
        BlockBuilder builder = VARCHAR.createBlockBuilder(null, 5);

        // empty page
        Page page = new Page(builder.build());
        int pageSize = serializedSize(ImmutableList.of(VARCHAR), page);
        assertThat(pageSize).isEqualTo(43);

        // page with one value
        VARCHAR.writeString(builder, "alice");
        pageSize = 43; // Now we have moved to the normal block implementation so the page size overhead is 43
        page = new Page(builder.build());
        int firstValueSize = serializedSize(ImmutableList.of(VARCHAR), page) - pageSize;
        assertThat(firstValueSize).isEqualTo(4 + 5); // ending offset + nonNullsCount + "alice"

        // page with two values
        VARCHAR.writeString(builder, "bob");
        page = new Page(builder.build());
        int secondValueSize = serializedSize(ImmutableList.of(VARCHAR), page) - (pageSize + firstValueSize);
        assertThat(secondValueSize).isEqualTo(4 + 3); // one additional ending offset + "bob" (null shared with first entry)
    }

    private int serializedSize(List<Type> types, Page expectedPage)
    {
        PagesSerdeFactory serdeFactory = new PagesSerdeFactory(blockEncodingSerde, NONE);
        PageSerializer serializer = serdeFactory.createSerializer(Optional.empty());
        PageDeserializer deserializer = serdeFactory.createDeserializer(Optional.empty());
        DynamicSliceOutput sliceOutput = new DynamicSliceOutput(1024);
        writePages(serializer, sliceOutput, expectedPage);
        Slice slice = sliceOutput.slice();

        Iterator<Page> pageIterator = readPages(deserializer, slice.getInput());
        if (pageIterator.hasNext()) {
            assertPageEquals(types, pageIterator.next(), expectedPage);
        }
        else {
            assertThat(expectedPage.getPositionCount()).isEqualTo(0);
        }
        assertThat(pageIterator.hasNext()).isFalse();

        return slice.length();
    }

    @Test
    public void testDeserializationWithRollover()
    {
        // test non-zero rollover when refilling buffer on deserialization
        for (int blockSize = 100; blockSize < 500; blockSize += 101) {
            for (int numberOfEntries = 500; numberOfEntries < 1000; numberOfEntries += 99) {
                testDeserializationWithRollover(blockSize, numberOfEntries);
            }
        }
    }

    private void testDeserializationWithRollover(int blockSize, int numberOfEntries)
    {
        testDeserializationWithRollover(false, numberOfEntries, blockSize);
        testDeserializationWithRollover(true, numberOfEntries, blockSize);
    }

    private void testDeserializationWithRollover(boolean encryptionEnabled, int numberOfEntries, int blockSize)
    {
        RolloverBlockSerde blockSerde = new RolloverBlockSerde();
        Optional<SecretKey> encryptionKey = encryptionEnabled ? Optional.of(createRandomAesEncryptionKey()) : Optional.empty();
        for (CompressionCodec compressionCodec : CompressionCodec.values()) {
            PagesSerdeFactory pagesSerdeFactory = new PagesSerdeFactory(blockSerde, compressionCodec, blockSize);
            PageSerializer serializer = pagesSerdeFactory.createSerializer(encryptionKey);
            PageDeserializer deserializer = pagesSerdeFactory.createDeserializer(encryptionKey);

            Page page = createTestPage(numberOfEntries);
            Slice serialized = serializer.serialize(page);
            Page deserialized = deserializer.deserialize(serialized);
            assertThat(deserialized.getChannelCount()).isEqualTo(1);

            VariableWidthBlock expected = (VariableWidthBlock) page.getBlock(0);
            VariableWidthBlock actual = (VariableWidthBlock) deserialized.getBlock(0);

            assertThat(actual.getRawSlice().getBytes()).isEqualTo(expected.getRawSlice().getBytes());
        }
    }

    private static Page createTestPage(int numberOfEntries)
    {
        Slice slice = Slices.allocate(Integer.BYTES + numberOfEntries * Long.BYTES);
        SliceOutput out = slice.getOutput();
        out.writeInt(numberOfEntries);
        for (int i = 0; i < numberOfEntries; i++) {
            out.writeLong(i);
        }
        return new Page(new VariableWidthBlock(1, slice, new int[] {0, slice.length()}, Optional.empty()));
    }

    private static class FailOnceBlockEncodingSerde
            implements BlockEncodingSerde
    {
        private final BlockEncodingSerde delegate;
        private boolean failed;

        private FailOnceBlockEncodingSerde(BlockEncodingSerde delegate)
        {
            this.delegate = delegate;
        }

        @Override
        public Block readBlock(SliceInput input)
        {
            return delegate.readBlock(input);
        }

        @Override
        public void writeBlock(SliceOutput output, Block block)
        {
            delegate.writeBlock(output, block);
            if (!failed) {
                failed = true;
                throw new RuntimeException("Injected failure");
            }
        }

        @Override
        public Type readType(SliceInput sliceInput)
        {
            return delegate.readType(sliceInput);
        }

        @Override
        public void writeType(SliceOutput sliceOutput, Type type)
        {
            delegate.writeType(sliceOutput, type);
        }
    }

    private static class TruncatingBlockEncodingSerde
            implements BlockEncodingSerde
    {
        private final BlockEncodingSerde delegate;
        private final int truncatedBytes;

        private TruncatingBlockEncodingSerde(BlockEncodingSerde delegate, int truncatedBytes)
        {
            this.delegate = delegate;
            this.truncatedBytes = truncatedBytes;
        }

        @Override
        public Block readBlock(SliceInput input)
        {
            return delegate.readBlock(input);
        }

        @Override
        public void writeBlock(SliceOutput output, Block block)
        {
            // write the block without its last bytes
            DynamicSliceOutput blockOutput = new DynamicSliceOutput(1024);
            delegate.writeBlock(blockOutput, block);
            output.writeBytes(blockOutput.slice(), 0, blockOutput.size() - truncatedBytes);
        }

        @Override
        public Type readType(SliceInput sliceInput)
        {
            return delegate.readType(sliceInput);
        }

        @Override
        public void writeType(SliceOutput sliceOutput, Type type)
        {
            delegate.writeType(sliceOutput, type);
        }
    }

    private static class RolloverBlockSerde
            implements BlockEncodingSerde
    {
        @Override
        public Block readBlock(SliceInput input)
        {
            int numberOfEntries = input.readInt();

            Slice slice = Slices.allocate(Integer.BYTES + numberOfEntries * Long.BYTES);
            SliceOutput out = slice.getOutput();
            out.writeInt(numberOfEntries);
            for (int i = 0; i < numberOfEntries; ++i) {
                // read 8 bytes at a time
                out.writeLong(input.readLong());
            }
            return new VariableWidthBlock(1, slice, new int[] {0, slice.length()}, Optional.empty());
        }

        @Override
        public void writeBlock(SliceOutput output, Block block)
        {
            VariableWidthBlock variableWidthBlock = (VariableWidthBlock) block;
            Slice slice = variableWidthBlock.getSlice(0);

            int numberOfEntries = slice.getInt(0);
            output.writeInt(numberOfEntries);

            int offset = 4;
            for (int i = 0; i < numberOfEntries; ++i) {
                long value = slice.getLong(offset);
                offset += 8;
                long b7 = value >> 56 & 0xFFL;
                long b6 = value >> 48 & 0xFFL;
                long b5 = value >> 40 & 0xFFL;
                long b4 = value >> 32 & 0xFFL;
                long b3 = value >> 24 & 0xFFL;
                long b2 = value >> 16 & 0xFFL;
                long b1 = value >> 8 & 0xFFL;
                long b0 = value & 0xFFL;
                // write one byte at a time
                output.writeByte((int) b0);
                output.writeByte((int) b1);
                output.writeByte((int) b2);
                output.writeByte((int) b3);
                output.writeByte((int) b4);
                output.writeByte((int) b5);
                output.writeByte((int) b6);
                output.writeByte((int) b7);
            }
        }

        @Override
        public Type readType(SliceInput sliceInput)
        {
            throw new RuntimeException("not implemented");
        }

        @Override
        public void writeType(SliceOutput sliceOutput, Type type)
        {
            throw new RuntimeException("not implemented");
        }
    }
}
