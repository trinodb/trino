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

import com.amazon.corretto.crypto.provider.AmazonCorrettoCryptoProvider;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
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
import io.trino.spi.block.IntArrayBlock;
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

import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;

import java.io.ByteArrayOutputStream;
import java.lang.foreign.MemorySegment;
import java.security.GeneralSecurityException;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.base.StandardSystemProperty.OS_ARCH;
import static com.google.common.base.StandardSystemProperty.OS_NAME;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.concat;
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
import static io.trino.execution.buffer.PagesSerdeFactory.SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES;
import static io.trino.execution.buffer.PagesSerdeFactory.createCompressor;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_CIPHER_ASSOCIATED_DATA_SIZE;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_CIPHER_NAME;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_CIPHER_NONCE_SIZE;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_CIPHER_TAG_SIZE;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_COMPRESSED_SIZE_OFFSET;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_HEADER_SIZE;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_POSITION_COUNT_OFFSET;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_UNCOMPRESSED_SIZE_OFFSET;
import static io.trino.execution.buffer.PagesSerdeUtil.createPageCipher;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPagePositionCount;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPageUncompressedSizeInBytes;
import static io.trino.execution.buffer.PagesSerdeUtil.readPages;
import static io.trino.execution.buffer.PagesSerdeUtil.writePages;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.spi.StandardErrorCode.CORRUPT_PAGE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.PlanTester.TESTING_BLOCK_ENCODING_MANAGER;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static io.trino.util.Ciphers.createRandomAesEncryptionKey;
import static java.util.Collections.nCopies;
import static javax.crypto.Cipher.DECRYPT_MODE;
import static javax.crypto.Cipher.ENCRYPT_MODE;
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
        testRoundTrip(types, pages, SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES);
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
        testRoundTrip(types, pages, SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES);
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
            for (boolean packedBlockEncodings : ImmutableList.of(false, true)) {
                PagesSerdeFactory pagesSerdeFactory = new PagesSerdeFactory(blockEncodingSerde, compressionCodec, packedBlockEncodings, false, blockSizeInBytes);
                PageSerializer serializer = pagesSerdeFactory.createSerializer(encryptionKey);
                PageDeserializer deserializer = pagesSerdeFactory.createDeserializer(encryptionKey);

                for (Page page : pages) {
                    Slice serialized = serializer.serialize(page);
                    Page deserialized = deserializer.deserialize(serialized);
                    assertPageEquals(types, deserialized, page);
                }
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
        PageSerializer serializer = new CompressingEncryptingPageSerializer(blockEncodingSerde, Optional.of(compressor), false, Optional.empty(), blockSizeInBytes);
        // with no page in progress, the compressor is counted at the size it needs for a full block
        assertThat(serializer.getRetainedSizeInBytes()).isGreaterThanOrEqualTo(compressor.getRetainedSizeInBytes(blockSizeInBytes));
    }

    @Test
    public void testAdaptiveCompressionOfCompressibleData()
    {
        // a stream that compresses tries every block
        for (CompressionCodec compressionCodec : ImmutableList.of(LZ4, ZSTD)) {
            CountingCompressor compressor = new CountingCompressor(createCompressor(compressionCodec).orElseThrow());
            PageSerializer serializer = new CompressingEncryptingPageSerializer(blockEncodingSerde, Optional.of(compressor), true, Optional.empty(), SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES);
            long uncompressedSize = 0;
            for (int i = 0; i < 4; i++) {
                // three full blocks and a smaller last one
                uncompressedSize += getSerializedPageUncompressedSizeInBytes(serializer.serialize(new Page(createLongRepeatBlock(i, 100_000))));
            }
            assertThat(compressor.inputBytes()).isEqualTo(uncompressedSize);
        }
    }

    @Test
    public void testAdaptiveCompressionBacksOffFromIncompressibleData()
    {
        int blockSizeInBytes = SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES;
        for (CompressionCodec compressionCodec : ImmutableList.of(LZ4, ZSTD)) {
            CountingCompressor compressor = new CountingCompressor(createCompressor(compressionCodec).orElseThrow());
            PageSerializer serializer = new CompressingEncryptingPageSerializer(blockEncodingSerde, Optional.of(compressor), true, Optional.empty(), blockSizeInBytes);
            PageDeserializer deserializer = new PagesSerdeFactory(blockEncodingSerde, compressionCodec, blockSizeInBytes).createDeserializer(Optional.empty());

            // random bytes do not compress, so after the first page, the blocks of each position are tried less and less often
            Random random = new Random(42);
            long uncompressedSize = 0;
            for (int i = 0; i < 128; i++) {
                Page page = randomBytesPage(random, 1024, 1024);
                Slice serialized = serializer.serialize(page);
                assertPageEquals(ImmutableList.of(VARBINARY), deserializer.deserialize(serialized), page);
                uncompressedSize += getSerializedPageUncompressedSizeInBytes(serialized);
            }
            assertThat(compressor.inputBytes()).isLessThan(uncompressedSize / 10);

            // each position is still tried at least once in 61 pages, so it compresses again once the data does
            List<Type> types = ImmutableList.of(BIGINT, VARCHAR, DOUBLE);
            Iterator<LineItem> iterator = new LineItemGenerator(1, 1, 1).iterator();
            Slice serialized = null;
            for (int i = 0; i < 61; i++) {
                // a single block
                Page page = generatePage(types, 2_000, iterator);
                serialized = serializer.serialize(page);
                assertPageEquals(types, deserializer.deserialize(serialized), page);
            }
            assertThat(serialized.length()).isLessThan(getSerializedPageUncompressedSizeInBytes(serialized) * 4 / 5);
        }
    }

    @Test
    public void testAdaptiveCompressionOfPagesWithIncompressibleColumns()
    {
        // random bytes fill the first blocks of each page, then text, then random integers in the last block; each block
        // position backs off on its own, so the text compresses as without adaptive compression, and the random bytes
        // are not compressed on every page
        int blockSizeInBytes = SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES;
        List<Type> types = ImmutableList.of(VARBINARY, VARCHAR, INTEGER);
        for (CompressionCodec compressionCodec : ImmutableList.of(LZ4, ZSTD)) {
            CountingCompressor adaptiveCompressor = new CountingCompressor(createCompressor(compressionCodec).orElseThrow());
            PageSerializer adaptiveSerializer = new CompressingEncryptingPageSerializer(blockEncodingSerde, Optional.of(adaptiveCompressor), true, Optional.empty(), blockSizeInBytes);
            CountingCompressor compressor = new CountingCompressor(createCompressor(compressionCodec).orElseThrow());
            PageSerializer serializer = new CompressingEncryptingPageSerializer(blockEncodingSerde, Optional.of(compressor), false, Optional.empty(), blockSizeInBytes);
            PageDeserializer deserializer = new PagesSerdeFactory(blockEncodingSerde, compressionCodec, blockSizeInBytes).createDeserializer(Optional.empty());
            Iterator<LineItem> iterator = new LineItemGenerator(1, 1, 1).iterator();
            Random random = new Random(42);
            for (int i = 0; i < 20; i++) {
                int positionCount = 16_000;
                Page page = new Page(
                        randomBytesPage(random, positionCount, 64).getBlock(0),
                        generatePage(ImmutableList.of(VARCHAR), positionCount, iterator).getBlock(0),
                        new IntArrayBlock(positionCount, Optional.empty(), random.ints(positionCount).toArray()));
                Slice adaptivePage = adaptiveSerializer.serialize(page);
                assertPageEquals(types, deserializer.deserialize(adaptivePage), page);
                assertThat(adaptivePage.length()).isLessThan(serializer.serialize(page).length() * 21 / 20);
            }
            assertThat(adaptiveCompressor.inputBytes()).isLessThan(compressor.inputBytes() / 2);
        }
    }

    @Test
    public void testAdaptiveCompressionKeepsPageFormat()
    {
        // adaptive compression writes the same format, and the same pages for data that compresses
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR, DOUBLE);
        Page page = generatePage(types, 12_000, new LineItemGenerator(1, 1, 1).iterator());
        for (CompressionCodec compressionCodec : CompressionCodec.values()) {
            for (Optional<SecretKey> encryptionKey : ImmutableList.of(Optional.<SecretKey>empty(), Optional.of(createRandomAesEncryptionKey()))) {
                for (boolean packedBlockEncodings : ImmutableList.of(false, true)) {
                    PagesSerdeFactory adaptiveFactory = new PagesSerdeFactory(blockEncodingSerde, compressionCodec, packedBlockEncodings, true);
                    PagesSerdeFactory factory = new PagesSerdeFactory(blockEncodingSerde, compressionCodec, packedBlockEncodings, false);
                    Slice adaptivePage = adaptiveFactory.createSerializer(encryptionKey).serialize(page);
                    Slice serialized = factory.createSerializer(encryptionKey).serialize(page);
                    assertThat(adaptivePage.length()).isEqualTo(serialized.length());
                    assertPageEquals(types, factory.createDeserializer(encryptionKey).deserialize(adaptivePage), page);
                    assertPageEquals(types, adaptiveFactory.createDeserializer(encryptionKey).deserialize(serialized), page);
                }
            }
        }
    }

    private static Page randomBytesPage(Random random, int positionCount, int valueLength)
    {
        BlockBuilder blockBuilder = VARBINARY.createBlockBuilder(null, positionCount, valueLength);
        byte[] value = new byte[valueLength];
        for (int position = 0; position < positionCount; position++) {
            random.nextBytes(value);
            VARBINARY.writeSlice(blockBuilder, Slices.wrappedBuffer(value));
        }
        return new Page(blockBuilder.build());
    }

    private static class CountingCompressor
            implements Compressor
    {
        private final Compressor delegate;
        private long inputBytes;

        public CountingCompressor(Compressor delegate)
        {
            this.delegate = delegate;
        }

        public long inputBytes()
        {
            return inputBytes;
        }

        @Override
        public int maxCompressedLength(int uncompressedSize)
        {
            return delegate.maxCompressedLength(uncompressedSize);
        }

        @Override
        public int compress(byte[] input, int inputOffset, int inputLength, byte[] output, int outputOffset, int maxOutputLength)
        {
            inputBytes += inputLength;
            return delegate.compress(input, inputOffset, inputLength, output, outputOffset, maxOutputLength);
        }

        @Override
        public int compress(MemorySegment input, MemorySegment output)
        {
            inputBytes += input.byteSize();
            return delegate.compress(input, output);
        }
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
                // buffers hold at most a compression block each, which is also one encryption chunk
                long maxBufferGrowth = 3L * blockSizeInBytes;
                long serializerBlockBuffersBound = serializer.getRetainedSizeInBytes() + maxBufferGrowth;
                long deserializerBlockBuffersBound = deserializer.getRetainedSizeInBytes() + maxBufferGrowth;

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
                if (encryptionKey.isPresent()) {
                    // the huge page spans several encryption chunks with every codec
                    assertThat(encryptedChunks(serializedHugePage)).hasSizeGreaterThan(1);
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
    public void testInvalidEncryptedChunkSize()
    {
        Optional<SecretKey> encryptionKey = Optional.of(createRandomAesEncryptionKey());
        PagesSerdeFactory serdeFactory = new PagesSerdeFactory(blockEncodingSerde, NONE);
        // a value of one block plus the page overhead spans two chunks, so the page has room for a first chunk larger than a block
        Page page = createIncompressiblePage(SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES);
        Slice serialized = serdeFactory.createSerializer(encryptionKey).serialize(page);
        int largerThanBlock = SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES + Integer.BYTES + SERIALIZED_PAGE_CIPHER_TAG_SIZE + 1;
        for (int encryptedSize : ImmutableList.of(1 << 30, -1, SERIALIZED_PAGE_CIPHER_TAG_SIZE - 1, largerThanBlock)) {
            Slice tampered = serialized.copy();
            tampered.setInt(SERIALIZED_PAGE_HEADER_SIZE, encryptedSize);

            PageDeserializer deserializer = serdeFactory.createDeserializer(encryptionKey);
            assertThatThrownBy(() -> deserializer.deserialize(tampered))
                    .isInstanceOf(TrinoException.class)
                    .hasMessageContaining("Invalid encrypted chunk size " + encryptedSize)
                    .hasFieldOrPropertyWithValue("errorCode", CORRUPT_PAGE.toErrorCode());
        }
    }

    @Test
    public void testTamperedEncryptedPage()
    {
        Optional<SecretKey> encryptionKey = Optional.of(createRandomAesEncryptionKey());
        // incompressible, so the page spans four chunks with every codec
        Page page = createIncompressiblePage(3 * SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES);
        String tagMismatch = "Cannot decrypt previously encrypted data";
        String nonceGap = "does not continue the nonce sequence";
        String headerMismatch = "does not match its header";
        String cutChunk = "Encrypted page ends";
        for (CompressionCodec compressionCodec : CompressionCodec.values()) {
            PagesSerdeFactory serdeFactory = new PagesSerdeFactory(blockEncodingSerde, compressionCodec);
            PageSerializer serializer = serdeFactory.createSerializer(encryptionKey);
            Slice serialized = serializer.serialize(page);
            List<Slice> chunks = encryptedChunks(serialized);
            // each block is its own chunk, so the three blocks of data and the page overhead take four chunks
            assertThat(chunks).hasSize(4);
            assertPageEquals(ImmutableList.of(VARCHAR), serdeFactory.createDeserializer(encryptionKey).deserialize(serialized), page);
            Slice header = serialized.slice(0, SERIALIZED_PAGE_HEADER_SIZE);
            Slice first = chunks.get(0);
            Slice second = chunks.get(1);
            List<Slice> rest = chunks.subList(2, chunks.size());
            Slice nextPageChunk = encryptedChunks(serializer.serialize(page)).get(1);
            Slice otherSerializerChunk = encryptedChunks(serdeFactory.createSerializer(encryptionKey).serialize(page)).get(1);

            ImmutableList.Builder<TamperedPage> tamperedPages = ImmutableList.builder();
            // a flipped bit in the nonce of the first chunk, and in the nonce prefix, ciphertext or tag of the second
            int firstNonceOffset = SERIALIZED_PAGE_HEADER_SIZE + Integer.BYTES;
            int secondOffset = SERIALIZED_PAGE_HEADER_SIZE + first.length();
            int secondNoncePrefixOffset = secondOffset + Integer.BYTES;
            int secondCiphertextOffset = secondOffset + Integer.BYTES + SERIALIZED_PAGE_CIPHER_NONCE_SIZE + 100;
            int secondTagOffset = secondOffset + second.length() - 1;
            tamperedPages.add(new TamperedPage("flipped first chunk nonce", withFlippedBit(serialized, firstNonceOffset), tagMismatch));
            tamperedPages.add(new TamperedPage("flipped second chunk nonce prefix", withFlippedBit(serialized, secondNoncePrefixOffset), nonceGap));
            tamperedPages.add(new TamperedPage("flipped second chunk ciphertext", withFlippedBit(serialized, secondCiphertextOffset), tagMismatch));
            tamperedPages.add(new TamperedPage("flipped second chunk tag", withFlippedBit(serialized, secondTagOffset), tagMismatch));
            // a raised row count, and an uncompressed size lowered by less than a compression block
            Slice raisedRowCount = withHeaderValue(serialized, SERIALIZED_PAGE_POSITION_COUNT_OFFSET, page.getPositionCount() + 1);
            Slice loweredUncompressedSize = withHeaderValue(serialized, SERIALIZED_PAGE_UNCOMPRESSED_SIZE_OFFSET, getSerializedPageUncompressedSizeInBytes(serialized) - 1);
            tamperedPages.add(new TamperedPage("raised row count", raisedRowCount, tagMismatch));
            tamperedPages.add(new TamperedPage("lowered uncompressed size", loweredUncompressedSize, tagMismatch));
            // an uncompressed size below one compression block, which only the last chunk authenticates
            for (int uncompressedSize : ImmutableList.of(1, -1)) {
                Slice tampered = withHeaderValue(serialized, SERIALIZED_PAGE_UNCOMPRESSED_SIZE_OFFSET, uncompressedSize);
                tamperedPages.add(new TamperedPage("uncompressed size " + uncompressedSize, tampered, tagMismatch));
            }
            // swapped, duplicated, dropped and spliced chunks, with the header's size edited to match
            tamperedPages.add(new TamperedPage("swapped chunks", encryptedPage(header, concat(ImmutableList.of(second, first), rest)), tagMismatch));
            tamperedPages.add(new TamperedPage("duplicated chunk", encryptedPage(header, concat(ImmutableList.of(first, second, second), rest)), nonceGap));
            tamperedPages.add(new TamperedPage("dropped second chunk", encryptedPage(header, concat(ImmutableList.of(first), rest)), nonceGap));
            tamperedPages.add(new TamperedPage("dropped first chunk", encryptedPage(header, concat(ImmutableList.of(second), rest)), tagMismatch));
            tamperedPages.add(new TamperedPage("chunk of the next page", encryptedPage(header, concat(ImmutableList.of(first, nextPageChunk), rest)), nonceGap));
            tamperedPages.add(new TamperedPage("chunk of another serializer", encryptedPage(header, concat(ImmutableList.of(first, otherSerializerChunk), rest)), nonceGap));
            // cut after a chunk, with and without the header's size edited to match
            tamperedPages.add(new TamperedPage("cut after a chunk", encryptedPage(header, ImmutableList.of(first, second)), tagMismatch));
            tamperedPages.add(new TamperedPage("cut after a chunk, header unchanged", serialized.slice(0, secondOffset + second.length()), headerMismatch));
            // cut into a chunk, before its length, nonce and tag are complete
            for (int length : ImmutableList.of(1, Integer.BYTES + SERIALIZED_PAGE_CIPHER_NONCE_SIZE + SERIALIZED_PAGE_CIPHER_TAG_SIZE - 1)) {
                Slice cutPage = encryptedPage(header, ImmutableList.of(first, second, rest.getFirst().slice(0, length)));
                tamperedPages.add(new TamperedPage("cut " + length + " bytes into a chunk", cutPage, cutChunk));
            }
            // a byte after the last chunk
            tamperedPages.add(new TamperedPage("byte after the last chunk", encryptedPage(header, concat(chunks, ImmutableList.of(Slices.wrappedBuffer((byte) 0)))), tagMismatch));
            // cut inside the header, and a header without chunks
            tamperedPages.add(new TamperedPage("cut inside the header", serialized.slice(0, SERIALIZED_PAGE_HEADER_SIZE - Integer.BYTES), headerMismatch));
            tamperedPages.add(new TamperedPage("header without chunks", encryptedPage(header, ImmutableList.of()), "Cannot read"));

            for (TamperedPage tamperedPage : tamperedPages.build()) {
                PageDeserializer deserializer = serdeFactory.createDeserializer(encryptionKey);
                assertThatThrownBy(() -> deserializer.deserialize(tamperedPage.page()))
                        .as("%s with %s", tamperedPage.name(), compressionCodec)
                        .isInstanceOf(TrinoException.class)
                        .hasMessageContaining(tamperedPage.expectedMessage())
                        .hasFieldOrPropertyWithValue("errorCode", CORRUPT_PAGE.toErrorCode());
            }

            // a page read with a key other than the one that wrote it
            PageDeserializer otherKeyDeserializer = serdeFactory.createDeserializer(Optional.of(createRandomAesEncryptionKey()));
            assertThatThrownBy(() -> otherKeyDeserializer.deserialize(serialized))
                    .as("other key with %s", compressionCodec)
                    .isInstanceOf(TrinoException.class)
                    .hasMessageContaining(tagMismatch)
                    .hasFieldOrPropertyWithValue("errorCode", CORRUPT_PAGE.toErrorCode());
        }
    }

    private record TamperedPage(String name, Slice page, String expectedMessage) {}

    private static Slice withFlippedBit(Slice serializedPage, int offset)
    {
        Slice tampered = serializedPage.copy();
        tampered.setByte(offset, tampered.getByte(offset) ^ 1);
        return tampered;
    }

    private static Slice withHeaderValue(Slice serializedPage, int offset, int value)
    {
        Slice tampered = serializedPage.copy();
        tampered.setInt(offset, value);
        return tampered;
    }

    private static Slice encryptedPage(Slice header, Iterable<Slice> chunks)
    {
        DynamicSliceOutput output = new DynamicSliceOutput(SERIALIZED_PAGE_HEADER_SIZE);
        output.writeBytes(header);
        for (Slice chunk : chunks) {
            output.writeBytes(chunk);
        }
        Slice page = output.slice();
        page.setInt(SERIALIZED_PAGE_COMPRESSED_SIZE_OFFSET, page.length() - SERIALIZED_PAGE_HEADER_SIZE);
        return page;
    }

    @Test
    public void testEncryptionNoncesUnique()
    {
        Optional<SecretKey> encryptionKey = Optional.of(createRandomAesEncryptionKey());
        PagesSerdeFactory serdeFactory = new PagesSerdeFactory(blockEncodingSerde, NONE);
        Page smallPage = generatePage(ImmutableList.of(BIGINT), 1, new LineItemGenerator(1, 1, 1).iterator());
        // a value of one block plus the page overhead spans two chunks, so the counter also advances within a page
        Page twoChunkPage = createIncompressiblePage(SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES);
        List<Page> smallPages = nCopies(10, smallPage);
        List<Page> pagesWithTwoChunkPage = ImmutableList.<Page>builder()
                .addAll(smallPages.subList(0, 5))
                .add(twoChunkPage)
                .addAll(smallPages.subList(5, 10))
                .build();
        // serializers sharing a key, as spills and exchange tasks of a query do
        ImmutableList.Builder<Slice> nonces = ImmutableList.builder();
        ImmutableList.Builder<Integer> prefixes = ImmutableList.builder();
        ImmutableList.Builder<Long> firstCounters = ImmutableList.builder();
        int expectedNonceCount = 0;
        for (List<Page> pages : concat(ImmutableList.of(pagesWithTwoChunkPage), nCopies(9, smallPages))) {
            PageSerializer serializer = serdeFactory.createSerializer(encryptionKey);
            ImmutableList.Builder<Slice> serializerNonces = ImmutableList.builder();
            for (Page page : pages) {
                serializerNonces.addAll(encryptedChunkNonces(serializer.serialize(page)));
                expectedNonceCount += page == twoChunkPage ? 2 : 1;
            }
            // a serializer keeps its random prefix and advances its counter by one per chunk, within a page and across pages
            List<Slice> sequence = serializerNonces.build();
            Slice first = sequence.getFirst();
            for (int i = 0; i < sequence.size(); i++) {
                assertThat(sequence.get(i).getInt(0)).isEqualTo(first.getInt(0));
                assertThat(sequence.get(i).getLong(Integer.BYTES)).isEqualTo(first.getLong(Integer.BYTES) + i);
            }
            prefixes.add(first.getInt(0));
            firstCounters.add(first.getLong(Integer.BYTES));
            nonces.addAll(sequence);
        }
        assertThat(nonces.build())
                .hasSize(expectedNonceCount)
                .doesNotHaveDuplicates();
        // serializers sharing a key start their counters at different values
        assertThat(firstCounters.build()).doesNotHaveDuplicates();
        // and draw different random prefixes
        assertThat(ImmutableSet.copyOf(prefixes.build())).hasSizeGreaterThan(1);
    }

    @Test
    public void testEncryptedPageOfExactlyTwoChunks()
    {
        Optional<SecretKey> encryptionKey = Optional.of(createRandomAesEncryptionKey());
        PagesSerdeFactory serdeFactory = new PagesSerdeFactory(blockEncodingSerde, NONE);
        int pageOverhead = getSerializedPageUncompressedSizeInBytes(serdeFactory.createSerializer(Optional.empty()).serialize(createIncompressiblePage(0)));
        Page page = createIncompressiblePage(2 * SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES - pageOverhead);
        Slice serialized = serdeFactory.createSerializer(encryptionKey).serialize(page);
        assertThat(getSerializedPageUncompressedSizeInBytes(serialized)).isEqualTo(2 * SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES);
        assertThat(encryptedChunks(serialized)).hasSize(2);
        PageDeserializer deserializer = serdeFactory.createDeserializer(encryptionKey);
        assertPageEquals(ImmutableList.of(VARCHAR), deserializer.deserialize(serialized), page);

        // the same page at a non-zero offset into a larger array
        byte[] array = new byte[serialized.length() + 14];
        serialized.getBytes(0, array, 7, serialized.length());
        assertPageEquals(ImmutableList.of(VARCHAR), deserializer.deserialize(Slices.wrappedBuffer(array, 7, serialized.length())), page);
    }

    @Test
    public void testEncryptedPageNotReadThroughLastChunk()
    {
        Optional<SecretKey> encryptionKey = Optional.of(createRandomAesEncryptionKey());
        Page page = createTestPage(SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES / Long.BYTES);
        Slice serialized = new PagesSerdeFactory(new RolloverBlockSerde(), NONE).createSerializer(encryptionKey).serialize(page);
        assertThat(encryptedChunks(serialized)).hasSizeGreaterThan(1);

        PageDeserializer deserializer = new PagesSerdeFactory(new EarlyStoppingBlockSerde(), NONE).createDeserializer(encryptionKey);
        assertThatThrownBy(() -> deserializer.deserialize(serialized))
                .isInstanceOf(TrinoException.class)
                .hasMessageContaining("Encrypted page was not read through its last chunk")
                .hasFieldOrPropertyWithValue("errorCode", CORRUPT_PAGE.toErrorCode());
    }

    @Test
    public void testPageCipherInteroperatesWithJdkCipher()
            throws GeneralSecurityException
    {
        Cipher jdkCipher = Cipher.getInstance(SERIALIZED_PAGE_CIPHER_NAME);
        assertThat(jdkCipher.getProvider()).isNotInstanceOf(AmazonCorrettoCryptoProvider.class);
        Cipher pageCipher = createPageCipher();
        if ("Linux".equals(OS_NAME.value()) && "aarch64".equals(OS_ARCH.value()) && "SunJCE".equals(jdkCipher.getProvider().getName())) {
            assertThat(pageCipher.getProvider())
                    .as("page cipher provider (native library loading error: %s)", AmazonCorrettoCryptoProvider.INSTANCE.getLoadingError())
                    .isSameAs(AmazonCorrettoCryptoProvider.INSTANCE);
        }
        else {
            assertThat(pageCipher.getProvider()).isSameAs(jdkCipher.getProvider());
        }

        // ARM and x86 nodes of a cluster encrypt with different ciphers, so each must read the pages of the other
        SecretKey key = createRandomAesEncryptionKey();
        Random random = new Random(42);
        byte[] nonce = Slices.random(SERIALIZED_PAGE_CIPHER_NONCE_SIZE, random).getBytes();
        byte[] associatedData = Slices.random(SERIALIZED_PAGE_CIPHER_ASSOCIATED_DATA_SIZE, random).getBytes();
        byte[] plaintext = Slices.random(64 * 1024 + 7, random).getBytes();
        byte[] pageCiphertext = crypt(pageCipher, ENCRYPT_MODE, key, nonce, associatedData, plaintext);
        byte[] jdkCiphertext = crypt(jdkCipher, ENCRYPT_MODE, key, nonce, associatedData, plaintext);
        assertThat(pageCiphertext).isEqualTo(jdkCiphertext);
        assertThat(crypt(pageCipher, DECRYPT_MODE, key, nonce, associatedData, jdkCiphertext)).isEqualTo(plaintext);
        assertThat(crypt(jdkCipher, DECRYPT_MODE, key, nonce, associatedData, pageCiphertext)).isEqualTo(plaintext);
    }

    private static byte[] crypt(Cipher cipher, int mode, SecretKey key, byte[] nonce, byte[] associatedData, byte[] input)
            throws GeneralSecurityException
    {
        cipher.init(mode, key, new GCMParameterSpec(SERIALIZED_PAGE_CIPHER_TAG_SIZE * Byte.SIZE, nonce));
        cipher.updateAAD(associatedData);
        return cipher.doFinal(input);
    }

    private static Page createIncompressiblePage(int length)
    {
        return new Page(new VariableWidthBlock(1, Slices.random(length, new Random(42)), new int[] {0, length}, Optional.empty()));
    }

    private static List<Slice> encryptedChunkNonces(Slice serializedPage)
    {
        return encryptedChunks(serializedPage).stream()
                .map(chunk -> chunk.slice(Integer.BYTES, SERIALIZED_PAGE_CIPHER_NONCE_SIZE))
                .collect(toImmutableList());
    }

    private static List<Slice> encryptedChunks(Slice serializedPage)
    {
        ImmutableList.Builder<Slice> chunks = ImmutableList.builder();
        int position = SERIALIZED_PAGE_HEADER_SIZE;
        while (position < serializedPage.length()) {
            int chunkSize = Integer.BYTES + SERIALIZED_PAGE_CIPHER_NONCE_SIZE + serializedPage.getInt(position);
            chunks.add(serializedPage.slice(position, chunkSize));
            position += chunkSize;
        }
        assertThat(position).isEqualTo(serializedPage.length());
        return chunks.build();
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
                        .hasMessageContaining("Cannot read")
                        .hasFieldOrPropertyWithValue("errorCode", CORRUPT_PAGE.toErrorCode());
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
                    .hasMessageContaining("Invalid compressed block size")
                    .hasFieldOrPropertyWithValue("errorCode", CORRUPT_PAGE.toErrorCode());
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
    public void testSerializedPageInputReadAndUnsupportedReadBytes()
    {
        byte[] expectedBytes = new byte[256];
        for (int i = 0; i < expectedBytes.length; i++) {
            expectedBytes[i] = (byte) i;
        }
        Block originalBlock = new VariableWidthBlock(1, Slices.wrappedBuffer(expectedBytes), new int[] {0, expectedBytes.length}, Optional.empty());
        Page page = new Page(originalBlock);
        BlockEncodingSerde rawByteSerde = new BlockEncodingSerde()
        {
            @Override
            public Block readBlock(SliceInput input)
            {
                assertThatThrownBy(() -> input.readBytes(new ByteArrayOutputStream(), 1))
                        .isInstanceOf(UnsupportedOperationException.class);
                int length = input.readInt();
                assertThat(length).isEqualTo(expectedBytes.length);
                for (int i = 0; i < length; i++) {
                    assertThat(input.read()).isEqualTo(i);
                }
                assertThat(input.read()).isEqualTo(-1);
                return originalBlock;
            }

            @Override
            public void writeBlock(SliceOutput output, Block block)
            {
                Slice slice = ((VariableWidthBlock) block).getSlice(0);
                output.writeInt(slice.length());
                output.writeBytes(slice);
            }

            @Override
            public Type readType(SliceInput sliceInput)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public void writeType(SliceOutput sliceOutput, Type type)
            {
                throw new UnsupportedOperationException();
            }
        };

        for (Optional<SecretKey> encryptionKey : ImmutableList.of(Optional.<SecretKey>empty(), Optional.of(createRandomAesEncryptionKey()))) {
            for (CompressionCodec compressionCodec : CompressionCodec.values()) {
                PagesSerdeFactory serdeFactory = new PagesSerdeFactory(rawByteSerde, compressionCodec, 107);
                Slice serialized = serdeFactory.createSerializer(encryptionKey).serialize(page);
                serdeFactory.createDeserializer(encryptionKey).deserialize(serialized);
            }
        }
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
        testDeserializationWithRollover(false, blockSize, numberOfEntries);
        testDeserializationWithRollover(true, blockSize, numberOfEntries);
    }

    private void testDeserializationWithRollover(boolean encryptionEnabled, int blockSize, int numberOfEntries)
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

    // a block reader that stops early, reading a single int for each block
    private static class EarlyStoppingBlockSerde
            extends RolloverBlockSerde
    {
        @Override
        public Block readBlock(SliceInput input)
        {
            input.readInt();
            return createTestPage(0).getBlock(0);
        }
    }
}
