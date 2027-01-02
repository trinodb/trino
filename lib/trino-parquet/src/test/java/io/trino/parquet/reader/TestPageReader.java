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
package io.trino.parquet.reader;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.primitives.Bytes;
import io.airlift.compress.v3.snappy.SnappyCompressor;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.parquet.DataPage;
import io.trino.parquet.DataPageV1;
import io.trino.parquet.DataPageV2;
import io.trino.parquet.DictionaryPage;
import io.trino.parquet.Page;
import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetEncoding;
import io.trino.parquet.ParquetTypeUtils;
import io.trino.parquet.crypto.ColumnDecryptionContext;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.reader.PageReader.IndexedPage;
import jakarta.annotation.Nullable;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.EncodingStats;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.filter2.columnindex.RowRanges;
import org.apache.parquet.format.BlockCipher;
import org.apache.parquet.format.CompressionCodec;
import org.apache.parquet.format.DataPageHeader;
import org.apache.parquet.format.DataPageHeaderV2;
import org.apache.parquet.format.DictionaryPageHeader;
import org.apache.parquet.format.Encoding;
import org.apache.parquet.format.PageHeader;
import org.apache.parquet.format.PageType;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.internal.column.columnindex.OffsetIndexBuilder;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.trino.parquet.reader.FilteredOffsetIndex.filterOffsetIndex;
import static io.trino.parquet.reader.TestPageReader.DataPageType.V1;
import static io.trino.parquet.reader.TestPageReader.DataPageType.V2;
import static java.util.Objects.requireNonNull;
import static org.apache.parquet.column.Encoding.PLAIN;
import static org.apache.parquet.column.Encoding.RLE_DICTIONARY;
import static org.apache.parquet.format.CompressionCodec.SNAPPY;
import static org.apache.parquet.format.CompressionCodec.UNCOMPRESSED;
import static org.apache.parquet.format.PageType.DATA_PAGE_V2;
import static org.apache.parquet.format.PageType.DICTIONARY_PAGE;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestPageReader
{
    private static final byte[] DATA_PAGE = {1, 2, 3};

    @ParameterizedTest
    @MethodSource("pageParameters")
    public void singlePage(CompressionCodec compressionCodec, DataPageType dataPageType)
            throws Exception
    {
        int valueCount = 10;
        byte[] compressedDataPage = dataPageType.compress(compressionCodec, DATA_PAGE);

        PageHeader pageHeader = new PageHeader(dataPageType.pageType(), DATA_PAGE.length, compressedDataPage.length);
        dataPageType.setDataPageHeader(pageHeader, valueCount);

        ByteArrayOutputStream out = new ByteArrayOutputStream(20);
        Util.writePageHeader(pageHeader, out);
        int headerSize = out.size();
        out.write(compressedDataPage);
        byte[] bytes = out.toByteArray();

        // single slice
        assertSinglePage(compressionCodec, valueCount, pageHeader, compressedDataPage, ImmutableList.of(
                Slices.wrappedBuffer(bytes)));

        // pageHeader split across two slices
        assertSinglePage(compressionCodec, valueCount, pageHeader, compressedDataPage, ImmutableList.of(
                Slices.wrappedBuffer(Arrays.copyOf(bytes, 8)),
                Slices.wrappedBuffer(Arrays.copyOfRange(bytes, 8, bytes.length))));

        // pageHeader split across many slices
        int secondHeaderChunkOffset = 5;
        int thirdHeaderChunkOffset = 11;
        assertSinglePage(compressionCodec, valueCount, pageHeader, compressedDataPage, ImmutableList.of(
                Slices.wrappedBuffer(Arrays.copyOf(bytes, secondHeaderChunkOffset)),
                Slices.wrappedBuffer(Arrays.copyOfRange(bytes, secondHeaderChunkOffset, thirdHeaderChunkOffset)),
                Slices.wrappedBuffer(Arrays.copyOfRange(bytes, thirdHeaderChunkOffset, bytes.length))));

        // page data split across two slices
        assertSinglePage(compressionCodec, valueCount, pageHeader, compressedDataPage, ImmutableList.of(
                Slices.wrappedBuffer(Arrays.copyOf(bytes, headerSize + 1)),
                Slices.wrappedBuffer(Arrays.copyOfRange(bytes, headerSize + 1, bytes.length))));

        // page data split across many slices
        assertSinglePage(compressionCodec, valueCount, pageHeader, compressedDataPage, ImmutableList.of(
                Slices.wrappedBuffer(Arrays.copyOf(bytes, headerSize + 1)),
                Slices.wrappedBuffer(Arrays.copyOfRange(bytes, headerSize + 1, headerSize + 2)),
                Slices.wrappedBuffer(Arrays.copyOfRange(bytes, headerSize + 2, bytes.length))));

        // verify page size limit - should fail when page size exceeds limit
        long pageSize = pageHeader.getUncompressed_page_size();
        assertThatThrownBy(() -> {
            PageReader pageReader = createPageReader(valueCount, compressionCodec, false, ImmutableList.of(Slices.wrappedBuffer(bytes)), pageSize - 1);
            pageReader.readPage();
        })
                .isInstanceOf(RuntimeException.class)
                .hasRootCauseInstanceOf(ParquetCorruptionException.class)
                .hasMessageContaining("exceeds maximum allowed size");
    }

    @ParameterizedTest
    @MethodSource("pageParameters")
    public void manyPages(CompressionCodec compressionCodec, DataPageType dataPageType)
            throws Exception
    {
        int totalValueCount = 30;
        byte[] compressedDataPage = dataPageType.compress(compressionCodec, DATA_PAGE);

        PageHeader pageHeader = new PageHeader(dataPageType.pageType(), DATA_PAGE.length, compressedDataPage.length);
        dataPageType.setDataPageHeader(pageHeader, 10);

        ByteArrayOutputStream out = new ByteArrayOutputStream(100);
        Util.writePageHeader(pageHeader, out);
        int headerSize = out.size();
        out.write(compressedDataPage);
        // second page
        Util.writePageHeader(pageHeader, out);
        out.write(compressedDataPage);
        // third page
        Util.writePageHeader(pageHeader, out);
        out.write(compressedDataPage);
        byte[] bytes = out.toByteArray();

        // single slice
        assertPages(compressionCodec, totalValueCount, 3, pageHeader, compressedDataPage, ImmutableList.of(
                Slices.wrappedBuffer(bytes)));

        // each page in its own split
        int pageSize = headerSize + compressedDataPage.length;
        assertPages(compressionCodec, totalValueCount, 3, pageHeader, compressedDataPage, ImmutableList.of(
                Slices.wrappedBuffer(Arrays.copyOf(bytes, pageSize)),
                Slices.wrappedBuffer(Arrays.copyOfRange(bytes, pageSize, pageSize * 2)),
                Slices.wrappedBuffer(Arrays.copyOfRange(bytes, pageSize * 2, bytes.length))));

        // page start in the middle of the slice
        assertPages(compressionCodec, totalValueCount, 3, pageHeader, compressedDataPage, ImmutableList.of(
                Slices.wrappedBuffer(Arrays.copyOf(bytes, pageSize - 2)),
                Slices.wrappedBuffer(Arrays.copyOfRange(bytes, pageSize - 2, pageSize * 2)),
                Slices.wrappedBuffer(Arrays.copyOfRange(bytes, pageSize * 2, bytes.length))));

        // verify page size limit - should fail when page size exceeds limit
        long uncompressedPageSize = pageHeader.getUncompressed_page_size();
        assertThatThrownBy(() -> {
            PageReader pageReader = createPageReader(totalValueCount, compressionCodec, false, ImmutableList.of(Slices.wrappedBuffer(bytes)), uncompressedPageSize - 1);
            pageReader.readPage();
        })
                .isInstanceOf(RuntimeException.class)
                .hasRootCauseInstanceOf(ParquetCorruptionException.class)
                .hasMessageContaining("exceeds maximum allowed size");
    }

    @Test
    public void testBufferedLookaheadCopiesAllButLastPage()
            throws Exception
    {
        int valueCount = 10;
        PageHeader pageHeader = new PageHeader(DATA_PAGE_V2, DATA_PAGE.length, DATA_PAGE.length);
        V2.setDataPageHeader(pageHeader, valueCount);

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (int page = 0; page < 3; page++) {
            Util.writePageHeader(pageHeader, out);
            out.write(DATA_PAGE);
        }
        Slice input = Slices.wrappedBuffer(out.toByteArray());
        PageReader pageReader = createPageReader(valueCount * 3, UNCOMPRESSED, false, ImmutableList.of(input));
        assertThat(pageReader.readDictionaryPage()).isNull();

        List<DataPage> pages = pageReader.getNextDataPages(valueCount * 3, 8, Long.MAX_VALUE);
        assertThat(pages).hasSize(3);
        assertThat(pages.get(0).getSlice().byteArray()).isNotSameAs(input.byteArray());
        assertThat(pages.get(1).getSlice().byteArray()).isNotSameAs(input.byteArray());
        assertThat(pages.get(2).getSlice().byteArray()).isSameAs(input.byteArray());
        assertThat(pageReader.getRetainedPageBytes()).isEqualTo(DATA_PAGE.length * 2L);

        pageReader.skipNextPage();
        assertThat(pageReader.getRetainedPageBytes()).isEqualTo(DATA_PAGE.length);
        pageReader.skipNextPage();
        assertThat(pageReader.getRetainedPageBytes()).isZero();
        pageReader.skipNextPage();
        assertThat(pageReader.getRetainedPageBytes()).isZero();
    }

    @Test
    public void testEncryptedBufferedLookaheadOwnsDecryptedPages()
            throws Exception
    {
        int valueCount = 10;
        Slice input = Slices.wrappedBuffer(new byte[DATA_PAGE.length * 3]);
        List<DataPage> encryptedPages = Stream.of(0, 1, 2)
                .map(pageIndex -> new DataPageV1(
                        input.slice(pageIndex * DATA_PAGE.length, DATA_PAGE.length),
                        valueCount,
                        DATA_PAGE.length,
                        OptionalLong.empty(),
                        ParquetEncoding.RLE,
                        ParquetEncoding.RLE,
                        ParquetEncoding.PLAIN,
                        pageIndex))
                .collect(toImmutableList());
        BlockCipher.Decryptor decryptor = new CopyingDecryptor();
        PageReader pageReader = new PageReader(
                new ParquetDataSourceId("test"),
                UNCOMPRESSED,
                encryptedPages.iterator(),
                false,
                false,
                Optional.of(new ColumnDecryptionContext(decryptor, decryptor, new byte[0])),
                0,
                0);
        assertThat(pageReader.readDictionaryPage()).isNull();

        List<DataPage> bufferedPages = pageReader.getNextDataPages(valueCount * 3, 8, Long.MAX_VALUE);
        assertThat(bufferedPages).hasSize(3);
        assertThat(bufferedPages.get(0).getSlice().byteArray()).isNotSameAs(input.byteArray());
        assertThat(bufferedPages.get(1).getSlice().byteArray()).isNotSameAs(input.byteArray());
        assertThat(bufferedPages.get(2).getSlice().byteArray()).isSameAs(input.byteArray());

        for (int pageIndex = 0; pageIndex < 3; pageIndex++) {
            DataPage page = pageReader.readPage();
            assertThat(page.getSlice().byteArray()).isNotSameAs(input.byteArray());
            long expectedRetainedBytes = pageIndex == 0 ? DATA_PAGE.length * 2L : DATA_PAGE.length;
            assertThat(pageReader.getRetainedPageBytes()).isEqualTo(expectedRetainedBytes);
        }
        pageReader.releaseCurrentPage();
        assertThat(pageReader.getRetainedPageBytes()).isZero();
    }

    @Test
    public void testCompressedV2OwnsDecoderInput()
            throws Exception
    {
        int valueCount = 10;
        byte[] compressedDataPage = V2.compress(SNAPPY, DATA_PAGE);
        PageHeader pageHeader = new PageHeader(DATA_PAGE_V2, DATA_PAGE.length, compressedDataPage.length);
        V2.setDataPageHeader(pageHeader, valueCount);

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        Util.writePageHeader(pageHeader, out);
        out.write(compressedDataPage);
        Slice input = Slices.wrappedBuffer(out.toByteArray());
        PageReader pageReader = createPageReader(valueCount, SNAPPY, false, ImmutableList.of(input));
        assertThat(pageReader.readDictionaryPage()).isNull();

        DataPageV2 page = (DataPageV2) pageReader.readPage();
        assertThat(page.getRepetitionLevels().byteArray()).isNotSameAs(input.byteArray());
        assertThat(page.getDefinitionLevels().byteArray()).isNotSameAs(input.byteArray());
        assertThat(page.getSlice().byteArray()).isNotSameAs(input.byteArray());
        assertThat(pageReader.getRetainedPageBytes()).isEqualTo(DATA_PAGE.length);

        pageReader.releaseCurrentPage();
        assertThat(pageReader.getRetainedPageBytes()).isZero();
    }

    @Test
    public void testUncompressedV2BorrowsDecoderInput()
            throws Exception
    {
        int valueCount = 10;
        PageHeader pageHeader = new PageHeader(DATA_PAGE_V2, DATA_PAGE.length, DATA_PAGE.length);
        V2.setDataPageHeader(pageHeader, valueCount);
        pageHeader.getData_page_header_v2().setIs_compressed(false);

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        Util.writePageHeader(pageHeader, out);
        out.write(DATA_PAGE);
        Util.writePageHeader(pageHeader, out);
        out.write(DATA_PAGE);
        Slice input = Slices.wrappedBuffer(out.toByteArray());
        PageReader pageReader = createPageReader(valueCount * 2, SNAPPY, false, ImmutableList.of(input));
        assertThat(pageReader.readDictionaryPage()).isNull();

        DataPageV2 page = (DataPageV2) pageReader.readPage();
        assertThat(page.getRepetitionLevels().byteArray()).isSameAs(input.byteArray());
        assertThat(page.getDefinitionLevels().byteArray()).isSameAs(input.byteArray());
        assertThat(page.getSlice().byteArray()).isSameAs(input.byteArray());
        assertThat(pageReader.getRetainedPageBytes()).isZero();
        assertThat(pageReader.getNextDataPages(valueCount, 8, Long.MAX_VALUE)).isEmpty();

        pageReader.releaseCurrentPage();
        assertThat(pageReader.getNextDataPages(valueCount, 8, Long.MAX_VALUE)).hasSize(1);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("inputReleaseCases")
    public void testInputReleasedOnceExhausted(String description, CompressionCodec compressionCodec, boolean hasDictionary, byte[] columnChunk, Consumer<PageReader> read, boolean released)
    {
        TestingChunkReader chunk = new TestingChunkReader(Slices.wrappedBuffer(columnChunk));
        // Every column chunk has two data pages of ten values
        PageReader pageReader = createPageReader(20, compressionCodec, hasDictionary, new ChunkedInputStream(ImmutableList.of(chunk)), Long.MAX_VALUE);
        pageReader.readDictionaryPage();
        read.accept(pageReader);
        assertThat(pageReader.hasNext()).isFalse();

        pageReader.releaseInputIfExhausted();
        assertThat(chunk.isFreed()).isEqualTo(released);
    }

    @Test
    public void testInputKeptForBufferedPage()
            throws IOException
    {
        PageHeader uncompressedPageHeader = dataPageHeader(V2, DATA_PAGE.length);
        uncompressedPageHeader.getData_page_header_v2().setIs_compressed(false);
        TestingChunkReader chunk = new TestingChunkReader(Slices.wrappedBuffer(Bytes.concat(page(uncompressedPageHeader, DATA_PAGE), snappyPage(V2))));
        PageReader pageReader = createPageReader(20, SNAPPY, false, new ChunkedInputStream(ImmutableList.of(chunk)), Long.MAX_VALUE);
        pageReader.readDictionaryPage();
        // Reading ahead buffers the last page as a view of the input, after the column chunk is exhausted
        assertThat(pageReader.getNextDataPages(20, 8, Long.MAX_VALUE)).hasSize(2);

        pageReader.readPage();
        pageReader.releaseInputIfExhausted();
        assertThat(chunk.isFreed()).isFalse();

        pageReader.readPage();
        pageReader.releaseInputIfExhausted();
        assertThat(chunk.isFreed()).isTrue();
    }

    public static Stream<Arguments> inputReleaseCases()
            throws IOException
    {
        byte[] compressedPage = snappyPage(V1);
        byte[] compressedV2Page = snappyPage(V2);
        byte[] uncompressedPage = page(dataPageHeader(V1, DATA_PAGE.length), DATA_PAGE);
        PageHeader uncompressedV2PageHeader = dataPageHeader(V2, DATA_PAGE.length);
        uncompressedV2PageHeader.getData_page_header_v2().setIs_compressed(false);
        // A V2 page marked compressed is copied when the codec is UNCOMPRESSED
        byte[] copiedV2Page = page(dataPageHeader(V2, DATA_PAGE.length), DATA_PAGE);
        PageHeader dictionaryPageHeader = new PageHeader(DICTIONARY_PAGE, 1, 1);
        dictionaryPageHeader.setDictionary_page_header(new DictionaryPageHeader(1, Encoding.PLAIN));

        Consumer<PageReader> readPages = pageReader -> {
            pageReader.readPage();
            pageReader.readPage();
        };
        Consumer<PageReader> skipFirstPage = pageReader -> {
            pageReader.skipNextPage();
            pageReader.readPage();
        };
        return Stream.of(
                Arguments.of("decompressed pages", SNAPPY, false, Bytes.concat(compressedPage, compressedPage), readPages, true),
                Arguments.of("page refers to input", UNCOMPRESSED, false, Bytes.concat(uncompressedPage, uncompressedPage), readPages, false),
                Arguments.of("V2 page refers to input", SNAPPY, false, Bytes.concat(compressedV2Page, page(uncompressedV2PageHeader, DATA_PAGE)), readPages, false),
                Arguments.of("dictionary refers to input", UNCOMPRESSED, true, Bytes.concat(page(dictionaryPageHeader, new byte[] {4}), copiedV2Page, copiedV2Page), readPages, false),
                Arguments.of("page skipped", SNAPPY, false, Bytes.concat(compressedPage, compressedPage), skipFirstPage, true));
    }

    @ParameterizedTest
    @MethodSource("pageParameters")
    public void dictionaryPage(CompressionCodec compressionCodec, DataPageType dataPageType)
            throws Exception
    {
        byte[] dictionaryPage = {4};
        byte[] compressedDictionaryPage = TestPageReader.compress(compressionCodec, dictionaryPage, 0, dictionaryPage.length);
        PageHeader dictionaryPageHeader = new PageHeader(DICTIONARY_PAGE, dictionaryPage.length, compressedDictionaryPage.length);
        dictionaryPageHeader.setDictionary_page_header(new DictionaryPageHeader(3, Encoding.PLAIN));
        int totalValueCount = 30;
        byte[] compressedDataPage = dataPageType.compress(compressionCodec, DATA_PAGE);

        PageHeader pageHeader = new PageHeader(dataPageType.pageType(), DATA_PAGE.length, compressedDataPage.length);
        dataPageType.setDataPageHeader(pageHeader, 10);

        ByteArrayOutputStream out = new ByteArrayOutputStream(100);
        Util.writePageHeader(dictionaryPageHeader, out);
        int dictionaryHeaderSize = out.size();
        out.write(compressedDictionaryPage);
        int dictionaryPageSize = out.size();

        Util.writePageHeader(pageHeader, out);
        out.write(compressedDataPage);
        // second page
        Util.writePageHeader(pageHeader, out);
        out.write(compressedDataPage);
        // third page
        Util.writePageHeader(pageHeader, out);
        out.write(compressedDataPage);
        byte[] bytes = out.toByteArray();

        PageReader pageReader = createPageReader(totalValueCount, compressionCodec, true, ImmutableList.of(Slices.wrappedBuffer(bytes)));
        DictionaryPage uncompressedDictionaryPage = pageReader.readDictionaryPage();
        assertThat(uncompressedDictionaryPage.getDictionarySize()).isEqualTo(dictionaryPageHeader.getDictionary_page_header().getNum_values());
        assertEncodingEquals(uncompressedDictionaryPage.getEncoding(), dictionaryPageHeader.getDictionary_page_header().getEncoding());
        assertThat(uncompressedDictionaryPage.getSlice()).isEqualTo(Slices.wrappedBuffer(dictionaryPage));

        // single slice
        assertPages(compressionCodec, totalValueCount, 3, pageHeader, compressedDataPage, true, ImmutableList.of(Slices.wrappedBuffer(bytes)));

        // only dictionary
        pageReader = createPageReader(0, compressionCodec, true, ImmutableList.of(Slices.wrappedBuffer(Arrays.copyOf(bytes, dictionaryPageSize))));
        assertThatThrownBy(pageReader::readDictionaryPage)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith("No more data left to read");

        // multiple slices dictionary
        assertPages(compressionCodec, totalValueCount, 3, pageHeader, compressedDataPage, true, ImmutableList.of(
                Slices.wrappedBuffer(Arrays.copyOfRange(bytes, 0, dictionaryHeaderSize - 1)),
                Slices.wrappedBuffer(Arrays.copyOfRange(bytes, dictionaryHeaderSize - 1, dictionaryPageSize - 1)),
                Slices.wrappedBuffer(Arrays.copyOfRange(bytes, dictionaryPageSize - 1, dictionaryPageSize + 1)),
                Slices.wrappedBuffer(Arrays.copyOfRange(bytes, dictionaryPageSize + 1, bytes.length))));

        // verify page size limit - should fail when page size exceeds limit
        long uncompressedPageSize = pageHeader.getUncompressed_page_size();
        assertThatThrownBy(() -> {
            PageReader limitedReader = createPageReader(totalValueCount, compressionCodec, true, ImmutableList.of(Slices.wrappedBuffer(bytes)), uncompressedPageSize - 1);
            limitedReader.readDictionaryPage();
            limitedReader.readPage();
        })
                .isInstanceOf(RuntimeException.class)
                .hasRootCauseInstanceOf(ParquetCorruptionException.class)
                .hasMessageContaining("exceeds maximum allowed size");
    }

    @Test
    public void dictionaryPageNotFirst()
            throws Exception
    {
        byte[] dictionaryPage = {4};
        CompressionCodec compressionCodec = UNCOMPRESSED;
        byte[] compressedDictionaryPage = TestPageReader.compress(compressionCodec, dictionaryPage, 0, dictionaryPage.length);
        PageHeader dictionaryPageHeader = new PageHeader(DICTIONARY_PAGE, dictionaryPage.length, compressedDictionaryPage.length);
        dictionaryPageHeader.setDictionary_page_header(new DictionaryPageHeader(3, Encoding.PLAIN));
        DataPageType dataPageType = V2;
        byte[] compressedDataPage = DATA_PAGE;

        PageHeader pageHeader = new PageHeader(dataPageType.pageType(), DATA_PAGE.length, compressedDataPage.length);
        int valueCount = 10;
        dataPageType.setDataPageHeader(pageHeader, valueCount);

        ByteArrayOutputStream out = new ByteArrayOutputStream(100);
        Util.writePageHeader(pageHeader, out);
        out.write(compressedDataPage);

        Util.writePageHeader(dictionaryPageHeader, out);
        out.write(compressedDictionaryPage);
        // write another page so that we have something to read after the first
        Util.writePageHeader(pageHeader, out);
        out.write(compressedDataPage);
        byte[] bytes = out.toByteArray();

        int totalValueCount = valueCount * 2;

        // There is a dictionary, but it's there as the second page
        PageReader pageReader = createPageReader(totalValueCount, compressionCodec, true, ImmutableList.of(Slices.wrappedBuffer(bytes)));
        assertThat(pageReader.readDictionaryPage()).isNull();
        assertThat(pageReader.readPage()).isNotNull();
        assertThatThrownBy(pageReader::readPage)
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("has a dictionary page after the first position");
    }

    @Test
    public void unusedDictionaryPage()
            throws Exception
    {
        // A parquet file produced by Impala was found to have an empty dictionary
        // which is not used in the encoding of data pages in the column
        CompressionCodec compressionCodec = UNCOMPRESSED;
        byte[] compressedDictionaryPage = TestPageReader.compress(compressionCodec, new byte[0], 0, 0);
        PageHeader dictionaryPageHeader = new PageHeader(DICTIONARY_PAGE, 0, compressedDictionaryPage.length);
        dictionaryPageHeader.setDictionary_page_header(new DictionaryPageHeader(0, Encoding.PLAIN));
        ByteArrayOutputStream out = new ByteArrayOutputStream(100);
        Util.writePageHeader(dictionaryPageHeader, out);
        out.write(compressedDictionaryPage);

        DataPageType dataPageType = V2;
        byte[] compressedDataPage = DATA_PAGE;

        PageHeader pageHeader = new PageHeader(dataPageType.pageType(), DATA_PAGE.length, compressedDataPage.length);
        int valueCount = 10;
        dataPageType.setDataPageHeader(pageHeader, valueCount);

        Util.writePageHeader(pageHeader, out);
        out.write(compressedDataPage);
        byte[] bytes = out.toByteArray();

        // There is a dictionary, but it's there as the second page
        PageReader pageReader = createPageReader(valueCount, compressionCodec, true, ImmutableList.of(Slices.wrappedBuffer(bytes)));
        assertThat(pageReader.readDictionaryPage()).isNotNull();
        assertThat(pageReader.readPage()).isNotNull();
        assertThat(pageReader.readPage()).isNull();
    }

    @Test
    void testRetainedBytesOfDeferredDictionary()
            throws IOException
    {
        byte[] dictionary = new byte[100 * Integer.BYTES];
        Arrays.fill(dictionary, (byte) 4);
        byte[] compressedDictionary = compress(SNAPPY, dictionary, 0, dictionary.length);
        PageHeader dictionaryPageHeader = new PageHeader(DICTIONARY_PAGE, dictionary.length, compressedDictionary.length);
        dictionaryPageHeader.setDictionary_page_header(new DictionaryPageHeader(100, Encoding.PLAIN));

        // The index leaves out the first of two data pages, so the input has only the second one
        OffsetIndexBuilder offsetIndex = OffsetIndexBuilder.getBuilder();
        offsetIndex.add(4, 100, 0);
        offsetIndex.add(104, 100, 10);
        RowRanges rowRanges = RowRanges.builder().addSelectedRange(10, 19).build();
        Slice input = Slices.wrappedBuffer(Bytes.concat(page(dictionaryPageHeader, compressedDictionary), snappyPage(V1)));
        PageReader pageReader = createPageReader(
                20,
                SNAPPY,
                new EncodingStats.Builder().addDictEncoding(PLAIN).addDataEncoding(RLE_DICTIONARY).addDataEncoding(PLAIN).build(),
                new ChunkedInputStream(ImmutableList.of(new TestingChunkReader(input))),
                filterOffsetIndex(offsetIndex.build(), rowRanges, 20),
                Long.MAX_VALUE);

        assertThat(pageReader.deferDictionaryPage()).isTrue();
        assertThat(pageReader.getRetainedPageBytes()).isEqualTo(compressedDictionary.length);

        // The dictionary is decoded while the page using it is the current page
        pageReader.readPage();
        assertThat(pageReader.getRetainedPageBytes()).isEqualTo(compressedDictionary.length + DATA_PAGE.length);
        DictionaryPage dictionaryPage = pageReader.readDeferredDictionaryPage();
        assertThat(dictionaryPage.getSlice()).isEqualTo(Slices.wrappedBuffer(dictionary));
        assertThat(dictionaryPage.getDictionarySize()).isEqualTo(100);
        assertThat(pageReader.getRetainedPageBytes()).isEqualTo(DATA_PAGE.length);
    }

    private static void assertSinglePage(CompressionCodec compressionCodec, int valueCount, PageHeader pageHeader, byte[] compressedDataPage, List<Slice> slices)
            throws IOException
    {
        assertPages(compressionCodec, valueCount, 1, pageHeader, compressedDataPage, slices);
    }

    private static void assertPages(CompressionCodec compressionCodec, int valueCount, int pageCount, PageHeader pageHeader, byte[] compressedDataPage, List<Slice> slices)
            throws IOException
    {
        assertPages(compressionCodec, valueCount, pageCount, pageHeader, compressedDataPage, false, slices);
    }

    private static void assertPages(
            CompressionCodec compressionCodec,
            int valueCount,
            int pageCount,
            PageHeader pageHeader,
            byte[] compressedDataPage,
            boolean hasDictionary,
            List<Slice> slices)
            throws IOException
    {
        PageReader pageReader = createPageReader(valueCount, compressionCodec, hasDictionary, slices);
        DictionaryPage dictionaryPage = pageReader.readDictionaryPage();
        assertThat(dictionaryPage != null).isEqualTo(hasDictionary);

        for (int i = 0; i < pageCount; i++) {
            assertThat(pageReader.hasNext()).isTrue();
            DataPage decompressedPage = pageReader.readPage();
            assertThat(decompressedPage).isNotNull();
            assertDataPageEquals(pageHeader, DATA_PAGE, compressedDataPage, decompressedPage);
        }
        assertThat(pageReader.hasNext()).isFalse();
        assertThat(pageReader.readPage()).isNull();
    }

    public static Stream<Arguments> pageParameters()
    {
        return Stream.of(
                Arguments.of(UNCOMPRESSED, V1),
                Arguments.of(SNAPPY, V1),
                Arguments.of(UNCOMPRESSED, V2),
                Arguments.of(SNAPPY, V2));
    }

    public enum DataPageType
    {
        V1(PageType.DATA_PAGE) {
            @Override
            public void setDataPageHeader(PageHeader pageHeader, int valueCount)
            {
                pageHeader.setData_page_header(new DataPageHeader(valueCount, Encoding.PLAIN, Encoding.PLAIN, Encoding.PLAIN));
            }

            @Override
            public byte[] compress(CompressionCodec compressionCodec, byte[] dataPage)
            {
                return TestPageReader.compress(compressionCodec, dataPage, 0, dataPage.length);
            }
        },
        V2(DATA_PAGE_V2) {
            @Override
            public void setDataPageHeader(PageHeader pageHeader, int valueCount)
            {
                pageHeader.setData_page_header_v2(new DataPageHeaderV2(valueCount, 0, valueCount, Encoding.PLAIN, 1, 1));
            }

            @Override
            public byte[] compress(CompressionCodec compressionCodec, byte[] dataPage)
            {
                // compress only the date, copy definition and repetition levels uncompressed
                byte[] compressedData = TestPageReader.compress(compressionCodec, dataPage, 2, dataPage.length - 2);
                Slice slice = Slices.allocate(2 + compressedData.length);
                slice.setBytes(0, dataPage, 0, 2);
                slice.setBytes(2, compressedData);
                return slice.byteArray();
            }
        };

        private final PageType pageType;

        DataPageType(PageType pageType)
        {
            this.pageType = requireNonNull(pageType, "pageType is null");
        }

        public abstract void setDataPageHeader(PageHeader pageHeader, int valueCount);

        public PageType pageType()
        {
            return pageType;
        }

        public abstract byte[] compress(CompressionCodec compressionCodec, byte[] dataPage);
    }

    private static byte[] compress(CompressionCodec compressionCodec, byte[] bytes, int offset, int length)
    {
        if (compressionCodec == UNCOMPRESSED) {
            return Arrays.copyOfRange(bytes, offset, offset + length);
        }
        if (compressionCodec == SNAPPY) {
            SnappyCompressor compressor = SnappyCompressor.create();
            byte[] out = new byte[compressor.maxCompressedLength(length)];
            int compressedSize = compressor.compress(bytes, offset, length, out, 0, out.length);
            return Arrays.copyOf(out, compressedSize);
        }
        throw new IllegalArgumentException("unsupported compression code " + compressionCodec);
    }

    private static class CopyingDecryptor
            implements BlockCipher.Decryptor
    {
        @Override
        public byte[] decrypt(byte[] ciphertext, byte[] aad)
        {
            return ciphertext.clone();
        }

        @Override
        public ByteBuffer decrypt(ByteBuffer ciphertext, byte[] aad)
        {
            ByteBuffer input = ciphertext.duplicate();
            byte[] plaintext = new byte[input.remaining()];
            input.get(plaintext);
            return ByteBuffer.wrap(plaintext);
        }

        @Override
        public byte[] decrypt(InputStream ciphertext, byte[] aad)
                throws IOException
        {
            return ciphertext.readAllBytes();
        }
    }

    @Test
    void testNextPageRowCount()
    {
        OffsetIndexBuilder offsetIndex = OffsetIndexBuilder.getBuilder();
        offsetIndex.add(4, 100, 0);
        offsetIndex.add(104, 100, 10);
        offsetIndex.add(204, 100, 25);
        PageReader pageReader = createPageReader(3, 1, offsetIndex::build, 40);

        assertThat(pageReader.getNextPageRowCount()).hasValue(10);
        pageReader.skipNextPage();
        assertThat(pageReader.getNextPageRowCount()).hasValue(15);
        pageReader.skipNextPage();
        // the last page ends with the row group
        assertThat(pageReader.getNextPageRowCount()).hasValue(15);
        pageReader.skipNextPage();
        assertThat(pageReader.getNextPageRowCount()).isEmpty();
    }

    @Test
    void testNextPageRowCountWithoutOffsetIndex()
    {
        assertThat(createPageReader(1, 1, null, 10).getNextPageRowCount()).isEmpty();
        assertThat(createPageReader(1, 1, () -> null, 10).getNextPageRowCount()).isEmpty();
    }

    @Test
    void testNextPageRowCountOfPageStartingNoRow()
    {
        // the second page holds only the middle of a row, so it cannot be skipped by its row count
        OffsetIndexBuilder offsetIndex = OffsetIndexBuilder.getBuilder();
        offsetIndex.add(4, 100, 0);
        offsetIndex.add(104, 100, 10);
        offsetIndex.add(204, 100, 10);
        offsetIndex.add(304, 100, 25);
        PageReader pageReader = createPageReader(4, 1, offsetIndex::build, 40);

        assertThat(pageReader.getNextPageRowCount()).hasValue(10);
        pageReader.skipNextPage();
        assertThat(pageReader.getNextPageRowCount()).isEmpty();
        pageReader.skipNextPage();
        assertThat(pageReader.getNextPageRowCount()).hasValue(15);
    }

    @Test
    void testNextPageRowCountWithTooFewPagesInOffsetIndex()
    {
        OffsetIndexBuilder offsetIndex = OffsetIndexBuilder.getBuilder();
        offsetIndex.add(4, 100, 0);
        PageReader pageReader = createPageReader(2, 1, offsetIndex::build, 20);
        assertThat(pageReader.getNextPageRowCount()).hasValue(20);
        pageReader.skipNextPage();
        assertThatThrownBy(pageReader::getNextPageRowCount)
                .isInstanceOf(ParquetDecodingException.class)
                .hasMessageContaining("Offset index of column column in test")
                .hasMessageContaining("has 1 pages, but the next data page is 1");
    }

    @Test
    void testNextIndexedPagesOfFlatColumn()
    {
        OffsetIndexBuilder offsetIndex = OffsetIndexBuilder.getBuilder();
        offsetIndex.add(4, 100, 0);
        offsetIndex.add(104, 100, 10);
        // the pages do not come from a column chunk, so only the next page is given, as the index of a page is known only from its header
        assertThat(createPageReader(2, 10, offsetIndex::build, 20).getNextIndexedPagesOfFlatColumn(8)).containsExactly(new IndexedPage(0, 10, 100));

        // the pages have fewer values than the offset index claims
        PageReader pageReader = createPageReader(2, 8, offsetIndex::build, 20);
        assertThatThrownBy(() -> pageReader.getNextIndexedPagesOfFlatColumn(8))
                .isInstanceOf(ParquetDecodingException.class)
                .hasMessageContaining("has 10 rows in data page 0, but the page has 8 values");
    }

    private static PageReader createPageReader(int pageCount, int valuesPerPage, @Nullable Supplier<OffsetIndex> offsetIndexLoader, long rowGroupRowCount)
    {
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        for (int i = 0; i < pageCount; i++) {
            pages.add(new DataPageV1(EMPTY_SLICE, valuesPerPage, 0, OptionalLong.empty(), ParquetEncoding.RLE, ParquetEncoding.RLE, ParquetEncoding.PLAIN, i));
        }
        PageReader pageReader = new PageReader(new ParquetDataSourceId("test"), UNCOMPRESSED, pages.build().iterator(), false, false, Optional.empty(), -1, -1, ColumnPath.get("column"), offsetIndexLoader, rowGroupRowCount);
        // no dictionary page
        assertThat(pageReader.readDictionaryPage()).isNull();
        return pageReader;
    }

    private static PageReader createPageReader(int valueCount, CompressionCodec compressionCodec, boolean hasDictionary, List<Slice> slices)
    {
        return createPageReader(valueCount, compressionCodec, hasDictionary, slices, Long.MAX_VALUE);
    }

    private static PageReader createPageReader(int valueCount, CompressionCodec compressionCodec, boolean hasDictionary, List<Slice> slices, long maxPageSize)
    {
        ChunkedInputStream columnChunk = new ChunkedInputStream(slices.stream().map(TestingChunkReader::new).collect(toImmutableList()));
        return createPageReader(valueCount, compressionCodec, hasDictionary, columnChunk, maxPageSize);
    }

    private static PageReader createPageReader(int valueCount, CompressionCodec compressionCodec, boolean hasDictionary, ChunkedInputStream columnChunk, long maxPageSize)
    {
        EncodingStats.Builder encodingStats = new EncodingStats.Builder();
        if (hasDictionary) {
            encodingStats.addDictEncoding(PLAIN);
        }
        return createPageReader(valueCount, compressionCodec, encodingStats.build(), columnChunk, null, maxPageSize);
    }

    private static PageReader createPageReader(int valueCount, CompressionCodec compressionCodec, EncodingStats encodingStats, ChunkedInputStream columnChunk, @Nullable OffsetIndex offsetIndex, long maxPageSize)
    {
        PrimitiveType primitiveType = Types.optional(INT32).named("fake_type");
        ColumnChunkMetadata columnChunkMetaData = ColumnChunkMetadata.get(
                ColumnPath.get(""),
                primitiveType,
                CompressionCodecName.fromParquet(compressionCodec),
                encodingStats,
                ImmutableSet.of(),
                Statistics.createStats(primitiveType),
                0,
                0,
                valueCount,
                0,
                0);
        return PageReader.createPageReader(
                new ParquetDataSourceId("test"),
                columnChunk,
                columnChunkMetaData,
                new ColumnDescriptor(new String[] {}, new PrimitiveType(REQUIRED, INT32, ""), 0, 0),
                offsetIndex,
                null,
                0,
                Optional.empty(),
                Optional.empty(),
                maxPageSize);
    }

    private static PageHeader dataPageHeader(DataPageType dataPageType, int compressedPageSize)
    {
        PageHeader pageHeader = new PageHeader(dataPageType.pageType(), DATA_PAGE.length, compressedPageSize);
        dataPageType.setDataPageHeader(pageHeader, 10);
        return pageHeader;
    }

    private static byte[] snappyPage(DataPageType dataPageType)
            throws IOException
    {
        byte[] data = dataPageType.compress(SNAPPY, DATA_PAGE);
        return page(dataPageHeader(dataPageType, data.length), data);
    }

    private static byte[] page(PageHeader pageHeader, byte[] data)
            throws IOException
    {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        Util.writePageHeader(pageHeader, out);
        out.write(data);
        return out.toByteArray();
    }

    private static void assertDataPageEquals(PageHeader pageHeader, byte[] dataPage, byte[] compressedDataPage, DataPage decompressedPage)
    {
        assertThat(decompressedPage.getUncompressedSize()).isEqualTo(pageHeader.getUncompressed_page_size());
        assertThat(pageHeader.getCompressed_page_size()).isEqualTo(compressedDataPage.length);
        assertThat(decompressedPage.getFirstRowIndex()).isEmpty();
        if (PageType.DATA_PAGE.equals(pageHeader.getType())) {
            assertDataPageV1(dataPage, pageHeader, decompressedPage);
        }
        if (DATA_PAGE_V2.equals(pageHeader.getType())) {
            assertDataPageV2(dataPage, pageHeader, decompressedPage);
        }
    }

    private static void assertDataPageV1(byte[] dataPage, PageHeader pageHeader, DataPage decompressedPage)
    {
        DataPageHeader dataPageHeader = pageHeader.getData_page_header();
        assertThat(decompressedPage.getValueCount()).isEqualTo(dataPageHeader.getNum_values());
        assertThat(decompressedPage).isInstanceOf(DataPageV1.class);
        DataPageV1 decompressedV1Page = (DataPageV1) decompressedPage;
        assertThat(decompressedV1Page.getSlice()).isEqualTo(Slices.wrappedBuffer(dataPage));
        assertEncodingEquals(decompressedV1Page.getValueEncoding(), dataPageHeader.getEncoding());
        assertEncodingEquals(decompressedV1Page.getDefinitionLevelEncoding(), dataPageHeader.getDefinition_level_encoding());
        assertEncodingEquals(decompressedV1Page.getRepetitionLevelEncoding(), dataPageHeader.getRepetition_level_encoding());
    }

    private static void assertDataPageV2(byte[] dataPage, PageHeader pageHeader, DataPage decompressedPage)
    {
        DataPageHeaderV2 dataPageHeader = pageHeader.getData_page_header_v2();
        assertThat(decompressedPage.getValueCount()).isEqualTo(dataPageHeader.getNum_values());
        assertThat(decompressedPage).isInstanceOf(DataPageV2.class);
        DataPageV2 decompressedV2Page = (DataPageV2) decompressedPage;
        int dataOffset = dataPageHeader.getDefinition_levels_byte_length() + dataPageHeader.getRepetition_levels_byte_length();
        assertThat(decompressedV2Page.getSlice()).isEqualTo(Slices.wrappedBuffer(dataPage).slice(dataOffset, dataPage.length - dataOffset));
        assertEncodingEquals(decompressedV2Page.getDataEncoding(), dataPageHeader.getEncoding());

        assertThat(decompressedV2Page.getRepetitionLevels()).isEqualTo(Slices.wrappedBuffer(dataPage).slice(0, 1));
        assertThat(decompressedV2Page.getDefinitionLevels()).isEqualTo(Slices.wrappedBuffer(dataPage).slice(1, 1));
    }

    private static void assertEncodingEquals(ParquetEncoding parquetEncoding, Encoding encoding)
    {
        assertThat(parquetEncoding).isEqualTo(ParquetTypeUtils.getParquetEncoding(org.apache.parquet.column.Encoding.valueOf(encoding.name())));
    }
}
