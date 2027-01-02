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

import io.trino.parquet.DataPageV1;
import io.trino.parquet.DataPageV2;
import io.trino.parquet.DictionaryPage;
import io.trino.parquet.Page;
import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.crypto.AesCipherUtils;
import io.trino.parquet.crypto.ColumnDecryptionContext;
import io.trino.parquet.crypto.ModuleType;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import jakarta.annotation.Nullable;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.format.BlockCipher.Decryptor;
import org.apache.parquet.format.DataPageHeader;
import org.apache.parquet.format.DataPageHeaderV2;
import org.apache.parquet.format.DictionaryPageHeader;
import org.apache.parquet.format.PageHeader;
import org.apache.parquet.format.Util;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.io.ParquetDecodingException;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Iterator;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.trino.parquet.ParquetTypeUtils.getParquetEncoding;
import static java.util.Objects.requireNonNull;

public final class ParquetColumnChunkIterator
        implements Iterator<Page>
{
    private final ParquetDataSourceId dataSourceId;
    private final Optional<String> fileCreatedBy;
    private final ColumnDescriptor descriptor;
    private final ColumnChunkMetadata metadata;
    private final ChunkedInputStream input;
    private final OffsetIndex offsetIndex;
    // The offset index of the pages to read from the column chunk, which are all of them unless row ranges filter them, used to find the pages to skip. Null disables skipping
    @Nullable
    private Supplier<OffsetIndex> columnChunkOffsetIndexLoader;
    // Set once the offset index is loaded, the data pages read after that are checked against it
    @Nullable
    private OffsetIndex loadedColumnChunkOffsetIndex;
    private final long rowGroupRowCount;
    private final Optional<ColumnDecryptionContext> decryptionContext;
    private final long maxPageReadSizeInBytes;

    private long valueCount;
    private int dataPageCount;

    private byte[] dataPageHeaderAad;
    private boolean dictionaryWasRead;
    // Set once a page was skipped based on this offset index, the number of values in the remaining pages is no longer known then
    @Nullable
    private OffsetIndex skippedPagesOffsetIndex;
    // Position of the next page after pages were skipped, the input is moved there only when the page is read,
    // so that consecutive pages are skipped with a single move, and the chunks they cover are not read
    private long nextPageOffset = -1;

    public ParquetColumnChunkIterator(
            ParquetDataSourceId dataSourceId,
            Optional<String> fileCreatedBy,
            ColumnDescriptor descriptor,
            ColumnChunkMetadata metadata,
            ChunkedInputStream input,
            @Nullable OffsetIndex offsetIndex,
            @Nullable Supplier<OffsetIndex> columnChunkOffsetIndexLoader,
            long rowGroupRowCount,
            Optional<ColumnDecryptionContext> decryptionContext,
            long maxPageReadSizeInBytes)
    {
        this.dataSourceId = requireNonNull(dataSourceId, "dataSourceId is null");
        this.fileCreatedBy = requireNonNull(fileCreatedBy, "fileCreatedBy is null");
        this.descriptor = requireNonNull(descriptor, "descriptor is null");
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.input = requireNonNull(input, "input is null");
        this.offsetIndex = offsetIndex;
        this.columnChunkOffsetIndexLoader = columnChunkOffsetIndexLoader;
        this.rowGroupRowCount = rowGroupRowCount;
        this.decryptionContext = requireNonNull(decryptionContext, "decryptionContext is null");
        checkArgument(maxPageReadSizeInBytes > 0, "maxPageReadSizeInBytes must be positive");
        this.maxPageReadSizeInBytes = maxPageReadSizeInBytes;
    }

    @Override
    public boolean hasNext()
    {
        return hasMorePages(valueCount, dataPageCount);
    }

    @Override
    public Page next()
    {
        checkState(hasNext(), "No more data left to read in column (%s), metadata (%s), valueCount %s, dataPageCount %s", descriptor, metadata, valueCount, dataPageCount);

        try {
            if (nextPageOffset >= 0) {
                input.skipTo(nextPageOffset);
                nextPageOffset = -1;
            }
            long pageOffset = input.getFilePosition();
            byte[] pageHeaderAAD = null;
            if (decryptionContext.isPresent()) {
                if (!dictionaryWasRead && metadata.hasDictionaryPage()) {
                    pageHeaderAAD = getDictionaryPageHeaderAAD();
                }
                else {
                    pageHeaderAAD = getPageHeaderAAD();
                }
            }
            PageHeader pageHeader = readPageHeader(decryptionContext.map(ColumnDecryptionContext::metadataDecryptor).orElse(null), pageHeaderAAD);
            int uncompressedPageSize = pageHeader.getUncompressed_page_size();
            int compressedPageSize = pageHeader.getCompressed_page_size();

            if (uncompressedPageSize > maxPageReadSizeInBytes) {
                throw new ParquetCorruptionException(
                        dataSourceId,
                        "Parquet page size %d bytes exceeds maximum allowed size %d bytes for column %s",
                        uncompressedPageSize,
                        maxPageReadSizeInBytes,
                        descriptor);
            }

            Page result = null;
            switch (pageHeader.type) {
                case DICTIONARY_PAGE -> {
                    if (dataPageCount != 0) {
                        throw new ParquetCorruptionException(dataSourceId, "Column (%s) has a dictionary page after the first position in column chunk", descriptor);
                    }
                    result = readDictionaryPage(pageHeader, pageHeader.getUncompressed_page_size(), pageHeader.getCompressed_page_size());
                    dictionaryWasRead = true;
                }
                case DATA_PAGE -> {
                    checkPageOffset(pageOffset, OptionalInt.empty());
                    result = readDataPageV1(pageHeader, uncompressedPageSize, compressedPageSize, getFirstRowIndex(dataPageCount, offsetIndex), getDataPageOrdinal());
                    ++dataPageCount;
                }
                case DATA_PAGE_V2 -> {
                    checkPageOffset(pageOffset, OptionalInt.of(pageHeader.getData_page_header_v2().getNum_rows()));
                    result = readDataPageV2(pageHeader, uncompressedPageSize, compressedPageSize, getFirstRowIndex(dataPageCount, offsetIndex), getDataPageOrdinal());
                    ++dataPageCount;
                }
                default -> {
                    input.skip(compressedPageSize);
                }
            }
            return result;
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Returns whether the offset index leaves out the first data pages of the column chunk.
     */
    boolean isFirstDataPageLeftOut()
    {
        return offsetIndex != null && offsetIndex.getPageCount() > 0 && offsetIndex.getPageOrdinal(0) > 0;
    }

    public int getNextDataPageIndex()
    {
        return dataPageCount;
    }

    /**
     * Releases the input chunks after every page of the column chunk has been read.
     */
    void releaseInput()
    {
        checkState(!hasNext(), "Column (%s) has pages left to read", descriptor);
        input.close();
    }

    /**
     * Skips the next data page without reading it, using the location of the page after it from the offset index.
     * The chunks of the column chunk which are covered by the skipped pages are not read.
     *
     * @return false if the page was not skipped as there is no usable offset index
     */
    public boolean skipDataPage()
    {
        OffsetIndex columnChunkOffsetIndex = getColumnChunkOffsetIndex();
        if (columnChunkOffsetIndex == null) {
            return false;
        }
        checkState(decryptionContext.isEmpty(), "Pages of encrypted column (%s) cannot be skipped", descriptor);
        checkState(dictionaryWasRead || !metadata.hasDictionaryPage(), "Dictionary page of column (%s) has to be read before data pages", descriptor);
        checkState(hasNext(), "No more data left to skip in column (%s)", descriptor);
        int nextPageIndex = dataPageCount + 1;
        if (nextPageIndex < columnChunkOffsetIndex.getPageCount()) {
            nextPageOffset = columnChunkOffsetIndex.getOffset(nextPageIndex);
        }
        dataPageCount = nextPageIndex;
        skippedPagesOffsetIndex = columnChunkOffsetIndex;
        return true;
    }

    /**
     * Loads the offset index of the column chunk, which is used from then on to check the pages that are read.
     *
     * @return null if there is no usable offset index
     */
    @Nullable
    public OffsetIndex getColumnChunkOffsetIndex()
    {
        // Only the driver accesses this iterator. Loading an index can wait for memory, so do not hold a lock.
        if (columnChunkOffsetIndexLoader != null) {
            loadedColumnChunkOffsetIndex = columnChunkOffsetIndexLoader.get();
            columnChunkOffsetIndexLoader = null;
        }
        return loadedColumnChunkOffsetIndex;
    }

    // An offset index which does not describe the pages of the column chunk, such as one that leaves out a page, would skip to the wrong rows
    private void checkPageOffset(long pageOffset, OptionalInt pageRowCount)
    {
        OffsetIndex index = loadedColumnChunkOffsetIndex;
        if (index == null || dataPageCount >= index.getPageCount()) {
            return;
        }
        if (index.getOffset(dataPageCount) != pageOffset) {
            throw new ParquetDecodingException("Offset index of column %s in %s has data page %s at offset %s, but the page is at offset %s".formatted(descriptor, dataSourceId, dataPageCount, index.getOffset(dataPageCount), pageOffset));
        }
        if (pageRowCount.isPresent()) {
            // The offset index may hold only some pages of the column chunk, so the end of a page is not the start of the next one in the index
            long indexedRowCount = index.getLastRowIndex(dataPageCount, rowGroupRowCount) + 1 - index.getFirstRowIndex(dataPageCount);
            if (indexedRowCount != pageRowCount.orElseThrow()) {
                throw new ParquetDecodingException("Offset index of column %s in %s has %s rows in data page %s, but the page has %s rows".formatted(descriptor, dataSourceId, indexedRowCount, dataPageCount, pageRowCount.orElseThrow()));
            }
        }
    }

    private byte[] getPageHeaderAAD()
    {
        checkState(decryptionContext.isPresent());

        if (dataPageHeaderAad != null) {
            AesCipherUtils.quickUpdatePageAAD(dataPageHeaderAad, getDataPageOrdinal());
            return dataPageHeaderAad;
        }

        dataPageHeaderAad = AesCipherUtils.createModuleAAD(
                decryptionContext.get().fileAad(),
                ModuleType.DataPageHeader,
                metadata.getRowGroupOrdinal(),
                metadata.getColumnOrdinal(),
                getDataPageOrdinal());
        return dataPageHeaderAad;
    }

    // The offset index has only the pages to read, but a page is encrypted with its position among all data pages of the column chunk
    private int getDataPageOrdinal()
    {
        return offsetIndex == null ? dataPageCount : offsetIndex.getPageOrdinal(dataPageCount);
    }

    private byte[] getDictionaryPageHeaderAAD()
    {
        checkState(decryptionContext.isPresent());
        return AesCipherUtils.createModuleAAD(
                decryptionContext.get().fileAad(),
                ModuleType.DictionaryPageHeader,
                metadata.getRowGroupOrdinal(),
                metadata.getColumnOrdinal(),
                -1);
    }

    private PageHeader readPageHeader(Decryptor headerBlockDecryptor, byte[] pageHeaderAAD)
            throws IOException
    {
        return Util.readPageHeader(input, headerBlockDecryptor, pageHeaderAAD);
    }

    private boolean hasMorePages(long valuesCountReadSoFar, int dataPageCountReadSoFar)
    {
        if (skippedPagesOffsetIndex != null) {
            return dataPageCountReadSoFar < skippedPagesOffsetIndex.getPageCount();
        }
        if (offsetIndex == null) {
            return valuesCountReadSoFar < metadata.getValueCount();
        }
        return dataPageCountReadSoFar < offsetIndex.getPageCount();
    }

    private DictionaryPage readDictionaryPage(PageHeader pageHeader, int uncompressedPageSize, int compressedPageSize)
            throws IOException
    {
        DictionaryPageHeader dicHeader = pageHeader.getDictionary_page_header();
        return new DictionaryPage(
                input.getSlice(compressedPageSize),
                uncompressedPageSize,
                dicHeader.getNum_values(),
                getParquetEncoding(Encoding.valueOf(dicHeader.getEncoding().name())));
    }

    private DataPageV1 readDataPageV1(
            PageHeader pageHeader,
            int uncompressedPageSize,
            int compressedPageSize,
            OptionalLong firstRowIndex,
            int pageIndex)
            throws IOException
    {
        DataPageHeader dataHeaderV1 = pageHeader.getData_page_header();
        valueCount += dataHeaderV1.getNum_values();
        return new DataPageV1(
                input.getSlice(compressedPageSize),
                dataHeaderV1.getNum_values(),
                uncompressedPageSize,
                firstRowIndex,
                getParquetEncoding(Encoding.valueOf(dataHeaderV1.getRepetition_level_encoding().name())),
                getParquetEncoding(Encoding.valueOf(dataHeaderV1.getDefinition_level_encoding().name())),
                getParquetEncoding(Encoding.valueOf(dataHeaderV1.getEncoding().name())),
                pageIndex);
    }

    private DataPageV2 readDataPageV2(
            PageHeader pageHeader,
            int uncompressedPageSize,
            int compressedPageSize,
            OptionalLong firstRowIndex,
            int pageIndex)
            throws IOException
    {
        DataPageHeaderV2 dataHeaderV2 = pageHeader.getData_page_header_v2();
        int dataSize = compressedPageSize - dataHeaderV2.getRepetition_levels_byte_length() - dataHeaderV2.getDefinition_levels_byte_length();
        valueCount += dataHeaderV2.getNum_values();
        return new DataPageV2(
                dataHeaderV2.getNum_rows(),
                dataHeaderV2.getNum_nulls(),
                dataHeaderV2.getNum_values(),
                input.getSlice(dataHeaderV2.getRepetition_levels_byte_length()),
                input.getSlice(dataHeaderV2.getDefinition_levels_byte_length()),
                getParquetEncoding(Encoding.valueOf(dataHeaderV2.getEncoding().name())),
                input.getSlice(dataSize),
                uncompressedPageSize,
                firstRowIndex,
                MetadataReader.readStats(
                        fileCreatedBy,
                        Optional.ofNullable(dataHeaderV2.getStatistics()),
                        descriptor.getPrimitiveType()),
                dataHeaderV2.isIs_compressed(),
                pageIndex);
    }

    private static OptionalLong getFirstRowIndex(int pageIndex, OffsetIndex offsetIndex)
    {
        return offsetIndex == null ? OptionalLong.empty() : OptionalLong.of(offsetIndex.getFirstRowIndex(pageIndex));
    }
}
