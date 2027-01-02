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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterators;
import io.airlift.slice.Slice;
import io.trino.parquet.DataPage;
import io.trino.parquet.DataPageV1;
import io.trino.parquet.DataPageV2;
import io.trino.parquet.DictionaryPage;
import io.trino.parquet.Page;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetWriteValidation.OffsetIndexValidation;
import io.trino.parquet.crypto.AesCipherUtils;
import io.trino.parquet.crypto.ColumnDecryptionContext;
import io.trino.parquet.crypto.FileDecryptionContext;
import io.trino.parquet.crypto.ModuleType;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import jakarta.annotation.Nullable;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.format.BlockCipher;
import org.apache.parquet.format.CompressionCodec;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.io.ParquetDecodingException;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.parquet.ParquetCompressionUtils.decompress;
import static io.trino.parquet.ParquetReaderUtils.isOnlyDictionaryEncodingPages;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

public final class PageReader
{
    private final ParquetDataSourceId dataSourceId;
    private final CompressionCodec codec;
    private final boolean hasOnlyDictionaryEncodedPages;
    private final boolean hasNoNulls;
    private Iterator<? extends Page> compressedPages;
    // Null when the pages do not come from a column chunk, or are validated while they are read
    @Nullable
    private ParquetColumnChunkIterator columnChunkIterator;
    @Nullable
    private OffsetIndexValidation offsetIndexValidation;
    private final ArrayDeque<BufferedPage> bufferedPages = new ArrayDeque<>();
    private final Optional<BlockCipher.Decryptor> blockDecryptor;

    private boolean dictionaryAlreadyRead;
    // A copy of the compressed dictionary page, set while no page has needed the dictionary
    @Nullable
    private DictionaryPage deferredDictionaryPage;
    private int dataPageReadCount;
    private long bufferedPageBytes;
    private long bufferedPageRetainedBytes;
    private long currentPageRetainedBytes;
    private boolean currentPageOwned;
    // Cleared once a page may refer to the column chunk input rather than to a copy. The input then stays until the reader
    // moves past the row group, as it always does for a column chunk read for offset index validation.
    private boolean inputReleasable = true;
    @Nullable
    private Page currentPage;
    @Nullable
    private byte[] dataPageAad;
    @Nullable
    private byte[] dictionaryPageAad;
    private final ColumnPath columnPath;
    @Nullable
    private final Supplier<OffsetIndex> columnChunkOffsetIndexLoader;
    private final long rowGroupRowCount;

    /**
     * @param columnChunkOffsetIndexLoader loads the offset index of the pages to read from the column chunk, which allows to skip pages. It has the same pages as
     *         {@code offsetIndex} when that is given. May return null if the index is not usable
     * @param rowGroupRowCount the number of rows in the row group of the column chunk
     */
    public static PageReader createPageReader(
            ParquetDataSourceId dataSourceId,
            ChunkedInputStream columnChunk,
            ColumnChunkMetadata metadata,
            ColumnDescriptor columnDescriptor,
            @Nullable OffsetIndex offsetIndex,
            @Nullable Supplier<OffsetIndex> columnChunkOffsetIndexLoader,
            long rowGroupRowCount,
            Optional<String> fileCreatedBy,
            Optional<FileDecryptionContext> decryptionContext,
            long maxPageSizeInBytes)
    {
        // Parquet schema may specify a column definition as OPTIONAL even though there are no nulls in the actual data.
        // Row-group column statistics can be used to identify such cases and switch to faster non-nullable read
        // paths in FlatColumnReader.
        Statistics<?> columnStatistics = metadata.getStatistics();
        boolean hasNoNulls = columnStatistics != null && columnStatistics.getNumNulls() == 0;
        boolean hasOnlyDictionaryEncodedPages = isOnlyDictionaryEncodingPages(metadata);
        ColumnPath columnPath = ColumnPath.get(columnDescriptor.getPath());
        Optional<ColumnDecryptionContext> columnDecryptionContext = decryptionContext.flatMap(context -> context.getColumnDecryptionContext(columnPath));
        ParquetColumnChunkIterator compressedPages = new ParquetColumnChunkIterator(
                dataSourceId,
                fileCreatedBy,
                columnDescriptor,
                metadata,
                columnChunk,
                offsetIndex,
                columnChunkOffsetIndexLoader,
                rowGroupRowCount,
                columnDecryptionContext,
                maxPageSizeInBytes);

        return new PageReader(
                dataSourceId,
                metadata.getCodec().getParquetCompressionCodec(),
                compressedPages,
                hasOnlyDictionaryEncodedPages,
                hasNoNulls,
                columnDecryptionContext,
                metadata.getRowGroupOrdinal(),
                metadata.getColumnOrdinal(),
                columnPath,
                columnChunkOffsetIndexLoader,
                rowGroupRowCount);
    }

    @VisibleForTesting
    public PageReader(
            ParquetDataSourceId dataSourceId,
            CompressionCodec codec,
            Iterator<? extends Page> compressedPages,
            boolean hasOnlyDictionaryEncodedPages,
            boolean hasNoNulls,
            Optional<ColumnDecryptionContext> decryptionContext,
            int rowGroupOrdinal,
            int columnOrdinal)
    {
        this(dataSourceId, codec, compressedPages, hasOnlyDictionaryEncodedPages, hasNoNulls, decryptionContext, rowGroupOrdinal, columnOrdinal, ColumnPath.get("column"), null, 0);
    }

    @VisibleForTesting
    PageReader(
            ParquetDataSourceId dataSourceId,
            CompressionCodec codec,
            Iterator<? extends Page> compressedPages,
            boolean hasOnlyDictionaryEncodedPages,
            boolean hasNoNulls,
            Optional<ColumnDecryptionContext> decryptionContext,
            int rowGroupOrdinal,
            int columnOrdinal,
            ColumnPath columnPath,
            @Nullable Supplier<OffsetIndex> columnChunkOffsetIndexLoader,
            long rowGroupRowCount)
    {
        this.dataSourceId = requireNonNull(dataSourceId, "dataSourceId is null");
        this.codec = codec;
        this.compressedPages = requireNonNull(compressedPages, "compressedPages is null");
        this.columnChunkIterator = compressedPages instanceof ParquetColumnChunkIterator iterator ? iterator : null;
        this.hasOnlyDictionaryEncodedPages = hasOnlyDictionaryEncodedPages;
        this.hasNoNulls = hasNoNulls;
        this.blockDecryptor = decryptionContext.map(ColumnDecryptionContext::dataDecryptor);
        this.columnPath = requireNonNull(columnPath, "columnPath is null");
        this.columnChunkOffsetIndexLoader = columnChunkOffsetIndexLoader == null ? null : Suppliers.memoize(columnChunkOffsetIndexLoader::get);
        this.rowGroupRowCount = rowGroupRowCount;
        if (blockDecryptor.isPresent()) {
            dataPageAad = AesCipherUtils.createModuleAAD(decryptionContext.get().fileAad(), ModuleType.DataPage, rowGroupOrdinal, columnOrdinal, 0);
            dictionaryPageAad = AesCipherUtils.createModuleAAD(decryptionContext.get().fileAad(), ModuleType.DictionaryPage, rowGroupOrdinal, columnOrdinal, -1);
        }
    }

    void validateOffsetIndex(OffsetIndexValidation validation, ChunkedInputStream input)
    {
        checkState(!dictionaryAlreadyRead);
        offsetIndexValidation = requireNonNull(validation, "validation is null");
        columnChunkIterator = null;
        compressedPages = Iterators.transform(compressedPages, page -> {
            validation.validatePage(page, input.getFilePosition());
            return page;
        });
    }

    void validateRepetitionLevels(int ordinal, int[] levels)
    {
        if (offsetIndexValidation != null) {
            offsetIndexValidation.validateRepetitionLevels(ordinal, levels);
        }
    }

    /**
     * Returns the number of rows that start in the next data page, if the column chunk has a usable offset index.
     * The row count is the difference between the first row indexes of this page and the page after it in the column chunk, which may be left out
     * of an offset index filtered by row ranges. This holds for pages starting on a row boundary as well as for pages continuing the last row of the previous page.
     * The offset index is loaded at most once, when a row count or the location of a page is first needed.
     * It is empty when there is no usable offset index, or the next page starts no row and so cannot be skipped by its row count.
     */
    public OptionalLong getNextPageRowCount()
    {
        if (!hasNext()) {
            return OptionalLong.empty();
        }
        OffsetIndex offsetIndex = getColumnChunkOffsetIndex();
        if (offsetIndex == null) {
            return OptionalLong.empty();
        }
        int pageIndex = getNextIndexedPageIndex(offsetIndex);
        long rowCount = getRowCount(offsetIndex, pageIndex);
        return rowCount > 0 ? OptionalLong.of(rowCount) : OptionalLong.empty();
    }

    /**
     * Returns the next data pages of a column which has exactly one value per row, as its offset index gives them, without reading them.
     * The pages run up to the given count or to the first page which starts no row, and none are returned when there is no usable offset index.
     * The value counts from the offset index are verified for the pages whose headers were already read.
     */
    public List<IndexedPage> getNextIndexedPagesOfFlatColumn(int maxPageCount)
    {
        checkArgument(maxPageCount > 0, "maxPageCount must be positive");
        if (!hasNext()) {
            return ImmutableList.of();
        }
        OffsetIndex offsetIndex = getColumnChunkOffsetIndex();
        if (offsetIndex == null) {
            return ImmutableList.of();
        }
        int pageIndex = getNextIndexedPageIndex(offsetIndex);
        if (columnChunkIterator == null) {
            // The pages are validated while they are read, so the index of the next page is known only from its header
            long rowCount = getRowCount(offsetIndex, pageIndex);
            if (rowCount <= 0) {
                return ImmutableList.of();
            }
            verifyValueCount(getNextPage(), rowCount);
            return ImmutableList.of(createIndexedPage(offsetIndex, pageIndex, rowCount));
        }
        ImmutableList.Builder<IndexedPage> pages = ImmutableList.builder();
        Iterator<BufferedPage> bufferedPageIterator = bufferedPages.iterator();
        int pageCount = offsetIndex.getPageCount();
        for (int index = pageIndex; index < pageCount && index - pageIndex < maxPageCount; index++) {
            long rowCount = getRowCount(offsetIndex, index);
            if (rowCount <= 0) {
                break;
            }
            if (bufferedPageIterator.hasNext()) {
                verifyValueCount((DataPage) bufferedPageIterator.next().page(), rowCount);
            }
            pages.add(createIndexedPage(offsetIndex, index, rowCount));
        }
        return pages.build();
    }

    // Returns the index of the next data page in the offset index, which must have a page for it
    private int getNextIndexedPageIndex(OffsetIndex offsetIndex)
    {
        int pageIndex = getNextDataPageIndex();
        int pageCount = offsetIndex.getPageCount();
        if (pageIndex >= pageCount) {
            throw new ParquetDecodingException("Offset index of column %s in %s has %s pages, but the next data page is %s".formatted(columnPath.toDotString(), dataSourceId, pageCount, pageIndex));
        }
        return pageIndex;
    }

    private static IndexedPage createIndexedPage(OffsetIndex offsetIndex, int pageIndex, long rowCount)
    {
        return new IndexedPage(offsetIndex.getFirstRowIndex(pageIndex), toIntExact(rowCount), offsetIndex.getCompressedPageSize(pageIndex));
    }

    private long getRowCount(OffsetIndex offsetIndex, int pageIndex)
    {
        // The offset index may hold only some pages of the column chunk, so the end of a page is not the start of the next one in the index
        return offsetIndex.getLastRowIndex(pageIndex, rowGroupRowCount) + 1 - offsetIndex.getFirstRowIndex(pageIndex);
    }

    /**
     * Verifies that a data page of a column which has exactly one value per row has as many values as the offset index gives it rows.
     */
    public void verifyValueCount(DataPage page, long rowCount)
    {
        if (page.getValueCount() != rowCount) {
            throw new ParquetDecodingException("Offset index of column %s in %s has %s rows in data page %s, but the page has %s values".formatted(columnPath.toDotString(), dataSourceId, rowCount, page.getPageIndex(), page.getValueCount()));
        }
    }

    @Nullable
    private OffsetIndex getColumnChunkOffsetIndex()
    {
        if (columnChunkIterator != null) {
            // The iterator checks the pages it reads against the offset index it was given
            return columnChunkIterator.getColumnChunkOffsetIndex();
        }
        return columnChunkOffsetIndexLoader == null ? null : columnChunkOffsetIndexLoader.get();
    }

    public boolean hasNoNulls()
    {
        return hasNoNulls;
    }

    public boolean hasOnlyDictionaryEncodedPages()
    {
        return hasOnlyDictionaryEncodedPages;
    }

    public DataPage readPage()
    {
        if (!hasNext()) {
            return null;
        }
        Page compressedPage = nextCompressedPage();
        try {
            checkState(compressedPage instanceof DataPage, "Found page %s instead of a DataPage", compressedPage);
            dataPageReadCount++;
            if (blockDecryptor.isPresent()) {
                AesCipherUtils.quickUpdatePageAAD(dataPageAad, ((DataPage) compressedPage).getPageIndex());
            }
            Slice slice = decryptSliceIfNeeded(compressedPage.getSlice(), dataPageAad);
            if (compressedPage instanceof DataPageV1 dataPageV1) {
                PageData pageData = getPageData(slice, dataPageV1.getUncompressedSize(), arePagesCompressed());
                DataPage page = new DataPageV1(
                        pageData.data(),
                        dataPageV1.getValueCount(),
                        dataPageV1.getUncompressedSize(),
                        dataPageV1.getFirstRowIndex(),
                        dataPageV1.getRepetitionLevelEncoding(),
                        dataPageV1.getDefinitionLevelEncoding(),
                        dataPageV1.getValueEncoding(),
                        dataPageV1.getPageIndex());
                replaceCurrentPage(page, pageData.retainedBytes(), pageData.owned());
                return page;
            }
            DataPageV2 dataPageV2 = (DataPageV2) compressedPage;
            if (!dataPageV2.isCompressed() && blockDecryptor.isEmpty()) {
                if (!currentPageOwned) {
                    // The page and its levels may refer to the input
                    inputReleasable = false;
                }
                return dataPageV2;
            }
            int uncompressedDataSize = dataPageV2.getUncompressedSize()
                    - dataPageV2.getDefinitionLevels().length()
                    - dataPageV2.getRepetitionLevels().length();
            PageData pageData = getPageData(slice, uncompressedDataSize, dataPageV2.isCompressed());
            Slice repetitionLevels = copySlice(dataPageV2.getRepetitionLevels());
            Slice definitionLevels = copySlice(dataPageV2.getDefinitionLevels());
            DataPage page = new DataPageV2(
                    dataPageV2.getRowCount(),
                    dataPageV2.getNullCount(),
                    dataPageV2.getValueCount(),
                    repetitionLevels,
                    definitionLevels,
                    dataPageV2.getDataEncoding(),
                    pageData.data(),
                    dataPageV2.getUncompressedSize(),
                    dataPageV2.getFirstRowIndex(),
                    dataPageV2.getStatistics(),
                    false,
                    dataPageV2.getPageIndex());
            replaceCurrentPage(
                    page,
                    repetitionLevels.length() + definitionLevels.length() + pageData.retainedBytes(),
                    true);
            return page;
        }
        catch (IOException e) {
            releaseCurrentPage();
            throw new UncheckedIOException("Could not decompress page", e);
        }
        catch (RuntimeException | Error e) {
            releaseCurrentPage();
            throw e;
        }
    }

    private void checkDictionaryCanBeRead()
    {
        checkState(!dictionaryAlreadyRead, "Dictionary was already read");
        checkState(dataPageReadCount == 0, "Dictionary has to be read first but %s was read already", dataPageReadCount);
    }

    void skipDictionaryPage()
    {
        checkDictionaryCanBeRead();
        dictionaryAlreadyRead = true;
        if (peekCompressedPage() instanceof DictionaryPage) {
            nextCompressedPage();
            releaseCurrentPage();
        }
    }

    public DictionaryPage readDictionaryPage()
    {
        checkDictionaryCanBeRead();
        dictionaryAlreadyRead = true;
        if (!(peekCompressedPage() instanceof DictionaryPage)) {
            return null;
        }
        try {
            DictionaryPage compressedDictionaryPage = (DictionaryPage) nextCompressedPage();
            Slice slice = decryptSliceIfNeeded(compressedDictionaryPage.getSlice(), dictionaryPageAad);
            PageData pageData = getPageData(slice, compressedDictionaryPage.getUncompressedSize(), arePagesCompressed());
            DictionaryPage dictionaryPage = new DictionaryPage(
                    pageData.data(),
                    compressedDictionaryPage.getDictionarySize(),
                    compressedDictionaryPage.getEncoding());
            replaceCurrentPage(dictionaryPage, pageData.retainedBytes(), pageData.owned());
            return dictionaryPage;
        }
        catch (IOException e) {
            releaseCurrentPage();
            throw new UncheckedIOException("Error reading dictionary page", e);
        }
        catch (RuntimeException | Error e) {
            releaseCurrentPage();
            throw e;
        }
    }

    /**
     * Moves past the dictionary page without decompressing it, if the pages to read may not need it. A writer that gives up on a dictionary
     * starts the column chunk with dictionary encoded pages and ends it with plain ones, so the dictionary is often not used
     * when the first pages are left out. The dictionary of an uncompressed or encrypted column chunk is always read right away.
     *
     * @return true if the dictionary page was kept compressed, and has to be read with {@link #readDeferredDictionaryPage()} when a page needs it
     */
    boolean deferDictionaryPage()
    {
        checkDictionaryCanBeRead();
        if (hasOnlyDictionaryEncodedPages ||
                !arePagesCompressed() ||
                blockDecryptor.isPresent() ||
                columnChunkIterator == null ||
                !columnChunkIterator.isFirstDataPageLeftOut() ||
                !(peekCompressedPage() instanceof DictionaryPage)) {
            return false;
        }
        dictionaryAlreadyRead = true;
        // The page refers to the input, which moves on to the data pages
        deferredDictionaryPage = (DictionaryPage) copyPage(nextCompressedPage()).page();
        releaseCurrentPage();
        return true;
    }

    /**
     * Returns the dictionary page passed by {@link #deferDictionaryPage()}, or null if there is none. The current data page stays valid.
     */
    @Nullable
    DictionaryPage readDeferredDictionaryPage()
    {
        if (deferredDictionaryPage == null) {
            return null;
        }
        DictionaryPage compressedPage = deferredDictionaryPage;
        deferredDictionaryPage = null;
        try {
            return new DictionaryPage(
                    decompress(dataSourceId, codec, compressedPage.getSlice(), compressedPage.getUncompressedSize()),
                    compressedPage.getDictionarySize(),
                    compressedPage.getEncoding());
        }
        catch (IOException e) {
            throw new UncheckedIOException("Error reading dictionary page", e);
        }
    }

    public boolean hasNext()
    {
        return !bufferedPages.isEmpty() || compressedPages.hasNext();
    }

    /**
     * Returns the next data page without consuming it. The page may refer to the column chunk input, which may be released
     * once the page is read, so the page must not be used after it is read or skipped.
     */
    public DataPage getNextPage()
    {
        verifyDictionaryPageRead();

        return (DataPage) peekCompressedPage();
    }

    public void skipNextPage()
    {
        verifyDictionaryPageRead();
        if (bufferedPages.isEmpty() && columnChunkIterator != null) {
            releaseCurrentPage();
            // The page is skipped without reading its bytes, if the offset index is usable
            if (columnChunkIterator.skipDataPage()) {
                return;
            }
        }
        nextCompressedPage();
        releaseCurrentPage();
    }

    /**
     * Returns the index of the next data page, without reading it from the column chunk if possible
     */
    private int getNextDataPageIndex()
    {
        if (columnChunkIterator != null) {
            verifyDictionaryPageRead();
            // The buffered pages were read from the column chunk, and they are all data pages once the dictionary was read
            return columnChunkIterator.getNextDataPageIndex() - bufferedPages.size();
        }
        return getNextPage().getPageIndex();
    }

    /**
     * Returns the next data pages without consuming them. A page may refer to the column chunk input, which may be released
     * once the pages are read, so a page must not be used after it is read or skipped.
     */
    public List<DataPage> getNextDataPages(int valueCount, int maxPageCount, long maxBufferedBytes)
    {
        verifyDictionaryPageRead();
        checkArgument(valueCount >= 0, "valueCount is negative");
        checkArgument(maxPageCount > 0, "maxPageCount must be positive");
        checkArgument(maxBufferedBytes > 0, "maxBufferedBytes must be positive");

        int bufferedValueCount = 0;
        int pageCount = 0;
        for (BufferedPage bufferedPage : bufferedPages) {
            Page page = bufferedPage.page();
            checkState(page instanceof DataPage, "Found page %s instead of a DataPage", page);
            DataPage dataPage = (DataPage) page;
            pageCount++;
            bufferedValueCount += dataPage.getValueCount();
            if (bufferedValueCount >= valueCount || pageCount >= maxPageCount) {
                return getBufferedDataPages(valueCount, maxPageCount);
            }
        }

        while (bufferedValueCount < valueCount && pageCount < maxPageCount && bufferedPageBytes < maxBufferedBytes && canAdvanceInput() && compressedPages.hasNext()) {
            ownLastBufferedPage();
            Page page = compressedPages.next();
            checkState(page instanceof DataPage, "Found page %s instead of a DataPage", page);
            addBufferedPage(page);
            DataPage dataPage = (DataPage) page;
            bufferedValueCount += dataPage.getValueCount();
            pageCount++;
        }
        return getBufferedDataPages(valueCount, maxPageCount);
    }

    public long getRetainedPageBytes()
    {
        long deferredDictionaryBytes = deferredDictionaryPage == null ? 0 : deferredDictionaryPage.getSlice().length();
        return bufferedPageRetainedBytes + currentPageRetainedBytes + deferredDictionaryBytes;
    }

    @VisibleForTesting
    public int getDataPageReadCount()
    {
        return dataPageReadCount;
    }

    private Page peekCompressedPage()
    {
        if (bufferedPages.isEmpty()) {
            addBufferedPage(compressedPages.next());
        }
        return bufferedPages.peekFirst().page();
    }

    private Page nextCompressedPage()
    {
        releaseCurrentPage();
        if (!bufferedPages.isEmpty()) {
            BufferedPage bufferedPage = bufferedPages.removeFirst();
            bufferedPageBytes -= getPageBytes(bufferedPage.page());
            bufferedPageRetainedBytes -= bufferedPage.retainedBytes();
            currentPage = bufferedPage.page();
            currentPageRetainedBytes = bufferedPage.retainedBytes();
            currentPageOwned = bufferedPage.owned();
            return currentPage;
        }
        currentPage = compressedPages.next();
        currentPageOwned = false;
        return currentPage;
    }

    public void releaseCurrentPage()
    {
        currentPage = null;
        currentPageRetainedBytes = 0;
        currentPageOwned = false;
    }

    /**
     * Releases the column chunk input once all of its pages were read, before the reader moves past the row group.
     * The caller has to charge the pages it read first, as they are retained after the input is released.
     */
    public void releaseInputIfExhausted()
    {
        if (inputReleasable && columnChunkIterator != null && !hasNext()) {
            inputReleasable = false;
            columnChunkIterator.releaseInput();
        }
    }

    public void close()
    {
        releaseCurrentPage();
        deferredDictionaryPage = null;
        bufferedPages.clear();
        bufferedPageBytes = 0;
        bufferedPageRetainedBytes = 0;
    }

    private void replaceCurrentPage(Page page, long retainedBytes, boolean owned)
    {
        currentPage = requireNonNull(page, "page is null");
        currentPageRetainedBytes = retainedBytes;
        currentPageOwned = owned;
        if (!owned) {
            // The page may refer to the input, and so may the decoders and the blocks read from it
            inputReleasable = false;
        }
    }

    private void addBufferedPage(Page page)
    {
        BufferedPage bufferedPage = new BufferedPage(page, 0, false);
        bufferedPages.addLast(bufferedPage);
        bufferedPageBytes += getPageBytes(page);
    }

    private void ownLastBufferedPage()
    {
        if (!bufferedPages.isEmpty()) {
            BufferedPage bufferedPage = bufferedPages.removeLast();
            if (!bufferedPage.owned()) {
                BufferedPage ownedPage = copyPage(bufferedPage.page());
                bufferedPageRetainedBytes += ownedPage.retainedBytes();
                bufferedPage = ownedPage;
            }
            bufferedPages.addLast(bufferedPage);
        }
    }

    private boolean canAdvanceInput()
    {
        return currentPage == null || currentPageOwned;
    }

    private List<DataPage> getBufferedDataPages(int valueCount, int maxPageCount)
    {
        ImmutableList.Builder<DataPage> pages = ImmutableList.builder();
        int bufferedValueCount = 0;
        int pageCount = 0;
        for (BufferedPage bufferedPage : bufferedPages) {
            Page page = bufferedPage.page();
            checkState(page instanceof DataPage, "Found page %s instead of a DataPage", page);
            DataPage dataPage = (DataPage) page;
            pages.add(dataPage);
            bufferedValueCount += dataPage.getValueCount();
            pageCount++;
            if (bufferedValueCount >= valueCount || pageCount >= maxPageCount) {
                break;
            }
        }
        return pages.build();
    }

    private static Slice copySlice(Slice slice)
    {
        return wrappedBuffer(slice.getBytes());
    }

    private PageData getPageData(Slice data, int uncompressedSize, boolean compressed)
            throws IOException
    {
        if (compressed) {
            Slice uncompressed = arePagesCompressed()
                    ? decompress(dataSourceId, codec, data, uncompressedSize)
                    : copySlice(data);
            return new PageData(uncompressed, uncompressed.length(), true);
        }
        if (blockDecryptor.isPresent()) {
            return new PageData(data, data.length(), true);
        }
        return new PageData(data, currentPageRetainedBytes, currentPageOwned);
    }

    private static BufferedPage copyPage(Page page)
    {
        if (page instanceof DataPageV1 dataPageV1) {
            Slice data = copySlice(dataPageV1.getSlice());
            return new BufferedPage(
                    new DataPageV1(
                            data,
                            dataPageV1.getValueCount(),
                            dataPageV1.getUncompressedSize(),
                            dataPageV1.getFirstRowIndex(),
                            dataPageV1.getRepetitionLevelEncoding(),
                            dataPageV1.getDefinitionLevelEncoding(),
                            dataPageV1.getValueEncoding(),
                            dataPageV1.getPageIndex()),
                    data.length(),
                    true);
        }
        if (page instanceof DataPageV2 dataPageV2) {
            int repetitionLevelsLength = dataPageV2.getRepetitionLevels().length();
            int definitionLevelsLength = dataPageV2.getDefinitionLevels().length();
            int dataLength = dataPageV2.getSlice().length();
            byte[] bytes = new byte[repetitionLevelsLength + definitionLevelsLength + dataLength];
            dataPageV2.getRepetitionLevels().getBytes(0, bytes, 0, repetitionLevelsLength);
            dataPageV2.getDefinitionLevels().getBytes(0, bytes, repetitionLevelsLength, definitionLevelsLength);
            dataPageV2.getSlice().getBytes(0, bytes, repetitionLevelsLength + definitionLevelsLength, dataLength);
            Slice data = wrappedBuffer(bytes);
            return new BufferedPage(
                    new DataPageV2(
                            dataPageV2.getRowCount(),
                            dataPageV2.getNullCount(),
                            dataPageV2.getValueCount(),
                            data.slice(0, repetitionLevelsLength),
                            data.slice(repetitionLevelsLength, definitionLevelsLength),
                            dataPageV2.getDataEncoding(),
                            data.slice(repetitionLevelsLength + definitionLevelsLength, dataLength),
                            dataPageV2.getUncompressedSize(),
                            dataPageV2.getFirstRowIndex(),
                            dataPageV2.getStatistics(),
                            dataPageV2.isCompressed(),
                            dataPageV2.getPageIndex()),
                    bytes.length,
                    true);
        }
        if (page instanceof DictionaryPage dictionaryPage) {
            Slice data = copySlice(dictionaryPage.getSlice());
            return new BufferedPage(
                    new DictionaryPage(
                            data,
                            dictionaryPage.getUncompressedSize(),
                            dictionaryPage.getDictionarySize(),
                            dictionaryPage.getEncoding()),
                    data.length(),
                    true);
        }
        throw new IllegalArgumentException("Unsupported page: " + page);
    }

    private static long getPageBytes(Page page)
    {
        if (page instanceof DataPageV2 dataPageV2) {
            return (long) dataPageV2.getRepetitionLevels().length()
                    + dataPageV2.getDefinitionLevels().length()
                    + dataPageV2.getSlice().length();
        }
        return page.getSlice().length();
    }

    /**
     * A data page of a column which has exactly one value per row, as its offset index gives it.
     */
    public record IndexedPage(long firstRowIndex, int valueCount, int compressedSize)
    {
        public IndexedPage
        {
            checkArgument(firstRowIndex >= 0, "firstRowIndex is negative");
            checkArgument(valueCount > 0, "valueCount must be positive");
            checkArgument(compressedSize > 0, "compressedSize must be positive");
        }
    }

    private record BufferedPage(Page page, long retainedBytes, boolean owned)
    {
        private BufferedPage
        {
            requireNonNull(page, "page is null");
            checkArgument(retainedBytes >= 0, "retainedBytes is negative");
            checkArgument(owned || retainedBytes == 0, "borrowed page has retained bytes");
        }
    }

    private record PageData(Slice data, long retainedBytes, boolean owned)
    {
        private PageData
        {
            requireNonNull(data, "data is null");
            checkArgument(retainedBytes >= 0, "retainedBytes is negative");
            checkArgument(owned || retainedBytes == 0, "borrowed data has retained bytes");
        }
    }

    private boolean arePagesCompressed()
    {
        return codec != CompressionCodec.UNCOMPRESSED;
    }

    private void verifyDictionaryPageRead()
    {
        checkArgument(dictionaryAlreadyRead, "Dictionary has to be read first");
    }

    private Slice decryptSliceIfNeeded(Slice slice, byte[] aad)
            throws IOException
    {
        if (blockDecryptor.isEmpty()) {
            return slice;
        }
        byte[] plainText = blockDecryptor.get().decrypt(slice.getBytes(), aad);
        return wrappedBuffer(plainText);
    }
}
