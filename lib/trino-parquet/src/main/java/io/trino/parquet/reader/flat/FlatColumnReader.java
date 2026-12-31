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
package io.trino.parquet.reader.flat;

import com.google.common.annotations.VisibleForTesting;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.parquet.DataPage;
import io.trino.parquet.DataPageV1;
import io.trino.parquet.DataPageV2;
import io.trino.parquet.ParquetEncoding;
import io.trino.parquet.PrimitiveField;
import io.trino.parquet.reader.AbstractColumnReader;
import io.trino.parquet.reader.ColumnChunk;
import io.trino.parquet.reader.FilteredRowRanges;
import io.trino.parquet.reader.PageReader;
import io.trino.parquet.reader.PageReader.IndexedPage;
import io.trino.parquet.reader.decoders.ValueDecoder;
import io.trino.parquet.reader.decoders.ValueDecoder.EmptyValueDecoder;
import io.trino.parquet.reader.decoders.ValueDecoder.ValueDecodersProvider;
import io.trino.parquet.reader.flat.DictionaryDecoder.DictionaryDecoderProvider;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import org.apache.parquet.io.ParquetDecodingException;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.trino.parquet.ParquetEncoding.PLAIN;
import static io.trino.parquet.ParquetEncoding.RLE;
import static io.trino.parquet.reader.flat.FlatDefinitionLevelDecoder.getFlatDefinitionLevelDecoder;
import static io.trino.parquet.reader.flat.RowRangesIterator.ALL_ROW_RANGES_ITERATOR;
import static io.trino.parquet.reader.flat.RowRangesIterator.createRowRangesIterator;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.block.Bitmap.setBits;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

public class FlatColumnReader<BufferType>
        extends AbstractColumnReader<BufferType>
{
    private static final Logger log = Logger.get(FlatColumnReader.class);

    private static final int[] EMPTY_DEFINITION_LEVELS = new int[0];
    private static final int[] EMPTY_REPETITION_LEVELS = new int[0];
    private static final int MAX_PAGE_LOOKAHEAD = 8;
    // Copying a run of at least this many values together is faster than gathering them one by one
    private static final int MIN_COPIED_RUN_LENGTH = 16;

    private final LocalMemoryContext memoryContext;
    private final boolean nullsOnly;

    private int remainingPageValueCount;
    private int deferredPageValueCount;
    // The number of values in the page of the deferred values according to the offset index, or -1 if the page was read to count them
    private int deferredPageIndexedValueCount = -1;
    private FlatDefinitionLevelDecoder definitionLevelDecoder;
    private ValueDecoder<BufferType> valueDecoder;
    private int readOffset;
    private int nextBatchSize;
    private final int[] skippedPageRanges = new int[MAX_PAGE_LOOKAHEAD * 2];
    private int skippedPageRangeCount;

    public FlatColumnReader(
            PrimitiveField field,
            ValueDecodersProvider<BufferType> decodersProvider,
            DictionaryDecoderProvider<BufferType> dictionaryDecoderProvider,
            ColumnAdapter<BufferType> columnAdapter,
            LocalMemoryContext memoryContext)
    {
        this(field, decodersProvider, dictionaryDecoderProvider, columnAdapter, false, memoryContext);
    }

    /// @param nullsOnly whether only the nulls of the column are read, with [#readValidity()]
    public FlatColumnReader(
            PrimitiveField field,
            ValueDecodersProvider<BufferType> decodersProvider,
            DictionaryDecoderProvider<BufferType> dictionaryDecoderProvider,
            ColumnAdapter<BufferType> columnAdapter,
            boolean nullsOnly,
            LocalMemoryContext memoryContext)
    {
        super(field, decodersProvider, dictionaryDecoderProvider, columnAdapter);
        this.nullsOnly = nullsOnly;
        this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
    }

    @Override
    public boolean hasPageReader()
    {
        return pageReader != null;
    }

    @Override
    public void setPageReader(PageReader pageReader, Optional<FilteredRowRanges> rowRanges)
    {
        if (nullsOnly) {
            this.pageReader = requireNonNull(pageReader, "pageReader is null");
            this.rowRanges = createRowRangesIterator(rowRanges);
            pageReader.skipDictionaryPage();
        }
        else {
            super.setPageReader(pageReader, rowRanges);
        }
        updateMemoryUsage();
    }

    @Override
    protected boolean isNonNull()
    {
        return field.isRequired() || pageReader.hasNoNulls();
    }

    @Override
    public ColumnChunk readPrimitive()
    {
        checkState(!nullsOnly, "Only the nulls can be read");
        seek();
        ColumnChunk columnChunk;
        if (isNonNull()) {
            columnChunk = readNonNull();
        }
        else {
            columnChunk = readNullable();
        }

        readOffset = 0;
        nextBatchSize = 0;
        skippedPageRangeCount = 0;
        updateMemoryUsage();
        return columnChunk;
    }

    @Override
    public long[] readValidity()
    {
        checkState(nullsOnly, "Not a reader of only nulls");
        seek();
        long[] valueIsValid = new long[wordsForBits(nextBatchSize)];
        int remainingInBatch = nextBatchSize;
        int offset = 0;
        while (remainingInBatch > 0) {
            if (remainingPageValueCount == 0) {
                if (!readNextPage()) {
                    throwEndOfBatchException(remainingInBatch);
                }
            }

            if (skipToRowRangesStart()) {
                continue;
            }
            int chunkSize = rowRanges.advanceRange(min(remainingPageValueCount, remainingInBatch));
            if (isNonNull() || definitionLevelDecoder.readNext(valueIsValid, offset, chunkSize) == chunkSize) {
                setBits(valueIsValid, 0, offset, chunkSize);
            }

            offset += chunkSize;
            remainingInBatch -= chunkSize;
            remainingPageValueCount -= chunkSize;
        }

        readOffset = 0;
        nextBatchSize = 0;
        updateMemoryUsage();
        return valueIsValid;
    }

    @Override
    public boolean supportsSelectedPositions()
    {
        return !nullsOnly;
    }

    @Override
    public boolean isPlainRandomAccess()
    {
        return !nullsOnly && decodersProvider.create(PLAIN).isRandomAccess();
    }

    @Override
    public int getDataPageReadCount()
    {
        return pageReader == null ? 0 : pageReader.getDataPageReadCount();
    }

    /// Returns the bytes of storage this reader holds in its memory context that the block also references.
    /// Returns zero when sharing is not confirmed.
    public long coveredBytes(Block block)
    {
        if (dictionaryDecoder == null) {
            return 0;
        }
        long sharedBytes = dictionaryDecoder.getSharedSizeInBytes(block);
        // The dictionary is charged from when it is decoded until the row group's memory context closes
        if (sharedBytes == 0 || memoryContext.getBytes() < dictionaryDecoder.getRetainedSizeInBytes()) {
            return 0;
        }
        return sharedBytes;
    }

    @Override
    public long preparePageFilteredRead(int[] positions, int offset, int positionCount, long maxBufferedBytes)
    {
        checkFromIndexSize(offset, positionCount, positions.length);
        checkArgument(maxBufferedBytes > 0, "maxBufferedBytes must be positive");
        skippedPageRangeCount = 0;
        if (pageReader == null) {
            return 0;
        }
        if (remainingPageValueCount == 0) {
            pageReader.releaseCurrentPage();
            updateMemoryUsage();
        }

        // Under row ranges, the read offset, the batch and the positions count only the rows within the ranges
        int valuesToConsume = readOffset + nextBatchSize;
        int pageStart = remainingPageValueCount == 0 ? 0 : rowRanges.getRowCountInRanges(remainingPageValueCount);
        if (valuesToConsume <= pageStart) {
            return 0;
        }

        // The offset index gives the next pages without reading them, otherwise their headers are read ahead
        List<IndexedPage> indexedPages = pageReader.getNextIndexedPagesOfFlatColumn(MAX_PAGE_LOOKAHEAD);
        // The deferred values of the first page were skipped
        int skippedValueCount = deferredPageValueCount;
        if (!indexedPages.isEmpty()) {
            IndexedPagesOfBatch pagesOfBatch = skipIndexedPagesBeforeBatch(indexedPages, pageStart);
            if (pagesOfBatch.pages().isEmpty()) {
                // None of the pages the offset index gives reaches the batch
                updateMemoryUsage();
                return 0;
            }
            indexedPages = pagesOfBatch.pages();
            pageStart = pagesOfBatch.pageStart();
            skippedValueCount = pagesOfBatch.skippedValueCount();
        }
        // Without row ranges, the values to consume bound the pages read ahead, which are read only once.
        // Under row ranges, the number of values holding the rows to consume is known only page by page.
        List<DataPage> dataPages = indexedPages.isEmpty() && rowRanges == ALL_ROW_RANGES_ITERATOR
                ? pageReader.getNextDataPages(valuesToConsume - pageStart + deferredPageValueCount, MAX_PAGE_LOOKAHEAD, maxBufferedBytes)
                : null;
        int selectedIndex = offset;
        int selectedEnd = offset + positionCount;
        long skippedPageBytes = 0;
        for (int pageIndex = 0; pageIndex < MAX_PAGE_LOOKAHEAD && pageStart < valuesToConsume; pageIndex++) {
            long firstRowIndex;
            int valueCount;
            long pageBytes;
            if (!indexedPages.isEmpty()) {
                if (pageIndex >= indexedPages.size()) {
                    break;
                }
                IndexedPage page = indexedPages.get(pageIndex);
                firstRowIndex = page.firstRowIndex();
                valueCount = page.valueCount();
                pageBytes = page.compressedSize();
            }
            else {
                List<DataPage> pages = dataPages != null ? dataPages : pageReader.getNextDataPages(Integer.MAX_VALUE, pageIndex + 1, maxBufferedBytes);
                if (pages.size() <= pageIndex) {
                    break;
                }
                DataPage page = pages.get(pageIndex);
                if (pageIndex == 0 && deferredPageValueCount > 0) {
                    checkDeferredValueCount(page);
                }
                if (rowRanges == ALL_ROW_RANGES_ITERATOR) {
                    // Without row ranges, every value of the page is counted whatever its first row
                    firstRowIndex = 0;
                }
                else {
                    firstRowIndex = page.getFirstRowIndex().orElseThrow(() -> new ParquetDecodingException("Missing first row index of a page of column " + field.getDescriptor()));
                }
                valueCount = page.getValueCount();
                pageBytes = page.getUncompressedSize();
            }
            int pageValueCount = rowRanges.getRowCountInRanges(firstRowIndex + skippedValueCount, valueCount - skippedValueCount);
            skippedValueCount = 0;
            int pageEnd = pageStart + pageValueCount;

            // The page is not read yet, so the rows of the batch in it are skipped without reading the page when none of them is selected.
            // A page continuing past the batch may still be read for a later batch.
            int batchStart = max(pageStart, readOffset);
            int batchEnd = min(pageEnd, valuesToConsume);
            if (batchStart < batchEnd) {
                while (selectedIndex < selectedEnd && readOffset + positions[selectedIndex] < batchStart) {
                    selectedIndex++;
                }
                if (selectedIndex == selectedEnd || readOffset + positions[selectedIndex] >= batchEnd) {
                    skippedPageBytes += pageBytes * (batchEnd - batchStart) / pageValueCount;
                    addSkippedPageRange(batchStart - readOffset, batchEnd - readOffset);
                }
            }
            pageStart = pageEnd;
        }
        updateMemoryUsage();
        return skippedPageBytes;
    }

    /**
     * Skips the pages from the offset index that end before the batch, where the first page starts at the given row within the ranges.
     * These pages hold the rows of earlier batches the column was not read for, and can be many. The offset index gives them without
     * reading them, so they do not count against the lookahead, which covers the pages of the batch.
     */
    private IndexedPagesOfBatch skipIndexedPagesBeforeBatch(List<IndexedPage> indexedPages, int pageStart)
    {
        // The pages were looked up as far as the lookahead
        int indexedPageCount = MAX_PAGE_LOOKAHEAD;
        // The deferred values of the first page were skipped
        int skippedValueCount = deferredPageValueCount;
        int leadingPageCount = 0;
        while (leadingPageCount < indexedPages.size()) {
            IndexedPage page = indexedPages.get(leadingPageCount);
            int pageValueCount = rowRanges.getRowCountInRanges(page.firstRowIndex() + skippedValueCount, page.valueCount() - skippedValueCount);
            if (pageStart + pageValueCount > readOffset) {
                break;
            }
            pageStart += pageValueCount;
            skippedValueCount = 0;
            leadingPageCount++;
            if (indexedPages.size() == indexedPageCount && indexedPageCount < leadingPageCount + MAX_PAGE_LOOKAHEAD) {
                // The offset index may give more pages than were looked up
                indexedPageCount *= 2;
                indexedPages = pageReader.getNextIndexedPagesOfFlatColumn(indexedPageCount);
            }
        }
        return new IndexedPagesOfBatch(indexedPages.subList(leadingPageCount, indexedPages.size()), pageStart, skippedValueCount);
    }

    private void addSkippedPageRange(int start, int end)
    {
        if (skippedPageRangeCount > 0 && skippedPageRanges[skippedPageRangeCount * 2 - 1] == start) {
            skippedPageRanges[skippedPageRangeCount * 2 - 1] = end;
            return;
        }
        skippedPageRanges[skippedPageRangeCount * 2] = start;
        skippedPageRanges[skippedPageRangeCount * 2 + 1] = end;
        skippedPageRangeCount++;
    }

    @Override
    public ColumnChunk readPrimitive(int[] positions, int offset, int positionCount)
    {
        checkState(!nullsOnly, "Only the nulls can be read");
        checkFromIndexSize(offset, positionCount, positions.length);

        seek();
        ColumnChunk columnChunk;
        if (isNonNull()) {
            columnChunk = readNonNull(positions, offset, positionCount);
        }
        else {
            columnChunk = readNullable(positions, offset, positionCount);
        }

        readOffset = 0;
        nextBatchSize = 0;
        skippedPageRangeCount = 0;
        updateMemoryUsage();
        return columnChunk;
    }

    @Override
    public ColumnChunk readPrimitivePageFiltered(int[] positions, int offset, int positionCount)
    {
        checkFromIndexSize(offset, positionCount, positions.length);
        checkState(skippedPageRangeCount > 0, "No skipped page ranges were identified");

        int skippedPositionCount = 0;
        for (int range = 0; range < skippedPageRangeCount; range++) {
            skippedPositionCount += skippedPageRanges[range * 2 + 1] - skippedPageRanges[range * 2];
        }
        int[] pagePositions = new int[nextBatchSize - skippedPositionCount];
        int pagePositionCount = 0;
        int range = 0;
        for (int position = 0; position < nextBatchSize; position++) {
            while (range < skippedPageRangeCount && position >= skippedPageRanges[range * 2 + 1]) {
                range++;
            }
            if (range >= skippedPageRangeCount || position < skippedPageRanges[range * 2]) {
                pagePositions[pagePositionCount++] = position;
            }
        }
        checkState(pagePositionCount == pagePositions.length, "Unexpected page position count");

        seek();
        ColumnChunk pageChunk;
        if (isNonNull()) {
            pageChunk = readNonNull(pagePositions, 0, pagePositions.length);
        }
        else {
            pageChunk = readNullable(pagePositions, 0, pagePositions.length);
        }

        int[] resultPositions = new int[positionCount];
        int skippedBefore = 0;
        range = 0;
        for (int index = 0; index < positionCount; index++) {
            int position = positions[offset + index];
            while (range < skippedPageRangeCount && skippedPageRanges[range * 2 + 1] <= position) {
                skippedBefore += skippedPageRanges[range * 2 + 1] - skippedPageRanges[range * 2];
                range++;
            }
            checkState(range >= skippedPageRangeCount || position < skippedPageRanges[range * 2], "Selected position is in a skipped page");
            resultPositions[index] = position - skippedBefore;
        }
        Block block = pageChunk.getBlock().getPositions(resultPositions, 0, resultPositions.length);
        ColumnChunk result = new ColumnChunk(
                block,
                pageChunk.getDefinitionLevels(),
                pageChunk.getRepetitionLevels(),
                OptionalLong.of(pageChunk.getMaxBlockSize()),
                pagePositions.length);

        readOffset = 0;
        nextBatchSize = 0;
        skippedPageRangeCount = 0;
        updateMemoryUsage();
        return result;
    }

    @Override
    public void prepareNextRead(int batchSize)
    {
        readOffset += nextBatchSize;
        nextBatchSize = batchSize;
    }

    private void seek()
    {
        if (readOffset > 0) {
            log.debug("seek field %s, readOffset %d, remainingPageValueCount %d", field, readOffset, remainingPageValueCount);
        }
        skipRows(readOffset);
    }

    private void skipRows(int rowCount)
    {
        int remainingInBatch = rowCount;
        while (remainingInBatch > 0) {
            if (remainingPageValueCount == 0) {
                // seekToNextPage defers the rows to skip within a page, so rows remain only when there are no more pages
                remainingInBatch = seekToNextPage(remainingInBatch);
                if (remainingInBatch > 0) {
                    throwEndOfBatchException(remainingInBatch);
                }
                break;
            }

            int chunkSize = Math.min(remainingPageValueCount, remainingInBatch);
            int nonNullCount;
            if (isNonNull()) {
                nonNullCount = chunkSize;
            }
            else {
                nonNullCount = definitionLevelDecoder.skip(chunkSize);
            }
            valueDecoder.skip(nonNullCount);
            remainingInBatch -= rowRanges.seekForward(chunkSize);
            remainingPageValueCount -= chunkSize;
        }
    }

    @VisibleForTesting
    ColumnChunk readNullable()
    {
        log.debug("readNullable field %s, nextBatchSize %d, remainingPageValueCount %d", field, nextBatchSize, remainingPageValueCount);
        NullableValuesBuffer<BufferType> valuesBuffer = createNullableValuesBuffer(nextBatchSize);
        long[] valueIsValid = new long[wordsForBits(nextBatchSize)];
        int remainingInBatch = nextBatchSize;
        int offset = 0;
        boolean validityMaterialized = false;
        while (remainingInBatch > 0) {
            if (remainingPageValueCount == 0) {
                if (!readNextPage()) {
                    throwEndOfBatchException(remainingInBatch);
                }
            }

            if (skipToRowRangesStart()) {
                continue;
            }
            int chunkSize = rowRanges.advanceRange(Math.min(remainingPageValueCount, remainingInBatch));
            int nonNullCount = definitionLevelDecoder.readNext(valueIsValid, offset, chunkSize);
            if (nonNullCount == chunkSize && validityMaterialized) {
                setBits(valueIsValid, 0, offset, chunkSize);
            }
            else if (nonNullCount < chunkSize && !validityMaterialized) {
                setBits(valueIsValid, 0, 0, offset);
                validityMaterialized = true;
            }

            valuesBuffer.readNullableValues(valueDecoder, valueIsValid, offset, nonNullCount, chunkSize);

            offset += chunkSize;
            remainingInBatch -= chunkSize;
            remainingPageValueCount -= chunkSize;
        }
        return valuesBuffer.createNullableBlock(valueIsValid, field.getType());
    }

    private ColumnChunk readNullable(int[] positions, int offset, int positionCount)
    {
        log.debug("readNullable selected field %s, nextBatchSize %d, positionCount %d, remainingPageValueCount %d", field, nextBatchSize, positionCount, remainingPageValueCount);
        NullableValuesBuffer<BufferType> valuesBuffer = createNullableValuesBuffer(positionCount);
        long[] valueIsValid = new long[wordsForBits(positionCount)];
        readSelectedPositions(positions, offset, positionCount, new SelectedPositionsReader()
        {
            @Override
            public void readRun(int outputOffset, int runLength)
            {
                readNullableRows(valuesBuffer, valueIsValid, outputOffset, runLength);
            }

            @Override
            public void gather(int outputOffset, int[] rows, int count, int rowCount)
            {
                gatherNullableRows(valuesBuffer, valueIsValid, outputOffset, rows, count, rowCount);
            }
        });
        return valuesBuffer.createNullableBlock(valueIsValid, field.getType());
    }

    @VisibleForTesting
    ColumnChunk readNonNull()
    {
        log.debug("readNonNull field %s, nextBatchSize %d, remainingPageValueCount %d", field, nextBatchSize, remainingPageValueCount);
        NonNullValuesBuffer<BufferType> valuesBuffer = createNonNullValuesBuffer(nextBatchSize);
        readNonNullRows(valuesBuffer, 0, nextBatchSize);
        return valuesBuffer.createNonNullBlock(field.getType());
    }

    private ColumnChunk readNonNull(int[] positions, int offset, int positionCount)
    {
        log.debug("readNonNull selected field %s, nextBatchSize %d, positionCount %d, remainingPageValueCount %d", field, nextBatchSize, positionCount, remainingPageValueCount);
        NonNullValuesBuffer<BufferType> valuesBuffer = createNonNullValuesBuffer(positionCount);
        readSelectedPositions(positions, offset, positionCount, new SelectedPositionsReader()
        {
            @Override
            public void readRun(int outputOffset, int runLength)
            {
                readNonNullRows(valuesBuffer, outputOffset, runLength);
            }

            @Override
            public void gather(int outputOffset, int[] rows, int count, int rowCount)
            {
                valuesBuffer.gatherNonNullValues(valueDecoder, outputOffset, rows, count, rowCount);
            }
        });
        return valuesBuffer.createNonNullBlock(field.getType());
    }

    private void readNonNullRows(NonNullValuesBuffer<BufferType> valuesBuffer, int offset, int rowCount)
    {
        int remainingInBatch = rowCount;
        int outputOffset = offset;
        while (remainingInBatch > 0) {
            if (remainingPageValueCount == 0) {
                if (!readNextPage()) {
                    throwEndOfBatchException(remainingInBatch);
                }
            }

            if (skipToRowRangesStart()) {
                continue;
            }
            int chunkSize = rowRanges.advanceRange(min(remainingPageValueCount, remainingInBatch));

            valuesBuffer.readNonNullValues(valueDecoder, outputOffset, chunkSize);
            outputOffset += chunkSize;
            remainingInBatch -= chunkSize;
            remainingPageValueCount -= chunkSize;
        }
    }

    private void readNullableRows(NullableValuesBuffer<BufferType> valuesBuffer, long[] valueIsValid, int offset, int rowCount)
    {
        int remainingInBatch = rowCount;
        int outputOffset = offset;
        while (remainingInBatch > 0) {
            if (remainingPageValueCount == 0) {
                if (!readNextPage()) {
                    throwEndOfBatchException(remainingInBatch);
                }
            }

            if (skipToRowRangesStart()) {
                continue;
            }
            int chunkSize = rowRanges.advanceRange(min(remainingPageValueCount, remainingInBatch));
            int nonNullCount = definitionLevelDecoder.readNext(valueIsValid, outputOffset, chunkSize);
            if (nonNullCount == chunkSize) {
                setBits(valueIsValid, 0, outputOffset, chunkSize);
            }

            valuesBuffer.readNullableValues(valueDecoder, valueIsValid, outputOffset, nonNullCount, chunkSize);

            outputOffset += chunkSize;
            remainingInBatch -= chunkSize;
            remainingPageValueCount -= chunkSize;
        }
    }

    /// Reads the next `rowCount` rows of the current page and keeps `count` of them. The rows are replaced by the indexes of their non-null values.
    private void gatherNullableRows(NullableValuesBuffer<BufferType> valuesBuffer, long[] valueIsValid, int outputOffset, int[] rows, int count, int rowCount)
    {
        long[] rowIsValid = new long[wordsForBits(rowCount)];
        int nonNullCount = definitionLevelDecoder.readNext(rowIsValid, 0, rowCount);
        int selectedNonNullCount = 0;
        if (nonNullCount == rowCount) {
            setBits(valueIsValid, 0, outputOffset, count);
            selectedNonNullCount = count;
        }
        else if (nonNullCount > 0) {
            int word = 0;
            int nonNullsBeforeWord = 0;
            for (int i = 0; i < count; i++) {
                int row = rows[i];
                int wordOfRow = row >>> 6;
                while (word < wordOfRow) {
                    nonNullsBeforeWord += Long.bitCount(rowIsValid[word]);
                    word++;
                }
                long validBits = rowIsValid[word];
                long rowBit = 1L << row;
                if ((validBits & rowBit) != 0) {
                    set(valueIsValid, 0, outputOffset + i);
                    rows[selectedNonNullCount] = nonNullsBeforeWord + Long.bitCount(validBits & (rowBit - 1));
                    selectedNonNullCount++;
                }
            }
        }
        valuesBuffer.gatherNullableValues(valueDecoder, valueIsValid, outputOffset, rows, selectedNonNullCount, count, nonNullCount);
    }

    private void readSelectedPositions(int[] positions, int offset, int positionCount, SelectedPositionsReader selectedPositionsReader)
    {
        int batchPosition = 0;
        int outputOffset = 0;
        int endOffset = offset + positionCount;
        int[] gatheredRows = null;
        for (int positionOffset = offset; positionOffset < endOffset; positionOffset++) {
            int position = positions[positionOffset];
            checkArgument(position >= batchPosition, "positions must be strictly ascending");
            checkArgument(position < nextBatchSize, "position %s is outside of batch size %s", position, nextBatchSize);
            skipRows(position - batchPosition);

            int runLength = 1;
            while (positionOffset + runLength < endOffset && positions[positionOffset + runLength] == position + runLength) {
                runLength++;
            }
            checkArgument(position + runLength <= nextBatchSize, "position %s is outside of batch size %s", position + runLength - 1, nextBatchSize);
            if (runLength < MIN_COPIED_RUN_LENGTH && isNextValueRandomlyAccessible()) {
                // The rows up to the last selected one of the page are decoded together, rather than skipping to each run
                int readableRowCount = min(min(remainingPageValueCount, rowRanges.getRowsLeftInCurrentRange()), nextBatchSize - position);
                if (gatheredRows == null) {
                    gatheredRows = new int[endOffset - positionOffset];
                }
                int count = 0;
                int previousRow = -1;
                while (positionOffset + count < endOffset && positions[positionOffset + count] - position < readableRowCount) {
                    int row = positions[positionOffset + count] - position;
                    checkArgument(row > previousRow, "positions must be strictly ascending");
                    gatheredRows[count] = row;
                    previousRow = row;
                    count++;
                }
                int rowCount = rowRanges.advanceRange(gatheredRows[count - 1] + 1);
                selectedPositionsReader.gather(outputOffset, gatheredRows, count, rowCount);
                remainingPageValueCount -= rowCount;
                positionOffset += count - 1;
                batchPosition = position + rowCount;
                outputOffset += count;
                continue;
            }
            selectedPositionsReader.readRun(outputOffset, runLength);
            positionOffset += runLength - 1;
            batchPosition = position + runLength;
            outputOffset += runLength;
        }
        skipRows(nextBatchSize - batchPosition);
    }

    /// Moves to the next row to read, and returns whether its page allows to read any of its values without decoding the others
    private boolean isNextValueRandomlyAccessible()
    {
        do {
            if (remainingPageValueCount == 0 && !readNextPage()) {
                throwEndOfBatchException(1);
            }
            if (rowRanges.getRowsLeftInCurrentRange() == 0) {
                // The skipped rows ended with the range
                rowRanges.advanceRange(0);
            }
        }
        while (skipToRowRangesStart());
        return valueDecoder.isRandomAccess();
    }

    /**
     * Finds the number of values to be skipped in the current page to reach
     * the start of the current row range and uses that to skip ValueDecoder
     * and DefinitionLevelDecoder to the appropriate position.
     *
     * @return Whether to skip the entire remaining page
     */
    private boolean skipToRowRangesStart()
    {
        int skipCount = toIntExact(rowRanges.skipToRangeStart());
        if (skipCount > 0) {
            log.debug("skipCount %d, remainingPageValueCount %d", skipCount, remainingPageValueCount);
        }
        if (skipCount >= remainingPageValueCount) {
            remainingPageValueCount = 0;
            return true;
        }
        if (skipCount > 0) {
            int nonNullsCount;
            if (isNonNull()) {
                nonNullsCount = skipCount;
            }
            else {
                nonNullsCount = definitionLevelDecoder.skip(skipCount);
            }
            valueDecoder.skip(nonNullsCount);
            remainingPageValueCount -= skipCount;
        }
        return false;
    }

    private boolean readNextPage()
    {
        if (!pageReader.hasNext()) {
            return false;
        }
        DataPage page = readPage();
        if (deferredPageValueCount == 0) {
            rowRanges.resetForNewPage(page.getFirstRowIndex());
        }
        else {
            // The row ranges were moved to the deferred values when they were skipped
            checkDeferredValueCount(page);
            int skipCount = deferredPageValueCount;
            deferredPageValueCount = 0;
            int nonNullCount = isNonNull() ? skipCount : definitionLevelDecoder.skip(skipCount);
            valueDecoder.skip(nonNullCount);
            remainingPageValueCount -= skipCount;
        }
        return true;
    }

    // The values to skip in a page were counted from the offset index, so the page must have at least that many
    private void checkDeferredValueCount(DataPage page)
    {
        if (deferredPageValueCount > page.getValueCount()) {
            throw new ParquetDecodingException("Offset index of column %s has %s values to skip in a page of %s values".formatted(field.getDescriptor(), deferredPageValueCount, page.getValueCount()));
        }
        // The page the skipped rows ended in was not read to count its values, so the count from the offset index is checked now
        if (deferredPageIndexedValueCount >= 0) {
            pageReader.verifyValueCount(page, deferredPageIndexedValueCount);
        }
    }

    // When a large enough number of rows are skipped due to `seek` operation,
    // it is possible to skip decompressing and decoding parquet pages entirely.
    private int seekToNextPage(int remainingInBatch)
    {
        while (remainingInBatch > 0 && pageReader.hasNext()) {
            // A flat column has a value per row, so the row count from the offset index allows to skip the page without reading it
            List<IndexedPage> indexedPages = pageReader.getNextIndexedPagesOfFlatColumn(1);
            int pageValueCount;
            OptionalLong firstRowIndex;
            if (!indexedPages.isEmpty()) {
                pageValueCount = indexedPages.getFirst().valueCount();
                firstRowIndex = OptionalLong.of(indexedPages.getFirst().firstRowIndex());
            }
            else {
                DataPage page = pageReader.getNextPage();
                pageValueCount = page.getValueCount();
                firstRowIndex = page.getFirstRowIndex();
            }
            if (deferredPageValueCount == 0) {
                rowRanges.resetForNewPage(firstRowIndex);
            }
            // Under row ranges, the rows to skip do not count the values of the page outside of the ranges
            while (remainingInBatch > 0 && deferredPageValueCount < pageValueCount) {
                int chunkSize = min(pageValueCount - deferredPageValueCount, remainingInBatch);
                remainingInBatch -= rowRanges.seekForward(chunkSize);
                deferredPageValueCount += chunkSize;
            }
            // The page is also skipped when the values left in it are all outside of the row ranges
            if (deferredPageValueCount < pageValueCount && rowRanges.getRowCountInRanges(pageValueCount - deferredPageValueCount) > 0) {
                deferredPageIndexedValueCount = indexedPages.isEmpty() ? -1 : pageValueCount;
                return 0;
            }
            deferredPageValueCount = 0;
            pageReader.skipNextPage();
        }
        return remainingInBatch;
    }

    private DataPage readPage()
    {
        DataPage page = pageReader.readPage();
        requireNonNull(page, "page is null");
        log.debug("readNextPage field %s, page %s", field, page);
        if (page instanceof DataPageV1 dataPageV1) {
            readFlatPageV1(dataPageV1);
        }
        else if (page instanceof DataPageV2 dataPageV2) {
            readFlatPageV2(dataPageV2);
        }
        updateMemoryUsage();
        // The page must be charged before its column chunk input can be released
        pageReader.releaseInputIfExhausted();

        remainingPageValueCount = page.getValueCount();
        return page;
    }

    private void updateMemoryUsage()
    {
        long dictionarySizeInBytes = dictionaryDecoder == null ? 0 : dictionaryDecoder.getRetainedSizeInBytes();
        memoryContext.setBytes(dictionarySizeInBytes + pageReader.getRetainedPageBytes());
    }

    private interface SelectedPositionsReader
    {
        /// Reads the next `runLength` rows, which are all selected
        void readRun(int outputOffset, int runLength);

        /// Reads the next `rowCount` rows, which are in the current page, and keeps `count` of them. May change the rows.
        void gather(int outputOffset, int[] rows, int count, int rowCount);
    }

    private void readFlatPageV1(DataPageV1 page)
    {
        Slice buffer = page.getSlice();
        ParquetEncoding definitionEncoding = page.getDefinitionLevelEncoding();

        checkArgument(isNonNull() || definitionEncoding == RLE, "Invalid definition level encoding: %s", definitionEncoding);
        int alreadyRead = 0;
        if (definitionEncoding == RLE) {
            // Definition levels are skipped from file when the max definition level is 0 as the bit-width required to store them is 0.
            // This can happen for non-null (required) fields or nullable fields where all values are null.
            // See org.apache.parquet.column.Encoding.RLE.getValuesReader for reference.
            int maxDefinitionLevel = field.getDescriptor().getMaxDefinitionLevel();
            definitionLevelDecoder = getFlatDefinitionLevelDecoder(maxDefinitionLevel);
            if (maxDefinitionLevel > 0) {
                int bufferSize = buffer.getInt(0); //  We need to read the size even if nulls are absent
                definitionLevelDecoder.init(buffer.slice(Integer.BYTES, bufferSize));
                alreadyRead = bufferSize + Integer.BYTES;
            }
        }

        valueDecoder = createFlatValueDecoder(page.getValueEncoding(), buffer.slice(alreadyRead, buffer.length() - alreadyRead));
    }

    private void readFlatPageV2(DataPageV2 page)
    {
        definitionLevelDecoder = getFlatDefinitionLevelDecoder(field.getDescriptor().getMaxDefinitionLevel());
        definitionLevelDecoder.init(page.getDefinitionLevels());
        valueDecoder = createFlatValueDecoder(page.getDataEncoding(), page.getSlice());
    }

    private ValueDecoder<BufferType> createFlatValueDecoder(ParquetEncoding encoding, Slice data)
    {
        if (nullsOnly) {
            return new EmptyValueDecoder<>();
        }
        return createValueDecoder(decodersProvider, encoding, data);
    }

    private NonNullValuesBuffer<BufferType> createNonNullValuesBuffer(int batchSize)
    {
        if (produceDictionaryBlock()) {
            return new DictionaryValuesBuffer<>(field, dictionaryDecoder, batchSize);
        }
        return new DataValuesBuffer<>(field, columnAdapter, batchSize);
    }

    private NullableValuesBuffer<BufferType> createNullableValuesBuffer(int batchSize)
    {
        if (produceDictionaryBlock()) {
            return new DictionaryValuesBuffer<>(field, dictionaryDecoder, batchSize);
        }
        return new DataValuesBuffer<>(field, columnAdapter, batchSize);
    }

    private interface NonNullValuesBuffer<T>
    {
        void readNonNullValues(ValueDecoder<T> valueDecoder, int offset, int valuesCount);

        /// Reads the next `decodedCount` values and keeps the ones at the `count` given positions
        void gatherNonNullValues(ValueDecoder<T> valueDecoder, int offset, int[] positions, int count, int decodedCount);

        ColumnChunk createNonNullBlock(Type type);
    }

    private interface NullableValuesBuffer<T>
    {
        void readNullableValues(ValueDecoder<T> valueDecoder, long[] valueIsValid, int offset, int nonNullCount, int valuesCount);

        /// Reads the next `decodedCount` non-null values and keeps the ones at the `nonNullCount` given positions
        void gatherNullableValues(ValueDecoder<T> valueDecoder, long[] valueIsValid, int offset, int[] positions, int nonNullCount, int valuesCount, int decodedCount);

        ColumnChunk createNullableBlock(long[] valueIsValid, Type type);
    }

    private static final class DataValuesBuffer<T>
            implements NonNullValuesBuffer<T>, NullableValuesBuffer<T>
    {
        private final PrimitiveField field;
        private final ColumnAdapter<T> columnAdapter;
        private final T values;
        private final int batchSize;
        private int totalNullsCount;

        private DataValuesBuffer(PrimitiveField field, ColumnAdapter<T> columnAdapter, int batchSize)
        {
            this.field = field;
            this.values = columnAdapter.createBuffer(batchSize);
            this.columnAdapter = columnAdapter;
            this.batchSize = batchSize;
        }

        @Override
        public void readNonNullValues(ValueDecoder<T> valueDecoder, int offset, int valuesCount)
        {
            valueDecoder.read(values, offset, valuesCount);
        }

        @Override
        public void gatherNonNullValues(ValueDecoder<T> valueDecoder, int offset, int[] positions, int count, int decodedCount)
        {
            valueDecoder.gather(values, offset, positions, count, decodedCount);
        }

        @Override
        public void gatherNullableValues(ValueDecoder<T> valueDecoder, long[] valueIsValid, int offset, int[] positions, int nonNullCount, int valuesCount, int decodedCount)
        {
            if (nonNullCount == valuesCount) {
                valueDecoder.gather(values, offset, positions, nonNullCount, decodedCount);
            }
            else {
                T tmpBuffer = columnAdapter.createTemporaryBuffer(offset, nonNullCount, values);
                valueDecoder.gather(tmpBuffer, 0, positions, nonNullCount, decodedCount);
                columnAdapter.unpackNullValues(tmpBuffer, values, valueIsValid, offset, nonNullCount, valuesCount);
            }
            totalNullsCount += valuesCount - nonNullCount;
        }

        @Override
        public void readNullableValues(ValueDecoder<T> valueDecoder, long[] valueIsValid, int offset, int nonNullCount, int valuesCount)
        {
            // Only nulls
            if (nonNullCount == 0) {
                // Unpack empty null table. This is almost always a no-op. However, in binary type
                // the last position offset needs to be propagated
                T tmpBuffer = columnAdapter.createTemporaryBuffer(offset, 0, values);
                columnAdapter.unpackNullValues(tmpBuffer, values, valueIsValid, offset, 0, valuesCount);
            }
            // No nulls
            else if (nonNullCount == valuesCount) {
                valueDecoder.read(values, offset, nonNullCount);
            }
            else if (valueDecoder instanceof DictionaryDecoder<T> dictionaryDecoder) {
                dictionaryDecoder.readNullable(values, valueIsValid, offset, nonNullCount, valuesCount);
            }
            else {
                // Read data values to a temporary array and unpack the nulls to the actual destination
                T tmpBuffer = columnAdapter.createTemporaryBuffer(offset, nonNullCount, values);
                valueDecoder.read(tmpBuffer, 0, nonNullCount);
                columnAdapter.unpackNullValues(tmpBuffer, values, valueIsValid, offset, nonNullCount, valuesCount);
            }
            totalNullsCount += valuesCount - nonNullCount;
        }

        @Override
        public ColumnChunk createNonNullBlock(Type type)
        {
            checkState(
                    totalNullsCount == 0,
                    "totalNonNullsCount %s should be equal to 0 when creating non-null block",
                    totalNullsCount);
            log.debug("DataValuesBuffer createNonNullBlock field %s, totalNullsCount %d", field, totalNullsCount);
            return new ColumnChunk(columnAdapter.createNonNullBlock(values), EMPTY_DEFINITION_LEVELS, EMPTY_REPETITION_LEVELS);
        }

        @Override
        public ColumnChunk createNullableBlock(long[] valueIsValid, Type type)
        {
            log.debug("DataValuesBuffer createNullableBlock field %s, totalNullsCount %d, batchSize %d", field, totalNullsCount, batchSize);
            if (totalNullsCount == batchSize) {
                return new ColumnChunk(RunLengthEncodedBlock.create(type, null, batchSize), EMPTY_DEFINITION_LEVELS, EMPTY_REPETITION_LEVELS);
            }
            if (totalNullsCount == 0) {
                return new ColumnChunk(columnAdapter.createNonNullBlock(values), EMPTY_DEFINITION_LEVELS, EMPTY_REPETITION_LEVELS);
            }
            return new ColumnChunk(columnAdapter.createNullableBlock(valueIsValid, values), EMPTY_DEFINITION_LEVELS, EMPTY_REPETITION_LEVELS);
        }
    }

    private static final class DictionaryValuesBuffer<T>
            implements NonNullValuesBuffer<T>, NullableValuesBuffer<T>
    {
        private final PrimitiveField field;
        private final DictionaryDecoder<T> decoder;
        private final int[] ids;
        private final int batchSize;
        private int totalNullsCount;

        private DictionaryValuesBuffer(PrimitiveField field, DictionaryDecoder<T> dictionaryDecoder, int batchSize)
        {
            this.field = field;
            this.ids = new int[batchSize];
            this.decoder = dictionaryDecoder;
            this.batchSize = batchSize;
        }

        @Override
        public void readNonNullValues(ValueDecoder<T> valueDecoder, int offset, int chunkSize)
        {
            decoder.readDictionaryIds(ids, offset, chunkSize);
        }

        @Override
        public void gatherNonNullValues(ValueDecoder<T> valueDecoder, int offset, int[] positions, int count, int decodedCount)
        {
            throw new UnsupportedOperationException("Dictionary ids are not randomly accessible");
        }

        @Override
        public void gatherNullableValues(ValueDecoder<T> valueDecoder, long[] valueIsValid, int offset, int[] positions, int nonNullCount, int valuesCount, int decodedCount)
        {
            throw new UnsupportedOperationException("Dictionary ids are not randomly accessible");
        }

        @Override
        public void readNullableValues(ValueDecoder<T> valueDecoder, long[] valueIsValid, int offset, int nonNullCount, int valuesCount)
        {
            // Parquet dictionary encodes only non-null values
            // Dictionary size is used as the id to denote nulls for Trino dictionary block
            if (nonNullCount == 0) {
                // Only nulls were encountered in chunkSize, add empty values for nulls
                Arrays.fill(ids, offset, offset + valuesCount, decoder.getDictionarySize());
            }
            // No nulls
            else if (nonNullCount == valuesCount) {
                decoder.readDictionaryIds(ids, offset, valuesCount);
            }
            else {
                decoder.readNullableDictionaryIds(ids, valueIsValid, offset, nonNullCount, valuesCount);
            }
            totalNullsCount += valuesCount - nonNullCount;
        }

        @Override
        public ColumnChunk createNonNullBlock(Type type)
        {
            // This will return a nullable dictionary even if we are returning a batch of non-null values
            // for a nullable column. We avoid creating a new non-nullable dictionary to allow the engine
            // to optimize for the unchanged dictionary case.
            checkState(
                    totalNullsCount == 0,
                    "totalNonNullsCount %s should be equal to 0 when creating non-null block",
                    totalNullsCount);
            log.debug("DictionaryValuesBuffer createNonNullBlock field %s, totalNullsCount %d", field, totalNullsCount);
            return createDictionaryBlock(ids, decoder.getDictionaryBlock(), EMPTY_DEFINITION_LEVELS, EMPTY_REPETITION_LEVELS);
        }

        @Override
        public ColumnChunk createNullableBlock(long[] valueIsValid, Type type)
        {
            log.debug("DictionaryValuesBuffer createNullableBlock field %s, totalNullsCount %d, batchSize %d", field, totalNullsCount, batchSize);
            if (totalNullsCount == batchSize) {
                return new ColumnChunk(RunLengthEncodedBlock.create(type, null, batchSize), EMPTY_DEFINITION_LEVELS, EMPTY_REPETITION_LEVELS);
            }
            return createDictionaryBlock(ids, decoder.getDictionaryBlock(), EMPTY_DEFINITION_LEVELS, EMPTY_REPETITION_LEVELS);
        }
    }

    /**
     * The pages from the offset index reaching the batch, where the first page starts at the given row within the ranges and has the given number of values skipped.
     */
    private record IndexedPagesOfBatch(List<IndexedPage> pages, int pageStart, int skippedValueCount) {}
}
