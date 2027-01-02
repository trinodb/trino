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

import com.google.common.primitives.Ints;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.parquet.DataPage;
import io.trino.parquet.DataPageV1;
import io.trino.parquet.DataPageV2;
import io.trino.parquet.ParquetEncoding;
import io.trino.parquet.reader.decoders.RleBitPackingHybridDecoder;
import io.trino.parquet.reader.decoders.ValueDecoder;
import io.trino.parquet.reader.decoders.ValueDecoder.LevelsDecoderProvider;
import io.trino.parquet.reader.flat.RowRangesIterator;
import org.apache.parquet.column.ColumnDescriptor;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalLong;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.IntConsumer;
import java.util.function.LongSupplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.parquet.ParquetEncoding.RLE;
import static io.trino.parquet.ParquetReaderUtils.castToByte;
import static io.trino.parquet.reader.AbstractColumnReader.throwEndOfBatchException;
import static io.trino.parquet.reader.flat.RowRangesIterator.ALL_ROW_RANGES_ITERATOR;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

/**
 * Manages page navigation, row-range filtering, cross-page repeated row state,
 * and definition/repetition level decoding for nested Parquet column readers.
 * <p>
 * Brief explanation of reading repetition and definition levels:
 * Repetition level equal to 0 means that we should start a new row, i.e. set of values
 * Any other value means that we continue adding to the current row
 * Following data (containing 3 rows):
 * repetition levels: 0,1,1,0,0,1,[0] (last 0 implicit)
 * values:            1,2,3,4,5,6
 * will result in sets of (1,2,3), (4), (5,6).
 * <p>
 * The biggest complication here is that in order to know if n-th value is the last in a row we need
 * to check the n-th+1 repetition level. So if the page has n values we need to wait for the beginning
 * of the next page to figure out whether the row is finished or contains additional values.
 * Above example split into 3 pages would look like:
 * repetition levels: 0,1  1,0  0,1
 * values:            1,2  3,4  5,6
 * Reading the first page will only give us information that the first row starts with values (1,2), but
 * we need to wait for another page to figure out that it contains another value (3). After reading another
 * row from page 2 we still need to read page 3 just to find out that the first repetition level is '0' and
 * the row is already over.
 * <p>
 * Definition levels encodes one of 3 options:
 * -value exists and is non-null (level = maxDef)
 * -value is null (level = maxDef - 1)
 * -there is no value (level &lt; maxDef - 1)
 * For non-nullable (REQUIRED) fields the (level = maxDef - 1) condition means non-existing value as well.
 * <p>
 * Quick example (maxDef level is 2):
 * Read 3 rows out of:
 * repetition levels: 0,1,1,0,0,1,0,...
 * definition levels: 0,1,2,1,0,2,...
 * values:            1,2,3,4,5,6,...
 * Resulting buffer:    n,3,n,  6
 * that is later translated to (n,3),(n),(6)
 * where n = null
 */
final class NestedLevelReader
{
    private static final Logger log = Logger.get(NestedLevelReader.class);

    private final ColumnDescriptor descriptor;
    private final int maxDefinitionLevel;
    private final int maxRepetitionLevel;
    private final LevelsDecoderProvider levelsDecoderProvider;
    private final LocalMemoryContext memoryContext;
    private final boolean trackAllValuesDefined;

    private PageReader pageReader;
    private RowRangesIterator rowRanges;
    private ValueDecoder<int[]> definitionLevelDecoder;
    private ValueDecoder<int[]> repetitionLevelDecoder;
    private int[] repetitionBuffer;
    private int readOffset;
    private int nextBatchSize;
    private boolean pageLastRowUnfinished;
    // True if the last row of the previously read page was skipped, instead of read.
    // This way the remaining part of this row that may be stored in the next page
    // will be skipped as well.
    private boolean pageLastRowSkipped;
    private int remainingPageValueCount;
    private int pageValueCount;
    // True when a single RLE run proves that every value on this page is defined
    private boolean pageAllValuesDefined;

    NestedLevelReader(
            ColumnDescriptor descriptor,
            int maxDefinitionLevel,
            int maxRepetitionLevel,
            LevelsDecoderProvider levelsDecoderProvider,
            LocalMemoryContext memoryContext,
            boolean trackAllValuesDefined)
    {
        this.descriptor = requireNonNull(descriptor, "descriptor is null");
        this.maxDefinitionLevel = maxDefinitionLevel;
        this.maxRepetitionLevel = maxRepetitionLevel;
        this.levelsDecoderProvider = requireNonNull(levelsDecoderProvider, "levelsDecoderProvider is null");
        this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
        this.trackAllValuesDefined = trackAllValuesDefined;
    }

    void close()
    {
        if (pageReader != null) {
            pageReader.close();
        }
    }

    boolean hasPageReader()
    {
        return pageReader != null;
    }

    int getDataPageReadCount()
    {
        return pageReader == null ? 0 : pageReader.getDataPageReadCount();
    }

    void setPageReader(PageReader pageReader, RowRangesIterator rowRanges)
    {
        this.pageReader = requireNonNull(pageReader, "pageReader is null");
        this.rowRanges = requireNonNull(rowRanges, "rowRanges is null");
    }

    void prepareNextRead(int batchSize)
    {
        readOffset += nextBatchSize;
        nextBatchSize = batchSize;
    }

    int getNextBatchSize()
    {
        return nextBatchSize;
    }

    void finishRead()
    {
        readOffset = 0;
        nextBatchSize = 0;
    }

    boolean hasRepetitionLevels()
    {
        return maxRepetitionLevel > 0;
    }

    int getRemainingPageValueCount()
    {
        return remainingPageValueCount;
    }

    int getPageValueCount()
    {
        return pageValueCount;
    }

    int getPageValuesIndex()
    {
        return pageValueCount - remainingPageValueCount;
    }

    boolean isPageLastRowUnfinished()
    {
        return pageLastRowUnfinished;
    }

    boolean isPageLastRowSkipped()
    {
        return pageLastRowSkipped;
    }

    boolean isPageAllValuesDefined()
    {
        return pageAllValuesDefined;
    }

    void consumePageValues(int valueCount)
    {
        remainingPageValueCount -= valueCount;
    }

    void readDefinitionLevels(int[] definitionLevels, int offset, int length)
    {
        definitionLevelDecoder.read(definitionLevels, offset, length);
    }

    void skipDefinitionLevels(int valueCount)
    {
        definitionLevelDecoder.skip(valueCount);
    }

    ColumnLevels readLevels()
    {
        seek(this::readNextPage, this::skipDefinitionLevels, 0);

        IntegersBuffer outputRepetitionLevels = new IntegersBuffer();
        IntegersBuffer outputDefinitionLevels = new IntegersBuffer();
        int remainingInBatch = nextBatchSize;
        while (remainingInBatch > 0) {
            if (remainingPageValueCount == 0) {
                if (!readNextPage()) {
                    if (pageLastRowUnfinished && remainingInBatch == 1) {
                        break;
                    }
                    throwEndOfBatchException(remainingInBatch);
                }

                if (pageLastRowUnfinished) {
                    int pageIndex = readUnfinishedRow();
                    if (pageLastRowSkipped) {
                        remainingPageValueCount -= pageIndex;
                        definitionLevelDecoder.skip(pageIndex);
                        if (pageIndex == pageValueCount) {
                            continue;
                        }
                    }
                    else {
                        if (pageIndex > 0) {
                            int[] definitionLevels = new int[pageIndex];
                            definitionLevelDecoder.read(definitionLevels, 0, definitionLevels.length);
                            outputDefinitionLevels.add(definitionLevels);
                            addRepetitionLevels(outputRepetitionLevels, 0, pageIndex);
                            remainingPageValueCount -= pageIndex;
                        }
                        if (pageIndex == pageValueCount) {
                            continue;
                        }
                        remainingInBatch--;
                    }
                }
            }

            if (skip(this::skipDefinitionLevels)) {
                continue;
            }
            ValueCount valueCount = nextBatchPositions(remainingInBatch);
            int pageValuesIndex = getPageValuesIndex();
            int[] definitionLevels = new int[valueCount.values()];
            definitionLevelDecoder.read(definitionLevels, 0, definitionLevels.length);
            outputDefinitionLevels.add(definitionLevels);
            addRepetitionLevels(outputRepetitionLevels, pageValuesIndex, valueCount.values());
            remainingPageValueCount -= valueCount.values();

            remainingInBatch -= valueCount.rows();
        }

        finishRead();

        int[] definitionLevels = outputDefinitionLevels.getMergedBuffer();
        int[] repetitionLevels = hasRepetitionLevels() ? outputRepetitionLevels.getMergedBuffer() : new int[definitionLevels.length];
        return new ColumnLevels(definitionLevels, repetitionLevels);
    }

    void seek(BooleanSupplier readNextPage, IntConsumer skipValues, long extraRetainedBytes)
    {
        if (readOffset > 0) {
            log.debug("seek field %s, readOffset %d, remainingPageValueCount %d, pageLastRowUnfinished %b", descriptor, readOffset, remainingPageValueCount, pageLastRowUnfinished);
        }
        int remainingInBatch = readOffset;
        while (remainingInBatch > 0) {
            if (remainingPageValueCount == 0) {
                remainingInBatch = skipWholePages(remainingInBatch, extraRetainedBytes);
                if (!readNextPage.getAsBoolean()) {
                    break;
                }
                if (pageLastRowUnfinished) {
                    int pageIndex = readUnfinishedRow();
                    if (pageIndex > 0) {
                        seekInPage(pageIndex, skipValues);
                    }
                    if (remainingPageValueCount == 0) { // The row spans more than two Parquet pages
                        checkState(pageLastRowUnfinished, "pageLastRowUnfinished not set when run out of values to skip");
                        checkState(pageLastRowSkipped, "pageLastRowSkipped not set when run out of values to skip");
                        continue;
                    }
                    remainingInBatch--;
                }
            }

            int chunkSize = Math.min(remainingPageValueCount, remainingInBatch);
            ValueCount valueCount = getNextPositions(toIntExact(chunkSize));

            seekInPage(valueCount.values(), skipValues);

            int seek = rowRanges.seekForward(valueCount.rows() + (pageLastRowUnfinished ? 1 : 0));
            remainingInBatch -= seek - (pageLastRowUnfinished ? 1 : 0);
        }
    }

    /**
     * Skips the pages that are entirely covered by the rows to skip without decompressing them,
     * using the number of rows that start in each page from the offset index. This holds also for pages
     * that continue the last row of the previous page.
     * The last row of a skipped page stays pending, as the next page may continue it. The regular seek finishes it
     * when it starts the next page. A page is skipped only if at least one more row has to be skipped afterwards.
     *
     * @return The number of rows that are still to be skipped
     */
    private int skipWholePages(int remainingInBatch, long extraRetainedBytes)
    {
        if (rowRanges != ALL_ROW_RANGES_ITERATOR) {
            return remainingInBatch;
        }
        boolean skippedPages = false;
        while (remainingInBatch > 0) {
            OptionalLong pageRowCount = pageReader.getNextPageRowCount();
            if (pageRowCount.isEmpty()) {
                break;
            }
            // The unfinished row of the previous page is finished by the first row that starts in this page,
            // so the rows finished by this page are the rows started in it. Without a pending row the first page
            // finishes one row less. The last row of this page stays pending until the next page starts.
            long finishedRows = pageLastRowUnfinished ? pageRowCount.orElseThrow() : pageRowCount.orElseThrow() - 1;
            if (finishedRows >= remainingInBatch) {
                break;
            }
            pageReader.skipNextPage();
            skippedPages = true;
            remainingInBatch -= toIntExact(finishedRows);
            pageLastRowUnfinished = true;
            pageLastRowSkipped = true;
        }
        if (skippedPages) {
            updateMemoryUsage(extraRetainedBytes);
        }
        return remainingInBatch;
    }

    boolean skip(IntConsumer skipValues)
    {
        long skipCount = rowRanges.skipToRangeStart();
        if (skipCount > 0) {
            log.debug("skipCount %d, remainingPageValueCount %d", skipCount, remainingPageValueCount);
        }
        if (skipCount >= remainingPageValueCount) {
            remainingPageValueCount = 0;
            pageLastRowUnfinished = true;
            pageLastRowSkipped = true;
            return true;
        }
        if (skipCount > 0) {
            ValueCount toSkip = getNextPositions(toIntExact(skipCount));
            if (toSkip.values() == remainingPageValueCount) {
                remainingPageValueCount = 0;
                pageLastRowSkipped = true;
                return true;
            }
            skipValues.accept(toSkip.values());
            remainingPageValueCount -= toSkip.values();
        }
        return false;
    }

    ValueCount nextBatchPositions(int remainingInBatch)
    {
        ValueCount valueCount = getNextPositions(Math.min(rowRanges.getRowsLeftInCurrentRange(), remainingInBatch));
        rowRanges.advanceRange(valueCount.rows() + (pageLastRowUnfinished ? 1 : 0));
        return valueCount;
    }

    int readUnfinishedRow()
    {
        if (!hasRepetitionLevels()) {
            return 0;
        }
        int pageIndex = 0;
        while (pageIndex < remainingPageValueCount && repetitionBuffer[pageIndex] != 0) {
            pageIndex++;
        }
        return pageIndex;
    }

    /**
     * Calculates number of values up to a desired number of rows or the end of the page, whichever comes first.
     * Return two values:
     * - number of rows read fully. If the end of page is reached the number of rows is always lower by 1, since
     *   the information whether the row is finished is stored in repetition levels of the next page. In that case
     *   `pageLastRowUnfinished` is set.
     * - number of values read
     */
    private ValueCount getNextPositions(int desiredRowCount)
    {
        int valueCount = 0;
        int rowCount = 0;
        if (hasRepetitionLevels()) {
            int pageValuesIndex = pageValueCount - remainingPageValueCount;
            for (; rowCount < desiredRowCount && valueCount < remainingPageValueCount - 1; valueCount++) {
                rowCount += castToByte(repetitionBuffer[pageValuesIndex + valueCount + 1] == 0);
            }
        }
        else {
            // Every value starts a new row
            rowCount = Math.min(desiredRowCount, Math.max(remainingPageValueCount - 1, 0));
            valueCount = rowCount;
        }

        boolean pageReadUptoLastValue = rowCount != desiredRowCount;
        if (pageReadUptoLastValue) {
            valueCount++;
            pageLastRowUnfinished = true;
            pageLastRowSkipped = false;
        }
        else {
            pageLastRowUnfinished = false;
        }

        return new ValueCount(rowCount, valueCount);
    }

    void addRepetitionLevels(IntegersBuffer output, int pageValuesIndex, int valueCount)
    {
        if (!hasRepetitionLevels()) {
            return;
        }
        // Safe to share without copying: readNextPage allocates a new repetition buffer for every page
        if (valueCount == repetitionBuffer.length) {
            output.add(repetitionBuffer);
            return;
        }
        output.add(Arrays.copyOfRange(repetitionBuffer, pageValuesIndex, pageValuesIndex + valueCount));
    }

    private boolean readNextPage()
    {
        return readNextPage(() -> 0, (_, _) -> {});
    }

    boolean readNextPage(LongSupplier extraRetainedBytes, BiConsumer<ParquetEncoding, Slice> valueDecoderInitializer)
    {
        DataPage page = pageReader.readPage();
        if (page == null) {
            return false;
        }

        log.debug("readNextPage field %s, page %s, pageLastRowUnfinished %b", descriptor, page, pageLastRowUnfinished);
        if (page instanceof DataPageV1 dataPageV1) {
            Slice valueBuffer = readPageV1(dataPageV1);
            valueDecoderInitializer.accept(dataPageV1.getValueEncoding(), valueBuffer);
        }
        else if (page instanceof DataPageV2 dataPageV2) {
            Slice valueBuffer = readPageV2(dataPageV2);
            valueDecoderInitializer.accept(dataPageV2.getDataEncoding(), valueBuffer);
        }

        pageValueCount = page.getValueCount();
        if (hasRepetitionLevels()) {
            // We don't know how many values we will get in one batch so we read the whole page.
            // This makes decoding faster unless major parts of the page are skipped.
            // The buffer is allocated for every page: addRepetitionLevels hands it to the batch output without copying,
            // and the output keeps it while later pages are read, so it must not be reused across pages.
            repetitionBuffer = new int[pageValueCount];
            repetitionLevelDecoder.read(repetitionBuffer, 0, pageValueCount);
            pageReader.validateRepetitionLevels(page.getPageIndex(), repetitionBuffer);
        }
        remainingPageValueCount = pageValueCount;
        rowRanges.resetForNewPage(page.getFirstRowIndex());

        // Initializing the value decoder can decode a deferred dictionary
        updateMemoryUsage(extraRetainedBytes.getAsLong());
        return true;
    }

    private void seekInPage(int valueCount, IntConsumer skipValues)
    {
        skipValues.accept(valueCount);
        remainingPageValueCount -= valueCount;
        if (remainingPageValueCount == 0) {
            pageLastRowUnfinished = true;
            pageLastRowSkipped = true;
        }
    }

    private Slice readPageV1(DataPageV1 page)
    {
        Slice buffer = page.getSlice();
        ParquetEncoding definitionEncoding = page.getDefinitionLevelEncoding();
        ParquetEncoding repetitionEncoding = page.getRepetitionLevelEncoding();
        pageAllValuesDefined = false;

        checkArgument(maxDefinitionLevel == 0 || definitionEncoding == RLE, "Invalid definition level encoding: %s", definitionEncoding);
        checkArgument(maxRepetitionLevel == 0 || repetitionEncoding == RLE, "Invalid repetition level encoding: %s", repetitionEncoding);

        repetitionLevelDecoder = levelsDecoderProvider.create(maxRepetitionLevel);
        if (maxRepetitionLevel > 0) {
            int bufferSize = buffer.getInt(0); // We need to read the size even if there is no repetition data
            repetitionLevelDecoder.init(new SimpleSliceInputStream(buffer.slice(Integer.BYTES, bufferSize)));
            buffer = buffer.slice(bufferSize + Integer.BYTES, buffer.length() - bufferSize - Integer.BYTES);
        }

        definitionLevelDecoder = levelsDecoderProvider.create(maxDefinitionLevel);
        if (maxDefinitionLevel > 0) {
            int bufferSize = buffer.getInt(0); // We need to read the size even if there is no definition
            Slice definitionLevels = buffer.slice(Integer.BYTES, bufferSize);
            definitionLevelDecoder.init(new SimpleSliceInputStream(definitionLevels));
            if (trackAllValuesDefined) {
                pageAllValuesDefined = RleBitPackingHybridDecoder.isSingleRleRun(definitionLevels, maxDefinitionLevel, page.getValueCount());
            }
            buffer = buffer.slice(bufferSize + Integer.BYTES, buffer.length() - bufferSize - Integer.BYTES);
        }

        return buffer;
    }

    private Slice readPageV2(DataPageV2 page)
    {
        definitionLevelDecoder = levelsDecoderProvider.create(maxDefinitionLevel);
        definitionLevelDecoder.init(new SimpleSliceInputStream(page.getDefinitionLevels()));
        pageAllValuesDefined = trackAllValuesDefined
                && maxDefinitionLevel > 0
                && RleBitPackingHybridDecoder.isSingleRleRun(page.getDefinitionLevels(), maxDefinitionLevel, page.getValueCount());

        repetitionLevelDecoder = levelsDecoderProvider.create(maxRepetitionLevel);
        repetitionLevelDecoder.init(new SimpleSliceInputStream(page.getRepetitionLevels()));

        return page.getSlice();
    }

    void updateMemoryUsage(long extraRetainedBytes)
    {
        long repetitionBufferSizeInBytes = sizeOf(repetitionBuffer);
        memoryContext.setBytes(extraRetainedBytes + repetitionBufferSizeInBytes + pageReader.getRetainedPageBytes());
    }

    static final class IntegersBuffer
    {
        private final List<int[]> buffers = new ArrayList<>();

        void add(int[] buffer)
        {
            buffers.add(buffer);
        }

        int[] getMergedBuffer()
        {
            if (buffers.size() == 1) {
                return buffers.getFirst();
            }
            return Ints.concat(buffers.toArray(int[][]::new));
        }
    }

    record ValueCount(int rows, int values) {}
}
