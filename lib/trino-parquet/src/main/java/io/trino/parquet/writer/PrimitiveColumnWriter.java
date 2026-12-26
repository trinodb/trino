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
package io.trino.parquet.writer;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import io.airlift.slice.DynamicSliceOutput;
import io.trino.parquet.ParquetMetadataConverter;
import io.trino.parquet.crypto.FileEncryptionContext;
import io.trino.parquet.crypto.ModuleType;
import io.trino.parquet.writer.repdef.DefLevelWriterProvider;
import io.trino.parquet.writer.repdef.DefLevelWriterProvider.DefinitionLevelWriter;
import io.trino.parquet.writer.repdef.DefLevelWriterProviders;
import io.trino.parquet.writer.repdef.RepLevelWriterProvider;
import io.trino.parquet.writer.repdef.RepLevelWriterProvider.RepetitionLevelWriter;
import io.trino.parquet.writer.repdef.RepLevelWriterProviders;
import io.trino.parquet.writer.valuewriter.ColumnDescriptorValuesWriter;
import io.trino.parquet.writer.valuewriter.PrimitiveValueWriter;
import io.trino.plugin.base.io.ChunkedSliceOutput;
import jakarta.annotation.Nullable;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.EncodingStats;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.statistics.BinaryStatistics;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.format.ColumnMetaData;
import org.apache.parquet.format.CompressionCodec;
import org.apache.parquet.format.DataPageHeader;
import org.apache.parquet.format.DictionaryPageHeader;
import org.apache.parquet.format.PageEncodingStats;
import org.apache.parquet.format.PageHeader;
import org.apache.parquet.format.PageType;
import org.apache.parquet.internal.column.columnindex.BinaryTruncator;
import org.apache.parquet.internal.column.columnindex.ColumnIndexBuilder;
import org.apache.parquet.internal.column.columnindex.OffsetIndexBuilder;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.parquet.ParquetMetadataConverter.convertEncodingStats;
import static io.trino.parquet.ParquetMetadataConverter.getEncoding;
import static io.trino.parquet.crypto.AesCipherUtils.createModuleAAD;
import static io.trino.parquet.crypto.ModuleType.DataPage;
import static io.trino.parquet.crypto.ModuleType.DataPageHeader;
import static io.trino.parquet.crypto.ModuleType.DictionaryPage;
import static io.trino.parquet.crypto.ModuleType.DictionaryPageHeader;
import static io.trino.parquet.predicate.PredicateUtils.MAX_DICTIONARY_SIZE;
import static io.trino.parquet.writer.ParquetCompressor.getCompressor;
import static io.trino.parquet.writer.ParquetDataOutput.createDataOutput;
import static io.trino.parquet.writer.repdef.DefLevelWriterProvider.getRootDefinitionLevelWriter;
import static io.trino.parquet.writer.repdef.RepLevelWriterProvider.getRootRepetitionLevelWriter;
import static io.trino.parquet.writer.valuewriter.PrimitiveValueWriter.createStatistics;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;
import static org.apache.parquet.column.ParquetProperties.DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH;
import static org.apache.parquet.format.Util.writePageHeader;

public class PrimitiveColumnWriter
        implements ColumnWriter
{
    private static final int INSTANCE_SIZE = instanceSize(PrimitiveColumnWriter.class);
    private static final int MINIMUM_OUTPUT_BUFFER_CHUNK_SIZE = 8 * 1024;
    private static final int MAXIMUM_OUTPUT_BUFFER_CHUNK_SIZE = 2 * 1024 * 1024;
    private static final int MINIMUM_COMPRESSION_RATIO_SAMPLE_SIZE = 1024 * 1024;
    private static final int MINIMUM_DICTIONARY_COMPRESSION_RATIO_SAMPLE_SIZE = 64 * 1024;
    private static final double MAX_COMPRESSION_EXPANSION_RATIO = 1.5;
    // ParquetMetadataConverter.MAX_STATS_SIZE is 4096, we need a value which would guarantee that min and max
    // don't add up to 4096 (so less than 2048). Using 1K as that is big enough for most use cases.
    private static final int MAX_STATISTICS_LENGTH_IN_BYTES = 1024;

    private final ColumnDescriptor columnDescriptor;
    private final CompressionCodec compressionCodec;

    private final PrimitiveValueWriter primitiveValueWriter;
    private final ColumnDescriptorValuesWriter definitionLevelWriter;
    private final ColumnDescriptorValuesWriter repetitionLevelWriter;

    private boolean closed;
    private boolean getDataStreamsCalled;

    // current page stats
    private int valueCount;
    private long currentPageRowCount;
    private long columnIndexRetainedBytes;
    private long offsetIndexRetainedBytes;
    private ColumnIndexBuilder columnIndexBuilder;
    private final OffsetIndexBuilder offsetIndexBuilder;
    private int currentPageNullCounts;

    // column meta data stats
    private final Set<Encoding> encodings = new HashSet<>();
    private final Map<org.apache.parquet.format.Encoding, Integer> dataPagesWithEncoding = new HashMap<>();
    private final Map<org.apache.parquet.format.Encoding, Integer> dictionaryPagesWithEncoding = new HashMap<>();
    private final Statistics<?> columnStatistics;
    private final Optional<FoldingBloomFilter> bloomFilter;
    private final Optional<FileEncryptionContext> encryptionContext;
    private final int rowGroupOrdinal;
    private final int columnOrdinal;
    private int dataPageCount;
    private long totalCompressedSize;
    private long totalUnCompressedSize;
    private long dictionaryPageCompressedSize;
    private long dictionaryPageUncompressedSize;
    private long totalValues;

    private final int maxDefinitionLevel;

    private final ChunkedSliceOutput compressedOutputStream;

    @Nullable
    private final ParquetCompressor compressor;
    private final CompressionBuffers compressionBuffers;

    private final int pageSizeThreshold;
    private final int pageValueCountLimit;

    // Total size of compressed parquet pages
    private long pageBufferedBytes;

    PrimitiveColumnWriter(
            ColumnDescriptor columnDescriptor,
            PrimitiveValueWriter primitiveValueWriter,
            ColumnDescriptorValuesWriter definitionLevelWriter,
            ColumnDescriptorValuesWriter repetitionLevelWriter,
            CompressionCodec compressionCodec,
            CompressionBuffers compressionBuffers,
            int pageSizeThreshold,
            int pageValueCountLimit,
            boolean pageIndexEnabled,
            Optional<FoldingBloomFilter> bloomFilter,
            Optional<FileEncryptionContext> encryptionContext,
            int rowGroupOrdinal,
            int columnOrdinal)
    {
        this.columnDescriptor = requireNonNull(columnDescriptor, "columnDescriptor is null");
        this.maxDefinitionLevel = columnDescriptor.getMaxDefinitionLevel();
        this.definitionLevelWriter = requireNonNull(definitionLevelWriter, "definitionLevelWriter is null");
        this.repetitionLevelWriter = requireNonNull(repetitionLevelWriter, "repetitionLevelWriter is null");
        this.primitiveValueWriter = requireNonNull(primitiveValueWriter, "primitiveValueWriter is null");
        this.compressionCodec = requireNonNull(compressionCodec, "compressionCodec is null");
        this.compressor = getCompressor(compressionCodec);
        this.compressionBuffers = requireNonNull(compressionBuffers, "compressionBuffers is null");
        this.pageSizeThreshold = pageSizeThreshold;
        this.pageValueCountLimit = pageValueCountLimit;
        this.columnStatistics = createStatistics(columnDescriptor.getPrimitiveType());
        this.offsetIndexBuilder = pageIndexEnabled ? OffsetIndexBuilder.getBuilder() : OffsetIndexBuilder.getNoOpBuilder();
        this.columnIndexBuilder = pageIndexEnabled && ParquetMetadataConverter.isMinMaxStatsSupported(columnStatistics.type())
                ? ColumnIndexBuilder.getBuilder(columnStatistics.type(), DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH)
                : ColumnIndexBuilder.getNoOpBuilder();
        this.compressedOutputStream = new ChunkedSliceOutput(MINIMUM_OUTPUT_BUFFER_CHUNK_SIZE, MAXIMUM_OUTPUT_BUFFER_CHUNK_SIZE);
        this.bloomFilter = requireNonNull(bloomFilter, "bloomFilter is null");
        this.encryptionContext = requireNonNull(encryptionContext, "encryptionContext is null");
        this.rowGroupOrdinal = rowGroupOrdinal;
        this.columnOrdinal = columnOrdinal;
    }

    @Override
    public void writeBlock(ColumnChunk columnChunk)
            throws IOException
    {
        checkState(!closed);
        // write values
        primitiveValueWriter.write(columnChunk.getBlock());

        List<DefLevelWriterProvider> defLevelWriterProviders = ImmutableList.<DefLevelWriterProvider>builder()
                .addAll(columnChunk.getDefLevelWriterProviders())
                .add(DefLevelWriterProviders.of(columnChunk.getBlock(), maxDefinitionLevel))
                .build();
        DefinitionLevelWriter rootDefinitionLevelWriter = getRootDefinitionLevelWriter(defLevelWriterProviders, definitionLevelWriter);

        DefLevelWriterProvider.ValuesCount valuesCount = rootDefinitionLevelWriter.writeDefinitionLevels();
        currentPageNullCounts += valuesCount.totalValuesCount() - valuesCount.maxDefinitionLevelValuesCount();
        currentPageRowCount += columnChunk.getRowCount();
        valueCount += valuesCount.totalValuesCount();

        if (columnDescriptor.getMaxRepetitionLevel() > 0) {
            // write repetition levels for nested types
            List<RepLevelWriterProvider> repLevelWriterProviders = ImmutableList.<RepLevelWriterProvider>builder()
                    .addAll(columnChunk.getRepLevelWriterProviders())
                    .add(RepLevelWriterProviders.of(columnChunk.getBlock()))
                    .build();
            RepetitionLevelWriter rootRepetitionLevelWriter = getRootRepetitionLevelWriter(repLevelWriterProviders, repetitionLevelWriter);
            rootRepetitionLevelWriter.writeRepetitionLevels(0);
        }

        long currentPageBufferedBytes = getCurrentPageBufferedBytes();
        if (valueCount >= pageValueCountLimit || currentPageBufferedBytes >= pageSizeThreshold) {
            flushCurrentPageToBuffer();
        }
    }

    @Override
    public void close()
    {
        closed = true;
    }

    @Override
    public List<BufferData> getBuffer()
            throws IOException
    {
        checkState(closed);
        DataStreams dataStreams = getDataStreams();
        ColumnMetaData columnMetaData = getColumnMetaData();

        EncodingStats stats = convertEncodingStats(columnMetaData.getEncoding_stats());
        boolean isOnlyDictionaryEncodingPages = stats.hasDictionaryPages() && !stats.hasNonDictionaryEncodedPages();
        boolean dropBloomFilter = isOnlyDictionaryEncodingPages && dataStreams.dictionaryValueCount() <= MAX_DICTIONARY_SIZE;

        return ImmutableList.of(new BufferData(
                dataStreams.data(),
                dataStreams.dictionaryPageSize(),
                dropBloomFilter ? Optional.empty() : bloomFilter.map(FoldingBloomFilter::fold),
                columnMetaData,
                Optional.ofNullable(columnIndexBuilder.build()).map(ParquetMetadataConverter::toParquetColumnIndex),
                offsetIndexBuilder));
    }

    // Returns ColumnMetaData that offset is invalid
    private ColumnMetaData getColumnMetaData()
    {
        checkState(getDataStreamsCalled);

        ColumnMetaData columnMetaData = new ColumnMetaData(
                ParquetTypeConverter.getType(columnDescriptor.getPrimitiveType().getPrimitiveTypeName()),
                encodings.stream().map(ParquetMetadataConverter::getEncoding).collect(toImmutableList()),
                ImmutableList.copyOf(columnDescriptor.getPath()),
                compressionCodec,
                totalValues,
                totalUnCompressedSize,
                totalCompressedSize,
                -1);
        columnMetaData.setStatistics(ParquetMetadataConverter.toParquetStatistics(columnStatistics, MAX_STATISTICS_LENGTH_IN_BYTES));
        ImmutableList.Builder<PageEncodingStats> pageEncodingStats = ImmutableList.builder();
        dataPagesWithEncoding.entrySet().stream()
                .map(encodingAndCount -> new PageEncodingStats(PageType.DATA_PAGE, encodingAndCount.getKey(), encodingAndCount.getValue()))
                .forEach(pageEncodingStats::add);
        dictionaryPagesWithEncoding.entrySet().stream()
                .map(encodingAndCount -> new PageEncodingStats(PageType.DICTIONARY_PAGE, encodingAndCount.getKey(), encodingAndCount.getValue()))
                .forEach(pageEncodingStats::add);
        columnMetaData.setEncoding_stats(pageEncodingStats.build());
        return columnMetaData;
    }

    // page header
    // repetition levels
    // definition levels
    // data
    private void flushCurrentPageToBuffer()
            throws IOException
    {
        BytesInput bytesInput = BytesInput.concat(
                repetitionLevelWriter.getBytes(),
                definitionLevelWriter.getBytes(),
                primitiveValueWriter.getBytes());
        int uncompressedSize = toIntExact(bytesInput.size());
        ParquetDataOutput pageData = compressor != null
                ? compress(bytesInput)
                : createDataOutput(bytesInput);
        if (encryptionContext.isPresent()) {
            pageData = encrypt(pageData, createModuleAAD(encryptionContext.get().getFileAad(), DataPage, rowGroupOrdinal, columnOrdinal, dataPageCount));
        }
        int compressedSize = pageData.size();

        int writtenBytesSoFar = compressedOutputStream.size();
        PageHeader header = dataPageV1Header(
                uncompressedSize,
                compressedSize,
                valueCount,
                repetitionLevelWriter.getEncoding(),
                definitionLevelWriter.getEncoding(),
                primitiveValueWriter.getEncoding());
        writeHeader(header, compressedOutputStream, DataPageHeader, dataPageCount);
        int pageHeaderSize = compressedOutputStream.size() - writtenBytesSoFar;
        dataPageCount++;

        dataPagesWithEncoding.merge(getEncoding(primitiveValueWriter.getEncoding()), 1, Integer::sum);

        // update total stats
        totalUnCompressedSize += pageHeaderSize + uncompressedSize;
        int pageCompressedSize = pageHeaderSize + compressedSize;
        totalCompressedSize += pageCompressedSize;
        totalValues += valueCount;

        pageData.writeData(compressedOutputStream);
        pageBufferedBytes += pageCompressedSize;

        // Add encoding should be called after ValuesWriter#getBytes() and before ValuesWriter#reset()
        encodings.add(repetitionLevelWriter.getEncoding());
        encodings.add(definitionLevelWriter.getEncoding());
        encodings.add(primitiveValueWriter.getEncoding());

        Statistics<?> statistics = primitiveValueWriter.resetAndGetStatistics();
        statistics.incrementNumNulls(currentPageNullCounts);
        columnStatistics.mergeStatistics(statistics);
        if (offsetIndexBuilder != OffsetIndexBuilder.getNoOpBuilder()) {
            offsetIndexBuilder.add(pageCompressedSize, currentPageRowCount);
            // Compressed size, page offset and first row index.
            offsetIndexRetainedBytes += Integer.BYTES + 2 * Long.BYTES;
            addColumnIndexPage(statistics);
        }
        currentPageRowCount = 0;

        // reset page stats
        valueCount = 0;
        currentPageNullCounts = 0;

        repetitionLevelWriter.reset();
        definitionLevelWriter.reset();
    }

    private void addColumnIndexPage(Statistics<?> statistics)
    {
        if (columnIndexBuilder == ColumnIndexBuilder.getNoOpBuilder()) {
            return;
        }

        long boundsSize = 0;
        if (statistics.hasNonNullValue()) {
            boundsSize = 2 * Long.BYTES;
            if (statistics instanceof BinaryStatistics binary) {
                BinaryTruncator truncator = BinaryTruncator.getTruncator(statistics.type());
                boundsSize = (long) truncator.truncateMin(binary.genericGetMin(), DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH).length() +
                        truncator.truncateMax(binary.genericGetMax(), DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH).length();
            }
        }
        if (boundsSize > ParquetMetadataConverter.MAX_STATS_SIZE) {
            columnIndexBuilder = ColumnIndexBuilder.getNoOpBuilder();
            columnIndexRetainedBytes = 0;
            return;
        }
        columnIndexBuilder.add(statistics);
        // Allow for the null flag, page index, null count and optional NaN count.
        columnIndexRetainedBytes += boundsSize + Byte.BYTES + Integer.BYTES + 2 * Long.BYTES;
    }

    private DataStreams getDataStreams()
            throws IOException
    {
        ImmutableList.Builder<ParquetDataOutput> outputs = ImmutableList.builder();
        if (valueCount > 0) {
            flushCurrentPageToBuffer();
        }
        // write dict page if possible
        DictionaryPage dictionaryPage = primitiveValueWriter.toDictPageAndClose();
        OptionalInt dictionaryPageSize = OptionalInt.empty();
        int dictionaryValueCount = 0;
        if (dictionaryPage != null) {
            dictionaryValueCount = dictionaryPage.getDictionarySize();
            int uncompressedSize = dictionaryPage.getUncompressedSize();
            BytesInput dictionaryBytes = dictionaryPage.getBytes();
            ParquetDataOutput pageData;
            if (compressor != null) {
                // the dictionary page is written after the pages of the other columns, by which time the shared
                // compression buffers have been reused, so the compressed dictionary is copied out
                ParquetDataOutput compressedDictionary = compress(dictionaryBytes);
                DynamicSliceOutput dictionaryData = new DynamicSliceOutput(compressedDictionary.size());
                compressedDictionary.writeData(dictionaryData);
                pageData = createDataOutput(dictionaryData.slice());
            }
            else {
                pageData = createDataOutput(dictionaryBytes);
            }
            if (encryptionContext.isPresent()) {
                pageData = encrypt(pageData, createModuleAAD(encryptionContext.get().getFileAad(), DictionaryPage, rowGroupOrdinal, columnOrdinal, -1));
            }
            int compressedSize = pageData.size();

            ByteArrayOutputStream dictStream = new ByteArrayOutputStream();
            PageHeader header = dictionaryPageHeader(
                    uncompressedSize,
                    compressedSize,
                    dictionaryPage.getDictionarySize(),
                    dictionaryPage.getEncoding());
            writeHeader(header, dictStream, DictionaryPageHeader, -1);
            ParquetDataOutput pageHeader = createDataOutput(dictStream);
            outputs.add(pageHeader);
            outputs.add(pageData);
            dictionaryPageCompressedSize = pageHeader.size() + compressedSize;
            dictionaryPageUncompressedSize = pageHeader.size() + uncompressedSize;
            totalCompressedSize += dictionaryPageCompressedSize;
            totalUnCompressedSize += dictionaryPageUncompressedSize;
            dictionaryPagesWithEncoding.merge(getEncoding(dictionaryPage.getEncoding()), 1, Integer::sum);
            dictionaryPageSize = OptionalInt.of(pageHeader.size() + compressedSize);

            primitiveValueWriter.resetDictionary();
        }
        getDataStreamsCalled = true;

        outputs.add(createDataOutput(compressedOutputStream));
        return new DataStreams(outputs.build(), dictionaryPageSize, dictionaryValueCount);
    }

    private void writeHeader(PageHeader header, OutputStream output, ModuleType headerType, int pageOrdinal)
            throws IOException
    {
        if (encryptionContext.isPresent()) {
            writePageHeader(header, output, encryptionContext.get().getEncryptor(), createModuleAAD(encryptionContext.get().getFileAad(), headerType, rowGroupOrdinal, columnOrdinal, pageOrdinal));
        }
        else {
            writePageHeader(header, output);
        }
    }

    private ParquetDataOutput encrypt(ParquetDataOutput data, byte[] aad)
    {
        byte[] plaintext = new byte[data.size()];
        data.writeData(wrappedBuffer(plaintext).getOutput());
        return createDataOutput(wrappedBuffer(encryptionContext.orElseThrow().getEncryptor().encrypt(plaintext, aad)));
    }

    private ParquetDataOutput compress(BytesInput bytesInput)
            throws IOException
    {
        return compressor.compress(bytesInput.toByteBuffer(compressionBuffers, _ -> {}), compressionBuffers);
    }

    @Override
    public long getEstimatedBufferedBytes(CompressionStats compressionStats)
    {
        long pendingDataPageSize = definitionLevelWriter.getBufferedSize() +
                repetitionLevelWriter.getBufferedSize() +
                primitiveValueWriter.getEstimatedDataPageSize();
        long pendingDictionaryPageSize = primitiveValueWriter.getEstimatedDictionaryPageSize();
        return pageBufferedBytes +
                estimateCompressedSize(
                        pendingDataPageSize,
                        totalCompressedSize - dictionaryPageCompressedSize,
                        totalUnCompressedSize - dictionaryPageUncompressedSize,
                        compressionStats.dataPageCompressedSize(),
                        compressionStats.dataPageUncompressedSize(),
                        MINIMUM_COMPRESSION_RATIO_SAMPLE_SIZE) +
                estimateCompressedSize(
                        pendingDictionaryPageSize,
                        dictionaryPageCompressedSize,
                        dictionaryPageUncompressedSize,
                        compressionStats.dictionaryPageCompressedSize(),
                        compressionStats.dictionaryPageUncompressedSize(),
                        MINIMUM_DICTIONARY_COMPRESSION_RATIO_SAMPLE_SIZE);
    }

    @Override
    public CompressionStats getCompressionStats()
    {
        return new CompressionStats(
                totalCompressedSize - dictionaryPageCompressedSize,
                totalUnCompressedSize - dictionaryPageUncompressedSize,
                dictionaryPageCompressedSize,
                dictionaryPageUncompressedSize);
    }

    @Override
    public long getRetainedBytes()
    {
        return INSTANCE_SIZE +
                columnIndexRetainedBytes +
                offsetIndexRetainedBytes +
                compressedOutputStream.getRetainedSize() +
                primitiveValueWriter.getAllocatedSize() +
                definitionLevelWriter.getAllocatedSize() +
                repetitionLevelWriter.getAllocatedSize();
    }

    private long getCurrentPageBufferedBytes()
    {
        return definitionLevelWriter.getBufferedSize() +
                repetitionLevelWriter.getBufferedSize() +
                primitiveValueWriter.getBufferedSize();
    }

    private static long estimateCompressedSize(
            long uncompressedSize,
            long currentCompressedSize,
            long currentUncompressedSize,
            long aggregateCompressedSize,
            long aggregateUncompressedSize,
            long minimumSampleSize)
    {
        // If the current write has a reasonable compression sample size, use the compression ratio from the current
        // writer, otherwise use the compression stats from other columns in this file. Also, verify the overall
        // compression stats has a reasonable compression sample size before use.
        if (currentUncompressedSize >= minimumSampleSize || aggregateUncompressedSize < minimumSampleSize) {
            return estimateCompressedSize(uncompressedSize, currentCompressedSize, currentUncompressedSize);
        }
        return estimateCompressedSize(uncompressedSize, aggregateCompressedSize, aggregateUncompressedSize);
    }

    @VisibleForTesting
    static long estimateCompressedSize(long uncompressedSize, long totalCompressedSize, long totalUnCompressedSize)
    {
        if (uncompressedSize == 0 || totalUnCompressedSize == 0) {
            return uncompressedSize;
        }
        double compressionRatio = Math.min((double) totalCompressedSize / totalUnCompressedSize, MAX_COMPRESSION_EXPANSION_RATIO);
        double estimatedSize = Math.ceil(uncompressedSize * compressionRatio);
        if (estimatedSize >= Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        return (long) estimatedSize;
    }

    private static PageHeader dataPageV1Header(
            int uncompressedSize,
            int compressedSize,
            int valueCount,
            org.apache.parquet.column.Encoding rlEncoding,
            org.apache.parquet.column.Encoding dlEncoding,
            org.apache.parquet.column.Encoding valuesEncoding)
    {
        PageHeader header = new PageHeader(PageType.DATA_PAGE, uncompressedSize, compressedSize);
        header.setData_page_header(new DataPageHeader(
                valueCount,
                getEncoding(valuesEncoding),
                getEncoding(dlEncoding),
                getEncoding(rlEncoding)));
        return header;
    }

    private static PageHeader dictionaryPageHeader(
            int uncompressedSize,
            int compressedSize,
            int valueCount,
            org.apache.parquet.column.Encoding valuesEncoding)
    {
        PageHeader header = new PageHeader(PageType.DICTIONARY_PAGE, uncompressedSize, compressedSize);
        header.setDictionary_page_header(new DictionaryPageHeader(valueCount, getEncoding(valuesEncoding)));
        return header;
    }

    private record DataStreams(List<ParquetDataOutput> data, OptionalInt dictionaryPageSize, int dictionaryValueCount) {}
}
