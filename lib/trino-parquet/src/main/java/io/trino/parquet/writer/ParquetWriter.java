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
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.OutputStreamSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.parquet.Column;
import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.ParquetWriteValidation;
import io.trino.parquet.ParquetWriteValidation.ParquetWriteValidationBuilder;
import io.trino.parquet.crypto.FileDecryptionProperties;
import io.trino.parquet.crypto.FileEncryptionContext;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.FileMetadata;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.reader.MetadataReader;
import io.trino.parquet.reader.ParquetReader;
import io.trino.parquet.reader.RowGroupInfo;
import io.trino.parquet.reader.TrinoColumnIndexStore;
import io.trino.parquet.writer.ColumnWriter.BufferData;
import io.trino.parquet.writer.ColumnWriter.CompressionStats;
import io.trino.spi.Page;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.values.bloomfilter.BloomFilter;
import org.apache.parquet.format.BloomFilterAlgorithm;
import org.apache.parquet.format.BloomFilterCompression;
import org.apache.parquet.format.BloomFilterHash;
import org.apache.parquet.format.BloomFilterHeader;
import org.apache.parquet.format.ColumnCryptoMetaData;
import org.apache.parquet.format.ColumnMetaData;
import org.apache.parquet.format.ColumnOrder;
import org.apache.parquet.format.CompressionCodec;
import org.apache.parquet.format.EncryptionWithFooterKey;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.KeyValue;
import org.apache.parquet.format.RowGroup;
import org.apache.parquet.format.SplitBlockAlgorithm;
import org.apache.parquet.format.TypeDefinedOrder;
import org.apache.parquet.format.Uncompressed;
import org.apache.parquet.format.Util;
import org.apache.parquet.format.XxHash;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.schema.MessageType;
import org.joda.time.DateTimeZone;

import java.io.Closeable;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.Consumer;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.slice.SizeOf.SIZE_OF_INT;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.ParquetMetadataConverter.toParquetOffsetIndex;
import static io.trino.parquet.ParquetReaderUtils.toShortExact;
import static io.trino.parquet.ParquetTypeUtils.constructField;
import static io.trino.parquet.ParquetTypeUtils.getColumnIO;
import static io.trino.parquet.ParquetTypeUtils.getDescriptors;
import static io.trino.parquet.ParquetTypeUtils.lookupColumnByName;
import static io.trino.parquet.crypto.AesCipherUtils.createFooterAAD;
import static io.trino.parquet.crypto.AesCipherUtils.createModuleAAD;
import static io.trino.parquet.crypto.ModuleType.BloomFilterBitset;
import static io.trino.parquet.crypto.ModuleType.BloomFilterHeader;
import static io.trino.parquet.crypto.ModuleType.ColumnIndex;
import static io.trino.parquet.crypto.ModuleType.OffsetIndex;
import static io.trino.parquet.metadata.PrunedBlockMetadata.createPrunedColumnsMetadata;
import static io.trino.parquet.writer.ParquetDataOutput.createDataOutput;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;

public class ParquetWriter
        implements Closeable
{
    private static final int INSTANCE_SIZE = instanceSize(ParquetWriter.class);
    public static final List<Type> SUPPORTED_BLOOM_FILTER_TYPES = ImmutableList.of(BIGINT, DOUBLE, INTEGER, REAL, UUID, VARBINARY, VARCHAR);

    private final OutputStreamSliceOutput outputStream;
    private final ParquetWriterOptions writerOption;
    private final MessageType messageType;
    private final int chunkMaxBytes;
    private final Map<List<String>, Type> primitiveTypes;
    private final CompressionCodec compressionCodec;
    private final CompressionBuffers compressionBuffers = new CompressionBuffers();
    private final Optional<DateTimeZone> parquetTimeZone;
    private final FileFooter fileFooter;
    private final ImmutableList.Builder<List<Optional<BloomFilter>>> bloomFilterGroups = ImmutableList.builder();
    private final Optional<ParquetWriteValidationBuilder> validationBuilder;
    private final Optional<FileEncryptionContext> encryptionContext;
    private final Slice magic;

    private List<ColumnWriter> columnWriters;
    private final List<PageIndexes> pageIndexes = new ArrayList<>();
    private long pageIndexRetainedBytes;
    private long bufferedPageIndexBytes;
    private int rowGroupCount;
    private int rows;
    private long estimatedBufferedBytes;
    // the page sink asks for the retained size before and after every page, and walking all column writers each time is costly
    private long retainedBytes;
    private CompressionStats previousCompressionStats = CompressionStats.EMPTY;
    private OptionalInt footerReadSize = OptionalInt.empty();
    private boolean closed;
    private boolean writeHeader;
    @Nullable
    private FileMetaData fileMetaData;

    public static final Slice MAGIC = wrappedBuffer("PAR1".getBytes(US_ASCII));
    public static final Slice ENCRYPTED_MAGIC = wrappedBuffer("PARE".getBytes(US_ASCII));

    public ParquetWriter(
            OutputStream outputStream,
            MessageType messageType,
            Map<List<String>, Type> primitiveTypes,
            ParquetWriterOptions writerOption,
            CompressionCodec compressionCodec,
            String trinoVersion,
            Optional<DateTimeZone> parquetTimeZone,
            Optional<ParquetWriteValidationBuilder> validationBuilder)
    {
        this.validationBuilder = requireNonNull(validationBuilder, "validationBuilder is null");
        this.outputStream = new OutputStreamSliceOutput(requireNonNull(outputStream, "outputStream is null"));
        this.messageType = requireNonNull(messageType, "messageType is null");
        this.primitiveTypes = requireNonNull(primitiveTypes, "primitiveTypes is null");
        this.writerOption = requireNonNull(writerOption, "writerOption is null");
        this.compressionCodec = requireNonNull(compressionCodec, "compressionCodec is null");
        this.parquetTimeZone = requireNonNull(parquetTimeZone, "parquetTimeZone is null");
        String createdBy = formatCreatedBy(requireNonNull(trinoVersion, "trinoVersion is null"));
        this.fileFooter = new FileFooter(messageType, createdBy, parquetTimeZone);
        this.encryptionContext = writerOption.getFileEncryptionProperties().map(FileEncryptionContext::new);
        this.magic = encryptionContext.isPresent() ? ENCRYPTED_MAGIC : MAGIC;

        recordValidation(validation -> validation.setTimeZone(parquetTimeZone.map(DateTimeZone::getID)));
        recordValidation(validation -> validation.setColumns(messageType.getColumns()));
        recordValidation(validation -> validation.setCreatedBy(createdBy));
        initColumnWriters();
        this.chunkMaxBytes = max(1, writerOption.getMaxRowGroupSize() / 2);
        updateRetainedBytes();
    }

    public long getEstimatedWrittenBytes()
    {
        return outputStream.longSize() + estimatedBufferedBytes + bufferedPageIndexBytes;
    }

    public long getRetainedBytes()
    {
        return retainedBytes;
    }

    public void write(Page page)
            throws IOException
    {
        requireNonNull(page, "page is null");
        checkState(!closed, "writer is closed");
        if (page.getPositionCount() == 0) {
            return;
        }

        checkArgument(page.getChannelCount() == columnWriters.size());

        recordValidation(validation -> validation.addPage(page));

        int writeOffset = 0;
        while (writeOffset < page.getPositionCount()) {
            Page chunk = page.getRegion(writeOffset, min(page.getPositionCount() - writeOffset, min(writerOption.getBatchSize(), writerOption.getMaxRowGroupRowCount() - rows)));

            // avoid chunk with huge logical size
            while (chunk.getPositionCount() > 1 && chunk.getSizeInBytes() > chunkMaxBytes) {
                chunk = page.getRegion(writeOffset, chunk.getPositionCount() / 2);
            }

            writeOffset += chunk.getPositionCount();
            writeChunk(chunk);
        }
        updateRetainedBytes();
    }

    private void writeChunk(Page page)
            throws IOException
    {
        for (int channel = 0; channel < page.getChannelCount(); channel++) {
            ColumnWriter writer = columnWriters.get(channel);
            writer.writeBlock(new ColumnChunk(page.getBlock(channel)));
        }
        rows += page.getPositionCount();
        updateEstimatedBufferedBytes();

        if (estimatedBufferedBytes >= writerOption.getMaxRowGroupSize() || rows >= writerOption.getMaxRowGroupRowCount()) {
            columnWriters.forEach(ColumnWriter::close);
            flush();
            initColumnWriters();
            rows = 0;
            updateEstimatedBufferedBytes();
        }
    }

    @Override
    public void close()
            throws IOException
    {
        if (closed) {
            return;
        }
        closed = true;

        try (outputStream) {
            columnWriters.forEach(ColumnWriter::close);
            flush();
            columnWriters = ImmutableList.of();
            compressionBuffers.clear();
            fileMetaData = fileFooter.createFileMetadata();
            writePageIndexes();
            writeBloomFilters(fileMetaData.getRow_groups(), bloomFilterGroups.build());
            writeFooter();
        }
        estimatedBufferedBytes = 0;
        updateRetainedBytes();
    }

    public void validate(ParquetDataSource input)
            throws ParquetCorruptionException
    {
        checkState(validationBuilder.isPresent(), "validation is not enabled");
        ParquetWriteValidation writeValidation = validationBuilder.get().build();
        try {
            checkState(footerReadSize.isPresent(), "footer has not been written");
            Optional<FileDecryptionProperties> decryptionProperties = writerOption.getFileEncryptionProperties().map(properties -> {
                FileDecryptionProperties.Builder builder = FileDecryptionProperties.builder()
                        .withFooterKey(properties.footerKey());
                properties.aadPrefix().ifPresent(builder::withAadPrefix);
                return builder.build();
            });
            ParquetMetadata parquetMetadata = MetadataReader.readFooter(input, DataSize.ofBytes(footerReadSize.orElseThrow()), Optional.empty(), Optional.of(writeValidation), decryptionProperties);
            try (ParquetReader parquetReader = createParquetReader(input, parquetMetadata, writeValidation)) {
                for (SourcePage page = parquetReader.nextPage(); page != null; page = parquetReader.nextPage()) {
                    // fully load the page
                    page.getPage();
                }
            }
        }
        catch (IOException | UncheckedIOException e) {
            Throwable cause = e instanceof UncheckedIOException ioException ? ioException.getCause() : e;
            if (cause instanceof ParquetCorruptionException pce) {
                throw pce;
            }
            throw new ParquetCorruptionException(input.getId(), "Validation failed with exception %s", e);
        }
    }

    public FileMetaData getFileMetaData()
    {
        checkState(closed, "fileMetaData is available only after writer is closed");
        return requireNonNull(fileMetaData, "fileMetaData is null");
    }

    private ParquetReader createParquetReader(ParquetDataSource input, ParquetMetadata parquetMetadata, ParquetWriteValidation writeValidation)
            throws IOException
    {
        FileMetadata fileMetaData = parquetMetadata.getFileMetaData();
        MessageColumnIO messageColumnIO = getColumnIO(fileMetaData.getSchema(), fileMetaData.getSchema());
        ImmutableList.Builder<Column> columnFields = ImmutableList.builder();
        for (int i = 0; i < writeValidation.getTypes().size(); i++) {
            columnFields.add(new Column(
                    messageColumnIO.getName(),
                    constructField(
                            writeValidation.getTypes().get(i),
                            lookupColumnByName(messageColumnIO, writeValidation.getColumnNames().get(i)))
                            .orElseThrow()));
        }
        Map<List<String>, ColumnDescriptor> descriptorsByPath = getDescriptors(fileMetaData.getSchema(), fileMetaData.getSchema());
        Set<ColumnPath> columnsRead = descriptorsByPath.values().stream()
                .map(descriptor -> ColumnPath.get(descriptor.getPath()))
                .collect(toImmutableSet());
        long nextStart = 0;
        ImmutableList.Builder<RowGroupInfo> rowGroupInfoBuilder = ImmutableList.builder();
        for (BlockMetadata block : parquetMetadata.getBlocks()) {
            rowGroupInfoBuilder.add(new RowGroupInfo(
                    createPrunedColumnsMetadata(block, input.getId(), descriptorsByPath),
                    nextStart,
                    Optional.of(new TrinoColumnIndexStore(input, block, columnsRead, ImmutableSet.of(), parquetMetadata.getDecryptionContext()))));
            nextStart += block.rowCount();
        }
        return new ParquetReader(
                Optional.ofNullable(fileMetaData.getCreatedBy()),
                columnFields.build(),
                false,
                rowGroupInfoBuilder.build(),
                input,
                parquetTimeZone.orElseThrow(),
                newSimpleAggregatedMemoryContext(),
                ParquetReaderOptions.defaultOptions(),
                exception -> {
                    if (exception instanceof IOException ioException) {
                        return new UncheckedIOException(ioException);
                    }
                    throwIfUnchecked(exception);
                    return new RuntimeException(exception);
                },
                ImmutableList.of(),
                Optional.of(writeValidation),
                parquetMetadata.getDecryptionContext());
    }

    private void recordValidation(Consumer<ParquetWriteValidationBuilder> task)
    {
        validationBuilder.ifPresent(task);
    }

    // Parquet File Layout:
    //
    // MAGIC
    // variable: Data
    // variable: Metadata
    // 4 bytes: MetadataLength
    // MAGIC
    private void flush()
            throws IOException
    {
        // write header
        if (!writeHeader) {
            createDataOutput(magic).writeData(outputStream);
            writeHeader = true;
        }

        // get all data in buffer
        ImmutableList.Builder<BufferData> builder = ImmutableList.builder();
        for (ColumnWriter columnWriter : columnWriters) {
            columnWriter.getBuffer().forEach(builder::add);
        }
        List<BufferData> bufferDataList = builder.build();

        if (rows == 0) {
            // Avoid writing empty row groups as these are ignored by the reader
            verify(
                    bufferDataList.stream()
                            .flatMap(bufferData -> bufferData.getData().stream())
                            .allMatch(dataOutput -> dataOutput.size() == 0),
                    "Buffer should be empty when there are no rows");
            return;
        }

        // update stats
        long currentOffset = outputStream.longSize();
        ImmutableList.Builder<ColumnMetaData> columnMetaDataBuilder = ImmutableList.builder();
        for (BufferData bufferData : bufferDataList) {
            ColumnMetaData columnMetaData = bufferData.getMetaData();
            OptionalInt dictionaryPageSize = bufferData.getDictionaryPageSize();
            if (dictionaryPageSize.isPresent()) {
                columnMetaData.setDictionary_page_offset(currentOffset);
            }
            columnMetaData.setData_page_offset(currentOffset + dictionaryPageSize.orElse(0));
            columnMetaDataBuilder.add(columnMetaData);
            currentOffset += columnMetaData.getTotal_compressed_size();
        }
        CompressionStats compressionStats = columnWriters.stream()
                .map(ColumnWriter::getCompressionStats)
                .reduce(CompressionStats.EMPTY, CompressionStats::add);
        RowGroup rowGroup = updateRowGroups(columnMetaDataBuilder.build(), outputStream.longSize(), compressionStats);

        // flush pages
        for (BufferData bufferData : bufferDataList) {
            bufferData.getData()
                    .forEach(data -> data.writeData(outputStream));
        }

        if (writerOption.isPageIndexEnabled()) {
            for (int i = 0; i < bufferDataList.size(); i++) {
                BufferData bufferData = bufferDataList.get(i);
                Slice columnIndex = Slices.EMPTY_SLICE;
                if (bufferData.getColumnIndex().isPresent()) {
                    columnIndex = serializeColumnIndex(bufferData.getColumnIndex().orElseThrow(), rowGroup.getOrdinal(), i);
                }
                Slice offsetIndex = serializeOffsetIndex(toParquetOffsetIndex(bufferData.getOffsetIndexBuilder().build(bufferData.getMetaData().getData_page_offset())), rowGroup.getOrdinal(), i);
                PageIndexes indexes = new PageIndexes(rowGroup.getColumns().get(i), columnIndex, offsetIndex);
                pageIndexes.add(indexes);
                pageIndexRetainedBytes += indexes.retainedSize();
                bufferedPageIndexBytes += (long) columnIndex.length() + offsetIndex.length();
            }
        }

        bloomFilterGroups.add(bufferDataList.stream().map(BufferData::getBloomFilter).collect(toImmutableList()));
    }

    private void writeFooter()
            throws IOException
    {
        checkState(closed);
        Slice footer = serializeFooter(fileMetaData, encryptionContext);
        recordValidation(validation -> validation.setRowGroups(fileMetaData.getRow_groups()));
        createDataOutput(footer).writeData(outputStream);

        Slice footerSize = Slices.allocate(SIZE_OF_INT);
        footerSize.setInt(0, footer.length());
        createDataOutput(footerSize).writeData(outputStream);

        createDataOutput(magic).writeData(outputStream);
        footerReadSize = OptionalInt.of(footer.length() + SIZE_OF_INT + magic.length());
    }

    private void writePageIndexes()
    {
        for (PageIndexes indexes : pageIndexes) {
            if (indexes.columnIndex().length() > 0) {
                indexes.chunk().setColumn_index_offset(outputStream.longSize());
                indexes.chunk().setColumn_index_length(indexes.columnIndex().length());
                outputStream.writeBytes(indexes.columnIndex());
            }
        }
        for (PageIndexes indexes : pageIndexes) {
            indexes.chunk().setOffset_index_offset(outputStream.longSize());
            indexes.chunk().setOffset_index_length(indexes.offsetIndex().length());
            outputStream.writeBytes(indexes.offsetIndex());
        }
        pageIndexes.clear();
        pageIndexRetainedBytes = 0;
        bufferedPageIndexBytes = 0;
    }

    private void writeBloomFilters(List<RowGroup> rowGroups, List<List<Optional<BloomFilter>>> rowGroupBloomFilters)
    {
        checkArgument(rowGroups.size() == rowGroupBloomFilters.size(), "Row groups size %s should match row group Bloom filter size %s", rowGroups.size(), rowGroupBloomFilters.size());
        for (int group = 0; group < rowGroups.size(); group++) {
            List<org.apache.parquet.format.ColumnChunk> columns = rowGroups.get(group).getColumns();
            List<Optional<BloomFilter>> bloomFilters = rowGroupBloomFilters.get(group);
            for (int i = 0; i < columns.size(); i++) {
                if (bloomFilters.get(i).isEmpty()) {
                    continue;
                }

                BloomFilter bloomFilter = bloomFilters.get(i).orElseThrow();
                long bloomFilterOffset = outputStream.longSize();
                BloomFilterHeader bloomFilterHeader = new BloomFilterHeader(
                        bloomFilter.getBitsetSize(),
                        BloomFilterAlgorithm.BLOCK(new SplitBlockAlgorithm()),
                        BloomFilterHash.XXHASH(new XxHash()),
                        BloomFilterCompression.UNCOMPRESSED(new Uncompressed()));
                try {
                    writeBloomFilter(bloomFilter, bloomFilterHeader, group, i);
                    columns.get(i).getMeta_data().setBloom_filter_offset(bloomFilterOffset);
                    columns.get(i).getMeta_data().setBloom_filter_length(toIntExact(outputStream.longSize() - bloomFilterOffset));
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }
    }

    private void writeBloomFilter(BloomFilter bloomFilter, BloomFilterHeader bloomFilterHeader, int rowGroupOrdinal, int columnOrdinal)
            throws IOException
    {
        if (encryptionContext.isPresent()) {
            FileEncryptionContext context = encryptionContext.get();
            Util.writeBloomFilterHeader(bloomFilterHeader, outputStream, context.getEncryptor(), createModuleAAD(context.getFileAad(), BloomFilterHeader, rowGroupOrdinal, columnOrdinal, -1));
            byte[] bitset = new byte[bloomFilter.getBitsetSize()];
            bloomFilter.writeTo(wrappedBuffer(bitset).getOutput());
            outputStream.writeBytes(context.getEncryptor().encrypt(bitset, createModuleAAD(context.getFileAad(), BloomFilterBitset, rowGroupOrdinal, columnOrdinal, -1)));
        }
        else {
            Util.writeBloomFilterHeader(bloomFilterHeader, outputStream, null, null);
            bloomFilter.writeTo(outputStream);
        }
    }

    private RowGroup updateRowGroups(List<ColumnMetaData> columnMetaData, long fileOffset, CompressionStats compressionStats)
    {
        long totalCompressedBytes = columnMetaData.stream().mapToLong(ColumnMetaData::getTotal_compressed_size).sum();
        long totalBytes = columnMetaData.stream().mapToLong(ColumnMetaData::getTotal_uncompressed_size).sum();
        previousCompressionStats = previousCompressionStats.add(compressionStats);
        List<org.apache.parquet.format.ColumnChunk> columnChunks = columnMetaData.stream()
                .map(metaData -> toColumnChunk(metaData, encryptionContext.isPresent()))
                .collect(toImmutableList());
        RowGroup rowGroup = new RowGroup(columnChunks, totalBytes, rows)
                .setTotal_compressed_size(totalCompressedBytes)
                .setFile_offset(fileOffset);
        if (encryptionContext.isPresent()) {
            rowGroup.setOrdinal(toShortExact(rowGroupCount));
        }
        fileFooter.addRowGroup(rowGroup);
        rowGroupCount++;
        return rowGroup;
    }

    private void updateEstimatedBufferedBytes()
    {
        CompressionStats compressionStats = columnWriters.stream()
                .map(ColumnWriter::getCompressionStats)
                .reduce(previousCompressionStats, CompressionStats::add);
        estimatedBufferedBytes = columnWriters.stream()
                .mapToLong(columnWriter -> columnWriter.getEstimatedBufferedBytes(compressionStats))
                .sum();
    }

    private static Slice serializeFooter(FileMetaData fileMetaData, Optional<FileEncryptionContext> encryptionContext)
            throws IOException
    {
        DynamicSliceOutput dynamicSliceOutput = new DynamicSliceOutput(40);
        if (encryptionContext.isPresent()) {
            Util.writeFileCryptoMetaData(encryptionContext.get().getFileCryptoMetaData(), dynamicSliceOutput);
            Util.writeFileMetaData(fileMetaData, dynamicSliceOutput, encryptionContext.get().getEncryptor(), createFooterAAD(encryptionContext.get().getFileAad()));
        }
        else {
            Util.writeFileMetaData(fileMetaData, dynamicSliceOutput);
        }
        return dynamicSliceOutput.slice();
    }

    private Slice serializeColumnIndex(org.apache.parquet.format.ColumnIndex columnIndex, int rowGroupOrdinal, int columnOrdinal)
            throws IOException
    {
        DynamicSliceOutput output = new DynamicSliceOutput(64);
        if (encryptionContext.isPresent()) {
            FileEncryptionContext context = encryptionContext.get();
            Util.writeColumnIndex(columnIndex, output, context.getEncryptor(), createModuleAAD(context.getFileAad(), ColumnIndex, rowGroupOrdinal, columnOrdinal, -1));
        }
        else {
            Util.writeColumnIndex(columnIndex, output);
        }
        return output.slice();
    }

    private Slice serializeOffsetIndex(org.apache.parquet.format.OffsetIndex offsetIndex, int rowGroupOrdinal, int columnOrdinal)
            throws IOException
    {
        DynamicSliceOutput output = new DynamicSliceOutput(64);
        if (encryptionContext.isPresent()) {
            FileEncryptionContext context = encryptionContext.get();
            Util.writeOffsetIndex(offsetIndex, output, context.getEncryptor(), createModuleAAD(context.getFileAad(), OffsetIndex, rowGroupOrdinal, columnOrdinal, -1));
        }
        else {
            Util.writeOffsetIndex(offsetIndex, output);
        }
        return output.slice();
    }

    private static org.apache.parquet.format.ColumnChunk toColumnChunk(ColumnMetaData metaData, boolean encrypted)
    {
        // TODO Not sure whether file_offset is used
        org.apache.parquet.format.ColumnChunk columnChunk = new org.apache.parquet.format.ColumnChunk(0);
        columnChunk.setMeta_data(metaData);
        if (encrypted) {
            columnChunk.setCrypto_metadata(ColumnCryptoMetaData.ENCRYPTION_WITH_FOOTER_KEY(new EncryptionWithFooterKey()));
        }
        return columnChunk;
    }

    @VisibleForTesting
    static String formatCreatedBy(String trinoVersion)
    {
        // Add "(build n/a)" suffix to satisfy Parquet's VersionParser expectations
        // Apache Hive will skip timezone conversion if createdBy does not start with parquet-mr
        // https://github.com/apache/hive/blob/67ef629486ba38b1d3e0f400bee0073fa3c4e989/ql/src/java/org/apache/hadoop/hive/ql/io/parquet/ParquetRecordReaderBase.java#L154
        return "parquet-mr-trino version " + trinoVersion + " (build n/a)";
    }

    private void updateRetainedBytes()
    {
        long columnWritersRetainedBytes = 0;
        for (ColumnWriter columnWriter : columnWriters) {
            columnWritersRetainedBytes += columnWriter.getRetainedBytes();
        }
        retainedBytes = INSTANCE_SIZE +
                outputStream.getRetainedSize() +
                compressionBuffers.getRetainedSize() +
                columnWritersRetainedBytes +
                pageIndexRetainedBytes +
                validationBuilder.map(ParquetWriteValidationBuilder::getRetainedSize).orElse(0L);
    }

    private void initColumnWriters()
    {
        this.columnWriters = ParquetWriters.getColumnWriters(
                messageType,
                primitiveTypes,
                compressionCodec,
                compressionBuffers,
                writerOption,
                parquetTimeZone,
                encryptionContext,
                rowGroupCount);
    }

    private record PageIndexes(org.apache.parquet.format.ColumnChunk chunk, Slice columnIndex, Slice offsetIndex)
    {
        private static final int INSTANCE_SIZE = instanceSize(PageIndexes.class);

        public long retainedSize()
        {
            return INSTANCE_SIZE + (columnIndex.length() == 0 ? 0 : columnIndex.getRetainedSize()) + offsetIndex.getRetainedSize();
        }
    }

    private static class FileFooter
    {
        private final MessageType messageType;
        private final String createdBy;
        private final Optional<DateTimeZone> parquetTimeZone;

        @Nullable
        private ImmutableList.Builder<RowGroup> rowGroupBuilder = ImmutableList.builder();

        private FileFooter(MessageType messageType, String createdBy, Optional<DateTimeZone> parquetTimeZone)
        {
            this.messageType = messageType;
            this.createdBy = createdBy;
            this.parquetTimeZone = parquetTimeZone;
        }

        public void addRowGroup(RowGroup rowGroup)
        {
            checkState(rowGroupBuilder != null, "rowGroupBuilder is null");
            rowGroupBuilder.add(rowGroup);
        }

        public FileMetaData createFileMetadata()
        {
            checkState(rowGroupBuilder != null, "rowGroupBuilder is null");
            List<RowGroup> rowGroups = rowGroupBuilder.build();
            rowGroupBuilder = null;
            long totalRows = rowGroups.stream().mapToLong(RowGroup::getNum_rows).sum();
            FileMetaData fileMetaData = new FileMetaData(
                    1,
                    MessageTypeConverter.toParquetSchema(messageType),
                    totalRows,
                    ImmutableList.copyOf(rowGroups));
            fileMetaData.setCreated_by(createdBy);
            // Statistics are written in the type defined order, declare it so that readers can interpret the min and max values
            fileMetaData.setColumn_orders(nCopies(messageType.getColumns().size(), ColumnOrder.TYPE_ORDER(new TypeDefinedOrder())));
            // Added based on org.apache.hadoop.hive.ql.io.parquet.write.DataWritableWriteSupport
            parquetTimeZone.ifPresent(dateTimeZone -> fileMetaData.setKey_value_metadata(
                    ImmutableList.of(new KeyValue("writer.time.zone").setValue(dateTimeZone.getID()))));
            return fileMetaData;
        }
    }
}
