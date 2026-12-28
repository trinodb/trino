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
package io.trino.plugin.deltalake;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.concurrent.MoreFutures;
import io.airlift.json.JsonCodec;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInputFile;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.reader.MetadataReader;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.deltalake.delete.RoaringBitmapArray;
import io.trino.plugin.deltalake.transactionlog.DeletionVectorEntry;
import io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.ColumnMappingMode;
import io.trino.plugin.deltalake.transactionlog.statistics.DeltaLakeJsonFileStatistics;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hive.RollbackAction;
import io.trino.plugin.hive.parquet.ParquetFileWriter;
import io.trino.plugin.hive.parquet.ParquetPageSourceFactory;
import io.trino.plugin.hive.parquet.TrinoParquetDataSource;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ConnectorMergeSink;
import io.trino.spi.connector.ConnectorPageSink;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;
import org.apache.parquet.format.CompressionCodec;
import org.joda.time.DateTimeZone;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.json.JsonCodec.listJsonCodec;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.deltalake.DataFileInfo.DataFileType.DATA;
import static io.trino.plugin.deltalake.DeltaLakeColumnType.REGULAR;
import static io.trino.plugin.deltalake.DeltaLakeColumnType.SYNTHESIZED;
import static io.trino.plugin.deltalake.DeltaLakeErrorCode.DELTA_LAKE_BAD_WRITE;
import static io.trino.plugin.deltalake.DeltaLakeErrorCode.DELTA_LAKE_FILESYSTEM_ERROR;
import static io.trino.plugin.deltalake.DeltaLakeMetadata.relativePath;
import static io.trino.plugin.deltalake.DeltaLakeMetadata.toUriFormat;
import static io.trino.plugin.deltalake.DeltaLakePageSourceProvider.loadParquetIdAndNameMapping;
import static io.trino.plugin.deltalake.DeltaLakePageSourceProvider.projectColumns;
import static io.trino.plugin.deltalake.DeltaLakePageSourceProvider.toHiveColumnHandle;
import static io.trino.plugin.deltalake.DeltaLakeSessionProperties.getCompressionCodec;
import static io.trino.plugin.deltalake.DeltaLakeSessionProperties.getParquetWriterOptions;
import static io.trino.plugin.deltalake.DeltaLakeWriter.readStatistics;
import static io.trino.plugin.deltalake.delete.DeletionVectors.readDeletionVectors;
import static io.trino.plugin.deltalake.delete.DeletionVectors.toFileName;
import static io.trino.plugin.deltalake.delete.DeletionVectors.writeDeletionVectors;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.deserializePartitionValue;
import static io.trino.plugin.deltalake.util.DeltaLakeWriteUtils.createDataFilePath;
import static io.trino.plugin.hive.HiveCompressionCodecs.toCompressionCodec;
import static io.trino.spi.block.RowBlock.getRowFieldsFromBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.String.format;
import static java.util.Collections.unmodifiableList;
import static java.util.Objects.requireNonNull;
import static java.util.UUID.randomUUID;
import static java.util.concurrent.CompletableFuture.completedFuture;

public class DeltaLakeMergeSink
        implements ConnectorMergeSink
{
    private static final JsonCodec<List<String>> PARTITIONS_CODEC = listJsonCodec(String.class);
    public static final String INSERT_CDF_LABEL = "insert";
    public static final String DELETE_CDF_LABEL = "delete";
    public static final String UPDATE_PREIMAGE_CDF_LABEL = "update_preimage";
    public static final String UPDATE_POSTIMAGE_CDF_LABEL = "update_postimage";

    private final TrinoFileSystem fileSystem;
    private final ConnectorSession session;
    private final DateTimeZone parquetDateTimeZone;
    private final String trinoVersion;
    private final JsonCodec<DataFileInfo> dataFileInfoCodec;
    private final JsonCodec<DeltaLakeMergeResult> mergeResultJsonCodec;
    private final DeltaLakeWriterStats writerStats;
    private final Location rootTableLocation;
    private final ConnectorPageSink insertPageSink;
    private final List<String> originalPartitionColumns;
    private final List<DeltaLakeColumnHandle> dataColumns;
    private final ColumnMappingMode columnMappingMode;
    private final List<DeltaLakeColumnHandle> nonSynthesizedColumns;
    private final int tableColumnCount;
    private final int domainCompactionThreshold;
    private final Supplier<DeltaLakeCdfPageSink> cdfPageSinkSupplier;
    private final boolean cdfEnabled;
    private final Map<Slice, FileDeletion> fileDeletions = new HashMap<>();
    private final int[] dataColumnsIndices;
    private final int[] dataAndRowIdColumnsIndices;
    private final DeltaLakeParquetSchemaMapping parquetSchemaMapping;
    private final FileFormatDataSourceStats fileFormatDataSourceStats;
    private final ParquetReaderOptions parquetReaderOptions;
    private final boolean deletionVectorEnabled;
    private final Map<String, DeletionVectorEntry> deletionVectors;
    private final int randomPrefixLength;
    private final boolean objectStoreLayoutEnabled;
    private final Optional<String> shallowCloneSourceTableLocation;
    private final boolean useDeltaLengthByteArrayEncoding;
    private final MemoryContext memoryContext;
    private long writtenBytes;

    @Nullable
    private DeltaLakeCdfPageSink cdfPageSink;

    public DeltaLakeMergeSink(
            DeltaLakeFileSystemFactory fileSystemFactory,
            ConnectorSession session,
            DateTimeZone parquetDateTimeZone,
            String trinoVersion,
            JsonCodec<DataFileInfo> dataFileInfoCodec,
            JsonCodec<DeltaLakeMergeResult> mergeResultJsonCodec,
            DeltaLakeWriterStats writerStats,
            Location rootTableLocation,
            Optional<DeltaLakeTableCredentials> tableCredentials,
            ConnectorPageSink insertPageSink,
            List<DeltaLakeColumnHandle> tableColumns,
            ColumnMappingMode columnMappingMode,
            List<String> originalPartitionColumns,
            int domainCompactionThreshold,
            Supplier<DeltaLakeCdfPageSink> cdfPageSinkSupplier,
            boolean cdfEnabled,
            DeltaLakeParquetSchemaMapping parquetSchemaMapping,
            ParquetReaderOptions parquetReaderOptions,
            FileFormatDataSourceStats fileFormatDataSourceStats,
            boolean deletionVectorEnabled,
            Map<String, DeletionVectorEntry> deletionVectors,
            int randomPrefixLength,
            boolean objectStoreLayoutEnabled,
            Optional<String> shallowCloneSourceTableLocation,
            boolean useDeltaLengthByteArrayEncoding,
            MemoryContext memoryContext)
    {
        this.session = requireNonNull(session, "session is null");
        this.fileSystem = fileSystemFactory.create(session, tableCredentials);
        this.parquetDateTimeZone = requireNonNull(parquetDateTimeZone, "parquetDateTimeZone is null");
        this.trinoVersion = requireNonNull(trinoVersion, "trinoVersion is null");
        this.dataFileInfoCodec = requireNonNull(dataFileInfoCodec, "dataFileInfoCodec is null");
        this.mergeResultJsonCodec = requireNonNull(mergeResultJsonCodec, "mergeResultJsonCodec is null");
        this.writerStats = requireNonNull(writerStats, "writerStats is null");
        this.rootTableLocation = requireNonNull(rootTableLocation, "rootTableLocation is null");
        this.insertPageSink = requireNonNull(insertPageSink, "insertPageSink is null");
        this.originalPartitionColumns = ImmutableList.copyOf(requireNonNull(originalPartitionColumns, "originalPartitionColumns is null"));
        requireNonNull(tableColumns, "tableColumns is null");
        this.tableColumnCount = tableColumns.size();
        this.dataColumns = tableColumns.stream()
                .filter(column -> column.columnType() == REGULAR)
                .collect(toImmutableList());
        this.columnMappingMode = requireNonNull(columnMappingMode, "columnMappingMode is null");
        this.domainCompactionThreshold = domainCompactionThreshold;
        this.nonSynthesizedColumns = tableColumns.stream()
                .filter(column -> column.columnType() != SYNTHESIZED)
                .collect(toImmutableList());
        this.cdfPageSinkSupplier = requireNonNull(cdfPageSinkSupplier);
        this.cdfEnabled = cdfEnabled;
        this.parquetSchemaMapping = requireNonNull(parquetSchemaMapping, "parquetSchemaMapping is null");
        this.fileFormatDataSourceStats = requireNonNull(fileFormatDataSourceStats, "fileFormatDataSourceStats is null");
        this.parquetReaderOptions = requireNonNull(parquetReaderOptions, "parquetReaderOptions is null");
        this.deletionVectorEnabled = deletionVectorEnabled;
        this.deletionVectors = ImmutableMap.copyOf(requireNonNull(deletionVectors, "deletionVectors is null"));
        this.randomPrefixLength = randomPrefixLength;
        this.objectStoreLayoutEnabled = objectStoreLayoutEnabled;
        this.shallowCloneSourceTableLocation = requireNonNull(shallowCloneSourceTableLocation, "shallowCloneSourceTableLocation is null");
        this.useDeltaLengthByteArrayEncoding = useDeltaLengthByteArrayEncoding;
        this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");

        dataColumnsIndices = new int[tableColumnCount];
        dataAndRowIdColumnsIndices = new int[tableColumnCount + 1];
        for (int i = 0; i < tableColumnCount; i++) {
            dataColumnsIndices[i] = i;
            dataAndRowIdColumnsIndices[i] = i;
        }
        dataAndRowIdColumnsIndices[tableColumnCount] = tableColumnCount + 2; // row ID channel
    }

    @Override
    public void storeMergedRows(Page page)
    {
        DeltaLakeMergePage mergePage = createPages(page, tableColumnCount);

        mergePage.insertionsPage().ifPresent(insertPageSink::appendPage);
        mergePage.updateInsertionsPage().ifPresent(insertPageSink::appendPage);

        processInsertions(mergePage.insertionsPage(), INSERT_CDF_LABEL);
        processInsertions(mergePage.updateInsertionsPage(), UPDATE_POSTIMAGE_CDF_LABEL);

        mergePage.deletionsPage().ifPresent(deletions -> processDeletion(deletions, DELETE_CDF_LABEL));
        mergePage.updateDeletionsPage().ifPresent(deletions -> processDeletion(deletions, UPDATE_PREIMAGE_CDF_LABEL));

        writtenBytes = insertPageSink.getCompletedBytes();
        writtenBytes += cdfPageSink == null ? 0 : cdfPageSink.getCompletedBytes();
    }

    private void processInsertions(Optional<Page> optionalInsertionPage, String cdfOperation)
    {
        if (cdfEnabled && optionalInsertionPage.isPresent()) {
            if (cdfPageSink == null) {
                cdfPageSink = cdfPageSinkSupplier.get();
            }
            Page updateInsertionsPage = optionalInsertionPage.get();
            Block[] cdfPostUpdateBlocks = new Block[nonSynthesizedColumns.size() + 1];
            for (int i = 0; i < nonSynthesizedColumns.size(); i++) {
                cdfPostUpdateBlocks[i] = updateInsertionsPage.getBlock(i);
            }
            cdfPostUpdateBlocks[nonSynthesizedColumns.size()] = RunLengthEncodedBlock.create(
                    writeNativeValue(VARCHAR, utf8Slice(cdfOperation)), updateInsertionsPage.getPositionCount());
            cdfPageSink.appendPage(new Page(updateInsertionsPage.getPositionCount(), cdfPostUpdateBlocks));
        }
    }

    private void processDeletion(Page deletions, String cdfOperation)
    {
        List<Block> fields = getRowFieldsFromBlock(deletions.getBlock(deletions.getChannelCount() - 1));
        Block filePathBlock = fields.get(0);
        Block rowPositionBlock = fields.get(1);
        Block partitionsBlock = fields.get(2);
        for (int position = 0; position < filePathBlock.getPositionCount(); position++) {
            Slice filePath = VARCHAR.getSlice(filePathBlock, position);
            long rowPosition = BIGINT.getLong(rowPositionBlock, position);
            Slice partitions = VARCHAR.getSlice(partitionsBlock, position);

            List<String> partitionValues = PARTITIONS_CODEC.fromJson(partitions.getInput());

            FileDeletion deletion = fileDeletions.computeIfAbsent(filePath, _ -> new FileDeletion(partitionValues));

            if (cdfOperation.equals(UPDATE_PREIMAGE_CDF_LABEL)) {
                deletion.rowsDeletedByUpdate().add(rowPosition);
            }
            else {
                deletion.rowsDeletedByDelete().add(rowPosition);
            }
        }
    }

    private DeltaLakeMergePage createPages(Page inputPage, int dataColumnCount)
    {
        int inputChannelCount = inputPage.getChannelCount();
        if (inputChannelCount != dataColumnCount + 3) {
            throw new IllegalArgumentException(format("inputPage channelCount (%s) == dataColumns size (%s) + 3", inputChannelCount, dataColumnCount));
        }

        int positionCount = inputPage.getPositionCount();
        if (positionCount <= 0) {
            throw new IllegalArgumentException("positionCount should be > 0, but is " + positionCount);
        }
        Block operationBlock = inputPage.getBlock(inputChannelCount - 3);
        int[] deletePositions = new int[positionCount];
        int[] insertPositions = new int[positionCount];
        int[] updateInsertPositions = new int[positionCount];
        int[] updateDeletePositions = new int[positionCount];
        int deletePositionCount = 0;
        int insertPositionCount = 0;
        int updateInsertPositionCount = 0;
        int updateDeletePositionCount = 0;

        for (int position = 0; position < positionCount; position++) {
            byte operation = TINYINT.getByte(operationBlock, position);
            switch (operation) {
                case DELETE_OPERATION_NUMBER -> {
                    deletePositions[deletePositionCount] = position;
                    deletePositionCount++;
                }
                case INSERT_OPERATION_NUMBER -> {
                    insertPositions[insertPositionCount] = position;
                    insertPositionCount++;
                }
                case UPDATE_INSERT_OPERATION_NUMBER -> {
                    updateInsertPositions[updateInsertPositionCount] = position;
                    updateInsertPositionCount++;
                }
                case UPDATE_DELETE_OPERATION_NUMBER -> {
                    updateDeletePositions[updateDeletePositionCount] = position;
                    updateDeletePositionCount++;
                }
                default -> throw new IllegalArgumentException("Invalid merge operation: " + operation);
            }
        }
        Optional<Page> deletePage = Optional.empty();
        if (deletePositionCount > 0) {
            deletePage = Optional.of(inputPage
                    .getColumns(dataAndRowIdColumnsIndices)
                    .getPositions(deletePositions, 0, deletePositionCount));
        }

        Optional<Page> insertPage = Optional.empty();
        if (insertPositionCount > 0) {
            insertPage = Optional.of(inputPage
                    .getColumns(dataColumnsIndices)
                    .getPositions(insertPositions, 0, insertPositionCount));
        }

        Optional<Page> updateInsertPage = Optional.empty();
        if (updateInsertPositionCount > 0) {
            updateInsertPage = Optional.of(inputPage
                    .getColumns(dataColumnsIndices)
                    .getPositions(updateInsertPositions, 0, updateInsertPositionCount));
        }

        Optional<Page> updateDeletePage = Optional.empty();
        if (updateDeletePositionCount > 0) {
            updateDeletePage = Optional.of(inputPage
                    .getColumns(dataAndRowIdColumnsIndices)
                    .getPositions(updateDeletePositions, 0, updateDeletePositionCount));
        }
        return new DeltaLakeMergePage(deletePage, insertPage, updateInsertPage, updateDeletePage);
    }

    @Override
    public long getCompletedBytes()
    {
        return writtenBytes;
    }

    @Override
    public CompletableFuture<Collection<Slice>> finish()
    {
        List<Slice> fragments = new ArrayList<>();

        fragments.addAll(newFileFragments(insertPageSink.finish().join()));
        writtenBytes = insertPageSink.getCompletedBytes();

        fileDeletions.forEach((path, deletion) -> {
            if (deletionVectorEnabled) {
                fragments.add(writeMergeResult(path, deletion));
            }
            else {
                fragments.addAll(rewriteFile(path.toStringUtf8(), deletion));
            }
        });

        if (cdfEnabled && cdfPageSink != null) { // cdf may be enabled but there may be no update/deletion so sink was not instantiated
            fragments.addAll(newFileFragments(MoreFutures.getDone(cdfPageSink.finish())));
            writtenBytes += cdfPageSink.getCompletedBytes();
        }

        return completedFuture(fragments);
    }

    private List<Slice> newFileFragments(Collection<Slice> dataFileInfos)
    {
        return dataFileInfos.stream()
                .map(Slice::getInput)
                .map(dataFileInfoCodec::fromJson)
                .map(info -> new DeltaLakeMergeResult(info.partitionValues(), Optional.empty(), Optional.empty(), Optional.of(info)))
                .map(mergeResultJsonCodec::toJsonBytes)
                .map(Slices::wrappedBuffer)
                .collect(toImmutableList());
    }

    private Slice writeMergeResult(Slice path, FileDeletion deletion)
    {
        RoaringBitmapArray rowsDeletedByDelete = deletion.rowsDeletedByDelete();
        RoaringBitmapArray rowsDeletedByUpdate = deletion.rowsDeletedByUpdate();
        RoaringBitmapArray rowsPreviouslyDeleted = loadDeletionVector(Location.of(path.toStringUtf8()));
        RoaringBitmapArray deletedRows = new RoaringBitmapArray();
        deletedRows.or(rowsPreviouslyDeleted);
        deletedRows.or(rowsDeletedByDelete);
        deletedRows.or(rowsDeletedByUpdate);

        if (cdfEnabled) {
            try (ConnectorPageSource connectorPageSource = createParquetPageSource(Location.of(path.toStringUtf8()))) {
                readConnectorPageSource(
                        connectorPageSource,
                        rowsPreviouslyDeleted,
                        rowsDeletedByDelete,
                        rowsDeletedByUpdate,
                        deletion,
                        _ -> {});
            }
            catch (IOException e) {
                throw new TrinoException(DELTA_LAKE_FILESYSTEM_ERROR, "Error reading Parquet file: " + path, e);
            }
        }
        TrinoInputFile inputFile = fileSystem.newInputFile(Location.of(path.toStringUtf8()));
        try (ParquetDataSource dataSource = new TrinoParquetDataSource(inputFile, parquetReaderOptions, fileFormatDataSourceStats)) {
            ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, parquetReaderOptions, Optional.empty(), Optional.empty());
            long rowCount = parquetMetadata.getBlocks().stream().map(BlockMetadata::rowCount).mapToLong(Long::longValue).sum();
            RoaringBitmapArray rowsRetained = new RoaringBitmapArray();
            rowsRetained.addRange(0, rowCount - 1);
            rowsRetained.andNot(deletedRows);
            if (rowsRetained.isEmpty()) {
                // No rows are retained in the file, so we don't need to write deletion vectors.
                return onlySourceFile(path.toStringUtf8(), deletion);
            }
            return writeDeletionVector(path.toStringUtf8(), inputFile.length(), inputFile.lastModified(), deletedRows, deletion, parquetMetadata, rowCount);
        }
        catch (IOException e) {
            throw new TrinoException(DELTA_LAKE_FILESYSTEM_ERROR, "Error reading Parquet file: " + path, e);
        }
    }

    private Slice writeDeletionVector(
            String sourcePath,
            long length,
            Instant lastModified,
            RoaringBitmapArray deletedRows,
            FileDeletion deletion,
            ParquetMetadata parquetMetadata,
            long rowCount)
    {
        String tablePath = rootTableLocation.toString();
        String sourceReferencePath = getReferencedPath(tablePath, sourcePath);
        // The deletionVectors key is the path in AddFileEntry, which is the URI-formatted sourceReferencePath
        DeletionVectorEntry oldDeletionVector = deletionVectors.get(uriFormatReferencedPath(tablePath, sourcePath));
        DeletionVectorEntry deletionVectorEntry;
        try {
            deletionVectorEntry = writeDeletionVectors(fileSystem, rootTableLocation, deletedRows, randomPrefixLength);
        }
        catch (IOException e) {
            throw new TrinoException(DELTA_LAKE_BAD_WRITE, "Unable to write deletion vector file", e);
        }
        writtenBytes += deletionVectorEntry.sizeInBytes();

        try {
            DeltaLakeJsonFileStatistics statistics = readStatistics(parquetMetadata, dataColumns, rowCount);
            DataFileInfo newFileInfo = new DataFileInfo(
                    sourceReferencePath,
                    length,
                    lastModified.toEpochMilli(),
                    DATA,
                    deletion.partitionValues,
                    new DeltaLakeJsonFileStatistics(statistics.getNumRecords(), statistics.getMinValues(), statistics.getMaxValues(), statistics.getNullCount(), Optional.of(false)),
                    Optional.of(deletionVectorEntry));
            DeltaLakeMergeResult result = new DeltaLakeMergeResult(deletion.partitionValues, Optional.of(sourceReferencePath), Optional.ofNullable(oldDeletionVector), Optional.of(newFileInfo));
            return utf8Slice(mergeResultJsonCodec.toJson(result));
        }
        catch (Throwable e) {
            try {
                fileSystem.deleteFile(rootTableLocation.appendPath(toFileName(deletionVectorEntry.pathOrInlineDv())));
            }
            catch (IOException ex) {
                if (!e.equals(ex)) {
                    e.addSuppressed(ex);
                }
            }
            throw new TrinoException(DELTA_LAKE_BAD_WRITE, "Unable to write deletion vector file", e);
        }
    }

    private Slice onlySourceFile(String sourcePath, FileDeletion deletion)
    {
        String sourceReferencePath = getReferencedPath(rootTableLocation.toString(), sourcePath);
        DeletionVectorEntry deletionVector = deletionVectors.get(uriFormatReferencedPath(rootTableLocation.toString(), sourcePath));
        DeltaLakeMergeResult result = new DeltaLakeMergeResult(deletion.partitionValues(), Optional.of(sourceReferencePath), Optional.ofNullable(deletionVector), Optional.empty());
        return utf8Slice(mergeResultJsonCodec.toJson(result));
    }

    // In spite of the name "Delta" Lake, we must rewrite the entire file to delete rows.
    private List<Slice> rewriteFile(String sourcePath, FileDeletion deletion)
    {
        try {
            String tablePath = rootTableLocation.toString();
            Location sourceLocation = Location.of(sourcePath);
            String sourceReferencePath = getReferencedPath(tablePath, sourcePath);

            String fileName = session.getQueryId() + "_" + randomUUID();
            // get the relative path for the cloned table if `sourcePath` is a source table file location
            Optional<String> sourceRelativePath = shallowCloneSourceTableLocation
                    .filter(sourcePath::startsWith)
                    .map(location -> relativePath(location, sourcePath));
            String targetRelativePath;
            Location targetLocation;
            // write under current table location, no matter the table is cloned or not
            if (!objectStoreLayoutEnabled && sourceRelativePath.isPresent()) {
                targetLocation = rootTableLocation.appendPath(sourceRelativePath.orElseThrow()).sibling(fileName);
                targetRelativePath = relativePath(tablePath, targetLocation.toString());
            }
            else {
                targetRelativePath = createDataFilePath(
                        fileName,
                        objectStoreLayoutEnabled,
                        originalPartitionColumns,
                        deletion.partitionValues());
                targetLocation = rootTableLocation.appendPath(targetRelativePath);
            }
            ParquetFileWriter fileWriter = createParquetFileWriter(targetLocation, dataColumns);

            DeltaLakeWriter writer = new DeltaLakeWriter(
                    fileWriter,
                    rootTableLocation,
                    targetRelativePath,
                    deletion.partitionValues(),
                    writerStats,
                    dataColumns,
                    DATA);

            // The deletionVectors key is the path in AddFileEntry, which is the URI-formatted sourceReferencePath
            DeletionVectorEntry oldDeletionVector = deletionVectors.get(uriFormatReferencedPath(tablePath, sourcePath));
            RoaringBitmapArray rowsPreviouslyDeleted = loadDeletionVector(sourceLocation);
            Optional<DataFileInfo> newFileInfo = rewriteParquetFile(sourceLocation, deletion, rowsPreviouslyDeleted, writer);
            writtenBytes += writer.getWrittenBytes();

            DeltaLakeMergeResult result = new DeltaLakeMergeResult(deletion.partitionValues(), Optional.of(sourceReferencePath), Optional.ofNullable(oldDeletionVector), newFileInfo);
            return ImmutableList.of(utf8Slice(mergeResultJsonCodec.toJson(result)));
        }
        catch (IOException e) {
            throw new TrinoException(DELTA_LAKE_BAD_WRITE, "Unable to rewrite Parquet file", e);
        }
    }

    private ParquetFileWriter createParquetFileWriter(Location path, List<DeltaLakeColumnHandle> dataColumns)
    {
        ParquetWriterOptions parquetWriterOptions = getParquetWriterOptions(session, useDeltaLengthByteArrayEncoding);
        CompressionCodec compressionCodec = toCompressionCodec(getCompressionCodec(session)).getParquetCompressionCodec()
                .orElseThrow(); // validated on the session property level

        try {
            RollbackAction rollbackAction = () -> fileSystem.deleteFile(path);
            dataColumns.forEach(column -> verify(column.isBaseColumn(), "Unexpected dereference: %s", column));

            List<Type> parquetTypes = dataColumns.stream()
                    .map(DeltaLakeColumnHandle::basePhysicalType)
                    .collect(toImmutableList());
            List<String> dataColumnNames = dataColumns.stream()
                    .map(DeltaLakeColumnHandle::basePhysicalColumnName)
                    .collect(toImmutableList());

            return new ParquetFileWriter(
                    fileSystem.newOutputFile(path),
                    rollbackAction,
                    parquetTypes,
                    dataColumnNames,
                    parquetSchemaMapping.messageType(),
                    parquetSchemaMapping.primitiveTypes(),
                    parquetWriterOptions,
                    IntStream.range(0, dataColumns.size()).toArray(),
                    compressionCodec,
                    trinoVersion,
                    Optional.empty(),
                    Optional.empty());
        }
        catch (IOException e) {
            throw new TrinoException(DELTA_LAKE_BAD_WRITE, "Error creating Parquet file", e);
        }
    }

    private RoaringBitmapArray loadDeletionVector(Location path)
    {
        DeletionVectorEntry deletionVector = deletionVectors.get(uriFormatReferencedPath(rootTableLocation.toString(), path.toString()));
        if (deletionVector == null) {
            return new RoaringBitmapArray();
        }
        try {
            return readDeletionVectors(fileSystem, rootTableLocation, deletionVector);
        }
        catch (IOException e) {
            throw new TrinoException(DELTA_LAKE_FILESYSTEM_ERROR, "Error reading deletion vector file: " + path, e);
        }
    }

    private Optional<DataFileInfo> rewriteParquetFile(Location path, FileDeletion deletion, RoaringBitmapArray rowsPreviouslyDeleted, DeltaLakeWriter fileWriter)
            throws IOException
    {
        RoaringBitmapArray rowsDeletedByDelete = deletion.rowsDeletedByDelete();
        RoaringBitmapArray rowsDeletedByUpdate = deletion.rowsDeletedByUpdate();
        try (ConnectorPageSource connectorPageSource = createParquetPageSource(path)) {
            readConnectorPageSource(
                    connectorPageSource,
                    rowsPreviouslyDeleted,
                    rowsDeletedByDelete,
                    rowsDeletedByUpdate,
                    deletion,
                    page -> {
                        if (page.getPositionCount() > 0) {
                            fileWriter.appendRows(page);
                        }
                    });
            if (fileWriter.getRowCount() == 0) {
                fileWriter.rollback();
                return Optional.empty();
            }
            fileWriter.commit();
        }
        catch (Throwable t) {
            try {
                fileWriter.rollback();
            }
            catch (RuntimeException e) {
                if (!t.equals(e)) {
                    t.addSuppressed(e);
                }
            }
            throw t;
        }

        return Optional.of(fileWriter.getDataFileInfo());
    }

    private void readConnectorPageSource(
            ConnectorPageSource connectorPageSource,
            RoaringBitmapArray rowsPreviouslyDeleted,
            RoaringBitmapArray rowsDeletedByDelete,
            RoaringBitmapArray rowsDeletedByUpdate,
            FileDeletion deletion,
            Consumer<Page> pageConsumer)
    {
        long filePosition = 0;
        while (!connectorPageSource.isFinished()) {
            SourcePage sourcePage = connectorPageSource.getNextSourcePage();
            if (sourcePage == null) {
                continue;
            }
            // fully load page
            Page page = sourcePage.getPage();

            int positionCount = page.getPositionCount();
            int[] retained = new int[positionCount];
            int[] deletedByDelete = new int[(int) rowsDeletedByDelete.cardinality()];
            int[] deletedByUpdate = new int[(int) rowsDeletedByUpdate.cardinality()];
            int retainedCount = 0;
            int deletedByUpdateCount = 0;
            int deletedByDeleteCount = 0;
            for (int position = 0; position < positionCount; position++) {
                // rows already deleted by the existing deletion vector are dropped without change data feed entries
                if (rowsPreviouslyDeleted.contains(filePosition)) {
                    filePosition++;
                    continue;
                }
                if (rowsDeletedByDelete.contains(filePosition)) {
                    deletedByDelete[deletedByDeleteCount] = position;
                    deletedByDeleteCount++;
                }
                else if (rowsDeletedByUpdate.contains(filePosition)) {
                    deletedByUpdate[deletedByUpdateCount] = position;
                    deletedByUpdateCount++;
                }
                else {
                    retained[retainedCount] = position;
                    retainedCount++;
                }
                filePosition++;
            }

            storeCdfEntries(page, deletedByDelete, deletedByDeleteCount, deletion, DELETE_CDF_LABEL);
            storeCdfEntries(page, deletedByUpdate, deletedByUpdateCount, deletion, UPDATE_PREIMAGE_CDF_LABEL);

            if (retainedCount != positionCount) {
                page = page.getPositions(retained, 0, retainedCount);
            }

            pageConsumer.accept(page);
        }
    }

    private void storeCdfEntries(Page page, int[] deleted, int deletedCount, FileDeletion deletion, String operation)
    {
        if (cdfEnabled && page.getPositionCount() > 0) {
            if (cdfPageSink == null) {
                cdfPageSink = cdfPageSinkSupplier.get();
            }
            page = page.getPositions(deleted, 0, deletedCount);
            Block[] outputBlocks = new Block[nonSynthesizedColumns.size() + 1];
            int cdfPageIndex = 0;
            int partitionIndex = 0;
            List<String> partitionValues = deletion.partitionValues;
            for (int i = 0; i < nonSynthesizedColumns.size(); i++) {
                if (nonSynthesizedColumns.get(i).columnType() == REGULAR) {
                    outputBlocks[i] = page.getBlock(cdfPageIndex);
                    cdfPageIndex++;
                }
                else {
                    outputBlocks[i] = RunLengthEncodedBlock.create(writeNativeValue(
                                    nonSynthesizedColumns.get(i).baseType(),
                                    deserializePartitionValue(
                                            nonSynthesizedColumns.get(i),
                                            Optional.ofNullable(partitionValues.get(partitionIndex)))),
                            page.getPositionCount());
                    partitionIndex++;
                }
            }
            Block cdfOperationBlock = RunLengthEncodedBlock.create(
                    writeNativeValue(VARCHAR, utf8Slice(operation)), page.getPositionCount());
            outputBlocks[nonSynthesizedColumns.size()] = cdfOperationBlock;
            cdfPageSink.appendPage(new Page(page.getPositionCount(), outputBlocks));
        }
    }

    private ConnectorPageSource createParquetPageSource(Location path)
            throws IOException
    {
        TrinoInputFile inputFile = fileSystem.newInputFile(path);
        long fileSize = inputFile.length();

        // With id column mapping, match the file's columns by field id, as the table scan does
        Map<Integer, String> parquetFieldIdToName = columnMappingMode == ColumnMappingMode.ID ? loadParquetIdAndNameMapping(inputFile, parquetReaderOptions, fileFormatDataSourceStats) : ImmutableMap.of();
        ImmutableSet.Builder<String> missingColumnNamesBuilder = ImmutableSet.builder();
        ImmutableList.Builder<HiveColumnHandle> hiveColumnHandlesBuilder = ImmutableList.builder();
        for (DeltaLakeColumnHandle column : dataColumns) {
            toHiveColumnHandle(column, columnMappingMode, parquetFieldIdToName).ifPresentOrElse(
                    hiveColumnHandlesBuilder::add,
                    () -> missingColumnNamesBuilder.add(column.baseColumnName()));
        }
        Set<String> missingColumnNames = missingColumnNamesBuilder.build();

        ConnectorPageSource pageSource = ParquetPageSourceFactory.createPageSource(
                inputFile,
                0,
                fileSize,
                hiveColumnHandlesBuilder.build(),
                ImmutableList.of(TupleDomain.all()),
                true,
                parquetDateTimeZone,
                new FileFormatDataSourceStats(),
                parquetReaderOptions,
                Optional.empty(),
                Optional.empty(),
                domainCompactionThreshold,
                OptionalLong.of(fileSize),
                memoryContext);
        if (missingColumnNames.isEmpty()) {
            return pageSource;
        }
        return projectColumns(dataColumns, missingColumnNames, ImmutableMap.of(), Optional.empty(), pageSource, path.toString(), fileSize, 0);
    }

    private String getReferencedPath(String basePath, String sourcePath)
    {
        if (shallowCloneSourceTableLocation.isPresent() && sourcePath.startsWith(shallowCloneSourceTableLocation.get())) {
            // It's the absolute path of shallow clone source table file
            return sourcePath;
        }

        return relativePath(basePath, sourcePath);
    }

    private String uriFormatReferencedPath(String basePath, String sourcePath)
    {
        if (shallowCloneSourceTableLocation.isPresent() && sourcePath.startsWith(shallowCloneSourceTableLocation.get())) {
            // It's the absolute path of shallow clone source table file
            return sourcePath;
        }

        return toUriFormat(relativePath(basePath, sourcePath));
    }

    @Override
    public void abort()
    {
        if (cdfPageSink != null) {
            cdfPageSink.abort();
        }

        insertPageSink.abort();
    }

    private static class FileDeletion
    {
        private final List<String> partitionValues;
        private final RoaringBitmapArray rowsDeletedByDelete = new RoaringBitmapArray();
        private final RoaringBitmapArray rowsDeletedByUpdate = new RoaringBitmapArray();

        private FileDeletion(List<String> partitionValues)
        {
            // Use ArrayList since Delta Lake allows NULL partition values, and wrap it in
            // an unmodifiableList.
            this.partitionValues = unmodifiableList(new ArrayList<>(requireNonNull(partitionValues, "partitionValues is null")));
        }

        public List<String> partitionValues()
        {
            return partitionValues;
        }

        public RoaringBitmapArray rowsDeletedByDelete()
        {
            return rowsDeletedByDelete;
        }

        public RoaringBitmapArray rowsDeletedByUpdate()
        {
            return rowsDeletedByUpdate;
        }
    }

    private record DeltaLakeMergePage(
            Optional<Page> deletionsPage,
            Optional<Page> insertionsPage,
            Optional<Page> updateInsertionsPage,
            Optional<Page> updateDeletionsPage)
    {
        public DeltaLakeMergePage
        {
            requireNonNull(deletionsPage, "deletionsPage is null");
            requireNonNull(insertionsPage, "insertionsPage is null");
            requireNonNull(updateInsertionsPage, "updateInsertionsPage is null");
            requireNonNull(updateDeletionsPage, "updateDeletionsPage is null");
        }
    }
}
