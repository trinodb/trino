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
package io.trino.plugin.iceberg;

import com.google.inject.Inject;
import io.airlift.concurrent.BoundedExecutor;
import io.airlift.json.JsonCodec;
import io.airlift.units.DataSize;
import io.trino.plugin.hive.SortingFileWriterConfig;
import io.trino.plugin.iceberg.procedure.IcebergOptimizeHandle;
import io.trino.plugin.iceberg.procedure.IcebergTableExecuteHandle;
import io.trino.spi.PageIndexerFactory;
import io.trino.spi.PageSorter;
import io.trino.spi.connector.ConnectorInsertTableHandle;
import io.trino.spi.connector.ConnectorMergeSink;
import io.trino.spi.connector.ConnectorMergeTableHandle;
import io.trino.spi.connector.ConnectorOutputTableHandle;
import io.trino.spi.connector.ConnectorPageSink;
import io.trino.spi.connector.ConnectorPageSinkId;
import io.trino.spi.connector.ConnectorPageSinkProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableExecuteHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.disk.DiskSpaceManager;
import io.trino.spi.type.TypeManager;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.types.Types;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;

import static com.google.common.base.Verify.verify;
import static com.google.common.collect.Maps.transformValues;
import static io.opentelemetry.context.Context.taskWrapping;
import static io.trino.plugin.iceberg.IcebergSessionProperties.maxPartitionsPerWriter;
import static io.trino.plugin.iceberg.IcebergUtil.getLocationProvider;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

public class IcebergPageSinkProvider
        implements ConnectorPageSinkProvider
{
    // Bound concurrent writer closes per catalog per node so small-file puts stay bounded
    // outside the S3 upload pool and unaccounted close-time buffers stay capped.
    private static final int WRITER_CLOSE_PARALLELISM = min(2 * Runtime.getRuntime().availableProcessors(), 32);
    // Bound the sorted writers per catalog per node that merge and commit after waiting for disk space
    private static final int WRITER_COMMIT_PARALLELISM = Runtime.getRuntime().availableProcessors();

    private final IcebergFileSystemFactory fileSystemFactory;
    private final IcebergFileNameProvider fileNameProvider;
    private final JsonCodec<CommitTaskData> jsonCodec;
    private final IcebergFileWriterFactory fileWriterFactory;
    private final PageIndexerFactory pageIndexerFactory;
    private final DataSize sortingFileWriterBufferSize;
    private final int sortingFileWriterMaxOpenFiles;
    private final Optional<String> sortingFileWriterLocalStagingPath;
    private final DataSize targetMaxFileSize;
    private final TypeManager typeManager;
    private final PageSorter pageSorter;
    private final Executor writerCloseExecutor;
    private final Executor writerCommitExecutor;
    private final DiskSpaceManager diskSpaceManager;

    @Inject
    public IcebergPageSinkProvider(
            IcebergFileSystemFactory fileSystemFactory,
            IcebergFileNameProvider fileNameProvider,
            JsonCodec<CommitTaskData> jsonCodec,
            IcebergFileWriterFactory fileWriterFactory,
            PageIndexerFactory pageIndexerFactory,
            SortingFileWriterConfig sortingFileWriterConfig,
            IcebergConfig icebergConfig,
            TypeManager typeManager,
            PageSorter pageSorter,
            DiskSpaceManager diskSpaceManager,
            @ForIcebergWriterClose ExecutorService writerCloseExecutor,
            @ForIcebergWriterCommit ExecutorService writerCommitExecutor)
    {
        this.fileSystemFactory = requireNonNull(fileSystemFactory, "fileSystemFactory is null");
        this.fileNameProvider = requireNonNull(fileNameProvider, "fileNameProvider is null");
        this.jsonCodec = requireNonNull(jsonCodec, "jsonCodec is null");
        this.fileWriterFactory = requireNonNull(fileWriterFactory, "fileWriterFactory is null");
        this.pageIndexerFactory = requireNonNull(pageIndexerFactory, "pageIndexerFactory is null");
        this.sortingFileWriterBufferSize = sortingFileWriterConfig.getWriterSortBufferSize();
        this.sortingFileWriterMaxOpenFiles = sortingFileWriterConfig.getMaxOpenSortFiles();
        this.sortingFileWriterLocalStagingPath = icebergConfig.getSortedWritingLocalStagingPath();
        this.targetMaxFileSize = icebergConfig.getTargetMaxFileSize();
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.pageSorter = requireNonNull(pageSorter, "pageSorter is null");
        this.writerCloseExecutor = new BoundedExecutor(
                taskWrapping(requireNonNull(writerCloseExecutor, "writerCloseExecutor is null")),
                WRITER_CLOSE_PARALLELISM);
        this.writerCommitExecutor = new BoundedExecutor(
                requireNonNull(writerCommitExecutor, "writerCommitExecutor is null"),
                WRITER_COMMIT_PARALLELISM);
        this.diskSpaceManager = requireNonNull(diskSpaceManager, "diskSpaceManager is null");
    }

    @Override
    public ConnectorPageSink createPageSink(ConnectorTransactionHandle transactionHandle, ConnectorSession session, ConnectorOutputTableHandle outputTableHandle, Optional<ConnectorTableCredentials> tableCredentials, ConnectorPageSinkId pageSinkId)
    {
        verify(tableCredentials.isPresent(), "tableCredentials must be present");
        IcebergWritableTableHandle tableHandle = (IcebergWritableTableHandle) outputTableHandle;
        return createPageSink(session, tableHandle, tableCredentials.map(IcebergTableCredentials.class::cast).get());
    }

    @Override
    public ConnectorPageSink createPageSink(ConnectorTransactionHandle transactionHandle, ConnectorSession session, ConnectorInsertTableHandle insertTableHandle, Optional<ConnectorTableCredentials> tableCredentials, ConnectorPageSinkId pageSinkId)
    {
        verify(tableCredentials.isPresent(), "tableCredentials must be present");
        IcebergWritableTableHandle tableHandle = (IcebergWritableTableHandle) insertTableHandle;
        return createPageSink(session, tableHandle, tableCredentials.map(IcebergTableCredentials.class::cast).get());
    }

    private ConnectorPageSink createPageSink(ConnectorSession session, IcebergWritableTableHandle tableHandle, IcebergTableCredentials tableCredentials)
    {
        Schema schema = SchemaParser.fromJson(tableHandle.schemaAsJson());
        return createPageSink(session, tableHandle, schema, tableCredentials);
    }

    private IcebergPageSink createPageSink(ConnectorSession session, IcebergWritableTableHandle tableHandle, Schema schema, IcebergTableCredentials tableCredentials)
    {
        String partitionSpecJson = tableHandle.partitionsSpecsAsJson().get(tableHandle.partitionSpecId());
        PartitionSpec partitionSpec = PartitionSpecParser.fromJson(schema, partitionSpecJson);
        LocationProvider locationProvider = getLocationProvider(tableHandle.name(), tableHandle.outputPath(), tableHandle.storageProperties());
        return new IcebergPageSink(
                schema,
                partitionSpec,
                locationProvider,
                fileNameProvider,
                fileWriterFactory,
                pageIndexerFactory,
                fileSystemFactory.create(session.getIdentity(), tableCredentials),
                tableHandle.partitionColumns(),
                jsonCodec,
                session,
                tableHandle.fileFormat(),
                tableHandle.storageProperties(),
                maxPartitionsPerWriter(session),
                tableHandle.sortFields(),
                tableHandle.sortOrderId(),
                targetMaxFileSize,
                sortingFileWriterBufferSize,
                sortingFileWriterMaxOpenFiles,
                sortingFileWriterLocalStagingPath,
                typeManager,
                pageSorter,
                diskSpaceManager,
                writerCloseExecutor,
                writerCommitExecutor);
    }

    @Override
    public ConnectorPageSink createPageSink(ConnectorTransactionHandle transactionHandle, ConnectorSession session, ConnectorTableExecuteHandle tableExecuteHandle, Optional<ConnectorTableCredentials> tableCredentials, ConnectorPageSinkId pageSinkId)
    {
        verify(tableCredentials.isPresent(), "tableCredentials is empty");
        IcebergTableExecuteHandle executeHandle = (IcebergTableExecuteHandle) tableExecuteHandle;
        return switch (executeHandle.procedureId()) {
            case OPTIMIZE -> {
                IcebergOptimizeHandle optimizeHandle = (IcebergOptimizeHandle) executeHandle.procedureHandle();
                Schema schema = SchemaParser.fromJson(optimizeHandle.schemaAsJson());
                PartitionSpec partitionSpec = PartitionSpecParser.fromJson(schema, optimizeHandle.partitionSpecAsJson());
                LocationProvider locationProvider = getLocationProvider(
                        executeHandle.schemaTableName(),
                        executeHandle.tableLocation(),
                        optimizeHandle.tableStorageProperties());
                yield new IcebergPageSink(
                        schema,
                        partitionSpec,
                        locationProvider,
                        fileNameProvider,
                        fileWriterFactory,
                        pageIndexerFactory,
                        fileSystemFactory.create(session.getIdentity(), tableCredentials.map(IcebergTableCredentials.class::cast).get()),
                        optimizeHandle.partitionColumns(),
                        jsonCodec,
                        session,
                        optimizeHandle.fileFormat(),
                        optimizeHandle.tableStorageProperties(),
                        maxPartitionsPerWriter(session),
                        optimizeHandle.sortFields(),
                        optimizeHandle.sortOrderId(),
                        targetMaxFileSize,
                        sortingFileWriterBufferSize,
                        sortingFileWriterMaxOpenFiles,
                        sortingFileWriterLocalStagingPath,
                        typeManager,
                        pageSorter,
                        diskSpaceManager,
                        writerCloseExecutor,
                        writerCommitExecutor);
            }
            case OPTIMIZE_MANIFESTS, DROP_EXTENDED_STATS, ROLLBACK_TO_SNAPSHOT, EXPIRE_SNAPSHOTS, REMOVE_ORPHAN_FILES, ADD_FILES, ADD_FILES_FROM_TABLE -> {
                // handled via ConnectorMetadata.executeTableExecute
                throw new IllegalArgumentException("Unknown procedure: " + executeHandle.procedureId());
            }
        };
    }

    @Override
    public ConnectorMergeSink createMergeSink(ConnectorTransactionHandle transactionHandle, ConnectorSession session, ConnectorMergeTableHandle mergeHandle, Optional<ConnectorTableCredentials> tableCredentials, ConnectorPageSinkId pageSinkId, MemoryContext memoryContext)
    {
        verify(tableCredentials.isPresent(), "tableCredentials is empty");
        IcebergMergeTableHandle merge = (IcebergMergeTableHandle) mergeHandle;
        IcebergWritableTableHandle tableHandle = merge.getInsertTableHandle();
        LocationProvider locationProvider = getLocationProvider(tableHandle.name(), tableHandle.outputPath(), tableHandle.storageProperties());
        Schema schema = SchemaParser.fromJson(tableHandle.schemaAsJson());
        Map<Integer, PartitionSpec> partitionsSpecs = transformValues(tableHandle.partitionsSpecsAsJson(), json -> PartitionSpecParser.fromJson(schema, json));

        int formatVersion = merge.getTableHandle().getFormatVersion();

        Schema outputSchema;
        if (formatVersion >= 3) {
            // Persist row IDs for updated rows; $last_updated_sequence_number is synthesized from file sequence number.
            List<Types.NestedField> columns = new ArrayList<>(schema.columns());
            columns.add(MetadataColumns.ROW_ID);
            outputSchema = new Schema(columns);
        }
        else {
            outputSchema = SchemaParser.fromJson(tableHandle.schemaAsJson());
        }
        IcebergTableCredentials icebergTableCredentials = tableCredentials.map(IcebergTableCredentials.class::cast).get();
        ConnectorPageSink pageSink = createPageSink(session, tableHandle, outputSchema, icebergTableCredentials);

        return new IcebergMergeSink(
                formatVersion,
                locationProvider,
                fileNameProvider,
                fileWriterFactory,
                fileSystemFactory.create(session.getIdentity(), icebergTableCredentials),
                jsonCodec,
                session,
                tableHandle.fileFormat(),
                tableHandle.storageProperties(),
                partitionsSpecs,
                pageSink,
                schema.columns().size(),
                memoryContext);
    }
}
