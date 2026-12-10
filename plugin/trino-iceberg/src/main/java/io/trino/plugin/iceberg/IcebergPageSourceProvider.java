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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.AbstractIterator;
import com.google.common.collect.BiMap;
import com.google.common.collect.ImmutableBiMap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.geospatial.serde.JtsGeometrySerde;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.orc.OrcColumn;
import io.trino.orc.OrcCorruptionException;
import io.trino.orc.OrcDataSource;
import io.trino.orc.OrcDataSourceId;
import io.trino.orc.OrcReader;
import io.trino.orc.OrcReader.ProjectedLayout;
import io.trino.orc.OrcReaderOptions;
import io.trino.orc.OrcRecordReader;
import io.trino.orc.TupleDomainOrcPredicate;
import io.trino.orc.TupleDomainOrcPredicate.TupleDomainOrcPredicateBuilder;
import io.trino.parquet.Column;
import io.trino.parquet.Field;
import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.cache.ParquetFooterCache;
import io.trino.parquet.cache.ParquetFooterCacheKey;
import io.trino.parquet.crypto.DecryptionKeyRetriever;
import io.trino.parquet.crypto.FileDecryptionProperties;
import io.trino.parquet.metadata.FileMetadata;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.predicate.TupleDomainParquetPredicate;
import io.trino.parquet.reader.MetadataReader;
import io.trino.parquet.reader.ParquetReader;
import io.trino.parquet.reader.RowGroupInfo;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.hive.TransformConnectorPageSource;
import io.trino.plugin.hive.orc.OrcPageSource;
import io.trino.plugin.hive.parquet.ParquetPageSource;
import io.trino.plugin.iceberg.IcebergParquetColumnIOConverter.FieldContext;
import io.trino.plugin.iceberg.delete.CallerDrainedExecutor;
import io.trino.plugin.iceberg.delete.DeleteFile;
import io.trino.plugin.iceberg.delete.DeleteManager;
import io.trino.plugin.iceberg.delete.DeleteManager.DeleteLoadContext;
import io.trino.plugin.iceberg.delete.DeleteManager.SerializedDeletionVector;
import io.trino.plugin.iceberg.delete.DeletePageSourceProvider;
import io.trino.plugin.iceberg.delete.DeletionVector;
import io.trino.plugin.iceberg.encryption.DeletionVectorDecryptionData;
import io.trino.plugin.iceberg.encryption.EncryptionManagerFactory;
import io.trino.plugin.iceberg.encryption.ParquetFileDecryptionData;
import io.trino.plugin.iceberg.fileio.ForwardingFileIoFactory;
import io.trino.plugin.iceberg.fileio.ForwardingInputFile;
import io.trino.plugin.iceberg.system.files.FilesTablePageSource;
import io.trino.plugin.iceberg.system.files.FilesTableSplit;
import io.trino.spi.BlocksHashFactory;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.SqlRow;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.EmptyPageSource;
import io.trino.spi.connector.FixedPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.connector.SystemColumnHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import jakarta.annotation.Nullable;
import org.apache.avro.file.DataFileStream;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.avro.AvroSchemaUtil;
import org.apache.iceberg.encryption.AesGcmInputFile;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.IOUtil;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.mapping.MappedField;
import org.apache.iceberg.mapping.MappedFields;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.parquet.ParquetSchemaUtil;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.util.StructLikeWrapper;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.function.Function;
import java.util.function.ObjLongConsumer;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Suppliers.memoize;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Maps.uniqueIndex;
import static io.airlift.slice.SizeOf.SIZE_OF_LONG;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.geospatial.serde.JtsGeometrySerde.OGC_CRS84_SRID;
import static io.trino.geospatial.serde.JtsGeometrySerde.wkbToEwkb;
import static io.trino.memory.context.AggregatedMemoryContext.newAggregatedMemoryContext;
import static io.trino.orc.OrcReader.INITIAL_BATCH_SIZE;
import static io.trino.orc.OrcReader.fullyProjectedLayout;
import static io.trino.parquet.ParquetTypeUtils.getColumnIO;
import static io.trino.parquet.ParquetTypeUtils.getDescriptors;
import static io.trino.parquet.predicate.PredicateUtils.buildPredicate;
import static io.trino.parquet.predicate.PredicateUtils.getFilteredRowGroups;
import static io.trino.plugin.hive.parquet.ParquetPageSourceFactory.createDataSource;
import static io.trino.plugin.iceberg.ColumnIdentity.TypeCategory.PRIMITIVE;
import static io.trino.plugin.iceberg.GeoSpatialUtils.isGeospatialType;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_BAD_DATA;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_CANNOT_OPEN_SPLIT;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_CURSOR_ERROR;
import static io.trino.plugin.iceberg.IcebergFileFormat.AVRO;
import static io.trino.plugin.iceberg.IcebergFileFormat.ORC;
import static io.trino.plugin.iceberg.IcebergFileFormat.PARQUET;
import static io.trino.plugin.iceberg.IcebergMetadataColumn.FILE_MODIFIED_TIME;
import static io.trino.plugin.iceberg.IcebergMetadataColumn.FILE_PATH;
import static io.trino.plugin.iceberg.IcebergSessionProperties.arePlaintextFilesAllowedForEncryptedTables;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getOrcLazyReadSmallRanges;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getOrcMaxBufferSize;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getOrcMaxMergeDistance;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getOrcMaxReadBlockSize;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getOrcStreamBufferSize;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getOrcTinyStripeThreshold;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getParquetMaxReadBlockRowCount;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getParquetMaxReadBlockSize;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getParquetSmallFileThreshold;
import static io.trino.plugin.iceberg.IcebergSessionProperties.isOrcBloomFiltersEnabled;
import static io.trino.plugin.iceberg.IcebergSessionProperties.isOrcNestedLazy;
import static io.trino.plugin.iceberg.IcebergSessionProperties.isParquetIgnoreStatistics;
import static io.trino.plugin.iceberg.IcebergSessionProperties.isParquetUseColumnIndex;
import static io.trino.plugin.iceberg.IcebergSessionProperties.isParquetVectorizedDecodingEnabled;
import static io.trino.plugin.iceberg.IcebergSessionProperties.isUseFileSizeFromMetadata;
import static io.trino.plugin.iceberg.IcebergSessionProperties.useParquetBloomFilter;
import static io.trino.plugin.iceberg.IcebergSplitSource.partitionMatchesPredicate;
import static io.trino.plugin.iceberg.IcebergTypes.convertIcebergValueToTrino;
import static io.trino.plugin.iceberg.IcebergUtil.deserializePartitionValue;
import static io.trino.plugin.iceberg.IcebergUtil.getColumnHandle;
import static io.trino.plugin.iceberg.IcebergUtil.getPartitionFieldValues;
import static io.trino.plugin.iceberg.IcebergUtil.getPartitionKeys;
import static io.trino.plugin.iceberg.IcebergUtil.getPartitionRow;
import static io.trino.plugin.iceberg.IcebergUtil.getPartitionValues;
import static io.trino.plugin.iceberg.IcebergUtil.getProjectedColumns;
import static io.trino.plugin.iceberg.IcebergUtil.schemaFromHandles;
import static io.trino.plugin.iceberg.util.OrcIcebergIds.fileColumnsByIcebergId;
import static io.trino.plugin.iceberg.util.OrcTypeConverter.ORC_ICEBERG_ID_KEY;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TypeUtils.containsType;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static java.lang.Math.addExact;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.checkIndex;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;
import static java.util.function.Predicate.not;
import static java.util.stream.Collectors.groupingBy;
import static java.util.stream.Collectors.mapping;
import static java.util.stream.Collectors.toUnmodifiableList;
import static org.apache.iceberg.FileContent.EQUALITY_DELETES;
import static org.apache.iceberg.FileContent.POSITION_DELETES;
import static org.apache.iceberg.MetadataColumns.ROW_POSITION;
import static org.apache.iceberg.TableProperties.ENCRYPTION_TABLE_KEY;
import static org.apache.iceberg.encryption.Ciphers.GCM_STREAM_MAGIC_STRING;
import static org.joda.time.DateTimeZone.UTC;

public class IcebergPageSourceProvider
        implements ConnectorPageSourceProvider
{
    private static final String AVRO_FIELD_ID = "field-id";

    // This is used whenever a query doesn't reference any data columns.
    // We need to limit the number of rows per page in case there are projections
    // in the query that can cause page sizes to explode. For example: SELECT rand() FROM some_table
    // TODO (https://github.com/trinodb/trino/issues/16824) allow connector to return pages of arbitrary row count and handle this gracefully in engine
    private static final int MAX_RLE_PAGE_SIZE = DEFAULT_MAX_PAGE_SIZE_IN_BYTES / SIZE_OF_LONG;

    private final IcebergFileSystemFactory fileSystemFactory;
    private final ForwardingFileIoFactory fileIoFactory;
    private final FileFormatDataSourceStats fileFormatDataSourceStats;
    private final OrcReaderOptions orcReaderOptions;
    private final ParquetReaderOptions parquetReaderOptions;
    private final TypeManager typeManager;
    private final ParquetFooterCache parquetFooterCache;
    private final BlocksHashFactory blocksHashFactory;
    private final EncryptionManagerFactory encryptionManagerFactory;
    private final AggregatedMemoryContext providerMemoryContext;
    private final LocalMemoryContext deleteFilterCacheMemoryContext;
    private final int domainCompactionThreshold;
    private final DeleteManager unpartitionedTableDeleteManager;
    private final Map<Integer, Function<PartitionData, PartitionKey>> partitionKeyFactories = new ConcurrentHashMap<>();
    private final Map<PartitionKey, DeleteManager> partitionedDeleteManagers = new ConcurrentHashMap<>();
    private final Executor deleteLoadingExecutor;

    public IcebergPageSourceProvider(
            IcebergFileSystemFactory fileSystemFactory,
            ForwardingFileIoFactory fileIoFactory,
            FileFormatDataSourceStats fileFormatDataSourceStats,
            OrcReaderOptions orcReaderOptions,
            ParquetReaderOptions parquetReaderOptions,
            TypeManager typeManager,
            ParquetFooterCache parquetFooterCache,
            BlocksHashFactory blocksHashFactory,
            EncryptionManagerFactory encryptionManagerFactory,
            MemoryContext sharedMemoryContext,
            int domainCompactionThreshold,
            Executor deleteLoadingExecutor)
    {
        this.fileSystemFactory = requireNonNull(fileSystemFactory, "fileSystemFactory is null");
        this.fileIoFactory = requireNonNull(fileIoFactory, "fileIoFactory is null");
        this.fileFormatDataSourceStats = requireNonNull(fileFormatDataSourceStats, "fileFormatDataSourceStats is null");
        this.orcReaderOptions = requireNonNull(orcReaderOptions, "orcReaderOptions is null");
        this.parquetReaderOptions = requireNonNull(parquetReaderOptions, "parquetReaderOptions is null");
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.parquetFooterCache = requireNonNull(parquetFooterCache, "parquetFooterCache is null");
        this.blocksHashFactory = requireNonNull(blocksHashFactory, "blocksHashFactory is null");
        this.encryptionManagerFactory = requireNonNull(encryptionManagerFactory, "encryptionManagerFactory is null");
        this.deleteLoadingExecutor = requireNonNull(deleteLoadingExecutor, "deleteLoadingExecutor is null");
        this.providerMemoryContext = newAggregatedMemoryContext(requireNonNull(sharedMemoryContext, "sharedMemoryContext is null"));
        this.deleteFilterCacheMemoryContext = providerMemoryContext.newLocalMemoryContext("EqualityDeleteFilterCache");
        checkArgument(domainCompactionThreshold >= 1, "domainCompactionThreshold must be at least 1");
        this.domainCompactionThreshold = domainCompactionThreshold;
        this.unpartitionedTableDeleteManager = new DeleteManager(typeManager, blocksHashFactory, this::reportDeleteFilterMemoryUsage, deleteLoadingExecutor);
    }

    @Override
    public ConnectorPageSource createPageSource(
            ConnectorTransactionHandle transaction,
            ConnectorSession session,
            ConnectorSplit connectorSplit,
            ConnectorTableHandle connectorTable,
            Optional<ConnectorTableCredentials> connectorTableCredentials,
            List<ColumnHandle> columns,
            DynamicFilter dynamicFilter,
            MemoryContext memoryContext)
    {
        verify(connectorTableCredentials.isPresent(), "connectorTableCredentials is empty");
        IcebergTableCredentials icebergTableCredentials = connectorTableCredentials.map(IcebergTableCredentials.class::cast).get();
        if (connectorSplit instanceof FilesTableSplit filesTableSplit) {
            FileIO fileIO = fileIoFactory.create(fileSystemFactory.create(session.getIdentity(), icebergTableCredentials));
            if (filesTableSplit.encryptionKeyId().isPresent()) {
                EncryptionManager encryptionManager = encryptionManagerFactory.create(
                        ImmutableList.of(),
                        ImmutableMap.of(ENCRYPTION_TABLE_KEY, filesTableSplit.encryptionKeyId().get()));
                fileIO = EncryptingFileIO.combine(fileIO, encryptionManager);
            }
            return new FilesTablePageSource(
                    typeManager,
                    fileIO,
                    columns.stream().map(SystemColumnHandle.class::cast).map(SystemColumnHandle::columnName).collect(toImmutableList()),
                    filesTableSplit);
        }

        IcebergSplit split = (IcebergSplit) connectorSplit;
        List<IcebergColumnHandle> icebergColumns = columns.stream()
                .map(IcebergColumnHandle.class::cast)
                .collect(toImmutableList());
        IcebergTableHandle tableHandle = (IcebergTableHandle) connectorTable;
        Schema schema = SchemaParser.fromJson(tableHandle.getTableSchemaJson());
        // The split source typed the partition values with the specs of the table, which are bound to its current schema
        Schema partitionSpecSchema = tableHandle.getPartitionSpecSchemaJson().map(SchemaParser::fromJson).orElse(schema);
        PartitionSpec partitionSpec = PartitionSpecParser.fromJson(partitionSpecSchema, tableHandle.getPartitionSpecJsons().get(split.specId()));
        org.apache.iceberg.types.Type[] partitionColumnTypes = partitionSpec.fields().stream()
                .map(field -> field.transform().getResultType(partitionSpecSchema.findType(field.sourceId())))
                .toArray(org.apache.iceberg.types.Type[]::new);

        return createPageSource(
                session,
                icebergColumns,
                schema,
                partitionSpec,
                PartitionData.fromBlocks(split.partitionValues(), partitionColumnTypes, typeManager),
                split.deletes(),
                dynamicFilter,
                tableHandle.getUnenforcedPredicate(),
                split.fileStatisticsDomain(),
                split.path(),
                split.start(),
                split.length(),
                split.fileSize(),
                split.fileRecordCount(),
                split.fileFormat(),
                icebergTableCredentials,
                split.dataSequenceNumber(),
                split.fileFirstRowId(),
                tableHandle.getNameMappingJson().map(NameMappingParser::fromJson),
                newAggregatedMemoryContext(memoryContext),
                split.parquetFileDecryptionData());
    }

    public ConnectorPageSource createPageSource(
            ConnectorSession session,
            List<IcebergColumnHandle> icebergColumns,
            Schema tableSchema,
            PartitionSpec partitionSpec,
            PartitionData partitionData,
            List<DeleteFile> deletes,
            DynamicFilter dynamicFilter,
            TupleDomain<IcebergColumnHandle> unenforcedPredicate,
            TupleDomain<IcebergColumnHandle> fileStatisticsDomain,
            String path,
            long start,
            long length,
            long fileSize,
            long fileRecordCount,
            IcebergFileFormat fileFormat,
            IcebergTableCredentials tableCredentials,
            OptionalLong dataSequenceNumber,
            OptionalLong fileFirstRowId,
            Optional<NameMapping> nameMapping,
            AggregatedMemoryContext memoryContext,
            Optional<ParquetFileDecryptionData> parquetFileDecryptionData)
    {
        Map<Integer, Optional<String>> partitionKeys = getPartitionKeys(partitionData, partitionSpec);
        // Only the $partition column and the partition fields projected out of it read the partition field values
        Map<Integer, Object> partitionFieldValues = ImmutableMap.of();
        if (icebergColumns.stream().anyMatch(column -> column.isPartitionColumn() || column.isPartitionField())) {
            partitionFieldValues = getPartitionFieldValues(partitionSpec, partitionData);
        }
        TupleDomain<IcebergColumnHandle> effectivePredicate = getUnenforcedPredicate(
                tableSchema,
                partitionKeys,
                dynamicFilter,
                unenforcedPredicate,
                fileStatisticsDomain);
        if (effectivePredicate.isNone()) {
            return new EmptyPageSource();
        }

        // exit early when only reading partition keys from a simple split
        TrinoFileSystem fileSystem = fileSystemFactory.create(session.getIdentity(), tableCredentials);
        TrinoInputFile inputFile = isUseFileSizeFromMetadata(session)
                ? fileSystem.newInputFile(Location.of(path), fileSize)
                : fileSystem.newInputFile(Location.of(path));
        try {
            if (effectivePredicate.isAll() &&
                    start == 0 && length == inputFile.length() &&
                    deletes.isEmpty() &&
                    icebergColumns.stream().allMatch(column -> column.isPartitionColumn() || column.isPartitionField() || partitionKeys.containsKey(column.getId()))) {
                return generatePages(
                        fileRecordCount,
                        icebergColumns,
                        partitionFieldValues,
                        partitionKeys,
                        memoryContext.newLocalMemoryContext(FixedPageSource.class.getSimpleName())::setBytes);
            }
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }

        List<IcebergColumnHandle> requiredColumns = new ArrayList<>(icebergColumns);

        Set<IcebergColumnHandle> deleteFilterRequiredColumns = requiredColumnsForDeletes(tableSchema, deletes);
        // compare by field id not handle; IcebergColumnHandle can differ when fields have comments
        // skip metadata columns, as partition field ids can equal data column ids
        Set<Integer> projectedIds = icebergColumns.stream()
                .filter(column -> !column.isMetadataColumn())
                .map(IcebergColumnHandle::getId)
                .collect(toImmutableSet());
        deleteFilterRequiredColumns.stream()
                .filter(column -> !projectedIds.contains(column.getId()))
                .forEach(requiredColumns::add);

        Optional<FileDecryptionProperties> parquetFileDecryptionProperties = createParquetFileDecryptionProperties(parquetFileDecryptionData, arePlaintextFilesAllowedForEncryptedTables(session));
        ReaderPageSourceWithRowPositions readerPageSourceWithRowPositions = createDataPageSource(
                session,
                inputFile,
                start,
                length,
                fileSize,
                fileRecordCount,
                partitionSpec.specId(),
                PartitionData.toJson(partitionData),
                fileFormat,
                tableSchema,
                requiredColumns,
                effectivePredicate,
                nameMapping,
                partitionFieldValues,
                partitionKeys,
                dataSequenceNumber,
                fileFirstRowId,
                memoryContext.newAggregatedMemoryContext(),
                parquetFileDecryptionProperties);

        ConnectorPageSource pageSource = readerPageSourceWithRowPositions.pageSource();

        // No need to load deletes if empty or all data rows are pruned so no pages will be produced
        if (!deletes.isEmpty() && !readerPageSourceWithRowPositions.allRowsPruned()) {
            LocalMemoryContext deletionVectorMemoryContext = memoryContext.newLocalMemoryContext(DeletionVector.class.getSimpleName());
            CallerDrainedExecutor decodeExecutor = new CallerDrainedExecutor();
            pageSource = new AsyncFilteredPageSource(
                    pageSource,
                    decodeExecutor,
                    memoryContext.newLocalMemoryContext(AsyncFilteredPageSource.class.getSimpleName()),
                    getDeleteManager(partitionSpec, partitionData).createDeletePageFilter(
                            path,
                            dataSequenceNumber,
                            deletes,
                            requiredColumns,
                            tableSchema,
                            readerPageSourceWithRowPositions.startRowPosition(),
                            readerPageSourceWithRowPositions.endRowPosition(),
                            new DeleteLoadContext(
                                    deleteFile -> readDeletionVector(fileSystem, deleteFile, memoryContext, arePlaintextFilesAllowedForEncryptedTables(session)),
                                    deletePageSourceProvider(session, fileSystem, memoryContext::newAggregatedMemoryContext),
                                    // Equality delete loads are shared across splits and can outlive the split that started them,
                                    // so the page source is accounted to providerMemoryContext rather than the split's memoryContext
                                    deletePageSourceProvider(session, fileSystem, providerMemoryContext::newAggregatedMemoryContext),
                                    decodeExecutor,
                                    deletionVectorMemoryContext::setBytes)));
            pageSource = TransformConnectorPageSource.create(pageSource, page -> {
                if (icebergColumns.size() == page.getChannelCount()) {
                    return page;
                }
                return new PrefixColumnsSourcePage(page, icebergColumns.size());
            });
        }
        return pageSource;
    }

    /**
     * Delete filters are shared by all splits of the scan, so their size is reported at provider scope,
     * after each delete file loads. The lock makes the reported value consistent with the filters held at that point.
     */
    private synchronized void reportDeleteFilterMemoryUsage()
    {
        deleteFilterCacheMemoryContext.setBytes(unpartitionedTableDeleteManager.getEstimatedSizeInBytes() +
                partitionedDeleteManagers.values().stream()
                        .mapToLong(DeleteManager::getEstimatedSizeInBytes)
                        .sum());
    }

    private DeleteManager getDeleteManager(PartitionSpec partitionSpec, PartitionData partitionData)
    {
        if (partitionSpec.isUnpartitioned()) {
            return unpartitionedTableDeleteManager;
        }

        Types.StructType structType = partitionSpec.partitionType();
        PartitionKey partitionKey = partitionKeyFactories.computeIfAbsent(
                        partitionSpec.specId(),
                        key -> {
                            // creating the template wrapper is expensive, reuse it for all partitions of the same spec
                            // reuse is only safe because we only use the copyFor method which is thread safe
                            StructLikeWrapper templateWrapper = StructLikeWrapper.forType(structType);
                            return data -> new PartitionKey(key, templateWrapper.copyFor(data));
                        })
                .apply(partitionData);

        return partitionedDeleteManagers.computeIfAbsent(partitionKey, _ -> new DeleteManager(typeManager, blocksHashFactory, this::reportDeleteFilterMemoryUsage, deleteLoadingExecutor));
    }

    private record PartitionKey(int specId, StructLikeWrapper partitionData) {}

    private TupleDomain<IcebergColumnHandle> getUnenforcedPredicate(
            Schema tableSchema,
            Map<Integer, Optional<String>> partitionKeys,
            DynamicFilter dynamicFilter,
            TupleDomain<IcebergColumnHandle> unenforcedPredicate,
            TupleDomain<IcebergColumnHandle> fileStatisticsDomain)
    {
        return prunePredicate(
                tableSchema,
                partitionKeys,
                // We reach here when we could not prune the split using file level stats, table predicate
                // and the dynamic filter in the coordinator during split generation. The file level stats
                // in IcebergSplit#fileStatisticsDomain could help to prune this split when a more selective dynamic filter
                // is available now, without having to access parquet/orc file footer for row-group/stripe stats.
                TupleDomain.intersect(ImmutableList.of(
                        unenforcedPredicate,
                        fileStatisticsDomain,
                        dynamicFilter.getCurrentPredicate().transformKeys(IcebergColumnHandle.class::cast))),
                fileStatisticsDomain)
                .simplify(domainCompactionThreshold);
    }

    private TupleDomain<IcebergColumnHandle> prunePredicate(
            Schema tableSchema,
            Map<Integer, Optional<String>> partitionKeys,
            TupleDomain<IcebergColumnHandle> unenforcedPredicate,
            TupleDomain<IcebergColumnHandle> fileStatisticsDomain)
    {
        if (unenforcedPredicate.isAll() || unenforcedPredicate.isNone()) {
            return unenforcedPredicate;
        }

        Set<IcebergColumnHandle> partitionColumns = partitionKeys.keySet().stream()
                .map(fieldId -> getColumnHandle(tableSchema.findField(fieldId), typeManager))
                .collect(toImmutableSet());
        Supplier<Map<ColumnHandle, NullableValue>> partitionValues = memoize(() -> getPartitionValues(partitionColumns, partitionKeys));
        if (!partitionMatchesPredicate(partitionColumns, partitionValues, unenforcedPredicate)) {
            return TupleDomain.none();
        }

        return unenforcedPredicate
                // Filter out partition columns domains from the dynamic filter because they should be irrelevant at data file level.
                // Metadata column ids may collide with data column ids, which the readers match predicates by
                .filter((columnHandle, _) -> !columnHandle.isMetadataColumn() && !partitionKeys.containsKey(columnHandle.getId()))
                // remove domains from predicate that fully contain split data because they are irrelevant for filtering
                .filter((handle, domain) -> !domain.contains(fileStatisticsDomain.getDomain(handle, domain.getType())));
    }

    private Set<IcebergColumnHandle> requiredColumnsForDeletes(Schema schema, List<DeleteFile> deletes)
    {
        ImmutableSet.Builder<IcebergColumnHandle> requiredColumns = ImmutableSet.builder();
        ImmutableSet.Builder<Integer> equalityFieldIds = ImmutableSet.builder();
        for (DeleteFile deleteFile : deletes) {
            if (deleteFile.content() == POSITION_DELETES) {
                requiredColumns.add(getColumnHandle(ROW_POSITION, typeManager));
            }
            else if (deleteFile.content() == EQUALITY_DELETES) {
                equalityFieldIds.addAll(deleteFile.equalityFieldIds());
            }
        }
        Set<Integer> fieldIds = equalityFieldIds.build();
        if (!fieldIds.isEmpty()) {
            requiredColumns.addAll(getProjectedColumns(schema, typeManager, fieldIds));
        }

        return requiredColumns.build();
    }

    private static SerializedDeletionVector readDeletionVector(TrinoFileSystem fileSystem, DeleteFile delete, AggregatedMemoryContext memoryContext, boolean plaintextFilesAllowed)
    {
        verify(delete.isDeletionVector(), "Not a deletion vector: %s", delete);
        TrinoInputFile trinoInputFile = fileSystem.newInputFile(Location.of(delete.path()), delete.fileSizeInBytes());
        Slice slice;
        try {
            long contentOffset = delete.contentOffset().orElseThrow();
            int contentSize = toIntExact(delete.contentSizeInBytes().orElseThrow());
            Optional<DeletionVectorDecryptionData> decryptionData = delete.fileDecryptionData().map(DeletionVectorDecryptionData.class::cast);
            if (decryptionData.isPresent() && (!plaintextFilesAllowed || isAesGcmStream(trinoInputFile))) {
                // Encrypted Puffin files are AES-GCM streams, and the content offset refers to the
                // decrypted stream
                AesGcmInputFile inputFile = new AesGcmInputFile(
                        new ForwardingInputFile(trinoInputFile),
                        decryptionData.get().fileEncryptionKey(),
                        decryptionData.get().fileAadPrefix(),
                        decryptionData.get().fileLength());
                try (SeekableInputStream inputStream = inputFile.newStream()) {
                    inputStream.seek(contentOffset);
                    byte[] content = new byte[contentSize];
                    IOUtil.readFully(inputStream, content, 0, contentSize);
                    slice = wrappedBuffer(content);
                }
                catch (RuntimeException e) {
                    // Iceberg reports a failed AES-GCM tag check as a RuntimeException
                    if (e.getCause() instanceof GeneralSecurityException) {
                        throw new TrinoException(ICEBERG_BAD_DATA, "Failed to decrypt deletion vector file: " + delete.path(), e);
                    }
                    throw e;
                }
            }
            else {
                try (TrinoInput trinoInput = trinoInputFile.newInput()) {
                    slice = trinoInput.readFully(contentOffset, contentSize);
                }
            }
        }
        catch (IOException e) {
            throw new TrinoException(ICEBERG_CANNOT_OPEN_SPLIT, "Failed to read deletion vector file: " + delete.path(), e);
        }
        // accounted until the vector is deserialized on the thread reading the split
        LocalMemoryContext readBufferMemoryContext = memoryContext.newLocalMemoryContext(DeletionVector.class.getSimpleName());
        readBufferMemoryContext.setBytes(slice.length());
        return new SerializedDeletionVector(slice, readBufferMemoryContext::close);
    }

    /**
     * Checks for the magic that starts an AES-GCM stream, which tells an encrypted Puffin file
     * from a plaintext one.
     */
    private static boolean isAesGcmStream(TrinoInputFile inputFile)
            throws IOException
    {
        Slice magic = utf8Slice(GCM_STREAM_MAGIC_STRING);
        try (TrinoInput trinoInput = inputFile.newInput()) {
            return trinoInput.readFully(0, magic.length()).equals(magic);
        }
    }

    private DeletePageSourceProvider deletePageSourceProvider(ConnectorSession session, TrinoFileSystem fileSystem, Supplier<AggregatedMemoryContext> memoryContext)
    {
        return (delete, deleteColumns, tupleDomain) -> openDeleteFile(session, fileSystem, delete, deleteColumns, tupleDomain, memoryContext.get());
    }

    public ConnectorPageSource openDeleteFile(
            ConnectorSession session,
            TrinoFileSystem fileSystem,
            DeleteFile delete,
            List<IcebergColumnHandle> columns,
            TupleDomain<IcebergColumnHandle> tupleDomain,
            AggregatedMemoryContext memoryContext)
    {
        return createDataPageSource(
                session,
                fileSystem.newInputFile(Location.of(delete.path()), delete.fileSizeInBytes()),
                0,
                delete.fileSizeInBytes(),
                delete.fileSizeInBytes(),
                delete.recordCount(),
                0,
                "",
                IcebergFileFormat.fromIceberg(delete.format()),
                schemaFromHandles(columns),
                columns,
                tupleDomain,
                Optional.empty(),
                ImmutableMap.of(),
                ImmutableMap.of(),
                OptionalLong.empty(),
                OptionalLong.empty(),
                memoryContext,
                createParquetFileDecryptionProperties(delete.fileDecryptionData().map(ParquetFileDecryptionData.class::cast), arePlaintextFilesAllowedForEncryptedTables(session)))
                .pageSource();
    }

    private ReaderPageSourceWithRowPositions createDataPageSource(
            ConnectorSession session,
            TrinoInputFile inputFile,
            long start,
            long length,
            long fileSize,
            long fileRecordCount,
            int partitionSpecId,
            String partitionData,
            IcebergFileFormat fileFormat,
            Schema fileSchema,
            List<IcebergColumnHandle> dataColumns,
            TupleDomain<IcebergColumnHandle> predicate,
            Optional<NameMapping> nameMapping,
            Map<Integer, Object> partitionFieldValues,
            Map<Integer, Optional<String>> partitionKeys,
            OptionalLong dataSequenceNumber,
            OptionalLong fileFirstRowId,
            AggregatedMemoryContext memoryContext,
            Optional<FileDecryptionProperties> parquetFileDecryptionProperties)
    {
        return switch (fileFormat) {
            case ORC -> createOrcPageSource(
                    inputFile,
                    start,
                    length,
                    fileSize,
                    fileRecordCount,
                    partitionSpecId,
                    partitionData,
                    fileSchema,
                    dataColumns,
                    predicate,
                    domainCompactionThreshold,
                    withSessionOrcReaderOptions(orcReaderOptions, session),
                    fileFormatDataSourceStats,
                    typeManager,
                    nameMapping,
                    partitionFieldValues,
                    partitionKeys,
                    dataSequenceNumber,
                    fileFirstRowId,
                    memoryContext);
            case PARQUET -> createParquetPageSource(
                    inputFile,
                    start,
                    length,
                    fileSize,
                    fileRecordCount,
                    partitionSpecId,
                    partitionData,
                    fileSchema,
                    dataColumns,
                    withSessionParquetReaderOptions(parquetReaderOptions, session),
                    predicate,
                    domainCompactionThreshold,
                    fileFormatDataSourceStats,
                    parquetFooterCache,
                    nameMapping,
                    partitionFieldValues,
                    partitionKeys,
                    dataSequenceNumber,
                    fileFirstRowId,
                    memoryContext,
                    parquetFileDecryptionProperties);
            case AVRO -> createAvroPageSource(
                    inputFile,
                    start,
                    length,
                    fileSize,
                    fileRecordCount,
                    partitionSpecId,
                    partitionData,
                    fileSchema,
                    nameMapping,
                    partitionFieldValues,
                    dataColumns,
                    partitionKeys,
                    typeManager,
                    dataSequenceNumber,
                    fileFirstRowId,
                    memoryContext);
        };
    }

    private static ConnectorPageSource generatePages(
            long totalRowCount,
            List<IcebergColumnHandle> icebergColumns,
            Map<Integer, Object> partitionFieldValues,
            Map<Integer, Optional<String>> partitionKeys,
            MemoryContext memoryContext)
    {
        int maxPageSize = MAX_RLE_PAGE_SIZE;
        Block[] pageBlocks = new Block[icebergColumns.size()];
        for (int i = 0; i < icebergColumns.size(); i++) {
            IcebergColumnHandle column = icebergColumns.get(i);
            Type trinoType = column.getType();
            Object value;
            if (column.isPartitionColumn()) {
                value = getPartitionRow(IcebergPartitionColumn.fromColumnHandle(column), partitionFieldValues);
            }
            else if (column.isPartitionField()) {
                value = partitionFieldValues.get(column.getId());
            }
            else {
                value = deserializePartitionValue(trinoType, partitionKeys.get(column.getId()).orElse(null), column.getName());
            }
            pageBlocks[i] = RunLengthEncodedBlock.create(writeNativeValue(trinoType, value), maxPageSize);
        }
        Page maxPage = new Page(maxPageSize, pageBlocks);

        return new FixedPageSource(
                new AbstractIterator<>()
                {
                    private long rowIndex;

                    @Override
                    protected Page computeNext()
                    {
                        if (rowIndex == totalRowCount) {
                            return endOfData();
                        }
                        int pageSize = toIntExact(min(maxPageSize, totalRowCount - rowIndex));
                        Page page = maxPage.getRegion(0, pageSize);
                        rowIndex += pageSize;
                        return page;
                    }
                },
                maxPage.getRetainedSizeInBytes(),
                memoryContext)
        {
            // Pages are generated from partition values without reading the file, so no input bytes are consumed
            @Override
            public long getCompletedBytes()
            {
                return 0;
            }
        };
    }

    private static ReaderPageSourceWithRowPositions createOrcPageSource(
            TrinoInputFile inputFile,
            long start,
            long length,
            long fileSize,
            long fileRecordCount,
            int partitionSpecId,
            String partitionData,
            Schema tableSchema,
            List<IcebergColumnHandle> columns,
            TupleDomain<IcebergColumnHandle> effectivePredicate,
            int domainCompactionThreshold,
            OrcReaderOptions options,
            FileFormatDataSourceStats stats,
            TypeManager typeManager,
            Optional<NameMapping> nameMapping,
            Map<Integer, Object> partitionFieldValues,
            Map<Integer, Optional<String>> partitionKeys,
            OptionalLong dataSequenceNumber,
            OptionalLong fileFirstRowId,
            AggregatedMemoryContext memoryContext)
    {
        OrcDataSource orcDataSource = null;
        try {
            orcDataSource = new TrinoOrcDataSource(inputFile, options, stats);

            OrcReader reader = OrcReader.createOrcReader(orcDataSource, options)
                    .orElseThrow(() -> new TrinoException(ICEBERG_BAD_DATA, "ORC file is zero length"));

            Map<Integer, OrcColumn> fileColumnsByIcebergId = fileColumnsByIcebergId(reader, nameMapping);
            Set<Integer> fileFieldIds = fileColumnsByIcebergId.keySet();

            TupleDomainOrcPredicateBuilder predicateBuilder = TupleDomainOrcPredicate.builder()
                    .setBloomFiltersEnabled(options.isBloomFiltersEnabled())
                    .setDomainCompactionThreshold(domainCompactionThreshold);
            Map<IcebergColumnHandle, Domain> effectivePredicateDomains = effectivePredicate.getDomains()
                    .orElseThrow(() -> new IllegalArgumentException("Effective predicate is none"));
            for (IcebergColumnHandle column : columns) {
                for (Entry<IcebergColumnHandle, Domain> domainEntry : effectivePredicateDomains.entrySet()) {
                    IcebergColumnHandle predicateColumn = domainEntry.getKey();
                    OrcColumn predicateOrcColumn = fileColumnsByIcebergId.get(predicateColumn.getId());
                    if (predicateOrcColumn != null && column.getBaseColumnIdentity().equals(predicateColumn.getBaseColumnIdentity())) {
                        predicateBuilder.addColumn(predicateOrcColumn.getColumnId(), domainEntry.getValue());
                    }
                }
            }

            Map<Integer, List<List<Integer>>> projectionsByFieldId = columns.stream()
                    .collect(groupingBy(
                            column -> column.getBaseColumnIdentity().getId(),
                            mapping(IcebergColumnHandle::getPath, toUnmodifiableList())));

            List<IcebergColumnHandle> baseColumns = new ArrayList<>(columns.size());
            Map<Integer, Integer> baseColumnIdToOrdinal = new HashMap<>();
            List<OrcColumn> fileReadColumns = new ArrayList<>(columns.size());
            List<Type> fileReadTypes = new ArrayList<>(columns.size());
            List<ProjectedLayout> projectedLayouts = new ArrayList<>(columns.size());
            TransformConnectorPageSource.Builder transforms = TransformConnectorPageSource.builder();
            boolean appendRowNumberColumn = false;

            for (IcebergColumnHandle column : columns) {
                if (column.isIsDeletedColumn()) {
                    transforms.constantValue(writeNativeValue(BOOLEAN, false));
                }
                else if (!column.isMetadataColumn() && partitionKeys.containsKey(column.getId())) {
                    Type trinoType = column.getType();
                    transforms.constantValue(writeNativeValue(
                            trinoType,
                            deserializePartitionValue(trinoType, partitionKeys.get(column.getId()).orElse(null), column.getName())));
                }
                else if (column.isPartitionColumn()) {
                    transforms.constantValue(writeNativeValue(column.getType(), getPartitionRow(IcebergPartitionColumn.fromColumnHandle(column), partitionFieldValues)));
                }
                else if (column.isPartitionField()) {
                    transforms.constantValue(writeNativeValue(column.getType(), partitionFieldValues.get(column.getId())));
                }
                else if (column.isPathColumn()) {
                    transforms.constantValue(writeNativeValue(FILE_PATH.getType(), utf8Slice(inputFile.location().toString())));
                }
                else if (column.isFileModifiedTimeColumn()) {
                    transforms.constantValue(writeNativeValue(FILE_MODIFIED_TIME.getType(), packDateTimeWithZone(inputFile.lastModified().toEpochMilli(), UTC_KEY)));
                }
                else if (column.isMergeRowIdColumn()) {
                    appendRowNumberColumn = true;
                    Integer sourceRowIdOrdinal = baseColumnIdToOrdinal.get(IcebergMetadataColumn.ROW_ID.getId());
                    if (sourceRowIdOrdinal == null && fileColumnsByIcebergId.containsKey(IcebergMetadataColumn.ROW_ID.getId())) {
                        IcebergColumnHandle rowIdColumn = IcebergColumnHandle.rowIdColumnHandle();
                        sourceRowIdOrdinal = baseColumns.size();
                        baseColumns.add(rowIdColumn);
                        baseColumnIdToOrdinal.put(rowIdColumn.getId(), sourceRowIdOrdinal);

                        OrcColumn orcBaseColumn = requireNonNull(fileColumnsByIcebergId.get(rowIdColumn.getId()));
                        fileReadColumns.add(orcBaseColumn);
                        fileReadTypes.add(getOrcReadType(rowIdColumn.getType(), typeManager));
                        projectedLayouts.add(IcebergOrcProjectedLayout.createProjectedLayout(
                                orcBaseColumn,
                                projectionsByFieldId.getOrDefault(rowIdColumn.getId(), ImmutableList.of())));
                    }
                    transforms.transform(MergeRowIdTransform.create(
                            utf8Slice(inputFile.location().toString()),
                            partitionSpecId,
                            utf8Slice(partitionData),
                            fileFirstRowId,
                            sourceRowIdOrdinal,
                            fileRecordCount,
                            fileSize,
                            ORC));
                }
                else if (column.isRowPositionColumn()) {
                    appendRowNumberColumn = true;
                    transforms.transform(new GetRowPositionFromSource());
                }
                else if (!fileColumnsByIcebergId.containsKey(column.getBaseColumnIdentity().getId())) {
                    if (column.isRowIdColumn() && fileFirstRowId.isPresent()) {
                        appendRowNumberColumn = true;
                        transforms.transform(new RowIdTransform(fileFirstRowId.orElseThrow(), -1));
                    }
                    else if (column.isLastUpdatedSequenceNumberColumn()) {
                        transforms.constantValue(writeNativeValue(column.getType(), dataSequenceNumber.orElseThrow(() ->
                                new TrinoException(ICEBERG_BAD_DATA, "Cannot read $last_updated_sequence_number metadata column: Iceberg manifest is missing dataSequenceNumber"))));
                    }
                    else {
                        Object initialDefault = getInitialDefault(tableSchema, column.getBaseColumnIdentity().getId());
                        transforms.constantValue(writeNativeValue(column.getType(), initialDefault));
                    }
                }
                else {
                    IcebergColumnHandle baseColumn = column.getBaseColumn();
                    Integer ordinal = baseColumnIdToOrdinal.get(baseColumn.getId());
                    if (ordinal == null) {
                        ordinal = baseColumns.size();
                        baseColumns.add(baseColumn);
                        baseColumnIdToOrdinal.put(baseColumn.getId(), ordinal);

                        OrcColumn orcBaseColumn = requireNonNull(fileColumnsByIcebergId.get(baseColumn.getId()));
                        fileReadColumns.add(orcBaseColumn);
                        fileReadTypes.add(getOrcReadType(baseColumn.getType(), typeManager));
                        projectedLayouts.add(IcebergOrcProjectedLayout.createProjectedLayout(
                                orcBaseColumn,
                                projectionsByFieldId.get(baseColumn.getId())));
                    }

                    if (column.isRowIdColumn() && fileFirstRowId.isPresent()) {
                        appendRowNumberColumn = true;
                        transforms.transform(new RowIdTransform(fileFirstRowId.orElseThrow(), ordinal));
                    }
                    else if (column.isLastUpdatedSequenceNumberColumn()) {
                        transforms.transform(new DataSequenceNumberTransform(dataSequenceNumber.orElseThrow(() ->
                                new TrinoException(ICEBERG_BAD_DATA, "Cannot read $last_updated_sequence_number metadata column: Iceberg manifest is missing dataSequenceNumber")), ordinal));
                    }
                    else {
                        addColumnTransform(transforms, column, baseColumn, ordinal, tableSchema, fileFieldIds);
                    }
                }
            }

            OrcDataSourceId orcDataSourceId = orcDataSource.getId();
            OrcRecordReader recordReader = reader.createRecordReader(
                    fileReadColumns,
                    fileReadTypes,
                    projectedLayouts,
                    appendRowNumberColumn,
                    predicateBuilder.build(),
                    start,
                    length,
                    UTC,
                    memoryContext,
                    INITIAL_BATCH_SIZE,
                    exception -> handleException(orcDataSourceId, exception),
                    new IdBasedFieldMapperFactory(baseColumns));

            ConnectorPageSource pageSource = new OrcPageSource(
                    recordReader,
                    orcDataSource,
                    Optional.empty(),
                    Optional.empty(),
                    memoryContext,
                    stats,
                    reader.getCompressionKind());

            pageSource = transforms.build(pageSource);

            return new ReaderPageSourceWithRowPositions(
                    pageSource,
                    recordReader.getStartRowPosition(),
                    recordReader.getEndRowPosition(),
                    recordReader.getStartRowPosition().isEmpty());
        }
        catch (IOException | RuntimeException e) {
            if (orcDataSource != null) {
                try {
                    orcDataSource.close();
                }
                catch (IOException ex) {
                    if (!e.equals(ex)) {
                        e.addSuppressed(ex);
                    }
                }
            }
            if (e instanceof TrinoException trinoException) {
                throw trinoException;
            }
            if (e instanceof OrcCorruptionException) {
                throw new TrinoException(ICEBERG_BAD_DATA, e);
            }
            String message = "Error opening Iceberg split %s (offset=%s, length=%s): %s".formatted(inputFile.location(), start, length, e.getMessage());
            throw new TrinoException(ICEBERG_CANNOT_OPEN_SPLIT, message, e);
        }
    }

    /**
     * Gets the index based dereference chain to get from the readColumnHandle to the expectedColumnHandle
     */
    private static List<Integer> applyProjection(ColumnHandle expectedColumnHandle, ColumnHandle readColumnHandle)
    {
        IcebergColumnHandle expectedColumn = (IcebergColumnHandle) expectedColumnHandle;
        IcebergColumnHandle readColumn = (IcebergColumnHandle) readColumnHandle;
        checkState(readColumn.isBaseColumn(), "Read column path must be a base column");

        ImmutableList.Builder<Integer> dereferenceChain = ImmutableList.builder();
        ColumnIdentity columnIdentity = readColumn.getColumnIdentity();
        for (Integer fieldId : expectedColumn.getPath()) {
            ColumnIdentity nextChild = columnIdentity.getChildByFieldId(fieldId);
            dereferenceChain.add(columnIdentity.getChildIndexByFieldId(fieldId));
            columnIdentity = nextChild;
        }

        return dereferenceChain.build();
    }

    private static Integer getIcebergFieldId(OrcColumn column)
    {
        String icebergId = column.getAttributes().get(ORC_ICEBERG_ID_KEY);
        verify(icebergId != null, "column %s does not have %s property", column, ORC_ICEBERG_ID_KEY);
        return Integer.valueOf(icebergId);
    }

    private static Type getOrcReadType(Type columnType, TypeManager typeManager)
    {
        if (columnType instanceof ArrayType arrayType) {
            return new ArrayType(getOrcReadType(arrayType.getElementType(), typeManager));
        }
        if (columnType instanceof MapType mapType) {
            Type keyType = getOrcReadType(mapType.getKeyType(), typeManager);
            Type valueType = getOrcReadType(mapType.getValueType(), typeManager);
            return new MapType(keyType, valueType, typeManager.getTypeOperators());
        }
        if (columnType instanceof RowType rowType) {
            return RowType.from(rowType.getFields().stream()
                    .map(field -> new RowType.Field(field.getName(), getOrcReadType(field.getType(), typeManager)))
                    .collect(toImmutableList()));
        }
        // Geometry/Geography are stored as binary, read as varbinary then transform
        if (isGeospatialType(columnType)) {
            return VARBINARY;
        }

        return columnType;
    }

    /**
     * Get the type to use for reading from file formats.
     * Geometry/Geography are stored as binary, so we read as varbinary and transform.
     */
    private static Type getFileReadType(Type columnType, TypeManager typeManager)
    {
        if (columnType instanceof ArrayType arrayType) {
            return new ArrayType(getFileReadType(arrayType.getElementType(), typeManager));
        }
        if (columnType instanceof MapType mapType) {
            return new MapType(getFileReadType(mapType.getKeyType(), typeManager), getFileReadType(mapType.getValueType(), typeManager), typeManager.getTypeOperators());
        }
        if (columnType instanceof RowType rowType) {
            return RowType.from(rowType.getFields().stream()
                    .map(field -> new RowType.Field(field.getName(), getFileReadType(field.getType(), typeManager)))
                    .collect(toImmutableList()));
        }
        if (isGeospatialType(columnType)) {
            return VARBINARY;
        }
        return columnType;
    }

    private static class IdBasedFieldMapperFactory
            implements OrcReader.FieldMapperFactory
    {
        // Stores a mapping between subfield names and ids for every top-level/nested column id
        private final Map<Integer, Map<String, Integer>> fieldNameToIdMappingForTableColumns;

        public IdBasedFieldMapperFactory(List<IcebergColumnHandle> columns)
        {
            requireNonNull(columns, "columns is null");

            ImmutableMap.Builder<Integer, Map<String, Integer>> mapping = ImmutableMap.builder();
            for (IcebergColumnHandle column : columns) {
                if (column.isMergeRowIdColumn()) {
                    // The merge $row_id column contains fields which should not be accounted for in the mapping.
                    continue;
                }

                // Recursively compute subfield name to id mapping for every column
                populateMapping(column.getColumnIdentity(), mapping);
            }

            this.fieldNameToIdMappingForTableColumns = mapping.buildOrThrow();
        }

        @Override
        public OrcReader.FieldMapper create(OrcColumn column)
        {
            Map<Integer, OrcColumn> nestedColumns = uniqueIndex(
                    column.getNestedColumns(),
                    IcebergPageSourceProvider::getIcebergFieldId);

            int icebergId = getIcebergFieldId(column);
            return new IdBasedFieldMapper(nestedColumns, fieldNameToIdMappingForTableColumns.get(icebergId));
        }

        private static void populateMapping(
                ColumnIdentity identity,
                ImmutableMap.Builder<Integer, Map<String, Integer>> fieldNameToIdMappingForTableColumns)
        {
            List<ColumnIdentity> children = identity.getChildren();
            fieldNameToIdMappingForTableColumns.put(
                    identity.getId(),
                    children.stream()
                            // Lower casing is required here because ORC StructColumnReader does the same before mapping
                            .collect(toImmutableMap(child -> child.getName().toLowerCase(ENGLISH), ColumnIdentity::getId)));

            for (ColumnIdentity child : children) {
                populateMapping(child, fieldNameToIdMappingForTableColumns);
            }
        }
    }

    private static class IdBasedFieldMapper
            implements OrcReader.FieldMapper
    {
        private final Map<Integer, OrcColumn> idToColumnMappingForFile;
        private final Map<String, Integer> nameToIdMappingForTableColumns;

        public IdBasedFieldMapper(Map<Integer, OrcColumn> idToColumnMappingForFile, Map<String, Integer> nameToIdMappingForTableColumns)
        {
            this.idToColumnMappingForFile = requireNonNull(idToColumnMappingForFile, "idToColumnMappingForFile is null");
            this.nameToIdMappingForTableColumns = requireNonNull(nameToIdMappingForTableColumns, "nameToIdMappingForTableColumns is null");
        }

        @Override
        public OrcColumn get(String fieldName)
        {
            int fieldId = requireNonNull(
                    nameToIdMappingForTableColumns.get(fieldName),
                    () -> format("Id mapping for field %s not found", fieldName));
            return idToColumnMappingForFile.get(fieldId);
        }
    }

    private static ReaderPageSourceWithRowPositions createParquetPageSource(
            TrinoInputFile inputFile,
            long start,
            long length,
            long fileSize,
            long fileRecordCount,
            int partitionSpecId,
            String partitionData,
            Schema tableSchema,
            List<IcebergColumnHandle> columns,
            ParquetReaderOptions options,
            TupleDomain<IcebergColumnHandle> effectivePredicate,
            int domainCompactionThreshold,
            FileFormatDataSourceStats fileFormatDataSourceStats,
            ParquetFooterCache parquetFooterCache,
            Optional<NameMapping> nameMapping,
            Map<Integer, Object> partitionFieldValues,
            Map<Integer, Optional<String>> partitionKeys,
            OptionalLong dataSequenceNumber,
            OptionalLong fileFirstRowId,
            AggregatedMemoryContext memoryContext,
            Optional<FileDecryptionProperties> parquetFileDecryptionProperties)
    {
        ParquetDataSource dataSource = null;
        try {
            dataSource = createDataSource(inputFile, OptionalLong.of(fileSize), options, memoryContext, fileFormatDataSourceStats);
            ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, options, Optional.empty(), parquetFileDecryptionProperties, parquetFooterCache, new ParquetFooterCacheKey(inputFile.location().toString(), fileSize));
            FileMetadata fileMetaData = parquetMetadata.getFileMetaData();
            MessageType fileSchema = fileMetaData.getSchema();
            if (nameMapping.isPresent() && !ParquetSchemaUtil.hasIds(fileSchema)) {
                // NameMapping conversion is necessary because MetadataReader converts all column names to lowercase and NameMapping is case sensitive
                fileSchema = ParquetSchemaUtil.applyNameMapping(fileSchema, convertToLowercase(nameMapping.get()));
            }

            // Mapping from Iceberg field ID to Parquet fields.
            Map<Integer, org.apache.parquet.schema.Type> parquetIdToFieldName = createParquetIdToFieldMapping(fileSchema);
            Set<Integer> fileFieldIds = parquetIdToFieldName.keySet();

            List<IcebergColumnHandle> columnsForRead = columns;
            if (columns.stream().anyMatch(IcebergColumnHandle::isMergeRowIdColumn) &&
                    columns.stream().noneMatch(IcebergColumnHandle::isRowIdColumn) &&
                    parquetIdToFieldName.containsKey(IcebergMetadataColumn.ROW_ID.getId())) {
                columnsForRead = ImmutableList.<IcebergColumnHandle>builder()
                        .addAll(columns)
                        .add(IcebergColumnHandle.rowIdColumnHandle())
                        .build();
            }

            MessageType requestedSchema = getMessageType(columnsForRead, fileSchema.getName(), parquetIdToFieldName);
            Map<List<String>, ColumnDescriptor> descriptorsByPath = getDescriptors(fileSchema, requestedSchema);
            TupleDomain<ColumnDescriptor> parquetTupleDomain = options.isIgnoreStatistics() ? TupleDomain.all() : getParquetTupleDomain(descriptorsByPath, effectivePredicate);
            TupleDomainParquetPredicate parquetPredicate = buildPredicate(requestedSchema, parquetTupleDomain, descriptorsByPath, UTC);

            MessageColumnIO messageColumnIO = getColumnIO(fileSchema, requestedSchema);

            Map<Integer, Integer> baseColumnIdToOrdinal = new HashMap<>();
            TransformConnectorPageSource.Builder transforms = TransformConnectorPageSource.builder();
            boolean appendRowNumberColumn = false;
            int nextOrdinal = 0;
            ImmutableList.Builder<Column> parquetColumnFieldsBuilder = ImmutableList.builder();
            for (IcebergColumnHandle column : columns) {
                if (column.isIsDeletedColumn()) {
                    transforms.constantValue(writeNativeValue(BOOLEAN, false));
                }
                else if (!column.isMetadataColumn() && partitionKeys.containsKey(column.getId())) {
                    Type trinoType = column.getType();
                    transforms.constantValue(writeNativeValue(
                            trinoType,
                            deserializePartitionValue(trinoType, partitionKeys.get(column.getId()).orElse(null), column.getName())));
                }
                else if (column.isPartitionColumn()) {
                    transforms.constantValue(writeNativeValue(column.getType(), getPartitionRow(IcebergPartitionColumn.fromColumnHandle(column), partitionFieldValues)));
                }
                else if (column.isPartitionField()) {
                    transforms.constantValue(writeNativeValue(column.getType(), partitionFieldValues.get(column.getId())));
                }
                else if (column.isPathColumn()) {
                    transforms.constantValue(writeNativeValue(FILE_PATH.getType(), utf8Slice(inputFile.location().toString())));
                }
                else if (column.isFileModifiedTimeColumn()) {
                    transforms.constantValue(writeNativeValue(FILE_MODIFIED_TIME.getType(), packDateTimeWithZone(inputFile.lastModified().toEpochMilli(), UTC_KEY)));
                }
                else if (column.isMergeRowIdColumn()) {
                    appendRowNumberColumn = true;
                    Integer sourceRowIdOrdinal = baseColumnIdToOrdinal.get(IcebergMetadataColumn.ROW_ID.getId());
                    if (sourceRowIdOrdinal == null && parquetIdToFieldName.containsKey(IcebergMetadataColumn.ROW_ID.getId())) {
                        IcebergColumnHandle rowIdColumn = IcebergColumnHandle.rowIdColumnHandle();
                        String parquetFieldName = requireNonNull(parquetIdToFieldName.get(rowIdColumn.getId())).getName();
                        Optional<Field> field = IcebergParquetColumnIOConverter.constructField(
                                new FieldContext(rowIdColumn.getType(), rowIdColumn.getColumnIdentity()),
                                messageColumnIO.getChild(parquetFieldName));
                        if (field.isPresent()) {
                            sourceRowIdOrdinal = nextOrdinal;
                            nextOrdinal++;
                            baseColumnIdToOrdinal.put(rowIdColumn.getId(), sourceRowIdOrdinal);
                            parquetColumnFieldsBuilder.add(new Column(parquetFieldName, field.get()));
                        }
                    }
                    transforms.transform(MergeRowIdTransform.create(
                            utf8Slice(inputFile.location().toString()),
                            partitionSpecId,
                            utf8Slice(partitionData),
                            fileFirstRowId,
                            sourceRowIdOrdinal,
                            fileRecordCount,
                            fileSize,
                            PARQUET));
                }
                else if (column.isRowPositionColumn()) {
                    appendRowNumberColumn = true;
                    transforms.transform(new GetRowPositionFromSource());
                }
                else if (!parquetIdToFieldName.containsKey(column.getBaseColumn().getId())) {
                    if (column.isRowIdColumn() && fileFirstRowId.isPresent()) {
                        appendRowNumberColumn = true;
                        transforms.transform(new RowIdTransform(fileFirstRowId.orElseThrow(), -1));
                    }
                    else if (column.isLastUpdatedSequenceNumberColumn()) {
                        transforms.constantValue(writeNativeValue(column.getType(), dataSequenceNumber.orElseThrow(() ->
                                new TrinoException(ICEBERG_BAD_DATA, "Cannot read $last_updated_sequence_number metadata column: Iceberg manifest is missing dataSequenceNumber"))));
                    }
                    else {
                        Object initialDefault = getInitialDefault(tableSchema, column.getBaseColumn().getId());
                        transforms.constantValue(writeNativeValue(column.getType(), initialDefault));
                    }
                }
                else {
                    IcebergColumnHandle baseColumn = column.getBaseColumn();
                    Integer ordinal = baseColumnIdToOrdinal.get(baseColumn.getId());
                    if (ordinal == null) {
                        String parquetFieldName = requireNonNull(parquetIdToFieldName.get(baseColumn.getId())).getName();

                        // The top level columns are already mapped by name/id appropriately.
                        Optional<Field> field = IcebergParquetColumnIOConverter.constructField(
                                new FieldContext(baseColumn.getType(), baseColumn.getColumnIdentity()),
                                messageColumnIO.getChild(parquetFieldName));
                        if (field.isEmpty()) {
                            // base column is missing so return initial-default or null
                            Object initialDefault = getInitialDefault(tableSchema, baseColumn.getId());
                            transforms.constantValue(writeNativeValue(column.getType(), initialDefault));
                            continue;
                        }

                        ordinal = nextOrdinal;
                        nextOrdinal++;
                        baseColumnIdToOrdinal.put(baseColumn.getId(), ordinal);

                        parquetColumnFieldsBuilder.add(new Column(parquetFieldName, field.get()));
                    }
                    if (column.isRowIdColumn() && fileFirstRowId.isPresent()) {
                        appendRowNumberColumn = true;
                        transforms.transform(new RowIdTransform(fileFirstRowId.orElseThrow(), ordinal));
                    }
                    else if (column.isLastUpdatedSequenceNumberColumn()) {
                        transforms.transform(new DataSequenceNumberTransform(dataSequenceNumber.orElseThrow(() ->
                                new TrinoException(ICEBERG_BAD_DATA, "Cannot read $last_updated_sequence_number metadata column: Iceberg manifest is missing dataSequenceNumber")), ordinal));
                    }
                    else {
                        addColumnTransform(transforms, column, baseColumn, ordinal, tableSchema, fileFieldIds);
                    }
                }
            }

            List<RowGroupInfo> rowGroups = getFilteredRowGroups(
                    start,
                    length,
                    dataSource,
                    parquetMetadata,
                    ImmutableList.of(parquetTupleDomain),
                    ImmutableList.of(parquetPredicate),
                    descriptorsByPath,
                    UTC,
                    domainCompactionThreshold,
                    options);

            ParquetDataSourceId dataSourceId = dataSource.getId();
            ParquetReader parquetReader = new ParquetReader(
                    Optional.ofNullable(fileMetaData.getCreatedBy()),
                    parquetColumnFieldsBuilder.build(),
                    appendRowNumberColumn,
                    rowGroups,
                    dataSource,
                    UTC,
                    memoryContext,
                    options,
                    exception -> handleException(dataSourceId, exception),
                    ImmutableList.of(parquetPredicate),
                    Optional.empty(),
                    parquetMetadata.getDecryptionContext());

            ConnectorPageSource pageSource = new ParquetPageSource(parquetReader);
            pageSource = transforms.build(pageSource);

            OptionalLong startRowPosition = OptionalLong.empty();
            OptionalLong endRowPosition = OptionalLong.empty();
            if (!rowGroups.isEmpty()) {
                startRowPosition = OptionalLong.of(rowGroups.getFirst().fileRowOffset());
                RowGroupInfo lastRowGroup = rowGroups.getLast();
                endRowPosition = OptionalLong.of(lastRowGroup.fileRowOffset() + lastRowGroup.prunedBlockMetadata().getRowCount());
            }

            return new ReaderPageSourceWithRowPositions(
                    pageSource,
                    startRowPosition,
                    endRowPosition,
                    rowGroups.isEmpty());
        }
        catch (IOException | RuntimeException e) {
            try {
                if (dataSource != null) {
                    dataSource.close();
                }
            }
            catch (IOException ex) {
                if (!e.equals(ex)) {
                    e.addSuppressed(ex);
                }
            }
            if (e instanceof TrinoException trinoException) {
                throw trinoException;
            }
            if (e instanceof ParquetCorruptionException) {
                throw new TrinoException(ICEBERG_BAD_DATA, e);
            }
            String message = "Error opening Iceberg split %s (offset=%s, length=%s): %s".formatted(inputFile.location(), start, length, e.getMessage());
            throw new TrinoException(ICEBERG_CANNOT_OPEN_SPLIT, message, e);
        }
    }

    @VisibleForTesting
    static Optional<FileDecryptionProperties> createParquetFileDecryptionProperties(
            Optional<ParquetFileDecryptionData> parquetFileDecryptionData,
            boolean plaintextFilesAllowed)
    {
        requireNonNull(parquetFileDecryptionData, "parquetFileDecryptionData is null");

        if (parquetFileDecryptionData.isEmpty()) {
            return Optional.empty();
        }

        ParquetFileDecryptionData decryptionData = parquetFileDecryptionData.get();
        FileDecryptionProperties.Builder builder = FileDecryptionProperties.builder()
                .withKeyRetriever(new FixedKeyDecryptionKeyRetriever(decryptionData.fileEncryptionKey()));
        builder.withAadPrefix(decryptionData.fileAadPrefix());
        if (plaintextFilesAllowed) {
            builder.withPlaintextFilesAllowed();
        }
        return Optional.of(builder.build());
    }

    private record FixedKeyDecryptionKeyRetriever(byte[] fileKey)
            implements DecryptionKeyRetriever
    {
        private FixedKeyDecryptionKeyRetriever(byte[] fileKey)
        {
            this.fileKey = requireNonNull(fileKey, "fileKey is null").clone();
        }

        @Override
        public Optional<byte[]> getColumnKey(ColumnPath columnPath, Optional<byte[]> keyMetadata)
        {
            return Optional.of(fileKey.clone());
        }

        @Override
        public Optional<byte[]> getFooterKey(Optional<byte[]> keyMetadata)
        {
            return Optional.of(fileKey.clone());
        }
    }

    private static Map<Integer, org.apache.parquet.schema.Type> createParquetIdToFieldMapping(MessageType fileSchema)
    {
        ImmutableMap.Builder<Integer, org.apache.parquet.schema.Type> builder = ImmutableMap.builder();
        addParquetIdToFieldMapping(fileSchema, builder);
        return builder.buildOrThrow();
    }

    private static void addParquetIdToFieldMapping(org.apache.parquet.schema.Type type, ImmutableMap.Builder<Integer, org.apache.parquet.schema.Type> builder)
    {
        if (type.getId() != null) {
            builder.put(type.getId().intValue(), type);
        }
        if (type instanceof PrimitiveType) {
            // Nothing else to do
        }
        else if (type instanceof GroupType groupType) {
            for (org.apache.parquet.schema.Type field : groupType.getFields()) {
                addParquetIdToFieldMapping(field, builder);
            }
        }
        else {
            throw new IllegalStateException("Unsupported field type: " + type);
        }
    }

    private static MessageType getMessageType(List<IcebergColumnHandle> regularColumns, String fileSchemaName, Map<Integer, org.apache.parquet.schema.Type> parquetIdToField)
    {
        return projectSufficientColumns(regularColumns).stream()
                .map(column -> getColumnType(column, parquetIdToField))
                .filter(Optional::isPresent)
                .map(Optional::get)
                .map(type -> new MessageType(fileSchemaName, type))
                .reduce(MessageType::union)
                .orElse(new MessageType(fileSchemaName, ImmutableList.of()));
    }

    private static ReaderPageSourceWithRowPositions createAvroPageSource(
            TrinoInputFile inputFile,
            long start,
            long length,
            long fileSize,
            long fileRecordCount,
            int partitionSpecId,
            String partitionData,
            Schema fileSchema,
            Optional<NameMapping> nameMapping,
            Map<Integer, Object> partitionFieldValues,
            List<IcebergColumnHandle> columns,
            Map<Integer, Optional<String>> partitionKeys,
            TypeManager typeManager,
            OptionalLong dataSequenceNumber,
            OptionalLong fileFirstRowId,
            AggregatedMemoryContext memoryContext)
    {
        InputFile file = new ForwardingInputFile(inputFile);
        OptionalLong fileModifiedTime = OptionalLong.empty();
        try {
            if (columns.stream().anyMatch(IcebergColumnHandle::isFileModifiedTimeColumn)) {
                fileModifiedTime = OptionalLong.of(inputFile.lastModified().toEpochMilli());
            }
        }
        catch (IOException | UncheckedIOException e) {
            throw new TrinoException(ICEBERG_CANNOT_OPEN_SPLIT, e);
        }

        // The column orders in the generated schema might be different from the original order
        try (DataFileStream<?> avroFileReader = new DataFileStream<>(file.newStream(), new GenericDatumReader<>())) {
            org.apache.avro.Schema avroSchema = avroFileReader.getSchema();
            boolean applyNameMapping = nameMapping.isPresent() && avroSchema.getFields().stream().anyMatch(not(IcebergPageSourceProvider::hasId));
            List<org.apache.avro.Schema.Field> fileFields = avroSchema.getFields().stream()
                    .map(field -> hasId(field) ? field : setMissingFieldId(field, nameMapping.orElse(null), ImmutableList.of(field.name())))
                    .collect(toImmutableList());

            Map<Integer, org.apache.avro.Schema.Field> fileColumnsByIcebergId = mapIdsToAvroFields(fileFields);

            ImmutableList.Builder<String> columnNames = ImmutableList.builder();
            ImmutableList.Builder<Type> columnTypes = ImmutableList.builder();
            TransformConnectorPageSource.Builder transforms = TransformConnectorPageSource.builder();
            boolean appendRowNumberColumn = false;
            Map<Integer, Integer> baseColumnIdToOrdinal = new HashMap<>();

            int nextOrdinal = 0;
            for (IcebergColumnHandle column : columns) {
                if (!column.isMetadataColumn() && partitionKeys.containsKey(column.getId())) {
                    Type trinoType = column.getType();
                    transforms.constantValue(writeNativeValue(
                            trinoType,
                            deserializePartitionValue(trinoType, partitionKeys.get(column.getId()).orElse(null), column.getName())));
                }
                else if (column.isPartitionColumn()) {
                    transforms.constantValue(writeNativeValue(column.getType(), getPartitionRow(IcebergPartitionColumn.fromColumnHandle(column), partitionFieldValues)));
                }
                else if (column.isPartitionField()) {
                    transforms.constantValue(writeNativeValue(column.getType(), partitionFieldValues.get(column.getId())));
                }
                else if (column.isPathColumn()) {
                    transforms.constantValue(writeNativeValue(FILE_PATH.getType(), utf8Slice(file.location())));
                }
                else if (column.isFileModifiedTimeColumn()) {
                    transforms.constantValue(writeNativeValue(FILE_MODIFIED_TIME.getType(), packDateTimeWithZone(fileModifiedTime.orElseThrow(), UTC_KEY)));
                }
                else if (column.isMergeRowIdColumn()) {
                    appendRowNumberColumn = true;
                    Integer sourceRowIdOrdinal = baseColumnIdToOrdinal.get(IcebergMetadataColumn.ROW_ID.getId());
                    if (sourceRowIdOrdinal == null && fileColumnsByIcebergId.containsKey(IcebergMetadataColumn.ROW_ID.getId())) {
                        IcebergColumnHandle rowIdColumn = IcebergColumnHandle.rowIdColumnHandle();
                        sourceRowIdOrdinal = nextOrdinal;
                        nextOrdinal++;
                        baseColumnIdToOrdinal.put(rowIdColumn.getId(), sourceRowIdOrdinal);
                        columnNames.add(getAvroColumnName(rowIdColumn));
                        columnTypes.add(rowIdColumn.getType());
                    }
                    transforms.transform(MergeRowIdTransform.create(
                            utf8Slice(file.location()),
                            partitionSpecId,
                            utf8Slice(partitionData),
                            fileFirstRowId,
                            sourceRowIdOrdinal,
                            fileRecordCount,
                            fileSize,
                            AVRO));
                }
                else if (column.isRowPositionColumn()) {
                    appendRowNumberColumn = true;
                    transforms.transform(new GetRowPositionFromSource());
                }
                else if (!fileColumnsByIcebergId.containsKey(column.getBaseColumn().getId())) {
                    if (column.isRowIdColumn() && fileFirstRowId.isPresent()) {
                        appendRowNumberColumn = true;
                        transforms.transform(new RowIdTransform(fileFirstRowId.orElseThrow(), -1));
                    }
                    else if (column.isLastUpdatedSequenceNumberColumn()) {
                        transforms.constantValue(writeNativeValue(column.getType(), dataSequenceNumber.orElseThrow(() ->
                                new TrinoException(ICEBERG_BAD_DATA, "Cannot read $last_updated_sequence_number metadata column: Iceberg manifest is missing dataSequenceNumber"))));
                    }
                    else {
                        Object initialDefault = getInitialDefault(fileSchema, column.getBaseColumn().getId());
                        transforms.constantValue(writeNativeValue(column.getType(), initialDefault));
                    }
                }
                else {
                    IcebergColumnHandle baseColumn = column.getBaseColumn();
                    Integer ordinal = baseColumnIdToOrdinal.get(baseColumn.getId());
                    if (ordinal == null) {
                        ordinal = nextOrdinal;
                        nextOrdinal++;
                        baseColumnIdToOrdinal.put(baseColumn.getId(), ordinal);

                        columnNames.add(getAvroColumnName(baseColumn));
                        columnTypes.add(getFileReadType(baseColumn.getType(), typeManager));
                    }

                    if (column.isRowIdColumn() && fileFirstRowId.isPresent()) {
                        appendRowNumberColumn = true;
                        transforms.transform(new RowIdTransform(fileFirstRowId.orElseThrow(), ordinal));
                    }
                    else if (column.isLastUpdatedSequenceNumberColumn()) {
                        transforms.transform(new DataSequenceNumberTransform(dataSequenceNumber.orElseThrow(() ->
                                new TrinoException(ICEBERG_BAD_DATA, "Cannot read $last_updated_sequence_number metadata column: Iceberg manifest is missing dataSequenceNumber")), ordinal));
                    }
                    else if (column.isBaseColumn()) {
                        transforms.column(ordinal, getSridInjectionTransform(column, fileSchema));
                    }
                    else {
                        transforms.dereferenceField(
                                ImmutableList.<Integer>builder()
                                        .add(ordinal)
                                        .addAll(applyProjection(column, baseColumn))
                                        .build(),
                                getSridInjectionTransform(column, fileSchema));
                    }
                }
            }

            ConnectorPageSource pageSource = new IcebergAvroPageSource(
                    file,
                    start,
                    length,
                    fileSchema,
                    applyNameMapping ? nameMapping : Optional.empty(),
                    columnNames.build(),
                    columnTypes.build(),
                    appendRowNumberColumn,
                    fileFirstRowId,
                    dataSequenceNumber,
                    memoryContext.newLocalMemoryContext(IcebergAvroPageSource.class.getSimpleName())::setBytes);
            pageSource = transforms.build(pageSource);

            // Avro does not prune blocks, so its row positions are unknown rather than empty
            return new ReaderPageSourceWithRowPositions(
                    pageSource,
                    OptionalLong.empty(),
                    OptionalLong.empty(),
                    false);
        }
        catch (IOException | UncheckedIOException e) {
            throw new TrinoException(ICEBERG_CANNOT_OPEN_SPLIT, e);
        }
    }

    private static boolean hasId(org.apache.avro.Schema.Field field)
    {
        return AvroSchemaUtil.hasFieldId(field);
    }

    private static String getAvroColumnName(IcebergColumnHandle column)
    {
        if (column.isRowIdColumn()) {
            return MetadataColumns.ROW_ID.name();
        }
        if (column.isLastUpdatedSequenceNumberColumn()) {
            return MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name();
        }
        return column.getName();
    }

    private static org.apache.avro.Schema.Field setMissingFieldId(org.apache.avro.Schema.Field field, @Nullable NameMapping nameMapping, List<String> qualifiedPath)
    {
        MappedField mappedField = nameMapping == null ? null : nameMapping.find(qualifiedPath);
        Integer fieldId = null;
        if (mappedField != null) {
            fieldId = mappedField.id();
        }
        if (fieldId == null) {
            // Name mapping does not include metadata columns; assign well-known IDs when these fields are present.
            if (field.name().equals(MetadataColumns.ROW_ID.name())) {
                fieldId = MetadataColumns.ROW_ID.fieldId();
            }
            else if (field.name().equals(MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name())) {
                fieldId = MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.fieldId();
            }
        }

        org.apache.avro.Schema schema = field.schema();
        if (fieldId != null) {
            field.addProp(AVRO_FIELD_ID, fieldId);
        }

        return new org.apache.avro.Schema.Field(field, schema);
    }

    private static Map<Integer, org.apache.avro.Schema.Field> mapIdsToAvroFields(List<org.apache.avro.Schema.Field> fields)
    {
        ImmutableMap.Builder<Integer, org.apache.avro.Schema.Field> fieldsById = ImmutableMap.builder();
        for (org.apache.avro.Schema.Field field : fields) {
            if (AvroSchemaUtil.hasFieldId(field)) {
                fieldsById.put(AvroSchemaUtil.getFieldId(field), field);
            }
        }
        return fieldsById.buildOrThrow();
    }

    /**
     * Create a new NameMapping with the same names but converted to lowercase.
     *
     * @param nameMapping The original NameMapping, potentially containing non-lowercase characters
     */
    private static NameMapping convertToLowercase(NameMapping nameMapping)
    {
        return NameMapping.of(convertToLowercase(nameMapping.asMappedFields().fields()));
    }

    private static MappedFields convertToLowercase(MappedFields mappedFields)
    {
        if (mappedFields == null) {
            return null;
        }
        return MappedFields.of(convertToLowercase(mappedFields.fields()));
    }

    private static List<MappedField> convertToLowercase(List<MappedField> fields)
    {
        return fields.stream()
                .map(mappedField -> {
                    Set<String> lowercaseNames = mappedField.names().stream().map(name -> name.toLowerCase(ENGLISH)).collect(toImmutableSet());
                    return MappedField.of(mappedField.id(), lowercaseNames, convertToLowercase(mappedField.nestedMapping()));
                })
                .collect(toImmutableList());
    }

    @Nullable
    private static Object getInitialDefault(Schema schema, int columnId)
    {
        NestedField field = schema.findField(columnId);
        if (field == null) {
            return null;
        }
        var literal = field.initialDefaultLiteral();
        if (literal == null) {
            return null;
        }
        ByteBuffer buffer = literal.toByteBuffer();
        if (buffer == null) {
            return null;
        }
        Object icebergValue = Conversions.fromByteBuffer(field.type(), buffer);
        return convertIcebergValueToTrino(field.type(), icebergValue);
    }

    private static class IcebergOrcProjectedLayout
            implements ProjectedLayout
    {
        private final Map<Integer, ProjectedLayout> projectedLayoutForFieldId;

        private IcebergOrcProjectedLayout(Map<Integer, ProjectedLayout> projectedLayoutForFieldId)
        {
            this.projectedLayoutForFieldId = ImmutableMap.copyOf(requireNonNull(projectedLayoutForFieldId, "projectedLayoutForFieldId is null"));
        }

        public static ProjectedLayout createProjectedLayout(OrcColumn root, List<List<Integer>> fieldIdDereferences)
        {
            if (fieldIdDereferences.stream().anyMatch(List::isEmpty)) {
                return fullyProjectedLayout();
            }

            Map<Integer, List<List<Integer>>> dereferencesByField = fieldIdDereferences.stream()
                    .collect(groupingBy(List::getFirst, mapping(sequence -> sequence.subList(1, sequence.size()), toUnmodifiableList())));

            ImmutableMap.Builder<Integer, ProjectedLayout> fieldLayouts = ImmutableMap.builder();
            for (OrcColumn nestedColumn : root.getNestedColumns()) {
                Integer fieldId = getIcebergFieldId(nestedColumn);
                if (dereferencesByField.containsKey(fieldId)) {
                    fieldLayouts.put(fieldId, createProjectedLayout(nestedColumn, dereferencesByField.get(fieldId)));
                }
            }

            return new IcebergOrcProjectedLayout(fieldLayouts.buildOrThrow());
        }

        @Override
        public ProjectedLayout getFieldLayout(OrcColumn orcColumn)
        {
            int fieldId = getIcebergFieldId(orcColumn);
            return projectedLayoutForFieldId.getOrDefault(fieldId, fullyProjectedLayout());
        }
    }

    /**
     * Creates a set of sufficient columns for the input projected columns and prepares a mapping between the two.
     * For example, if input columns include columns "a.b" and "a.b.c", then they will be projected
     * from a single column "a.b".
     */
    private static List<IcebergColumnHandle> projectSufficientColumns(List<IcebergColumnHandle> columns)
    {
        requireNonNull(columns, "columns is null");

        if (columns.stream().allMatch(IcebergColumnHandle::isBaseColumn)) {
            return columns;
        }

        ImmutableBiMap.Builder<DereferenceChain, IcebergColumnHandle> dereferenceChainsBuilder = ImmutableBiMap.builder();

        for (IcebergColumnHandle column : columns) {
            DereferenceChain dereferenceChain = new DereferenceChain(column.getBaseColumnIdentity(), column.getPath());
            dereferenceChainsBuilder.put(dereferenceChain, column);
        }

        BiMap<DereferenceChain, IcebergColumnHandle> dereferenceChains = dereferenceChainsBuilder.build();

        List<IcebergColumnHandle> sufficientColumns = new ArrayList<>();

        Map<DereferenceChain, Integer> pickedColumns = new HashMap<>();

        // Pick a covering column for every column
        for (IcebergColumnHandle columnHandle : columns) {
            DereferenceChain dereferenceChain = requireNonNull(dereferenceChains.inverse().get(columnHandle));
            DereferenceChain chosenColumn = null;

            // Shortest existing prefix is chosen as the input.
            for (DereferenceChain prefix : dereferenceChain.orderedPrefixes()) {
                if (dereferenceChains.containsKey(prefix)) {
                    chosenColumn = prefix;
                    break;
                }
            }

            checkState(chosenColumn != null, "chosenColumn is null");

            if (!pickedColumns.containsKey(chosenColumn)) {
                // Add a new column for the reader
                sufficientColumns.add(dereferenceChains.get(chosenColumn));
                pickedColumns.put(chosenColumn, sufficientColumns.size() - 1);
            }
        }

        return sufficientColumns;
    }

    private static Optional<org.apache.parquet.schema.Type> getColumnType(IcebergColumnHandle column, Map<Integer, org.apache.parquet.schema.Type> parquetIdToField)
    {
        Optional<org.apache.parquet.schema.Type> baseColumnType = Optional.ofNullable(parquetIdToField.get(column.getBaseColumn().getId()));
        if (baseColumnType.isEmpty() || column.getPath().isEmpty()) {
            return baseColumnType;
        }
        GroupType baseType = baseColumnType.get().asGroupType();

        // Leaf is missing from the file: read the whole column so initial defaults can be applied after reading
        if (!parquetIdToField.containsKey(column.getPath().getLast())) {
            return baseColumnType;
        }

        List<org.apache.parquet.schema.Type> subfieldTypes = column.getPath().stream()
                .filter(parquetIdToField::containsKey)
                .map(parquetIdToField::get)
                .collect(toImmutableList());

        // if there is a mismatch between parquet schema and the Iceberg schema the column cannot be dereferenced
        if (subfieldTypes.isEmpty()) {
            return Optional.empty();
        }

        // Construct a stripped version of the original column type containing only the selected field and the hierarchy of its parents
        org.apache.parquet.schema.Type type = subfieldTypes.getLast();
        for (int i = subfieldTypes.size() - 2; i >= 0; --i) {
            GroupType groupType = subfieldTypes.get(i).asGroupType();
            type = new GroupType(groupType.getRepetition(), groupType.getName(), ImmutableList.of(type));
        }
        return Optional.of(new GroupType(baseType.getRepetition(), baseType.getName(), ImmutableList.of(type)));
    }

    @VisibleForTesting
    static TupleDomain<ColumnDescriptor> getParquetTupleDomain(Map<List<String>, ColumnDescriptor> descriptorsByPath, TupleDomain<IcebergColumnHandle> effectivePredicate)
    {
        if (effectivePredicate.isNone()) {
            return TupleDomain.none();
        }

        Map<Integer, ColumnDescriptor> descriptorsById = descriptorsByPath.values().stream()
                .filter(descriptor -> descriptor.getPrimitiveType().getId() != null)
                .collect(toImmutableMap(descriptor -> descriptor.getPrimitiveType().getId().intValue(), identity()));
        ImmutableMap.Builder<ColumnDescriptor, Domain> predicate = ImmutableMap.builder();
        effectivePredicate.getDomains().orElseThrow().forEach((columnHandle, domain) -> {
            ColumnIdentity columnIdentity = columnHandle.getColumnIdentity();
            // skip looking up predicates for complex types as Parquet only stores stats for primitives
            if (PRIMITIVE == columnIdentity.getTypeCategory()) {
                ColumnDescriptor descriptor = descriptorsById.get(columnHandle.getId());
                if (descriptor != null) {
                    predicate.put(descriptor, domain);
                }
            }
        });
        return TupleDomain.withColumnDomains(predicate.buildOrThrow());
    }

    private static TrinoException handleException(OrcDataSourceId dataSourceId, Exception exception)
    {
        if (exception instanceof TrinoException trinoException) {
            return trinoException;
        }
        if (exception instanceof OrcCorruptionException) {
            return new TrinoException(ICEBERG_BAD_DATA, exception);
        }
        return new TrinoException(ICEBERG_CURSOR_ERROR, format("Failed to read ORC file: %s", dataSourceId), exception);
    }

    private static TrinoException handleException(ParquetDataSourceId dataSourceId, Exception exception)
    {
        if (exception instanceof TrinoException trinoException) {
            return trinoException;
        }
        if (exception instanceof ParquetCorruptionException) {
            return new TrinoException(ICEBERG_BAD_DATA, exception);
        }
        return new TrinoException(ICEBERG_CURSOR_ERROR, format("Failed to read Parquet file: %s", dataSourceId), exception);
    }

    private static void addColumnTransform(
            TransformConnectorPageSource.Builder transforms,
            IcebergColumnHandle column,
            IcebergColumnHandle baseColumn,
            int ordinal,
            Schema tableSchema,
            Set<Integer> fileFieldIds)
    {
        Optional<Function<Block, Block>> sridTransform = getSridInjectionTransform(column, tableSchema);
        Optional<Function<Block, Block>> defaultsTransform = getNestedDefaultsTransform(baseColumn, tableSchema, fileFieldIds);

        if (column.isBaseColumn()) {
            if (defaultsTransform.isPresent()) {
                Function<Block, Block> defaults = defaultsTransform.get();
                transforms.column(ordinal, Optional.of(sridTransform.map(srid -> (Function<Block, Block>) block -> srid.apply(defaults.apply(block))).orElse(defaults)));
            }
            else {
                transforms.column(ordinal, sridTransform);
            }
            return;
        }

        List<Integer> path = applyProjection(column, baseColumn);
        if (defaultsTransform.isEmpty()) {
            transforms.dereferenceField(ImmutableList.<Integer>builder().add(ordinal).addAll(path).build(), sridTransform);
            return;
        }
        // Dereference after filling so rows with a NULL parent stay NULL
        Function<Block, Block> defaults = defaultsTransform.get();
        transforms.transform(ordinal, block -> {
            Block result = defaults.apply(block);
            for (int index : path) {
                result = RowBlock.getRowFieldsFromBlock(result).get(index);
            }
            return sridTransform.isPresent() ? sridTransform.get().apply(result) : result;
        });
    }

    private static Optional<Function<Block, Block>> getNestedDefaultsTransform(IcebergColumnHandle baseColumn, Schema tableSchema, Set<Integer> fileFieldIds)
    {
        NestedField field = tableSchema.findField(baseColumn.getId());
        if (field == null || !field.type().isStructType() || !(baseColumn.getType() instanceof RowType rowType) || !hasMissingFieldDefault(field.type().asStructType(), fileFieldIds)) {
            return Optional.empty();
        }
        return Optional.of(block -> fillMissingFieldDefaults(rowType, field.type().asStructType(), tableSchema, fileFieldIds, block));
    }

    private static boolean hasMissingFieldDefault(Types.StructType struct, Set<Integer> fileFieldIds)
    {
        for (NestedField field : struct.fields()) {
            if (!fileFieldIds.contains(field.fieldId())) {
                if (field.initialDefaultLiteral() != null) {
                    return true;
                }
            }
            else if (field.type().isStructType() && hasMissingFieldDefault(field.type().asStructType(), fileFieldIds)) {
                return true;
            }
        }
        return false;
    }

    // Replaces fields missing from the file with their initial default; NULL rows stay NULL
    private static Block fillMissingFieldDefaults(RowType rowType, Types.StructType struct, Schema tableSchema, Set<Integer> fileFieldIds, Block block)
    {
        List<RowType.Field> fields = rowType.getFields();
        if (fields.size() != struct.fields().size()) {
            return block;
        }
        int positionCount = block.getPositionCount();
        List<Block> fieldBlocks = RowBlock.getRowFieldsFromBlock(block);
        Block[] newFieldBlocks = new Block[fields.size()];
        for (int i = 0; i < newFieldBlocks.length; i++) {
            NestedField icebergField = struct.fields().get(i);
            Type fieldType = fields.get(i).getType();
            Block fieldBlock = fieldBlocks.get(i);
            if (!fileFieldIds.contains(icebergField.fieldId())) {
                Object initialDefault = getInitialDefault(tableSchema, icebergField.fieldId());
                if (initialDefault != null) {
                    if (!block.mayHaveNull()) {
                        fieldBlock = RunLengthEncodedBlock.create(writeNativeValue(fieldType, initialDefault), positionCount);
                    }
                    else {
                        // Two entries: the default (id 0) and NULL (id 1) for NULL rows
                        BlockBuilder dictionary = fieldType.createBlockBuilder(null, 2);
                        writeNativeValue(fieldType, dictionary, initialDefault);
                        dictionary.appendNull();
                        int[] ids = new int[positionCount];
                        for (int position = 0; position < positionCount; position++) {
                            ids[position] = block.isNull(position) ? 1 : 0;
                        }
                        fieldBlock = DictionaryBlock.create(positionCount, dictionary.build(), ids);
                    }
                }
            }
            else if (fieldType instanceof RowType nestedRowType && icebergField.type().isStructType()) {
                fieldBlock = fillMissingFieldDefaults(nestedRowType, icebergField.type().asStructType(), tableSchema, fileFieldIds, fieldBlock);
            }
            newFieldBlocks[i] = fieldBlock;
        }

        Optional<long[]> rowIsValid = Optional.empty();
        if (block.mayHaveNull()) {
            long[] valid = Bitmap.allocateWords(positionCount, true);
            for (int position = 0; position < positionCount; position++) {
                if (block.isNull(position)) {
                    Bitmap.clear(valid, 0, position);
                }
            }
            rowIsValid = Optional.of(valid);
        }
        return RowBlock.fromNotNullSuppressedFieldBlocks(positionCount, rowIsValid, newFieldBlocks);
    }

    /**
     * Get a transform to inject SRID into geospatial columns.
     * For geospatial columns, reads the CRS from the Iceberg schema and converts WKB to EWKB with the SRID.
     * For non-geospatial columns, returns Optional.empty() (no transform needed).
     */
    private static Optional<Function<Block, Block>> getSridInjectionTransform(IcebergColumnHandle column, Schema tableSchema)
    {
        if (!containsGeospatial(column.getType())) {
            return Optional.empty();
        }

        // Find the field in the schema to get the CRS
        Types.NestedField field = tableSchema.findField(column.getId());
        if (field == null || !containsGeospatial(field.type())) {
            return Optional.empty();
        }

        return Optional.of(block -> injectSridIntoBlock(column.getType(), field.type(), block));
    }

    /**
     * Transform a Block of WKB bytes to a Block of EWKB bytes by injecting the SRID.
     */
    private static Block injectSridIntoBlock(Type trinoType, org.apache.iceberg.types.Type icebergType, Block block)
    {
        BlockBuilder builder = trinoType.createBlockBuilder(null, block.getPositionCount());
        for (int position = 0; position < block.getPositionCount(); position++) {
            appendTransformedGeometryValueForRead(trinoType, icebergType, block, position, builder);
        }
        return builder.build();
    }

    private static boolean containsGeospatial(Type type)
    {
        return containsType(type, GeoSpatialUtils::isGeospatialType);
    }

    private static boolean containsGeospatial(org.apache.iceberg.types.Type type)
    {
        return switch (type.typeId()) {
            case GEOMETRY, GEOGRAPHY -> true;
            case LIST -> containsGeospatial(type.asListType().elementType());
            case MAP -> containsGeospatial(type.asMapType().keyType()) || containsGeospatial(type.asMapType().valueType());
            case STRUCT -> type.asStructType().fields().stream().anyMatch(field -> containsGeospatial(field.type()));
            default -> false;
        };
    }

    private static void appendTransformedGeometryValueForRead(Type trinoType, org.apache.iceberg.types.Type icebergType, Block block, int position, BlockBuilder builder)
    {
        if (block.isNull(position)) {
            builder.appendNull();
            return;
        }

        if (isGeospatialType(trinoType) && icebergType instanceof org.apache.iceberg.types.Type.PrimitiveType primitiveType && isIcebergGeospatialType(primitiveType)) {
            trinoType.writeSlice(builder, wkbToEwkb(VARBINARY.getSlice(block, position), getIcebergGeospatialSrid(primitiveType)));
            return;
        }

        if (trinoType instanceof ArrayType arrayType && icebergType instanceof Types.ListType listType) {
            Block arrayBlock = arrayType.getObject(block, position);
            ((ArrayBlockBuilder) builder).buildEntry(elementBuilder -> {
                for (int i = 0; i < arrayBlock.getPositionCount(); i++) {
                    appendTransformedGeometryValueForRead(arrayType.getElementType(), listType.elementType(), arrayBlock, i, elementBuilder);
                }
            });
            return;
        }

        if (trinoType instanceof MapType mapType && icebergType instanceof Types.MapType mapIcebergType) {
            SqlMap sqlMap = mapType.getObject(block, position);
            int rawOffset = sqlMap.getRawOffset();
            ((MapBlockBuilder) builder).buildEntry((keyBuilder, valueBuilder) -> {
                for (int i = 0; i < sqlMap.getSize(); i++) {
                    int rawPosition = rawOffset + i;
                    appendTransformedGeometryValueForRead(mapType.getKeyType(), mapIcebergType.keyType(), sqlMap.getRawKeyBlock(), rawPosition, keyBuilder);
                    appendTransformedGeometryValueForRead(mapType.getValueType(), mapIcebergType.valueType(), sqlMap.getRawValueBlock(), rawPosition, valueBuilder);
                }
            });
            return;
        }

        if (trinoType instanceof RowType rowType && icebergType instanceof Types.StructType structType) {
            SqlRow sqlRow = rowType.getObject(block, position);
            int rawIndex = sqlRow.getRawIndex();
            ((RowBlockBuilder) builder).buildEntry(fieldBuilders -> {
                for (int fieldIndex = 0; fieldIndex < rowType.getFields().size(); fieldIndex++) {
                    appendTransformedGeometryValueForRead(
                            rowType.getFields().get(fieldIndex).getType(),
                            structType.fields().get(fieldIndex).type(),
                            sqlRow.getRawFieldBlock(fieldIndex),
                            rawIndex,
                            fieldBuilders.get(fieldIndex));
                }
            });
            return;
        }

        builder.append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(position));
    }

    private static boolean isIcebergGeospatialType(org.apache.iceberg.types.Type.PrimitiveType type)
    {
        return type instanceof Types.GeometryType || type instanceof Types.GeographyType;
    }

    private static int getIcebergGeospatialSrid(org.apache.iceberg.types.Type.PrimitiveType type)
    {
        if (type instanceof Types.GeometryType geometryType) {
            String crs = geometryType.crs();
            return (crs == null) ? OGC_CRS84_SRID : JtsGeometrySerde.crsToSrid(crs);
        }
        if (type instanceof Types.GeographyType geographyType) {
            String crs = geographyType.crs();
            return (crs == null) ? OGC_CRS84_SRID : JtsGeometrySerde.crsToSrid(crs);
        }
        throw new IllegalArgumentException("Unsupported geospatial type: " + type);
    }

    /**
     * @param allRowsPruned the reader pruned every row group or stripe of the split, so the page source produces no pages
     */
    public record ReaderPageSourceWithRowPositions(
            ConnectorPageSource pageSource,
            OptionalLong startRowPosition,
            OptionalLong endRowPosition,
            boolean allRowsPruned)
    {
        public ReaderPageSourceWithRowPositions
        {
            requireNonNull(pageSource, "pageSource is null");
            requireNonNull(startRowPosition, "startRowPosition is null");
            requireNonNull(endRowPosition, "endRowPosition is null");
            checkArgument(!allRowsPruned || startRowPosition.isEmpty(), "row positions must be empty when all rows are pruned");
        }
    }

    private static class DereferenceChain
    {
        private final ColumnIdentity baseColumnIdentity;
        private final List<Integer> path;

        public DereferenceChain(ColumnIdentity baseColumnIdentity, List<Integer> path)
        {
            this.baseColumnIdentity = requireNonNull(baseColumnIdentity, "baseColumnIdentity is null");
            this.path = ImmutableList.copyOf(requireNonNull(path, "path is null"));
        }

        /**
         * Get prefixes of this Dereference chain in increasing order of lengths.
         */
        public Iterable<DereferenceChain> orderedPrefixes()
        {
            return () -> new AbstractIterator<>()
            {
                private int prefixLength;

                @Override
                public DereferenceChain computeNext()
                {
                    if (prefixLength > path.size()) {
                        return endOfData();
                    }
                    return new DereferenceChain(baseColumnIdentity, path.subList(0, prefixLength++));
                }
            };
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }

            DereferenceChain that = (DereferenceChain) o;
            return Objects.equals(baseColumnIdentity, that.baseColumnIdentity) &&
                    Objects.equals(path, that.path);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(baseColumnIdentity, path);
        }
    }

    private record MergeRowIdTransform(
            VariableWidthBlock filePath,
            IntArrayBlock partitionSpecId,
            VariableWidthBlock partitionData,
            OptionalLong fileFirstRowId,
            Integer sourceRowIdChannel,
            LongArrayBlock fileRecordCount,
            LongArrayBlock fileSize,
            VariableWidthBlock fileFormat)
            implements Function<SourcePage, Block>
    {
        private static Function<SourcePage, Block> create(
                Slice filePath,
                int partitionSpecId,
                Slice partitionData,
                OptionalLong fileFirstRowId,
                Integer sourceRowIdChannel,
                long fileRecordCount,
                long fileSize,
                IcebergFileFormat fileFormat)
        {
            Slice fileFormatName = utf8Slice(fileFormat.name());
            return new MergeRowIdTransform(
                    new VariableWidthBlock(1, filePath, new int[] {0, filePath.length()}, Optional.empty()),
                    new IntArrayBlock(1, Optional.empty(), new int[] {partitionSpecId}),
                    new VariableWidthBlock(1, partitionData, new int[] {0, partitionData.length()}, Optional.empty()),
                    fileFirstRowId,
                    sourceRowIdChannel,
                    new LongArrayBlock(1, Optional.empty(), new long[] {fileRecordCount}),
                    new LongArrayBlock(1, Optional.empty(), new long[] {fileSize}),
                    new VariableWidthBlock(1, fileFormatName, new int[] {0, fileFormatName.length()}, Optional.empty()));
        }

        @Override
        public Block apply(SourcePage page)
        {
            Block rowPosition = page.getBlock(page.getChannelCount() - 1);
            int positionCount = page.getPositionCount();

            Block storedSourceRowId = sourceRowIdChannel == null ? null : page.getBlock(sourceRowIdChannel);

            Block sourceRowIdBlock;
            if (storedSourceRowId != null && !storedSourceRowId.mayHaveNull()) {
                sourceRowIdBlock = storedSourceRowId;
            }
            else if (fileFirstRowId.isPresent()) {
                long firstRowId = fileFirstRowId.orElseThrow();
                long[] rowIds = new long[positionCount];
                for (int i = 0; i < positionCount; i++) {
                    if (storedSourceRowId != null && !storedSourceRowId.isNull(i)) {
                        rowIds[i] = BIGINT.getLong(storedSourceRowId, i);
                    }
                    else {
                        rowIds[i] = addExact(firstRowId, BIGINT.getLong(rowPosition, i));
                    }
                }
                sourceRowIdBlock = new LongArrayBlock(positionCount, Optional.empty(), rowIds);
            }
            else if (storedSourceRowId != null) {
                sourceRowIdBlock = storedSourceRowId;
            }
            else {
                // No row IDs available (v2 table or file without row IDs assigned)
                sourceRowIdBlock = RunLengthEncodedBlock.create(BIGINT.createNullBlock(), positionCount);
            }

            Block[] fields = {
                    RunLengthEncodedBlock.create(filePath, rowPosition.getPositionCount()),
                    rowPosition,
                    RunLengthEncodedBlock.create(partitionSpecId, positionCount),
                    RunLengthEncodedBlock.create(partitionData, positionCount),
                    sourceRowIdBlock,
                    RunLengthEncodedBlock.create(fileRecordCount, positionCount),
                    RunLengthEncodedBlock.create(fileSize, positionCount),
                    RunLengthEncodedBlock.create(fileFormat, positionCount),
            };
            return RowBlock.fromFieldBlocks(positionCount, fields);
        }
    }

    private record DataSequenceNumberTransform(long defaultSequenceNumber, int sequenceNumberChannel)
            implements Function<SourcePage, Block>
    {
        @Override
        public Block apply(SourcePage page)
        {
            Block sequenceNumberBlock = page.getBlock(sequenceNumberChannel);
            if (!sequenceNumberBlock.mayHaveNull()) {
                return sequenceNumberBlock;
            }

            long[] sequenceNumber = new long[page.getPositionCount()];
            for (int i = 0; i < page.getPositionCount(); i++) {
                if (sequenceNumberBlock.isNull(i)) {
                    sequenceNumber[i] = defaultSequenceNumber;
                }
                else {
                    sequenceNumber[i] = BIGINT.getLong(sequenceNumberBlock, i);
                }
            }
            return new LongArrayBlock(page.getPositionCount(), Optional.empty(), sequenceNumber);
        }
    }

    private record RowIdTransform(long fileFirstRowId, int rowIdChannel)
            implements Function<SourcePage, Block>
    {
        @Override
        public Block apply(SourcePage page)
        {
            Block rowIdBlock = rowIdChannel >= 0 ? page.getBlock(rowIdChannel) : null;
            if (rowIdBlock != null && !rowIdBlock.mayHaveNull()) {
                return rowIdBlock;
            }

            Block rowPos = page.getBlock(page.getChannelCount() - 1);
            long[] rowId = new long[page.getPositionCount()];
            for (int i = 0; i < page.getPositionCount(); i++) {
                if (rowIdBlock == null || rowIdBlock.isNull(i)) {
                    rowId[i] = addExact(fileFirstRowId, BIGINT.getLong(rowPos, i));
                }
                else {
                    rowId[i] = BIGINT.getLong(rowIdBlock, i);
                }
            }
            return new LongArrayBlock(page.getPositionCount(), Optional.empty(), rowId);
        }
    }

    private record GetRowPositionFromSource()
            implements Function<SourcePage, Block>
    {
        @Override
        public Block apply(SourcePage page)
        {
            return page.getBlock(page.getChannelCount() - 1);
        }
    }

    private record PrefixColumnsSourcePage(SourcePage sourcePage, int channelCount, int[] channels)
            implements SourcePage
    {
        private static final long INSTANCE_SIZE = instanceSize(PrefixColumnsSourcePage.class);

        private PrefixColumnsSourcePage
        {
            requireNonNull(sourcePage, "sourcePage is null");
            checkArgument(channelCount >= 0, "channelCount is negative");
            checkArgument(channelCount < sourcePage.getChannelCount(), "channelCount is greater than or equal to sourcePage channel count");
            checkArgument(channels.length == channelCount, "channels length does not match channelCount");
        }

        private PrefixColumnsSourcePage(SourcePage sourcePage, int channelCount)
        {
            this(sourcePage, channelCount, IntStream.range(0, channelCount).toArray());
        }

        @Override
        public int getPositionCount()
        {
            return sourcePage.getPositionCount();
        }

        @Override
        public long getSizeInBytes()
        {
            return sourcePage.getSizeInBytes();
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return INSTANCE_SIZE +
                    sizeOf(channels) +
                    sourcePage.getRetainedSizeInBytes();
        }

        @Override
        public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
        {
            consumer.accept(this, INSTANCE_SIZE);
            consumer.accept(channels, sizeOf(channels));
            sourcePage.retainedBytesForEachPart(consumer);
        }

        @Override
        public int getChannelCount()
        {
            return channelCount;
        }

        @Override
        public Block getBlock(int channel)
        {
            checkIndex(channel, channelCount);
            return sourcePage.getBlock(channel);
        }

        @Override
        public Page getPage()
        {
            return sourcePage.getColumns(channels);
        }

        @Override
        public boolean trySelectPositions(int[] positions, int offset, int size)
        {
            return sourcePage.trySelectPositions(positions, offset, size);
        }

        @Override
        public Page getColumns(int[] channels)
        {
            for (int channel : channels) {
                checkIndex(channel, channelCount);
            }
            return sourcePage.getColumns(channels);
        }

        @Override
        public void selectPositions(int[] positions, int offset, int size)
        {
            sourcePage.selectPositions(positions, offset, size);
        }
    }

    public static OrcReaderOptions withSessionOrcReaderOptions(OrcReaderOptions configuredOptions, ConnectorSession session)
    {
        return configuredOptions
                .withMaxMergeDistance(getOrcMaxMergeDistance(session))
                .withMaxBufferSize(getOrcMaxBufferSize(session))
                .withStreamBufferSize(getOrcStreamBufferSize(session))
                .withTinyStripeThreshold(getOrcTinyStripeThreshold(session))
                .withMaxReadBlockSize(getOrcMaxReadBlockSize(session))
                .withLazyReadSmallRanges(getOrcLazyReadSmallRanges(session))
                .withNestedLazy(isOrcNestedLazy(session))
                .withBloomFiltersEnabled(isOrcBloomFiltersEnabled(session));
    }

    public static ParquetReaderOptions withSessionParquetReaderOptions(ParquetReaderOptions configuredOptions, ConnectorSession session)
    {
        return ParquetReaderOptions.builder(configuredOptions)
                .withMaxReadBlockSize(getParquetMaxReadBlockSize(session))
                .withMaxReadBlockRowCount(getParquetMaxReadBlockRowCount(session))
                .withSmallFileThreshold(getParquetSmallFileThreshold(session))
                .withIgnoreStatistics(isParquetIgnoreStatistics(session))
                .withBloomFilter(useParquetBloomFilter(session))
                .withUseColumnIndex(isParquetUseColumnIndex(session))
                .withVectorizedDecodingEnabled(isParquetVectorizedDecodingEnabled(session))
                .build();
    }
}
