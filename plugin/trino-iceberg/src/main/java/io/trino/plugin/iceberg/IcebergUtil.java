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
import com.google.common.base.Joiner;
import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceUtf8;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.filesystem.FileEntry;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInputFile;
import io.trino.parquet.writer.VariantShreddingMode;
import io.trino.plugin.hive.HiveCompressionCodec;
import io.trino.plugin.hive.HiveCompressionOption;
import io.trino.plugin.iceberg.PartitionTransforms.ColumnTransform;
import io.trino.plugin.iceberg.catalog.IcebergTableOperations;
import io.trino.plugin.iceberg.catalog.IcebergTableOperationsProvider;
import io.trino.plugin.iceberg.catalog.TrinoCatalog;
import io.trino.plugin.iceberg.util.DefaultLocationProvider;
import io.trino.plugin.iceberg.util.ObjectStoreLocationProvider;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.SqlRow;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorViewDefinition.ViewColumn;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.UuidType;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import jakarta.annotation.Nullable;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HistoryEntry;
import org.apache.iceberg.IcebergManifestUtils;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Partitioning;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotUpdate;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.mapping.MappedField;
import org.apache.iceberg.mapping.MappedFields;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.types.Type.PrimitiveType;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.StructType;
import org.apache.parquet.schema.MessageType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.invoke.MethodHandle;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntPredicate;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.builderWithExpectedSize;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.concat;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.metastore.Table.TABLE_COMMENT;
import static io.trino.parquet.writer.ParquetWriter.SUPPORTED_BLOOM_FILTER_TYPES;
import static io.trino.plugin.base.io.ByteBuffers.getWrappedBytes;
import static io.trino.plugin.hive.HiveCompressionCodec.GZIP;
import static io.trino.plugin.hive.HiveCompressionCodec.LZ4;
import static io.trino.plugin.hive.HiveCompressionCodec.NONE;
import static io.trino.plugin.hive.HiveCompressionCodec.SNAPPY;
import static io.trino.plugin.hive.HiveCompressionCodec.ZSTD;
import static io.trino.plugin.iceberg.ColumnIdentity.createColumnIdentity;
import static io.trino.plugin.iceberg.IcebergColumnHandle.fileModifiedTimeColumnHandle;
import static io.trino.plugin.iceberg.IcebergColumnHandle.fileModifiedTimeColumnMetadata;
import static io.trino.plugin.iceberg.IcebergColumnHandle.lastUpdatedSequenceNumberColumnMetadata;
import static io.trino.plugin.iceberg.IcebergColumnHandle.mergeBaseColumns;
import static io.trino.plugin.iceberg.IcebergColumnHandle.partitionColumnMetadata;
import static io.trino.plugin.iceberg.IcebergColumnHandle.pathColumnHandle;
import static io.trino.plugin.iceberg.IcebergColumnHandle.pathColumnMetadata;
import static io.trino.plugin.iceberg.IcebergColumnHandle.rowIdColumnMetadata;
import static io.trino.plugin.iceberg.IcebergDefaultValues.formatIcebergDefaultAsSql;
import static io.trino.plugin.iceberg.IcebergDefaultValues.parseDefaultValue;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_FILESYSTEM_ERROR;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_INVALID_METADATA;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_INVALID_PARTITION_VALUE;
import static io.trino.plugin.iceberg.IcebergFileFormat.PARQUET;
import static io.trino.plugin.iceberg.IcebergMetadata.calculateTableCompressionProperties;
import static io.trino.plugin.iceberg.IcebergTableProperties.COMPRESSION_CODEC;
import static io.trino.plugin.iceberg.IcebergTableProperties.DATA_LOCATION_PROPERTY;
import static io.trino.plugin.iceberg.IcebergTableProperties.DELETE_AFTER_COMMIT_ENABLED;
import static io.trino.plugin.iceberg.IcebergTableProperties.FILE_FORMAT_PROPERTY;
import static io.trino.plugin.iceberg.IcebergTableProperties.FORMAT_VERSION_PROPERTY;
import static io.trino.plugin.iceberg.IcebergTableProperties.GC_ENABLED_PROPERTY;
import static io.trino.plugin.iceberg.IcebergTableProperties.LOCATION_PROPERTY;
import static io.trino.plugin.iceberg.IcebergTableProperties.MAX_COMMIT_RETRY;
import static io.trino.plugin.iceberg.IcebergTableProperties.MAX_INFERRED_METRICS_COLUMN_DEFAULTS;
import static io.trino.plugin.iceberg.IcebergTableProperties.MAX_PREVIOUS_VERSIONS;
import static io.trino.plugin.iceberg.IcebergTableProperties.OBJECT_STORE_LAYOUT_ENABLED_PROPERTY;
import static io.trino.plugin.iceberg.IcebergTableProperties.ORC_BLOOM_FILTER_COLUMNS_PROPERTY;
import static io.trino.plugin.iceberg.IcebergTableProperties.ORC_BLOOM_FILTER_FPP_PROPERTY;
import static io.trino.plugin.iceberg.IcebergTableProperties.PARQUET_BLOOM_FILTER_COLUMNS_PROPERTY;
import static io.trino.plugin.iceberg.IcebergTableProperties.PARQUET_VARIANT_SHREDDING_MODE;
import static io.trino.plugin.iceberg.IcebergTableProperties.PARQUET_WRITER_ROW_GROUP_SIZE;
import static io.trino.plugin.iceberg.IcebergTableProperties.PARTITIONING_PROPERTY;
import static io.trino.plugin.iceberg.IcebergTableProperties.PROTECTED_ICEBERG_NATIVE_PROPERTIES;
import static io.trino.plugin.iceberg.IcebergTableProperties.SORTED_BY_PROPERTY;
import static io.trino.plugin.iceberg.IcebergTableProperties.SUPPORTED_PROPERTIES;
import static io.trino.plugin.iceberg.IcebergTableProperties.TARGET_MAX_FILE_SIZE;
import static io.trino.plugin.iceberg.IcebergTableProperties.getGcEnabled;
import static io.trino.plugin.iceberg.IcebergTableProperties.getMaxInferredMetricsColumnDefaults;
import static io.trino.plugin.iceberg.IcebergTableProperties.getMaxPreviousVersions;
import static io.trino.plugin.iceberg.IcebergTableProperties.getPartitioning;
import static io.trino.plugin.iceberg.IcebergTableProperties.getSortOrder;
import static io.trino.plugin.iceberg.IcebergTableProperties.isDeleteAfterCommitEnabled;
import static io.trino.plugin.iceberg.IcebergTableProperties.validateCompression;
import static io.trino.plugin.iceberg.IcebergTypes.convertIcebergValueToTrino;
import static io.trino.plugin.iceberg.PartitionFields.parsePartitionFields;
import static io.trino.plugin.iceberg.PartitionFields.toPartitionFields;
import static io.trino.plugin.iceberg.SortFieldUtils.parseSortFields;
import static io.trino.plugin.iceberg.SortFieldUtils.tryToSortFields;
import static io.trino.plugin.iceberg.TrinoMetricsReporter.TRINO_METRICS_REPORTER;
import static io.trino.plugin.iceberg.TypeConverter.toIcebergType;
import static io.trino.plugin.iceberg.TypeConverter.toIcebergTypeForNewColumn;
import static io.trino.plugin.iceberg.TypeConverter.toTrinoType;
import static io.trino.plugin.iceberg.util.ParquetUtil.findVariantPath;
import static io.trino.plugin.iceberg.util.SystemTableUtil.getAllPartitionFields;
import static io.trino.plugin.iceberg.util.SystemTableUtil.getPartitionColumnType;
import static io.trino.plugin.iceberg.util.Timestamps.timestampFromNanos;
import static io.trino.plugin.iceberg.util.Timestamps.timestampTzFromMicros;
import static io.trino.plugin.iceberg.util.Timestamps.timestampTzFromNanos;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.INVALID_TABLE_PROPERTY;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.TABLE_ALREADY_EXISTS;
import static io.trino.spi.block.RowValueBuilder.buildRowValue;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TimeType.TIME_MICROS;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.TypeUtils.containsTimestampWithTimeZone;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.UuidType.javaUuidToTrinoUuid;
import static java.lang.Boolean.parseBoolean;
import static java.lang.Double.parseDouble;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Float.parseFloat;
import static java.lang.Integer.parseInt;
import static java.lang.Long.parseLong;
import static java.lang.String.format;
import static java.math.RoundingMode.UNNECESSARY;
import static java.util.Comparator.comparing;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static org.apache.iceberg.TableProperties.AVRO_COMPRESSION;
import static org.apache.iceberg.TableProperties.COMMIT_NUM_RETRIES;
import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT;
import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT_DEFAULT;
import static org.apache.iceberg.TableProperties.FORMAT_VERSION;
import static org.apache.iceberg.TableProperties.GC_ENABLED;
import static org.apache.iceberg.TableProperties.GC_ENABLED_DEFAULT;
import static org.apache.iceberg.TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED;
import static org.apache.iceberg.TableProperties.METADATA_PREVIOUS_VERSIONS_MAX;
import static org.apache.iceberg.TableProperties.METRICS_MAX_INFERRED_COLUMN_DEFAULTS;
import static org.apache.iceberg.TableProperties.OBJECT_STORE_ENABLED;
import static org.apache.iceberg.TableProperties.OBJECT_STORE_ENABLED_DEFAULT;
import static org.apache.iceberg.TableProperties.ORC_BLOOM_FILTER_COLUMNS;
import static org.apache.iceberg.TableProperties.ORC_BLOOM_FILTER_FPP;
import static org.apache.iceberg.TableProperties.ORC_COMPRESSION;
import static org.apache.iceberg.TableProperties.PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX;
import static org.apache.iceberg.TableProperties.PARQUET_COMPRESSION;
import static org.apache.iceberg.TableProperties.PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX;
import static org.apache.iceberg.TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES;
import static org.apache.iceberg.TableProperties.PARQUET_SHRED_VARIANTS;
import static org.apache.iceberg.TableProperties.WRITE_DATA_LOCATION;
import static org.apache.iceberg.TableProperties.WRITE_LOCATION_PROVIDER_IMPL;
import static org.apache.iceberg.TableProperties.WRITE_TARGET_FILE_SIZE_BYTES;
import static org.apache.iceberg.TableUtil.formatVersion;
import static org.apache.iceberg.expressions.Expressions.lit;
import static org.apache.iceberg.types.Type.TypeID.BINARY;
import static org.apache.iceberg.types.Type.TypeID.FIXED;
import static org.apache.iceberg.util.PropertyUtil.propertyAsBoolean;

public final class IcebergUtil
{
    public static final String TRINO_TABLE_METADATA_INFO_VALID_FOR = "trino_table_metadata_info_valid_for";
    public static final String TRINO_TABLE_COMMENT_CACHE_PREVENTED = "trino_table_comment_cache_prevented";
    public static final String COLUMN_TRINO_NOT_NULL_PROPERTY = "trino_not_null";
    public static final String COLUMN_TRINO_TYPE_ID_PROPERTY = "trino_type_id";

    public static final String METADATA_FOLDER_NAME = "metadata";
    public static final String METADATA_FILE_EXTENSION = ".metadata.json";
    public static final String TRINO_QUERY_ID_NAME = "trino_query_id";
    public static final String TRINO_USER_NAME = "trino_user";
    // Fewer manifests than this are read one after another on the calling thread, as a pool costs them more than it saves
    public static final int INLINE_MANIFEST_DECODE_THRESHOLD = 4;
    // Manifests listing this many files are read faster in parallel than one after another on the calling thread
    private static final long INLINE_SCAN_PLANNING_MAX_FILES = 4096;
    // For backward compatibility only. DO NOT USE.
    private static final String BROKEN_ORC_BLOOM_FILTER_FPP_KEY = "orc.bloom.filter.fpp";
    // For backward compatibility only. DO NOT USE.
    private static final String BROKEN_ORC_BLOOM_FILTER_COLUMNS_KEY = "orc.bloom.filter.columns";
    // Iceberg v3 row lineage field names
    private static final Set<String> ROW_LINEAGE_FIELD_NAMES = ImmutableSet.of(MetadataColumns.ROW_ID.name(), MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name());
    // Row lineage field names and the hidden columns Trino exposes them as
    private static final Set<String> RESERVED_ROW_LINEAGE_COLUMN_NAMES = ImmutableSet.<String>builder()
            .addAll(ROW_LINEAGE_FIELD_NAMES)
            .add(IcebergMetadataColumn.ROW_ID.getColumnName())
            .add(IcebergMetadataColumn.LAST_UPDATED_SEQUENCE_NUMBER.getColumnName())
            .build();
    private static final Pattern SIMPLE_NAME = Pattern.compile("[a-z][a-z0-9]*");
    // Metadata file name examples
    //  - 00001-409702ba-4735-4645-8f14-09537cc0b2c8.metadata.json
    //  - 00001-409702ba-4735-4645-8f14-09537cc0b2c8.gz.metadata.json (https://github.com/apache/iceberg/blob/ab398a0d5ff195f763f8c7a4358ac98fa38a8de7/core/src/main/java/org/apache/iceberg/TableMetadataParser.java#L141)
    //  - 00001-409702ba-4735-4645-8f14-09537cc0b2c8.metadata.json.gz (https://github.com/apache/iceberg/blob/ab398a0d5ff195f763f8c7a4358ac98fa38a8de7/core/src/main/java/org/apache/iceberg/TableMetadataParser.java#L146)
    private static final Pattern METADATA_FILE_NAME_PATTERN = Pattern.compile("(?<version>\\d+)-(?<uuid>[-a-fA-F0-9]*)(?<compression>\\.[a-zA-Z0-9]+)?" + Pattern.quote(METADATA_FILE_EXTENSION) + "(?<compression2>\\.[a-zA-Z0-9]+)?");
    // Hadoop Generated Metadata file name examples
    //  - v0.metadata.json
    //  - v0.gz.metadata.json
    //  - v0.metadata.json.gz
    private static final Pattern HADOOP_GENERATED_METADATA_FILE_NAME_PATTERN = Pattern.compile("v(?<version>\\d+)(?<compression>\\.[a-zA-Z0-9]+)?" + Pattern.quote(METADATA_FILE_EXTENSION) + "(?<compression2>\\.[a-zA-Z0-9]+)?");

    private IcebergUtil() {}

    public static BaseTable loadIcebergTable(TrinoCatalog catalog, IcebergTableOperationsProvider tableOperationsProvider, ConnectorSession session, SchemaTableName table)
    {
        TableOperations operations = tableOperationsProvider.createTableOperations(
                catalog,
                session,
                table.getSchemaName(),
                table.getTableName(),
                Optional.empty(),
                Optional.empty());
        return new BaseTable(operations, quotedTableName(table), TRINO_METRICS_REPORTER);
    }

    public static BaseTable getIcebergTableWithMetadata(
            TrinoCatalog catalog,
            IcebergTableOperationsProvider tableOperationsProvider,
            ConnectorSession session,
            SchemaTableName table,
            TableMetadata tableMetadata)
    {
        IcebergTableOperations operations = tableOperationsProvider.createTableOperations(
                catalog,
                session,
                table.getSchemaName(),
                table.getTableName(),
                Optional.empty(),
                Optional.empty());
        operations.initializeFromMetadata(tableMetadata);
        return new BaseTable(operations, quotedTableName(table), TRINO_METRICS_REPORTER);
    }

    /**
     * Builds the field indexes that Iceberg schemas and struct types otherwise build lazily, without
     * synchronization, on first use. Call this before the metadata is shared with other threads, so
     * that threads reading it concurrently only ever read the indexes. The case-insensitive indexes
     * are left out, since building them fails for names that differ only in case, and concurrent
     * metadata lookups do not use them.
     */
    public static TableMetadata buildSchemaIndexes(TableMetadata metadata)
    {
        for (Schema schema : metadata.schemas()) {
            // Looking up any id or name builds the index for that kind of lookup
            schema.findField(0);
            schema.findField("_");
            schema.idToName();
            schema.accessorForField(0);
            schema.identifierFieldIds();
            buildStructIndexes(schema.asStruct());
        }
        for (PartitionSpec spec : metadata.specs()) {
            buildStructIndexes(spec.partitionType());
        }
        return metadata;
    }

    private static void buildStructIndexes(org.apache.iceberg.types.Type type)
    {
        if (type.isStructType()) {
            StructType struct = type.asStructType();
            struct.field(0);
            struct.field("_");
            for (NestedField field : struct.fields()) {
                buildStructIndexes(field.type());
            }
        }
        else if (type.isListType()) {
            buildStructIndexes(type.asListType().elementType());
        }
        else if (type.isMapType()) {
            buildStructIndexes(type.asMapType().keyType());
            buildStructIndexes(type.asMapType().valueType());
        }
    }

    public static List<IcebergColumnHandle> getPartitionColumns(Table table, TypeManager typeManager)
    {
        Set<Integer> projectedIds = table.spec().fields().stream().map(PartitionField::sourceId).collect(toImmutableSet());
        return getProjectedColumns(table.schema(), typeManager, projectedIds);
    }

    public static List<IcebergColumnHandle> getProjectedColumns(Schema schema, TypeManager typeManager, Set<Integer> fieldIds)
    {
        Map<Integer, NestedField> indexById = TypeUtil.indexById(schema.asStruct());
        return getProjectedColumns(schema, typeManager, indexById, fieldIds /* project selected columns */);
    }

    private static List<IcebergColumnHandle> getProjectedColumns(Schema schema, TypeManager typeManager, Map<Integer, NestedField> indexById, Set<Integer> fieldIds)
    {
        ImmutableList.Builder<IcebergColumnHandle> columns = builderWithExpectedSize(fieldIds.size());
        Map<Integer, Integer> indexParents = TypeUtil.indexParents(schema.asStruct());
        Map<Integer, List<Integer>> indexPaths = indexById.entrySet().stream()
                .collect(toImmutableMap(Entry::getKey, entry -> ImmutableList.copyOf(buildPath(indexParents, entry.getKey()))));

        for (int fieldId : fieldIds) {
            columns.add(createColumnHandle(typeManager, fieldId, indexById, indexPaths));
        }
        return columns.build();
    }

    public static IcebergColumnHandle createColumnHandle(TypeManager typeManager, int fieldId, Map<Integer, NestedField> indexById, Map<Integer, List<Integer>> indexPaths)
    {
        NestedField childField = indexById.get(fieldId);
        NestedField baseField = childField;

        List<Integer> path = requireNonNull(indexPaths.get(fieldId));
        if (!path.isEmpty()) {
            baseField = indexById.get(path.getFirst());
            path = ImmutableList.<Integer>builderWithExpectedSize(path.size())
                    .addAll(path.subList(1, path.size())) // Base column id shouldn't exist in IcebergColumnHandle.path
                    .add(fieldId) // Append the leaf field id
                    .build();
        }
        return createColumnHandle(baseField, childField, typeManager, path);
    }

    public static List<Integer> buildPath(Map<Integer, Integer> indexParents, int fieldId)
    {
        List<Integer> path = new ArrayList<>();
        while (indexParents.containsKey(fieldId)) {
            int parentId = indexParents.get(fieldId);
            path.add(parentId);
            fieldId = parentId;
        }
        return ImmutableList.copyOf(path.reversed());
    }

    public static boolean isGcEnabled(TableMetadata metadata)
    {
        return propertyAsBoolean(metadata.properties(), GC_ENABLED, GC_ENABLED_DEFAULT);
    }

    public static Map<String, Object> getIcebergTableProperties(BaseTable icebergTable)
    {
        ImmutableMap.Builder<String, Object> properties = ImmutableMap.builder();
        IcebergFileFormat fileFormat = getFileFormat(icebergTable);
        properties.put(FILE_FORMAT_PROPERTY, fileFormat);
        if (icebergTable.spec().isPartitioned()) {
            properties.put(PARTITIONING_PROPERTY, toPartitionFields(icebergTable.spec()));
        }

        Optional<HiveCompressionCodec> compressionCodec = getHiveCompressionCodec(fileFormat, icebergTable.properties());

        compressionCodec.ifPresent(hiveCompressionCodec -> properties.put(COMPRESSION_CODEC, HiveCompressionOption.valueOf(hiveCompressionCodec.name())));

        SortOrder sortOrder = icebergTable.sortOrder();
        if (sortOrder.isSorted()) {
            tryToSortFields(sortOrder).ifPresent(sortColumnNames -> properties.put(SORTED_BY_PROPERTY, sortColumnNames));
        }

        if (!icebergTable.location().isEmpty()) {
            properties.put(LOCATION_PROPERTY, icebergTable.location());
        }

        int formatVersion = formatVersion(icebergTable);
        properties.put(FORMAT_VERSION_PROPERTY, formatVersion);

        if (icebergTable.properties().containsKey(COMMIT_NUM_RETRIES)) {
            int commitNumRetries = parseInt(icebergTable.properties().get(COMMIT_NUM_RETRIES));
            properties.put(MAX_COMMIT_RETRY, commitNumRetries);
        }

        if (icebergTable.properties().containsKey(METADATA_DELETE_AFTER_COMMIT_ENABLED)) {
            boolean deleteAfterCommitEnabled = parseBoolean(icebergTable.properties().get(METADATA_DELETE_AFTER_COMMIT_ENABLED));
            properties.put(DELETE_AFTER_COMMIT_ENABLED, deleteAfterCommitEnabled);
        }

        if (icebergTable.properties().containsKey(GC_ENABLED)) {
            boolean gcEnabled = parseBoolean(icebergTable.properties().get(GC_ENABLED));
            properties.put(GC_ENABLED_PROPERTY, gcEnabled);
        }

        if (icebergTable.properties().containsKey(METADATA_PREVIOUS_VERSIONS_MAX)) {
            int maxPreviousVersions = parseInt(icebergTable.properties().get(METADATA_PREVIOUS_VERSIONS_MAX));
            properties.put(MAX_PREVIOUS_VERSIONS, maxPreviousVersions);
        }

        if (icebergTable.properties().containsKey(METRICS_MAX_INFERRED_COLUMN_DEFAULTS)) {
            int maxInferredColumnDefaults = parseInt(icebergTable.properties().get(METRICS_MAX_INFERRED_COLUMN_DEFAULTS));
            properties.put(MAX_INFERRED_METRICS_COLUMN_DEFAULTS, maxInferredColumnDefaults);
        }

        if (icebergTable.properties().containsKey(WRITE_TARGET_FILE_SIZE_BYTES)) {
            properties.put(TARGET_MAX_FILE_SIZE, DataSize.succinctBytes(Long.parseLong(icebergTable.properties().get(WRITE_TARGET_FILE_SIZE_BYTES))));
        }

        if (icebergTable.properties().containsKey(PARQUET_ROW_GROUP_SIZE_BYTES)) {
            properties.put(PARQUET_WRITER_ROW_GROUP_SIZE, DataSize.succinctBytes(Long.parseLong(icebergTable.properties().get(PARQUET_ROW_GROUP_SIZE_BYTES))));
        }

        getParquetVariantShreddingMode(icebergTable.properties())
                .ifPresent(mode -> properties.put(PARQUET_VARIANT_SHREDDING_MODE, mode));

        // iceberg ORC format bloom filter properties
        Optional<String> orcBloomFilterColumns = getOrcBloomFilterColumns(icebergTable.properties());
        if (orcBloomFilterColumns.isPresent()) {
            properties.put(ORC_BLOOM_FILTER_COLUMNS_PROPERTY, Splitter.on(',').trimResults().omitEmptyStrings().splitToList(orcBloomFilterColumns.get()));
        }
        // iceberg ORC format bloom filter properties
        Optional<String> orcBloomFilterFpp = getOrcBloomFilterFpp(icebergTable.properties());
        if (orcBloomFilterFpp.isPresent()) {
            properties.put(ORC_BLOOM_FILTER_FPP_PROPERTY, Double.parseDouble(orcBloomFilterFpp.get()));
        }

        // iceberg Parquet format bloom filter properties
        Set<String> parquetBloomFilterColumns = getParquetBloomFilterColumns(icebergTable.properties());
        if (!parquetBloomFilterColumns.isEmpty()) {
            properties.put(PARQUET_BLOOM_FILTER_COLUMNS_PROPERTY, ImmutableList.copyOf(parquetBloomFilterColumns));
        }

        if (parseBoolean(icebergTable.properties().getOrDefault(OBJECT_STORE_ENABLED, "false"))) {
            properties.put(OBJECT_STORE_LAYOUT_ENABLED_PROPERTY, true);
        }

        Optional<String> dataLocation = Optional.ofNullable(icebergTable.properties().get(WRITE_DATA_LOCATION));
        dataLocation.ifPresent(location -> properties.put(DATA_LOCATION_PROPERTY, location));

        return properties.buildOrThrow();
    }

    // Version 382-438 set incorrect table properties: https://github.com/trinodb/trino/commit/b89aac68c43e5392f23b8d6ba053bbeb6df85028#diff-2af3e19a6b656640a7d0bb73114ef224953a2efa04e569b1fe4da953b2cc6d15R418-R419
    // `orc.bloom.filter.columns` was set instead of `write.orc.bloom.filter.columns`, and `orc.bloom.filter.fpp` instead of `write.orc.bloom.filter.fpp`
    // These methods maintain backward compatibility for existing table.
    public static Optional<String> getOrcBloomFilterColumns(Map<String, String> properties)
    {
        return Stream.of(
                        properties.get(ORC_BLOOM_FILTER_COLUMNS),
                        properties.get(BROKEN_ORC_BLOOM_FILTER_COLUMNS_KEY))
                .filter(Objects::nonNull)
                .findFirst();
    }

    public static Set<String> getParquetBloomFilterColumns(Map<String, String> properties)
    {
        return properties.entrySet().stream()
                .filter(entry -> entry.getKey().startsWith(PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX) && "true".equals(entry.getValue()))
                .map(entry -> entry.getKey().substring(PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX.length()))
                .collect(toImmutableSet());
    }

    /// Returns empty if the table does not decide whether variants are shredded.
    public static Optional<VariantShreddingMode> getParquetVariantShreddingMode(Map<String, String> properties)
    {
        return Optional.ofNullable(properties.get(PARQUET_SHRED_VARIANTS))
                .map(value -> parseBoolean(value) ? VariantShreddingMode.AUTO : VariantShreddingMode.DISABLED);
    }

    public static Set<String> getParquetDictionaryDisabledColumnNames(Map<String, String> properties)
    {
        return properties.entrySet().stream()
                .filter(entry -> entry.getKey().startsWith(PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX) && !parseBoolean(entry.getValue()))
                .map(entry -> entry.getKey().substring(PARQUET_DICT_ENCODING_ENABLED_COLUMN_PREFIX.length()))
                .collect(toImmutableSet());
    }

    public static Set<String> resolveParquetDictionaryDisabledColumns(Schema schema, MessageType messageType, Set<String> columnNames)
    {
        if (columnNames.isEmpty()) {
            return ImmutableSet.of();
        }
        // The property names Iceberg columns, so match primitive columns by field id as Iceberg does.
        // The columns of a VARIANT have no field id. They are named by their group, because they depend on how it is shredded.
        return messageType.getColumns().stream()
                .map(column -> findVariantPath(messageType, column.getPath()).orElse(column.getPath()))
                .filter(path -> isParquetDictionaryDisabled(schema, messageType.getType(path), columnNames))
                .map(path -> String.join(".", path))
                .collect(toImmutableSet());
    }

    private static boolean isParquetDictionaryDisabled(Schema schema, org.apache.parquet.schema.Type column, Set<String> columnNames)
    {
        return column.getId() != null && columnNames.contains(schema.findColumnName(column.getId().intValue()));
    }

    public static Optional<String> getOrcBloomFilterFpp(Map<String, String> properties)
    {
        return Stream.of(
                        properties.get(ORC_BLOOM_FILTER_FPP),
                        properties.get(BROKEN_ORC_BLOOM_FILTER_FPP_KEY))
                .filter(Objects::nonNull)
                .findFirst();
    }

    public static List<IcebergColumnHandle> getTopLevelColumns(Schema schema, TypeManager typeManager)
    {
        return schema.columns().stream()
                .map(column -> getColumnHandle(column, typeManager))
                .collect(toImmutableList());
    }

    public static List<ColumnMetadata> getColumnMetadatas(Schema schema, Optional<IcebergPartitionColumn> partitionColumn, TypeManager typeManager, int formatVersion)
    {
        List<NestedField> icebergColumns = schema.columns();
        ImmutableList.Builder<ColumnMetadata> columns = builderWithExpectedSize(icebergColumns.size() + 5);
        for (NestedField column : icebergColumns) {
            Type type = toTrinoType(column.type(), typeManager);
            columns.add(ColumnMetadata.builder()
                    .setName(column.name())
                    .setType(type)
                    .setTimeZone(containsTimestampWithTimeZone(type) ? Optional.of(UTC_KEY) : Optional.empty())
                    .setNullable(column.isOptional())
                    .setComment(Optional.ofNullable(column.doc()))
                    .setDefaultValue(formatIcebergDefaultAsSql(column.writeDefault(), column.type()))
                    .build());
        }
        partitionColumn.ifPresent(column -> columns.add(partitionColumnMetadata(column)));
        columns.add(pathColumnMetadata());
        if (formatVersion >= 3) {
            columns.add(rowIdColumnMetadata());
            columns.add(lastUpdatedSequenceNumberColumnMetadata());
        }
        columns.add(fileModifiedTimeColumnMetadata());
        return columns.build();
    }

    public static Schema updateColumnComment(Schema schema, String columnName, String comment)
    {
        NestedField fieldToUpdate = schema.findField(columnName);
        checkArgument(fieldToUpdate != null, "Field %s does not exist", columnName);
        NestedField updatedField = NestedField.from(fieldToUpdate).withDoc(comment).build();
        List<NestedField> newFields = schema.columns().stream()
                .map(field -> (field.fieldId() == updatedField.fieldId()) ? updatedField : field)
                .toList();

        return new Schema(newFields, schema.getAliases(), schema.identifierFieldIds());
    }

    public static IcebergColumnHandle getColumnHandle(NestedField column, TypeManager typeManager)
    {
        return createColumnHandle(column, column, typeManager, ImmutableList.of());
    }

    private static IcebergColumnHandle createColumnHandle(NestedField baseColumn, NestedField childColumn, TypeManager typeManager, List<Integer> path)
    {
        return IcebergColumnHandle.builder(createColumnIdentity(baseColumn))
                .fieldType(toTrinoType(baseColumn.type(), typeManager), toTrinoType(childColumn.type(), typeManager))
                .path(path)
                .nullable(childColumn.isOptional())
                .comment(childColumn.doc())
                .build();
    }

    public static Schema schemaFromHandles(List<IcebergColumnHandle> columns)
    {
        return structTypeFromHandles(columns).asSchema();
    }

    public static StructType structTypeFromHandles(List<IcebergColumnHandle> columns)
    {
        // Merge by base column ID to handle nested field projections where multiple
        // nested fields from the same base struct appear (e.g., root.a, root.b both reference base column "root")
        List<NestedField> icebergColumns = mergeBaseColumns(columns).values().stream()
                .map(baseColumn -> NestedField.optional(
                        baseColumn.getId(),
                        baseColumn.getName(),
                        toIcebergType(baseColumn.getType(), baseColumn.getColumnIdentity())))
                .collect(toImmutableList());
        return StructType.of(icebergColumns);
    }

    public static Map<PartitionField, Integer> getIdentityPartitions(PartitionSpec partitionSpec)
    {
        ImmutableMap.Builder<PartitionField, Integer> columns = ImmutableMap.builder();
        for (int i = 0; i < partitionSpec.fields().size(); i++) {
            PartitionField field = partitionSpec.fields().get(i);
            if (field.transform().isIdentity()) {
                columns.put(field, i);
            }
        }
        return columns.buildOrThrow();
    }

    public static List<NestedField> primitiveFields(Schema schema)
    {
        return primitiveFields(schema.columns())
                .collect(toImmutableList());
    }

    private static Stream<NestedField> primitiveFields(List<NestedField> nestedFields)
    {
        return nestedFields.stream()
                .flatMap(IcebergUtil::primitiveFields);
    }

    private static Stream<NestedField> primitiveFields(NestedField nestedField)
    {
        org.apache.iceberg.types.Type type = nestedField.type();
        if (type.isPrimitiveType()) {
            return Stream.of(nestedField);
        }

        if (type.isNestedType()) {
            return primitiveFields(type.asNestedType().fields())
                    .map(field -> NestedField.from(field).withName(nestedField.name() + "." + field.name()).build());
        }

        if (type.isVariantType()) {
            return Stream.empty();
        }

        throw new IllegalStateException("Unsupported field type: " + nestedField);
    }

    public static Map<Integer, PrimitiveType> primitiveFieldTypes(Schema schema)
    {
        return primitiveFieldTypes(schema.columns())
                .collect(toImmutableMap(Entry::getKey, Entry::getValue));
    }

    private static Stream<Entry<Integer, PrimitiveType>> primitiveFieldTypes(List<NestedField> nestedFields)
    {
        return nestedFields.stream()
                .flatMap(IcebergUtil::primitiveFieldTypes);
    }

    private static Stream<Entry<Integer, PrimitiveType>> primitiveFieldTypes(NestedField nestedField)
    {
        org.apache.iceberg.types.Type fieldType = nestedField.type();
        if (fieldType.isPrimitiveType()) {
            return Stream.of(Map.entry(nestedField.fieldId(), fieldType.asPrimitiveType()));
        }

        if (fieldType.isNestedType()) {
            return primitiveFieldTypes(fieldType.asNestedType().fields());
        }

        if (fieldType.isVariantType()) {
            return Stream.empty();
        }

        throw new IllegalStateException("Unsupported field type: " + nestedField);
    }

    public static IcebergFileFormat getFileFormat(Table table)
    {
        return getFileFormat(table.properties());
    }

    public static IcebergFileFormat getFileFormat(Map<String, String> storageProperties)
    {
        return IcebergFileFormat.fromIceberg(FileFormat.valueOf(storageProperties
                .getOrDefault(DEFAULT_FILE_FORMAT, DEFAULT_FILE_FORMAT_DEFAULT)
                .toUpperCase(ENGLISH)));
    }

    public static Optional<String> getTableComment(Table table)
    {
        return Optional.ofNullable(table.properties().get(TABLE_COMMENT));
    }

    public static String quotedTableName(SchemaTableName name)
    {
        return quotedName(name.getSchemaName()) + "." + quotedName(name.getTableName());
    }

    public static String quotedName(String name)
    {
        if (SIMPLE_NAME.matcher(name).matches()) {
            return name;
        }
        return '"' + name.replace("\"", "\"\"") + '"';
    }

    public static boolean canEnforceColumnConstraintInSpecs(
            TypeOperators typeOperators,
            Table table,
            Set<Integer> partitionSpecIds,
            IcebergColumnHandle columnHandle,
            Domain domain)
    {
        List<PartitionSpec> partitionSpecs = table.specs().values().stream()
                .filter(partitionSpec -> partitionSpecIds.contains(partitionSpec.specId()))
                .collect(toImmutableList());

        if (partitionSpecs.isEmpty()) {
            return canEnforceConstraintWithinPartitioningSpec(typeOperators, table.spec(), columnHandle, domain);
        }

        return partitionSpecs.stream().allMatch(spec -> canEnforceConstraintWithinPartitioningSpec(typeOperators, spec, columnHandle, domain));
    }

    private static boolean canEnforceConstraintWithinPartitioningSpec(TypeOperators typeOperators, PartitionSpec spec, IcebergColumnHandle column, Domain domain)
    {
        for (PartitionField field : spec.getFieldsBySourceId(column.getId())) {
            if (canEnforceConstraintWithPartitionField(typeOperators, field, column, domain)) {
                return true;
            }
        }
        return false;
    }

    private static boolean canEnforceConstraintWithPartitionField(TypeOperators typeOperators, PartitionField field, IcebergColumnHandle column, Domain domain)
    {
        if (field.transform().isVoid()) {
            // Useless for filtering.
            return false;
        }
        if (field.transform().isIdentity()) {
            // A predicate on an identity partitioning column can always be enforced.
            return true;
        }

        ColumnTransform transform = PartitionTransforms.getColumnTransform(field, column.getType());
        if (transform.preservesNonNull()) {
            // Partitioning transform must return NULL for NULL input.
            // Below we assume it never returns NULL for non-NULL input,
            // so NULL values and non-NULL values are always segregated.
            // In practice, this condition matches the void transform only,
            // which isn't useful for filtering anyway.
            return false;
        }
        ValueSet valueSet = domain.getValues();

        return valueSet.getValuesProcessor().transform(
                ranges -> {
                    MethodHandle targetTypeEqualOperator = typeOperators.getEqualOperator(
                            transform.type(), InvocationConvention.simpleConvention(FAIL_ON_NULL, NEVER_NULL, NEVER_NULL));
                    for (Range range : ranges.getOrderedRanges()) {
                        if (!canEnforceRangeWithPartitioningField(field, transform, range, targetTypeEqualOperator)) {
                            return false;
                        }
                    }
                    return true;
                },
                _ -> false,
                _ -> true,
                _ -> false);
    }

    private static boolean canEnforceRangeWithPartitioningField(PartitionField field, ColumnTransform transform, Range range, MethodHandle targetTypeEqualOperator)
    {
        if (!transform.monotonic()) {
            // E.g. bucketing transform
            return false;
        }
        io.trino.spi.type.Type type = range.getType();
        if (!type.isOrderable()) {
            return false;
        }
        if (transform.type() instanceof VarcharType || transform.type() instanceof VarbinaryType) {
            // Iceberg prunes partitions with an inclusive projection, which may keep extra partitions. `d > v` becomes `truncate(d) >= truncate(v)`
            // and `d < v` becomes `truncate(d) <= truncate(v)`, so the partition of v may still be read regardless of the length of v.
            // Inclusive bounds are handled by the adjacent value check below.
            if ((!range.isLowUnbounded() && !range.isLowInclusive()) || (!range.isHighUnbounded() && !range.isHighInclusive())) {
                return false;
            }
        }
        if (!range.isLowUnbounded()) {
            Object boundedValue = range.getLowBoundedValue();
            Optional<Object> adjacentValue = range.isLowInclusive() ? type.getPreviousValue(boundedValue) : type.getNextValue(boundedValue);
            if (adjacentValue.isEmpty() || yieldSamePartitioningValue(field, transform, type, boundedValue, adjacentValue.get(), targetTypeEqualOperator)) {
                return false;
            }
        }
        if (!range.isHighUnbounded()) {
            Object boundedValue = range.getHighBoundedValue();
            Optional<Object> adjacentValue = range.isHighInclusive() ? type.getNextValue(boundedValue) : type.getPreviousValue(boundedValue);
            if (adjacentValue.isEmpty() || yieldSamePartitioningValue(field, transform, type, boundedValue, adjacentValue.get(), targetTypeEqualOperator)) {
                return false;
            }
        }
        return true;
    }

    private static boolean yieldSamePartitioningValue(
            PartitionField field,
            ColumnTransform transform,
            io.trino.spi.type.Type sourceType,
            Object first,
            Object second,
            MethodHandle targetTypeEqualOperator)
    {
        requireNonNull(first, "first is null");
        requireNonNull(second, "second is null");
        Object firstTransformed = transform.valueTransform().apply(writeNativeValue(sourceType, first), 0);
        Object secondTransformed = transform.valueTransform().apply(writeNativeValue(sourceType, second), 0);
        // The pushdown logic assumes NULLs and non-NULLs are segregated, so that we have to think about non-null values only.
        verify(firstTransformed != null && secondTransformed != null, "Transform for %s returned null for non-null input", field);
        try {
            return (boolean) targetTypeEqualOperator.invoke(firstTransformed, secondTransformed);
        }
        catch (Throwable throwable) {
            throw new RuntimeException(throwable);
        }
    }

    @Nullable
    public static Object deserializePartitionValue(Type type, String valueString, String name)
    {
        if (valueString == null) {
            return null;
        }

        try {
            if (type.equals(BOOLEAN)) {
                if (valueString.equalsIgnoreCase("true")) {
                    return true;
                }
                if (valueString.equalsIgnoreCase("false")) {
                    return false;
                }
                throw new IllegalArgumentException();
            }
            if (type.equals(INTEGER)) {
                return parseLong(valueString);
            }
            if (type.equals(BIGINT)) {
                return parseLong(valueString);
            }
            if (type.equals(REAL)) {
                return (long) floatToRawIntBits(parseFloat(valueString));
            }
            if (type.equals(DOUBLE)) {
                return parseDouble(valueString);
            }
            if (type.equals(DATE)) {
                return parseLong(valueString);
            }
            if (type.equals(TIME_MICROS)) {
                return parseLong(valueString) * PICOSECONDS_PER_MICROSECOND;
            }
            if (type.equals(TIMESTAMP_MICROS)) {
                return parseLong(valueString);
            }
            if (type.equals(TIMESTAMP_TZ_MICROS)) {
                return timestampTzFromMicros(parseLong(valueString));
            }
            if (type.equals(TIMESTAMP_NANOS)) {
                return timestampFromNanos(parseLong(valueString));
            }
            if (type.equals(TIMESTAMP_TZ_NANOS)) {
                return timestampTzFromNanos(parseLong(valueString));
            }
            if (type instanceof VarcharType varcharType) {
                Slice value = utf8Slice(valueString);
                if (!varcharType.isUnbounded() && SliceUtf8.countCodePoints(value) > varcharType.getBoundedLength()) {
                    throw new IllegalArgumentException();
                }
                return value;
            }
            if (type.equals(VarbinaryType.VARBINARY)) {
                return Slices.wrappedBuffer(Base64.getDecoder().decode(valueString));
            }
            if (type.equals(UuidType.UUID)) {
                return javaUuidToTrinoUuid(UUID.fromString(valueString));
            }
            if (type instanceof DecimalType decimalType) {
                BigDecimal decimal = new BigDecimal(valueString);
                decimal = decimal.setScale(decimalType.getScale(), UNNECESSARY);
                if (decimal.precision() > decimalType.getPrecision()) {
                    throw new IllegalArgumentException();
                }
                BigInteger unscaledValue = decimal.unscaledValue();
                return decimalType.isShort() ? unscaledValue.longValue() : Int128.valueOf(unscaledValue);
            }
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(ICEBERG_INVALID_PARTITION_VALUE, format(
                    "Invalid partition value '%s' for %s partition key: %s",
                    valueString,
                    type.getDisplayName(),
                    name));
        }
        // Iceberg tables don't partition by non-primitive-type columns.
        throw new TrinoException(GENERIC_INTERNAL_ERROR, "Invalid partition type " + type);
    }

    /**
     * Type of the {@code $partition} column: a row of the partition fields of every spec, typed from the
     * current schema as {@link Partitioning#partitionType} does. Empty when the table has never been partitioned.
     */
    public static Optional<IcebergPartitionColumn> getPartitionColumn(Table table, TypeManager typeManager)
    {
        return getPartitionColumnType(typeManager, getAllPartitionFields(table.schema(), table.specs()), table.schema());
    }

    /**
     * Returns the Trino native value of every partition field of a file, keyed by partition field id. Values may be null.
     */
    public static Map<Integer, Object> getPartitionFieldValues(PartitionSpec spec, StructLike partition)
    {
        return getPartitionFieldValues(spec, partition, _ -> true);
    }

    /**
     * Like {@link #getPartitionFieldValues(PartitionSpec, StructLike)}, but only for the partition fields with the given ids.
     */
    public static Map<Integer, Object> getPartitionFieldValues(PartitionSpec spec, StructLike partition, IntPredicate fieldIds)
    {
        List<PartitionField> fields = spec.fields();
        Map<Integer, Object> values = new HashMap<>(fields.size());
        for (int index = 0; index < fields.size(); index++) {
            int fieldId = fields.get(index).fieldId();
            if (!fieldIds.test(fieldId)) {
                continue;
            }
            org.apache.iceberg.types.Type type = spec.partitionType().fields().get(index).type();
            values.put(fieldId, convertIcebergValueToTrino(type, partition.get(index, type.typeId().javaClass())));
        }
        return values;
    }

    /**
     * Builds the {@code $partition} value of a file from the values returned by {@link #getPartitionFieldValues}.
     * Fields missing from the file's partition spec are null.
     */
    public static SqlRow getPartitionRow(IcebergPartitionColumn partitionColumn, Map<Integer, Object> partitionFieldValues)
    {
        return buildRowValue(partitionColumn.rowType(), fieldBuilders -> writePartitionValues(partitionColumn, partitionFieldValues, fieldBuilders));
    }

    public static void writePartitionValues(IcebergPartitionColumn partitionColumn, Map<Integer, Object> partitionFieldValues, List<BlockBuilder> fieldBuilders)
    {
        List<RowType.Field> fields = partitionColumn.rowType().getFields();
        for (int i = 0; i < fields.size(); i++) {
            writeNativeValue(fields.get(i).getType(), fieldBuilders.get(i), partitionFieldValues.get(partitionColumn.fieldIds().get(i)));
        }
    }

    /**
     * Returns a map from fieldId to serialized partition value containing entries for all identity partitions.
     * {@code null} partition values are represented with {@link Optional#empty}.
     */
    public static Map<Integer, Optional<String>> getPartitionKeys(StructLike partition, PartitionSpec spec)
    {
        ImmutableMap.Builder<Integer, Optional<String>> partitionKeys = ImmutableMap.builder();
        for (int index = 0; index < spec.fields().size(); index++) {
            PartitionField field = spec.fields().get(index);
            if (!field.transform().isIdentity()) {
                continue;
            }
            int id = field.sourceId();
            org.apache.iceberg.types.Type type = spec.schema().findType(id);
            Class<?> javaClass = type.typeId().javaClass();
            Object value = partition.get(index, javaClass);

            if (value == null) {
                partitionKeys.put(id, Optional.empty());
            }
            else {
                String partitionValue;
                if (type.typeId() == FIXED || type.typeId() == BINARY) {
                    // this is safe because Iceberg PartitionData directly wraps the byte array
                    partitionValue = Base64.getEncoder().encodeToString(getWrappedBytes(((ByteBuffer) value)));
                }
                else {
                    partitionValue = value.toString();
                }
                partitionKeys.put(id, Optional.of(partitionValue));
            }
        }

        return partitionKeys.buildOrThrow();
    }

    public static Map<ColumnHandle, NullableValue> getPartitionValues(
            Set<IcebergColumnHandle> identityPartitionColumns,
            Map<Integer, Optional<String>> partitionKeys)
    {
        ImmutableMap.Builder<ColumnHandle, NullableValue> bindings = ImmutableMap.builderWithExpectedSize(identityPartitionColumns.size());
        for (IcebergColumnHandle partitionColumn : identityPartitionColumns) {
            Object partitionValue = deserializePartitionValue(
                    partitionColumn.getType(),
                    partitionKeys.get(partitionColumn.getId()).orElse(null),
                    partitionColumn.getName());
            NullableValue bindingValue = new NullableValue(partitionColumn.getType(), partitionValue);
            bindings.put(partitionColumn, bindingValue);
        }
        return bindings.buildOrThrow();
    }

    public static LocationProvider getLocationProvider(SchemaTableName schemaTableName, String tableLocation, Map<String, String> storageProperties)
    {
        if (storageProperties.containsKey(WRITE_LOCATION_PROVIDER_IMPL)) {
            throw new TrinoException(NOT_SUPPORTED, "Table " + schemaTableName + " specifies " + storageProperties.get(WRITE_LOCATION_PROVIDER_IMPL) +
                    " as a location provider. Writing to Iceberg tables with custom location provider is not supported.");
        }

        if (propertyAsBoolean(storageProperties, OBJECT_STORE_ENABLED, OBJECT_STORE_ENABLED_DEFAULT)) {
            return new ObjectStoreLocationProvider(tableLocation, storageProperties);
        }

        return new DefaultLocationProvider(tableLocation, storageProperties);
    }

    public static Schema schemaFromMetadata(List<ColumnMetadata> columns)
    {
        List<NestedField> icebergColumns = new ArrayList<>();
        int visibleColumnCount = (int) columns.stream().filter(column -> !column.isHidden()).count();
        AtomicInteger nextFieldId = new AtomicInteger(visibleColumnCount + 1);
        for (ColumnMetadata column : columns) {
            if (!column.isHidden()) {
                int index = icebergColumns.size() + 1;
                org.apache.iceberg.types.Type type = toIcebergTypeForNewColumn(column.getType(), nextFieldId);
                NestedField.Builder fieldBuilder = NestedField.builder()
                        .withId(index)
                        .isOptional(column.isNullable())
                        .withName(column.getName())
                        .ofType(type)
                        .withDoc(column.getComment().orElse(null));

                // Set initial-default and write-default if present
                // Note: DEFAULT NULL results in icebergDefault=null, which we skip since null is already the implicit default
                column.getDefaultValue().ifPresent(defaultValue -> {
                    Object icebergDefault = parseDefaultValue(defaultValue, column.getType());
                    if (icebergDefault != null) {
                        fieldBuilder.withInitialDefault(lit(icebergDefault));
                        fieldBuilder.withWriteDefault(lit(icebergDefault));
                    }
                });

                icebergColumns.add(fieldBuilder.build());
            }
        }
        org.apache.iceberg.types.Type icebergSchema = StructType.of(icebergColumns);
        return new Schema(icebergSchema.asStructType().fields());
    }

    public static Schema schemaFromViewColumns(TypeManager typeManager, List<ViewColumn> columns)
    {
        List<NestedField> icebergColumns = new ArrayList<>();
        AtomicInteger nextFieldId = new AtomicInteger(1);
        for (ViewColumn column : columns) {
            Type trinoType = typeManager.fromPersistedSqlType(column.getType().getId());
            org.apache.iceberg.types.Type type = toIcebergTypeForNewColumn(trinoType, nextFieldId);
            NestedField field = NestedField.required(nextFieldId.getAndIncrement(), column.getName(), type, column.getComment().orElse(null));
            icebergColumns.add(field);
        }
        org.apache.iceberg.types.Type icebergSchema = StructType.of(icebergColumns);
        return new Schema(icebergSchema.asStructType().fields());
    }

    public static List<ViewColumn> viewColumnsFromSchema(TypeManager typeManager, Schema schema)
    {
        return IcebergUtil.getTopLevelColumns(schema, typeManager).stream()
                .map(column -> ViewColumn.fromType(column.getName(), column.getType(), column.getComment()))
                .toList();
    }

    public static Transaction newCreateTableTransaction(
            TrinoCatalog catalog,
            ConnectorTableMetadata tableMetadata,
            ConnectorSession session,
            boolean replace,
            String tableLocation,
            Predicate<String> allowedExtraProperties,
            List<PartitionField> existingPartitionFields)
    {
        SchemaTableName schemaTableName = tableMetadata.getTable();
        Schema schema = schemaFromMetadata(tableMetadata.getColumns());
        PartitionSpec partitionSpec = parsePartitionFields(schema, getPartitioning(tableMetadata.getProperties()), existingPartitionFields);
        SortOrder sortOrder = parseSortFields(schema, getSortOrder(tableMetadata.getProperties()));

        Transaction transaction;

        if (replace) {
            transaction = catalog.newCreateOrReplaceTableTransaction(session, schemaTableName, schema, partitionSpec, sortOrder, tableLocation, createTableProperties(tableMetadata, allowedExtraProperties));
        }
        else {
            try {
                transaction = catalog.newCreateTableTransaction(session, schemaTableName, schema, partitionSpec, sortOrder, Optional.ofNullable(tableLocation), createTableProperties(tableMetadata, allowedExtraProperties));
            }
            catch (AlreadyExistsException e) {
                throw new TrinoException(TABLE_ALREADY_EXISTS, "Table %s already exists".formatted(schemaTableName), e);
            }
        }

        // If user doesn't set compression-codec for parquet, we need to remove write.parquet.compression-codec property,
        // Otherwise Iceberg will set write.parquet.compression-codec to zstd by default.
        String parquetCompressionValue = transaction.table().properties().get(PARQUET_COMPRESSION);
        if (parquetCompressionValue != null && parquetCompressionValue.isEmpty()) {
            transaction.updateProperties()
                    .remove(PARQUET_COMPRESSION)
                    .commit();
        }

        return transaction;
    }

    public static Map<String, String> createTableProperties(ConnectorTableMetadata tableMetadata, Predicate<String> allowedExtraProperties)
    {
        ImmutableMap.Builder<String, String> propertiesBuilder = ImmutableMap.builder();
        IcebergFileFormat fileFormat = IcebergTableProperties.getFileFormat(tableMetadata.getProperties());
        propertiesBuilder.put(DEFAULT_FILE_FORMAT, fileFormat.toIceberg().toString());
        propertiesBuilder.put(FORMAT_VERSION, Integer.toString(IcebergTableProperties.getFormatVersion(tableMetadata.getProperties())));
        IcebergTableProperties.getMaxCommitRetry(tableMetadata.getProperties())
                .ifPresent(value -> propertiesBuilder.put(COMMIT_NUM_RETRIES, Integer.toString(value)));
        isDeleteAfterCommitEnabled(tableMetadata.getProperties())
                .ifPresent(value -> propertiesBuilder.put(METADATA_DELETE_AFTER_COMMIT_ENABLED, Boolean.toString(value)));
        getGcEnabled(tableMetadata.getProperties())
                .ifPresent(value -> propertiesBuilder.put(GC_ENABLED, Boolean.toString(value)));
        getMaxPreviousVersions(tableMetadata.getProperties())
                .ifPresent(value -> propertiesBuilder.put(METADATA_PREVIOUS_VERSIONS_MAX, Integer.toString(value)));
        getMaxInferredMetricsColumnDefaults(tableMetadata.getProperties())
                .ifPresent(value -> propertiesBuilder.put(METRICS_MAX_INFERRED_COLUMN_DEFAULTS, Integer.toString(value)));

        Optional<HiveCompressionCodec> compressionCodec = IcebergTableProperties.getCompressionCodec(tableMetadata.getProperties());

        validateCompression(fileFormat, compressionCodec);

        Map<String, String> tableCompressionProperties = calculateTableCompressionProperties(fileFormat, fileFormat, ImmutableMap.of(), tableMetadata.getProperties());

        tableCompressionProperties.forEach(propertiesBuilder::put);

        // Iceberg will set write.parquet.compression-codec to zstd by default if this property is not set: https://github.com/trinodb/trino/issues/20401,
        // but we don't want to set this property if this is not explicitly set by customer via set table properties.
        if (!(fileFormat == PARQUET && compressionCodec.isPresent())) {
            propertiesBuilder.put(PARQUET_COMPRESSION, "");
        }

        boolean objectStoreLayoutEnabled = IcebergTableProperties.getObjectStoreLayoutEnabled(tableMetadata.getProperties());
        if (objectStoreLayoutEnabled) {
            propertiesBuilder.put(OBJECT_STORE_ENABLED, "true");
        }
        Optional<String> dataLocation = IcebergTableProperties.getDataLocation(tableMetadata.getProperties());
        dataLocation.ifPresent(location -> propertiesBuilder.put(WRITE_DATA_LOCATION, location));

        // iceberg ORC format bloom filter properties used by create table
        List<String> orcBloomFilterColumns = IcebergTableProperties.getOrcBloomFilterColumns(tableMetadata.getProperties());
        if (!orcBloomFilterColumns.isEmpty()) {
            checkFormatForProperty(fileFormat.toIceberg(), FileFormat.ORC, ORC_BLOOM_FILTER_COLUMNS_PROPERTY);
            validateOrcBloomFilterColumns(tableMetadata.getColumns(), orcBloomFilterColumns);
            propertiesBuilder.put(ORC_BLOOM_FILTER_COLUMNS, Joiner.on(",").join(orcBloomFilterColumns));
            propertiesBuilder.put(ORC_BLOOM_FILTER_FPP, String.valueOf(IcebergTableProperties.getOrcBloomFilterFpp(tableMetadata.getProperties())));
        }

        // iceberg Parquet format bloom filter properties used by create table
        List<String> parquetBloomFilterColumns = IcebergTableProperties.getParquetBloomFilterColumns(tableMetadata.getProperties());
        if (!parquetBloomFilterColumns.isEmpty()) {
            checkFormatForProperty(fileFormat.toIceberg(), FileFormat.PARQUET, PARQUET_BLOOM_FILTER_COLUMNS_PROPERTY);
            validateParquetBloomFilterColumns(tableMetadata.getColumns(), parquetBloomFilterColumns);
            for (String column : parquetBloomFilterColumns) {
                propertiesBuilder.put(PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX + column, "true");
            }
        }

        IcebergTableProperties.getTargetMaxFileSize(tableMetadata.getProperties())
                .ifPresent(value -> propertiesBuilder.put(WRITE_TARGET_FILE_SIZE_BYTES, Long.toString(value.toBytes())));
        IcebergTableProperties.getParquetWriterRowGroupSize(tableMetadata.getProperties())
                .ifPresent(value -> propertiesBuilder.put(PARQUET_ROW_GROUP_SIZE_BYTES, Long.toString(value.toBytes())));
        IcebergTableProperties.getParquetVariantShreddingMode(tableMetadata.getProperties())
                .ifPresent(mode -> propertiesBuilder.put(PARQUET_SHRED_VARIANTS, Boolean.toString(mode == VariantShreddingMode.AUTO)));

        if (tableMetadata.getComment().isPresent()) {
            propertiesBuilder.put(TABLE_COMMENT, tableMetadata.getComment().get());
        }

        Map<String, String> baseProperties = propertiesBuilder.buildOrThrow();
        Map<String, String> extraProperties = IcebergTableProperties.getExtraProperties(tableMetadata.getProperties()).orElseGet(ImmutableMap::of);

        verifyExtraProperties(baseProperties.keySet(), extraProperties, allowedExtraProperties);

        return ImmutableMap.<String, String>builder()
                .putAll(baseProperties)
                .putAll(extraProperties)
                .buildOrThrow();
    }

    public static void verifyExtraProperties(Set<String> basePropertyKeys, Map<String, String> extraProperties, Predicate<String> allowedExtraProperties)
    {
        Set<String> illegalExtraProperties = ImmutableSet.<String>builder()
                .addAll(Sets.intersection(
                        ImmutableSet.<String>builder()
                                .add(TABLE_COMMENT)
                                .addAll(basePropertyKeys)
                                .addAll(SUPPORTED_PROPERTIES)
                                .addAll(PROTECTED_ICEBERG_NATIVE_PROPERTIES)
                                .build(),
                        extraProperties.keySet()))
                .addAll(extraProperties.keySet().stream()
                        .filter(name -> !allowedExtraProperties.test(name))
                        .collect(toImmutableSet()))
                .build();

        if (!illegalExtraProperties.isEmpty()) {
            throw new TrinoException(
                    INVALID_TABLE_PROPERTY,
                    format("Illegal keys in extra_properties: %s", illegalExtraProperties));
        }
    }

    public static Optional<HiveCompressionCodec> getHiveCompressionCodec(IcebergFileFormat icebergFileFormat, Map<String, String> storageProperties)
    {
        String compressionProperty = getCompressionPropertyName(icebergFileFormat);
        return Optional.ofNullable(storageProperties.get(compressionProperty))
                .filter(value -> !value.isEmpty())
                .map(value -> {
                    String upperCaseValue = value.toUpperCase(ENGLISH);
                    // https://github.com/trinodb/trino/issues/28293
                    // Not iceberg specification valid,
                    // but Trino made these so we must read for backwards compatibility.
                    try {
                        return HiveCompressionCodec.valueOf(upperCaseValue);
                    }
                    catch (IllegalArgumentException _) {
                        return switch (icebergFileFormat) {
                            // Based on https://iceberg.apache.org/docs/1.10.1/docs/configuration/#write-properties.
                            case PARQUET -> switch (upperCaseValue) {
                                case "UNCOMPRESSED" -> NONE;
                                case "SNAPPY" -> SNAPPY;
                                case "ZSTD" -> ZSTD;
                                case "LZ4" -> LZ4;
                                case "GZIP" -> GZIP;
                                default -> throw new TrinoException(INVALID_TABLE_PROPERTY, format("Unsupported compression codec: %s", upperCaseValue));
                            };
                            case AVRO -> switch (upperCaseValue) {
                                case "UNCOMPRESSED" -> NONE;
                                case "SNAPPY" -> SNAPPY;
                                case "ZSTD" -> ZSTD;
                                case "GZIP" -> GZIP;
                                default -> throw new TrinoException(INVALID_TABLE_PROPERTY, format("Unsupported compression codec: %s", upperCaseValue));
                            };
                            case ORC -> switch (upperCaseValue) {
                                case "ZLIB" -> GZIP;
                                case "ZSTD" -> ZSTD;
                                case "LZ4" -> LZ4;
                                case "SNAPPY" -> SNAPPY;
                                case "NONE" -> NONE;
                                default -> throw new TrinoException(INVALID_TABLE_PROPERTY, format("Unsupported compression codec: %s", upperCaseValue));
                            };
                        };
                    }
                });
    }

    public static String getCompressionPropertyName(IcebergFileFormat fileFormat)
    {
        return switch (fileFormat) {
            case AVRO -> AVRO_COMPRESSION;
            case ORC -> ORC_COMPRESSION;
            case PARQUET -> PARQUET_COMPRESSION;
        };
    }

    /**
     * Find the first snapshot in the table. First snapshot is the last snapshot
     * in snapshot parents chain starting at {@link Table#currentSnapshot()}.
     *
     * @return First (oldest) Snapshot reachable from {@link Table#currentSnapshot()} or empty if table history
     *         expiration makes it impossible to find the snapshot.
     * @throws IllegalArgumentException when table has no snapshot.
     */
    public static Optional<Snapshot> firstSnapshot(Table table)
    {
        Snapshot current = table.currentSnapshot();
        checkArgument(current != null, "No current snapshot in %s when looking for the first snapshot", table);

        while (true) {
            if (current.parentId() == null) {
                return Optional.of(current);
            }
            current = table.snapshot(current.parentId());
            if (current == null) {
                // History expired
                return Optional.empty();
            }
        }
    }

    /**
     * @return First (oldest) snapshot that is reachable from {@link Table#currentSnapshot()} but is not
     *         reachable from snapshot with id {@code baseSnapshotId}. Returns empty if table history
     *         expiration makes it impossible to find the snapshot.
     * @throws IllegalArgumentException when table has no snapshot,
     *         {@code baseSnapshotId} is not a valid snapshot in the table or
     *         the {@code baseSnapshotId} is the current snapshot.
     */
    public static Optional<Snapshot> firstSnapshotAfter(Table table, long baseSnapshotId)
    {
        Snapshot current = table.currentSnapshot();
        checkArgument(current != null, "No current snapshot in %s when looking for the first snapshot after %s", table, baseSnapshotId);
        checkArgument(current.snapshotId() != baseSnapshotId, "No snapshot after %s in %s, current snapshot is %s", baseSnapshotId, table, current);

        while (true) {
            if (current.parentId() == null) {
                // Current is the first snapshot in the table, which means we reached end of table history not finding baseSnapshotId. This is possible
                // when table was rolled back and baseSnapshotId is no longer referenced.
                return Optional.empty();
            }
            if (current.parentId() == baseSnapshotId) {
                return Optional.of(current);
            }
            current = table.snapshot(current.parentId());
            if (current == null) {
                // History expired
                return Optional.empty();
            }
        }
    }

    public static long getSnapshotIdAsOfTime(Table table, long epochMillis)
    {
        // The order of table.history() elements is not guaranteed, refer: https://github.com/apache/iceberg/issues/3891#issuecomment-1012303069
        return table.history().stream()
                .filter(logEntry -> logEntry.timestampMillis() <= epochMillis)
                .max(comparing(HistoryEntry::timestampMillis))
                .orElseThrow(() -> new TrinoException(INVALID_ARGUMENTS, format("No version history table %s at or before %s", table.name(), Instant.ofEpochMilli(epochMillis))))
                .snapshotId();
    }

    public static void checkColumnNameNotReserved(int formatVersion, String columnName)
    {
        checkColumnNameNotReserved(formatVersion, columnName, RESERVED_ROW_LINEAGE_COLUMN_NAMES);
    }

    // A materialized view may carry its source's row lineage in the hidden column names, which shadow the storage table's own lineage columns
    public static void checkMaterializedViewColumnNameNotReserved(int formatVersion, String columnName)
    {
        checkColumnNameNotReserved(formatVersion, columnName, ROW_LINEAGE_FIELD_NAMES);
    }

    private static void checkColumnNameNotReserved(int formatVersion, String columnName, Set<String> reservedColumnNames)
    {
        // Row lineage exists only from format version 3
        if (formatVersion >= 3 && reservedColumnNames.contains(columnName.toLowerCase(ENGLISH))) {
            throw new TrinoException(NOT_SUPPORTED, "Column name %s is reserved for Iceberg row lineage in format version 3".formatted(columnName));
        }
    }

    public static void checkFormatForProperty(FileFormat actualStorageFormat, FileFormat expectedStorageFormat, String propertyName)
    {
        if (actualStorageFormat != expectedStorageFormat) {
            throw new TrinoException(INVALID_TABLE_PROPERTY, format("Cannot specify %s table property for storage format: %s", propertyName, actualStorageFormat));
        }
    }

    public static void validateOrcBloomFilterColumns(List<ColumnMetadata> columns, List<String> orcBloomFilterColumns)
    {
        Set<String> allColumns = columns.stream()
                .map(ColumnMetadata::getName)
                .collect(toImmutableSet());
        if (!allColumns.containsAll(orcBloomFilterColumns)) {
            throw new TrinoException(INVALID_TABLE_PROPERTY, format("Orc bloom filter columns %s not present in schema", Sets.difference(ImmutableSet.copyOf(orcBloomFilterColumns), allColumns)));
        }
    }

    public static void validateParquetBloomFilterColumns(List<ColumnMetadata> columns, List<String> parquetBloomFilterColumns)
    {
        Map<String, Type> columnTypes = columns.stream()
                .collect(toImmutableMap(ColumnMetadata::getName, ColumnMetadata::getType));
        for (String column : parquetBloomFilterColumns) {
            Type type = columnTypes.get(column);
            if (type == null) {
                throw new TrinoException(INVALID_TABLE_PROPERTY, format("Parquet Bloom filter column %s not present in schema", column));
            }
            if (!SUPPORTED_BLOOM_FILTER_TYPES.contains(type)) {
                throw new TrinoException(INVALID_TABLE_PROPERTY, format("Parquet Bloom filter column %s has unsupported type %s", column, type.getDisplayName()));
            }
        }
    }

    public static int parseVersion(String metadataFileName)
            throws TrinoException
    {
        checkArgument(!metadataFileName.contains("/"), "Not a file name: %s", metadataFileName);
        Matcher matcher = METADATA_FILE_NAME_PATTERN.matcher(metadataFileName);
        if (matcher.matches()) {
            return parseInt(matcher.group("version"));
        }
        matcher = HADOOP_GENERATED_METADATA_FILE_NAME_PATTERN.matcher(metadataFileName);
        if (matcher.matches()) {
            return parseInt(matcher.group("version"));
        }
        throw new TrinoException(ICEBERG_INVALID_METADATA, "Invalid metadata file name: " + metadataFileName);
    }

    public static String fixBrokenMetadataLocation(String location)
    {
        // Version 393-394 stored metadata location with double slash https://github.com/trinodb/trino/commit/e95fdcc7d1ec110b10977d17458e06fc4e6f217d#diff-9bbb7c0b6168f0e6b4732136f9a97f820aa082b04efb5609b6138afc118831d7R46
        // e.g. s3://bucket/db/table//metadata/00001.metadata.json
        // It caused failure when accessing S3 objects https://github.com/trinodb/trino/issues/14299
        // Version 395 fixed the above issue by removing trailing slash https://github.com/trinodb/trino/pull/13984,
        // but the change was insufficient for existing table cases created by 393 and 394. This method covers existing table cases.
        String fileName = fileName(location);
        String correctSuffix = "/metadata/" + fileName;
        String brokenSuffix = "//metadata/" + fileName;
        if (!location.endsWith(brokenSuffix)) {
            return location;
        }
        return location.replaceFirst(Pattern.quote(brokenSuffix) + "$", Matcher.quoteReplacement(correctSuffix));
    }

    public static String fileName(String path)
    {
        return path.substring(path.lastIndexOf('/') + 1);
    }

    public static void commit(SnapshotUpdate<?> update, ConnectorSession session)
    {
        update.set(TRINO_QUERY_ID_NAME, session.getQueryId());
        update.set(TRINO_USER_NAME, session.getUser());
        update.commit();
    }

    public static String getLatestMetadataLocation(TrinoFileSystem fileSystem, String metadataDirectoryLocation)
    {
        List<Location> latestMetadataLocations = new ArrayList<>();
        try {
            int latestMetadataVersion = -1;
            FileIterator fileIterator = fileSystem.listFiles(Location.of(metadataDirectoryLocation));
            while (fileIterator.hasNext()) {
                FileEntry fileEntry = fileIterator.next();
                Location fileLocation = fileEntry.location();
                String fileName = fileLocation.fileName();
                if (fileName.endsWith(METADATA_FILE_EXTENSION) || fileName.endsWith(METADATA_FILE_EXTENSION + ".gz")) {
                    int versionNumber = parseVersion(fileName);
                    if (versionNumber > latestMetadataVersion) {
                        latestMetadataVersion = versionNumber;
                        latestMetadataLocations.clear();
                        latestMetadataLocations.add(fileLocation);
                    }
                    else if (versionNumber == latestMetadataVersion) {
                        latestMetadataLocations.add(fileLocation);
                    }
                }
            }
            if (latestMetadataLocations.isEmpty()) {
                throw new TrinoException(ICEBERG_INVALID_METADATA, "No versioned metadata file exists at location: " + metadataDirectoryLocation);
            }
            if (latestMetadataLocations.size() > 1) {
                throw new TrinoException(ICEBERG_INVALID_METADATA, format(
                        "More than one latest metadata file found at location: %s, latest metadata files are %s",
                        metadataDirectoryLocation,
                        latestMetadataLocations));
            }
        }
        catch (IOException | UncheckedIOException e) {
            throw new TrinoException(ICEBERG_FILESYSTEM_ERROR, "Failed checking metadata location: " + metadataDirectoryLocation, e);
        }
        return getOnlyElement(latestMetadataLocations).toString();
    }

    public static Domain getPathDomain(TupleDomain<IcebergColumnHandle> effectivePredicate)
    {
        IcebergColumnHandle pathColumn = pathColumnHandle();
        Domain domain = effectivePredicate.getDomains().orElseThrow(() -> new IllegalArgumentException("Unexpected NONE tuple domain"))
                .get(pathColumn);
        if (domain == null) {
            return Domain.all(pathColumn.getType());
        }
        return domain;
    }

    public static Domain getFileModifiedTimeDomain(TupleDomain<IcebergColumnHandle> effectivePredicate)
    {
        IcebergColumnHandle fileModifiedTimeColumn = fileModifiedTimeColumnHandle();
        Domain domain = effectivePredicate.getDomains().orElseThrow(() -> new IllegalArgumentException("Unexpected NONE tuple domain"))
                .get(fileModifiedTimeColumn);
        if (domain == null) {
            return Domain.all(fileModifiedTimeColumn.getType());
        }
        return domain;
    }

    public static long getModificationTime(String path, TrinoFileSystem fileSystem)
    {
        try {
            TrinoInputFile inputFile = fileSystem.newInputFile(Location.of(path));
            return inputFile.lastModified().toEpochMilli();
        }
        catch (IOException | UncheckedIOException e) {
            throw new TrinoException(ICEBERG_FILESYSTEM_ERROR, "Failed to get file modification time: " + path, e);
        }
    }

    public static ManifestReader<? extends ContentFile<?>> readerForManifest(ManifestFile manifest, Table table)
    {
        return readerForManifest(manifest, table.io(), table.specs());
    }

    public static PartitionSpec getFileScanPartitionSpec(FileScanTask fileScanTask, Map<Integer, PartitionSpec> specs)
    {
        int specId = fileScanTask.file().specId();
        PartitionSpec spec = specs.get(specId);
        return requireNonNull(spec, "Table specs doesn't contain specId: " + specId);
    }

    public static ManifestReader<? extends ContentFile<?>> readerForManifest(ManifestFile manifest, FileIO fileIO, Map<Integer, PartitionSpec> specsById)
    {
        return switch (manifest.content()) {
            case DATA -> ManifestFiles.read(manifest, fileIO, specsById);
            case DELETES -> ManifestFiles.readDeleteManifest(manifest, fileIO, specsById);
        };
    }

    /**
     * Caches the manifests on {@code snapshot}, so use {@link #loadAllManifestsFromManifestList} instead when
     * iterating over many snapshots
     */
    public static List<ManifestFile> loadAllManifestsFromSnapshot(Table icebergTable, @Nullable Snapshot snapshot)
    {
        if (snapshot == null) {
            return ImmutableList.of();
        }
        try {
            return snapshot.allManifests(icebergTable.io());
        }
        catch (NotFoundException | UncheckedIOException e) {
            throw new TrinoException(ICEBERG_INVALID_METADATA, "Error accessing manifest file for table %s".formatted(icebergTable.name()), e);
        }
    }

    public static List<ManifestFile> loadDataManifestsFromSnapshot(Table icebergTable, @Nullable Snapshot snapshot)
    {
        if (snapshot == null) {
            return ImmutableList.of();
        }
        try {
            return loadDataManifests(snapshot, icebergTable.io());
        }
        catch (NotFoundException | UncheckedIOException e) {
            throw new TrinoException(ICEBERG_INVALID_METADATA, "Error accessing manifest file for table %s".formatted(icebergTable.name()), e);
        }
    }

    /**
     * Snapshots cache their manifest lists in fields written without synchronization, and a snapshot is
     * shared by every table loaded from the same cached metadata, so concurrent readers must load the
     * manifest list under the snapshot's lock.
     */
    public static List<ManifestFile> loadDataManifests(Snapshot snapshot, FileIO fileIo)
    {
        synchronized (snapshot) {
            return snapshot.dataManifests(fileIo);
        }
    }

    /**
     * Loads the data and delete manifests of the snapshot under its lock, as {@link #loadDataManifests} does.
     */
    public static SnapshotManifests loadManifests(Snapshot snapshot, FileIO fileIo)
    {
        synchronized (snapshot) {
            return new SnapshotManifests(snapshot.dataManifests(fileIo), snapshot.deleteManifests(fileIo));
        }
    }

    /**
     * Returns the executor to plan a scan of the snapshot with. Iceberg plans a snapshot with more than one data or
     * delete manifest through a {@code ParallelIterable}, which sleeps 10 ms whenever its queue is empty while
     * manifests are still being read, so a scan of a few manifests mostly waits. Such a snapshot is planned on the
     * calling thread instead, reading its manifests one after another, unless they list so many files that reading them
     * in parallel is faster. Even on the calling thread, the iterable sleeps once when no file matches the scan, because
     * its first check counts tasks that are already done as running.
     */
    public static ExecutorService scanPlanningExecutor(@Nullable Snapshot snapshot, FileIO fileIo, ExecutorService planningExecutor)
    {
        if (hasFewManifests(snapshot, fileIo)) {
            return newDirectExecutorService();
        }
        return planningExecutor;
    }

    /**
     * Whether a scan of the snapshot should be planned on the calling thread, as described in {@link #scanPlanningExecutor}.
     */
    public static boolean hasFewManifests(@Nullable Snapshot snapshot, FileIO fileIo)
    {
        if (snapshot == null) {
            return false;
        }
        return hasFewManifests(loadManifests(snapshot, fileIo));
    }

    @VisibleForTesting
    static boolean hasFewManifests(SnapshotManifests manifests)
    {
        if (manifests.dataManifests().size() >= INLINE_MANIFEST_DECODE_THRESHOLD || manifests.deleteManifests().size() >= INLINE_MANIFEST_DECODE_THRESHOLD) {
            return false;
        }
        long files = 0;
        for (ManifestFile manifest : concat(manifests.dataManifests(), manifests.deleteManifests())) {
            Integer addedFiles = manifest.addedFilesCount();
            Integer existingFiles = manifest.existingFilesCount();
            // Reading a manifest decodes its deleted entries too
            Integer deletedFiles = manifest.deletedFilesCount();
            if (addedFiles == null || existingFiles == null || deletedFiles == null) {
                return false;
            }
            files += (long) addedFiles + existingFiles + deletedFiles;
        }
        return files < INLINE_SCAN_PLANNING_MAX_FILES;
    }

    public record SnapshotManifests(List<ManifestFile> dataManifests, List<ManifestFile> deleteManifests)
    {
        public SnapshotManifests
        {
            dataManifests = ImmutableList.copyOf(requireNonNull(dataManifests, "dataManifests is null"));
            deleteManifests = ImmutableList.copyOf(requireNonNull(deleteManifests, "deleteManifests is null"));
        }
    }

    /**
     * Use instead of loadAllManifestsFromSnapshot when loading manifests from multiple distinct snapshots
     * Each BaseSnapshot object caches manifest files separately, so loading manifests from multiple distinct snapshots
     * results in O(num_snapshots^2) copies of the same manifest file metadata in memory
     */
    public static List<ManifestFile> loadAllManifestsFromManifestList(Table icebergTable, Snapshot snapshot)
    {
        if (snapshot.manifestListLocation() == null) {
            // This is to maintain support for V1 tables which have embedded manifest lists
            return loadAllManifestsFromSnapshot(icebergTable, snapshot);
        }
        try {
            return IcebergManifestUtils.read(icebergTable.io(), snapshot);
        }
        catch (NotFoundException | UncheckedIOException | IllegalArgumentException | IllegalStateException e) {
            throw new TrinoException(ICEBERG_INVALID_METADATA, "Error accessing manifest file for table %s".formatted(icebergTable.name()), e);
        }
    }

    /**
     * Create a new NameMapping with the same names but converted to lowercase.
     *
     * @param nameMapping The original NameMapping, potentially containing non-lowercase characters
     */
    public static NameMapping convertToLowercase(NameMapping nameMapping)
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
}
