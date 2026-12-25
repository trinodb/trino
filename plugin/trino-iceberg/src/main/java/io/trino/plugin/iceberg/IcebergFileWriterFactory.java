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

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Inject;
import io.airlift.units.DataSize;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.orc.OrcDataSink;
import io.trino.orc.OrcDataSource;
import io.trino.orc.OrcReaderOptions;
import io.trino.orc.OrcWriterOptions;
import io.trino.orc.OrcWriterStats;
import io.trino.orc.OutputStreamOrcDataSink;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.parquet.writer.VariantShreddingMode;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.hive.HiveCompressionCodec;
import io.trino.plugin.hive.HiveCompressionOption;
import io.trino.plugin.hive.RollbackAction;
import io.trino.plugin.hive.orc.OrcReaderConfig;
import io.trino.plugin.hive.orc.OrcWriterConfig;
import io.trino.plugin.hive.parquet.ParquetWriterConfig;
import io.trino.plugin.iceberg.fileio.ForwardingOutputFile;
import io.trino.spi.NodeVersion;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VarbinaryType;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Type.TypeID;
import org.apache.iceberg.types.Types;
import org.apache.parquet.schema.MessageType;
import org.weakref.jmx.Managed;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static io.trino.plugin.hive.HiveCompressionCodecs.toCompressionCodec;
import static io.trino.plugin.hive.HiveMetadata.TRINO_QUERY_ID_NAME;
import static io.trino.plugin.hive.HiveMetadata.TRINO_VERSION_NAME;
import static io.trino.plugin.iceberg.GeoSpatialUtils.isGeospatialType;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_INVALID_METADATA;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_WRITER_OPEN_ERROR;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_WRITE_VALIDATION_FAILED;
import static io.trino.plugin.iceberg.IcebergFileFormat.AVRO;
import static io.trino.plugin.iceberg.IcebergFileFormat.ORC;
import static io.trino.plugin.iceberg.IcebergFileFormat.PARQUET;
import static io.trino.plugin.iceberg.IcebergPageSourceProvider.withSessionOrcReaderOptions;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getOrcStringStatisticsLimit;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getOrcWriterMaxDictionaryMemory;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getOrcWriterMaxRowGroupRows;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getOrcWriterMaxStripeRows;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getOrcWriterMaxStripeSize;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getOrcWriterMinStripeSize;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getOrcWriterValidateMode;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getParquetWriterBatchSize;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getParquetWriterDeltaLengthByteArrayEncodingEnabled;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getParquetWriterDictionaryPageSize;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getParquetWriterPageSize;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getParquetWriterPageValueCount;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getParquetWriterRowGroupMaxRowCount;
import static io.trino.plugin.iceberg.IcebergSessionProperties.isOrcWriterValidate;
import static io.trino.plugin.iceberg.IcebergSessionProperties.isParquetWriterPageIndexEnabled;
import static io.trino.plugin.iceberg.IcebergTableProperties.ORC_BLOOM_FILTER_FPP_PROPERTY;
import static io.trino.plugin.iceberg.IcebergUtil.getHiveCompressionCodec;
import static io.trino.plugin.iceberg.IcebergUtil.getOrcBloomFilterColumns;
import static io.trino.plugin.iceberg.IcebergUtil.getOrcBloomFilterFpp;
import static io.trino.plugin.iceberg.IcebergUtil.getParquetBloomFilterColumns;
import static io.trino.plugin.iceberg.IcebergUtil.getParquetDictionaryDisabledColumnNames;
import static io.trino.plugin.iceberg.IcebergUtil.resolveParquetDictionaryDisabledColumns;
import static io.trino.plugin.iceberg.TypeConverter.toTrinoType;
import static io.trino.plugin.iceberg.util.IcebergParquetSchemaConverter.convert;
import static io.trino.plugin.iceberg.util.OrcTypeConverter.toOrcType;
import static io.trino.plugin.iceberg.util.PrimitiveTypeMapBuilder.makeTypeMap;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static org.apache.iceberg.TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES;
import static org.apache.iceberg.io.DeleteSchemaUtil.pathPosSchema;

public class IcebergFileWriterFactory
{
    private static final Schema POSITION_DELETE_SCHEMA = pathPosSchema();
    private static final Splitter COLUMN_NAMES_SPLITTER = Splitter.on(',').trimResults().omitEmptyStrings();

    private final TypeManager typeManager;
    private final NodeVersion nodeVersion;
    private final FileFormatDataSourceStats readStats;
    private final OrcWriterStats orcWriterStats = new OrcWriterStats();
    private final HiveCompressionOption hiveCompressionOption;
    private final OrcReaderOptions orcReaderOptions;
    private final OrcWriterOptions orcWriterOptions;
    private final DataSize parquetRowGroupSize;
    private final VariantShreddingMode parquetVariantShreddingMode;

    @Inject
    public IcebergFileWriterFactory(
            TypeManager typeManager,
            NodeVersion nodeVersion,
            FileFormatDataSourceStats readStats,
            IcebergConfig icebergConfig,
            OrcReaderConfig orcReaderConfig,
            OrcWriterConfig orcWriterConfig,
            ParquetWriterConfig parquetWriterConfig)
    {
        checkArgument(!orcWriterConfig.isUseLegacyVersion(), "the ORC writer shouldn't be configured to use a legacy version");
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.nodeVersion = requireNonNull(nodeVersion, "nodeVersion is null");
        this.readStats = requireNonNull(readStats, "readStats is null");
        this.hiveCompressionOption = icebergConfig.getCompressionCodec();
        this.orcReaderOptions = orcReaderConfig.toOrcReaderOptions();
        this.orcWriterOptions = orcWriterConfig.toOrcWriterOptions();
        this.parquetRowGroupSize = parquetWriterConfig.getRowGroupSize();
        this.parquetVariantShreddingMode = icebergConfig.getParquetVariantShreddingMode();
    }

    @Managed
    public OrcWriterStats getOrcWriterStats()
    {
        return orcWriterStats;
    }

    /// Returns the mode of the session, or else of the table, or else of the catalog.
    public VariantShreddingMode getParquetVariantShreddingMode(ConnectorSession session, Map<String, String> storageProperties)
    {
        return IcebergSessionProperties.getParquetVariantShreddingMode(session)
                .or(() -> IcebergUtil.getParquetVariantShreddingMode(storageProperties))
                .orElse(parquetVariantShreddingMode);
    }

    public IcebergFileWriter createDataFileWriter(
            TrinoFileSystem fileSystem,
            Location outputPath,
            Schema icebergSchema,
            ConnectorSession session,
            IcebergFileFormat fileFormat,
            MetricsConfig metricsConfig,
            Map<String, String> storageProperties)
    {
        return switch (fileFormat) {
            // TODO use metricsConfig https://github.com/trinodb/trino/issues/9791
            case PARQUET -> createParquetWriter(MetricsConfig.getDefault(), fileSystem, outputPath, icebergSchema, session, storageProperties, getParquetDictionaryDisabledColumnNames(storageProperties));
            case ORC -> createOrcWriter(metricsConfig, fileSystem, outputPath, icebergSchema, session, storageProperties, getOrcStringStatisticsLimit(session));
            case AVRO -> createAvroWriter(fileSystem, outputPath, icebergSchema, storageProperties);
        };
    }

    public IcebergFileWriter createPositionDeleteWriter(
            TrinoFileSystem fileSystem,
            Location outputPath,
            ConnectorSession session,
            IcebergFileFormat fileFormat,
            Map<String, String> storageProperties)
    {
        return switch (fileFormat) {
            // The dictionary setting names table columns, so it does not apply to delete files
            case PARQUET -> createParquetWriter(MetricsConfig.forPositionDelete(), fileSystem, outputPath, POSITION_DELETE_SCHEMA, session, storageProperties, ImmutableSet.of());
            case ORC -> createOrcWriter(MetricsConfig.forPositionDelete(), fileSystem, outputPath, POSITION_DELETE_SCHEMA, session, storageProperties, DataSize.ofBytes(Integer.MAX_VALUE));
            case AVRO -> createAvroWriter(fileSystem, outputPath, POSITION_DELETE_SCHEMA, storageProperties);
        };
    }

    private IcebergFileWriter createParquetWriter(
            MetricsConfig metricsConfig,
            TrinoFileSystem fileSystem,
            Location outputPath,
            Schema icebergSchema,
            ConnectorSession session,
            Map<String, String> storageProperties,
            Set<String> dictionaryDisabledColumnNames)
    {
        List<String> fileColumnNames = icebergSchema.columns().stream()
                .map(Types.NestedField::name)
                .collect(toImmutableList());
        List<Type> fileColumnTypes = icebergSchema.columns().stream()
                .map(column -> toTrinoType(column.type(), typeManager))
                .map(this::toFileTrinoType)
                .collect(toImmutableList());

        try {
            TrinoOutputFile outputFile = fileSystem.newOutputFile(outputPath);

            RollbackAction rollbackAction = () -> fileSystem.deleteFile(outputPath);

            MessageType parquetSchema = convert(icebergSchema, "table");

            ParquetWriterOptions parquetWriterOptions = ParquetWriterOptions.builder()
                    .setPageIndexEnabled(isParquetWriterPageIndexEnabled(session))
                    .setMaxPageSize(getParquetWriterPageSize(session))
                    .setMaxDictionaryPageSize(getParquetWriterDictionaryPageSize(session))
                    .setMaxPageValueCount(getParquetWriterPageValueCount(session))
                    .setMaxBlockSize(getParquetWriterRowGroupSize(storageProperties, parquetRowGroupSize))
                    .setMaxRowGroupRowCount(getParquetWriterRowGroupMaxRowCount(session))
                    .setBatchSize(getParquetWriterBatchSize(session))
                    .setBloomFilterColumns(getParquetBloomFilterColumns(storageProperties))
                    .setDictionaryDisabledColumns(resolveParquetDictionaryDisabledColumns(icebergSchema, parquetSchema, dictionaryDisabledColumnNames))
                    .setUseDeltaLengthByteArrayEncoding(getParquetWriterDeltaLengthByteArrayEncodingEnabled(session))
                    .setVariantShreddingMode(getParquetVariantShreddingMode(session, storageProperties))
                    .build();

            HiveCompressionCodec compressionCodec = getHiveCompressionCodec(PARQUET, storageProperties)
                    .orElse(toCompressionCodec(hiveCompressionOption));

            return new IcebergParquetFileWriter(
                    metricsConfig,
                    outputFile,
                    rollbackAction,
                    fileColumnTypes,
                    fileColumnNames,
                    parquetSchema,
                    makeTypeMap(fileColumnTypes, fileColumnNames),
                    parquetWriterOptions,
                    IntStream.range(0, fileColumnNames.size()).toArray(),
                    compressionCodec.getParquetCompressionCodec()
                            .orElseThrow(() -> new TrinoException(NOT_SUPPORTED, "Compression codec %s not supported for Parquet".formatted(compressionCodec))),
                    nodeVersion.toString());
        }
        catch (IOException | UncheckedIOException e) {
            throw new TrinoException(ICEBERG_WRITER_OPEN_ERROR, "Error creating Parquet file", e);
        }
    }

    private IcebergFileWriter createOrcWriter(
            MetricsConfig metricsConfig,
            TrinoFileSystem fileSystem,
            Location outputPath,
            Schema icebergSchema,
            ConnectorSession session,
            Map<String, String> storageProperties,
            DataSize stringStatisticsLimit)
    {
        RollbackAction rollbackAction = () -> fileSystem.deleteFile(outputPath);

        List<Types.NestedField> columnFields = icebergSchema.columns();
        List<String> fileColumnNames = columnFields.stream()
                .map(Types.NestedField::name)
                .collect(toImmutableList());
        List<Type> fileColumnTypes = columnFields.stream()
                .map(Types.NestedField::type)
                .map(type -> toTrinoType(type, typeManager))
                .map(this::toFileTrinoType)
                .collect(toImmutableList());

        Optional<Supplier<OrcDataSource>> validationInputFactory = Optional.empty();
        if (isOrcWriterValidate(session)) {
            OrcReaderOptions validationReaderOptions = withSessionOrcReaderOptions(orcReaderOptions, session);
            validationInputFactory = Optional.of(() -> {
                try {
                    TrinoInputFile inputFile = fileSystem.newInputFile(outputPath);
                    return new TrinoOrcDataSource(inputFile, validationReaderOptions, readStats);
                }
                catch (IOException | UncheckedIOException e) {
                    throw new TrinoException(ICEBERG_WRITE_VALIDATION_FAILED, e);
                }
            });
        }

        HiveCompressionCodec compressionCodec = getHiveCompressionCodec(ORC, storageProperties)
                .orElse(toCompressionCodec(hiveCompressionOption));

        OrcWriterOptions writerOptions = withBloomFilterOptions(orcWriterOptions, storageProperties)
                .withStripeMinSize(getOrcWriterMinStripeSize(session))
                .withStripeMaxSize(getOrcWriterMaxStripeSize(session))
                .withStripeMaxRowCount(getOrcWriterMaxStripeRows(session))
                .withRowGroupMaxRowCount(getOrcWriterMaxRowGroupRows(session))
                .withDictionaryMaxMemory(getOrcWriterMaxDictionaryMemory(session))
                .withMaxStringStatisticsLimit(stringStatisticsLimit);

        OrcDataSink orcDataSink;
        try {
            orcDataSink = OutputStreamOrcDataSink.create(fileSystem.newOutputFile(outputPath));
        }
        catch (IOException | UncheckedIOException e) {
            throw closeAllSuppress(new TrinoException(ICEBERG_WRITER_OPEN_ERROR, "Error creating ORC file", e), rollbackAction::run);
        }

        try {
            return new IcebergOrcFileWriter(
                    metricsConfig,
                    icebergSchema,
                    orcDataSink,
                    rollbackAction,
                    fileColumnNames,
                    fileColumnTypes,
                    toOrcType(toFileSchema(icebergSchema)),
                    compressionCodec.getOrcCompressionKind(),
                    writerOptions,
                    IntStream.range(0, fileColumnNames.size()).toArray(),
                    ImmutableMap.<String, String>builder()
                            .put(TRINO_VERSION_NAME, nodeVersion.toString())
                            .put(TRINO_QUERY_ID_NAME, session.getQueryId())
                            .buildOrThrow(),
                    validationInputFactory,
                    getOrcWriterValidateMode(session),
                    orcWriterStats);
        }
        catch (RuntimeException e) {
            throw closeAllSuppress(e, orcDataSink::abort, rollbackAction::run);
        }
    }

    public static OrcWriterOptions withBloomFilterOptions(OrcWriterOptions orcWriterOptions, Map<String, String> storageProperties)
    {
        Optional<String> orcBloomFilterColumns = getOrcBloomFilterColumns(storageProperties);
        Optional<String> orcBloomFilterFpp = getOrcBloomFilterFpp(storageProperties);
        if (orcBloomFilterColumns.isPresent()) {
            try {
                double fpp = orcBloomFilterFpp.map(Double::parseDouble).orElseGet(orcWriterOptions::getBloomFilterFpp);
                return OrcWriterOptions.builderFrom(orcWriterOptions)
                        .setBloomFilterColumns(ImmutableSet.copyOf(COLUMN_NAMES_SPLITTER.splitToList(orcBloomFilterColumns.get())))
                        .setBloomFilterFpp(fpp)
                        .build();
            }
            catch (NumberFormatException e) {
                throw new TrinoException(ICEBERG_INVALID_METADATA, format("Invalid value for %s property: %s", ORC_BLOOM_FILTER_FPP_PROPERTY, orcBloomFilterFpp.get()));
            }
        }
        return orcWriterOptions;
    }

    private IcebergFileWriter createAvroWriter(
            TrinoFileSystem fileSystem,
            Location outputPath,
            Schema icebergSchema,
            Map<String, String> storageProperties)
    {
        RollbackAction rollbackAction = () -> fileSystem.deleteFile(outputPath);

        List<Type> columnTypes = icebergSchema.columns().stream()
                .map(column -> toTrinoType(column.type(), typeManager))
                .map(this::toFileTrinoType)
                .collect(toImmutableList());

        HiveCompressionCodec compressionCodec = getHiveCompressionCodec(AVRO, storageProperties)
                .orElse(toCompressionCodec(hiveCompressionOption));

        return new IcebergAvroFileWriter(
                new ForwardingOutputFile(fileSystem, outputPath),
                rollbackAction,
                toFileSchema(icebergSchema),
                columnTypes,
                compressionCodec);
    }

    /**
     * Convert an Iceberg schema for file writing by replacing GEOMETRY/GEOGRAPHY types with BINARY.
     * File formats don't understand these types, but Iceberg table metadata preserves them.
     */
    private static Schema toFileSchema(Schema icebergSchema)
    {
        List<Types.NestedField> columns = icebergSchema.columns().stream()
                .map(IcebergFileWriterFactory::toFileType)
                .collect(toImmutableList());
        return new Schema(columns);
    }

    private static Types.NestedField toFileType(Types.NestedField field)
    {
        org.apache.iceberg.types.Type type = toFileType(field.type());
        if (type == field.type()) {
            return field;
        }
        return Types.NestedField.builder()
                .withId(field.fieldId())
                .isOptional(field.isOptional())
                .withName(field.name())
                .ofType(type)
                .withDoc(field.doc())
                .build();
    }

    private static org.apache.iceberg.types.Type toFileType(org.apache.iceberg.types.Type type)
    {
        if (type.typeId() == TypeID.GEOMETRY || type.typeId() == TypeID.GEOGRAPHY) {
            // Replace geometry/geography with binary for file writing
            return Types.BinaryType.get();
        }
        if (type instanceof Types.StructType structType) {
            return Types.StructType.of(structType.fields().stream()
                    .map(IcebergFileWriterFactory::toFileType)
                    .collect(toImmutableList()));
        }
        if (type instanceof Types.ListType listType) {
            org.apache.iceberg.types.Type elementType = toFileType(listType.elementType());
            if (elementType == listType.elementType()) {
                return type;
            }
            if (listType.isElementOptional()) {
                return Types.ListType.ofOptional(listType.elementId(), elementType);
            }
            return Types.ListType.ofRequired(listType.elementId(), elementType);
        }
        if (type instanceof Types.MapType mapType) {
            org.apache.iceberg.types.Type keyType = toFileType(mapType.keyType());
            org.apache.iceberg.types.Type valueType = toFileType(mapType.valueType());
            if (keyType == mapType.keyType() && valueType == mapType.valueType()) {
                return type;
            }
            if (mapType.isValueOptional()) {
                return Types.MapType.ofOptional(mapType.keyId(), mapType.valueId(), keyType, valueType);
            }
            return Types.MapType.ofRequired(mapType.keyId(), mapType.valueId(), keyType, valueType);
        }
        return type;
    }

    /**
     * Convert Trino type for file writing - geometry/geography become varbinary.
     */
    private Type toFileTrinoType(Type type)
    {
        if (isGeospatialType(type)) {
            return VarbinaryType.VARBINARY;
        }
        if (type instanceof ArrayType arrayType) {
            return new ArrayType(toFileTrinoType(arrayType.getElementType()));
        }
        if (type instanceof MapType mapType) {
            return new MapType(toFileTrinoType(mapType.getKeyType()), toFileTrinoType(mapType.getValueType()), typeManager.getTypeOperators());
        }
        if (type instanceof RowType rowType) {
            return RowType.from(rowType.getFields().stream()
                    .map(field -> new RowType.Field(field.getName(), toFileTrinoType(field.getType())))
                    .collect(toImmutableList()));
        }
        return type;
    }

    static DataSize getParquetWriterRowGroupSize(Map<String, String> storageProperties, DataSize defaultRowGroupSize)
    {
        String tableProperty = storageProperties.get(PARQUET_ROW_GROUP_SIZE_BYTES);
        if (tableProperty == null) {
            return defaultRowGroupSize;
        }
        try {
            return DataSize.ofBytes(Long.parseLong(tableProperty));
        }
        catch (NumberFormatException e) {
            throw new TrinoException(ICEBERG_INVALID_METADATA, format("Invalid value for Iceberg table property %s: %s", PARQUET_ROW_GROUP_SIZE_BYTES, tableProperty), e);
        }
    }
}
