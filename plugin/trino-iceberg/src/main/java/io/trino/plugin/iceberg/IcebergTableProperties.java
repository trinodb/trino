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
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Inject;
import io.airlift.units.DataSize;
import io.trino.parquet.writer.VariantShreddingMode;
import io.trino.plugin.hive.HiveCompressionCodec;
import io.trino.plugin.hive.HiveCompressionCodecs;
import io.trino.plugin.hive.HiveCompressionOption;
import io.trino.plugin.hive.orc.OrcWriterConfig;
import io.trino.spi.TrinoException;
import io.trino.spi.session.PropertyMetadata;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.TypeManager;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.plugin.base.session.PropertyMetadataUtil.dataSizeProperty;
import static io.trino.plugin.hive.parquet.ParquetWriterConfig.PARQUET_WRITER_MAX_ROW_GROUP_SIZE;
import static io.trino.plugin.iceberg.IcebergConfig.FORMAT_VERSION_SUPPORT_MAX;
import static io.trino.plugin.iceberg.IcebergConfig.FORMAT_VERSION_SUPPORT_MIN;
import static io.trino.plugin.iceberg.IcebergFileFormat.AVRO;
import static io.trino.plugin.iceberg.IcebergFileFormat.PARQUET;
import static io.trino.spi.StandardErrorCode.INVALID_TABLE_PROPERTY;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.session.PropertyMetadata.booleanProperty;
import static io.trino.spi.session.PropertyMetadata.doubleProperty;
import static io.trino.spi.session.PropertyMetadata.enumProperty;
import static io.trino.spi.session.PropertyMetadata.integerProperty;
import static io.trino.spi.session.PropertyMetadata.stringProperty;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT;
import static org.apache.iceberg.TableProperties.ENCRYPTION_TABLE_KEY;
import static org.apache.iceberg.TableProperties.FORMAT_VERSION;
import static org.apache.iceberg.TableProperties.GC_ENABLED;
import static org.apache.iceberg.TableProperties.METRICS_MAX_INFERRED_COLUMN_DEFAULTS;
import static org.apache.iceberg.TableProperties.ORC_BLOOM_FILTER_COLUMNS;
import static org.apache.iceberg.TableProperties.ORC_BLOOM_FILTER_FPP;
import static org.apache.iceberg.TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES;
import static org.apache.iceberg.TableProperties.PARQUET_SHRED_VARIANTS;
import static org.apache.iceberg.TableProperties.RESERVED_PROPERTIES;
import static org.apache.iceberg.TableProperties.WRITE_TARGET_FILE_SIZE_BYTES;

public class IcebergTableProperties
{
    public static final String FILE_FORMAT_PROPERTY = "format";
    public static final String PARTITIONING_PROPERTY = "partitioning";
    public static final String SORTED_BY_PROPERTY = "sorted_by";
    public static final String LOCATION_PROPERTY = "location";
    public static final String FORMAT_VERSION_PROPERTY = "format_version";
    public static final String COMPRESSION_CODEC = "compression_codec";
    public static final String MAX_COMMIT_RETRY = "max_commit_retry";
    public static final String DELETE_AFTER_COMMIT_ENABLED = "delete_after_commit_enabled";
    public static final String MAX_PREVIOUS_VERSIONS = "max_previous_versions";
    public static final String MAX_INFERRED_METRICS_COLUMN_DEFAULTS = "max_inferred_metrics_column_defaults";
    public static final String ORC_BLOOM_FILTER_COLUMNS_PROPERTY = "orc_bloom_filter_columns";
    public static final String ORC_BLOOM_FILTER_FPP_PROPERTY = "orc_bloom_filter_fpp";
    public static final String PARQUET_BLOOM_FILTER_COLUMNS_PROPERTY = "parquet_bloom_filter_columns";
    public static final String TARGET_MAX_FILE_SIZE = "target_max_file_size";
    public static final String PARQUET_WRITER_ROW_GROUP_SIZE = "parquet_writer_row_group_size";
    public static final String PARQUET_VARIANT_SHREDDING_MODE = "parquet_variant_shredding_mode";
    public static final String OBJECT_STORE_LAYOUT_ENABLED_PROPERTY = "object_store_layout_enabled";
    public static final String DATA_LOCATION_PROPERTY = "data_location";
    public static final String GC_ENABLED_PROPERTY = "gc_enabled";
    public static final String EXTRA_PROPERTIES_PROPERTY = "extra_properties";

    // The mode is stored in a property of Iceberg, which can only turn shredding on or off
    private static final List<VariantShreddingMode> PARQUET_VARIANT_SHREDDING_MODES = ImmutableList.of(VariantShreddingMode.DISABLED, VariantShreddingMode.AUTO);

    public static final Set<String> SUPPORTED_PROPERTIES = ImmutableSet.<String>builder()
            .add(FILE_FORMAT_PROPERTY)
            .add(COMPRESSION_CODEC)
            .add(PARTITIONING_PROPERTY)
            .add(SORTED_BY_PROPERTY)
            .add(LOCATION_PROPERTY)
            .add(FORMAT_VERSION_PROPERTY)
            .add(MAX_COMMIT_RETRY)
            .add(DELETE_AFTER_COMMIT_ENABLED)
            .add(MAX_PREVIOUS_VERSIONS)
            .add(MAX_INFERRED_METRICS_COLUMN_DEFAULTS)
            .add(ORC_BLOOM_FILTER_COLUMNS_PROPERTY)
            .add(ORC_BLOOM_FILTER_FPP_PROPERTY)
            .add(OBJECT_STORE_LAYOUT_ENABLED_PROPERTY)
            .add(DATA_LOCATION_PROPERTY)
            .add(GC_ENABLED_PROPERTY)
            .add(EXTRA_PROPERTIES_PROPERTY)
            .add(PARQUET_BLOOM_FILTER_COLUMNS_PROPERTY)
            .add(TARGET_MAX_FILE_SIZE)
            .add(PARQUET_WRITER_ROW_GROUP_SIZE)
            .add(PARQUET_VARIANT_SHREDDING_MODE)
            .build();

    // These properties are used by Trino or Iceberg internally and cannot be set directly by users through extra_properties
    public static final Set<String> PROTECTED_ICEBERG_NATIVE_PROPERTIES = ImmutableSet.<String>builder()
            .addAll(RESERVED_PROPERTIES)
            .add(METRICS_MAX_INFERRED_COLUMN_DEFAULTS)
            .add(ORC_BLOOM_FILTER_COLUMNS)
            .add(ORC_BLOOM_FILTER_FPP)
            .add(DEFAULT_FILE_FORMAT)
            .add(FORMAT_VERSION)
            .add(WRITE_TARGET_FILE_SIZE_BYTES)
            .add(PARQUET_ROW_GROUP_SIZE_BYTES)
            .add(PARQUET_SHRED_VARIANTS)
            .add(ENCRYPTION_TABLE_KEY)
            .add(GC_ENABLED)
            .build();

    private final List<PropertyMetadata<?>> tableProperties;

    @Inject
    public IcebergTableProperties(
            IcebergConfig icebergConfig,
            OrcWriterConfig orcWriterConfig,
            TypeManager typeManager)
    {
        tableProperties = ImmutableList.<PropertyMetadata<?>>builder()
                .add(enumProperty(
                        FILE_FORMAT_PROPERTY,
                        "File format for the table",
                        IcebergFileFormat.class,
                        icebergConfig.getFileFormat(),
                        false))
                .add(enumProperty(
                        COMPRESSION_CODEC,
                        "Write compression codec for the table",
                        HiveCompressionOption.class,
                        null,
                        false))
                .add(new PropertyMetadata<>(
                        PARTITIONING_PROPERTY,
                        "Partition transforms",
                        new ArrayType(VARCHAR),
                        List.class,
                        ImmutableList.of(),
                        false,
                        value -> (List<?>) value,
                        value -> value))
                .add(new PropertyMetadata<>(
                        SORTED_BY_PROPERTY,
                        "Sorted columns",
                        new ArrayType(VARCHAR),
                        List.class,
                        ImmutableList.of(),
                        false,
                        value -> (List<?>) value,
                        value -> value))
                .add(stringProperty(
                        LOCATION_PROPERTY,
                        "File system location URI for the table",
                        null,
                        false))
                .add(integerProperty(
                        FORMAT_VERSION_PROPERTY,
                        "Iceberg table format version",
                        icebergConfig.getFormatVersion(),
                        IcebergTableProperties::validateFormatVersion,
                        false))
                .add(integerProperty(
                        MAX_COMMIT_RETRY,
                        "Number of times to retry a commit before failing",
                        icebergConfig.getMaxCommitRetry().orElse(null),
                        value -> {
                            if (value < 0) {
                                throw new TrinoException(INVALID_TABLE_PROPERTY, "max_commit_retry must be greater than or equal to 0");
                            }
                        },
                        false))
                .add(booleanProperty(
                        DELETE_AFTER_COMMIT_ENABLED,
                        "Whether to delete old tracked metadata files after each table commit",
                        icebergConfig.isDeleteAfterCommitEnabled().orElse(null),
                        false))
                .add(booleanProperty(
                        GC_ENABLED_PROPERTY,
                        "Allows garbage collection operations such as expiring snapshots and removing orphan files",
                        null,
                        false))
                .add(integerProperty(
                        MAX_PREVIOUS_VERSIONS,
                        "The number of old metadata files to keep",
                        icebergConfig.getMaxPreviousVersions().orElse(null),
                        value -> {
                            if (value < 1) {
                                throw new TrinoException(INVALID_TABLE_PROPERTY, "%s must be greater than or equal to 1".formatted(MAX_PREVIOUS_VERSIONS));
                            }
                        },
                        false))
                .add(integerProperty(
                        MAX_INFERRED_METRICS_COLUMN_DEFAULTS,
                        "The maximum number of columns for which metrics are collected by default",
                        null,
                        value -> {
                            if (value < 0) {
                                throw new TrinoException(INVALID_TABLE_PROPERTY, "%s must be greater than or equal to 0".formatted(MAX_INFERRED_METRICS_COLUMN_DEFAULTS));
                            }
                        },
                        false))
                .add(new PropertyMetadata<>(
                        ORC_BLOOM_FILTER_COLUMNS_PROPERTY,
                        "ORC Bloom filter index columns",
                        new ArrayType(VARCHAR),
                        List.class,
                        ImmutableList.of(),
                        false,
                        value -> ((List<?>) value).stream()
                                .map(String.class::cast)
                                .map(name -> name.toLowerCase(ENGLISH))
                                .collect(toImmutableList()),
                        value -> value))
                .add(doubleProperty(
                        ORC_BLOOM_FILTER_FPP_PROPERTY,
                        "ORC Bloom filter false positive probability",
                        orcWriterConfig.getDefaultBloomFilterFpp().toDouble(),
                        IcebergTableProperties::validateOrcBloomFilterFpp,
                        false))
                .add(new PropertyMetadata<>(
                        PARQUET_BLOOM_FILTER_COLUMNS_PROPERTY,
                        "Parquet Bloom filter index columns",
                        new ArrayType(VARCHAR),
                        List.class,
                        ImmutableList.of(),
                        false,
                        value -> ((List<?>) value).stream()
                                .map(String.class::cast)
                                .map(name -> name.toLowerCase(ENGLISH))
                                .collect(toImmutableList()),
                        value -> value))
                .add(dataSizeProperty(
                        TARGET_MAX_FILE_SIZE,
                        "Target maximum size of written files; the actual size may be larger",
                        null,
                        value -> validateMaxDataSize(TARGET_MAX_FILE_SIZE, value, DataSize.ofBytes(Long.MAX_VALUE)),
                        false))
                .add(dataSizeProperty(
                        PARQUET_WRITER_ROW_GROUP_SIZE,
                        "Parquet writer row group size",
                        null,
                        value -> validateMaxDataSize(PARQUET_WRITER_ROW_GROUP_SIZE, value, DataSize.valueOf(PARQUET_WRITER_MAX_ROW_GROUP_SIZE)),
                        false))
                .add(new PropertyMetadata<>(
                        PARQUET_VARIANT_SHREDDING_MODE,
                        "Shredding of variant columns when writing Parquet files. Possible values: %s".formatted(PARQUET_VARIANT_SHREDDING_MODES),
                        VARCHAR,
                        VariantShreddingMode.class,
                        null,
                        false,
                        value -> PARQUET_VARIANT_SHREDDING_MODES.stream()
                                .filter(mode -> mode.name().equalsIgnoreCase((String) value))
                                .findFirst()
                                .orElseThrow(() -> new IllegalArgumentException("Invalid value [%s]. Valid values: %s".formatted(value, PARQUET_VARIANT_SHREDDING_MODES))),
                        VariantShreddingMode::name))
                .add(new PropertyMetadata<>(
                        EXTRA_PROPERTIES_PROPERTY,
                        "Extra table properties",
                        new MapType(VARCHAR, VARCHAR, typeManager.getTypeOperators()),
                        Map.class,
                        null,
                        true, // currently not shown in SHOW CREATE TABLE
                        value -> {
                            Map<String, String> extraProperties = (Map<String, String>) value;
                            if (extraProperties.containsValue(null)) {
                                throw new TrinoException(INVALID_TABLE_PROPERTY, format("Extra table property value cannot be null '%s'", extraProperties));
                            }
                            if (extraProperties.containsKey(null)) {
                                throw new TrinoException(INVALID_TABLE_PROPERTY, format("Extra table property key cannot be null '%s'", extraProperties));
                            }

                            return extraProperties.entrySet().stream()
                                    .collect(toImmutableMap(entry -> entry.getKey().toLowerCase(ENGLISH), Map.Entry::getValue));
                        },
                        value -> value))
                .add(booleanProperty(
                        OBJECT_STORE_LAYOUT_ENABLED_PROPERTY,
                        "Set to true to enable Iceberg object store file layout",
                        icebergConfig.isObjectStoreLayoutEnabled(),
                        false))
                .add(stringProperty(
                        DATA_LOCATION_PROPERTY,
                        "File system location URI for the table's data files",
                        null,
                        false))
                .build();

        checkState(SUPPORTED_PROPERTIES.containsAll(tableProperties.stream()
                        .map(PropertyMetadata::getName)
                        .collect(toImmutableList())),
                "%s does not contain all supported properties",
                SUPPORTED_PROPERTIES);
    }

    public List<PropertyMetadata<?>> getTableProperties()
    {
        return tableProperties;
    }

    public static IcebergFileFormat getFileFormat(Map<String, Object> tableProperties)
    {
        return (IcebergFileFormat) tableProperties.get(FILE_FORMAT_PROPERTY);
    }

    public static Optional<HiveCompressionCodec> getCompressionCodec(Map<String, Object> inputProperties)
    {
        return Optional.ofNullable((HiveCompressionOption) inputProperties.get(COMPRESSION_CODEC))
                .map(HiveCompressionCodecs::toCompressionCodec);
    }

    @SuppressWarnings("unchecked")
    public static List<String> getPartitioning(Map<String, Object> tableProperties)
    {
        List<String> partitioning = (List<String>) tableProperties.get(PARTITIONING_PROPERTY);
        return partitioning == null ? ImmutableList.of() : ImmutableList.copyOf(partitioning);
    }

    @SuppressWarnings("unchecked")
    public static List<String> getSortOrder(Map<String, Object> tableProperties)
    {
        List<String> sortedBy = (List<String>) tableProperties.get(SORTED_BY_PROPERTY);
        return sortedBy == null ? ImmutableList.of() : ImmutableList.copyOf(sortedBy);
    }

    public static Optional<String> getTableLocation(Map<String, Object> tableProperties)
    {
        return Optional.ofNullable((String) tableProperties.get(LOCATION_PROPERTY));
    }

    public static int getFormatVersion(Map<String, Object> tableProperties)
    {
        return (int) tableProperties.get(FORMAT_VERSION_PROPERTY);
    }

    private static void validateFormatVersion(int version)
    {
        if (version < FORMAT_VERSION_SUPPORT_MIN || version > FORMAT_VERSION_SUPPORT_MAX) {
            throw new TrinoException(
                    INVALID_TABLE_PROPERTY,
                    format("format_version must be between %d and %d", FORMAT_VERSION_SUPPORT_MIN, FORMAT_VERSION_SUPPORT_MAX));
        }
    }

    public static void validateCompression(IcebergFileFormat fileFormat, Optional<HiveCompressionCodec> compressionCodec)
    {
        if (compressionCodec.isPresent()) {
            if (!isCompressionCodecSupportedForFormat(fileFormat, compressionCodec.get())) {
                throw new TrinoException(NOT_SUPPORTED, format("Compression codec %s not supported for %s", compressionCodec.get(), fileFormat.humanName()));
            }
        }
    }

    @VisibleForTesting
    static boolean isCompressionCodecSupportedForFormat(IcebergFileFormat fileFormat, HiveCompressionCodec codec)
    {
        return switch (codec) {
            case LZ4 -> !(fileFormat == AVRO || fileFormat == PARQUET);
            default -> true;
        };
    }

    public static Optional<Integer> getMaxCommitRetry(Map<String, Object> tableProperties)
    {
        return Optional.ofNullable((Integer) tableProperties.get(MAX_COMMIT_RETRY));
    }

    public static Optional<Boolean> isDeleteAfterCommitEnabled(Map<String, Object> tableProperties)
    {
        return Optional.ofNullable((Boolean) tableProperties.get(DELETE_AFTER_COMMIT_ENABLED));
    }

    public static Optional<Integer> getMaxPreviousVersions(Map<String, Object> tableProperties)
    {
        return Optional.ofNullable((Integer) tableProperties.get(MAX_PREVIOUS_VERSIONS));
    }

    public static Optional<Integer> getMaxInferredMetricsColumnDefaults(Map<String, Object> tableProperties)
    {
        return Optional.ofNullable((Integer) tableProperties.get(MAX_INFERRED_METRICS_COLUMN_DEFAULTS));
    }

    public static List<String> getOrcBloomFilterColumns(Map<String, Object> tableProperties)
    {
        List<String> orcBloomFilterColumns = (List<String>) tableProperties.get(ORC_BLOOM_FILTER_COLUMNS_PROPERTY);
        return orcBloomFilterColumns == null ? ImmutableList.of() : ImmutableList.copyOf(orcBloomFilterColumns);
    }

    public static Double getOrcBloomFilterFpp(Map<String, Object> tableProperties)
    {
        return (Double) tableProperties.get(ORC_BLOOM_FILTER_FPP_PROPERTY);
    }

    private static void validateOrcBloomFilterFpp(double fpp)
    {
        if (fpp < 0.0 || fpp > 1.0) {
            throw new TrinoException(INVALID_TABLE_PROPERTY, "Bloom filter fpp value must be between 0.0 and 1.0");
        }
    }

    private static void validateMaxDataSize(String name, DataSize value, DataSize max)
    {
        if (value.compareTo(max) > 0) {
            throw new TrinoException(INVALID_TABLE_PROPERTY, "%s must be at most %s: %s".formatted(name, max, value));
        }
    }

    public static List<String> getParquetBloomFilterColumns(Map<String, Object> tableProperties)
    {
        List<String> parquetBloomFilterColumns = (List<String>) tableProperties.get(PARQUET_BLOOM_FILTER_COLUMNS_PROPERTY);
        return parquetBloomFilterColumns == null ? ImmutableList.of() : ImmutableList.copyOf(parquetBloomFilterColumns);
    }

    public static boolean getObjectStoreLayoutEnabled(Map<String, Object> tableProperties)
    {
        return (boolean) tableProperties.getOrDefault(OBJECT_STORE_LAYOUT_ENABLED_PROPERTY, false);
    }

    public static Optional<DataSize> getTargetMaxFileSize(Map<String, Object> tableProperties)
    {
        return Optional.ofNullable((DataSize) tableProperties.get(TARGET_MAX_FILE_SIZE));
    }

    public static Optional<DataSize> getParquetWriterRowGroupSize(Map<String, Object> tableProperties)
    {
        return Optional.ofNullable((DataSize) tableProperties.get(PARQUET_WRITER_ROW_GROUP_SIZE));
    }

    public static Optional<VariantShreddingMode> getParquetVariantShreddingMode(Map<String, Object> tableProperties)
    {
        return Optional.ofNullable((VariantShreddingMode) tableProperties.get(PARQUET_VARIANT_SHREDDING_MODE));
    }

    public static Optional<String> getDataLocation(Map<String, Object> tableProperties)
    {
        return Optional.ofNullable((String) tableProperties.get(DATA_LOCATION_PROPERTY));
    }

    public static Optional<Boolean> getGcEnabled(Map<String, Object> tableProperties)
    {
        return Optional.ofNullable((Boolean) tableProperties.get(GC_ENABLED_PROPERTY));
    }

    public static Optional<Map<String, String>> getExtraProperties(Map<String, Object> tableProperties)
    {
        return Optional.ofNullable((Map<String, String>) tableProperties.get(EXTRA_PROPERTIES_PROPERTY));
    }

    @SuppressWarnings("unchecked")
    public static <T> T getProperty(Map<String, Optional<Object>> properties, String key)
    {
        return (T) properties.get(key)
                .orElseThrow(() -> new IllegalArgumentException("The %s property cannot be empty".formatted(key)));
    }
}
