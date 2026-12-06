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
package io.trino.plugin.hive.statistics;

import com.google.common.cache.Cache;
import com.google.common.collect.ImmutableMap;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInputFile;
import io.trino.metastore.HiveBasicStatistics;
import io.trino.metastore.HiveColumnStatistics;
import io.trino.metastore.PartitionStatistics;
import io.trino.orc.OrcColumn;
import io.trino.orc.OrcDataSource;
import io.trino.orc.OrcDataSourceId;
import io.trino.orc.OrcReader;
import io.trino.orc.OrcReaderOptions;
import io.trino.orc.TupleDomainOrcPredicate;
import io.trino.orc.metadata.ColumnMetadata;
import io.trino.orc.metadata.statistics.ColumnStatistics;
import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.crypto.FileDecryptionProperties;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.predicate.TupleDomainParquetPredicate;
import io.trino.parquet.reader.MetadataReader;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hive.HiveConfig;
import io.trino.plugin.hive.HiveStorageFormat;
import io.trino.plugin.hive.fs.TrinoFileStatus;
import io.trino.plugin.hive.orc.HdfsOrcDataSource;
import io.trino.plugin.hive.orc.OrcReaderConfig;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.plugin.hive.parquet.TrinoParquetDataSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.schema.MessageType;
import org.joda.time.DateTimeZone;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalLong;
import java.util.function.ToDoubleFunction;
import java.util.regex.Pattern;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.Maps.uniqueIndex;
import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static io.trino.metastore.HiveColumnStatistics.createBinaryColumnStatistics;
import static io.trino.metastore.HiveColumnStatistics.createDateColumnStatistics;
import static io.trino.metastore.HiveColumnStatistics.createDecimalColumnStatistics;
import static io.trino.metastore.HiveColumnStatistics.createDoubleColumnStatistics;
import static io.trino.metastore.HiveColumnStatistics.createIntegerColumnStatistics;
import static io.trino.metastore.HiveColumnStatistics.createStringColumnStatistics;
import static io.trino.parquet.metadata.HiddenColumnChunkMetadata.isHiddenColumn;
import static io.trino.plugin.hive.HiveSessionProperties.isUseOrcColumnNames;
import static io.trino.plugin.hive.HiveSessionProperties.isUseParquetColumnNames;
import static io.trino.plugin.hive.parquet.ParquetPageSourceFactory.getBaseColumnParquetType;
import static io.trino.spi.predicate.FloatingPointValueSet.orderedRanges;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.toIntExact;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static org.apache.parquet.schema.Type.Repetition.REPEATED;

/**
 * Derives partition statistics for a single Parquet or ORC file from its footer.
 */
public class FileMetadataStatisticsReader
{
    private static final Logger log = Logger.get(FileMetadataStatisticsReader.class);

    private static final int CACHE_MAXIMUM_SIZE = 10_000;
    private static final Pattern DEFAULT_HIVE_COLUMN_NAME_PATTERN = Pattern.compile("_col\\d+");

    private final FileFormatDataSourceStats stats;
    private final ParquetReaderOptions parquetReaderOptions;
    private final Optional<FileDecryptionProperties> fileDecryptionProperties;
    private final DateTimeZone parquetTimeZone;
    private final OrcReaderOptions orcReaderOptions;
    private final Cache<CacheKey, Optional<PartitionStatistics>> cache = EvictableCacheBuilder.newBuilder()
            .maximumSize(CACHE_MAXIMUM_SIZE)
            .build();

    @Inject
    public FileMetadataStatisticsReader(
            FileFormatDataSourceStats stats,
            ParquetReaderConfig parquetReaderConfig,
            Optional<FileDecryptionProperties> fileDecryptionProperties,
            OrcReaderConfig orcReaderConfig,
            HiveConfig hiveConfig)
    {
        this.stats = requireNonNull(stats, "stats is null");
        this.parquetReaderOptions = parquetReaderConfig.toParquetReaderOptions();
        this.fileDecryptionProperties = requireNonNull(fileDecryptionProperties, "fileDecryptionProperties is null");
        this.parquetTimeZone = hiveConfig.getParquetDateTimeZone();
        this.orcReaderOptions = orcReaderConfig.toOrcReaderOptions();
    }

    /**
     * Returns the statistics of {@code file} for every column in {@code columns}, which must be primitive data columns
     * of the table. A column is left out when the footer does not describe it. Returns empty when the file can not be read.
     */
    public Optional<PartitionStatistics> readStatistics(ConnectorSession session, TrinoFileSystem fileSystem, TrinoFileStatus file, HiveStorageFormat format, List<HiveColumnHandle> columns)
    {
        boolean useColumnNames = switch (format) {
            case PARQUET -> isUseParquetColumnNames(session);
            case ORC -> isUseOrcColumnNames(session);
            default -> throw new IllegalArgumentException("Unsupported storage format: " + format);
        };
        CacheKey key = new CacheKey(
                file.getPath(),
                file.getLength(),
                file.getModificationTime(),
                format,
                useColumnNames,
                columns.stream()
                        .map(column -> new ColumnKey(column.getBaseColumnName(), column.getBaseHiveColumnIndex(), column.getType()))
                        .collect(toImmutableList()));
        try {
            return uncheckedCacheGet(cache, key, () -> {
                TrinoInputFile inputFile = fileSystem.newInputFile(Location.of(file.getPath()), file.getLength(), Instant.ofEpochMilli(file.getModificationTime()));
                try {
                    return switch (format) {
                        case PARQUET -> Optional.of(readParquetStatistics(inputFile, file.getLength(), columns, useColumnNames));
                        case ORC -> readOrcStatistics(inputFile, file.getLength(), columns, useColumnNames);
                        default -> throw new IllegalArgumentException("Unsupported storage format: " + format);
                    };
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        }
        catch (RuntimeException e) {
            log.debug(e, "Failed to read statistics from %s", file.getPath());
            return Optional.empty();
        }
    }

    private PartitionStatistics readParquetStatistics(TrinoInputFile inputFile, long fileSize, List<HiveColumnHandle> columns, boolean useColumnNames)
            throws IOException
    {
        try (ParquetDataSource dataSource = new TrinoParquetDataSource(inputFile, parquetReaderOptions, stats)) {
            ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, parquetReaderOptions, Optional.empty(), fileDecryptionProperties);
            MessageType fileSchema = parquetMetadata.getFileMetaData().getSchema();
            List<BlockMetadata> blocks = parquetMetadata.getBlocks();
            List<Map<ColumnPath, ColumnChunkMetadata>> chunks = blocks.stream()
                    .map(block -> uniqueIndex(block.columns(), ColumnChunkMetadata::getPath))
                    .collect(toImmutableList());
            long rowCount = blocks.stream()
                    .mapToLong(BlockMetadata::rowCount)
                    .sum();

            ImmutableMap.Builder<String, HiveColumnStatistics> columnStatistics = ImmutableMap.builder();
            for (HiveColumnHandle column : columns) {
                Optional<org.apache.parquet.schema.Type> parquetType = getBaseColumnParquetType(column, fileSchema, useColumnNames);
                if (parquetType.isEmpty()) {
                    columnStatistics.put(column.getName(), createNullColumnStatistics(column.getType(), rowCount));
                    continue;
                }
                getParquetColumnStatistics(dataSource.getId(), fileSchema, parquetType.get(), column.getType(), chunks, rowCount)
                        .ifPresent(statistics -> columnStatistics.put(column.getName(), statistics));
            }
            return createFileStatistics(rowCount, fileSize, columnStatistics.buildOrThrow());
        }
    }

    private Optional<HiveColumnStatistics> getParquetColumnStatistics(
            ParquetDataSourceId dataSourceId,
            MessageType fileSchema,
            org.apache.parquet.schema.Type parquetType,
            Type type,
            List<Map<ColumnPath, ColumnChunkMetadata>> chunks,
            long rowCount)
    {
        if (!parquetType.isPrimitive() || parquetType.isRepetition(REPEATED)) {
            return Optional.empty();
        }
        if (rowCount == 0) {
            return Optional.of(createNullColumnStatistics(type, 0));
        }
        ColumnPath path = ColumnPath.get(parquetType.getName());
        ColumnDescriptor descriptor = fileSchema.getColumnDescription(new String[] {parquetType.getName()});

        boolean nullsCountKnown = true;
        long nullsCount = 0;
        long dataSize = 0;
        List<Domain> domains = new ArrayList<>();
        boolean rangeKnown = hasRange(type);
        for (Map<ColumnPath, ColumnChunkMetadata> blockChunks : chunks) {
            ColumnChunkMetadata chunk = blockChunks.get(path);
            if (chunk == null || isHiddenColumn(chunk)) {
                return Optional.empty();
            }
            Statistics<?> statistics = chunk.getStatistics();
            if (statistics != null && statistics.isNumNullsSet()) {
                nullsCount += statistics.getNumNulls();
            }
            else {
                nullsCountKnown = false;
            }
            dataSize += chunk.getTotalUncompressedSize();
            if (rangeKnown) {
                try {
                    domains.add(TupleDomainParquetPredicate.getDomain(descriptor, type, chunk.getValueCount(), statistics, dataSourceId, parquetTimeZone));
                }
                catch (ParquetCorruptionException _) {
                    // the statistics do not match the column type
                    rangeKnown = false;
                }
            }
        }

        Optional<Domain> domain = rangeKnown && !domains.isEmpty() ? Optional.of(Domain.union(domains)) : Optional.empty();
        return Optional.of(createColumnStatistics(
                type,
                rowCount,
                nullsCountKnown ? OptionalLong.of(nullsCount) : OptionalLong.empty(),
                domain,
                OptionalLong.of(dataSize)));
    }

    private Optional<PartitionStatistics> readOrcStatistics(TrinoInputFile inputFile, long fileSize, List<HiveColumnHandle> columns, boolean useColumnNames)
            throws IOException
    {
        try (OrcDataSource dataSource = new HdfsOrcDataSource(new OrcDataSourceId(inputFile.location().toString()), fileSize, orcReaderOptions, inputFile, stats)) {
            Optional<OrcReader> optionalReader = OrcReader.createOrcReader(dataSource, orcReaderOptions);
            if (optionalReader.isEmpty()) {
                return Optional.of(createFileStatistics(0, fileSize, columns.stream()
                        .collect(toImmutableMap(HiveColumnHandle::getName, column -> createNullColumnStatistics(column.getType(), 0)))));
            }
            OrcReader reader = optionalReader.get();
            long rowCount = reader.getFooter().getNumberOfRows();
            Optional<ColumnMetadata<ColumnStatistics>> fileStatistics = reader.getFooter().getFileStats();
            List<OrcColumn> fileColumns = reader.getRootColumn().getNestedColumns();

            Map<String, OrcColumn> fileColumnsByName = new HashMap<>();
            if (useColumnNames) {
                if (!fileColumns.isEmpty() && fileColumns.stream().allMatch(fileColumn -> DEFAULT_HIVE_COLUMN_NAME_PATTERN.matcher(fileColumn.getColumnName()).matches())) {
                    return Optional.empty();
                }
                for (OrcColumn fileColumn : fileColumns) {
                    if (fileColumnsByName.put(fileColumn.getColumnName().toLowerCase(ENGLISH), fileColumn) != null) {
                        return Optional.empty();
                    }
                }
            }

            ImmutableMap.Builder<String, HiveColumnStatistics> columnStatistics = ImmutableMap.builder();
            for (HiveColumnHandle column : columns) {
                OrcColumn fileColumn;
                if (useColumnNames) {
                    fileColumn = fileColumnsByName.get(column.getBaseColumnName());
                }
                else {
                    fileColumn = column.getBaseHiveColumnIndex() < fileColumns.size() ? fileColumns.get(column.getBaseHiveColumnIndex()) : null;
                }
                if (fileColumn == null) {
                    columnStatistics.put(column.getName(), createNullColumnStatistics(column.getType(), rowCount));
                    continue;
                }
                if (!fileColumn.getNestedColumns().isEmpty() || fileStatistics.isEmpty()) {
                    continue;
                }
                ColumnStatistics statistics = fileStatistics.get().get(fileColumn.getColumnId());
                if (statistics == null) {
                    continue;
                }
                columnStatistics.put(column.getName(), getOrcColumnStatistics(column.getType(), rowCount, statistics));
            }
            return Optional.of(createFileStatistics(rowCount, fileSize, columnStatistics.buildOrThrow()));
        }
    }

    private static HiveColumnStatistics getOrcColumnStatistics(Type type, long rowCount, ColumnStatistics statistics)
    {
        OptionalLong nullsCount = statistics.hasNumberOfValues() ? OptionalLong.of(rowCount - statistics.getNumberOfValues()) : OptionalLong.empty();
        OptionalLong dataSize = OptionalLong.empty();
        if ((type instanceof VarcharType || type instanceof CharType) && statistics.getStringStatistics() != null) {
            dataSize = OptionalLong.of(statistics.getStringStatistics().getSum());
        }
        else if (type instanceof VarbinaryType && statistics.getBinaryStatistics() != null) {
            dataSize = OptionalLong.of(statistics.getBinaryStatistics().getSum());
        }
        Optional<Domain> domain = Optional.empty();
        if (hasRange(type)) {
            try {
                domain = Optional.of(TupleDomainOrcPredicate.getDomain(type, rowCount, statistics));
            }
            catch (ArithmeticException | IllegalArgumentException _) {
                // the decimal statistics do not fit the column type
            }
        }
        return createColumnStatistics(type, rowCount, nullsCount, domain, dataSize);
    }

    private static PartitionStatistics createFileStatistics(long rowCount, long fileSize, Map<String, HiveColumnStatistics> columnStatistics)
    {
        HiveBasicStatistics basicStatistics = new HiveBasicStatistics(OptionalLong.of(1), OptionalLong.of(rowCount), OptionalLong.empty(), OptionalLong.of(fileSize));
        return new PartitionStatistics(basicStatistics, columnStatistics);
    }

    private static HiveColumnStatistics createNullColumnStatistics(Type type, long rowCount)
    {
        return createColumnStatistics(type, rowCount, OptionalLong.of(rowCount), Optional.empty(), OptionalLong.of(0));
    }

    private static HiveColumnStatistics createColumnStatistics(Type type, long rowCount, OptionalLong nullsCount, Optional<Domain> domain, OptionalLong dataSize)
    {
        OptionalLong nonNullsCount = nullsCount.isPresent() ? OptionalLong.of(rowCount - nullsCount.orElseThrow()) : OptionalLong.empty();
        if (type instanceof VarcharType || type instanceof CharType || type instanceof VarbinaryType) {
            OptionalDouble averageColumnLength = OptionalDouble.empty();
            if (dataSize.isPresent() && nonNullsCount.isPresent() && nonNullsCount.orElseThrow() > 0) {
                averageColumnLength = OptionalDouble.of((double) dataSize.orElseThrow() / nonNullsCount.orElseThrow());
            }
            if (type instanceof VarbinaryType) {
                return createBinaryColumnStatistics(OptionalLong.empty(), averageColumnLength, nullsCount);
            }
            return createStringColumnStatistics(OptionalLong.empty(), averageColumnLength, nullsCount, OptionalLong.empty());
        }
        if (!hasRange(type)) {
            return HiveColumnStatistics.builder()
                    .setNullsCount(nullsCount)
                    .build();
        }
        // Without non-null values the range is empty, which lets the other files of the partition determine it
        if (nonNullsCount.isPresent() && nonNullsCount.orElseThrow() == 0) {
            return createRangeColumnStatistics(type, Optional.empty(), Optional.empty(), nullsCount);
        }
        Optional<Range> span = domain.flatMap(FileMetadataStatisticsReader::getSpan);
        if (span.isEmpty()) {
            // An unknown range must not be merged with the ranges of the other files, so no range statistics are set
            return HiveColumnStatistics.builder()
                    .setNullsCount(nullsCount)
                    .build();
        }
        return createRangeColumnStatistics(type, Optional.of(span.get().getLowBoundedValue()), Optional.of(span.get().getHighBoundedValue()), nullsCount);
    }

    private static Optional<Range> getSpan(Domain domain)
    {
        // Floating point domains derived from file statistics allow NaN, and their ranges are only available without it
        List<Range> ranges = orderedRanges(domain.getValues());
        if (ranges.isEmpty()) {
            return Optional.empty();
        }
        Range span = ranges.getFirst().span(ranges.getLast());
        if (span.isLowUnbounded() || span.isHighUnbounded()) {
            return Optional.empty();
        }
        return Optional.of(span);
    }

    private static boolean hasRange(Type type)
    {
        return type.equals(BIGINT) ||
                type.equals(INTEGER) ||
                type.equals(SMALLINT) ||
                type.equals(TINYINT) ||
                type.equals(REAL) ||
                type.equals(DOUBLE) ||
                type.equals(DATE) ||
                type instanceof DecimalType;
    }

    private static HiveColumnStatistics createRangeColumnStatistics(Type type, Optional<Object> min, Optional<Object> max, OptionalLong nullsCount)
    {
        if (type.equals(BIGINT) || type.equals(INTEGER) || type.equals(SMALLINT) || type.equals(TINYINT)) {
            return createIntegerColumnStatistics(toOptionalLong(min), toOptionalLong(max), nullsCount, OptionalLong.empty());
        }
        if (type.equals(REAL)) {
            ToDoubleFunction<Object> toDouble = value -> intBitsToFloat(toIntExact((long) value));
            return createDoubleColumnStatistics(toOptionalDouble(min, toDouble), toOptionalDouble(max, toDouble), nullsCount, OptionalLong.empty());
        }
        if (type.equals(DOUBLE)) {
            ToDoubleFunction<Object> toDouble = value -> (double) value;
            return createDoubleColumnStatistics(toOptionalDouble(min, toDouble), toOptionalDouble(max, toDouble), nullsCount, OptionalLong.empty());
        }
        if (type.equals(DATE)) {
            return createDateColumnStatistics(
                    min.map(value -> LocalDate.ofEpochDay((long) value)),
                    max.map(value -> LocalDate.ofEpochDay((long) value)),
                    nullsCount,
                    OptionalLong.empty());
        }
        if (type instanceof DecimalType decimalType) {
            return createDecimalColumnStatistics(
                    min.map(value -> toBigDecimal(decimalType, value)),
                    max.map(value -> toBigDecimal(decimalType, value)),
                    nullsCount,
                    OptionalLong.empty());
        }
        throw new IllegalArgumentException("Unexpected type: " + type);
    }

    private static OptionalLong toOptionalLong(Optional<Object> value)
    {
        return value.map(longValue -> OptionalLong.of((long) longValue)).orElseGet(OptionalLong::empty);
    }

    private static OptionalDouble toOptionalDouble(Optional<Object> value, ToDoubleFunction<Object> toDouble)
    {
        return value.map(doubleValue -> OptionalDouble.of(toDouble.applyAsDouble(doubleValue))).orElseGet(OptionalDouble::empty);
    }

    private static BigDecimal toBigDecimal(DecimalType type, Object value)
    {
        if (type.isShort()) {
            return BigDecimal.valueOf((long) value, type.getScale());
        }
        return new BigDecimal(((Int128) value).toBigInteger(), type.getScale());
    }

    private record CacheKey(String path, long length, long modificationTime, HiveStorageFormat format, boolean useColumnNames, List<ColumnKey> columns)
    {
        private CacheKey
        {
            requireNonNull(path, "path is null");
            requireNonNull(format, "format is null");
            requireNonNull(columns, "columns is null");
        }
    }

    private record ColumnKey(String name, int index, Type type)
    {
        private ColumnKey
        {
            requireNonNull(name, "name is null");
            requireNonNull(type, "type is null");
        }
    }
}
