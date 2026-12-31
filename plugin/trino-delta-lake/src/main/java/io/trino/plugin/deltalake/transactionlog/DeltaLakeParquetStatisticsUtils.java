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
package io.trino.plugin.deltalake.transactionlog;

import com.google.common.collect.ImmutableMap;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.plugin.base.type.DecodedTimestamp;
import io.trino.plugin.deltalake.transactionlog.statistics.DeltaLakeJsonFileStatistics;
import io.trino.plugin.deltalake.transactionlog.statistics.DeltaLakeParquetFileStatistics;
import io.trino.spi.block.Block;
import io.trino.spi.block.SqlRow;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import jakarta.annotation.Nullable;
import org.apache.parquet.column.statistics.BinaryStatistics;
import org.apache.parquet.column.statistics.DoubleStatistics;
import org.apache.parquet.column.statistics.FloatStatistics;
import org.apache.parquet.column.statistics.IntStatistics;
import org.apache.parquet.column.statistics.LongStatistics;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.temporal.TemporalAccessor;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.function.BiFunction;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.parquet.ParquetTimestampUtils.decodeInt64Timestamp;
import static io.trino.parquet.ParquetTimestampUtils.decodeInt96Timestamp;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogAccess.canonicalizeColumnName;
import static io.trino.spi.block.RowValueBuilder.buildRowValue;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeUtils.containsType;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.toIntExact;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.time.ZoneOffset.UTC;
import static java.time.format.DateTimeFormatter.ISO_DATE_TIME;
import static java.time.format.DateTimeFormatter.ISO_INSTANT;
import static java.time.format.DateTimeFormatter.ISO_LOCAL_DATE;
import static java.time.temporal.ChronoUnit.MICROS;
import static java.time.temporal.ChronoUnit.MILLIS;

public final class DeltaLakeParquetStatisticsUtils
{
    private DeltaLakeParquetStatisticsUtils() {}

    private static final Logger LOG = Logger.get(DeltaLakeParquetStatisticsUtils.class);

    public static boolean hasInvalidStatistics(Collection<ColumnChunkMetadata> metadataList)
    {
        return metadataList.stream()
                .anyMatch(metadata ->
                        // If any row group does not have stats collected, stats for the file will not be valid
                        !metadata.getStatistics().isNumNullsSet() || metadata.getStatistics().isEmpty() ||
                                // Columns with NaN values are marked by `hasNonNullValue` = false by the Parquet reader. See issue: https://issues.apache.org/jira/browse/PARQUET-1246
                                (!metadata.getStatistics().hasNonNullValue() && metadata.getStatistics().getNumNulls() != metadata.getValueCount()));
    }

    @Nullable
    public static Object jsonValueToTrinoValue(Type type, @Nullable Object jsonValue)
    {
        return jsonValueToTrinoValue(type, jsonValue, false);
    }

    @Nullable
    public static Object jsonValueToTrinoValueUpperBound(Type type, @Nullable Object jsonValue)
    {
        return jsonValueToTrinoValue(type, jsonValue, true);
    }

    @Nullable
    private static Object jsonValueToTrinoValue(Type type, @Nullable Object jsonValue, boolean upperBound)
    {
        if (jsonValue == null) {
            return null;
        }

        if (type == SMALLINT || type == TINYINT || type == INTEGER) {
            return (long) (int) jsonValue;
        }
        if (type == BIGINT) {
            if (jsonValue instanceof Long) {
                //noinspection RedundantCast
                return (long) jsonValue;
            }
            if (jsonValue instanceof Integer) {
                return (long) (int) jsonValue;
            }
            throw new IllegalArgumentException("Unexpected value for bigint type: " + jsonValue);
        }
        if (type == REAL) {
            if (jsonValue instanceof String stringValue) {
                return (long) floatToRawIntBits((float) parseNonFiniteValue(type, stringValue));
            }
            return (long) floatToRawIntBits(((Number) jsonValue).floatValue());
        }
        if (type == DOUBLE) {
            if (jsonValue instanceof String stringValue) {
                return parseNonFiniteValue(type, stringValue);
            }
            return ((Number) jsonValue).doubleValue();
        }
        if (type instanceof DecimalType decimalType) {
            // Some writers store decimal statistics as JSON numbers instead of strings
            BigDecimal decimal = switch (jsonValue) {
                case String stringValue -> new BigDecimal(stringValue);
                case Double doubleValue -> BigDecimal.valueOf(doubleValue);
                case Number number -> new BigDecimal(number.toString());
                default -> throw new IllegalArgumentException("Unexpected value for decimal type: " + jsonValue);
            };
            if (decimalType.isShort()) {
                return Decimals.encodeShortScaledValue(decimal, decimalType.getScale());
            }
            return Decimals.encodeScaledValue(decimal, decimalType.getScale());
        }
        if (type instanceof VarcharType) {
            return utf8Slice((String) jsonValue);
        }
        if (type == DateType.DATE) {
            return LocalDate.parse((String) jsonValue).toEpochDay();
        }
        if (type == TIMESTAMP_MICROS) {
            Instant instant = parseTimestampStatistic((String) jsonValue);
            return (instant.getEpochSecond() * MICROSECONDS_PER_SECOND) + (instant.getNano() / NANOSECONDS_PER_MICROSECOND);
        }
        if (type == TIMESTAMP_TZ_MICROS) {
            Instant instant = parseTimestampStatistic((String) jsonValue);
            if (upperBound) {
                instant = roundUpToMillisecond(instant);
            }
            long fractionMicros = instant.getNano() / NANOSECONDS_PER_MICROSECOND;
            return LongTimestampWithTimeZone.fromEpochSecondsAndFraction(instant.getEpochSecond(), fractionMicros * PICOSECONDS_PER_MICROSECOND, UTC_KEY);
        }
        if (type instanceof RowType rowType) {
            // Row field names are lowercase, while the statistics keep the original case of the nested field names.
            // Copy the map with canonical names, and ignore the fields the row no longer has
            Map<String, Object> values = new HashMap<>();
            for (Entry<?, ?> entry : ((Map<?, ?>) jsonValue).entrySet()) {
                String fieldName = canonicalizeColumnName((String) entry.getKey());
                checkState(!values.containsKey(fieldName), "Duplicate field %s in statistics: %s", fieldName, jsonValue);
                values.put(fieldName, entry.getValue());
            }
            List<Type> fieldTypes = rowType.getFieldTypes();
            return buildRowValue(rowType, fields -> {
                for (int i = 0; i < fieldTypes.size(); ++i) {
                    Type fieldType = fieldTypes.get(i);
                    String fieldName = rowType.getFields().get(i).getName().orElseThrow(() -> new IllegalArgumentException("Field name must exist"));
                    Object fieldValue = jsonValueToTrinoValue(fieldType, values.get(fieldName), upperBound);
                    writeNativeValue(fieldType, fields.get(i), fieldValue);
                }
            });
        }

        throw new UnsupportedOperationException("Unsupported type: " + type);
    }

    // Non-finite floating point statistics are stored as JSON strings
    private static double parseNonFiniteValue(Type type, String value)
    {
        return switch (value) {
            case "Infinity" -> Double.POSITIVE_INFINITY;
            case "-Infinity" -> Double.NEGATIVE_INFINITY;
            case "NaN" -> Double.NaN;
            default -> throw new IllegalArgumentException("Unexpected value for %s type: %s".formatted(type, value));
        };
    }

    // Timestamp statistics are written with or without a zone offset depending on the writer; a missing offset means UTC
    private static Instant parseTimestampStatistic(String value)
    {
        TemporalAccessor parsed = ISO_DATE_TIME.parseBest(value, Instant::from, LocalDateTime::from);
        if (parsed instanceof LocalDateTime localDateTime) {
            return localDateTime.toInstant(UTC);
        }
        return (Instant) parsed;
    }

    private static Map<String, Object> toJsonValues(Map<String, Type> columnTypeMapping, Map<String, Object> values, boolean upperBound)
    {
        Map<String, Object> jsonValues = new HashMap<>();
        for (Entry<String, Object> value : values.entrySet()) {
            Type type = columnTypeMapping.get(value.getKey());
            if (type == null) {
                // The column was dropped from the table
                continue;
            }
            if (type instanceof ArrayType || type instanceof MapType || containsType(type, VARIANT::equals)) {
                continue;
            }
            jsonValues.put(value.getKey(), toJsonValue(type, value.getValue(), upperBound));
        }
        return jsonValues;
    }

    @Nullable
    public static Object toJsonValue(Type type, @Nullable Object value)
    {
        return toJsonValue(type, value, false);
    }

    @Nullable
    public static Object toJsonValueUpperBound(Type type, @Nullable Object value)
    {
        return toJsonValue(type, value, true);
    }

    @Nullable
    private static Object toJsonValue(Type type, @Nullable Object value, boolean upperBound)
    {
        if (value == null) {
            return null;
        }

        if (type == SMALLINT || type == TINYINT || type == INTEGER || type == BIGINT) {
            return value;
        }
        if (type == REAL) {
            return intBitsToFloat(toIntExact((long) value));
        }
        if (type == DOUBLE) {
            return value;
        }
        if (type instanceof DecimalType decimalType) {
            if (decimalType.isShort()) {
                return Decimals.toString((long) value, decimalType.getScale());
            }
            return Decimals.toString((Int128) value, decimalType.getScale());
        }

        if (type instanceof VarcharType) {
            return ((Slice) value).toStringUtf8();
        }
        if (type == DateType.DATE) {
            return LocalDate.ofEpochDay((long) value).format(ISO_LOCAL_DATE);
        }
        if (type == TIMESTAMP_MICROS) {
            Instant instant = Instant.EPOCH.plus((long) value, MICROS);
            if (upperBound) {
                return toJsonTimestampUpperBound(instant);
            }
            return toJsonTimestamp(instant);
        }
        if (type == TIMESTAMP_TZ_MICROS) {
            LongTimestampWithTimeZone timestamp = (LongTimestampWithTimeZone) value;
            Instant instant = Instant.ofEpochMilli(timestamp.getEpochMillis()).plusNanos(timestamp.getPicosOfMilli() / PICOSECONDS_PER_NANOSECOND);
            if (upperBound) {
                return toJsonTimestampUpperBound(instant);
            }
            return toJsonTimestamp(instant);
        }
        if (type instanceof RowType rowType) {
            SqlRow row = (SqlRow) value;
            int rawIndex = row.getRawIndex();
            ImmutableMap.Builder<String, Object> fieldValues = ImmutableMap.builder();
            for (int i = 0; i < row.getFieldCount(); i++) {
                RowType.Field field = rowType.getFields().get(i);
                Object fieldValue = readNativeValue(field.getType(), row.getRawFieldBlock(i), rawIndex);
                Object jsonValue = toJsonValue(field.getType(), fieldValue, upperBound);
                if (jsonValue != null) {
                    fieldValues.put(field.getName().orElseThrow(), jsonValue);
                }
            }
            return fieldValues.buildOrThrow();
        }

        throw new UnsupportedOperationException("Unsupported type: " + type);
    }

    private static String toJsonTimestamp(Instant instant)
    {
        return ISO_INSTANT.format(instant.truncatedTo(MILLIS));
    }

    private static String toJsonTimestampUpperBound(Instant instant)
    {
        return ISO_INSTANT.format(roundUpToMillisecond(instant));
    }

    private static Instant roundUpToMillisecond(Instant instant)
    {
        Instant truncated = instant.truncatedTo(MILLIS);
        if (truncated.equals(instant)) {
            return truncated;
        }
        return truncated.plusMillis(1);
    }

    private static Instant int96StatisticToInstant(Binary timestampBinary)
    {
        DecodedTimestamp decodedTimestamp = decodeInt96Timestamp(timestampBinary);
        return Instant.ofEpochSecond(decodedTimestamp.epochSeconds(), decodedTimestamp.nanosOfSecond());
    }

    public static Optional<Boolean> tightBounds(Collection<Type> columnTypes)
    {
        if (columnTypes.stream().anyMatch(DeltaLakeParquetStatisticsUtils::isSubMillisecondTimestamp)) {
            return Optional.of(false); // we round up the maximum so it is a wide bound
        }
        return Optional.empty();
    }

    private static boolean isSubMillisecondTimestamp(Type type)
    {
        return switch (type) {
            case TimestampType timestampType -> timestampType.getPrecision() > TIMESTAMP_MILLIS.getPrecision();
            case TimestampWithTimeZoneType timestampWithTimeZoneType -> timestampWithTimeZoneType.getPrecision() > TIMESTAMP_TZ_MILLIS.getPrecision();
            default -> false;
        };
    }

    public static Map<String, Object> jsonEncodeMin(Map<String, Optional<Statistics<?>>> stats, Map<String, Type> typeForColumn)
    {
        return jsonEncode(stats, typeForColumn, DeltaLakeParquetStatisticsUtils::getMin);
    }

    public static Map<String, Object> jsonEncodeMax(Map<String, Optional<Statistics<?>>> stats, Map<String, Type> typeForColumn)
    {
        return jsonEncode(stats, typeForColumn, DeltaLakeParquetStatisticsUtils::getMax);
    }

    private static Map<String, Object> jsonEncode(Map<String, Optional<Statistics<?>>> stats, Map<String, Type> typeForColumn, BiFunction<Type, Statistics<?>, Optional<Object>> accessor)
    {
        Map<String, Optional<Object>> allStats = stats.entrySet().stream()
                .filter(entry -> entry.getValue() != null && entry.getValue().isPresent() && !entry.getValue().get().isEmpty() && typeForColumn.containsKey(entry.getKey()))
                .collect(toImmutableMap(Entry::getKey, entry -> accessor.apply(typeForColumn.get(entry.getKey()), entry.getValue().get())));

        return allStats.entrySet().stream()
                .filter(entry -> entry.getValue() != null && entry.getValue().isPresent())
                .collect(toImmutableMap(Entry::getKey, entry -> entry.getValue().get()));
    }

    public static Map<String, Object> toNullCounts(Map<String, Type> columnTypeMapping, Map<String, Object> values)
    {
        ImmutableMap.Builder<String, Object> nullCounts = ImmutableMap.builderWithExpectedSize(values.size());
        for (Entry<String, Object> entry : values.entrySet()) {
            Type type = columnTypeMapping.get(entry.getKey());
            if (type == null) {
                // The column was dropped from the table
                continue;
            }
            Object value = entry.getValue();
            if (type instanceof RowType rowType) {
                value = toNullCount(rowType, (SqlRow) value);
            }
            nullCounts.put(entry.getKey(), value);
        }
        return nullCounts.buildOrThrow();
    }

    private static Map<String, Object> toNullCount(RowType rowType, SqlRow row)
    {
        List<RowType.Field> fields = rowType.getFields();
        ImmutableMap.Builder<String, Object> nullCounts = ImmutableMap.builderWithExpectedSize(fields.size());
        for (int i = 0; i < fields.size(); i++) {
            RowType.Field field = fields.get(i);
            Block fieldBlock = row.getRawFieldBlock(i);
            int fieldBlockIndex = row.getRawIndex();
            if (fieldBlock.isNull(fieldBlockIndex)) {
                // Null count is unknown
                continue;
            }
            String fieldName = field.getName().orElseThrow();
            if (field.getType() instanceof RowType fieldRowType) {
                nullCounts.put(fieldName, toNullCount(fieldRowType, fieldRowType.getObject(fieldBlock, fieldBlockIndex)));
            }
            else {
                nullCounts.put(fieldName, BIGINT.getLong(fieldBlock, fieldBlockIndex));
            }
        }
        return nullCounts.buildOrThrow();
    }

    private static Optional<Instant> int64StatisticToInstant(LongStatistics statistics, long timestamp)
    {
        // Trino wrote MILLIS while it mapped timestamp to timestamp(3) with time zone, and the Delta protocol specifies MICROS
        if (!(statistics.type().getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation timestampAnnotation)) {
            return Optional.empty();
        }
        DecodedTimestamp decodedTimestamp = decodeInt64Timestamp(timestamp, timestampAnnotation.getUnit());
        return Optional.of(Instant.ofEpochSecond(decodedTimestamp.epochSeconds(), decodedTimestamp.nanosOfSecond()));
    }

    private static Optional<Object> getMin(Type type, Statistics<?> statistics)
    {
        if (statistics.genericGetMin() == null || !statistics.hasNonNullValue()) {
            return Optional.empty();
        }

        if (type.equals(DateType.DATE)) {
            checkArgument(statistics instanceof IntStatistics, "Column with DATE type contained invalid statistics: %s", statistics);
            IntStatistics intStatistics = (IntStatistics) statistics;
            LocalDate date = LocalDate.ofEpochDay(intStatistics.genericGetMin());
            return Optional.of(date.format(ISO_LOCAL_DATE));
        }

        if (type instanceof TimestampType) {
            // Spark truncates the timestamp to milliseconds. The connector follows the same behavior.
            if (statistics instanceof LongStatistics longStatistics) {
                return Optional.of(toJsonTimestamp(Instant.EPOCH.plus(longStatistics.genericGetMin(), MICROS)));
            }
            if (statistics instanceof BinaryStatistics binaryStatistics) {
                return Optional.of(toJsonTimestamp(int96StatisticToInstant(binaryStatistics.genericGetMin())));
            }
        }

        if (type instanceof TimestampWithTimeZoneType) {
            if (statistics instanceof LongStatistics longStatistics) {
                return int64StatisticToInstant(longStatistics, longStatistics.genericGetMin()).map(DeltaLakeParquetStatisticsUtils::toJsonTimestamp);
            }
            if (statistics instanceof BinaryStatistics binaryStatistics) {
                return Optional.of(toJsonTimestamp(int96StatisticToInstant(binaryStatistics.genericGetMin())));
            }
        }

        if (type.equals(BIGINT) || type.equals(TINYINT) || type.equals(SMALLINT) || type.equals(INTEGER)) {
            checkArgument(statistics instanceof IntStatistics || statistics instanceof LongStatistics,
                    "Column with %s type contained invalid statistics: %s",
                    type,
                    statistics);
            return Optional.of(statistics.genericGetMin());
        }

        if (type.equals(REAL)) {
            checkArgument(statistics instanceof FloatStatistics, "Column with REAL type contained invalid statistics: %s", statistics);
            Float min = ((FloatStatistics) statistics).genericGetMin();
            return Optional.of(min.compareTo(-0.0f) == 0 ? 0.0f : min);
        }

        if (type.equals(DOUBLE)) {
            checkArgument(statistics instanceof DoubleStatistics, "Column with DOUBLE type contained invalid statistics: %s", statistics);
            Double min = ((DoubleStatistics) statistics).genericGetMin();
            return Optional.of(min.compareTo(-0.0d) == 0 ? 0.0d : min);
        }

        if (type instanceof DecimalType) {
            LogicalTypeAnnotation logicalType = statistics.type().getLogicalTypeAnnotation();
            checkArgument(logicalType instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation, "DECIMAL column had invalid Parquet Logical Type: %s", logicalType);
            int scale = ((LogicalTypeAnnotation.DecimalLogicalTypeAnnotation) logicalType).getScale();

            BigDecimal min;
            if (statistics instanceof IntStatistics intStatistics) {
                min = BigDecimal.valueOf(intStatistics.getMin()).movePointLeft(scale);
                return Optional.of(min.toPlainString());
            }
            if (statistics instanceof LongStatistics longStatistics) {
                min = BigDecimal.valueOf(longStatistics.getMin()).movePointLeft(scale);
                return Optional.of(min.toPlainString());
            }
            if (statistics instanceof BinaryStatistics binaryStatistics) {
                BigInteger base = new BigInteger(binaryStatistics.genericGetMin().getBytes());
                min = new BigDecimal(base, scale);
                return Optional.of(min.toPlainString());
            }
        }

        if (type instanceof VarcharType) {
            return Optional.of(new String(((BinaryStatistics) statistics).genericGetMin().getBytes(), UTF_8));
        }

        if (type.equals(BOOLEAN) || type.equals(VARBINARY) || type.equals(VARIANT)) {
            // Boolean, varbinary and variant columns do not collect min/max stats
            return Optional.empty();
        }

        LOG.debug("Accumulating Parquet statistics with Trino type: %s and Parquet statistics of type: %s is not supported", type, statistics);
        return Optional.empty();
    }

    private static Optional<Object> getMax(Type type, Statistics<?> statistics)
    {
        if (statistics.genericGetMax() == null || !statistics.hasNonNullValue()) {
            return Optional.empty();
        }

        if (type.equals(DateType.DATE)) {
            checkArgument(statistics instanceof IntStatistics, "Column with DATE type contained invalid statistics: %s", statistics);
            IntStatistics intStatistics = (IntStatistics) statistics;
            LocalDate date = LocalDate.ofEpochDay(intStatistics.genericGetMax());
            return Optional.of(date.format(ISO_LOCAL_DATE));
        }

        if (type instanceof TimestampType timestampType) {
            // Statistics is millisecond precision, so the maximum rounds up to stay at or above the values in a file
            checkArgument(timestampType.getPrecision() >= TIMESTAMP_MILLIS.getPrecision(), "type precision must be at least milliseconds");

            if (statistics instanceof LongStatistics longStatistics) {
                return Optional.of(toJsonTimestampUpperBound(Instant.EPOCH.plus(longStatistics.genericGetMax(), MICROS)));
            }
            if (statistics instanceof BinaryStatistics binaryStatistics) {
                return Optional.of(toJsonTimestampUpperBound(int96StatisticToInstant(binaryStatistics.genericGetMax())));
            }
        }

        if (type instanceof TimestampWithTimeZoneType) {
            if (statistics instanceof LongStatistics longStatistics) {
                return int64StatisticToInstant(longStatistics, longStatistics.genericGetMax()).map(DeltaLakeParquetStatisticsUtils::toJsonTimestampUpperBound);
            }
            if (statistics instanceof BinaryStatistics binaryStatistics) {
                return Optional.of(toJsonTimestampUpperBound(int96StatisticToInstant(binaryStatistics.genericGetMax())));
            }
        }

        if (type.equals(BIGINT) || type.equals(TINYINT) || type.equals(SMALLINT) || type.equals(INTEGER)) {
            checkArgument(statistics instanceof IntStatistics || statistics instanceof LongStatistics,
                    "Column with %s type contained invalid statistics: %s",
                    type,
                    statistics);
            return Optional.of(statistics.genericGetMax());
        }

        if (type.equals(REAL)) {
            checkArgument(statistics instanceof FloatStatistics, "Column with REAL type contained invalid statistics: %s", statistics);
            return Optional.of(((FloatStatistics) statistics).genericGetMax());
        }

        if (type.equals(DOUBLE)) {
            checkArgument(statistics instanceof DoubleStatistics, "Column with DOUBLE type contained invalid statistics: %s", statistics);
            return Optional.of(((DoubleStatistics) statistics).genericGetMax());
        }

        if (type instanceof DecimalType) {
            LogicalTypeAnnotation logicalType = statistics.type().getLogicalTypeAnnotation();
            checkArgument(logicalType instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation, "DECIMAL column had invalid Parquet Logical Type: %s", logicalType);
            int scale = ((LogicalTypeAnnotation.DecimalLogicalTypeAnnotation) logicalType).getScale();

            BigDecimal max;
            if (statistics instanceof IntStatistics intStatistics) {
                max = BigDecimal.valueOf(intStatistics.getMax()).movePointLeft(scale);
                return Optional.of(max.toPlainString());
            }
            if (statistics instanceof LongStatistics longStatistics) {
                max = BigDecimal.valueOf(longStatistics.getMax()).movePointLeft(scale);
                return Optional.of(max.toPlainString());
            }
            if (statistics instanceof BinaryStatistics binaryStatistics) {
                BigInteger base = new BigInteger(binaryStatistics.genericGetMax().getBytes());
                max = new BigDecimal(base, scale);
                return Optional.of(max.toPlainString());
            }
        }

        if (type instanceof VarcharType) {
            return Optional.of(new String(((BinaryStatistics) statistics).genericGetMax().getBytes(), UTF_8));
        }

        if (type.equals(BOOLEAN) || type.equals(VARBINARY) || type.equals(VARIANT)) {
            // Boolean, varbinary and variant columns do not collect min/max stats
            return Optional.empty();
        }

        LOG.debug("Accumulating Parquet statistics with Trino type: %s and Parquet statistics of type: %s is not supported", type, statistics);
        return Optional.empty();
    }

    public static DeltaLakeJsonFileStatistics convertParquetToJsonStatistics(Map<String, Type> columnTypeMapping, DeltaLakeParquetFileStatistics parquetFileStatistics)
    {
        return new DeltaLakeJsonFileStatistics(
                parquetFileStatistics.getNumRecords(),
                parquetFileStatistics.getMinValues().map(values -> toJsonValues(columnTypeMapping, values, false)),
                parquetFileStatistics.getMaxValues().map(values -> toJsonValues(columnTypeMapping, values, true)),
                parquetFileStatistics.getNullCount().map(nullCounts -> toNullCounts(columnTypeMapping, nullCounts)),
                parquetFileStatistics.getTightBounds());
    }
}
