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
package io.trino.plugin.deltalake.transactionlog.statistics;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.airlift.json.JsonMapperProvider;
import io.airlift.log.Logger;
import io.airlift.slice.SizeOf;
import io.trino.plugin.deltalake.DeltaLakeColumnHandle;
import io.trino.plugin.deltalake.transactionlog.CanonicalColumnName;
import io.trino.plugin.deltalake.transactionlog.TransactionLogAccess;
import io.trino.spi.TrinoException;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import tools.jackson.core.JsonParser;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.deser.std.StdDeserializer;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.module.SimpleModule;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.math.LongMath.divide;
import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.plugin.base.util.JsonUtils.parseJson;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogAccess.toCanonicalNameKeyedMap;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.JSON_STATISTICS_TIMESTAMP_FORMATTER;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.START_OF_MODERN_ERA_EPOCH_DAY;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.START_OF_MODERN_ERA_EPOCH_MICROS;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.deserializeColumnValue;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.Decimals.MAX_PRECISION;
import static io.trino.spi.type.Decimals.MAX_SHORT_PRECISION;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.MILLISECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.lang.Math.floorDiv;
import static java.lang.Math.max;
import static java.math.RoundingMode.UNNECESSARY;
import static java.time.ZoneOffset.UTC;
import static java.util.Objects.requireNonNull;
import static tools.jackson.core.JsonToken.VALUE_NUMBER_FLOAT;

public class DeltaLakeJsonFileStatistics
        implements DeltaLakeFileStatistics
{
    private static final Logger log = Logger.get(DeltaLakeJsonFileStatistics.class);
    private static final long INSTANCE_SIZE = instanceSize(DeltaLakeJsonFileStatistics.class);
    private static final long BIG_DECIMAL_INSTANCE_SIZE = instanceSize(BigDecimal.class);
    private static final long BIG_INTEGER_INSTANCE_SIZE = instanceSize(BigInteger.class);
    private static final long STRING_INSTANCE_SIZE = instanceSize(String.class);
    private static final JsonMapper JSON_MAPPER = new JsonMapperProvider().get()
            .rebuild()
            .addModule(new SimpleModule().addDeserializer(Number.class, new StatisticsNumberDeserializer()))
            .build();

    private final Optional<Long> numRecords;
    private final Optional<Map<CanonicalColumnName, Object>> minValues;
    private final Optional<Map<CanonicalColumnName, Object>> maxValues;
    private final Optional<Map<CanonicalColumnName, Object>> nullCount;
    private final Optional<Boolean> tightBounds;

    public static DeltaLakeJsonFileStatistics create(String jsonStatistics)
    {
        return parseJson(JSON_MAPPER, jsonStatistics, DeltaLakeJsonFileStatistics.class);
    }

    @JsonCreator
    public DeltaLakeJsonFileStatistics(
            @JsonProperty("numRecords") Optional<Long> numRecords,
            @JsonProperty("minValues") Optional<Map<String, Object>> minValues,
            @JsonProperty("maxValues") Optional<Map<String, Object>> maxValues,
            @JsonProperty("nullCount") Optional<Map<String, Object>> nullCount,
            @JsonProperty("tightBounds") Optional<Boolean> tightBounds)
    {
        this.numRecords = requireNonNull(numRecords, "numRecords is null");
        requireNonNull(minValues, "minValues is null");
        requireNonNull(maxValues, "maxValues is null");
        requireNonNull(nullCount, "nullCount is null");
        // Re-use CanonicalColumnName for min/max/null maps to benefit from cached hashCode
        Map<String, CanonicalColumnName> canonicalColumnNames = DeltaLakeFileStatistics.getCanonicalColumnNames(minValues, maxValues, nullCount);
        this.minValues = minValues.map(minValuesMap -> toCanonicalNameKeyedMap(minValuesMap, canonicalColumnNames));
        this.maxValues = maxValues.map(maxValuesMap -> toCanonicalNameKeyedMap(maxValuesMap, canonicalColumnNames));
        this.nullCount = nullCount.map(nullCountMap -> toCanonicalNameKeyedMap(nullCountMap, canonicalColumnNames));
        this.tightBounds = requireNonNull(tightBounds, "tightBounds is null");
    }

    @JsonProperty
    @Override
    public Optional<Long> getNumRecords()
    {
        return numRecords;
    }

    @JsonProperty
    @Override
    public Optional<Map<String, Object>> getMinValues()
    {
        return minValues.map(TransactionLogAccess::toOriginalNameKeyedMap);
    }

    @JsonProperty
    @Override
    public Optional<Map<String, Object>> getMaxValues()
    {
        return maxValues.map(TransactionLogAccess::toOriginalNameKeyedMap);
    }

    @JsonProperty
    @Override
    public Optional<Map<String, Object>> getNullCount()
    {
        return nullCount.map(TransactionLogAccess::toOriginalNameKeyedMap);
    }

    @JsonProperty
    @Override
    public Optional<Boolean> getTightBounds()
    {
        return tightBounds;
    }

    @Override
    public Optional<Object> getMaxColumnValue(DeltaLakeColumnHandle columnHandle)
    {
        Optional<Object> value = getStat(columnHandle, maxValues);
        return value.flatMap(o -> deserializeStatisticsValue(columnHandle, String.valueOf(o)));
    }

    @Override
    public Optional<Object> getMinColumnValue(DeltaLakeColumnHandle columnHandle)
    {
        Optional<Object> value = getStat(columnHandle, minValues);
        return value.flatMap(o -> deserializeStatisticsValue(columnHandle, String.valueOf(o)));
    }

    private Optional<Object> deserializeStatisticsValue(DeltaLakeColumnHandle columnHandle, String statValue)
    {
        if (columnHandle.baseType().equals(VARIANT)) {
            // The bounds of a variant describe its shredded paths, not the whole value
            return Optional.empty();
        }

        Object columnValue;
        try {
            DeltaLakeColumnHandle deserializationColumn = columnHandle.isBaseColumn()
                    ? columnHandle
                    : new DeltaLakeColumnHandle(
                    columnHandle.baseColumnName(),
                    columnHandle.type(),
                    columnHandle.baseFieldId(),
                    columnHandle.basePhysicalColumnName(),
                    columnHandle.type(),
                    columnHandle.columnType(),
                    Optional.empty());
            columnValue = deserializeColumnValue(deserializationColumn, statValue, DeltaLakeJsonFileStatistics::readStatisticsTimestamp, DeltaLakeJsonFileStatistics::readStatisticsTimestampWithZone);
        }
        catch (TrinoException e) {
            // Catching exception and returning empty stats so that one un-serializable column doesn't prevent the use of statistics for all columns
            // TODO ensure that we are able to deserialize all valid values
            log.debug("Cannot deserialize column value, skipping statistics: %s", e.getMessage());
            return Optional.empty();
        }

        Type columnType = columnHandle.type();
        if (columnType.equals(DATE)) {
            long epochDate = (long) columnValue;
            if (epochDate < START_OF_MODERN_ERA_EPOCH_DAY) {
                return Optional.empty();
            }
        }
        if (columnType instanceof TimestampType) {
            long epochMicros = (long) columnValue;
            if (epochMicros < START_OF_MODERN_ERA_EPOCH_MICROS) {
                return Optional.empty();
            }
        }
        if (columnType instanceof TimestampWithTimeZoneType) {
            long epochMillis = ((LongTimestampWithTimeZone) columnValue).getEpochMillis();
            if (floorDiv(epochMillis, MILLISECONDS_PER_DAY) < START_OF_MODERN_ERA_EPOCH_DAY) {
                return Optional.empty();
            }
        }

        return Optional.of(columnValue);
    }

    private static Long readStatisticsTimestamp(String timestamp)
    {
        LocalDateTime localDateTime = LocalDateTime.parse(timestamp, JSON_STATISTICS_TIMESTAMP_FORMATTER);
        return localDateTime.toEpochSecond(UTC) * MICROSECONDS_PER_SECOND + divide(localDateTime.getNano(), NANOSECONDS_PER_MICROSECOND, UNNECESSARY);
    }

    private static LongTimestampWithTimeZone readStatisticsTimestampWithZone(String timestamp)
    {
        ZonedDateTime zonedDateTime = ZonedDateTime.parse(timestamp, JSON_STATISTICS_TIMESTAMP_FORMATTER);
        Instant instant = zonedDateTime.toInstant();
        long fractionMicros = instant.getNano() / NANOSECONDS_PER_MICROSECOND;
        return LongTimestampWithTimeZone.fromEpochSecondsAndFraction(instant.getEpochSecond(), fractionMicros * PICOSECONDS_PER_MICROSECOND, UTC_KEY);
    }

    @Override
    public Optional<Long> getNullCount(String columnName)
    {
        return getStat(columnName, nullCount).map(o -> Long.valueOf(o.toString()));
    }

    @Override
    public Optional<Long> getNullCount(DeltaLakeColumnHandle columnHandle)
    {
        return getStat(columnHandle, nullCount).map(o -> Long.valueOf(o.toString()));
    }

    private Optional<Object> getStat(String columnName, Optional<Map<CanonicalColumnName, Object>> stats)
    {
        if (stats.isEmpty()) {
            return Optional.empty();
        }
        CanonicalColumnName canonicalColumnName = new CanonicalColumnName(columnName);
        Object contents = stats.get().get(canonicalColumnName);
        if (contents == null) {
            return Optional.empty();
        }
        if (contents instanceof List || contents instanceof Map) {
            log.debug("Skipping statistics value for column with complex value type: %s", columnName);
            return Optional.empty();
        }
        return Optional.of(contents);
    }

    private Optional<Object> getStat(DeltaLakeColumnHandle columnHandle, Optional<Map<CanonicalColumnName, Object>> stats)
    {
        if (stats.isEmpty()) {
            return Optional.empty();
        }
        Object contents = stats.get().get(new CanonicalColumnName(columnHandle.basePhysicalColumnName()));
        return DeltaLakeFileStatistics.getNestedValue(contents, columnHandle)
                .filter(value -> !(value instanceof List || value instanceof Map));
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        long totalSize = INSTANCE_SIZE;
        if (minValues.isPresent()) {
            totalSize += estimatedSizeOf(minValues.get(), CanonicalColumnName::getRetainedSize, DeltaLakeJsonFileStatistics::sizeOfMinMaxStatsEntry);
        }
        if (maxValues.isPresent()) {
            totalSize += estimatedSizeOf(maxValues.get(), CanonicalColumnName::getRetainedSize, DeltaLakeJsonFileStatistics::sizeOfMinMaxStatsEntry);
        }
        if (nullCount.isPresent()) {
            totalSize += estimatedSizeOf(nullCount.get(), CanonicalColumnName::getRetainedSize, _ -> SizeOf.sizeOfLongArray(1));
        }
        return totalSize;
    }

    private static long sizeOfMinMaxStatsEntry(Object value)
    {
        if (value instanceof Map<?, ?> fields) {
            // A struct column keeps the bounds of its fields in a nested map
            return estimatedSizeOf(fields, key -> estimatedSizeOf((String) key), DeltaLakeJsonFileStatistics::sizeOfMinMaxStatsEntry);
        }
        if (!(value instanceof BigDecimal decimal)) {
            return SizeOf.sizeOfObjectArray(1);
        }

        int precision = decimal.precision();
        long size = BIG_DECIMAL_INSTANCE_SIZE;
        // The JSON parser keeps a BigInteger for a number written with 19 or more digits, counting the zero before the point of a fraction
        if (max(precision, decimal.scale() + 1) > MAX_SHORT_PRECISION) {
            size += BIG_INTEGER_INSTANCE_SIZE + sizeOfIntArray((decimal.unscaledValue().bitLength() + Integer.SIZE - 1) / Integer.SIZE);
        }
        // String.valueOf caches the string form on the decimal: one byte per digit, plus room for a sign, a point, leading zeros or an exponent
        size += STRING_INSTANCE_SIZE + sizeOfByteArray(precision + 8);
        return size;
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
        DeltaLakeJsonFileStatistics that = (DeltaLakeJsonFileStatistics) o;
        return Objects.equals(numRecords, that.numRecords) &&
                Objects.equals(minValues, that.minValues) &&
                Objects.equals(maxValues, that.maxValues) &&
                Objects.equals(nullCount, that.nullCount) &&
                Objects.equals(tightBounds, that.tightBounds);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(numRecords, minValues, maxValues, nullCount, tightBounds);
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("numRecords", numRecords)
                .add("minValues", minValues)
                .add("maxValues", maxValues)
                .add("nullCount", nullCount)
                .add("tightBounds", tightBounds)
                .toString();
    }

    // Spark writes decimal statistics as JSON numbers, which lose digits when parsed as double
    private static class StatisticsNumberDeserializer
            extends StdDeserializer<Number>
    {
        public StatisticsNumberDeserializer()
        {
            super(Number.class);
        }

        @Override
        public Number deserialize(JsonParser parser, DeserializationContext context)
        {
            if (parser.currentToken() != VALUE_NUMBER_FLOAT) {
                return parser.getNumberValue();
            }
            BigDecimal value = parser.getDecimalValue();
            if (value.scale() > MAX_PRECISION || value.scale() < -MAX_PRECISION) {
                // No decimal column, whose precision is at most 38, writes a bound with a scale outside ±38, so read it as a double as before
                return parser.getDoubleValue();
            }
            if (value.signum() == 0) {
                // Keep the sign of a negative zero double or real bound, which BigDecimal cannot represent
                return parser.getDoubleValue();
            }
            return value;
        }
    }
}
