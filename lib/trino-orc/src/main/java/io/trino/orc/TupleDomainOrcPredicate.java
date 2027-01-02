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
package io.trino.orc;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.trino.orc.metadata.ColumnMetadata;
import io.trino.orc.metadata.OrcColumnId;
import io.trino.orc.metadata.statistics.BloomFilter;
import io.trino.orc.metadata.statistics.BooleanStatistics;
import io.trino.orc.metadata.statistics.ColumnStatistics;
import io.trino.orc.metadata.statistics.RangeStatistics;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.FloatingPointValueSet;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.Timestamps;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.function.Function;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SliceUtf8.countCodePoints;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.Decimals.rescale;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeUtils.isFloatingPointNaN;
import static io.trino.spi.type.Varchars.truncateToLength;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.util.Objects.requireNonNull;

public class TupleDomainOrcPredicate
        implements OrcPredicate
{
    private final List<ColumnDomain> columnDomains;
    private final boolean orcBloomFiltersEnabled;

    public static TupleDomainOrcPredicateBuilder builder()
    {
        return new TupleDomainOrcPredicateBuilder();
    }

    private TupleDomainOrcPredicate(List<ColumnDomain> columnDomains, boolean orcBloomFiltersEnabled)
    {
        this.columnDomains = ImmutableList.copyOf(requireNonNull(columnDomains, "columnDomains is null"));
        this.orcBloomFiltersEnabled = orcBloomFiltersEnabled;
    }

    Set<OrcColumnId> getPredicateColumns()
    {
        ImmutableSet.Builder<OrcColumnId> columns = ImmutableSet.builderWithExpectedSize(columnDomains.size());
        for (ColumnDomain column : columnDomains) {
            if (!column.domain().isAll()) {
                columns.add(column.columnId());
            }
        }
        return columns.build();
    }

    Set<OrcColumnId> getBloomFilterColumns()
    {
        if (!orcBloomFiltersEnabled) {
            return ImmutableSet.of();
        }
        ImmutableSet.Builder<OrcColumnId> columns = ImmutableSet.builder();
        for (ColumnDomain column : columnDomains) {
            if (column.discreteValues().isPresent()) {
                columns.add(column.columnId());
            }
        }
        return columns.build();
    }

    @Override
    public boolean matches(long numberOfRows, ColumnMetadata<ColumnStatistics> allColumnStatistics)
    {
        for (ColumnDomain column : columnDomains) {
            ColumnStatistics columnStatistics = allColumnStatistics.get(column.columnId());
            if (columnStatistics == null) {
                // no statistics for this column, so we can't exclude this section
                continue;
            }

            if (!columnOverlaps(column.domain(), column.discreteValues(), numberOfRows, columnStatistics)) {
                return false;
            }
        }

        // this section was not excluded
        return true;
    }

    private boolean columnOverlaps(Domain predicateDomain, Optional<Collection<Object>> discreteValues, long numberOfRows, ColumnStatistics columnStatistics)
    {
        Domain stripeDomain = getDomain(predicateDomain.getType(), numberOfRows, columnStatistics);
        if (!stripeDomain.overlaps(predicateDomain)) {
            // there is no overlap between the predicate and this column
            return false;
        }

        // if bloom filters are not enabled, we cannot restrict the range overlap
        if (!orcBloomFiltersEnabled) {
            return true;
        }

        // if there an overlap in null values, the bloom filter cannot eliminate the overlap
        if (predicateDomain.isNullAllowed() && stripeDomain.isNullAllowed()) {
            return true;
        }

        if (discreteValues.isEmpty()) {
            // values are not discrete, so we can't exclude this section
            return true;
        }

        BloomFilter bloomFilter = columnStatistics.getBloomFilter();
        if (bloomFilter == null) {
            // no bloom filter so we can't exclude this section
            return true;
        }

        // The reader cuts a value longer than a bounded varchar to its length, but the bloom filter holds the stored value.
        // A cut value has exactly the bounded length, so a predicate value of that length may match a value that is not in the filter.
        if (stripeDomain.getType() instanceof VarcharType varcharType && !varcharType.isUnbounded() &&
                discreteValues.get().stream().anyMatch(value -> countCodePoints((Slice) value) >= varcharType.getBoundedLength())) {
            return true;
        }

        // if none of the discrete predicate values are found in the bloom filter, there is no overlap and the section should be skipped
        BiPredicate<BloomFilter, Object> test = bloomFilterTest(predicateDomain.getType()).orElseThrow();
        return discreteValues.get().stream().anyMatch(value -> test.test(bloomFilter, value));
    }

    // checks whether a value part of the effective predicate is likely to be part of this bloom filter
    @VisibleForTesting
    public static boolean checkInBloomFilter(BloomFilter bloomFilter, Object predicateValue, Type sqlType)
    {
        // Different NaN payloads have the same Trino membership but may hash differently.
        if (isFloatingPointNaN(sqlType, predicateValue)) {
            return true;
        }

        return bloomFilterTest(sqlType).orElse((_, _) -> true).test(bloomFilter, predicateValue);
    }

    private static Optional<BiPredicate<BloomFilter, Object>> bloomFilterTest(Type sqlType)
    {
        if (sqlType == TINYINT || sqlType == SMALLINT || sqlType == INTEGER || sqlType == BIGINT || sqlType == DATE) {
            return Optional.of((bloomFilter, predicateValue) -> bloomFilter.testLong(((Number) predicateValue).longValue()));
        }

        if (sqlType == DOUBLE) {
            return Optional.of((bloomFilter, predicateValue) -> {
                double value = (double) predicateValue;
                if (value == 0) {
                    // 0.0 and -0.0 are equal but hash differently
                    return bloomFilter.testDouble(0.0) || bloomFilter.testDouble(-0.0);
                }
                return bloomFilter.testDouble(value);
            });
        }

        if (sqlType == REAL) {
            return Optional.of((bloomFilter, predicateValue) -> {
                float value = intBitsToFloat(((Number) predicateValue).intValue());
                if (value == 0) {
                    // 0.0 and -0.0 are equal but hash differently
                    return bloomFilter.testFloat(0.0f) || bloomFilter.testFloat(-0.0f);
                }
                return bloomFilter.testFloat(value);
            });
        }

        if (sqlType instanceof VarcharType || sqlType instanceof VarbinaryType) {
            return Optional.of((bloomFilter, predicateValue) -> bloomFilter.testSlice(((Slice) predicateValue)));
        }

        // Bloom filters for timestamps are truncated to millis
        if (sqlType.equals(TIMESTAMP_MILLIS) || sqlType.equals(TIMESTAMP_MICROS)) {
            return Optional.of((bloomFilter, predicateValue) -> {
                long epochMicros = ((Number) predicateValue).longValue();
                long epochMillis = floorDiv(epochMicros, MICROSECONDS_PER_MILLISECOND);
                boolean onMillisecondBoundary = floorMod(epochMicros, MICROSECONDS_PER_MILLISECOND) == 0;
                return testMillisOrPreviousOnBoundary(bloomFilter, epochMillis, onMillisecondBoundary);
            });
        }
        if (sqlType.equals(TIMESTAMP_NANOS)) {
            return Optional.of((bloomFilter, predicateValue) -> bloomFilter.testLong(floorDiv(((LongTimestamp) predicateValue).getEpochMicros(), MICROSECONDS_PER_MILLISECOND)));
        }
        if (sqlType.equals(TIMESTAMP_TZ_MILLIS)) {
            return Optional.of((bloomFilter, predicateValue) -> testMillisOrPreviousOnBoundary(bloomFilter, unpackMillisUtc(((Number) predicateValue).longValue()), true));
        }
        if (sqlType.equals(TIMESTAMP_TZ_MICROS)) {
            return Optional.of((bloomFilter, predicateValue) -> {
                LongTimestampWithTimeZone timestamp = (LongTimestampWithTimeZone) predicateValue;
                return testMillisOrPreviousOnBoundary(bloomFilter, timestamp.getEpochMillis(), timestamp.getPicosOfMilli() == 0);
            });
        }
        if (sqlType.equals(TIMESTAMP_TZ_NANOS)) {
            return Optional.of((bloomFilter, predicateValue) -> bloomFilter.testLong(((LongTimestampWithTimeZone) predicateValue).getEpochMillis()));
        }

        // todo support DECIMAL, and CHAR
        return Optional.empty();
    }

    // Reads below nanosecond precision round half up, so a value on a millisecond boundary may be stored under the previous millisecond
    private static boolean testMillisOrPreviousOnBoundary(BloomFilter bloomFilter, long epochMillis, boolean onMillisecondBoundary)
    {
        if (bloomFilter.testLong(epochMillis)) {
            return true;
        }
        return onMillisecondBoundary && bloomFilter.testLong(epochMillis - 1);
    }

    @VisibleForTesting
    public static Domain getDomain(Type type, long rowCount, ColumnStatistics columnStatistics)
    {
        if (rowCount == 0) {
            return Domain.none(type);
        }

        if (columnStatistics == null) {
            return Domain.all(type);
        }

        if (columnStatistics.hasNumberOfValues() && columnStatistics.getNumberOfValues() == 0) {
            return Domain.onlyNull(type);
        }

        boolean hasNullValue = columnStatistics.getNumberOfValues() != rowCount;

        if (type instanceof TimeType && columnStatistics.getIntegerStatistics() != null) {
            // This is the representation of TIME used by Iceberg
            return createDomain(type, hasNullValue, columnStatistics.getIntegerStatistics(), value -> ((long) value) * Timestamps.PICOSECONDS_PER_MICROSECOND);
        }
        if (type.getJavaType() == boolean.class && columnStatistics.getBooleanStatistics() != null) {
            BooleanStatistics booleanStatistics = columnStatistics.getBooleanStatistics();

            boolean hasTrueValues = (booleanStatistics.getTrueValueCount() != 0);
            boolean hasFalseValues = (columnStatistics.getNumberOfValues() != booleanStatistics.getTrueValueCount());
            if (hasTrueValues && hasFalseValues) {
                return Domain.all(BOOLEAN);
            }
            if (hasTrueValues) {
                return Domain.create(ValueSet.of(BOOLEAN, true), hasNullValue);
            }
            if (hasFalseValues) {
                return Domain.create(ValueSet.of(BOOLEAN, false), hasNullValue);
            }
        }
        else if (type instanceof DecimalType decimalType && decimalType.isShort() && columnStatistics.getDecimalStatistics() != null) {
            return createDomain(type, hasNullValue, columnStatistics.getDecimalStatistics(), value -> rescale(value, decimalType).unscaledValue().longValue());
        }
        else if (type instanceof DecimalType decimalType && !decimalType.isShort() && columnStatistics.getDecimalStatistics() != null) {
            return createDomain(type, hasNullValue, columnStatistics.getDecimalStatistics(), value -> Int128.valueOf(rescale(value, decimalType).unscaledValue()));
        }
        else if (type instanceof CharType && columnStatistics.getStringStatistics() != null) {
            return Domain.create(ValueSet.all(type), hasNullValue);
        }
        else if (type instanceof VarcharType varcharType && columnStatistics.getStringStatistics() != null) {
            // The reader cuts a value longer than a bounded varchar to its length, while the statistics describe the stored value.
            // Cutting the minimum the same way keeps it below every value the reader returns. The maximum is kept, as a cut value
            // never sorts above the value it was cut from.
            return createDomain(type, hasNullValue, columnStatistics.getStringStatistics(), min -> truncateToLength(min, varcharType), Function.identity());
        }
        else if (type instanceof DateType && columnStatistics.getDateStatistics() != null) {
            return createDomain(type, hasNullValue, columnStatistics.getDateStatistics(), value -> (long) value);
        }
        else if ((type.equals(TIMESTAMP_MILLIS) || type.equals(TIMESTAMP_MICROS)) && columnStatistics.getTimestampStatistics() != null) {
            // ORC timestamp statistics are truncated to millisecond precision, regardless of the precision of the actual data column.
            // Since that can cause some column values to fall outside the stats range, here we are creating a tuple domain predicate
            // that ensures inclusion of all values.  Note that we are adding a full millisecond to account for the fact that Trino rounds
            // timestamps. For example, the stats for timestamp 2020-09-22 12:34:56.678910 are truncated to 2020-09-22 12:34:56.678.
            // If Trino is using millisecond precision, the timestamp gets rounded to the next millisecond (2020-09-22 12:34:56.679), so the
            // upper bound of the domain we create must be adjusted accordingly, to includes the rounded timestamp.
            return createDomain(
                    type,
                    hasNullValue,
                    columnStatistics.getTimestampStatistics(),
                    min -> min * MICROSECONDS_PER_MILLISECOND,
                    max -> (max + 1) * MICROSECONDS_PER_MILLISECOND);
        }
        else if (type.equals(TIMESTAMP_NANOS) && columnStatistics.getTimestampStatistics() != null) {
            return createDomain(
                    type,
                    hasNullValue,
                    columnStatistics.getTimestampStatistics(),
                    min -> new LongTimestamp(min * MICROSECONDS_PER_MILLISECOND, 0),
                    max -> new LongTimestamp((max + 1) * MICROSECONDS_PER_MILLISECOND, 0));
        }
        else if (type.equals(TIMESTAMP_TZ_MILLIS) && columnStatistics.getTimestampStatistics() != null) {
            return createDomain(type, hasNullValue, columnStatistics.getTimestampStatistics(), value -> packDateTimeWithZone(value, UTC_KEY));
        }
        else if (type.equals(TIMESTAMP_TZ_MICROS) && (columnStatistics.getTimestampStatistics() != null)) {
            return createDomain(
                    type,
                    hasNullValue,
                    columnStatistics.getTimestampStatistics(),
                    min -> LongTimestampWithTimeZone.fromEpochMillisAndFraction(min, 0, UTC_KEY),
                    max -> LongTimestampWithTimeZone.fromEpochMillisAndFraction(max, 999_000_000, UTC_KEY));
        }
        else if (type.equals(TIMESTAMP_TZ_NANOS) && columnStatistics.getTimestampStatistics() != null) {
            return createDomain(
                    type,
                    hasNullValue,
                    columnStatistics.getTimestampStatistics(),
                    min -> LongTimestampWithTimeZone.fromEpochMillisAndFraction(min, 0, UTC_KEY),
                    max -> LongTimestampWithTimeZone.fromEpochMillisAndFraction(max, 999_999_000, UTC_KEY));
        }
        else if (type.getJavaType() == long.class && columnStatistics.getIntegerStatistics() != null) {
            return createDomain(type, hasNullValue, columnStatistics.getIntegerStatistics());
        }
        else if (type.getJavaType() == double.class && columnStatistics.getDoubleStatistics() != null) {
            Domain ordered = createDomain(type, hasNullValue, columnStatistics.getDoubleStatistics());
            return Domain.create(new FloatingPointValueSet(((FloatingPointValueSet) ordered.getValues()).getOrderedValues(), true), hasNullValue);
        }
        else if (REAL.equals(type) && columnStatistics.getDoubleStatistics() != null) {
            Domain ordered = createDomain(type, hasNullValue, columnStatistics.getDoubleStatistics(), value -> (long) floatToRawIntBits(value.floatValue()));
            return Domain.create(new FloatingPointValueSet(((FloatingPointValueSet) ordered.getValues()).getOrderedValues(), true), hasNullValue);
        }
        return Domain.create(ValueSet.all(type), hasNullValue);
    }

    private static <T extends Comparable<T>> Domain createDomain(Type type, boolean hasNullValue, RangeStatistics<T> rangeStatistics)
    {
        return createDomain(type, hasNullValue, rangeStatistics, Function.identity());
    }

    private static <F, T extends Comparable<T>> Domain createDomain(Type type, boolean hasNullValue, RangeStatistics<F> rangeStatistics, Function<F, T> function)
    {
        return createDomain(type, hasNullValue, rangeStatistics, function, function);
    }

    private static <F, T extends Comparable<T>> Domain createDomain(Type type, boolean hasNullValue, RangeStatistics<F> rangeStatistics, Function<F, T> minFunction, Function<F, T> maxFunction)
    {
        F min = rangeStatistics.getMin();
        F max = rangeStatistics.getMax();

        if (min != null && max != null) {
            return Domain.create(ValueSet.ofRanges(Range.range(type, minFunction.apply(min), true, maxFunction.apply(max), true)), hasNullValue);
        }
        if (max != null) {
            return Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(type, maxFunction.apply(max))), hasNullValue);
        }
        if (min != null) {
            return Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(type, minFunction.apply(min))), hasNullValue);
        }
        return Domain.create(ValueSet.all(type), hasNullValue);
    }

    public static class TupleDomainOrcPredicateBuilder
    {
        private final List<AddedColumn> columns = new ArrayList<>();
        private boolean bloomFiltersEnabled;
        private int domainCompactionThreshold;

        public TupleDomainOrcPredicateBuilder addColumn(OrcColumnId columnId, Domain domain)
        {
            columns.add(new AddedColumn(columnId, domain));
            return this;
        }

        public TupleDomainOrcPredicateBuilder setBloomFiltersEnabled(boolean bloomFiltersEnabled)
        {
            this.bloomFiltersEnabled = bloomFiltersEnabled;
            return this;
        }

        public TupleDomainOrcPredicateBuilder setDomainCompactionThreshold(int domainCompactionThreshold)
        {
            this.domainCompactionThreshold = domainCompactionThreshold;
            return this;
        }

        public TupleDomainOrcPredicate build()
        {
            List<ColumnDomain> columnDomains = columns.stream()
                    .map(column -> new ColumnDomain(column.columnId(), column.domain(), extractDiscreteValues(column.domain().getValues())))
                    .collect(toImmutableList());
            return new TupleDomainOrcPredicate(columnDomains, bloomFiltersEnabled);
        }

        private Optional<Collection<Object>> extractDiscreteValues(ValueSet valueSet)
        {
            if (!bloomFiltersEnabled || valueSet.isNone() || valueSet.isAll() || bloomFilterTest(valueSet.getType()).isEmpty()) {
                return Optional.empty();
            }

            // NaN payloads may hash differently, so a Bloom filter cannot exclude these values.
            if (valueSet instanceof FloatingPointValueSet floatingPoint && floatingPoint.isNaNAllowed()) {
                return Optional.empty();
            }

            if (!valueSet.isDiscreteSet()) {
                return valueSet.tryExpandRanges(domainCompactionThreshold);
            }

            return Optional.of(valueSet.getDiscreteSet());
        }
    }

    private record AddedColumn(OrcColumnId columnId, Domain domain)
    {
        private AddedColumn
        {
            requireNonNull(columnId, "columnId is null");
            requireNonNull(domain, "domain is null");
        }
    }

    private record ColumnDomain(OrcColumnId columnId, Domain domain, Optional<Collection<Object>> discreteValues)
    {
        private ColumnDomain
        {
            requireNonNull(columnId, "columnId is null");
            requireNonNull(domain, "domain is null");
            requireNonNull(discreteValues, "discreteValues is null");
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("columnId", columnId)
                    .add("domain", domain)
                    .toString();
        }
    }
}
