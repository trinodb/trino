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
package io.trino.parquet.predicate;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.VerifyException;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.parquet.BloomFilterStore;
import io.trino.parquet.DictionaryPage;
import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.dictionary.Dictionary;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.metadata.PrunedBlockMetadata;
import io.trino.plugin.base.type.DecodedTimestamp;
import io.trino.plugin.base.type.TrinoTimestampEncoder;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.FloatingPointValueSet;
import io.trino.spi.predicate.SortedRangeSet;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.DecimalConversions;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.UuidType;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.column.values.bloomfilter.BloomFilter;
import org.apache.parquet.filter2.predicate.FilterApi;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.filter2.predicate.Operators;
import org.apache.parquet.filter2.predicate.UserDefinedPredicate;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.internal.column.columnindex.ColumnIndex;
import org.apache.parquet.internal.filter2.columnindex.ColumnIndexStore;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType;
import org.joda.time.DateTimeZone;

import java.io.Serializable;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.math.LongMath.saturatedMultiply;
import static io.trino.parquet.ParquetMetadataConverter.isMinMaxStatsSupported;
import static io.trino.parquet.ParquetTimestampUtils.decodeInt64Timestamp;
import static io.trino.parquet.ParquetTimestampUtils.decodeInt96Timestamp;
import static io.trino.parquet.ParquetTypeUtils.getShortDecimalValue;
import static io.trino.parquet.predicate.PredicateUtils.isStatisticsOverflow;
import static io.trino.parquet.reader.ColumnReaderFactory.isDecimalRescaled;
import static io.trino.parquet.reader.ColumnReaderFactory.isIntegerAnnotationAndPrimitive;
import static io.trino.plugin.base.type.TrinoTimestampEncoderFactory.createTimestampEncoder;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.Decimals.longTenToNth;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.LongTimestampWithTimeZone.fromEpochMillisAndFraction;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.MILLISECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeUtils.isFloatingPointNaN;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.util.Objects.requireNonNull;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT96;

public class TupleDomainParquetPredicate
{
    private final TupleDomain<ColumnDescriptor> effectivePredicate;
    private final List<GuardedDomain> guardedDomains;
    private final List<ColumnDescriptor> columns;
    private final DateTimeZone timeZone;

    public TupleDomainParquetPredicate(TupleDomain<ColumnDescriptor> effectivePredicate, List<ColumnDescriptor> columns, DateTimeZone timeZone)
    {
        this(effectivePredicate, ImmutableList.of(), columns, timeZone);
    }

    /**
     * @param guardedDomains the domains that hold only for some row groups. If there are any, the methods that evaluate the predicate
     *         throw {@link IllegalStateException}, and must be called on the result of {@link #forRowGroup} instead.
     */
    public TupleDomainParquetPredicate(TupleDomain<ColumnDescriptor> effectivePredicate, List<GuardedDomain> guardedDomains, List<ColumnDescriptor> columns, DateTimeZone timeZone)
    {
        this.effectivePredicate = requireNonNull(effectivePredicate, "effectivePredicate is null");
        this.guardedDomains = ImmutableList.copyOf(requireNonNull(guardedDomains, "guardedDomains is null"));
        this.columns = ImmutableList.copyOf(requireNonNull(columns, "columns is null"));
        this.timeZone = requireNonNull(timeZone, "timeZone is null");
    }

    /**
     * Returns the predicates for one row group. This is the same list if no predicate has guarded domains.
     */
    public static List<TupleDomainParquetPredicate> forRowGroup(List<TupleDomainParquetPredicate> predicates, PrunedBlockMetadata rowGroup)
            throws ParquetCorruptionException
    {
        if (predicates.stream().noneMatch(TupleDomainParquetPredicate::hasGuardedDomains)) {
            return predicates;
        }
        ImmutableList.Builder<TupleDomainParquetPredicate> rowGroupPredicates = ImmutableList.builderWithExpectedSize(predicates.size());
        for (TupleDomainParquetPredicate predicate : predicates) {
            rowGroupPredicates.add(predicate.forRowGroup(rowGroup));
        }
        return rowGroupPredicates.build();
    }

    /**
     * Returns the predicate for one row group, which includes the guarded domains that apply to it. A predicate with guarded domains
     * cannot be evaluated before this.
     */
    public TupleDomainParquetPredicate forRowGroup(PrunedBlockMetadata rowGroup)
            throws ParquetCorruptionException
    {
        if (guardedDomains.isEmpty()) {
            return this;
        }
        ImmutableList.Builder<TupleDomain<ColumnDescriptor>> tupleDomains = ImmutableList.<TupleDomain<ColumnDescriptor>>builder()
                .add(effectivePredicate);
        for (GuardedDomain guardedDomain : guardedDomains) {
            if (guardedDomain.appliesTo(rowGroup)) {
                tupleDomains.add(TupleDomain.withColumnDomains(ImmutableMap.of(guardedDomain.column(), guardedDomain.domain())));
            }
        }
        return new TupleDomainParquetPredicate(TupleDomain.intersect(tupleDomains.build()), columns, timeZone);
    }

    public boolean hasGuardedDomains()
    {
        return !guardedDomains.isEmpty();
    }

    TupleDomain<ColumnDescriptor> getEffectivePredicate()
    {
        checkState(guardedDomains.isEmpty(), "Guarded domains must be checked for a row group first");
        return effectivePredicate;
    }

    /**
     * Should the Parquet Reader process a file section with the specified statistics,
     * and if it should, then return the columns are candidates for further inspection of more
     * granular statistics from column index and dictionary.
     *
     * @param valueCounts the number of values for a column in the segment; this can be used with
     *         Statistics to determine if a column is only null
     * @param statistics column statistics
     * @param id Parquet file name
     * @return Optional.empty() if statistics were sufficient to eliminate the file section.
     *         Otherwise, a list of columns for which page-level indices and dictionary could be consulted
     *         to potentially eliminate the file section. An optional with empty list is returned if there is
     *         going to be no benefit in looking at column index or dictionary for any column.
     */
    public Optional<List<ColumnDescriptor>> getIndexLookupCandidates(
            Map<ColumnDescriptor, Long> valueCounts,
            Map<ColumnDescriptor, Statistics<?>> statistics,
            ParquetDataSourceId id)
            throws ParquetCorruptionException
    {
        if (getEffectivePredicate().isNone()) {
            return Optional.empty();
        }
        Map<ColumnDescriptor, Domain> effectivePredicateDomains = getEffectivePredicate().getDomains()
                .orElseThrow(() -> new IllegalStateException("Effective predicate other than none should have domains"));

        ImmutableList.Builder<ColumnDescriptor> candidateColumns = ImmutableList.builder();
        for (ColumnDescriptor column : columns) {
            Domain effectivePredicateDomain = effectivePredicateDomains.get(column);
            if (effectivePredicateDomain == null) {
                continue;
            }

            Statistics<?> columnStatistics = statistics.get(column);
            if (columnStatistics == null || columnStatistics.isEmpty()) {
                // no stats for column
                candidateColumns.add(column);
                continue;
            }

            Long columnValueCount = valueCounts.get(column);
            if (columnValueCount == null) {
                throw new IllegalArgumentException(format("Missing columnValueCount for column %s in %s", column, id));
            }
            Domain domain = getDomain(
                    column,
                    effectivePredicateDomain.getType(),
                    columnValueCount,
                    columnStatistics,
                    id,
                    timeZone);
            if (!effectivePredicateDomain.overlaps(domain)) {
                return Optional.empty();
            }
            // If the predicate domain on a column includes the entire domain from column row-group statistics,
            // then more granular statistics from page stats or dictionary for this column will not help to eliminate the row-group.
            if (!effectivePredicateDomain.contains(domain)) {
                candidateColumns.add(column);
            }
        }
        return Optional.of(candidateColumns.build());
    }

    /**
     * Should the Parquet Reader process a file section with the specified dictionary based on that
     * single dictionary. This is safe to check repeatedly to avoid loading more parquet dictionaries
     * if the section can already be eliminated.
     *
     * @param dictionary The single column dictionary
     */
    public boolean matches(DictionaryDescriptor dictionary)
    {
        requireNonNull(dictionary, "dictionary is null");
        if (getEffectivePredicate().isNone()) {
            return false;
        }
        Map<ColumnDescriptor, Domain> effectivePredicateDomains = getEffectivePredicate().getDomains()
                .orElseThrow(() -> new IllegalStateException("Effective predicate other than none should have domains"));

        Domain effectivePredicateDomain = effectivePredicateDomains.get(dictionary.getColumnDescriptor());

        return effectivePredicateDomain == null || effectivePredicateMatches(effectivePredicateDomain, dictionary);
    }

    /**
     * Should the Parquet Reader process a file section with the specified statistics.
     *
     * @param valueCounts the number of values for a column in the segment; this can be used with
     *         Statistics to determine if a column is only null
     * @param columnIndexStore column index (statistics) store
     * @param id Parquet file name
     */
    public boolean matches(Map<ColumnDescriptor, Long> valueCounts, ColumnIndexStore columnIndexStore, ParquetDataSourceId id)
            throws ParquetCorruptionException
    {
        requireNonNull(columnIndexStore, "columnIndexStore is null");
        if (getEffectivePredicate().isNone()) {
            return false;
        }

        Map<ColumnDescriptor, Domain> effectivePredicateDomains = getEffectivePredicate().getDomains()
                .orElseThrow(() -> new IllegalStateException("Effective predicate other than none should have domains"));

        for (ColumnDescriptor column : columns) {
            Domain effectivePredicateDomain = effectivePredicateDomains.get(column);
            if (effectivePredicateDomain == null) {
                continue;
            }

            // ParquetMetadataConverter#fromParquetColumnIndex returns null if the parquet primitive type does not support min/max stats
            if (!isMinMaxStatsSupported(column.getPrimitiveType())) {
                continue;
            }
            ColumnIndex columnIndex = columnIndexStore.getColumnIndex(ColumnPath.get(column.getPath()));
            if (columnIndex == null) {
                continue;
            }

            Long columnValueCount = valueCounts.get(column);
            if (columnValueCount == null) {
                throw new IllegalArgumentException(format("Missing columnValueCount for column %s in %s", column, id));
            }
            Domain domain = getDomain(effectivePredicateDomain.getType(), columnValueCount, columnIndex, id, column, timeZone);
            if (!effectivePredicateDomain.overlaps(domain)) {
                return false;
            }
        }

        return true;
    }

    /**
     * Should the Parquet Reader process a file section with the specified bloomfilter Store
     *
     * @param bloomFilterStore bloomfilter Store
     */
    public boolean matches(BloomFilterStore bloomFilterStore, int domainCompactionThreshold)
    {
        requireNonNull(bloomFilterStore, "bloomFilterStore is null");

        if (getEffectivePredicate().isNone()) {
            return false;
        }
        Map<ColumnDescriptor, Domain> effectivePredicateDomains = getEffectivePredicate().getDomains()
                .orElseThrow(() -> new IllegalStateException("Effective predicate other than none should have domains"));

        for (ColumnDescriptor column : columns) {
            Domain effectivePredicateDomain = effectivePredicateDomains.get(column);

            // the bloom filter bitset contains only non-null values so isn't helpful
            if (effectivePredicateDomain == null || effectivePredicateDomain.isNullAllowed()) {
                continue;
            }

            // NaN payloads may hash differently, so the bloom filter cannot eliminate this overlap.
            if (effectivePredicateDomain.getValues() instanceof FloatingPointValueSet floatingPoint && floatingPoint.isNaNAllowed()) {
                continue;
            }

            // the filter holds hashes of the stored values, so only a lookup hashing the same bytes can rule a value out
            if (!isBloomFilterSupported(effectivePredicateDomain.getType(), column.getPrimitiveType())) {
                continue;
            }

            Optional<Collection<Object>> discreteValues = extractDiscreteValues(domainCompactionThreshold, effectivePredicateDomain.getValues());
            // values are not discrete, so bloom filter isn't helpful
            if (discreteValues.isEmpty()) {
                continue;
            }

            Optional<BloomFilter> bloomFilterOptional = bloomFilterStore.getBloomFilter(ColumnPath.get(column.getPath()));
            if (bloomFilterOptional.isEmpty()) {
                continue;
            }
            BloomFilter bloomFilter = bloomFilterOptional.get();
            if (discreteValues.get().stream().noneMatch(value -> checkInBloomFilter(bloomFilter, value, effectivePredicateDomain.getType()))) {
                return false;
            }
        }
        return true;
    }

    public static Optional<FilterPredicate> toParquetFilter(List<TupleDomainParquetPredicate> disjuncts, Set<ColumnPath> projectedPaths)
    {
        FilterPredicate filter = null;
        for (TupleDomainParquetPredicate disjunct : disjuncts) {
            if (disjunct.getEffectivePredicate().isNone()) {
                continue;
            }
            FilterPredicate clause = disjunct.convertToParquetFilter(projectedPaths);
            if (clause == null) {
                // An unconstrained disjunct can match any page.
                return Optional.empty();
            }
            filter = (filter == null) ? clause : FilterApi.or(filter, clause);
        }
        return Optional.ofNullable(filter);
    }

    private boolean effectivePredicateMatches(Domain effectivePredicateDomain, DictionaryDescriptor dictionary)
    {
        return effectivePredicateDomain.overlaps(getDomain(effectivePredicateDomain.getType(), dictionary, timeZone));
    }

    public static Domain getDomain(
            ColumnDescriptor column,
            Type type,
            long columnValuesCount,
            Statistics<?> statistics,
            ParquetDataSourceId id,
            DateTimeZone timeZone)
            throws ParquetCorruptionException
    {
        if (statistics == null || statistics.isEmpty()) {
            return Domain.all(type);
        }

        if (statistics.isNumNullsSet() && statistics.getNumNulls() == columnValuesCount) {
            return Domain.onlyNull(type);
        }

        boolean hasNullValue = !statistics.isNumNullsSet() || statistics.getNumNulls() != 0L;

        if (!statistics.hasNonNullValue() || statistics.genericGetMin() == null || statistics.genericGetMax() == null) {
            return Domain.create(ValueSet.all(type), hasNullValue);
        }

        try {
            Object min = statistics.genericGetMin();
            Object max = statistics.genericGetMax();
            return getDomain(
                    column,
                    type,
                    ImmutableList.of(min instanceof Binary minValue ? Slices.wrappedBuffer(minValue.getBytes()) : min),
                    ImmutableList.of(max instanceof Binary maxValue ? Slices.wrappedBuffer(maxValue.getBytes()) : max),
                    hasNullValue,
                    timeZone);
        }
        catch (Exception e) {
            throw corruptionException(column.toString(), id, statistics, e);
        }
    }

    /**
     * Get a domain for the ranges defined by each pair of elements from {@code minimums} and {@code maximums}.
     * Both arrays must have the same length.
     */
    private static Domain getDomain(
            ColumnDescriptor column,
            Type type,
            List<Object> minimums,
            List<Object> maximums,
            boolean hasNullValue,
            DateTimeZone timeZone)
    {
        checkArgument(minimums.size() == maximums.size(), "Expected minimums and maximums to have the same size");

        // The bounds of an unsigned integer follow unsigned order, but the reader returns the stored bits as a signed value,
        // so bounds on both sides of the sign bit arrive as a non-negative minimum and a negative maximum.
        // TODO https://github.com/trinodb/trino/issues/31908 these bounds must change if the reader returns unsigned values
        boolean unsignedInteger = column.getPrimitiveType().getLogicalTypeAnnotation() instanceof IntLogicalTypeAnnotation annotation && !annotation.isSigned();

        if (type.equals(BOOLEAN)) {
            boolean hasTrueValues = minimums.stream().anyMatch(value -> (boolean) value) || maximums.stream().anyMatch(value -> (boolean) value);
            boolean hasFalseValues = minimums.stream().anyMatch(value -> !(boolean) value) || maximums.stream().anyMatch(value -> !(boolean) value);
            if (hasTrueValues && hasFalseValues) {
                return Domain.all(type);
            }
            if (hasTrueValues) {
                return Domain.create(ValueSet.of(type, true), hasNullValue);
            }
            if (hasFalseValues) {
                return Domain.create(ValueSet.of(type, false), hasNullValue);
            }
            // All nulls case is handled earlier
            throw new VerifyException("Impossible boolean statistics");
        }

        if (type.equals(BIGINT) || type.equals(INTEGER) || type.equals(DATE) || type.equals(SMALLINT) || type.equals(TINYINT)) {
            SortedRangeSet.Builder rangesBuilder = SortedRangeSet.builder(type, minimums.size());
            for (int i = 0; i < minimums.size(); i++) {
                long min = asLong(minimums.get(i));
                long max = asLong(maximums.get(i));
                if (isStatisticsOverflow(type, min, max) || (unsignedInteger && min >= 0 && max < 0)) {
                    return Domain.create(ValueSet.all(type), hasNullValue);
                }

                rangesBuilder.addRangeInclusive(min, max);
            }

            return Domain.create(rangesBuilder.build(), hasNullValue);
        }

        if (type instanceof DecimalType decimalType) {
            // Hive can coerce an integer column to a long decimal even though the reader cannot read it directly.
            // Skip these bounds because scaling them to a long decimal has no overflow check.
            if (!decimalType.isShort() && decimalType.getScale() > 0 && isIntegerColumn(column)) {
                return Domain.create(ValueSet.all(type), hasNullValue);
            }

            SortedRangeSet.Builder rangesBuilder = SortedRangeSet.builder(type, minimums.size());
            if (decimalType.isShort()) {
                for (int i = 0; i < minimums.size(); i++) {
                    long minValue = getShortDecimal(minimums.get(i), decimalType, column);
                    long maxValue = getShortDecimal(maximums.get(i), decimalType, column);

                    if (isStatisticsOverflow(type, minValue, maxValue)) {
                        return Domain.create(ValueSet.all(type), hasNullValue);
                    }
                    if (unsignedInteger && minValue >= 0 && maxValue < 0) {
                        // values between these bounds can overflow the decimal, and a coercion to a narrower decimal reads them as null
                        return Domain.all(type);
                    }

                    rangesBuilder.addRangeInclusive(minValue, maxValue);
                }
            }
            else {
                for (int i = 0; i < minimums.size(); i++) {
                    Int128 minValue = getLongDecimal(minimums.get(i), decimalType, column);
                    Int128 maxValue = getLongDecimal(maximums.get(i), decimalType, column);
                    if (unsignedInteger && !minValue.isNegative() && maxValue.isNegative()) {
                        return Domain.create(ValueSet.all(type), hasNullValue);
                    }

                    rangesBuilder.addRangeInclusive(minValue, maxValue);
                }
            }

            return Domain.create(rangesBuilder.build(), hasNullValue);
        }

        if (type.equals(REAL)) {
            SortedRangeSet.Builder rangesBuilder = SortedRangeSet.builder(type, minimums.size());
            for (int i = 0; i < minimums.size(); i++) {
                Float min = (Float) minimums.get(i);
                Float max = (Float) maximums.get(i);

                if (min.isNaN() || max.isNaN()) {
                    return Domain.create(ValueSet.all(type), hasNullValue);
                }

                rangesBuilder.addRangeInclusive((long) floatToRawIntBits(min), (long) floatToRawIntBits(max));
            }
            return Domain.create(new FloatingPointValueSet(rangesBuilder.build(), true), hasNullValue);
        }

        if (type.equals(DOUBLE)) {
            SortedRangeSet.Builder rangesBuilder = SortedRangeSet.builder(type, minimums.size());
            for (int i = 0; i < minimums.size(); i++) {
                Double min = (Double) minimums.get(i);
                Double max = (Double) maximums.get(i);

                if (min.isNaN() || max.isNaN()) {
                    return Domain.create(ValueSet.all(type), hasNullValue);
                }

                rangesBuilder.addRangeInclusive(min, max);
            }
            return Domain.create(new FloatingPointValueSet(rangesBuilder.build(), true), hasNullValue);
        }

        if (type instanceof VarcharType) {
            SortedRangeSet.Builder rangesBuilder = SortedRangeSet.builder(type, minimums.size());
            for (int i = 0; i < minimums.size(); i++) {
                Slice min = (Slice) minimums.get(i);
                Slice max = (Slice) maximums.get(i);
                rangesBuilder.addRangeInclusive(min, max);
            }
            return Domain.create(rangesBuilder.build(), hasNullValue);
        }

        if (type instanceof TimestampType timestampType) {
            if (column.getPrimitiveType().getPrimitiveTypeName().equals(INT96)) {
                TrinoTimestampEncoder<?> timestampEncoder = createTimestampEncoder(timestampType, timeZone);
                SortedRangeSet.Builder rangesBuilder = SortedRangeSet.builder(type, minimums.size());
                for (int i = 0; i < minimums.size(); i++) {
                    Object min = minimums.get(i);
                    Object max = maximums.get(i);

                    // Parquet INT96 timestamp values were compared incorrectly for the purposes of producing statistics by older parquet writers, so
                    // PARQUET-1065 deprecated them. The result is that any writer that produced stats was producing unusable incorrect values, except
                    // the special case where min == max and an incorrect ordering would not be material to the result. PARQUET-1026 made binary stats
                    // available and valid in that special case
                    if (!(min instanceof Slice minSlice) || !(max instanceof Slice) || !min.equals(max)) {
                        return Domain.create(ValueSet.all(type), hasNullValue);
                    }

                    try {
                        rangesBuilder.addValue(timestampEncoder.getTimestamp(decodeInt96Timestamp(Binary.fromConstantByteArray(minSlice.getBytes()))));
                    }
                    catch (ArithmeticException e) {
                        // The conversion overflows for values near the limits of the type, so these statistics are not used
                        return Domain.create(ValueSet.all(type), hasNullValue);
                    }
                }
                return Domain.create(rangesBuilder.build(), hasNullValue);
            }
            if (column.getPrimitiveType().getPrimitiveTypeName().equals(INT64)) {
                LogicalTypeAnnotation logicalTypeAnnotation = column.getPrimitiveType().getLogicalTypeAnnotation();
                if (!(logicalTypeAnnotation instanceof TimestampLogicalTypeAnnotation timestampTypeAnnotation)) {
                    // Invalid statistics. Unit and UTC adjustment are not known
                    return Domain.create(ValueSet.all(type), hasNullValue);
                }

                // Bail out if the precision is not known
                if (timestampTypeAnnotation.getUnit() == null) {
                    return Domain.create(ValueSet.all(type), hasNullValue);
                }
                // Match ColumnReaderFactory: adjusted-to-UTC values are shifted into the configured zone, others are read verbatim
                DateTimeZone statisticsTimeZone = timestampTypeAnnotation.isAdjustedToUTC() ? timeZone : DateTimeZone.UTC;
                TrinoTimestampEncoder<?> timestampEncoder = createTimestampEncoder(timestampType, statisticsTimeZone);

                SortedRangeSet.Builder rangesBuilder = SortedRangeSet.builder(type, minimums.size());
                for (int i = 0; i < minimums.size(); i++) {
                    DecodedTimestamp min = decodeInt64Timestamp((long) minimums.get(i), timestampTypeAnnotation.getUnit());
                    DecodedTimestamp max = decodeInt64Timestamp((long) maximums.get(i), timestampTypeAnnotation.getUnit());

                    // Local time is not monotonic across an offset decrease, so a range that straddles a transition cannot be expressed as [convert(min), convert(max)]
                    if (!statisticsTimeZone.isFixed()) {
                        long minEpochMillis = min.epochSeconds() * MILLISECONDS_PER_SECOND;
                        long nextTransition = statisticsTimeZone.nextTransition(minEpochMillis);
                        if (nextTransition != minEpochMillis && nextTransition <= max.epochSeconds() * MILLISECONDS_PER_SECOND) {
                            return Domain.create(ValueSet.all(type), hasNullValue);
                        }
                    }

                    try {
                        rangesBuilder.addRangeInclusive(timestampEncoder.getTimestamp(min), timestampEncoder.getTimestamp(max));
                    }
                    catch (ArithmeticException e) {
                        // The conversion overflows for values near the limits of the type, so these statistics are not used
                        return Domain.create(ValueSet.all(type), hasNullValue);
                    }
                }
                return Domain.create(rangesBuilder.build(), hasNullValue);
            }
        }

        if (type instanceof TimestampWithTimeZoneType timestampWithTimeZoneType && column.getPrimitiveType().getPrimitiveTypeName().equals(INT64)) {
            if (!(column.getPrimitiveType().getLogicalTypeAnnotation() instanceof TimestampLogicalTypeAnnotation timestampTypeAnnotation) || timestampTypeAnnotation.getUnit() == null) {
                // Invalid statistics. The unit is not known
                return Domain.create(ValueSet.all(type), hasNullValue);
            }
            // Match ColumnReaderFactory: the stored value is an instant whether or not it is marked as adjusted to UTC, so the time zone does not matter and the order is kept
            TrinoTimestampEncoder<? extends Comparable<?>> timestampEncoder = createTimestampEncoder(createTimestampType(timestampWithTimeZoneType.getPrecision()), DateTimeZone.UTC);
            SortedRangeSet.Builder rangesBuilder = SortedRangeSet.builder(type, minimums.size());
            for (int i = 0; i < minimums.size(); i++) {
                DecodedTimestamp min = decodeInt64Timestamp((long) minimums.get(i), timestampTypeAnnotation.getUnit());
                DecodedTimestamp max = decodeInt64Timestamp((long) maximums.get(i), timestampTypeAnnotation.getUnit());
                rangesBuilder.addRangeInclusive(
                        toTimestampWithTimeZone(timestampWithTimeZoneType, timestampEncoder.getTimestamp(min)),
                        toTimestampWithTimeZone(timestampWithTimeZoneType, timestampEncoder.getTimestamp(max)));
            }
            return Domain.create(rangesBuilder.build(), hasNullValue);
        }

        return Domain.create(ValueSet.all(type), hasNullValue);
    }

    private static Object toTimestampWithTimeZone(TimestampWithTimeZoneType type, Comparable<?> utcTimestamp)
    {
        long epochMicros;
        int picosOfMicro;
        if (utcTimestamp instanceof LongTimestamp longTimestamp) {
            epochMicros = longTimestamp.getEpochMicros();
            picosOfMicro = longTimestamp.getPicosOfMicro();
        }
        else {
            epochMicros = (Long) utcTimestamp;
            picosOfMicro = 0;
        }
        long epochMillis = floorDiv(epochMicros, MICROSECONDS_PER_MILLISECOND);
        if (type.isShort()) {
            return packDateTimeWithZone(epochMillis, UTC_KEY);
        }
        int picosOfMilli = floorMod(epochMicros, MICROSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_MICROSECOND + picosOfMicro;
        return fromEpochMillisAndFraction(epochMillis, picosOfMilli, UTC_KEY);
    }

    private static long getShortDecimal(Object value, DecimalType columnType, ColumnDescriptor column)
    {
        LogicalTypeAnnotation annotation = column.getPrimitiveType().getLogicalTypeAnnotation();

        if (annotation instanceof DecimalLogicalTypeAnnotation decimalAnnotation) {
            if (isDecimalRescaled(decimalAnnotation, columnType)) {
                if (decimalAnnotation.getPrecision() <= Decimals.MAX_SHORT_PRECISION) {
                    long rescale = longTenToNth(Math.abs(columnType.getScale() - decimalAnnotation.getScale()));
                    return DecimalConversions.shortToShortCast(
                            value instanceof Slice slice ? getShortDecimalValue(slice.getBytes()) : asLong(value),
                            decimalAnnotation.getPrecision(),
                            decimalAnnotation.getScale(),
                            columnType.getPrecision(),
                            columnType.getScale(),
                            rescale,
                            rescale / 2);
                }
                Int128 int128Representation = value instanceof Slice minSlice ? Int128.fromBigEndian(minSlice.getBytes()) : Int128.valueOf(asLong(value));
                return DecimalConversions.longToShortCast(
                        int128Representation,
                        decimalAnnotation.getPrecision(),
                        decimalAnnotation.getScale(),
                        columnType.getPrecision(),
                        columnType.getScale());
            }
        }
        if (isIntegerColumn(column)) {
            // An integer column stores the number itself. Scale the bound by 10^scale just as the reader and Hive
            // coercions do when converting the number to a decimal. The caller's overflow check rejects saturated bounds.
            return saturatedMultiply(asLong(value), longTenToNth(columnType.getScale()));
        }
        return value instanceof Slice slice ? getShortDecimalValue(slice.getBytes()) : asLong(value);
    }

    private static boolean isIntegerColumn(ColumnDescriptor column)
    {
        PrimitiveType primitiveType = column.getPrimitiveType();
        return isIntegerAnnotationAndPrimitive(primitiveType.getLogicalTypeAnnotation(), primitiveType.getPrimitiveTypeName());
    }

    private static Int128 getLongDecimal(Object value, DecimalType columnType, ColumnDescriptor column)
    {
        LogicalTypeAnnotation annotation = column.getPrimitiveType().getLogicalTypeAnnotation();

        if (annotation instanceof DecimalLogicalTypeAnnotation decimalAnnotation) {
            if (isDecimalRescaled(decimalAnnotation, columnType)) {
                if (decimalAnnotation.getPrecision() <= Decimals.MAX_SHORT_PRECISION) {
                    return DecimalConversions.shortToLongCast(
                            value instanceof Slice slice ? getShortDecimalValue(slice.getBytes()) : asLong(value),
                            decimalAnnotation.getPrecision(),
                            decimalAnnotation.getScale(),
                            columnType.getPrecision(),
                            columnType.getScale());
                }
                Int128 int128Representation = value instanceof Slice slice ? Int128.fromBigEndian(slice.getBytes()) : Int128.valueOf(asLong(value));
                return DecimalConversions.longToLongCast(
                        int128Representation,
                        decimalAnnotation.getPrecision(),
                        decimalAnnotation.getScale(),
                        columnType.getPrecision(),
                        columnType.getScale());
            }
        }
        return value instanceof Slice slice ? Int128.fromBigEndian(slice.getBytes()) : Int128.valueOf(asLong(value));
    }

    @VisibleForTesting
    public static Domain getDomain(
            Type type,
            long columnValuesCount,
            ColumnIndex columnIndex,
            ParquetDataSourceId id,
            ColumnDescriptor descriptor,
            DateTimeZone timeZone)
            throws ParquetCorruptionException
    {
        if (columnIndex == null) {
            return Domain.all(type);
        }

        List<ByteBuffer> maxValues = columnIndex.getMaxValues();
        List<ByteBuffer> minValues = columnIndex.getMinValues();
        // Null counts is optional in the format, see org.apache.parquet.internal.column.columnindex.ColumnIndexBuilder for reference
        Optional<List<Long>> nullCounts = Optional.ofNullable(columnIndex.getNullCounts());
        List<Boolean> nullPages = columnIndex.getNullPages();

        String columnName = descriptor.getPrimitiveType().getName();
        if (isCorruptedColumnIndex(minValues, maxValues, nullCounts, nullPages)) {
            throw corruptionException(columnName, id, columnIndex, null);
        }
        if (maxValues.isEmpty()) {
            return Domain.all(type);
        }
        if (nullPages.stream().allMatch(isNullPage -> isNullPage)) {
            // Null counts are optional, so only null pages tell that every value is null
            return Domain.onlyNull(type);
        }

        boolean hasNullValue = true;
        if (nullCounts.isPresent()) {
            long totalNullCount = nullCounts.orElseThrow().stream()
                    .mapToLong(value -> value)
                    .sum();
            if (totalNullCount == columnValuesCount) {
                return Domain.onlyNull(type);
            }
            hasNullValue = totalNullCount > 0;
        }

        try {
            int pageCount = minValues.size();
            ColumnIndexValueConverter converter = new ColumnIndexValueConverter();
            Function<ByteBuffer, Object> converterFunction = converter.getConverter(descriptor.getPrimitiveType());
            List<Object> min = new ArrayList<>(pageCount);
            List<Object> max = new ArrayList<>(pageCount);
            for (int i = 0; i < pageCount; i++) {
                if (nullPages.get(i)) {
                    continue;
                }
                min.add(converterFunction.apply(minValues.get(i)));
                max.add(converterFunction.apply(maxValues.get(i)));
            }

            return getDomain(descriptor, type, min, max, hasNullValue, timeZone);
        }
        catch (Exception e) {
            throw corruptionException(columnName, id, columnIndex, e);
        }
    }

    @VisibleForTesting
    public static Domain getDomain(Type type, DictionaryDescriptor dictionaryDescriptor)
    {
        return getDomain(type, dictionaryDescriptor, DateTimeZone.getDefault());
    }

    private static Domain getDomain(Type type, DictionaryDescriptor dictionaryDescriptor, DateTimeZone timeZone)
    {
        if (dictionaryDescriptor == null) {
            return Domain.all(type);
        }

        ColumnDescriptor columnDescriptor = dictionaryDescriptor.getColumnDescriptor();
        Optional<DictionaryPage> dictionaryPage = dictionaryDescriptor.getDictionaryPage();
        if (dictionaryPage.isEmpty()) {
            return Domain.all(type);
        }

        Dictionary dictionary;
        try {
            dictionary = dictionaryPage.get().getEncoding().initDictionary(columnDescriptor, dictionaryPage.get());
        }
        catch (Exception e) {
            // In case of exception, just continue reading the data, not using dictionary page at all
            // OK to ignore exception when reading dictionaries
            return Domain.all(type);
        }

        int dictionarySize = dictionaryPage.get().getDictionarySize();

        if (dictionarySize == 0) {
            if (dictionaryDescriptor.isNullAllowed()) {
                return Domain.onlyNull(type);
            }
            return Domain.none(type);
        }

        DictionaryValueConverter converter = new DictionaryValueConverter(dictionary);
        Function<Integer, Object> convertFunction = converter.getConverter(columnDescriptor.getPrimitiveType());
        List<Object> values = new ArrayList<>(dictionarySize);
        for (int i = 0; i < dictionarySize; i++) {
            values.add(convertFunction.apply(i));
        }

        // TODO: when min == max (i.e., singleton ranges, the construction of Domains can be done more efficiently
        // A complete dictionary establishes NaN membership, unlike min/max statistics.
        if (type.equals(DOUBLE)) {
            return Domain.create(ValueSet.copyOf(type, values), dictionaryDescriptor.isNullAllowed());
        }
        if (type.equals(REAL)) {
            return Domain.create(ValueSet.copyOf(type, values.stream()
                    .map(value -> (long) floatToRawIntBits((float) value))
                    .toList()), dictionaryDescriptor.isNullAllowed());
        }
        return getDomain(columnDescriptor, type, values, values, dictionaryDescriptor.isNullAllowed(), timeZone);
    }

    private static ParquetCorruptionException corruptionException(String column, ParquetDataSourceId id, Statistics<?> statistics, Exception cause)
    {
        return new ParquetCorruptionException(cause, id, "Corrupted statistics for column \"%s\": [%s]", column, statistics);
    }

    private static ParquetCorruptionException corruptionException(String column, ParquetDataSourceId id, ColumnIndex columnIndex, Exception cause)
    {
        return new ParquetCorruptionException(cause, id, "Corrupted statistics for column \"%s\". Corrupted column index: [%s]", column, columnIndex);
    }

    private static boolean isCorruptedColumnIndex(
            List<ByteBuffer> minValues,
            List<ByteBuffer> maxValues,
            Optional<List<Long>> nullCounts,
            List<Boolean> nullPages)
    {
        if (maxValues == null || minValues == null || nullPages == null) {
            return true;
        }

        int pageCount = nullPages.size();
        return (nullCounts.isPresent() && nullCounts.get().size() != pageCount)
                || minValues.size() != pageCount
                || maxValues.size() != pageCount;
    }

    public static long asLong(Object value)
    {
        if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) {
            return ((Number) value).longValue();
        }

        throw new IllegalArgumentException("Can't convert value to long: " + value.getClass().getName());
    }

    /**
     * Check if the predicateValue might be in the bloomfilter. The value is hashed as {@code sqlType},
     * so the filter must be of a column whose physical type stores it that way.
     *
     * @param bloomFilter parquet bloomfilter.
     * @param predicateValue effective discrete predicate value.
     * @param sqlType Type that contains information about the type schema from connector's metadata
     * @return true if the predicateValue might be in the bloomfilter, false if the predicateValue absolutely is not in the bloomfilter
     */
    @VisibleForTesting
    public static boolean checkInBloomFilter(BloomFilter bloomFilter, Object predicateValue, Type sqlType)
    {
        // Different NaN payloads have the same Trino membership but may hash differently.
        if (isFloatingPointNaN(sqlType, predicateValue)) {
            return true;
        }

        // TODO: Support TIMESTAMP, CHAR and DECIMAL
        if (sqlType == TINYINT || sqlType == SMALLINT || sqlType == INTEGER || sqlType == DATE) {
            return bloomFilter.findHash(bloomFilter.hash(toIntExact(((Number) predicateValue).longValue())));
        }
        if (sqlType == BIGINT) {
            return bloomFilter.findHash(bloomFilter.hash(((Number) predicateValue).longValue()));
        }
        else if (sqlType == DOUBLE) {
            double value = (double) predicateValue;
            if (value == 0) {
                // 0.0 and -0.0 are equal but hash differently
                return bloomFilter.findHash(bloomFilter.hash(0.0)) || bloomFilter.findHash(bloomFilter.hash(-0.0));
            }
            return bloomFilter.findHash(bloomFilter.hash(value));
        }
        else if (sqlType == REAL) {
            float value = intBitsToFloat(toIntExact(((Number) predicateValue).longValue()));
            if (value == 0) {
                // 0.0 and -0.0 are equal but hash differently
                return bloomFilter.findHash(bloomFilter.hash(0.0f)) || bloomFilter.findHash(bloomFilter.hash(-0.0f));
            }
            return bloomFilter.findHash(bloomFilter.hash(value));
        }
        else if (sqlType instanceof VarcharType || sqlType instanceof VarbinaryType || sqlType instanceof UuidType) {
            Slice value = (Slice) predicateValue;
            return bloomFilter.findHash(BloomFilterStore.hash(value, 0, value.length()));
        }

        return true;
    }

    private static boolean isBloomFilterSupported(Type type, PrimitiveType parquetType)
    {
        return switch (parquetType.getPrimitiveTypeName()) {
            case INT32 -> type == TINYINT || type == SMALLINT || type == INTEGER || type == DATE;
            case INT64 -> type == BIGINT;
            case FLOAT -> type == REAL;
            case DOUBLE -> type == DOUBLE;
            case BINARY -> isBinaryBloomFilterSupported(type, parquetType);
            case FIXED_LEN_BYTE_ARRAY -> isBinaryBloomFilterSupported(type, parquetType) || type instanceof UuidType;
            case BOOLEAN, INT96 -> false;
        };
    }

    private static boolean isBinaryBloomFilterSupported(Type type, PrimitiveType parquetType)
    {
        // a decimal read as varchar is formatted as a string, while the filter holds the hash of its stored bytes
        return type instanceof VarbinaryType ||
                (type instanceof VarcharType && !(parquetType.getLogicalTypeAnnotation() instanceof DecimalLogicalTypeAnnotation));
    }

    private static Optional<Collection<Object>> extractDiscreteValues(int domainCompactionThreshold, ValueSet valueSet)
    {
        if (!valueSet.isDiscreteSet()) {
            return valueSet.tryExpandRanges(domainCompactionThreshold);
        }

        return Optional.of(valueSet.getDiscreteSet());
    }

    private FilterPredicate convertToParquetFilter(Set<ColumnPath> projectedPaths)
    {
        FilterPredicate filter = null;

        for (ColumnDescriptor column : columns) {
            Domain domain = getEffectivePredicate().getDomains().get().get(column);
            if (domain == null || domain.isNone()) {
                continue;
            }

            if (domain.isAll()) {
                continue;
            }

            // ParquetMetadataConverter#fromParquetColumnIndex returns null if the parquet primitive type does not support min/max stats
            if (!isMinMaxStatsSupported(column.getPrimitiveType())) {
                continue;
            }

            ColumnPath path = ColumnPath.get(column.getPath());
            if (!projectedPaths.contains(path)) {
                continue;
            }
            FilterPredicate columnFilter = FilterApi.userDefined(
                    new TrinoIntColumn(path),
                    new DomainUserDefinedPredicate<>(column, domain, timeZone));
            if (filter == null) {
                filter = columnFilter;
            }
            else {
                filter = FilterApi.and(filter, columnFilter);
            }
        }

        return filter;
    }

    /**
     * A domain that only restricts the rows of the row groups in which some other columns are null in every row. This is for data
     * that is stored in several columns, like a field of a shredded variant, which is in a typed column or in an untyped one.
     *
     * @param nullColumns the columns that can hold a matching value that is not in the column of the domain. Statistics of the
     *         row group must prove that they are all null, or else the domain is ignored for the row group.
     */
    public record GuardedDomain(ColumnDescriptor column, Domain domain, List<ColumnDescriptor> nullColumns)
    {
        public GuardedDomain
        {
            requireNonNull(column, "column is null");
            requireNonNull(domain, "domain is null");
            nullColumns = ImmutableList.copyOf(nullColumns);
        }

        private boolean appliesTo(PrunedBlockMetadata rowGroup)
                throws ParquetCorruptionException
        {
            for (ColumnDescriptor nullColumn : nullColumns) {
                ColumnChunkMetadata columnChunk = rowGroup.getColumnChunkMetaData(nullColumn);
                Statistics<?> statistics = columnChunk.getStatistics();
                if (statistics == null || !statistics.isNumNullsSet() || statistics.getNumNulls() != columnChunk.getValueCount()) {
                    return false;
                }
            }
            return true;
        }
    }

    /**
     * This class implements methods defined in UserDefinedPredicate based on the page statistic and tuple domain(for a column).
     */
    static class DomainUserDefinedPredicate<T extends Comparable<T>>
            extends UserDefinedPredicate<T>
            implements Serializable // Required by argument of FilterApi.userDefined call
    {
        private final ColumnDescriptor columnDescriptor;
        private final Domain columnDomain;
        private final DateTimeZone timeZone;

        public DomainUserDefinedPredicate(ColumnDescriptor columnDescriptor, Domain domain, DateTimeZone timeZone)
        {
            this.columnDescriptor = requireNonNull(columnDescriptor, "columnDescriptor is null");
            this.columnDomain = domain;
            this.timeZone = timeZone;
        }

        @Override
        public boolean keep(T value)
        {
            if (value == null && !columnDomain.isNullAllowed()) {
                return false;
            }

            return true;
        }

        @Override
        public boolean canDrop(org.apache.parquet.filter2.predicate.Statistics<T> statistic)
        {
            if (statistic == null) {
                return false;
            }

            T min = statistic.getMin();
            T max = statistic.getMax();
            Domain domain = getDomain(
                    columnDescriptor,
                    columnDomain.getType(),
                    ImmutableList.of(min instanceof Binary minBinary ? Slices.wrappedBuffer(minBinary.getBytes()) : min),
                    ImmutableList.of(max instanceof Binary maxBinary ? Slices.wrappedBuffer(maxBinary.getBytes()) : max),
                    true,
                    timeZone);
            return !columnDomain.overlaps(domain);
        }

        @Override
        public boolean inverseCanDrop(org.apache.parquet.filter2.predicate.Statistics<T> statistics)
        {
            // Since we don't use LogicalNotUserDefined, this method is not called.
            // To be safe, we just keep the record by returning false.
            return false;
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("columnDescriptor", columnDescriptor)
                    .add("columnDomain", columnDomain)
                    .toString();
        }
    }

    private static class ColumnIndexValueConverter
    {
        private ColumnIndexValueConverter() {}

        private Function<ByteBuffer, Object> getConverter(PrimitiveType primitiveType)
        {
            return switch (primitiveType.getPrimitiveTypeName()) {
                case BOOLEAN -> buffer -> buffer.get(0) != 0;
                case INT32 -> buffer -> buffer.order(LITTLE_ENDIAN).getInt(0);
                case INT64 -> buffer -> buffer.order(LITTLE_ENDIAN).getLong(0);
                case FLOAT -> buffer -> buffer.order(LITTLE_ENDIAN).getFloat(0);
                case DOUBLE -> buffer -> buffer.order(LITTLE_ENDIAN).getDouble(0);
                case FIXED_LEN_BYTE_ARRAY, BINARY, INT96 -> Slices::wrappedHeapBuffer;
            };
        }
    }

    private static class DictionaryValueConverter
    {
        private final Dictionary dictionary;

        private DictionaryValueConverter(Dictionary dictionary)
        {
            this.dictionary = dictionary;
        }

        private Function<Integer, Object> getConverter(PrimitiveType primitiveType)
        {
            return switch (primitiveType.getPrimitiveTypeName()) {
                case BOOLEAN -> throw new ParquetDecodingException("Dictionary encoding does not support: " + primitiveType.getPrimitiveTypeName());
                case INT32 -> dictionary::decodeToInt;
                case INT64 -> dictionary::decodeToLong;
                case FLOAT -> dictionary::decodeToFloat;
                case DOUBLE -> dictionary::decodeToDouble;
                case FIXED_LEN_BYTE_ARRAY, BINARY, INT96 -> dictionary::decodeToSlice;
            };
        }
    }

    // FilterApi#intColumn splits column name on ".". If column name contains a "." this leads to
    // ColumnIndexFilter#calculateRowRanges failing to detect that column as part of the projection
    // and treating it like a column with only NULL values.
    private static final class TrinoIntColumn
            extends Operators.Column<Integer>
            implements Operators.SupportsLtGt
    {
        TrinoIntColumn(ColumnPath columnPath)
        {
            super(columnPath, Integer.class);
        }
    }
}
