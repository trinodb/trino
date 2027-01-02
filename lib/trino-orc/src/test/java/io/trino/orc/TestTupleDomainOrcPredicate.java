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

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.orc.metadata.ColumnMetadata;
import io.trino.orc.metadata.OrcColumnId;
import io.trino.orc.metadata.statistics.BinaryStatistics;
import io.trino.orc.metadata.statistics.BloomFilter;
import io.trino.orc.metadata.statistics.BooleanStatistics;
import io.trino.orc.metadata.statistics.ColumnStatistics;
import io.trino.orc.metadata.statistics.DateStatistics;
import io.trino.orc.metadata.statistics.DecimalStatistics;
import io.trino.orc.metadata.statistics.DoubleStatistics;
import io.trino.orc.metadata.statistics.IntegerStatistics;
import io.trino.orc.metadata.statistics.StringStatistics;
import io.trino.orc.metadata.statistics.TimestampStatistics;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.orc.TupleDomainOrcPredicate.checkInBloomFilter;
import static io.trino.orc.TupleDomainOrcPredicate.getDomain;
import static io.trino.orc.metadata.statistics.ShortDecimalStatisticsBuilder.SHORT_DECIMAL_VALUE_BYTES;
import static io.trino.spi.predicate.Domain.all;
import static io.trino.spi.predicate.Domain.create;
import static io.trino.spi.predicate.Domain.none;
import static io.trino.spi.predicate.Domain.notNull;
import static io.trino.spi.predicate.Domain.onlyNull;
import static io.trino.spi.predicate.Domain.singleValue;
import static io.trino.spi.predicate.Range.greaterThanOrEqual;
import static io.trino.spi.predicate.Range.lessThanOrEqual;
import static io.trino.spi.predicate.Range.range;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static java.lang.Float.floatToRawIntBits;
import static org.assertj.core.api.Assertions.assertThat;

public class TestTupleDomainOrcPredicate
{
    private static final Type SHORT_DECIMAL = createDecimalType(5, 2);
    private static final Type LONG_DECIMAL = createDecimalType(20, 10);
    private static final Type CHAR = createCharType(10);

    @Test
    public void testPredicateAndBloomFilterColumns()
    {
        OrcColumnId col1 = new OrcColumnId(1);
        OrcColumnId col2 = new OrcColumnId(2);
        OrcColumnId col3 = new OrcColumnId(3);

        // Empty and Domain.all predicates are always true and need neither index nor bloom filter columns
        TupleDomainOrcPredicate emptyPredicate = TupleDomainOrcPredicate.builder()
                .setBloomFiltersEnabled(true)
                .build();
        assertThat(emptyPredicate.getPredicateColumns()).isEmpty();
        assertThat(emptyPredicate.getBloomFilterColumns()).isEmpty();

        TupleDomainOrcPredicate allDomainPredicate = TupleDomainOrcPredicate.builder()
                .setBloomFiltersEnabled(true)
                .setDomainCompactionThreshold(1000)
                .addColumn(col1, all(BIGINT))
                .addColumn(col2, all(TINYINT))
                .build();
        assertThat(allDomainPredicate.getPredicateColumns()).isEmpty();
        assertThat(allDomainPredicate.getBloomFilterColumns()).isEmpty();

        // Domain.all(TINYINT) paired with another constrained column must not expand to 256 bloom filter values
        TupleDomainOrcPredicate allTinyintWithFilterPredicate = TupleDomainOrcPredicate.builder()
                .setBloomFiltersEnabled(true)
                .setDomainCompactionThreshold(1000)
                .addColumn(col1, all(TINYINT))
                .addColumn(col2, singleValue(BIGINT, 5L))
                .build();
        assertThat(allTinyintWithFilterPredicate.getPredicateColumns()).containsExactly(col2);
        assertThat(allTinyintWithFilterPredicate.getBloomFilterColumns()).containsExactly(col2);

        // IS NULL and NONE predicates need row indexes for pruning, never bloom filters
        for (Domain domain : ImmutableList.of(onlyNull(BIGINT), none(BIGINT))) {
            TupleDomainOrcPredicate predicate = TupleDomainOrcPredicate.builder()
                    .setBloomFiltersEnabled(true)
                    .addColumn(col1, domain)
                    .build();
            assertThat(predicate.getPredicateColumns()).containsExactly(col1);
            assertThat(predicate.getBloomFilterColumns()).isEmpty();
        }

        // Nullable discrete value (x = 5 OR x IS NULL) can still prune non-null row groups with a bloom filter
        TupleDomainOrcPredicate nullableDiscretePredicate = TupleDomainOrcPredicate.builder()
                .setBloomFiltersEnabled(true)
                .addColumn(col1, create(ValueSet.of(BIGINT, 5L), true))
                .build();
        assertThat(nullableDiscretePredicate.getPredicateColumns()).containsExactly(col1);
        assertThat(nullableDiscretePredicate.getBloomFilterColumns()).containsExactly(col1);

        // Disabled bloom filters return no bloom filter columns
        TupleDomainOrcPredicate disabledBloomPredicate = TupleDomainOrcPredicate.builder()
                .setBloomFiltersEnabled(false)
                .addColumn(col1, singleValue(BIGINT, 5L))
                .build();
        assertThat(disabledBloomPredicate.getPredicateColumns()).containsExactly(col1);
        assertThat(disabledBloomPredicate.getBloomFilterColumns()).isEmpty();

        // Non-discrete range obeys domainCompactionThreshold
        Range bigintRange = range(BIGINT, 1L, true, 5L, true);
        TupleDomainOrcPredicate unexpandedRangePredicate = TupleDomainOrcPredicate.builder()
                .setBloomFiltersEnabled(true)
                .setDomainCompactionThreshold(2)
                .addColumn(col1, create(ValueSet.ofRanges(bigintRange), false))
                .build();
        assertThat(unexpandedRangePredicate.getPredicateColumns()).containsExactly(col1);
        assertThat(unexpandedRangePredicate.getBloomFilterColumns()).isEmpty();

        TupleDomainOrcPredicate expandedRangePredicate = TupleDomainOrcPredicate.builder()
                .setBloomFiltersEnabled(true)
                .setDomainCompactionThreshold(10)
                .addColumn(col1, create(ValueSet.ofRanges(bigintRange), false))
                .build();
        assertThat(expandedRangePredicate.getBloomFilterColumns()).containsExactly(col1);

        // NaN-allowing floating-point domains skip bloom filters; non-NaN discrete floating-point values keep them
        TupleDomainOrcPredicate floatingPointPredicate = TupleDomainOrcPredicate.builder()
                .setBloomFiltersEnabled(true)
                .addColumn(col1, create(ValueSet.copyOf(DOUBLE, ImmutableList.of(1.0, Double.NaN)), false))
                .addColumn(col2, singleValue(DOUBLE, 1.0))
                .addColumn(col3, create(ValueSet.copyOf(REAL, ImmutableList.of((long) floatToRawIntBits(1.0f), (long) floatToRawIntBits(Float.NaN))), false))
                .build();
        assertThat(floatingPointPredicate.getPredicateColumns()).containsExactlyInAnyOrder(col1, col2, col3);
        assertThat(floatingPointPredicate.getBloomFilterColumns()).containsExactly(col2);

        // Unsupported bloom filter SQL types (DECIMAL, CHAR, BOOLEAN) skip bloom filters; supported types keep them
        TupleDomainOrcPredicate mixedTypesPredicate = TupleDomainOrcPredicate.builder()
                .setBloomFiltersEnabled(true)
                .addColumn(new OrcColumnId(1), singleValue(SHORT_DECIMAL, shortDecimal("12.34")))
                .addColumn(new OrcColumnId(2), singleValue(LONG_DECIMAL, longDecimal("1234567890.0987654321")))
                .addColumn(new OrcColumnId(3), singleValue(CHAR, utf8Slice("abc")))
                .addColumn(new OrcColumnId(4), singleValue(BOOLEAN, true))
                .addColumn(new OrcColumnId(5), singleValue(VARCHAR, utf8Slice("abc")))
                .addColumn(new OrcColumnId(6), singleValue(VARBINARY, utf8Slice("abc")))
                .addColumn(new OrcColumnId(7), singleValue(DATE, 100L))
                .addColumn(new OrcColumnId(8), singleValue(TIMESTAMP_MILLIS, 100_000L))
                .addColumn(new OrcColumnId(9), singleValue(TIMESTAMP_TZ_NANOS, LongTimestampWithTimeZone.fromEpochMillisAndFraction(100L, 0, UTC_KEY)))
                .build();
        assertThat(mixedTypesPredicate.getBloomFilterColumns()).containsExactlyInAnyOrder(
                new OrcColumnId(5),
                new OrcColumnId(6),
                new OrcColumnId(7),
                new OrcColumnId(8),
                new OrcColumnId(9));

        // Duplicate column IDs deduplicate and ignore Domain.all
        TupleDomainOrcPredicate duplicateIdPredicate = TupleDomainOrcPredicate.builder()
                .setBloomFiltersEnabled(true)
                .addColumn(col1, all(BIGINT))
                .addColumn(col1, singleValue(BIGINT, 5L))
                .addColumn(col2, all(BIGINT))
                .build();
        assertThat(duplicateIdPredicate.getPredicateColumns()).containsExactly(col1);
        assertThat(duplicateIdPredicate.getBloomFilterColumns()).containsExactly(col1);
    }

    @Test
    public void testNaNBloomFilterMembership()
    {
        BloomFilter bloom = new BloomFilter(100, 0.01);
        // Empty bits cannot prove NaN absence: producers may hash a different payload.
        assertThat(checkInBloomFilter(bloom, Double.NaN, DOUBLE)).isTrue();
        assertThat(checkInBloomFilter(bloom, Double.longBitsToDouble(0x7FF0000000000001L), DOUBLE)).isTrue();
        assertThat(checkInBloomFilter(bloom, (long) floatToRawIntBits(Float.NaN), REAL)).isTrue();
        assertThat(checkInBloomFilter(bloom, 0x7F800001L, REAL)).isTrue();
        assertThat(checkInBloomFilter(bloom, 42.0, DOUBLE)).isFalse();
    }

    @Test
    public void testZeroBloomFilterMembership()
    {
        for (double zero : List.of(0.0, -0.0)) {
            BloomFilter doubleBloomFilter = new BloomFilter(100, 0.01);
            assertThat(checkInBloomFilter(doubleBloomFilter, zero, DOUBLE)).isFalse();
            doubleBloomFilter.addDouble(zero);
            assertThat(checkInBloomFilter(doubleBloomFilter, 0.0, DOUBLE)).isTrue();
            assertThat(checkInBloomFilter(doubleBloomFilter, -0.0, DOUBLE)).isTrue();

            BloomFilter realBloomFilter = new BloomFilter(100, 0.01);
            assertThat(checkInBloomFilter(realBloomFilter, (long) floatToRawIntBits((float) zero), REAL)).isFalse();
            realBloomFilter.addFloat((float) zero);
            assertThat(checkInBloomFilter(realBloomFilter, (long) floatToRawIntBits(0.0f), REAL)).isTrue();
            assertThat(checkInBloomFilter(realBloomFilter, (long) floatToRawIntBits(-0.0f), REAL)).isTrue();
        }
    }

    @Test
    public void testSkipNaNBloomFilter()
    {
        for (Type type : List.of(DOUBLE, REAL)) {
            List<Object> values = new ArrayList<>();
            for (int value = 0; value < 10_000; value++) {
                values.add(type.equals(DOUBLE) ? (Object) (double) value : (long) floatToRawIntBits((float) value));
            }
            values.add(type.equals(DOUBLE) ? (Object) Double.NaN : (long) floatToRawIntBits(Float.NaN));
            Domain domain = create(ValueSet.copyOf(type, values), false);
            BloomFilter unused = new BloomFilter(100, 0.01)
            {
                @Override
                public boolean testDouble(double value)
                {
                    throw new AssertionError("NaN-allowing column must not probe the bloom filter");
                }
            };
            ColumnStatistics statistics = doubleColumnStats(10L, 0.0, 10_000.0).withBloomFilter(unused);
            var builder = TupleDomainOrcPredicate.builder()
                    .setBloomFiltersEnabled(true)
                    .setDomainCompactionThreshold(256)
                    .addColumn(new OrcColumnId(0), domain);
            assertThat(builder.build().matches(10, new ColumnMetadata<>(List.of(statistics)))).isTrue();

            // A skipped NaN column must not prevent another column's bloom filter from pruning.
            builder.addColumn(new OrcColumnId(1), singleValue(DOUBLE, 42.0));
            ColumnStatistics rejecting = doubleColumnStats(10L, 0.0, 100.0).withBloomFilter(new BloomFilter(100, 0.01));
            assertThat(builder.build().matches(10, new ColumnMetadata<>(List.of(statistics, rejecting)))).isFalse();
        }
    }

    @Test
    public void testBoolean()
    {
        assertThat(getDomain(BOOLEAN, 0, null)).isEqualTo(none(BOOLEAN));
        assertThat(getDomain(BOOLEAN, 10, null)).isEqualTo(all(BOOLEAN));

        assertThat(getDomain(BOOLEAN, 0, booleanColumnStats(null, null))).isEqualTo(none(BOOLEAN));
        assertThat(getDomain(BOOLEAN, 0, booleanColumnStats(0L, null))).isEqualTo(none(BOOLEAN));
        assertThat(getDomain(BOOLEAN, 0, booleanColumnStats(0L, 0L))).isEqualTo(none(BOOLEAN));

        assertThat(getDomain(BOOLEAN, 10, booleanColumnStats(0L, 0L))).isEqualTo(onlyNull(BOOLEAN));
        assertThat(getDomain(BOOLEAN, 10, booleanColumnStats(10L, null))).isEqualTo(notNull(BOOLEAN));

        assertThat(getDomain(BOOLEAN, 10, booleanColumnStats(10L, 10L))).isEqualTo(singleValue(BOOLEAN, true));
        assertThat(getDomain(BOOLEAN, 10, booleanColumnStats(10L, 0L))).isEqualTo(singleValue(BOOLEAN, false));

        assertThat(getDomain(BOOLEAN, 20, booleanColumnStats(10L, 5L))).isEqualTo(all(BOOLEAN));

        assertThat(getDomain(BOOLEAN, 20, booleanColumnStats(10L, 10L))).isEqualTo(create(ValueSet.ofRanges(Range.equal(BOOLEAN, true)), true));
        assertThat(getDomain(BOOLEAN, 20, booleanColumnStats(10L, 0L))).isEqualTo(create(ValueSet.ofRanges(Range.equal(BOOLEAN, false)), true));
    }

    private static ColumnStatistics booleanColumnStats(Long numberOfValues, Long trueValueCount)
    {
        BooleanStatistics booleanStatistics = null;
        if (trueValueCount != null) {
            booleanStatistics = new BooleanStatistics(trueValueCount);
        }
        return new ColumnStatistics(numberOfValues, 2L, booleanStatistics, null, null, null, null, null, null, null, null, null);
    }

    @Test
    public void testBigint()
    {
        assertThat(getDomain(BIGINT, 0, null)).isEqualTo(none(BIGINT));
        assertThat(getDomain(BIGINT, 10, null)).isEqualTo(all(BIGINT));

        assertThat(getDomain(BIGINT, 0, integerColumnStats(null, null, null))).isEqualTo(none(BIGINT));
        assertThat(getDomain(BIGINT, 0, integerColumnStats(0L, null, null))).isEqualTo(none(BIGINT));
        assertThat(getDomain(BIGINT, 0, integerColumnStats(0L, 100L, 100L))).isEqualTo(none(BIGINT));

        assertThat(getDomain(BIGINT, 10, integerColumnStats(0L, null, null))).isEqualTo(onlyNull(BIGINT));
        assertThat(getDomain(BIGINT, 10, integerColumnStats(10L, null, null))).isEqualTo(notNull(BIGINT));

        assertThat(getDomain(BIGINT, 10, integerColumnStats(10L, 100L, 100L))).isEqualTo(singleValue(BIGINT, 100L));

        assertThat(getDomain(BIGINT, 10, integerColumnStats(10L, 0L, 100L))).isEqualTo(create(ValueSet.ofRanges(range(BIGINT, 0L, true, 100L, true)), false));
        assertThat(getDomain(BIGINT, 10, integerColumnStats(10L, null, 100L))).isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(BIGINT, 100L)), false));
        assertThat(getDomain(BIGINT, 10, integerColumnStats(10L, 0L, null))).isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(BIGINT, 0L)), false));

        assertThat(getDomain(BIGINT, 10, integerColumnStats(5L, 0L, 100L))).isEqualTo(create(ValueSet.ofRanges(range(BIGINT, 0L, true, 100L, true)), true));
        assertThat(getDomain(BIGINT, 10, integerColumnStats(5L, null, 100L))).isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(BIGINT, 100L)), true));
        assertThat(getDomain(BIGINT, 10, integerColumnStats(5L, 0L, null))).isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(BIGINT, 0L)), true));
    }

    private static ColumnStatistics integerColumnStats(Long numberOfValues, Long minimum, Long maximum)
    {
        return new ColumnStatistics(numberOfValues, 9L, null, new IntegerStatistics(minimum, maximum, null), null, null, null, null, null, null, null, null);
    }

    @Test
    public void testDouble()
    {
        assertThat(getDomain(DOUBLE, 0, null)).isEqualTo(none(DOUBLE));
        assertThat(getDomain(DOUBLE, 10, null)).isEqualTo(all(DOUBLE));

        assertThat(getDomain(DOUBLE, 0, doubleColumnStats(null, null, null))).isEqualTo(none(DOUBLE));
        assertThat(getDomain(DOUBLE, 0, doubleColumnStats(0L, null, null))).isEqualTo(none(DOUBLE));
        assertThat(getDomain(DOUBLE, 0, doubleColumnStats(0L, 42.24, 42.24))).isEqualTo(none(DOUBLE));

        assertThat(getDomain(DOUBLE, 10, doubleColumnStats(0L, null, null))).isEqualTo(onlyNull(DOUBLE));
        assertThat(getDomain(DOUBLE, 10, doubleColumnStats(10L, null, null))).isEqualTo(notNull(DOUBLE));

        assertThat(getDomain(DOUBLE, 10, doubleColumnStats(10L, 42.24, 42.24))).isEqualTo(singleValue(DOUBLE, 42.24).union(singleValue(DOUBLE, Double.NaN)));

        assertThat(getDomain(DOUBLE, 10, doubleColumnStats(10L, 3.3, 42.24))).isEqualTo(create(ValueSet.ofRanges(range(DOUBLE, 3.3, true, 42.24, true)), false).union(singleValue(DOUBLE, Double.NaN)));
        assertThat(getDomain(DOUBLE, 10, doubleColumnStats(10L, null, 42.24))).isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(DOUBLE, 42.24)), false).union(singleValue(DOUBLE, Double.NaN)));
        assertThat(getDomain(DOUBLE, 10, doubleColumnStats(10L, 3.3, null))).isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(DOUBLE, 3.3)), false).union(singleValue(DOUBLE, Double.NaN)));

        assertThat(getDomain(DOUBLE, 10, doubleColumnStats(5L, 3.3, 42.24))).isEqualTo(create(ValueSet.ofRanges(range(DOUBLE, 3.3, true, 42.24, true)), true).union(singleValue(DOUBLE, Double.NaN)));
        assertThat(getDomain(DOUBLE, 10, doubleColumnStats(5L, null, 42.24))).isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(DOUBLE, 42.24)), true).union(singleValue(DOUBLE, Double.NaN)));
        assertThat(getDomain(DOUBLE, 10, doubleColumnStats(5L, 3.3, null))).isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(DOUBLE, 3.3)), true).union(singleValue(DOUBLE, Double.NaN)));
    }

    private static ColumnStatistics doubleColumnStats(Long numberOfValues, Double minimum, Double maximum)
    {
        return new ColumnStatistics(numberOfValues, 9L, null, null, new DoubleStatistics(minimum, maximum), null, null, null, null, null, null, null);
    }

    @Test
    public void testFloat()
    {
        assertThat(getDomain(REAL, 0, null)).isEqualTo(none(REAL));
        assertThat(getDomain(REAL, 10, null)).isEqualTo(all(REAL));

        assertThat(getDomain(REAL, 0, doubleColumnStats(null, null, null))).isEqualTo(none(REAL));
        assertThat(getDomain(REAL, 0, doubleColumnStats(0L, null, null))).isEqualTo(none(REAL));
        assertThat(getDomain(REAL, 0, doubleColumnStats(0L, (double) 42.24f, (double) 42.24f))).isEqualTo(none(REAL));

        assertThat(getDomain(REAL, 10, doubleColumnStats(0L, null, null))).isEqualTo(onlyNull(REAL));
        assertThat(getDomain(REAL, 10, doubleColumnStats(10L, null, null))).isEqualTo(notNull(REAL));

        assertThat(getDomain(REAL, 10, doubleColumnStats(10L, (double) 42.24f, (double) 42.24f))).isEqualTo(singleValue(REAL, (long) floatToRawIntBits(42.24f)).union(singleValue(REAL, (long) floatToRawIntBits(Float.NaN))));

        assertThat(getDomain(REAL, 10, doubleColumnStats(10L, 3.3, (double) 42.24f))).isEqualTo(create(ValueSet.ofRanges(range(REAL, (long) floatToRawIntBits(3.3f), true, (long) floatToRawIntBits(42.24f), true)), false).union(singleValue(REAL, (long) floatToRawIntBits(Float.NaN))));
        assertThat(getDomain(REAL, 10, doubleColumnStats(10L, null, (double) 42.24f))).isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(REAL, (long) floatToRawIntBits(42.24f))), false).union(singleValue(REAL, (long) floatToRawIntBits(Float.NaN))));
        assertThat(getDomain(REAL, 10, doubleColumnStats(10L, 3.3, null))).isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(REAL, (long) floatToRawIntBits(3.3f))), false).union(singleValue(REAL, (long) floatToRawIntBits(Float.NaN))));

        assertThat(getDomain(REAL, 10, doubleColumnStats(5L, 3.3, (double) 42.24f))).isEqualTo(create(ValueSet.ofRanges(range(REAL, (long) floatToRawIntBits(3.3f), true, (long) floatToRawIntBits(42.24f), true)), true).union(singleValue(REAL, (long) floatToRawIntBits(Float.NaN))));
        assertThat(getDomain(REAL, 10, doubleColumnStats(5L, null, (double) 42.24f))).isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(REAL, (long) floatToRawIntBits(42.24f))), true).union(singleValue(REAL, (long) floatToRawIntBits(Float.NaN))));
        assertThat(getDomain(REAL, 10, doubleColumnStats(5L, 3.3, null))).isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(REAL, (long) floatToRawIntBits(3.3f))), true).union(singleValue(REAL, (long) floatToRawIntBits(Float.NaN))));
    }

    @Test
    public void testString()
    {
        assertThat(getDomain(VARCHAR, 0, null)).isEqualTo(none(VARCHAR));
        assertThat(getDomain(VARCHAR, 10, null)).isEqualTo(all(VARCHAR));

        assertThat(getDomain(VARCHAR, 0, stringColumnStats(null, null, null))).isEqualTo(none(VARCHAR));
        assertThat(getDomain(VARCHAR, 0, stringColumnStats(0L, null, null))).isEqualTo(none(VARCHAR));
        assertThat(getDomain(VARCHAR, 0, stringColumnStats(0L, "taco", "taco"))).isEqualTo(none(VARCHAR));

        assertThat(getDomain(VARCHAR, 10, stringColumnStats(0L, null, null))).isEqualTo(onlyNull(VARCHAR));
        assertThat(getDomain(VARCHAR, 10, stringColumnStats(10L, null, null))).isEqualTo(notNull(VARCHAR));

        assertThat(getDomain(VARCHAR, 10, stringColumnStats(10L, "taco", "taco"))).isEqualTo(singleValue(VARCHAR, utf8Slice("taco")));

        assertThat(getDomain(VARCHAR, 10, stringColumnStats(10L, "apple", "taco"))).isEqualTo(create(ValueSet.ofRanges(range(VARCHAR, utf8Slice("apple"), true, utf8Slice("taco"), true)), false));
        assertThat(getDomain(VARCHAR, 10, stringColumnStats(10L, null, "taco"))).isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(VARCHAR, utf8Slice("taco"))), false));
        assertThat(getDomain(VARCHAR, 10, stringColumnStats(10L, "apple", null))).isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(VARCHAR, utf8Slice("apple"))), false));

        assertThat(getDomain(VARCHAR, 10, stringColumnStats(5L, "apple", "taco"))).isEqualTo(create(ValueSet.ofRanges(range(VARCHAR, utf8Slice("apple"), true, utf8Slice("taco"), true)), true));
        assertThat(getDomain(VARCHAR, 10, stringColumnStats(5L, null, "taco"))).isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(VARCHAR, utf8Slice("taco"))), true));
        assertThat(getDomain(VARCHAR, 10, stringColumnStats(5L, "apple", null))).isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(VARCHAR, utf8Slice("apple"))), true));
    }

    @Test
    public void testBoundedVarcharLongerValues()
    {
        // The file holds 'abcd' and 'xyz', and the reader returns 'abc' and 'xyz' through a varchar(3)
        Type varchar3 = createVarcharType(3);
        assertThat(getDomain(varchar3, 10, stringColumnStats(10L, "abcd", "xyz")))
                .isEqualTo(create(ValueSet.ofRanges(range(varchar3, utf8Slice("abc"), true, utf8Slice("xyz"), true)), false));
        assertThat(getDomain(varchar3, 10, stringColumnStats(10L, "abc", "xyz")))
                .isEqualTo(create(ValueSet.ofRanges(range(varchar3, utf8Slice("abc"), true, utf8Slice("xyz"), true)), false));
        assertThat(getDomain(varchar3, 10, stringColumnStats(10L, "abcd", null)))
                .isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(varchar3, utf8Slice("abc"))), false));
        // the cut counts code points, not bytes
        assertThat(getDomain(createVarcharType(2), 10, stringColumnStats(10L, "\u00e9\u00e9\u00e9", "\u00ea")))
                .isEqualTo(create(ValueSet.ofRanges(range(createVarcharType(2), utf8Slice("\u00e9\u00e9"), true, utf8Slice("\u00ea"), true)), false));

        TupleDomainOrcPredicate predicate = TupleDomainOrcPredicate.builder()
                .addColumn(new OrcColumnId(0), singleValue(varchar3, utf8Slice("abc")))
                .build();
        assertThat(predicate.matches(10, new ColumnMetadata<>(List.of(stringColumnStats(10L, "abcd", "xyz"))))).isTrue();
        assertThat(predicate.matches(10, new ColumnMetadata<>(List.of(stringColumnStats(10L, "abd", "xyz"))))).isFalse();
    }

    @Test
    public void testBoundedVarcharBloomFilter()
    {
        Type varchar3 = createVarcharType(3);
        BloomFilter bloomFilter = new BloomFilter(100, 0.01);
        bloomFilter.add(utf8Slice("abcd"));
        bloomFilter.add(utf8Slice("x"));
        ColumnStatistics statistics = stringColumnStats(10L, "abcd", "xyz").withBloomFilter(bloomFilter);

        // 'abc' is how the reader returns 'abcd', so the bloom filter cannot rule it out
        assertThat(bloomPredicate(varchar3, "abc").matches(10, new ColumnMetadata<>(List.of(statistics)))).isTrue();
        // a shorter value is never the result of a cut, so the bloom filter still prunes it
        assertThat(bloomPredicate(varchar3, "ab").matches(10, new ColumnMetadata<>(List.of(statistics)))).isFalse();
        assertThat(bloomPredicate(varchar3, "x").matches(10, new ColumnMetadata<>(List.of(statistics)))).isTrue();
        // unbounded varchar values are read as stored, so the bloom filter prunes as before
        assertThat(bloomPredicate(VARCHAR, "abc").matches(10, new ColumnMetadata<>(List.of(statistics)))).isFalse();
    }

    private static TupleDomainOrcPredicate bloomPredicate(Type type, String value)
    {
        return TupleDomainOrcPredicate.builder()
                .setBloomFiltersEnabled(true)
                .addColumn(new OrcColumnId(0), singleValue(type, utf8Slice(value)))
                .build();
    }

    @Test
    public void testChar()
    {
        assertThat(getDomain(CHAR, 0, null)).isEqualTo(none(CHAR));
        assertThat(getDomain(CHAR, 10, null)).isEqualTo(all(CHAR));

        assertThat(getDomain(CHAR, 0, stringColumnStats(null, null, null))).isEqualTo(none(CHAR));
        assertThat(getDomain(CHAR, 0, stringColumnStats(0L, null, null))).isEqualTo(none(CHAR));
        assertThat(getDomain(CHAR, 0, stringColumnStats(0L, "taco      ", "taco      "))).isEqualTo(none(CHAR));
        assertThat(getDomain(CHAR, 0, stringColumnStats(0L, "taco", "taco      "))).isEqualTo(none(CHAR));

        assertThat(getDomain(CHAR, 10, stringColumnStats(0L, null, null))).isEqualTo(onlyNull(CHAR));
        assertThat(getDomain(CHAR, 10, stringColumnStats(10L, null, null))).isEqualTo(notNull(CHAR));

        assertThat(getDomain(CHAR, 10, stringColumnStats(10L, "taco      ", "taco      "))).isEqualTo(notNull(CHAR));
        assertThat(getDomain(CHAR, 10, stringColumnStats(10L, "taco", "taco      "))).isEqualTo(notNull(CHAR));

        assertThat(getDomain(CHAR, 10, stringColumnStats(10L, "apple     ", "taco      "))).isEqualTo(notNull(CHAR));
        assertThat(getDomain(CHAR, 10, stringColumnStats(10L, "apple     ", "taco"))).isEqualTo(notNull(CHAR));
        assertThat(getDomain(CHAR, 10, stringColumnStats(10L, null, "taco      "))).isEqualTo(notNull(CHAR));
        assertThat(getDomain(CHAR, 10, stringColumnStats(10L, null, "taco"))).isEqualTo(notNull(CHAR));
        assertThat(getDomain(CHAR, 10, stringColumnStats(10L, "apple     ", null))).isEqualTo(notNull(CHAR));
        assertThat(getDomain(CHAR, 10, stringColumnStats(10L, "apple", null))).isEqualTo(notNull(CHAR));

        assertThat(getDomain(CHAR, 10, stringColumnStats(5L, "apple     ", "taco      "))).isEqualTo(all(CHAR));
        assertThat(getDomain(CHAR, 10, stringColumnStats(5L, "apple     ", "taco"))).isEqualTo(all(CHAR));
        assertThat(getDomain(CHAR, 10, stringColumnStats(5L, null, "taco      "))).isEqualTo(all(CHAR));
        assertThat(getDomain(CHAR, 10, stringColumnStats(5L, null, "taco"))).isEqualTo(all(CHAR));
        assertThat(getDomain(CHAR, 10, stringColumnStats(5L, "apple     ", null))).isEqualTo(all(CHAR));
        assertThat(getDomain(CHAR, 10, stringColumnStats(5L, "apple", null))).isEqualTo(all(CHAR));

        assertThat(getDomain(CHAR, 10, stringColumnStats(10L, "\0 ", " "))).isEqualTo(notNull(CHAR));
    }

    private static ColumnStatistics stringColumnStats(Long numberOfValues, String minimum, String maximum)
    {
        Slice minimumSlice = minimum == null ? null : utf8Slice(minimum);
        Slice maximumSlice = maximum == null ? null : utf8Slice(maximum);
        // sum and minAverageValueSizeInBytes are not used in this test; they could be arbitrary numbers
        return new ColumnStatistics(numberOfValues, 10L, null, null, null, null, new StringStatistics(minimumSlice, maximumSlice, 100L), null, null, null, null, null);
    }

    @Test
    public void testDate()
    {
        assertThat(getDomain(DATE, 0, null)).isEqualTo(none(DATE));
        assertThat(getDomain(DATE, 10, null)).isEqualTo(all(DATE));

        assertThat(getDomain(DATE, 0, dateColumnStats(null, null, null))).isEqualTo(none(DATE));
        assertThat(getDomain(DATE, 0, dateColumnStats(0L, null, null))).isEqualTo(none(DATE));
        assertThat(getDomain(DATE, 0, dateColumnStats(0L, 100, 100))).isEqualTo(none(DATE));

        assertThat(getDomain(DATE, 10, dateColumnStats(0L, null, null))).isEqualTo(onlyNull(DATE));
        assertThat(getDomain(DATE, 10, dateColumnStats(10L, null, null))).isEqualTo(notNull(DATE));

        assertThat(getDomain(DATE, 10, dateColumnStats(10L, 100, 100))).isEqualTo(singleValue(DATE, 100L));

        assertThat(getDomain(DATE, 10, dateColumnStats(10L, 0, 100))).isEqualTo(create(ValueSet.ofRanges(range(DATE, 0L, true, 100L, true)), false));
        assertThat(getDomain(DATE, 10, dateColumnStats(10L, null, 100))).isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(DATE, 100L)), false));
        assertThat(getDomain(DATE, 10, dateColumnStats(10L, 0, null))).isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(DATE, 0L)), false));

        assertThat(getDomain(DATE, 10, dateColumnStats(5L, 0, 100))).isEqualTo(create(ValueSet.ofRanges(range(DATE, 0L, true, 100L, true)), true));
        assertThat(getDomain(DATE, 10, dateColumnStats(5L, null, 100))).isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(DATE, 100L)), true));
        assertThat(getDomain(DATE, 10, dateColumnStats(5L, 0, null))).isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(DATE, 0L)), true));
    }

    private static ColumnStatistics dateColumnStats(Long numberOfValues, Integer minimum, Integer maximum)
    {
        return new ColumnStatistics(numberOfValues, 5L, null, null, null, null, null, new DateStatistics(minimum, maximum), null, null, null, null);
    }

    @Test
    public void testTimestampMillis()
    {
        assertThat(getDomain(TIMESTAMP_MILLIS, 0, null))
                .isEqualTo(none(TIMESTAMP_MILLIS));
        assertThat(getDomain(TIMESTAMP_MILLIS, 10, null))
                .isEqualTo(all(TIMESTAMP_MILLIS));

        assertThat(getDomain(TIMESTAMP_MILLIS, 0, timeStampColumnStats(null, null, null)))
                .isEqualTo(none(TIMESTAMP_MILLIS));
        assertThat(getDomain(TIMESTAMP_MILLIS, 0, timeStampColumnStats(0L, null, null)))
                .isEqualTo(none(TIMESTAMP_MILLIS));
        assertThat(getDomain(TIMESTAMP_MILLIS, 0, timeStampColumnStats(0L, 100L, 100L)))
                .isEqualTo(none(TIMESTAMP_MILLIS));

        assertThat(getDomain(TIMESTAMP_MILLIS, 10, timeStampColumnStats(0L, null, null)))
                .isEqualTo(onlyNull(TIMESTAMP_MILLIS));
        assertThat(getDomain(TIMESTAMP_MILLIS, 10, timeStampColumnStats(10L, null, null)))
                .isEqualTo(notNull(TIMESTAMP_MILLIS));

        assertThat(getDomain(TIMESTAMP_MILLIS, 10, timeStampColumnStats(10L, 100L, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(range(TIMESTAMP_MILLIS, 100000L, true, 101000L, true)), false));

        assertThat(getDomain(TIMESTAMP_MILLIS, 10, timeStampColumnStats(10L, 13L, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(range(TIMESTAMP_MILLIS, 13000L, true, 101000L, true)), false));
        assertThat(getDomain(TIMESTAMP_MILLIS, 10, timeStampColumnStats(10L, null, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(TIMESTAMP_MILLIS, 101000L)), false));
        assertThat(getDomain(TIMESTAMP_MILLIS, 10, timeStampColumnStats(10L, 13L, null)))
                .isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(TIMESTAMP_MILLIS, 13000L)), false));

        assertThat(getDomain(TIMESTAMP_MILLIS, 10, timeStampColumnStats(5L, 13L, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(range(TIMESTAMP_MILLIS, 13000L, true, 101000L, true)), true));
        assertThat(getDomain(TIMESTAMP_MILLIS, 10, timeStampColumnStats(5L, null, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(TIMESTAMP_MILLIS, 101000L)), true));
        assertThat(getDomain(TIMESTAMP_MILLIS, 10, timeStampColumnStats(5L, 13L, null)))
                .isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(TIMESTAMP_MILLIS, 13000L)), true));
    }

    @Test
    public void testTimestampMicros()
    {
        assertThat(getDomain(TIMESTAMP_MICROS, 0, null))
                .isEqualTo(none(TIMESTAMP_MICROS));
        assertThat(getDomain(TIMESTAMP_MICROS, 10, null))
                .isEqualTo(all(TIMESTAMP_MICROS));

        assertThat(getDomain(TIMESTAMP_MICROS, 0, timeStampColumnStats(null, null, null)))
                .isEqualTo(none(TIMESTAMP_MICROS));
        assertThat(getDomain(TIMESTAMP_MICROS, 0, timeStampColumnStats(0L, null, null)))
                .isEqualTo(none(TIMESTAMP_MICROS));
        assertThat(getDomain(TIMESTAMP_MICROS, 0, timeStampColumnStats(0L, 100L, 100L)))
                .isEqualTo(none(TIMESTAMP_MICROS));

        assertThat(getDomain(TIMESTAMP_MICROS, 10, timeStampColumnStats(0L, null, null)))
                .isEqualTo(onlyNull(TIMESTAMP_MICROS));
        assertThat(getDomain(TIMESTAMP_MICROS, 10, timeStampColumnStats(10L, null, null)))
                .isEqualTo(notNull(TIMESTAMP_MICROS));

        long low13 = 13_000L;
        long low100 = 100_000L;
        long high100 = 101_000L;

        assertThat(getDomain(TIMESTAMP_MICROS, 10, timeStampColumnStats(10L, 100L, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(range(TIMESTAMP_MICROS, low100, true, high100, true)), false));

        assertThat(getDomain(TIMESTAMP_MICROS, 10, timeStampColumnStats(10L, 13L, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(range(TIMESTAMP_MICROS, low13, true, high100, true)), false));
        assertThat(getDomain(TIMESTAMP_MICROS, 10, timeStampColumnStats(10L, null, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(TIMESTAMP_MICROS, high100)), false));
        assertThat(getDomain(TIMESTAMP_MICROS, 10, timeStampColumnStats(10L, 13L, null)))
                .isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(TIMESTAMP_MICROS, low13)), false));

        assertThat(getDomain(TIMESTAMP_MICROS, 10, timeStampColumnStats(5L, 13L, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(range(TIMESTAMP_MICROS, low13, true, high100, true)), true));
        assertThat(getDomain(TIMESTAMP_MICROS, 10, timeStampColumnStats(5L, null, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(TIMESTAMP_MICROS, high100)), true));
        assertThat(getDomain(TIMESTAMP_MICROS, 10, timeStampColumnStats(5L, 13L, null)))
                .isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(TIMESTAMP_MICROS, low13)), true));
    }

    @Test
    public void testTimestampNanos()
    {
        assertThat(getDomain(TIMESTAMP_NANOS, 0, null))
                .isEqualTo(none(TIMESTAMP_NANOS));
        assertThat(getDomain(TIMESTAMP_NANOS, 10, null))
                .isEqualTo(all(TIMESTAMP_NANOS));

        assertThat(getDomain(TIMESTAMP_NANOS, 0, timeStampColumnStats(null, null, null)))
                .isEqualTo(none(TIMESTAMP_NANOS));
        assertThat(getDomain(TIMESTAMP_NANOS, 0, timeStampColumnStats(0L, null, null)))
                .isEqualTo(none(TIMESTAMP_NANOS));
        assertThat(getDomain(TIMESTAMP_NANOS, 0, timeStampColumnStats(0L, 100L, 100L)))
                .isEqualTo(none(TIMESTAMP_NANOS));

        assertThat(getDomain(TIMESTAMP_NANOS, 10, timeStampColumnStats(0L, null, null)))
                .isEqualTo(onlyNull(TIMESTAMP_NANOS));
        assertThat(getDomain(TIMESTAMP_NANOS, 10, timeStampColumnStats(10L, null, null)))
                .isEqualTo(notNull(TIMESTAMP_NANOS));

        LongTimestamp low13 = new LongTimestamp(13_000L, 0);
        LongTimestamp low100 = new LongTimestamp(100_000L, 0);
        LongTimestamp high100 = new LongTimestamp(101_000L, 0);

        assertThat(getDomain(TIMESTAMP_NANOS, 10, timeStampColumnStats(10L, 100L, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(range(TIMESTAMP_NANOS, low100, true, high100, true)), false));

        assertThat(getDomain(TIMESTAMP_NANOS, 10, timeStampColumnStats(10L, 13L, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(range(TIMESTAMP_NANOS, low13, true, high100, true)), false));
        assertThat(getDomain(TIMESTAMP_NANOS, 10, timeStampColumnStats(10L, null, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(TIMESTAMP_NANOS, high100)), false));
        assertThat(getDomain(TIMESTAMP_NANOS, 10, timeStampColumnStats(10L, 13L, null)))
                .isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(TIMESTAMP_NANOS, low13)), false));

        assertThat(getDomain(TIMESTAMP_NANOS, 10, timeStampColumnStats(5L, 13L, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(range(TIMESTAMP_NANOS, low13, true, high100, true)), true));
        assertThat(getDomain(TIMESTAMP_NANOS, 10, timeStampColumnStats(5L, null, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(TIMESTAMP_NANOS, high100)), true));
        assertThat(getDomain(TIMESTAMP_NANOS, 10, timeStampColumnStats(5L, 13L, null)))
                .isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(TIMESTAMP_NANOS, low13)), true));
    }

    @Test
    public void testInstantMillis()
    {
        assertThat(getDomain(TIMESTAMP_TZ_MILLIS, 0, null))
                .isEqualTo(none(TIMESTAMP_TZ_MILLIS));
        assertThat(getDomain(TIMESTAMP_TZ_MILLIS, 10, null))
                .isEqualTo(all(TIMESTAMP_TZ_MILLIS));

        assertThat(getDomain(TIMESTAMP_TZ_MILLIS, 0, timeStampColumnStats(null, null, null)))
                .isEqualTo(none(TIMESTAMP_TZ_MILLIS));
        assertThat(getDomain(TIMESTAMP_TZ_MILLIS, 0, timeStampColumnStats(0L, null, null)))
                .isEqualTo(none(TIMESTAMP_TZ_MILLIS));
        assertThat(getDomain(TIMESTAMP_TZ_MILLIS, 0, timeStampColumnStats(0L, 100L, 100L)))
                .isEqualTo(none(TIMESTAMP_TZ_MILLIS));

        assertThat(getDomain(TIMESTAMP_TZ_MILLIS, 10, timeStampColumnStats(0L, null, null)))
                .isEqualTo(onlyNull(TIMESTAMP_TZ_MILLIS));
        assertThat(getDomain(TIMESTAMP_TZ_MILLIS, 10, timeStampColumnStats(10L, null, null)))
                .isEqualTo(notNull(TIMESTAMP_TZ_MILLIS));

        long instant13 = packDateTimeWithZone(13, UTC_KEY);
        long instant100 = packDateTimeWithZone(100, UTC_KEY);

        assertThat(getDomain(TIMESTAMP_TZ_MILLIS, 10, timeStampColumnStats(10L, 100L, 100L)))
                .isEqualTo(singleValue(TIMESTAMP_TZ_MILLIS, instant100));

        assertThat(getDomain(TIMESTAMP_TZ_MILLIS, 10, timeStampColumnStats(10L, 13L, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(range(TIMESTAMP_TZ_MILLIS, instant13, true, instant100, true)), false));
        assertThat(getDomain(TIMESTAMP_TZ_MILLIS, 10, timeStampColumnStats(10L, null, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(TIMESTAMP_TZ_MILLIS, instant100)), false));
        assertThat(getDomain(TIMESTAMP_TZ_MILLIS, 10, timeStampColumnStats(10L, 13L, null)))
                .isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(TIMESTAMP_TZ_MILLIS, instant13)), false));

        assertThat(getDomain(TIMESTAMP_TZ_MILLIS, 10, timeStampColumnStats(5L, 13L, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(range(TIMESTAMP_TZ_MILLIS, instant13, true, instant100, true)), true));
        assertThat(getDomain(TIMESTAMP_TZ_MILLIS, 10, timeStampColumnStats(5L, null, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(TIMESTAMP_TZ_MILLIS, instant100)), true));
        assertThat(getDomain(TIMESTAMP_TZ_MILLIS, 10, timeStampColumnStats(5L, 13L, null)))
                .isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(TIMESTAMP_TZ_MILLIS, instant13)), true));
    }

    @Test
    public void testInstantMicros()
    {
        assertThat(getDomain(TIMESTAMP_TZ_MICROS, 0, null))
                .isEqualTo(none(TIMESTAMP_TZ_MICROS));
        assertThat(getDomain(TIMESTAMP_TZ_MICROS, 10, null))
                .isEqualTo(all(TIMESTAMP_TZ_MICROS));

        assertThat(getDomain(TIMESTAMP_TZ_MICROS, 0, timeStampColumnStats(null, null, null)))
                .isEqualTo(none(TIMESTAMP_TZ_MICROS));
        assertThat(getDomain(TIMESTAMP_TZ_MICROS, 0, timeStampColumnStats(0L, null, null)))
                .isEqualTo(none(TIMESTAMP_TZ_MICROS));
        assertThat(getDomain(TIMESTAMP_TZ_MICROS, 0, timeStampColumnStats(0L, 100L, 100L)))
                .isEqualTo(none(TIMESTAMP_TZ_MICROS));

        assertThat(getDomain(TIMESTAMP_TZ_MICROS, 10, timeStampColumnStats(0L, null, null)))
                .isEqualTo(onlyNull(TIMESTAMP_TZ_MICROS));
        assertThat(getDomain(TIMESTAMP_TZ_MICROS, 10, timeStampColumnStats(10L, null, null)))
                .isEqualTo(notNull(TIMESTAMP_TZ_MICROS));

        LongTimestampWithTimeZone low13 = LongTimestampWithTimeZone.fromEpochMillisAndFraction(13L, 0, UTC_KEY);
        LongTimestampWithTimeZone low100 = LongTimestampWithTimeZone.fromEpochMillisAndFraction(100L, 0, UTC_KEY);
        LongTimestampWithTimeZone high100 = LongTimestampWithTimeZone.fromEpochMillisAndFraction(100L, 999_000_000, UTC_KEY);

        assertThat(getDomain(TIMESTAMP_TZ_MICROS, 10, timeStampColumnStats(10L, 100L, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(range(TIMESTAMP_TZ_MICROS, low100, true, high100, true)), false));

        assertThat(getDomain(TIMESTAMP_TZ_MICROS, 10, timeStampColumnStats(10L, 13L, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(range(TIMESTAMP_TZ_MICROS, low13, true, high100, true)), false));
        assertThat(getDomain(TIMESTAMP_TZ_MICROS, 10, timeStampColumnStats(10L, null, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(TIMESTAMP_TZ_MICROS, high100)), false));
        assertThat(getDomain(TIMESTAMP_TZ_MICROS, 10, timeStampColumnStats(10L, 13L, null)))
                .isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(TIMESTAMP_TZ_MICROS, low13)), false));

        assertThat(getDomain(TIMESTAMP_TZ_MICROS, 10, timeStampColumnStats(5L, 13L, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(range(TIMESTAMP_TZ_MICROS, low13, true, high100, true)), true));
        assertThat(getDomain(TIMESTAMP_TZ_MICROS, 10, timeStampColumnStats(5L, null, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(TIMESTAMP_TZ_MICROS, high100)), true));
        assertThat(getDomain(TIMESTAMP_TZ_MICROS, 10, timeStampColumnStats(5L, 13L, null)))
                .isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(TIMESTAMP_TZ_MICROS, low13)), true));
    }

    @Test
    public void testInstantNanos()
    {
        assertThat(getDomain(TIMESTAMP_TZ_NANOS, 0, null))
                .isEqualTo(none(TIMESTAMP_TZ_NANOS));
        assertThat(getDomain(TIMESTAMP_TZ_NANOS, 10, null))
                .isEqualTo(all(TIMESTAMP_TZ_NANOS));

        assertThat(getDomain(TIMESTAMP_TZ_NANOS, 0, timeStampColumnStats(null, null, null)))
                .isEqualTo(none(TIMESTAMP_TZ_NANOS));
        assertThat(getDomain(TIMESTAMP_TZ_NANOS, 0, timeStampColumnStats(0L, null, null)))
                .isEqualTo(none(TIMESTAMP_TZ_NANOS));
        assertThat(getDomain(TIMESTAMP_TZ_NANOS, 0, timeStampColumnStats(0L, 100L, 100L)))
                .isEqualTo(none(TIMESTAMP_TZ_NANOS));

        assertThat(getDomain(TIMESTAMP_TZ_NANOS, 10, timeStampColumnStats(0L, null, null)))
                .isEqualTo(onlyNull(TIMESTAMP_TZ_NANOS));
        assertThat(getDomain(TIMESTAMP_TZ_NANOS, 10, timeStampColumnStats(10L, null, null)))
                .isEqualTo(notNull(TIMESTAMP_TZ_NANOS));

        LongTimestampWithTimeZone low13 = LongTimestampWithTimeZone.fromEpochMillisAndFraction(13L, 0, UTC_KEY);
        LongTimestampWithTimeZone low100 = LongTimestampWithTimeZone.fromEpochMillisAndFraction(100L, 0, UTC_KEY);
        LongTimestampWithTimeZone high100 = LongTimestampWithTimeZone.fromEpochMillisAndFraction(100L, 999_999_000, UTC_KEY);

        assertThat(getDomain(TIMESTAMP_TZ_NANOS, 10, timeStampColumnStats(10L, 100L, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(range(TIMESTAMP_TZ_NANOS, low100, true, high100, true)), false));

        assertThat(getDomain(TIMESTAMP_TZ_NANOS, 10, timeStampColumnStats(10L, 13L, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(range(TIMESTAMP_TZ_NANOS, low13, true, high100, true)), false));
        assertThat(getDomain(TIMESTAMP_TZ_NANOS, 10, timeStampColumnStats(10L, null, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(TIMESTAMP_TZ_NANOS, high100)), false));
        assertThat(getDomain(TIMESTAMP_TZ_NANOS, 10, timeStampColumnStats(10L, 13L, null)))
                .isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(TIMESTAMP_TZ_NANOS, low13)), false));

        assertThat(getDomain(TIMESTAMP_TZ_NANOS, 10, timeStampColumnStats(5L, 13L, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(range(TIMESTAMP_TZ_NANOS, low13, true, high100, true)), true));
        assertThat(getDomain(TIMESTAMP_TZ_NANOS, 10, timeStampColumnStats(5L, null, 100L)))
                .isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(TIMESTAMP_TZ_NANOS, high100)), true));
        assertThat(getDomain(TIMESTAMP_TZ_NANOS, 10, timeStampColumnStats(5L, 13L, null)))
                .isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(TIMESTAMP_TZ_NANOS, low13)), true));
    }

    private static ColumnStatistics timeStampColumnStats(Long numberOfValues, Long minimum, Long maximum)
    {
        return new ColumnStatistics(numberOfValues, 5L, null, null, null, null, null, null, new TimestampStatistics(minimum, maximum), null, null, null);
    }

    @Test
    public void testDecimal()
    {
        assertThat(getDomain(SHORT_DECIMAL, 0, null)).isEqualTo(none(SHORT_DECIMAL));
        assertThat(getDomain(LONG_DECIMAL, 10, null)).isEqualTo(all(LONG_DECIMAL));

        assertThat(getDomain(SHORT_DECIMAL, 0, decimalColumnStats(null, null, null))).isEqualTo(none(SHORT_DECIMAL));
        assertThat(getDomain(LONG_DECIMAL, 0, decimalColumnStats(0L, null, null))).isEqualTo(none(LONG_DECIMAL));
        assertThat(getDomain(SHORT_DECIMAL, 0, decimalColumnStats(0L, "-999.99", "999.99"))).isEqualTo(none(SHORT_DECIMAL));

        assertThat(getDomain(LONG_DECIMAL, 10, decimalColumnStats(0L, null, null))).isEqualTo(onlyNull(LONG_DECIMAL));
        assertThat(getDomain(SHORT_DECIMAL, 10, decimalColumnStats(10L, null, null))).isEqualTo(notNull(SHORT_DECIMAL));

        assertThat(getDomain(SHORT_DECIMAL, 10, decimalColumnStats(10L, "999.99", "999.99"))).isEqualTo(singleValue(SHORT_DECIMAL, shortDecimal("999.99")));
        assertThat(getDomain(SHORT_DECIMAL, 10, decimalColumnStats(10L, "999.9", "999.9"))).isEqualTo(singleValue(SHORT_DECIMAL, shortDecimal("999.90")));
        assertThat(getDomain(LONG_DECIMAL, 10, decimalColumnStats(10L, "1234567890.0987654321", "1234567890.0987654321"))).isEqualTo(singleValue(LONG_DECIMAL, longDecimal("1234567890.0987654321")));

        assertThat(getDomain(SHORT_DECIMAL, 10, decimalColumnStats(10L, "-999.99", "999.99"))).isEqualTo(create(ValueSet.ofRanges(range(SHORT_DECIMAL, shortDecimal("-999.99"), true, shortDecimal("999.99"), true)), false));
        assertThat(getDomain(SHORT_DECIMAL, 10, decimalColumnStats(10L, "10.5", "20"))).isEqualTo(create(ValueSet.ofRanges(range(SHORT_DECIMAL, shortDecimal("10.50"), true, shortDecimal("20.00"), true)), false));
        assertThat(getDomain(SHORT_DECIMAL, 10, decimalColumnStats(10L, null, "999.99"))).isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(SHORT_DECIMAL, shortDecimal("999.99"))), false));
        assertThat(getDomain(SHORT_DECIMAL, 10, decimalColumnStats(10L, "-999.99", null))).isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(SHORT_DECIMAL, shortDecimal("-999.99"))), false));

        assertThat(getDomain(LONG_DECIMAL, 10, decimalColumnStats(10L, "-1234567890.0987654321", "1234567890.0987654321"))).isEqualTo(create(ValueSet.ofRanges(range(LONG_DECIMAL, longDecimal("-1234567890.0987654321"), true, longDecimal("1234567890.0987654321"), true)), false));
        assertThat(getDomain(LONG_DECIMAL, 10, decimalColumnStats(10L, null, "1234567890.0987654321"))).isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(LONG_DECIMAL, longDecimal("1234567890.0987654321"))), false));
        assertThat(getDomain(LONG_DECIMAL, 10, decimalColumnStats(10L, "-1234567890.0987654321", null))).isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(LONG_DECIMAL, longDecimal("-1234567890.0987654321"))), false));

        assertThat(getDomain(SHORT_DECIMAL, 10, decimalColumnStats(5L, "-999.99", "999.99"))).isEqualTo(create(ValueSet.ofRanges(range(SHORT_DECIMAL, shortDecimal("-999.99"), true, shortDecimal("999.99"), true)), true));
        assertThat(getDomain(SHORT_DECIMAL, 10, decimalColumnStats(5L, null, "999.99"))).isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(SHORT_DECIMAL, shortDecimal("999.99"))), true));
        assertThat(getDomain(SHORT_DECIMAL, 10, decimalColumnStats(5L, "-999.99", null))).isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(SHORT_DECIMAL, shortDecimal("-999.99"))), true));

        assertThat(getDomain(LONG_DECIMAL, 10, decimalColumnStats(5L, "-1234567890.0987654321", "1234567890.0987654321"))).isEqualTo(create(ValueSet.ofRanges(range(LONG_DECIMAL, longDecimal("-1234567890.0987654321"), true, longDecimal("1234567890.0987654321"), true)), true));
        assertThat(getDomain(LONG_DECIMAL, 10, decimalColumnStats(5L, null, "1234567890.0987654321"))).isEqualTo(create(ValueSet.ofRanges(lessThanOrEqual(LONG_DECIMAL, longDecimal("1234567890.0987654321"))), true));
        assertThat(getDomain(LONG_DECIMAL, 10, decimalColumnStats(5L, "-1234567890.0987654321", null))).isEqualTo(create(ValueSet.ofRanges(greaterThanOrEqual(LONG_DECIMAL, longDecimal("-1234567890.0987654321"))), true));
    }

    private static ColumnStatistics decimalColumnStats(Long numberOfValues, String minimum, String maximum)
    {
        BigDecimal minimumDecimal = minimum == null ? null : new BigDecimal(minimum);
        BigDecimal maximumDecimal = maximum == null ? null : new BigDecimal(maximum);
        return new ColumnStatistics(numberOfValues, 9L, null, null, null, null, null, null, null, new DecimalStatistics(minimumDecimal, maximumDecimal, SHORT_DECIMAL_VALUE_BYTES), null, null);
    }

    @Test
    public void testBinary()
    {
        assertThat(getDomain(VARBINARY, 0, null)).isEqualTo(none(VARBINARY));
        assertThat(getDomain(VARBINARY, 10, null)).isEqualTo(all(VARBINARY));

        assertThat(getDomain(VARBINARY, 0, binaryColumnStats(null))).isEqualTo(none(VARBINARY));
        assertThat(getDomain(VARBINARY, 0, binaryColumnStats(0L))).isEqualTo(none(VARBINARY));
        assertThat(getDomain(VARBINARY, 0, binaryColumnStats(0L))).isEqualTo(none(VARBINARY));

        assertThat(getDomain(VARBINARY, 10, binaryColumnStats(0L))).isEqualTo(onlyNull(VARBINARY));
        assertThat(getDomain(VARBINARY, 10, binaryColumnStats(10L))).isEqualTo(notNull(VARBINARY));

        assertThat(getDomain(VARBINARY, 20, binaryColumnStats(10L))).isEqualTo(all(VARBINARY));
    }

    private static ColumnStatistics binaryColumnStats(Long numberOfValues)
    {
        // sum and minAverageValueSizeInBytes are not used in this test; they could be arbitrary numbers
        return new ColumnStatistics(numberOfValues, 10L, null, null, null, null, null, null, null, null, new BinaryStatistics(100L), null);
    }

    private static Long shortDecimal(String value)
    {
        return new BigDecimal(value).unscaledValue().longValue();
    }

    private static Int128 longDecimal(String value)
    {
        return Decimals.valueOf(new BigDecimal(value));
    }
}
