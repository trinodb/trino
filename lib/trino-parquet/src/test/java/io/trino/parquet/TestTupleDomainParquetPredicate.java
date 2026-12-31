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
package io.trino.parquet;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.math.LongMath;
import io.airlift.log.Logging;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.metadata.PrunedBlockMetadata;
import io.trino.parquet.predicate.DictionaryDescriptor;
import io.trino.parquet.predicate.TupleDomainParquetPredicate;
import io.trino.parquet.predicate.TupleDomainParquetPredicate.GuardedDomain;
import io.trino.parquet.reader.TestingParquetDataSource;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import org.apache.parquet.bytes.BytesUtils;
import org.apache.parquet.bytes.LittleEndianDataOutputStream;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.statistics.BinaryStatistics;
import org.apache.parquet.column.statistics.BooleanStatistics;
import org.apache.parquet.column.statistics.DoubleStatistics;
import org.apache.parquet.column.statistics.FloatStatistics;
import org.apache.parquet.column.statistics.IntStatistics;
import org.apache.parquet.column.statistics.LongStatistics;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.column.values.bloomfilter.BlockSplitBloomFilter;
import org.apache.parquet.column.values.bloomfilter.BloomFilter;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.internal.column.columnindex.BoundaryOrder;
import org.apache.parquet.internal.column.columnindex.ColumnIndex;
import org.apache.parquet.internal.column.columnindex.ColumnIndexBuilder;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.joda.time.DateTimeZone;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.log.Level.ERROR;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.parquet.ParquetEncoding.PLAIN_DICTIONARY;
import static io.trino.parquet.ParquetTimestampUtils.JULIAN_EPOCH_OFFSET_DAYS;
import static io.trino.parquet.ParquetTypeUtils.paddingBigInteger;
import static io.trino.parquet.metadata.PrunedBlockMetadata.createPrunedColumnsMetadata;
import static io.trino.parquet.predicate.TupleDomainParquetPredicate.checkInBloomFilter;
import static io.trino.parquet.predicate.TupleDomainParquetPredicate.getDomain;
import static io.trino.spi.predicate.Domain.all;
import static io.trino.spi.predicate.Domain.create;
import static io.trino.spi.predicate.Domain.notNull;
import static io.trino.spi.predicate.Domain.onlyNull;
import static io.trino.spi.predicate.Domain.singleValue;
import static io.trino.spi.predicate.Range.greaterThan;
import static io.trino.spi.predicate.Range.lessThan;
import static io.trino.spi.predicate.Range.range;
import static io.trino.spi.predicate.TupleDomain.withColumnDomains;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.LongTimestampWithTimeZone.fromEpochMillisAndFraction;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeType.TIME_MICROS;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampType.MAX_SHORT_PRECISION;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.Timestamps.round;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createUnboundedVarcharType;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static java.lang.Float.NaN;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.lang.Math.toIntExact;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.time.temporal.ChronoField.MICRO_OF_SECOND;
import static java.util.Arrays.asList;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.parquet.hadoop.metadata.CompressionCodecName.UNCOMPRESSED;
import static org.apache.parquet.schema.LogicalTypeAnnotation.decimalType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.intType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT96;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.joda.time.DateTimeZone.UTC;

public class TestTupleDomainParquetPredicate
{
    static {
        Logging logging = Logging.initialize();
        // Tests intentionally store small precision decimals as INT64, which Parquet warns about on every write
        logging.setLevel("org.apache.parquet.schema", ERROR);
    }

    private static final ParquetDataSourceId ID = new ParquetDataSourceId("testFile");

    @Test
    public void testBinaryBloomFilterMembership()
    {
        Random random = new Random(0);
        BloomFilter bloomFilter = new BlockSplitBloomFilter(16 * 1024);
        for (int length = 0; length <= 1024; length++) {
            byte[] bytes = new byte[length + 11];
            random.nextBytes(bytes);
            Slice value = Slices.wrappedBuffer(bytes, 7, length);
            long hash = bloomFilter.hash(Binary.fromConstantByteArray(value.getBytes()));
            for (Type type : List.of(VARCHAR, VARBINARY)) {
                assertThat(checkInBloomFilter(bloomFilter, value, type)).isEqualTo(bloomFilter.findHash(hash));
            }
            if (length == 16) {
                assertThat(checkInBloomFilter(bloomFilter, value, UUID)).isEqualTo(bloomFilter.findHash(hash));
            }
            bloomFilter.insertHash(hash);
            assertThat(checkInBloomFilter(bloomFilter, value, VARCHAR)).isTrue();
            assertThat(checkInBloomFilter(bloomFilter, value, VARBINARY)).isTrue();
            if (length == 16) {
                assertThat(checkInBloomFilter(bloomFilter, value, UUID)).isTrue();
            }
        }
    }

    @Test
    public void testNaNBloomFilterMembership()
    {
        BloomFilter bloom = new BlockSplitBloomFilter(1024);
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
            BloomFilter doubleBloomFilter = new BlockSplitBloomFilter(1024);
            assertThat(checkInBloomFilter(doubleBloomFilter, zero, DOUBLE)).isFalse();
            doubleBloomFilter.insertHash(doubleBloomFilter.hash(zero));
            assertThat(checkInBloomFilter(doubleBloomFilter, 0.0, DOUBLE)).isTrue();
            assertThat(checkInBloomFilter(doubleBloomFilter, -0.0, DOUBLE)).isTrue();

            BloomFilter realBloomFilter = new BlockSplitBloomFilter(1024);
            assertThat(checkInBloomFilter(realBloomFilter, (long) floatToRawIntBits((float) zero), REAL)).isFalse();
            realBloomFilter.insertHash(realBloomFilter.hash((float) zero));
            assertThat(checkInBloomFilter(realBloomFilter, (long) floatToRawIntBits(0.0f), REAL)).isTrue();
            assertThat(checkInBloomFilter(realBloomFilter, (long) floatToRawIntBits(-0.0f), REAL)).isTrue();
        }
    }

    @Test
    public void testSkipNaNBloomFilter()
            throws Exception
    {
        for (Type type : List.of(DOUBLE, REAL)) {
            List<Object> values = new ArrayList<>();
            for (int value = 0; value < 10_000; value++) {
                values.add(type.equals(DOUBLE) ? (Object) (double) value : (long) floatToRawIntBits((float) value));
            }
            values.add(type.equals(DOUBLE) ? (Object) Double.NaN : (long) floatToRawIntBits(Float.NaN));
            Domain domain = create(ValueSet.copyOf(type, values), false);
            ColumnDescriptor nanColumn = new ColumnDescriptor(new String[] {"nan"}, Types.required(type.equals(DOUBLE) ? PrimitiveTypeName.DOUBLE : FLOAT).named("nan"), 0, 0);
            ColumnDescriptor otherColumn = new ColumnDescriptor(new String[] {"other"}, Types.required(INT64).named("other"), 0, 0);
            List<ColumnPath> requested = new ArrayList<>();
            BloomFilterStore store = recordingBloomFilterStore(requested, new BlockSplitBloomFilter(1024));
            TupleDomainParquetPredicate predicate = new TupleDomainParquetPredicate(
                    withColumnDomains(ImmutableMap.of(nanColumn, domain)), List.of(nanColumn), UTC);
            assertThat(predicate.matches(store, 256)).isTrue();
            assertThat(requested).isEmpty();

            // A skipped NaN column must not prevent another column's bloom filter from pruning.
            predicate = new TupleDomainParquetPredicate(
                    withColumnDomains(ImmutableMap.of(nanColumn, domain, otherColumn, singleValue(BIGINT, 42L))), List.of(nanColumn, otherColumn), UTC);
            assertThat(predicate.matches(store, 256)).isFalse();
            assertThat(requested).containsExactly(ColumnPath.get(otherColumn.getPath()));
        }
    }

    @Test
    public void testBloomFilterForExpandedDateRange()
            throws Exception
    {
        ColumnDescriptor column = new ColumnDescriptor(new String[] {"date"}, Types.required(INT32).named("date"), 0, 0);
        TupleDomainParquetPredicate predicate = new TupleDomainParquetPredicate(
                withColumnDomains(ImmutableMap.of(column, create(ValueSet.ofRanges(range(DATE, 10L, true, 12L, true)), false))), ImmutableList.of(column), UTC);
        List<ColumnPath> requested = new ArrayList<>();
        assertThat(predicate.matches(recordingBloomFilterStore(requested, intBloomFilter(11)), 256)).isTrue();
        assertThat(predicate.matches(recordingBloomFilterStore(requested, intBloomFilter(20)), 256)).isFalse();
        assertThat(requested).hasSize(2);
    }

    @Test
    public void testSkipBloomFilterForUnsupportedType()
            throws Exception
    {
        ColumnDescriptor column = new ColumnDescriptor(new String[] {"column"}, Types.required(INT64).named("column"), 0, 0);
        for (Domain domain : ImmutableList.of(
                singleValue(TIMESTAMP_MICROS, 42L),
                singleValue(TIME_MICROS, 42_000_000L),
                singleValue(createDecimalType(10, 2), 42L),
                singleValue(BOOLEAN, true))) {
            List<ColumnPath> requested = new ArrayList<>();
            TupleDomainParquetPredicate predicate = new TupleDomainParquetPredicate(
                    withColumnDomains(ImmutableMap.of(column, domain)), ImmutableList.of(column), UTC);
            assertThat(predicate.matches(recordingBloomFilterStore(requested, new BlockSplitBloomFilter(1024)), 256)).isTrue();
            assertThat(requested).isEmpty();
        }
    }

    @Test
    public void testSkipBloomFilterOfWidenedColumn()
            throws Exception
    {
        // The reader widens these columns, so a lookup hashes other bytes than the writer hashed for the stored value
        BloomFilter hasher = new BlockSplitBloomFilter(1024);
        assertSkipsBloomFilter(Types.required(INT32).named("column"), singleValue(BIGINT, 1L), hasher.hash(1));
        for (Type type : ImmutableList.of(TINYINT, SMALLINT, INTEGER)) {
            assertSkipsBloomFilter(Types.required(INT64).named("column"), singleValue(type, 1L), hasher.hash(1L));
        }
        assertSkipsBloomFilter(Types.required(INT32).named("column"), singleValue(DOUBLE, 1.0), hasher.hash(1));
        assertSkipsBloomFilter(Types.required(INT32).named("column"), singleValue(VARCHAR, utf8Slice("1")), hasher.hash(1));
        assertSkipsBloomFilter(Types.required(FLOAT).named("column"), singleValue(DOUBLE, 1.5), hasher.hash(1.5f));
        assertSkipsBloomFilter(
                Types.required(BINARY).as(decimalType(0, 10)).named("column"),
                singleValue(BIGINT, 1L),
                hasher.hash(Binary.fromConstantByteArray(new byte[] {1})));
        assertSkipsBloomFilter(
                Types.required(BINARY).as(decimalType(0, 10)).named("column"),
                singleValue(VARCHAR, utf8Slice("1")),
                hasher.hash(Binary.fromConstantByteArray(new byte[] {1})));
    }

    private static void assertSkipsBloomFilter(PrimitiveType parquetType, Domain domain, long storedValueHash)
            throws IOException
    {
        BloomFilter bloomFilter = new BlockSplitBloomFilter(1024);
        bloomFilter.insertHash(storedValueHash);
        ColumnDescriptor column = new ColumnDescriptor(new String[] {"column"}, parquetType, 0, 0);
        List<ColumnPath> requested = new ArrayList<>();
        BloomFilterStore store = recordingBloomFilterStore(requested, bloomFilter);
        TupleDomainParquetPredicate predicate = new TupleDomainParquetPredicate(
                withColumnDomains(ImmutableMap.of(column, domain)), ImmutableList.of(column), UTC);
        assertThat(predicate.matches(store, 256)).isTrue();
        assertThat(requested).isEmpty();

        // A skipped column must not prevent the filter of a column read as stored from pruning
        ColumnDescriptor otherColumn = new ColumnDescriptor(new String[] {"other"}, Types.required(INT64).named("other"), 0, 0);
        predicate = new TupleDomainParquetPredicate(
                withColumnDomains(ImmutableMap.of(column, domain, otherColumn, singleValue(BIGINT, 42L))), ImmutableList.of(column, otherColumn), UTC);
        assertThat(predicate.matches(store, 256)).isFalse();
        assertThat(requested).containsExactly(ColumnPath.get(otherColumn.getPath()));
    }

    private static BloomFilterStore recordingBloomFilterStore(List<ColumnPath> requested, BloomFilter bloomFilter)
            throws IOException
    {
        return new BloomFilterStore(
                new TestingParquetDataSource(EMPTY_SLICE, ParquetReaderOptions.defaultOptions()),
                new BlockMetadata(0, 10, ImmutableList.of()),
                ImmutableSet.of(),
                Optional.empty())
        {
            @Override
            public Optional<BloomFilter> getBloomFilter(ColumnPath columnPath)
            {
                requested.add(columnPath);
                return Optional.of(bloomFilter);
            }
        };
    }

    private static BloomFilter intBloomFilter(int value)
    {
        BloomFilter bloomFilter = new BlockSplitBloomFilter(1024);
        bloomFilter.insertHash(bloomFilter.hash(value));
        return bloomFilter;
    }

    @Test
    public void testBoolean()
            throws ParquetCorruptionException
    {
        ColumnDescriptor columnDescriptor = createColumnDescriptor(PrimitiveTypeName.BOOLEAN, "BooleanColumn");
        assertThat(getDomain(columnDescriptor, BOOLEAN, 0L, null, ID, UTC)).isEqualTo(all(BOOLEAN));

        assertThat(getDomain(columnDescriptor, BOOLEAN, 10, booleanColumnStats(true, true), ID, UTC)).isEqualTo(singleValue(BOOLEAN, true));
        assertThat(getDomain(columnDescriptor, BOOLEAN, 10, booleanColumnStats(false, false), ID, UTC)).isEqualTo(singleValue(BOOLEAN, false));

        assertThat(getDomain(columnDescriptor, BOOLEAN, 20, booleanColumnStats(false, true), ID, UTC)).isEqualTo(all(BOOLEAN));
    }

    private static BooleanStatistics booleanColumnStats(boolean minimum, boolean maximum)
    {
        return (BooleanStatistics) Statistics.getBuilderForReading(Types.optional(PrimitiveTypeName.BOOLEAN).named("BooleanColumn"))
                .withMin(BytesUtils.booleanToBytes(minimum))
                .withMax(BytesUtils.booleanToBytes(maximum))
                .withNumNulls(0)
                .build();
    }

    @Test
    public void testBigint()
            throws ParquetCorruptionException
    {
        ColumnDescriptor columnDescriptor = createColumnDescriptor(INT64, "BigintColumn");
        assertThat(getDomain(columnDescriptor, BIGINT, 0, null, ID, UTC)).isEqualTo(all(BIGINT));

        assertThat(getDomain(columnDescriptor, BIGINT, 10, longColumnStats(100L, 100L), ID, UTC)).isEqualTo(singleValue(BIGINT, 100L));

        assertThat(getDomain(columnDescriptor, BIGINT, 10, longColumnStats(0L, 100L), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(BIGINT, 0L, true, 100L, true)), false));

        assertThat(getDomain(columnDescriptor, BIGINT, 20, longOnlyNullsStats(10), ID, UTC)).isEqualTo(all(BIGINT));
        assertThat(getDomain(columnDescriptor, BIGINT, 20, longOnlyNullsStats(20), ID, UTC)).isEqualTo(onlyNull(BIGINT));
        // fail on corrupted statistics
        assertThatExceptionOfType(ParquetCorruptionException.class)
                .isThrownBy(() -> getDomain(columnDescriptor, BIGINT, 10, longColumnStats(100L, 10L), ID, UTC))
                .withMessage("Malformed Parquet file. Corrupted statistics for column \"[] required int64 BigintColumn\": [min: 100, max: 10, num_nulls: 0] [testFile]");
    }

    @Test
    public void testInteger()
            throws ParquetCorruptionException
    {
        ColumnDescriptor columnDescriptor = createColumnDescriptor(INT32, "IntegerColumn");
        assertThat(getDomain(columnDescriptor, INTEGER, 0, null, ID, UTC)).isEqualTo(all(INTEGER));

        assertThat(getDomain(columnDescriptor, INTEGER, 10, longColumnStats(100, 100), ID, UTC)).isEqualTo(singleValue(INTEGER, 100L));

        assertThat(getDomain(columnDescriptor, INTEGER, 10, longColumnStats(0, 100), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(INTEGER, 0L, true, 100L, true)), false));

        assertThat(getDomain(columnDescriptor, INTEGER, 20, longColumnStats(0, 2147483648L), ID, UTC)).isEqualTo(notNull(INTEGER));

        assertThat(getDomain(columnDescriptor, INTEGER, 20, longOnlyNullsStats(10), ID, UTC)).isEqualTo(create(ValueSet.all(INTEGER), true));
        // fail on corrupted statistics
        assertThatExceptionOfType(ParquetCorruptionException.class)
                .isThrownBy(() -> getDomain(columnDescriptor, INTEGER, 10, longColumnStats(2147483648L, 10), ID, UTC))
                .withMessage("Malformed Parquet file. Corrupted statistics for column \"[] required int32 IntegerColumn\": [min: 2147483648, max: 10, num_nulls: 0] [testFile]");
    }

    @Test
    public void testSmallint()
            throws ParquetCorruptionException
    {
        ColumnDescriptor columnDescriptor = createColumnDescriptor(INT32, "SmallintColumn");
        assertThat(getDomain(columnDescriptor, SMALLINT, 0, null, ID, UTC)).isEqualTo(all(SMALLINT));

        assertThat(getDomain(columnDescriptor, SMALLINT, 10, longColumnStats(100, 100), ID, UTC)).isEqualTo(singleValue(SMALLINT, 100L));

        assertThat(getDomain(columnDescriptor, SMALLINT, 10, longColumnStats(0, 100), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(SMALLINT, 0L, true, 100L, true)), false));

        assertThat(getDomain(columnDescriptor, SMALLINT, 20, longColumnStats(0, 2147483648L), ID, UTC)).isEqualTo(notNull(SMALLINT));

        assertThat(getDomain(columnDescriptor, SMALLINT, 20, longOnlyNullsStats(10), ID, UTC)).isEqualTo(create(ValueSet.all(SMALLINT), true));
        // fail on corrupted statistics
        assertThatExceptionOfType(ParquetCorruptionException.class)
                .isThrownBy(() -> getDomain(columnDescriptor, SMALLINT, 10, longColumnStats(2147483648L, 10), ID, UTC))
                .withMessage("Malformed Parquet file. Corrupted statistics for column \"[] required int32 SmallintColumn\": [min: 2147483648, max: 10, num_nulls: 0] [testFile]");
    }

    @Test
    public void testTinyint()
            throws ParquetCorruptionException
    {
        ColumnDescriptor columnDescriptor = createColumnDescriptor(INT32, "TinyintColumn");
        assertThat(getDomain(columnDescriptor, TINYINT, 0, null, ID, UTC)).isEqualTo(all(TINYINT));

        assertThat(getDomain(columnDescriptor, TINYINT, 10, longColumnStats(100, 100), ID, UTC)).isEqualTo(singleValue(TINYINT, 100L));

        assertThat(getDomain(columnDescriptor, TINYINT, 10, longColumnStats(0, 100), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(TINYINT, 0L, true, 100L, true)), false));

        assertThat(getDomain(columnDescriptor, TINYINT, 20, longColumnStats(0, 2147483648L), ID, UTC)).isEqualTo(notNull(TINYINT));

        assertThat(getDomain(columnDescriptor, TINYINT, 20, longOnlyNullsStats(10), ID, UTC)).isEqualTo(create(ValueSet.all(TINYINT), true));
        // fail on corrupted statistics
        assertThatExceptionOfType(ParquetCorruptionException.class)
                .isThrownBy(() -> getDomain(columnDescriptor, TINYINT, 10, longColumnStats(2147483648L, 10), ID, UTC))
                .withMessage("Malformed Parquet file. Corrupted statistics for column \"[] required int32 TinyintColumn\": [min: 2147483648, max: 10, num_nulls: 0] [testFile]");
    }

    @Test
    public void testUnsignedInteger()
            throws ParquetCorruptionException
    {
        // A file orders the statistics of an unsigned column as unsigned, while the reader returns the stored bits as a signed value
        ColumnDescriptor columnDescriptor = createColumnDescriptor(INT32, intType(32, false), "UnsignedIntegerColumn");
        assertThat(getDomain(columnDescriptor, BIGINT, 10, intColumnStats(0, 0), ID, UTC)).isEqualTo(singleValue(BIGINT, 0L));
        assertThat(getDomain(columnDescriptor, BIGINT, 10, intColumnStats(0, 100), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(BIGINT, 0L, true, 100L, true)), false));
        // 3000000000 and 4294967295 are read as -1294967296 and -1
        assertThat(getDomain(columnDescriptor, BIGINT, 10, intColumnStats((int) 3000000000L, (int) 4294967295L), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(BIGINT, -1294967296L, true, -1L, true)), false));

        // 0 and 4294967295 straddle the sign bit, so the values between them are read on both sides of zero
        assertThat(getDomain(columnDescriptor, BIGINT, 10, intColumnStats(0, (int) 4294967295L), ID, UTC)).isEqualTo(notNull(BIGINT));
        assertThat(getDomain(columnDescriptor, INTEGER, 10, intColumnStats(0, (int) 4294967295L), ID, UTC)).isEqualTo(notNull(INTEGER));
        // a coercion to a narrower decimal reads the values that overflow it as null
        assertThat(getDomain(columnDescriptor, createDecimalType(10, 0), 10, intColumnStats(0, (int) 4294967295L), ID, UTC)).isEqualTo(Domain.all(createDecimalType(10, 0)));
        // as do 0 and 18446744073709551615, stored as the bits of -1
        ColumnDescriptor unsignedBigintDescriptor = createColumnDescriptor(INT64, intType(64, false), "UnsignedBigintColumn");
        assertThat(getDomain(unsignedBigintDescriptor, BIGINT, 10, longColumnStats(0, -1), ID, UTC)).isEqualTo(notNull(BIGINT));
        assertThat(getDomain(unsignedBigintDescriptor, createDecimalType(20, 0), 10, longColumnStats(0, -1), ID, UTC)).isEqualTo(notNull(createDecimalType(20, 0)));

        // a decimal with a scale gets bounds scaled the way the reader scales its values, which keeps their signs
        assertThat(getDomain(columnDescriptor, createDecimalType(10, 1), 10, intColumnStats(1, 2), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(createDecimalType(10, 1), 10L, true, 20L, true)), false));
        assertThat(getDomain(columnDescriptor, createDecimalType(10, 1), 10, intColumnStats(0, (int) 4294967295L), ID, UTC)).isEqualTo(Domain.all(createDecimalType(10, 1)));

        // bounds inverted in unsigned order too are corrupted
        assertThatExceptionOfType(ParquetCorruptionException.class)
                .isThrownBy(() -> getDomain(columnDescriptor, BIGINT, 10, intColumnStats(10, 5), ID, UTC))
                .withMessage("Malformed Parquet file. Corrupted statistics for column \"[] required int32 UnsignedIntegerColumn (INTEGER(32,false))\": [min: 10, max: 5, num_nulls: 0] [testFile]");
        // as are the bounds 1 and -1 in a signed column
        ColumnDescriptor signedDescriptor = createColumnDescriptor(INT32, intType(32, true), "SignedIntegerColumn");
        assertThatExceptionOfType(ParquetCorruptionException.class)
                .isThrownBy(() -> getDomain(signedDescriptor, BIGINT, 10, intColumnStats(1, -1), ID, UTC))
                .withMessage("Malformed Parquet file. Corrupted statistics for column \"[] required int32 SignedIntegerColumn (INTEGER(32,true))\": [min: 1, max: -1, num_nulls: 0] [testFile]");
    }

    @Test
    public void testShortDecimal()
            throws Exception
    {
        ColumnDescriptor columnDescriptor = createColumnDescriptor(INT32, decimalType(2, 5), "ShortDecimalColumn");
        Type type = createDecimalType(5, 2);
        assertThat(getDomain(columnDescriptor, type, 0, null, ID, UTC)).isEqualTo(all(type));

        assertThat(getDomain(columnDescriptor, type, 10, longColumnStats(10012L, 10012L), ID, UTC)).isEqualTo(singleValue(type, 10012L));
        // Test that statistics overflowing the size of the type are not used
        assertThat(getDomain(columnDescriptor, type, 10, longColumnStats(100012L, 100012L), ID, UTC)).isEqualTo(notNull(type));

        assertThat(getDomain(columnDescriptor, type, 10, longColumnStats(0L, 100L), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(type, 0L, true, 100L, true)), false));
        // fail on corrupted statistics
        assertThatExceptionOfType(ParquetCorruptionException.class)
                .isThrownBy(() -> getDomain(columnDescriptor, type, 10, longColumnStats(100L, 10L), ID, UTC))
                .withMessage("Malformed Parquet file. Corrupted statistics for column \"[] required int32 ShortDecimalColumn (DECIMAL(5,2))\": [min: 100, max: 10, num_nulls: 0] [testFile]");
    }

    @Test
    public void testShortDecimalWithInt64()
            throws Exception
    {
        ColumnDescriptor columnDescriptor = createColumnDescriptor(INT64, decimalType(2, 5), "ShortDecimalColumn");
        Type type = createDecimalType(5, 2);
        assertThat(getDomain(columnDescriptor, type, 0, null, ID, UTC)).isEqualTo(all(type));

        assertThat(getDomain(columnDescriptor, type, 10, longColumnStats(10012L, 10012L), ID, UTC)).isEqualTo(singleValue(type, 10012L));
        // Test that statistics overflowing the size of the type are not used
        assertThat(getDomain(columnDescriptor, type, 10, longColumnStats(100012L, 100012L), ID, UTC)).isEqualTo(notNull(type));

        assertThat(getDomain(columnDescriptor, type, 10, longColumnStats(0L, 100L), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(type, 0L, true, 100L, true)), false));
        // fail on corrupted statistics
        assertThatExceptionOfType(ParquetCorruptionException.class)
                .isThrownBy(() -> getDomain(columnDescriptor, type, 10, longColumnStats(100L, 10L), ID, UTC))
                .withMessage("Malformed Parquet file. Corrupted statistics for column \"[] required int64 ShortDecimalColumn (DECIMAL(5,2))\": [min: 100, max: 10, num_nulls: 0] [testFile]");
    }

    @Test
    public void testShortDecimalOverInt32Column()
            throws Exception
    {
        // Scale the bounds the same way the reader converts integers to decimals
        Type type = createDecimalType(18, 1);
        for (LogicalTypeAnnotation annotation : asList(null, intType(8, true), intType(16, true), intType(32, true))) {
            ColumnDescriptor column = createColumnDescriptor(INT32, annotation, "IntegerColumn");
            assertThat(getDomain(column, type, 10, intColumnStats(1, 3), ID, UTC))
                    .isEqualTo(create(ValueSet.ofRanges(range(type, 10L, true, 30L, true)), false));
            assertThat(getDomain(column, type, 10, intColumnStats(-3, -1), ID, UTC))
                    .isEqualTo(create(ValueSet.ofRanges(range(type, -30L, true, -10L, true)), false));
        }

        ColumnDescriptor column = createColumnDescriptor(INT32, "IntegerColumn");

        // scaling by one changes nothing
        Type typeWithNoScale = createDecimalType(18, 0);
        assertThat(getDomain(column, typeWithNoScale, 10, intColumnStats(1, 3), ID, UTC))
                .isEqualTo(create(ValueSet.ofRanges(range(typeWithNoScale, 1L, true, 3L, true)), false));

        // the largest values of the column still fit this type once scaled
        Type typeWithRoom = createDecimalType(18, 8);
        assertThat(getDomain(column, typeWithRoom, 10, intColumnStats(Integer.MIN_VALUE, Integer.MAX_VALUE), ID, UTC))
                .isEqualTo(create(ValueSet.ofRanges(range(typeWithRoom, Integer.MIN_VALUE * 100_000_000L, true, Integer.MAX_VALUE * 100_000_000L, true)), false));

        // fail on corrupted statistics
        assertThatExceptionOfType(ParquetCorruptionException.class)
                .isThrownBy(() -> getDomain(column, type, 10, intColumnStats(3, 1), ID, UTC))
                .withMessage("Malformed Parquet file. Corrupted statistics for column \"[] required int32 IntegerColumn\": [min: 3, max: 1, num_nulls: 0] [testFile]");

        ColumnIndex columnIndex = ColumnIndexBuilder.build(
                Types.required(INT32).named("test_int32"),
                BoundaryOrder.ASCENDING,
                asList(false, false),
                asList(0L, 0L),
                toIntByteBufferList(1, 4),
                toIntByteBufferList(2, 5));
        assertThat(getDomain(type, 200, columnIndex, ID, column, UTC))
                .isEqualTo(create(ValueSet.ofRanges(range(type, 10L, true, 20L, true), range(type, 40L, true, 50L, true)), false));

        assertThat(getDomain(type, intDictionaryDescriptor(1, 3)))
                .isEqualTo(create(ValueSet.of(type, 10L, 30L), true));
    }

    @Test
    public void testShortDecimalOverInt32ColumnOverflow()
            throws Exception
    {
        ColumnDescriptor column = createColumnDescriptor(INT32, "IntegerColumn");

        // Ignore bounds that exceed the decimal precision after scaling
        Type type = createDecimalType(3, 1);
        assertThat(getDomain(column, type, 10, intColumnStats(1, 99), ID, UTC))
                .isEqualTo(create(ValueSet.ofRanges(range(type, 10L, true, 990L, true)), false));
        assertThat(getDomain(column, type, 10, intColumnStats(1, 100), ID, UTC)).isEqualTo(notNull(type));
        assertThat(getDomain(column, type, 10, intColumnStats(-100, 1), ID, UTC)).isEqualTo(notNull(type));

        // 18 * 10^18 and its negative wrap around a long to values this type can hold
        Type typeWithLargestScale = createDecimalType(18, 18);
        assertThat(getDomain(column, typeWithLargestScale, 10, intColumnStats(18, 18), ID, UTC)).isEqualTo(notNull(typeWithLargestScale));
        assertThat(getDomain(column, typeWithLargestScale, 10, intColumnStats(-18, -18), ID, UTC)).isEqualTo(notNull(typeWithLargestScale));

        Type typeWithLargeScale = createDecimalType(18, 9);
        assertThat(getDomain(column, typeWithLargeScale, 10, intColumnStats(Integer.MIN_VALUE, Integer.MAX_VALUE), ID, UTC)).isEqualTo(notNull(typeWithLargeScale));
    }

    @Test
    public void testDecimalOverCoercedIntegerColumn()
            throws Exception
    {
        // Hive coerces these columns when a partition keeps its integer type and the table declares a decimal
        for (LogicalTypeAnnotation annotation : asList(null, intType(64, true))) {
            ColumnDescriptor column = createColumnDescriptor(INT64, annotation, "BigintColumn");

            Type shortDecimal = createDecimalType(18, 1);
            assertThat(getDomain(column, shortDecimal, 10, longColumnStats(1, 3), ID, UTC))
                    .isEqualTo(create(ValueSet.ofRanges(range(shortDecimal, 10L, true, 30L, true)), false));
            assertThat(getDomain(column, shortDecimal, 10, longColumnStats(1, Long.MAX_VALUE), ID, UTC)).isEqualTo(notNull(shortDecimal));
            assertThat(getDomain(column, shortDecimal, 10, longColumnStats(Long.MIN_VALUE, 1), ID, UTC)).isEqualTo(notNull(shortDecimal));

            Type longDecimal = createDecimalType(20, 1);
            assertThat(getDomain(column, longDecimal, 10, longColumnStats(1, 3), ID, UTC)).isEqualTo(notNull(longDecimal));

            Type longDecimalWithNoScale = createDecimalType(20, 0);
            assertThat(getDomain(column, longDecimalWithNoScale, 10, longColumnStats(1, 3), ID, UTC))
                    .isEqualTo(create(ValueSet.ofRanges(range(longDecimalWithNoScale, Int128.valueOf(1), true, Int128.valueOf(3), true)), false));
        }

        ColumnDescriptor column = createColumnDescriptor(INT32, "IntegerColumn");
        Type longDecimal = createDecimalType(20, 1);
        assertThat(getDomain(column, longDecimal, 10, intColumnStats(1, 3), ID, UTC)).isEqualTo(notNull(longDecimal));
    }

    @Test
    public void testShortDecimalWithNoScale()
            throws Exception
    {
        ColumnDescriptor columnDescriptor = createColumnDescriptor(INT32, "ShortDecimalColumnWithNoScale");
        Type type = createDecimalType(5, 0);
        assertThat(getDomain(columnDescriptor, type, 0, null, ID, UTC)).isEqualTo(all(type));

        assertThat(getDomain(columnDescriptor, type, 10, longColumnStats(100L, 100L), ID, UTC)).isEqualTo(singleValue(type, 100L));
        // Test that statistics overflowing the size of the type are not used
        assertThat(getDomain(columnDescriptor, type, 10, longColumnStats(123456L, 123456), ID, UTC)).isEqualTo(notNull(type));

        assertThat(getDomain(columnDescriptor, type, 10, longColumnStats(0L, 100L), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(type, 0L, true, 100L, true)), false));
        // fail on corrupted statistics
        assertThatExceptionOfType(ParquetCorruptionException.class)
                .isThrownBy(() -> getDomain(columnDescriptor, type, 10, longColumnStats(100L, 10L), ID, UTC))
                .withMessage("Malformed Parquet file. Corrupted statistics for column \"[] required int32 ShortDecimalColumnWithNoScale\": [min: 100, max: 10, num_nulls: 0] [testFile]");
    }

    @Test
    public void testShortDecimalWithLongDecimalAnnotation()
            throws Exception
    {
        ColumnDescriptor columnDescriptor = createColumnDescriptor(FIXED_LEN_BYTE_ARRAY, decimalType(2, 38), "ShortDecimalColumnWithDecimalAnnotation");
        BigInteger maximum = new BigInteger("12345");

        Type type = createDecimalType(5, 2);
        assertThat(getDomain(columnDescriptor, type, 0, null, ID, UTC)).isEqualTo(all(type));
        assertThat(getDomain(columnDescriptor, type, 10, binaryColumnStats(maximum, maximum), ID, UTC)).isEqualTo(singleValue(type, 12345L));

        assertThat(getDomain(columnDescriptor, type, 10, binaryColumnStats(0L, 100L), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(type, 0L, true, 100L, true)), false));
        assertThat(getDomain(columnDescriptor, type, 10, intColumnStats(0, 100), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(type, 0L, true, 100L, true)), false));

        type = createDecimalType(15, 2);
        assertThat(getDomain(columnDescriptor, type, 0, null, ID, UTC)).isEqualTo(all(type));
        assertThat(getDomain(columnDescriptor, type, 10, binaryColumnStats(maximum, maximum), ID, UTC)).isEqualTo(singleValue(type, 12345L));

        assertThat(getDomain(columnDescriptor, type, 10, binaryColumnStats(0L, 100L), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(type, 0L, true, 100L, true)), false));
        assertThat(getDomain(columnDescriptor, type, 10, intColumnStats(0, 100), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(type, 0L, true, 100L, true)), false));

        Type typeWithDifferentScale = createDecimalType(5, 1);
        assertThat(getDomain(columnDescriptor, typeWithDifferentScale, 0, null, ID, UTC)).isEqualTo(all(typeWithDifferentScale));

        assertThat(getDomain(columnDescriptor, typeWithDifferentScale, 10, longColumnStats(10012L, 10012L), ID, UTC)).isEqualTo(singleValue(typeWithDifferentScale, 1001L));

        // Test that statistics overflowing the size of the type are not used
        assertThat(getDomain(columnDescriptor, typeWithDifferentScale, 10, longColumnStats(100012L, 100012L), ID, UTC)).isEqualTo(singleValue(typeWithDifferentScale, 10001L));

        assertThat(getDomain(columnDescriptor, typeWithDifferentScale, 10, longColumnStats(0L, 100L), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(typeWithDifferentScale, 0L, true, 10L, true)), false));

        // fail on higher precision values
        assertThatExceptionOfType(ParquetCorruptionException.class)
                .isThrownBy(() -> getDomain(columnDescriptor, createDecimalType(4, 2), 10, binaryColumnStats(maximum, maximum), ID, UTC))
                .withMessage("Malformed Parquet file. Corrupted statistics for column \"[] required fixed_len_byte_array(0) ShortDecimalColumnWithDecimalAnnotation (DECIMAL(38,2))\": [min: 0x00000000000000000000000000003039, max: 0x00000000000000000000000000003039, num_nulls: 0] [testFile]");
    }

    @Test
    public void testShortDecimalInLongByteArray()
            throws Exception
    {
        ColumnDescriptor columnDescriptor = createColumnDescriptor(FIXED_LEN_BYTE_ARRAY, decimalType(2, 5), "ShortDecimalColumn");

        // the statistics have 16 bytes
        Type type = createDecimalType(5, 2);
        assertThat(getDomain(columnDescriptor, type, 10, binaryColumnStats(-12345L, 12345L), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(type, -12345L, true, 12345L, true)), false));

        Type typeWithSmallerScale = createDecimalType(5, 1);
        assertThat(getDomain(columnDescriptor, typeWithSmallerScale, 10, binaryColumnStats(-12340L, 12340L), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(typeWithSmallerScale, -1234L, true, 1234L, true)), false));

        Type longType = createDecimalType(20, 3);
        assertThat(getDomain(columnDescriptor, longType, 10, binaryColumnStats(-12345L, 12345L), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(longType, Int128.valueOf(-123450L), true, Int128.valueOf(123450L), true)), false));
    }

    @Test
    public void testLongDecimal()
            throws Exception
    {
        ColumnDescriptor columnDescriptor = createColumnDescriptor(FIXED_LEN_BYTE_ARRAY, "LongDecimalColumn");
        DecimalType type = createDecimalType(20, 5);
        BigInteger maximum = new BigInteger("12345678901234512345");

        Int128 zero = Int128.ZERO;
        Int128 hundred = Int128.valueOf(100L);
        Int128 max = Int128.valueOf(maximum);

        assertThat(getDomain(columnDescriptor, type, 0, null, ID, UTC)).isEqualTo(all(type));
        assertThat(getDomain(columnDescriptor, type, 10, binaryColumnStats(maximum, maximum), ID, UTC)).isEqualTo(singleValue(type, max));

        assertThat(getDomain(columnDescriptor, type, 10, binaryColumnStats(0L, 100L), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(type, zero, true, hundred, true)), false));
        assertThat(getDomain(columnDescriptor, type, 10, intColumnStats(0, 100), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(type, zero, true, hundred, true)), false));

        // fail on corrupted statistics
        assertThatExceptionOfType(ParquetCorruptionException.class)
                .isThrownBy(() -> getDomain(columnDescriptor, type, 10, binaryColumnStats(100L, 10L), ID, UTC))
                .withMessage("Malformed Parquet file. Corrupted statistics for column \"[] required fixed_len_byte_array(0) LongDecimalColumn\": [min: 0x00000000000000000000000000000064, max: 0x0000000000000000000000000000000A, num_nulls: 0] [testFile]");
    }

    @Test
    public void testLongDecimalWithNoScale()
            throws Exception
    {
        ColumnDescriptor columnDescriptor = createColumnDescriptor(FIXED_LEN_BYTE_ARRAY, "LongDecimalColumnWithNoScale");
        DecimalType type = createDecimalType(20, 0);
        Int128 zero = Int128.ZERO;
        Int128 hundred = Int128.valueOf(100L);
        assertThat(getDomain(columnDescriptor, type, 0, null, ID, UTC)).isEqualTo(all(type));

        assertThat(getDomain(columnDescriptor, type, 10, binaryColumnStats(100L, 100L), ID, UTC)).isEqualTo(singleValue(type, hundred));

        assertThat(getDomain(columnDescriptor, type, 10, binaryColumnStats(0L, 100L), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(type, zero, true, hundred, true)), false));
        // fail on corrupted statistics
        assertThatExceptionOfType(ParquetCorruptionException.class)
                .isThrownBy(() -> getDomain(columnDescriptor, type, 10, binaryColumnStats(100L, 10L), ID, UTC))
                .withMessage("Malformed Parquet file. Corrupted statistics for column \"[] required fixed_len_byte_array(0) LongDecimalColumnWithNoScale\": [min: 0x00000000000000000000000000000064, max: 0x0000000000000000000000000000000A, num_nulls: 0] [testFile]");
    }

    @Test
    public void testLongDecimalWithShortDecimalAnnotation()
            throws Exception
    {
        ColumnDescriptor columnDescriptor = createColumnDescriptor(INT32, decimalType(2, 5), "ShortDecimalColumn");
        DecimalType type = createDecimalType(20, 2);

        assertThat(getDomain(columnDescriptor, type, 0, null, ID, UTC)).isEqualTo(all(type));
        assertThat(getDomain(columnDescriptor, type, 10, longColumnStats(10012L, 10012L), ID, UTC)).isEqualTo(singleValue(type, Int128.valueOf(10012L)));

        assertThat(getDomain(columnDescriptor, type, 10, longColumnStats(0L, 10012L), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(type, Int128.valueOf(0L), true, Int128.valueOf(10012L), true)), false));
        assertThat(getDomain(columnDescriptor, type, 10, longColumnStats(0, 100L), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(type, Int128.valueOf(0L), true, Int128.valueOf(100L), true)), false));

        // fail on corrupted statistics
        assertThatExceptionOfType(ParquetCorruptionException.class)
                .isThrownBy(() -> getDomain(columnDescriptor, type, 10, longColumnStats(100L, 10L), ID, UTC))
                .withMessage("Malformed Parquet file. Corrupted statistics for column \"[] required int32 ShortDecimalColumn (DECIMAL(5,2))\": [min: 100, max: 10, num_nulls: 0] [testFile]");
    }

    @Test
    public void testLongDecimalWithInt64DecimalAnnotation()
            throws Exception
    {
        ColumnDescriptor columnDescriptor = createColumnDescriptor(INT64, decimalType(2, 5), "ShortDecimalColumn");
        DecimalType type = createDecimalType(20, 2);
        BigInteger maximum = new BigInteger("12345");

        Int128 zero = Int128.ZERO;
        Int128 hundred = Int128.valueOf(100L);
        Int128 max = Int128.valueOf(maximum);

        assertThat(getDomain(columnDescriptor, type, 0, null, ID, UTC)).isEqualTo(all(type));
        assertThat(getDomain(columnDescriptor, type, 10, longColumnStats(maximum.longValue(), maximum.longValue()), ID, UTC)).isEqualTo(singleValue(type, max));

        assertThat(getDomain(columnDescriptor, type, 10, longColumnStats(0L, 100L), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(type, zero, true, hundred, true)), false));
        assertThat(getDomain(columnDescriptor, type, 10, longColumnStats(0, 100), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(type, zero, true, hundred, true)), false));

        // fail on corrupted statistics
        assertThatExceptionOfType(ParquetCorruptionException.class)
                .isThrownBy(() -> getDomain(columnDescriptor, type, 10, longColumnStats(100L, 10L), ID, UTC))
                .withMessage("Malformed Parquet file. Corrupted statistics for column \"[] required int64 ShortDecimalColumn (DECIMAL(5,2))\": [min: 100, max: 10, num_nulls: 0] [testFile]");
    }

    @Test
    public void testDouble()
            throws Exception
    {
        ColumnDescriptor columnDescriptor = createColumnDescriptor(PrimitiveTypeName.DOUBLE, "DoubleColumn");
        assertThat(getDomain(columnDescriptor, DOUBLE, 0, null, ID, UTC)).isEqualTo(all(DOUBLE));

        assertThat(getDomain(columnDescriptor, DOUBLE, 10, doubleColumnStats(42.24, 42.24), ID, UTC)).isEqualTo(singleValue(DOUBLE, 42.24).union(singleValue(DOUBLE, Double.NaN)));

        assertThat(getDomain(columnDescriptor, DOUBLE, 10, doubleColumnStats(3.3, 42.24), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(DOUBLE, 3.3, true, 42.24, true)), false).union(singleValue(DOUBLE, Double.NaN)));

        assertThat(getDomain(columnDescriptor, DOUBLE, 10, doubleColumnStats(NaN, NaN), ID, UTC)).isEqualTo(notNull(DOUBLE));

        assertThat(getDomain(columnDescriptor, DOUBLE, 10, doubleColumnStats(NaN, NaN, true), ID, UTC)).isEqualTo(all(DOUBLE));

        assertThat(getDomain(columnDescriptor, DOUBLE, 10, doubleColumnStats(3.3, NaN), ID, UTC)).isEqualTo(notNull(DOUBLE));

        assertThat(getDomain(columnDescriptor, DOUBLE, 10, doubleColumnStats(3.3, NaN, true), ID, UTC)).isEqualTo(all(DOUBLE));

        // 0.0 and -0.0 are equal
        assertThat(getDomain(columnDescriptor, DOUBLE, 10, doubleColumnStats(-0.0, -0.0), ID, UTC).overlaps(singleValue(DOUBLE, 0.0))).isTrue();
        assertThat(getDomain(DOUBLE, doubleDictionaryDescriptor(-0.0)).overlaps(singleValue(DOUBLE, 0.0))).isTrue();

        assertThat(getDomain(DOUBLE, doubleDictionaryDescriptor(NaN))).isEqualTo(create(ValueSet.of(DOUBLE, Double.NaN), true));

        assertThat(getDomain(DOUBLE, doubleDictionaryDescriptor(3.3, NaN))).isEqualTo(create(ValueSet.of(DOUBLE, 3.3, Double.NaN), true));

        // fail on corrupted statistics
        assertThatExceptionOfType(ParquetCorruptionException.class)
                .isThrownBy(() -> getDomain(columnDescriptor, DOUBLE, 10, doubleColumnStats(42.24, 3.3), ID, UTC))
                .withMessage("Malformed Parquet file. Corrupted statistics for column \"[] required double DoubleColumn\": [min: 42.24, max: 3.3, num_nulls: 0] [testFile]");
    }

    @Test
    public void testString()
            throws ParquetCorruptionException
    {
        ColumnDescriptor columnDescriptor = createColumnDescriptor(BINARY, "StringColumn");
        assertThat(getDomain(columnDescriptor, createUnboundedVarcharType(), 0, null, ID, UTC)).isEqualTo(all(createUnboundedVarcharType()));

        assertThat(getDomain(columnDescriptor, createUnboundedVarcharType(), 10, stringColumnStats("taco", "taco"), ID, UTC)).isEqualTo(singleValue(createUnboundedVarcharType(), utf8Slice("taco")));

        assertThat(getDomain(columnDescriptor, createUnboundedVarcharType(), 10, stringColumnStats("apple", "taco"), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(createUnboundedVarcharType(), utf8Slice("apple"), true, utf8Slice("taco"), true)), false));

        assertThat(getDomain(columnDescriptor, createUnboundedVarcharType(), 10, stringColumnStats("中国", "美利坚"), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(createUnboundedVarcharType(), utf8Slice("中国"), true, utf8Slice("美利坚"), true)), false));

        // fail on corrupted statistics
        assertThatExceptionOfType(ParquetCorruptionException.class)
                .isThrownBy(() -> getDomain(columnDescriptor, createUnboundedVarcharType(), 10, stringColumnStats("taco", "apple"), ID, UTC))
                .withMessage("Malformed Parquet file. Corrupted statistics for column \"[] required binary StringColumn\": [min: 0x7461636F, max: 0x6170706C65, num_nulls: 0] [testFile]");
    }

    private static BinaryStatistics stringColumnStats(String minimum, String maximum)
    {
        return (BinaryStatistics) Statistics.getBuilderForReading(Types.optional(BINARY).named("StringColumn"))
                .withMin(minimum.getBytes(UTF_8))
                .withMax(maximum.getBytes(UTF_8))
                .withNumNulls(0)
                .build();
    }

    @Test
    public void testFloat()
            throws Exception
    {
        ColumnDescriptor columnDescriptor = createColumnDescriptor(FLOAT, "FloatColumn");
        assertThat(getDomain(columnDescriptor, REAL, 0, null, ID, UTC)).isEqualTo(all(REAL));

        float minimum = 4.3f;
        float maximum = 40.3f;

        assertThat(getDomain(columnDescriptor, REAL, 10, floatColumnStats(minimum, minimum), ID, UTC)).isEqualTo(singleValue(REAL, (long) floatToRawIntBits(minimum)).union(singleValue(REAL, (long) floatToRawIntBits(Float.NaN))));

        assertThat(getDomain(columnDescriptor, REAL, 10, floatColumnStats(minimum, maximum), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(REAL, (long) floatToRawIntBits(minimum), true, (long) floatToRawIntBits(maximum), true)), false).union(singleValue(REAL, (long) floatToRawIntBits(Float.NaN))));

        assertThat(getDomain(columnDescriptor, REAL, 10, floatColumnStats(NaN, NaN), ID, UTC)).isEqualTo(notNull(REAL));

        assertThat(getDomain(columnDescriptor, REAL, 10, floatColumnStats(NaN, NaN, true), ID, UTC)).isEqualTo(all(REAL));

        assertThat(getDomain(columnDescriptor, REAL, 10, floatColumnStats(minimum, NaN), ID, UTC)).isEqualTo(notNull(REAL));

        assertThat(getDomain(columnDescriptor, REAL, 10, floatColumnStats(minimum, NaN, true), ID, UTC)).isEqualTo(all(REAL));

        // 0.0 and -0.0 are equal
        assertThat(getDomain(columnDescriptor, REAL, 10, floatColumnStats(-0.0f, -0.0f), ID, UTC).overlaps(singleValue(REAL, (long) floatToRawIntBits(0.0f)))).isTrue();
        assertThat(getDomain(REAL, floatDictionaryDescriptor(-0.0f)).overlaps(singleValue(REAL, (long) floatToRawIntBits(0.0f)))).isTrue();

        assertThat(getDomain(REAL, floatDictionaryDescriptor(NaN))).isEqualTo(create(ValueSet.of(REAL, (long) floatToRawIntBits(Float.NaN)), true));

        assertThat(getDomain(REAL, floatDictionaryDescriptor(minimum, NaN))).isEqualTo(create(ValueSet.of(REAL, (long) floatToRawIntBits(minimum), (long) floatToRawIntBits(Float.NaN)), true));

        // fail on corrupted statistics
        assertThatExceptionOfType(ParquetCorruptionException.class)
                .isThrownBy(() -> getDomain(columnDescriptor, REAL, 10, floatColumnStats(maximum, minimum), ID, UTC))
                .withMessage("Malformed Parquet file. Corrupted statistics for column \"[] required float FloatColumn\": [min: 40.3, max: 4.3, num_nulls: 0] [testFile]");
    }

    @Test
    public void testDate()
            throws ParquetCorruptionException
    {
        ColumnDescriptor columnDescriptor = createColumnDescriptor(INT32, "DateColumn");
        assertThat(getDomain(columnDescriptor, DATE, 0, null, ID, UTC)).isEqualTo(all(DATE));
        assertThat(getDomain(columnDescriptor, DATE, 10, intColumnStats(100, 100), ID, UTC)).isEqualTo(singleValue(DATE, 100L));
        assertThat(getDomain(columnDescriptor, DATE, 10, intColumnStats(0, 100), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(DATE, 0L, true, 100L, true)), false));

        // fail on corrupted statistics
        assertThatExceptionOfType(ParquetCorruptionException.class)
                .isThrownBy(() -> getDomain(columnDescriptor, DATE, 10, intColumnStats(200, 100), ID, UTC))
                .withMessage("Malformed Parquet file. Corrupted statistics for column \"[] required int32 DateColumn\": [min: 200, max: 100, num_nulls: 0] [testFile]");
    }

    @Test
    public void testTimestampInt96()
            throws ParquetCorruptionException
    {
        LocalDateTime baseTime = LocalDateTime.of(1970, 1, 19, 10, 28, 52, 123456789);

        testTimestampInt96(3, baseTime, baseTime.atZone(ZoneOffset.UTC).toInstant().toEpochMilli() * MICROSECONDS_PER_MILLISECOND);
        // note the rounding of micros
        testTimestampInt96(6, baseTime, baseTime.atZone(ZoneOffset.UTC).toInstant().getEpochSecond() * MICROSECONDS_PER_SECOND + 123457);
        testTimestampInt96(9, baseTime, longTimestamp(9, baseTime));
    }

    private void testTimestampInt96(int precision, LocalDateTime baseTime, Object baseDomainValue)
            throws ParquetCorruptionException
    {
        ColumnDescriptor columnDescriptor = createColumnDescriptor(INT96, "TimestampColumn");
        TimestampType timestampType = createTimestampType(precision);
        assertThat(getDomain(columnDescriptor, timestampType, 0, null, ID, UTC)).isEqualTo(all(timestampType));
        assertThat(getDomain(columnDescriptor, timestampType, 10, timestampColumnStats(baseTime, baseTime), ID, UTC)).isEqualTo(singleValue(timestampType, baseDomainValue));
        // INT96 binary ranges ignored when min <> max
        assertThat(getDomain(columnDescriptor, timestampType, 10, timestampColumnStats(baseTime.minusSeconds(10), baseTime), ID, UTC)).isEqualTo(create(ValueSet.all(timestampType), false));

        // the conversion of the smallest microseconds overflows
        LocalDateTime smallestTime = LocalDateTime.of(-290308, 12, 21, 19, 59, 5, 224192000);
        assertThat(getDomain(columnDescriptor, timestampType, 10, timestampColumnStats(smallestTime, smallestTime), ID, UTC)).isEqualTo(create(ValueSet.all(timestampType), false));
    }

    @Test
    public void testTimestampInt64()
            throws ParquetCorruptionException
    {
        LocalDateTime baseTime = LocalDateTime.of(1970, 1, 19, 10, 28, 52, 123456789);
        Object millisExpectedValue = baseTime.atZone(ZoneOffset.UTC).toInstant().toEpochMilli() * MICROSECONDS_PER_MILLISECOND;
        // note the rounding of micros
        Object microsExpectedValue = baseTime.atZone(ZoneOffset.UTC).toInstant().getEpochSecond() * MICROSECONDS_PER_SECOND + 123457;
        Object nanosExpectedValue = longTimestamp(9, baseTime);

        Object nanosTruncatedToMillisExpectedValue = longTimestamp(
                9,
                LocalDateTime.of(1970, 1, 19, 10, 28, 52, 123000000));
        Object nanosTruncatedToMicrosExpectedValue = longTimestamp(
                9,
                LocalDateTime.of(1970, 1, 19, 10, 28, 52, 123457000));

        testTimestampInt64(TimeUnit.MILLIS, 3, baseTime, millisExpectedValue);
        testTimestampInt64(TimeUnit.MICROS, 3, baseTime, millisExpectedValue);
        testTimestampInt64(TimeUnit.NANOS, 3, baseTime, millisExpectedValue);
        testTimestampInt64(TimeUnit.MILLIS, 6, baseTime, millisExpectedValue);
        testTimestampInt64(TimeUnit.MICROS, 6, baseTime, microsExpectedValue);
        testTimestampInt64(TimeUnit.NANOS, 6, baseTime, microsExpectedValue);
        testTimestampInt64(TimeUnit.MILLIS, 9, baseTime, nanosTruncatedToMillisExpectedValue);
        testTimestampInt64(TimeUnit.MICROS, 9, baseTime, nanosTruncatedToMicrosExpectedValue);
        testTimestampInt64(TimeUnit.NANOS, 9, baseTime, nanosExpectedValue);
    }

    private void testTimestampInt64(TimeUnit timeUnit, int precision, LocalDateTime baseTime, Object baseDomainValue)
            throws ParquetCorruptionException
    {
        int parquetPrecision = switch (timeUnit) {
            case MILLIS -> 3;
            case MICROS -> 6;
            case NANOS -> 9;
            default -> throw new IllegalArgumentException("Unknown Parquet TimeUnit " + timeUnit);
        };

        PrimitiveType type = Types.required(INT64)
                .as(LogicalTypeAnnotation.timestampType(false, timeUnit))
                .named("TimestampColumn");

        ColumnDescriptor columnDescriptor = new ColumnDescriptor(new String[] {}, type, 0, 0);
        TimestampType timestampType = createTimestampType(precision);
        assertThat(getDomain(columnDescriptor, timestampType, 0, null, ID, UTC)).isEqualTo(all(timestampType));
        LocalDateTime maxTime = baseTime.plus(Duration.ofMillis(50));

        Object maxDomainValue;
        if (baseDomainValue instanceof Long value) {
            maxDomainValue = value + 50 * MICROSECONDS_PER_MILLISECOND;
        }
        else if (baseDomainValue instanceof LongTimestamp longTimestamp) {
            maxDomainValue = new LongTimestamp(longTimestamp.getEpochMicros() + 50 * MICROSECONDS_PER_MILLISECOND, longTimestamp.getPicosOfMicro());
        }
        else {
            throw new IllegalArgumentException("Unknown Timestamp domain type " + baseDomainValue);
        }

        long minValue = toEpochWithPrecision(baseTime, parquetPrecision);
        long maxValue = toEpochWithPrecision(maxTime, parquetPrecision);
        assertThat(getDomain(columnDescriptor, timestampType, 10, longColumnStats(minValue, minValue), ID, UTC)).isEqualTo(singleValue(timestampType, baseDomainValue));
        assertThat(getDomain(columnDescriptor, timestampType, 10, longColumnStats(minValue, maxValue), ID, UTC)).isEqualTo(create(ValueSet.ofRanges(range(timestampType, baseDomainValue, true, maxDomainValue, true)), false));

        // the conversion of the smallest and largest values may overflow
        assertThat(getDomain(columnDescriptor, timestampType, 10, longColumnStats(Long.MIN_VALUE, Long.MAX_VALUE), ID, UTC).contains(singleValue(timestampType, baseDomainValue))).isTrue();
    }

    @Test
    public void testTimestampInt64AdjustedToUtcUsesConfiguredTimeZoneForStatistics()
            throws ParquetCorruptionException
    {
        DateTimeZone singapore = DateTimeZone.forID("Asia/Singapore"); // UTC+8, no DST transitions

        PrimitiveType type = Types.required(INT64)
                .as(LogicalTypeAnnotation.timestampType(true, TimeUnit.MICROS))
                .named("TimestampColumn");
        ColumnDescriptor columnDescriptor = new ColumnDescriptor(new String[] {}, type, 0, 0);
        TimestampType timestampType = createTimestampType(6);

        LocalDateTime utcInstant = LocalDateTime.of(2024, 1, 1, 0, 4, 50);
        long minValue = toEpochWithPrecision(utcInstant, 6);
        long maxValue = minValue + 50 * MICROSECONDS_PER_MILLISECOND;
        LocalDateTime expectedWallClock = utcInstant.plusHours(8);
        long expectedMinDomainValue = toEpochWithPrecision(expectedWallClock, 6);
        long expectedMaxDomainValue = expectedMinDomainValue + 50 * MICROSECONDS_PER_MILLISECOND;

        assertThat(getDomain(columnDescriptor, timestampType, 10, longColumnStats(minValue, maxValue), ID, singapore))
                .isEqualTo(create(ValueSet.ofRanges(range(timestampType, expectedMinDomainValue, true, expectedMaxDomainValue, true)), false));
        assertThat(getDomain(columnDescriptor, timestampType, 10, longColumnStats(minValue, maxValue), ID, UTC))
                .isEqualTo(create(ValueSet.ofRanges(range(timestampType, minValue, true, maxValue, true)), false));
    }

    @Test
    public void testTimestampInt64AdjustedToUtcAcrossDstFallbackTransitionIsUnbounded()
            throws ParquetCorruptionException
    {
        DateTimeZone newYork = DateTimeZone.forID("America/New_York");

        PrimitiveType type = Types.required(INT64)
                .as(LogicalTypeAnnotation.timestampType(true, TimeUnit.MICROS))
                .named("TimestampColumn");
        ColumnDescriptor columnDescriptor = new ColumnDescriptor(new String[] {}, type, 0, 0);
        TimestampType timestampType = createTimestampType(6);

        // UTC instant of the America/New_York fall-back from UTC-4 to UTC-5
        LocalDateTime transition = LocalDateTime.of(2024, 11, 3, 6, 0);
        long minValue = toEpochWithPrecision(transition.minusMinutes(30), 6);
        long maxValue = toEpochWithPrecision(transition.plusMinutes(30), 6);
        assertThat(getDomain(columnDescriptor, timestampType, 10, longColumnStats(minValue, maxValue), ID, newYork))
                .isEqualTo(create(ValueSet.all(timestampType), false));

        LocalDateTime laterInstant = transition.plusDays(60);
        long laterMinValue = toEpochWithPrecision(laterInstant, 6);
        long laterMaxValue = laterMinValue + 50 * MICROSECONDS_PER_MILLISECOND;
        long expectedMinDomainValue = toEpochWithPrecision(laterInstant.minusHours(5), 6);
        long expectedMaxDomainValue = expectedMinDomainValue + 50 * MICROSECONDS_PER_MILLISECOND;
        assertThat(getDomain(columnDescriptor, timestampType, 10, longColumnStats(laterMinValue, laterMaxValue), ID, newYork))
                .isEqualTo(create(ValueSet.ofRanges(range(timestampType, expectedMinDomainValue, true, expectedMaxDomainValue, true)), false));
    }

    @Test
    public void testTimestampWithTimeZoneInt64()
            throws ParquetCorruptionException
    {
        LocalDateTime baseTime = LocalDateTime.of(1970, 1, 19, 10, 28, 52, 123456789);
        for (TimeUnit timeUnit : List.of(TimeUnit.MILLIS, TimeUnit.MICROS, TimeUnit.NANOS)) {
            for (int precision : List.of(3, 6, 9, 12)) {
                // the stored value is an instant, whether or not it is marked as adjusted to UTC
                testTimestampWithTimeZoneInt64(timeUnit, precision, true, baseTime);
                testTimestampWithTimeZoneInt64(timeUnit, precision, false, baseTime);
            }
        }
    }

    private void testTimestampWithTimeZoneInt64(TimeUnit timeUnit, int precision, boolean adjustedToUtc, LocalDateTime baseTime)
            throws ParquetCorruptionException
    {
        int unitPrecision = switch (timeUnit) {
            case MILLIS -> 3;
            case MICROS -> 6;
            case NANOS -> 9;
        };

        PrimitiveType type = Types.required(INT64)
                .as(LogicalTypeAnnotation.timestampType(adjustedToUtc, timeUnit))
                .named("TimestampColumn");
        ColumnDescriptor columnDescriptor = new ColumnDescriptor(new String[] {}, type, 0, 0);
        TimestampWithTimeZoneType timestampType = createTimestampWithTimeZoneType(precision);
        assertThat(getDomain(columnDescriptor, timestampType, 0, null, ID, UTC)).isEqualTo(all(timestampType));

        long minValue = toEpochWithPrecision(baseTime, unitPrecision);
        long maxValue = toEpochWithPrecision(baseTime.plus(Duration.ofMillis(50)), unitPrecision);
        Object expectedMin = timestampWithTimeZone(precision, minValue, unitPrecision);
        Object expectedMax = timestampWithTimeZone(precision, maxValue, unitPrecision);
        assertThat(getDomain(columnDescriptor, timestampType, 10, longColumnStats(minValue, minValue), ID, UTC))
                .isEqualTo(singleValue(timestampType, expectedMin));
        assertThat(getDomain(columnDescriptor, timestampType, 10, longColumnStats(minValue, maxValue), ID, UTC))
                .isEqualTo(create(ValueSet.ofRanges(range(timestampType, expectedMin, true, expectedMax, true)), false));
    }

    @Test
    public void testTimestampWithTimeZoneInt64IgnoresConfiguredTimeZone()
            throws ParquetCorruptionException
    {
        PrimitiveType type = Types.required(INT64)
                .as(LogicalTypeAnnotation.timestampType(true, TimeUnit.MICROS))
                .named("TimestampColumn");
        ColumnDescriptor columnDescriptor = new ColumnDescriptor(new String[] {}, type, 0, 0);
        TimestampWithTimeZoneType timestampType = createTimestampWithTimeZoneType(6);

        // the UTC instant of the America/New_York fall-back, which makes local time go backwards
        LocalDateTime transition = LocalDateTime.of(2024, 11, 3, 6, 0);
        long minValue = toEpochWithPrecision(transition.minusMinutes(30), 6);
        long maxValue = toEpochWithPrecision(transition.plusMinutes(30), 6);
        Domain expected = create(ValueSet.ofRanges(range(
                timestampType,
                timestampWithTimeZone(6, minValue, 6),
                true,
                timestampWithTimeZone(6, maxValue, 6),
                true)), false);
        assertThat(getDomain(columnDescriptor, timestampType, 10, longColumnStats(minValue, maxValue), ID, DateTimeZone.forID("America/New_York"))).isEqualTo(expected);
        assertThat(getDomain(columnDescriptor, timestampType, 10, longColumnStats(minValue, maxValue), ID, DateTimeZone.forID("Asia/Singapore"))).isEqualTo(expected);
    }

    @Test
    public void testTimestampWithTimeZoneInt64WithoutTimestampAnnotationIsUnbounded()
            throws ParquetCorruptionException
    {
        PrimitiveType type = Types.required(INT64).named("TimestampColumn");
        ColumnDescriptor columnDescriptor = new ColumnDescriptor(new String[] {}, type, 0, 0);
        TimestampWithTimeZoneType timestampType = createTimestampWithTimeZoneType(6);
        assertThat(getDomain(columnDescriptor, timestampType, 10, longColumnStats(1, 2), ID, UTC))
                .isEqualTo(create(ValueSet.all(timestampType), false));
    }

    @Test
    public void testTimestampWithTimeZoneMatchesWithStatistics()
            throws ParquetCorruptionException
    {
        PrimitiveType type = Types.required(INT64)
                .as(LogicalTypeAnnotation.timestampType(true, TimeUnit.MICROS))
                .named("TimestampColumn");
        ColumnDescriptor column = new ColumnDescriptor(new String[] {}, type, 0, 0);
        TimestampWithTimeZoneType timestampType = createTimestampWithTimeZoneType(6);

        // values are compared as instants, so the zone of the predicate value does not matter
        long start = toEpochWithPrecision(LocalDateTime.of(2024, 1, 1, 0, 0), 6);
        long end = start + 1_000_000;
        TimeZoneKey singapore = TimeZoneKey.getTimeZoneKey("Asia/Singapore");
        TupleDomain<ColumnDescriptor> effectivePredicate = withColumnDomains(ImmutableMap.of(
                column, create(ValueSet.ofRanges(range(
                        timestampType,
                        fromEpochMillisAndFraction(floorDiv(start, MICROSECONDS_PER_MILLISECOND), 0, singapore),
                        true,
                        fromEpochMillisAndFraction(floorDiv(end, MICROSECONDS_PER_MILLISECOND), 0, singapore),
                        true)), false)));
        TupleDomainParquetPredicate parquetPredicate = new TupleDomainParquetPredicate(effectivePredicate, List.of(column), UTC);

        assertThat(parquetPredicate.getIndexLookupCandidates(ImmutableMap.of(column, 2L), ImmutableMap.of(column, longColumnStats(start - 2_000_000, start - 1)), ID)).isEmpty();
        assertThat(parquetPredicate.getIndexLookupCandidates(ImmutableMap.of(column, 2L), ImmutableMap.of(column, longColumnStats(end + 1, end + 2_000_000)), ID)).isEmpty();
        assertThat(parquetPredicate.getIndexLookupCandidates(ImmutableMap.of(column, 2L), ImmutableMap.of(column, longColumnStats(start - 1, start)), ID).isPresent()).isTrue();
        assertThat(parquetPredicate.getIndexLookupCandidates(ImmutableMap.of(column, 2L), ImmutableMap.of(column, longColumnStats(start + 10, start + 20)), ID).isPresent()).isTrue();
    }

    private static Object timestampWithTimeZone(int precision, long epochInUnit, int unitPrecision)
    {
        long epochNanos = epochInUnit * LongMath.pow(10, 9 - unitPrecision);
        if (precision < 9) {
            long scale = LongMath.pow(10, 9 - precision);
            epochNanos = LongMath.divide(epochNanos, scale, RoundingMode.HALF_UP) * scale;
        }
        long epochMillis = floorDiv(epochNanos, 1_000_000);
        if (precision <= 3) {
            return packDateTimeWithZone(epochMillis, UTC_KEY);
        }
        return fromEpochMillisAndFraction(epochMillis, toIntExact(floorMod(epochNanos, 1_000_000) * 1_000L), UTC_KEY);
    }

    private static long toEpochWithPrecision(LocalDateTime time, int precision)
    {
        long scaledEpochSeconds = time.toEpochSecond(ZoneOffset.UTC) * (long) Math.pow(10, precision);
        long fractionOfSecond = LongMath.divide(time.getNano(), (long) Math.pow(10, 9 - precision), RoundingMode.HALF_UP);
        return scaledEpochSeconds + fractionOfSecond;
    }

    private static BinaryStatistics timestampColumnStats(LocalDateTime minimum, LocalDateTime maximum)
    {
        return (BinaryStatistics) Statistics.getBuilderForReading(Types.optional(BINARY).named("TimestampColumn"))
                .withMin(toParquetEncoding(minimum))
                .withMax(toParquetEncoding(maximum))
                .withNumNulls(0)
                .build();
    }

    private static byte[] toParquetEncoding(LocalDateTime timestamp)
    {
        long startOfDay = timestamp.toLocalDate().atStartOfDay().toInstant(ZoneOffset.UTC).toEpochMilli();
        long timeOfDayNanos = (long) ((timestamp.atZone(ZoneOffset.UTC).toInstant().toEpochMilli() - startOfDay) * Math.pow(10, 6)) + timestamp.getNano() % NANOSECONDS_PER_MILLISECOND;

        Slice slice = Slices.allocate(12);
        slice.setLong(0, timeOfDayNanos);
        slice.setInt(8, millisToJulianDay(startOfDay));
        return slice.byteArray();
    }

    private static int millisToJulianDay(long timestamp)
    {
        return toIntExact(MILLISECONDS.toDays(timestamp) + JULIAN_EPOCH_OFFSET_DAYS);
    }

    @Test
    public void testVarcharMatchesWithStatistics()
            throws ParquetCorruptionException
    {
        String value = "Test";
        ColumnDescriptor column = createColumnDescriptor(BINARY, "VarcharColumn");
        TupleDomain<ColumnDescriptor> effectivePredicate = getEffectivePredicate(column, createVarcharType(255), utf8Slice(value));
        TupleDomainParquetPredicate parquetPredicate = new TupleDomainParquetPredicate(effectivePredicate, List.of(column), UTC);
        PrimitiveType type = column.getPrimitiveType();
        Statistics<?> stats = Statistics.getBuilderForReading(type)
                .withMin(value.getBytes(UTF_8))
                .withMax(value.getBytes(UTF_8))
                .withNumNulls(1L)
                .build();
        assertThat(parquetPredicate.getIndexLookupCandidates(ImmutableMap.of(column, 2L), ImmutableMap.of(column, stats), ID))
                .isEqualTo(Optional.of(ImmutableList.of(column)));
    }

    @Test
    public void testIntegerMatchesWithStatistics()
            throws ParquetCorruptionException
    {
        testIntegerMatchesWithStatistics(INTEGER);
        testIntegerMatchesWithStatistics(SMALLINT);
        testIntegerMatchesWithStatistics(TINYINT);
    }

    private void testIntegerMatchesWithStatistics(Type typeForParquetInt32)
            throws ParquetCorruptionException
    {
        ColumnDescriptor column = createColumnDescriptor(INT32, "Test column");
        TupleDomain<ColumnDescriptor> effectivePredicate = TupleDomain.withColumnDomains(ImmutableMap.of(
                column, Domain.create(ValueSet.of(typeForParquetInt32, 42L, 43L, 44L, 112L), false)));
        TupleDomainParquetPredicate parquetPredicate = new TupleDomainParquetPredicate(effectivePredicate, List.of(column), UTC);

        assertThat(parquetPredicate.getIndexLookupCandidates(ImmutableMap.of(column, 2L), ImmutableMap.of(column, intColumnStats(32, 42)), ID))
                .isEqualTo(Optional.of(ImmutableList.of(column)));
        assertThat(parquetPredicate.getIndexLookupCandidates(ImmutableMap.of(column, 2L), ImmutableMap.of(column, intColumnStats(30, 40)), ID)).isEmpty();
        assertThat(parquetPredicate.getIndexLookupCandidates(ImmutableMap.of(column, 2L), ImmutableMap.of(column, intColumnStats(1024, 0x10000 + 42)), ID).isPresent())
                .isEqualTo(typeForParquetInt32 != INTEGER); // stats invalid for smallint/tinyint
    }

    @Test
    public void testBigintMatchesWithStatistics()
            throws ParquetCorruptionException
    {
        ColumnDescriptor column = new ColumnDescriptor(new String[] {"path"}, Types.optional(INT64).named("Test column"), 0, 0);
        TupleDomain<ColumnDescriptor> effectivePredicate = TupleDomain.withColumnDomains(ImmutableMap.of(
                column, Domain.create(ValueSet.of(BIGINT, 42L, 43L, 44L, 404L), false)));
        TupleDomainParquetPredicate parquetPredicate = new TupleDomainParquetPredicate(effectivePredicate, List.of(column), UTC);

        assertThat(parquetPredicate.getIndexLookupCandidates(ImmutableMap.of(column, 2L), ImmutableMap.of(column, longColumnStats(32, 42)), ID))
                .isEqualTo(Optional.of(ImmutableList.of(column)));
        assertThat(parquetPredicate.getIndexLookupCandidates(ImmutableMap.of(column, 2L), ImmutableMap.of(column, longColumnStats(30, 40)), ID)).isEmpty();
        assertThat(parquetPredicate.getIndexLookupCandidates(ImmutableMap.of(column, 2L), ImmutableMap.of(column, longColumnStats(1024, 0x10000 + 42)), ID)).isEmpty();
    }

    @Test
    public void testVarcharMatchesWithDictionaryDescriptor()
    {
        ColumnDescriptor column = new ColumnDescriptor(new String[] {"path"}, Types.optional(BINARY).named("Test column"), 0, 0);
        TupleDomain<ColumnDescriptor> effectivePredicate = getEffectivePredicate(column, createVarcharType(255), EMPTY_SLICE);
        TupleDomainParquetPredicate parquetPredicate = new TupleDomainParquetPredicate(effectivePredicate, List.of(column), UTC);
        DictionaryPage page = new DictionaryPage(Slices.wrappedBuffer(new byte[] {0, 0, 0, 0}), 1, PLAIN_DICTIONARY);
        assertThat(parquetPredicate.matches(new DictionaryDescriptor(column, true, Optional.of(page)))).isTrue();
        assertThat(parquetPredicate.matches(new DictionaryDescriptor(column, false, Optional.of(page)))).isTrue();

        effectivePredicate = withColumnDomains(ImmutableMap.of(
                column, singleValue(createVarcharType(255), Slices.utf8Slice("abc"), true)));
        parquetPredicate = new TupleDomainParquetPredicate(effectivePredicate, List.of(column), UTC);
        assertThat(parquetPredicate.matches(new DictionaryDescriptor(column, true, Optional.of(page)))).isTrue();
        assertThat(parquetPredicate.matches(new DictionaryDescriptor(column, false, Optional.of(page)))).isFalse();
    }

    @Test
    public void testEmptyDictionary()
    {
        ColumnDescriptor column = new ColumnDescriptor(new String[] {"path"}, Types.optional(BINARY).named("Test column"), 0, 0);
        ColumnDescriptor descriptor = new ColumnDescriptor(column.getPath(), column.getPrimitiveType(), 0, 0);
        VarcharType type = createVarcharType(255);

        DictionaryPage dictionary = new DictionaryPage(EMPTY_SLICE, 0, PLAIN_DICTIONARY);
        TupleDomainParquetPredicate predicate;

        // only non-nulls allowed
        predicate = new TupleDomainParquetPredicate(
                withColumnDomains(Map.of(descriptor, notNull(type))),
                List.of(column),
                UTC);
        assertThat(predicate.matches(new DictionaryDescriptor(column, true, Optional.of(dictionary)))).isFalse();
        assertThat(predicate.matches(new DictionaryDescriptor(column, false, Optional.of(dictionary)))).isFalse();

        // only nulls allowed
        predicate = new TupleDomainParquetPredicate(
                withColumnDomains(Map.of(descriptor, onlyNull(type))),
                List.of(column),
                UTC);
        assertThat(predicate.matches(new DictionaryDescriptor(column, true, Optional.of(dictionary)))).isTrue();
        assertThat(predicate.matches(new DictionaryDescriptor(column, false, Optional.of(dictionary)))).isFalse();

        // mixed non-nulls and nulls allowed
        predicate = new TupleDomainParquetPredicate(
                withColumnDomains(Map.of(descriptor, singleValue(type, EMPTY_SLICE, true))),
                List.of(column),
                UTC);
        assertThat(predicate.matches(new DictionaryDescriptor(column, true, Optional.of(dictionary)))).isTrue();
        assertThat(predicate.matches(new DictionaryDescriptor(column, false, Optional.of(dictionary)))).isFalse();
    }

    @Test
    public void testIndexLookupCandidates()
            throws ParquetCorruptionException
    {
        ColumnDescriptor columnA = new ColumnDescriptor(new String[] {"pathA"}, Types.optional(INT64).named("Test column A"), 0, 0);
        ColumnDescriptor columnB = new ColumnDescriptor(new String[] {"pathB"}, Types.optional(INT64).named("Test column B"), 0, 0);
        TupleDomain<ColumnDescriptor> effectivePredicate = TupleDomain.withColumnDomains(ImmutableMap.of(
                columnA, Domain.create(ValueSet.of(BIGINT, 42L, 43L, 44L, 404L), false),
                columnB, Domain.create(ValueSet.ofRanges(range(BIGINT, 42L, true, 404L, true)), false)));

        TupleDomainParquetPredicate parquetPredicate = new TupleDomainParquetPredicate(effectivePredicate, List.of(columnA), UTC);
        assertThat(parquetPredicate.getIndexLookupCandidates(
                ImmutableMap.of(columnA, 2L, columnB, 2L),
                ImmutableMap.of(columnA, longColumnStats(32, 42), columnB, longColumnStats(42, 500)),
                ID))
                .isEqualTo(Optional.of(ImmutableList.of(columnA)));

        parquetPredicate = new TupleDomainParquetPredicate(effectivePredicate, ImmutableList.of(columnA, columnB), UTC);
        // column stats missing on columnB
        assertThat(parquetPredicate.getIndexLookupCandidates(ImmutableMap.of(columnA, 2L), ImmutableMap.of(columnA, longColumnStats(32, 42)), ID))
                .isEqualTo(Optional.of(ImmutableList.of(columnA, columnB)));

        // All possible values for columnB are covered by effectivePredicate
        assertThat(parquetPredicate.getIndexLookupCandidates(
                ImmutableMap.of(columnA, 2L, columnB, 2L),
                ImmutableMap.of(columnA, longColumnStats(32, 42), columnB, longColumnStats(50, 400)),
                ID))
                .isEqualTo(Optional.of(ImmutableList.of(columnA)));

        assertThat(parquetPredicate.getIndexLookupCandidates(
                ImmutableMap.of(columnA, 2L, columnB, 2L),
                ImmutableMap.of(columnA, longColumnStats(32, 42), columnB, longColumnStats(42, 500)),
                ID))
                .isEqualTo(Optional.of(ImmutableList.of(columnA, columnB)));
    }

    @Test
    public void testGuardedDomains()
            throws ParquetCorruptionException
    {
        ColumnDescriptor typedValue = new ColumnDescriptor(new String[] {"typed_value"}, Types.optional(INT64).named("typed_value"), 0, 1);
        ColumnDescriptor value = new ColumnDescriptor(new String[] {"value"}, Types.optional(BINARY).named("value"), 0, 1);
        Statistics<?> onlyNulls = Statistics.getBuilderForReading(value.getPrimitiveType()).withNumNulls(2).build();
        Statistics<?> oneValue = Statistics.getBuilderForReading(value.getPrimitiveType()).withNumNulls(1).build();
        Statistics<?> noNullCount = Statistics.getBuilderForReading(value.getPrimitiveType()).build();

        // The typed values are between 0 and 10, but the row group can have a match in the other column
        GuardedDomain noTypedMatch = new GuardedDomain(typedValue, singleValue(BIGINT, 100L), ImmutableList.of(value));
        assertThat(excludesRowGroup(typedValue, value, onlyNulls, noTypedMatch)).isTrue();
        assertThat(excludesRowGroup(typedValue, value, oneValue, noTypedMatch)).isFalse();
        assertThat(excludesRowGroup(typedValue, value, noNullCount, noTypedMatch)).isFalse();
        assertThat(excludesRowGroup(typedValue, value, null, noTypedMatch)).isFalse();
        assertThat(excludesRowGroup(typedValue, value, oneValue, new GuardedDomain(typedValue, singleValue(BIGINT, 100L), ImmutableList.of()))).isTrue();

        // Several domains of a column must all match
        GuardedDomain low = new GuardedDomain(typedValue, Domain.create(ValueSet.ofRanges(lessThan(BIGINT, 5L)), false), ImmutableList.of(value));
        GuardedDomain high = new GuardedDomain(typedValue, Domain.create(ValueSet.ofRanges(greaterThan(BIGINT, 5L)), false), ImmutableList.of(value));
        assertThat(excludesRowGroup(typedValue, value, onlyNulls, low)).isFalse();
        assertThat(excludesRowGroup(typedValue, value, onlyNulls, high)).isFalse();
        assertThat(excludesRowGroup(typedValue, value, onlyNulls, low, high)).isTrue();

        TupleDomainParquetPredicate predicate = new TupleDomainParquetPredicate(TupleDomain.all(), ImmutableList.of(low), ImmutableList.of(typedValue, value), UTC);
        assertThatThrownBy(() -> predicate.getIndexLookupCandidates(ImmutableMap.of(), ImmutableMap.of(), ID))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Guarded domains must be checked for a row group first");
    }

    /**
     * Returns whether the statistics of the row group exclude every row, if the typed values are between 0 and 10.
     */
    private static boolean excludesRowGroup(ColumnDescriptor typedValue, ColumnDescriptor value, Statistics<?> valueStatistics, GuardedDomain... guardedDomains)
            throws ParquetCorruptionException
    {
        Statistics<?> typedValueStatistics = longColumnStats(0, 10);
        PrunedBlockMetadata rowGroup = createPrunedColumnsMetadata(
                new BlockMetadata(0, 2, ImmutableList.of(columnChunk(typedValue, typedValueStatistics), columnChunk(value, valueStatistics))),
                ID,
                ImmutableMap.of(ImmutableList.copyOf(typedValue.getPath()), typedValue, ImmutableList.copyOf(value.getPath()), value));
        return new TupleDomainParquetPredicate(TupleDomain.all(), ImmutableList.copyOf(guardedDomains), ImmutableList.of(typedValue, value), UTC)
                .forRowGroup(rowGroup)
                .getIndexLookupCandidates(ImmutableMap.of(typedValue, 2L), ImmutableMap.of(typedValue, typedValueStatistics), ID)
                .isEmpty();
    }

    private static ColumnChunkMetadata columnChunk(ColumnDescriptor column, Statistics<?> statistics)
    {
        return ColumnChunkMetadata.get(ColumnPath.get(column.getPath()), column.getPrimitiveType(), UNCOMPRESSED, null, ImmutableSet.of(), statistics, 0, 0, 2, 0, 0);
    }

    @Test
    public void testColumnIndexWithNullPages()
            throws Exception
    {
        ColumnIndex columnIndex = ColumnIndexBuilder.build(
                Types.required(INT64).named("test_int64"),
                BoundaryOrder.UNORDERED,
                asList(true, false, true, false, true, false),
                asList(1L, 2L, 3L, 4L, 5L, 6L),
                toByteBufferList(null, 2L, null, 4L, null, 9L),
                toByteBufferList(null, 3L, null, 15L, null, 10L));
        ColumnDescriptor column = new ColumnDescriptor(new String[] {"path"}, Types.optional(INT64).named("Test column"), 0, 0);
        assertThat(getDomain(BIGINT, 200, columnIndex, new ParquetDataSourceId("test"), column, UTC))
                .isEqualTo(Domain.create(
                        ValueSet.ofRanges(
                                range(BIGINT, 2L, true, 3L, true),
                                range(BIGINT, 4L, true, 15L, true),
                                range(BIGINT, 9L, true, 10L, true)),
                        true));
    }

    @Test
    public void testColumnIndexWithNoNullsCount()
            throws Exception
    {
        ColumnIndex columnIndex = ColumnIndexBuilder.build(
                Types.required(INT64).named("test_int64"),
                BoundaryOrder.UNORDERED,
                asList(false, false, false),
                null,
                toByteBufferList(2L, 4L, 9L),
                toByteBufferList(3L, 15L, 10L));
        ColumnDescriptor column = new ColumnDescriptor(new String[] {"path"}, Types.optional(INT64).named("Test column"), 0, 0);
        assertThat(getDomain(BIGINT, 200, columnIndex, new ParquetDataSourceId("test"), column, UTC))
                .isEqualTo(Domain.create(
                        ValueSet.ofRanges(
                                range(BIGINT, 2L, true, 3L, true),
                                range(BIGINT, 4L, true, 15L, true),
                                range(BIGINT, 9L, true, 10L, true)),
                        true));
    }

    @Test
    public void testColumnIndexWithOnlyNullPagesAndNoNullsCount()
            throws Exception
    {
        ColumnIndex columnIndex = ColumnIndexBuilder.build(
                Types.required(INT64).named("test_int64"),
                BoundaryOrder.UNORDERED,
                asList(true, true, true),
                null,
                toByteBufferList(null, null, null),
                toByteBufferList(null, null, null));
        ColumnDescriptor column = new ColumnDescriptor(new String[] {"path"}, Types.optional(INT64).named("Test column"), 0, 0);
        assertThat(getDomain(BIGINT, 200, columnIndex, new ParquetDataSourceId("test"), column, UTC))
                .isEqualTo(Domain.onlyNull(BIGINT));
    }

    @Test
    public void testUnsignedIntegerColumnIndex()
            throws Exception
    {
        PrimitiveType unsignedType = Types.required(INT32).as(intType(32, false)).named("test_uint32");
        ColumnDescriptor column = new ColumnDescriptor(new String[] {"path"}, unsignedType, 0, 0);
        // pages holding 1 to 2 and 3000000000 to 4294967295, which are read as -1294967296 to -1
        ColumnIndex columnIndex = ColumnIndexBuilder.build(
                unsignedType,
                BoundaryOrder.ASCENDING,
                asList(false, false),
                asList(0L, 0L),
                toIntByteBufferList(1, (int) 3000000000L),
                toIntByteBufferList(2, (int) 4294967295L));
        assertThat(getDomain(BIGINT, 200, columnIndex, ID, column, UTC))
                .isEqualTo(Domain.create(
                        ValueSet.ofRanges(
                                range(BIGINT, -1294967296L, true, -1L, true),
                                range(BIGINT, 1L, true, 2L, true)),
                        false));

        // the bounds of the second page straddle the sign bit, and the first page holds a null
        columnIndex = ColumnIndexBuilder.build(
                unsignedType,
                BoundaryOrder.UNORDERED,
                asList(false, false, false),
                asList(1L, 0L, 0L),
                toIntByteBufferList(1, 1, 3),
                toIntByteBufferList(2, (int) 4294967295L, 4));
        assertThat(getDomain(BIGINT, 200, columnIndex, ID, column, UTC)).isEqualTo(Domain.all(BIGINT));
    }

    private ColumnDescriptor createColumnDescriptor(PrimitiveTypeName typeName, String columnName)
    {
        return new ColumnDescriptor(new String[] {}, new PrimitiveType(REQUIRED, typeName, columnName), 0, 0);
    }

    private ColumnDescriptor createColumnDescriptor(PrimitiveTypeName typeName, LogicalTypeAnnotation typeAnnotation, String columnName)
    {
        return new ColumnDescriptor(new String[] {}, new PrimitiveType(REQUIRED, typeName, columnName).withLogicalTypeAnnotation(typeAnnotation), 0, 0);
    }

    private TupleDomain<ColumnDescriptor> getEffectivePredicate(ColumnDescriptor column, VarcharType type, Slice value)
    {
        ColumnDescriptor predicateColumn = new ColumnDescriptor(column.getPath(), column.getPrimitiveType(), 0, 0);
        Domain predicateDomain = singleValue(type, value);
        Map<ColumnDescriptor, Domain> predicateColumns = Map.of(predicateColumn, predicateDomain);
        return withColumnDomains(predicateColumns);
    }

    private static FloatStatistics floatColumnStats(float minimum, float maximum)
    {
        return floatColumnStats(minimum, maximum, false);
    }

    private static FloatStatistics floatColumnStats(float minimum, float maximum, boolean hasNulls)
    {
        return (FloatStatistics) Statistics.getBuilderForReading(Types.optional(FLOAT).named("FloatColumn"))
                .withMin(BytesUtils.longToBytes(Float.floatToRawIntBits(minimum)))
                .withMax(BytesUtils.longToBytes(Float.floatToRawIntBits(maximum)))
                .withNumNulls(hasNulls ? 1 : 0)
                .build();
    }

    private static DoubleStatistics doubleColumnStats(double minimum, double maximum)
    {
        return doubleColumnStats(minimum, maximum, false);
    }

    private static DoubleStatistics doubleColumnStats(double minimum, double maximum, boolean hasNulls)
    {
        return (DoubleStatistics) Statistics.getBuilderForReading(Types.optional(PrimitiveTypeName.DOUBLE).named("DoubleColumn"))
                .withMin(BytesUtils.longToBytes(Double.doubleToLongBits(minimum)))
                .withMax(BytesUtils.longToBytes(Double.doubleToLongBits(maximum)))
                .withNumNulls(hasNulls ? 1 : 0)
                .build();
    }

    private static IntStatistics intColumnStats(int minimum, int maximum)
    {
        return (IntStatistics) Statistics.getBuilderForReading(Types.optional(INT32).named("IntColumn"))
                .withMin(BytesUtils.intToBytes(minimum))
                .withMax(BytesUtils.intToBytes(maximum))
                .withNumNulls(0)
                .build();
    }

    private static LongStatistics longColumnStats(long minimum, long maximum)
    {
        return (LongStatistics) Statistics.getBuilderForReading(Types.optional(INT64).named("LongColumn"))
                .withMin(BytesUtils.longToBytes(minimum))
                .withMax(BytesUtils.longToBytes(maximum))
                .withNumNulls(0)
                .build();
    }

    private static BinaryStatistics binaryColumnStats(long minimum, long maximum)
    {
        return binaryColumnStats(BigInteger.valueOf(minimum), BigInteger.valueOf(maximum));
    }

    private static BinaryStatistics binaryColumnStats(BigInteger minimum, BigInteger maximum)
    {
        return (BinaryStatistics) Statistics.getBuilderForReading(Types.optional(BINARY).named("BinaryColumn"))
                .withMin(paddingBigInteger(minimum, 16))
                .withMax(paddingBigInteger(maximum, 16))
                .withNumNulls(0)
                .build();
    }

    private static LongStatistics longOnlyNullsStats(long numNulls)
    {
        return (LongStatistics) Statistics.getBuilderForReading(Types.optional(INT64).named("LongColumn"))
                .withNumNulls(numNulls)
                .build();
    }

    private DictionaryDescriptor intDictionaryDescriptor(int... values)
            throws Exception
    {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        try (LittleEndianDataOutputStream out = new LittleEndianDataOutputStream(buf)) {
            for (int val : values) {
                out.writeInt(val);
            }
        }
        return new DictionaryDescriptor(
                new ColumnDescriptor(new String[] {"dummy"}, new PrimitiveType(OPTIONAL, INT32, 0, "IntColumn"), 1, 1),
                true,
                Optional.of(new DictionaryPage(Slices.wrappedBuffer(buf.toByteArray()), values.length, PLAIN_DICTIONARY)));
    }

    private DictionaryDescriptor floatDictionaryDescriptor(float... values)
            throws Exception
    {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        try (LittleEndianDataOutputStream out = new LittleEndianDataOutputStream(buf)) {
            for (float val : values) {
                out.writeFloat(val);
            }
        }
        return new DictionaryDescriptor(
                new ColumnDescriptor(new String[] {"dummy"}, new PrimitiveType(OPTIONAL, FLOAT, 0, "FloatColumn"), 1, 1),
                true,
                Optional.of(new DictionaryPage(Slices.wrappedBuffer(buf.toByteArray()), values.length, PLAIN_DICTIONARY)));
    }

    private DictionaryDescriptor doubleDictionaryDescriptor(double... values)
            throws Exception
    {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        try (LittleEndianDataOutputStream out = new LittleEndianDataOutputStream(buf)) {
            for (double val : values) {
                out.writeDouble(val);
            }
        }
        return new DictionaryDescriptor(
                new ColumnDescriptor(new String[] {"dummy"}, new PrimitiveType(OPTIONAL, PrimitiveTypeName.DOUBLE, 0, "DoubleColumn"), 1, 1),
                true,
                Optional.of(new DictionaryPage(Slices.wrappedBuffer(buf.toByteArray()), values.length, PLAIN_DICTIONARY)));
    }

    private static LongTimestamp longTimestamp(long precision, LocalDateTime start)
    {
        checkArgument(precision > MAX_SHORT_PRECISION && precision <= TimestampType.MAX_PRECISION, "Precision is out of range");
        return new LongTimestamp(
                start.atZone(ZoneOffset.UTC).toInstant().getEpochSecond() * MICROSECONDS_PER_SECOND + start.getLong(MICRO_OF_SECOND),
                toIntExact(round((start.getNano() % PICOSECONDS_PER_NANOSECOND) * (long) PICOSECONDS_PER_NANOSECOND, toIntExact(TimestampType.MAX_PRECISION - precision))));
    }

    private static List<ByteBuffer> toByteBufferList(Long... values)
    {
        List<ByteBuffer> buffers = new ArrayList<>(values.length);
        for (Long value : values) {
            if (value == null) {
                buffers.add(ByteBuffer.allocate(0));
            }
            else {
                buffers.add(ByteBuffer.wrap(BytesUtils.longToBytes(value)));
            }
        }
        return buffers;
    }

    private static List<ByteBuffer> toIntByteBufferList(int... values)
    {
        List<ByteBuffer> buffers = new ArrayList<>(values.length);
        for (int value : values) {
            buffers.add(ByteBuffer.wrap(BytesUtils.intToBytes(value)));
        }
        return buffers;
    }
}
