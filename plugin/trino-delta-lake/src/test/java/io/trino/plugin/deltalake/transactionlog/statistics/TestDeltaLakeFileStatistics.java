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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.json.JsonMapperProvider;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.local.LocalInputFile;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.deltalake.DeltaLakeColumnHandle;
import io.trino.plugin.deltalake.DeltaLakeColumnProjectionInfo;
import io.trino.plugin.deltalake.DeltaLakeConfig;
import io.trino.plugin.deltalake.transactionlog.DeltaLakeTransactionLogEntry;
import io.trino.plugin.deltalake.transactionlog.MetadataEntry;
import io.trino.plugin.deltalake.transactionlog.ProtocolEntry;
import io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointEntryIterator;
import io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointSchemaManager;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.VarcharType;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.io.File;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Optional;
import java.util.OptionalInt;

import static com.google.common.base.Predicates.alwaysTrue;
import static com.google.common.collect.Iterators.getOnlyElement;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.deltalake.DeltaLakeColumnType.REGULAR;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.serializeStatsAsJson;
import static io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointEntryIterator.EntryType.METADATA;
import static io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointEntryIterator.EntryType.PROTOCOL;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.Decimals.encodeScaledValue;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.lang.Float.floatToIntBits;
import static java.time.ZoneOffset.UTC;
import static org.assertj.core.api.Assertions.assertThat;

public class TestDeltaLakeFileStatistics
{
    private final JsonMapper jsonMapper = new JsonMapperProvider().get();

    @Test
    public void testParseJsonStatistics()
            throws Exception
    {
        File statsFile = new File(getClass().getResource("all_type_statistics.json").toURI());
        DeltaLakeFileStatistics fileStatistics = jsonMapper.readValue(statsFile, DeltaLakeJsonFileStatistics.class);
        testStatisticsValues(fileStatistics);
    }

    @Test
    void testTightBoundsJsonRoundTrip()
            throws Exception
    {
        DeltaLakeJsonFileStatistics wideBounds = DeltaLakeJsonFileStatistics.create("{\"numRecords\":5,\"tightBounds\":false}");
        assertThat(wideBounds.getTightBounds()).contains(false);
        assertThat(DeltaLakeJsonFileStatistics.create(serializeStatsAsJson(wideBounds))).isEqualTo(wideBounds);

        DeltaLakeJsonFileStatistics tightBounds = DeltaLakeJsonFileStatistics.create("{\"numRecords\":5,\"tightBounds\":true}");
        assertThat(tightBounds.getTightBounds()).contains(true);
        assertThat(DeltaLakeJsonFileStatistics.create(serializeStatsAsJson(tightBounds))).isEqualTo(tightBounds);
    }

    @Test
    void testTimestampWithTimeZoneStatisticsTruncatedToMicroseconds()
            throws Exception
    {
        DeltaLakeJsonFileStatistics statistics = DeltaLakeJsonFileStatistics.create(
                "{\"numRecords\":1,\"minValues\":{\"ts\":\"2024-01-15T10:30:00.123456789Z\"},\"maxValues\":{\"ts\":\"2024-01-15T10:30:00.123456789Z\"},\"nullCount\":{\"ts\":0}}");
        DeltaLakeColumnHandle column = new DeltaLakeColumnHandle("ts", TIMESTAMP_TZ_MICROS, OptionalInt.empty(), "ts", TIMESTAMP_TZ_MICROS, REGULAR, Optional.empty());
        LongTimestampWithTimeZone expected = LongTimestampWithTimeZone.fromEpochMillisAndFraction(LocalDateTime.parse("2024-01-15T10:30:00.123").toInstant(UTC).toEpochMilli(), 456_000_000, UTC_KEY);
        assertThat(statistics.getMinColumnValue(column)).contains(expected);
        assertThat(statistics.getMaxColumnValue(column)).contains(expected);
    }

    @Test
    void testRetainedSizeCountsStructFieldDecimalBounds()
    {
        String decimal = "12345678901234567890.123456789012345678";
        long topLevelDecimalBoundsSize = retainedSize("{\"d\":%s}".formatted(decimal)) - retainedSize("{\"d\":1}");
        assertThat(topLevelDecimalBoundsSize).isPositive();
        assertThat(retainedSize("{\"s\":{\"d\":%s}}".formatted(decimal)) - retainedSize("{\"s\":{\"d\":1}}")).isEqualTo(topLevelDecimalBoundsSize);
        assertThat(retainedSize("{\"s\":{\"t\":{\"d\":%s}}}".formatted(decimal)) - retainedSize("{\"s\":{\"t\":{\"d\":1}}}")).isEqualTo(topLevelDecimalBoundsSize);
    }

    private static long retainedSize(String bounds)
    {
        return DeltaLakeJsonFileStatistics.create("{\"numRecords\":1,\"minValues\":%s,\"maxValues\":%s}".formatted(bounds, bounds)).getRetainedSizeInBytes();
    }

    @Test
    void testNestedLegacyTimestampWithTimeZoneStatisticsAreIgnored()
    {
        Type rowType = RowType.rowType(RowType.field("ts", TIMESTAMP_TZ_MICROS));
        DeltaLakeColumnHandle column = new DeltaLakeColumnHandle(
                "row",
                rowType,
                OptionalInt.empty(),
                "row",
                rowType,
                REGULAR,
                Optional.of(new DeltaLakeColumnProjectionInfo(TIMESTAMP_TZ_MICROS, ImmutableList.of(0), ImmutableList.of("ts"))));
        LongTimestampWithTimeZone legacyTimestamp = LongTimestampWithTimeZone.fromEpochMillisAndFraction(
                LocalDateTime.parse("1899-01-01T00:00:00").toInstant(UTC).toEpochMilli(),
                0,
                UTC_KEY);
        DeltaLakeParquetFileStatistics statistics = new DeltaLakeParquetFileStatistics(
                Optional.of(1L),
                Optional.of(ImmutableMap.of("row", ImmutableMap.of("ts", legacyTimestamp))),
                Optional.of(ImmutableMap.of("row", ImmutableMap.of("ts", legacyTimestamp))),
                Optional.of(ImmutableMap.of("row", ImmutableMap.of("ts", 0L))));

        assertThat(statistics.getMinColumnValue(column)).isEmpty();
        assertThat(statistics.getMaxColumnValue(column)).isEmpty();
    }

    @Test
    void testMissingTightBounds()
            throws Exception
    {
        DeltaLakeJsonFileStatistics statistics = new DeltaLakeJsonFileStatistics(Optional.of(5L), Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        assertThat(statistics.getTightBounds()).isEmpty();
        assertThat(serializeStatsAsJson(statistics)).doesNotContain("tightBounds");
        assertThat(DeltaLakeJsonFileStatistics.create("{\"numRecords\":5}")).isEqualTo(statistics);
        assertThat(DeltaLakeJsonFileStatistics.create("{\"numRecords\":5,\"tightBounds\":null}")).isEqualTo(statistics);
        assertThat(new DeltaLakeParquetFileStatistics(Optional.of(5L), Optional.empty(), Optional.empty(), Optional.empty()).getTightBounds()).isEmpty();
    }

    @Test
    public void testParseParquetStatistics()
            throws Exception
    {
        File statsFile = new File(getClass().getResource("/databricks73/pruning/parquet_struct_statistics/_delta_log/00000000000000000010.checkpoint.parquet").toURI());

        TypeManager typeManager = TESTING_TYPE_MANAGER;
        CheckpointSchemaManager checkpointSchemaManager = new CheckpointSchemaManager(typeManager);

        TrinoInputFile checkpointFile = new LocalInputFile(statsFile);

        CheckpointEntryIterator metadataEntryIterator = new CheckpointEntryIterator(
                checkpointFile,
                SESSION,
                checkpointFile.length(),
                checkpointSchemaManager,
                typeManager,
                ImmutableSet.of(METADATA),
                Optional.empty(),
                Optional.empty(),
                new FileFormatDataSourceStats(),
                ParquetReaderOptions.defaultOptions(),
                true,
                new DeltaLakeConfig().getDomainCompactionThreshold(),
                TupleDomain.all(),
                Optional.empty());
        MetadataEntry metadataEntry = getOnlyElement(metadataEntryIterator).getMetaData();
        CheckpointEntryIterator protocolEntryIterator = new CheckpointEntryIterator(
                checkpointFile,
                SESSION,
                checkpointFile.length(),
                checkpointSchemaManager,
                typeManager,
                ImmutableSet.of(PROTOCOL),
                Optional.empty(),
                Optional.empty(),
                new FileFormatDataSourceStats(),
                ParquetReaderOptions.defaultOptions(),
                true,
                new DeltaLakeConfig().getDomainCompactionThreshold(),
                TupleDomain.all(),
                Optional.empty());
        ProtocolEntry protocolEntry = getOnlyElement(protocolEntryIterator).getProtocol();

        CheckpointEntryIterator checkpointEntryIterator = new CheckpointEntryIterator(
                checkpointFile,
                SESSION,
                checkpointFile.length(),
                checkpointSchemaManager,
                typeManager,
                ImmutableSet.of(CheckpointEntryIterator.EntryType.ADD),
                Optional.of(metadataEntry),
                Optional.of(protocolEntry),
                new FileFormatDataSourceStats(),
                ParquetReaderOptions.defaultOptions(),
                true,
                new DeltaLakeConfig().getDomainCompactionThreshold(),
                TupleDomain.all(),
                Optional.of(alwaysTrue()));
        DeltaLakeTransactionLogEntry matchingAddFileEntry = null;
        while (checkpointEntryIterator.hasNext()) {
            DeltaLakeTransactionLogEntry entry = checkpointEntryIterator.next();
            if (entry.getAdd() != null && entry.getAdd().getPath().contains("part-00000-17951bea-0d04-43c1-979c-ea1fac19b382-c000.snappy.parquet")) {
                assertThat(matchingAddFileEntry).isNull();
                matchingAddFileEntry = entry;
            }
        }
        assertThat(matchingAddFileEntry).isNotNull();
        assertThat(matchingAddFileEntry.getAdd().getStats()).isPresent();
        testStatisticsValues(matchingAddFileEntry.getAdd().getStats().get());
    }

    private static void testStatisticsValues(DeltaLakeFileStatistics fileStatistics)
    {
        assertThat(fileStatistics.getNumRecords()).isEqualTo(Optional.of(1L));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("byt", TINYINT, OptionalInt.empty(), "byt", TINYINT, REGULAR, Optional.empty()))).isEqualTo(Optional.of(42L));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("dat", DATE, OptionalInt.empty(), "dat", DATE, REGULAR, Optional.empty()))).isEqualTo(Optional.of(LocalDate.parse("5000-01-01").toEpochDay()));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("dec_long", DecimalType.createDecimalType(25, 3), OptionalInt.empty(), "dec_long", DecimalType.createDecimalType(25, 3), REGULAR, Optional.empty()))).isEqualTo(Optional.of(encodeScaledValue(new BigDecimal("999999999999.123"), 3)));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("dec_short", DecimalType.createDecimalType(5, 1), OptionalInt.empty(), "dec_short", DecimalType.createDecimalType(5, 1), REGULAR, Optional.empty()))).isEqualTo(Optional.of(new BigDecimal("10.1").unscaledValue().longValueExact()));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("dou", DoubleType.DOUBLE, OptionalInt.empty(), "dou", DoubleType.DOUBLE, REGULAR, Optional.empty()))).isEqualTo(Optional.of(0.321));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("fl", REAL, OptionalInt.empty(), "fl", REAL, REGULAR, Optional.empty()))).isEqualTo(Optional.of((long) floatToIntBits(0.123f)));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("in", INTEGER, OptionalInt.empty(), "in", INTEGER, REGULAR, Optional.empty()))).isEqualTo(Optional.of(20000000L));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("l", BIGINT, OptionalInt.empty(), "l", BIGINT, REGULAR, Optional.empty()))).isEqualTo(Optional.of(10000000L));
        Type rowType = RowType.rowType(RowType.field("s1", INTEGER), RowType.field("s2", VarcharType.createUnboundedVarcharType()));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("row", rowType, OptionalInt.empty(), "row", rowType, REGULAR, Optional.empty()))).isEqualTo(Optional.empty());
        DeltaLakeColumnHandle nestedInteger = new DeltaLakeColumnHandle(
                "row",
                rowType,
                OptionalInt.empty(),
                "row",
                rowType,
                REGULAR,
                Optional.of(new DeltaLakeColumnProjectionInfo(INTEGER, ImmutableList.of(0), ImmutableList.of("s1"))));
        assertThat(fileStatistics.getMinColumnValue(nestedInteger)).isEqualTo(Optional.of(1L));
        assertThat(fileStatistics.getMaxColumnValue(nestedInteger)).isEqualTo(Optional.of(1L));
        assertThat(fileStatistics.getNullCount(nestedInteger)).isEqualTo(Optional.of(0L));
        DeltaLakeColumnHandle nestedString = new DeltaLakeColumnHandle(
                "row",
                rowType,
                OptionalInt.empty(),
                "row",
                rowType,
                REGULAR,
                Optional.of(new DeltaLakeColumnProjectionInfo(VarcharType.createUnboundedVarcharType(), ImmutableList.of(1), ImmutableList.of("s2"))));
        assertThat(fileStatistics.getMinColumnValue(nestedString)).isEqualTo(Optional.of(utf8Slice("a")));
        assertThat(fileStatistics.getMaxColumnValue(nestedString)).isEqualTo(Optional.of(utf8Slice("a")));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("arr", new ArrayType(INTEGER), OptionalInt.empty(), "arr", new ArrayType(INTEGER), REGULAR, Optional.empty()))).isEqualTo(Optional.empty());
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("m", new MapType(INTEGER, VarcharType.createUnboundedVarcharType(), new TypeOperators()), OptionalInt.empty(), "m", new MapType(INTEGER, VarcharType.createUnboundedVarcharType(), new TypeOperators()), REGULAR, Optional.empty()))).isEqualTo(Optional.empty());
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("sh", SMALLINT, OptionalInt.empty(), "sh", SMALLINT, REGULAR, Optional.empty()))).isEqualTo(Optional.of(123L));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("str", VarcharType.createUnboundedVarcharType(), OptionalInt.empty(), "str", VarcharType.createUnboundedVarcharType(), REGULAR, Optional.empty()))).isEqualTo(Optional.of(utf8Slice("a")));
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("ts", TIMESTAMP_TZ_MICROS, OptionalInt.empty(), "ts", TIMESTAMP_TZ_MICROS, REGULAR, Optional.empty()))).isEqualTo(Optional.of(LongTimestampWithTimeZone.fromEpochMillisAndFraction(LocalDateTime.parse("2960-10-31T01:00:00.000").toInstant(UTC).toEpochMilli(), 0, UTC_KEY)));
        // Unsupported types: return empty statistics, even if stats technically exist
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("bool", BOOLEAN, OptionalInt.empty(), "bool", BOOLEAN, REGULAR, Optional.empty()))).isEqualTo(Optional.empty());
        assertThat(fileStatistics.getMinColumnValue(new DeltaLakeColumnHandle("bin", VARBINARY, OptionalInt.empty(), "bin", VARBINARY, REGULAR, Optional.empty()))).isEqualTo(Optional.empty());
    }
}
