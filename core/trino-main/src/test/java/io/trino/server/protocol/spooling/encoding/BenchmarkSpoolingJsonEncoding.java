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
package io.trino.server.protocol.spooling.encoding;

import com.google.common.collect.ImmutableList;
import io.airlift.json.JsonMapperProvider;
import io.airlift.slice.Slices;
import io.trino.Session;
import io.trino.client.spooling.DataAttributes;
import io.trino.jmh.Benchmarks;
import io.trino.server.protocol.OutputColumn;
import io.trino.server.protocol.spooling.QueryDataEncoder;
import io.trino.server.protocol.spooling.QueryDataEncodingConfig;
import io.trino.server.protocol.spooling.ServerQueryDataJacksonModule;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.UuidType;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.profile.GCProfiler;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.UuidType.javaUuidToTrinoUuid;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.JsonType.JSON;

@State(Scope.Benchmark)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@BenchmarkMode(Mode.AverageTime)
@Fork(1)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
public class BenchmarkSpoolingJsonEncoding
{
    private static final JsonMapper SERVER_MAPPER = new JsonMapperProvider()
            .withModules(Set.of(new ServerQueryDataJacksonModule()))
            .get();

    @State(Scope.Benchmark)
    public static class MixedAnalyticsState
    {
        @Param({"json", "json+zstd", "json+lz4"})
        public String encoding;

        public QueryDataEncoder encoder;
        public List<Page> pages;

        @Setup
        public void setup()
        {
            DecimalType shortDecimal = createDecimalType(18, 4);
            DecimalType longDecimal = createDecimalType(38, 6);
            TimestampType timestampType = createTimestampType(6);
            TimestampWithTimeZoneType timestampTzType = createTimestampWithTimeZoneType(3);
            CharType charType = createCharType(12);
            ArrayType arrayType = new ArrayType(BIGINT);
            MapType mapType = new MapType(VARCHAR, DOUBLE, new TypeOperators());
            RowType rowType = RowType.rowType(RowType.field("k", BIGINT), RowType.field("v", VARCHAR));

            List<Type> types = List.of(
                    BIGINT,
                    DOUBLE,
                    VARCHAR,
                    DATE,
                    timestampType,
                    timestampTzType,
                    shortDecimal,
                    longDecimal,
                    UuidType.UUID,
                    VARBINARY,
                    JSON,
                    charType,
                    arrayType,
                    mapType,
                    rowType);

            encoder = createEncoder(encoding, types);

            Random random = new Random(42);
            int pagesCount = 4;
            int rowsPerPage = 2048;
            List<Page> builtPages = new ArrayList<>(pagesCount);
            TimeZoneKey warsaw = TimeZoneKey.getTimeZoneKey("Europe/Warsaw");
            for (int p = 0; p < pagesCount; p++) {
                BlockBuilder bigintB = BIGINT.createBlockBuilder(null, rowsPerPage);
                BlockBuilder doubleB = DOUBLE.createBlockBuilder(null, rowsPerPage);
                BlockBuilder varcharB = VARCHAR.createBlockBuilder(null, rowsPerPage);
                BlockBuilder dateB = DATE.createBlockBuilder(null, rowsPerPage);
                BlockBuilder tsB = timestampType.createBlockBuilder(null, rowsPerPage);
                BlockBuilder tsTzB = timestampTzType.createBlockBuilder(null, rowsPerPage);
                BlockBuilder shortDecB = shortDecimal.createBlockBuilder(null, rowsPerPage);
                BlockBuilder longDecB = longDecimal.createBlockBuilder(null, rowsPerPage);
                BlockBuilder uuidB = UuidType.UUID.createBlockBuilder(null, rowsPerPage);
                BlockBuilder varbinB = VARBINARY.createBlockBuilder(null, rowsPerPage);
                BlockBuilder jsonB = JSON.createBlockBuilder(null, rowsPerPage);
                BlockBuilder charB = charType.createBlockBuilder(null, rowsPerPage);
                ArrayBlockBuilder arrayB = arrayType.createBlockBuilder(null, rowsPerPage);
                MapBlockBuilder mapB = mapType.createBlockBuilder(null, rowsPerPage);
                RowBlockBuilder rowB = rowType.createBlockBuilder(null, rowsPerPage);

                byte[] binBuf = new byte[32];
                for (int i = 0; i < rowsPerPage; i++) {
                    int rowId = p * rowsPerPage + i;
                    BIGINT.writeLong(bigintB, rowId * 1_000_003L);
                    DOUBLE.writeDouble(doubleB, random.nextDouble() * 100_000.0 - 50_000.0);
                    VARCHAR.writeSlice(varcharB, utf8Slice("analytics-customer-record-" + rowId));
                    DATE.writeInt(dateB, 19_000 + (rowId % 365));
                    timestampType.writeLong(tsB, 1_700_000_000_000_000L + rowId * 13_579L);
                    timestampTzType.writeLong(tsTzB, packDateTimeWithZone(1_700_000_000_000L + rowId * 1_001L, warsaw));
                    shortDecimal.writeLong(shortDecB, 123_456_789_000L + rowId);
                    longDecimal.writeObject(longDecB, Int128.valueOf(123_456_789_012L, rowId * 987_654_321L));
                    UuidType.UUID.writeSlice(uuidB, javaUuidToTrinoUuid(new UUID(random.nextLong(), random.nextLong())));
                    random.nextBytes(binBuf);
                    VARBINARY.writeSlice(varbinB, Slices.wrappedBuffer(binBuf.clone()));
                    JSON.writeSlice(jsonB, utf8Slice("{\"id\":" + rowId + ",\"status\":\"active\",\"score\":" + (rowId % 100) + "}"));
                    charType.writeSlice(charB, utf8Slice("code" + (rowId % 1000)));
                    arrayB.buildEntry(el -> {
                        BIGINT.writeLong(el, rowId);
                        BIGINT.writeLong(el, rowId + 1);
                        BIGINT.writeLong(el, rowId + 2);
                    });
                    mapB.buildEntry((k, v) -> {
                        VARCHAR.writeSlice(k, utf8Slice("metric_a"));
                        DOUBLE.writeDouble(v, rowId * 1.25);
                        VARCHAR.writeSlice(k, utf8Slice("metric_b"));
                        DOUBLE.writeDouble(v, rowId * 0.5);
                    });
                    rowB.buildEntry(fields -> {
                        BIGINT.writeLong(fields.get(0), rowId);
                        VARCHAR.writeSlice(fields.get(1), utf8Slice("row-" + rowId));
                    });
                }
                builtPages.add(new Page(
                        bigintB.build(),
                        doubleB.build(),
                        varcharB.build(),
                        dateB.build(),
                        tsB.build(),
                        tsTzB.build(),
                        shortDecB.build(),
                        longDecB.build(),
                        uuidB.build(),
                        varbinB.build(),
                        jsonB.build(),
                        charB.build(),
                        arrayB.build(),
                        mapB.build(),
                        rowB.build()));
            }
            pages = ImmutableList.copyOf(builtPages);
        }
    }

    @State(Scope.Benchmark)
    public static class MixedZonesState
    {
        public QueryDataEncoder encoder;
        public List<Page> pages;

        @Setup
        public void setup()
        {
            TimestampWithTimeZoneType timestampTzType = createTimestampWithTimeZoneType(3);
            List<Type> types = List.of(DATE, timestampTzType);
            encoder = createEncoder("json", types);

            List<TimeZoneKey> zones = List.of(
                    TimeZoneKey.getTimeZoneKey("Europe/Warsaw"),
                    TimeZoneKey.getTimeZoneKey("America/Los_Angeles"));
            int rows = 8_192;
            BlockBuilder dateB = DATE.createBlockBuilder(null, rows);
            BlockBuilder tsTzB = timestampTzType.createBlockBuilder(null, rows);
            for (int i = 0; i < rows; i++) {
                DATE.writeInt(dateB, 19_500);
                timestampTzType.writeLong(tsTzB, packDateTimeWithZone(1_700_000_000_000L + i * 1_000L, zones.get(i & 1)));
            }
            pages = List.of(new Page(dateB.build(), tsTzB.build()));
        }
    }

    @State(Scope.Benchmark)
    public static class RleAndDictionaryState
    {
        @Param({"json", "json+zstd"})
        public String encoding;

        public QueryDataEncoder encoder;
        public List<Page> pages;

        @Setup
        public void setup()
        {
            DecimalType shortDecimal = createDecimalType(18, 4);
            TimestampType timestampType = createTimestampType(6);
            List<Type> types = List.of(
                    VARCHAR,
                    DATE,
                    timestampType,
                    shortDecimal,
                    UuidType.UUID,
                    VARBINARY,
                    VARCHAR);

            encoder = createEncoder(encoding, types);

            int rows = 16_384;
            int dictSize = 64;
            Random random = new Random(7);

            // Dictionary blocks
            BlockBuilder strDict = VARCHAR.createBlockBuilder(null, dictSize);
            BlockBuilder dateDict = DATE.createBlockBuilder(null, dictSize);
            BlockBuilder tsDict = timestampType.createBlockBuilder(null, dictSize);
            BlockBuilder decDict = shortDecimal.createBlockBuilder(null, dictSize);
            BlockBuilder uuidDict = UuidType.UUID.createBlockBuilder(null, dictSize);
            BlockBuilder binDict = VARBINARY.createBlockBuilder(null, dictSize);
            byte[] binBuf = new byte[24];
            for (int i = 0; i < dictSize; i++) {
                VARCHAR.writeSlice(strDict, utf8Slice("region-us-east-partition-value-" + i));
                DATE.writeInt(dateDict, 19_500 + i);
                timestampType.writeLong(tsDict, 1_700_000_000_000_000L + i * 3_600_000_000L);
                shortDecimal.writeLong(decDict, 999_999_000L + i * 100L);
                UuidType.UUID.writeSlice(uuidDict, javaUuidToTrinoUuid(new UUID(i + 1L, i * 31L + 7L)));
                random.nextBytes(binBuf);
                VARBINARY.writeSlice(binDict, Slices.wrappedBuffer(binBuf.clone()));
            }
            int[] ids = new int[rows];
            for (int i = 0; i < rows; i++) {
                ids[i] = i % dictSize;
            }

            // RLE string column
            BlockBuilder rleBuilder = VARCHAR.createBlockBuilder(null, 1);
            VARCHAR.writeSlice(rleBuilder, utf8Slice("constant-partition-date-2026-12-29-prod-us-east-1"));
            Block rleBlock = RunLengthEncodedBlock.create(rleBuilder.build(), rows);

            Page page = new Page(
                    DictionaryBlock.create(rows, strDict.build(), ids),
                    DictionaryBlock.create(rows, dateDict.build(), ids),
                    DictionaryBlock.create(rows, tsDict.build(), ids),
                    DictionaryBlock.create(rows, decDict.build(), ids),
                    DictionaryBlock.create(rows, uuidDict.build(), ids),
                    DictionaryBlock.create(rows, binDict.build(), ids),
                    rleBlock);
            pages = List.of(page);
        }
    }

    private static QueryDataEncoder createEncoder(String encoding, List<Type> types)
    {
        ImmutableList.Builder<OutputColumn> columns = ImmutableList.builderWithExpectedSize(types.size());
        for (int i = 0; i < types.size(); i++) {
            columns.add(new OutputColumn(i, "c" + i, types.get(i)));
        }
        QueryDataEncodingConfig config = new QueryDataEncodingConfig();
        Session session = TEST_SESSION;
        return switch (encoding) {
            case "json" -> new JsonQueryDataEncoder.Factory(SERVER_MAPPER).create(session, columns.build());
            case "json+zstd" -> new JsonQueryDataEncoder.ZstdFactory(config, SERVER_MAPPER).create(session, columns.build());
            case "json+lz4" -> new JsonQueryDataEncoder.Lz4Factory(config, SERVER_MAPPER).create(session, columns.build());
            default -> throw new IllegalArgumentException("Unknown encoding: " + encoding);
        };
    }

    @Benchmark
    public DataAttributes mixedAnalytics(MixedAnalyticsState state)
            throws IOException
    {
        return state.encoder.encodeTo(OutputStream.nullOutputStream(), state.pages);
    }

    @Benchmark
    @Threads(8)
    public DataAttributes mixedAnalyticsConcurrent8(MixedAnalyticsState state)
            throws IOException
    {
        return state.encoder.encodeTo(OutputStream.nullOutputStream(), state.pages);
    }

    @Benchmark
    public DataAttributes mixedZones(MixedZonesState state)
            throws IOException
    {
        return state.encoder.encodeTo(OutputStream.nullOutputStream(), state.pages);
    }

    @Benchmark
    public DataAttributes rleAndDictionary(RleAndDictionaryState state)
            throws IOException
    {
        return state.encoder.encodeTo(OutputStream.nullOutputStream(), state.pages);
    }

    public static void main(String[] args)
            throws Exception
    {
        Benchmarks.benchmark(BenchmarkSpoolingJsonEncoding.class)
                .withOptions(options -> options.addProfiler(GCProfiler.class))
                .run();
    }
}
