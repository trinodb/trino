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
import io.trino.client.ClientCapabilities;
import io.trino.client.CloseableIterator;
import io.trino.client.Column;
import io.trino.client.QueryDataDecoder;
import io.trino.client.spooling.DataAttributes;
import io.trino.client.spooling.encoding.JsonQueryDataDecoder;
import io.trino.client.spooling.encoding.Lz4QueryDataDecoder;
import io.trino.client.spooling.encoding.ZstdQueryDataDecoder;
import io.trino.json.JsonItems;
import io.trino.server.protocol.OutputColumn;
import io.trino.server.protocol.spooling.QueryDataEncoder;
import io.trino.server.protocol.spooling.ServerQueryDataJacksonModule;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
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
import io.trino.type.LongInterval;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.client.spooling.DataAttribute.SEGMENT_SIZE;
import static io.trino.client.spooling.DataAttribute.UNCOMPRESSED_SIZE;
import static io.trino.server.protocol.ProtocolUtil.createColumn;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntervalField.DAY;
import static io.trino.spi.type.IntervalField.SECOND;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.UuidType.javaUuidToTrinoUuid;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.IntervalDayTimeType.createIntervalDayTimeType;
import static io.trino.type.JsonType.JSON;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestCompressedQueryDataEncoder
{
    private static final int DEFAULT_THRESHOLD = 8 * 1024;
    private static final JsonMapper SERVER_MAPPER = new JsonMapperProvider()
            .withModules(Set.of(new ServerQueryDataJacksonModule()))
            .get();

    @Test
    public void testJsonIoExceptionUnwrapped()
            throws IOException
    {
        List<Type> types = List.of(BIGINT, VARCHAR, VARBINARY);
        List<OutputColumn> columns = outputColumns(types);
        Page page = createPayloadPage(1_000, 64);

        QueryDataEncoder jsonEncoder = new JsonQueryDataEncoder(TEST_SESSION, columns, SERVER_MAPPER);
        try {
            assertThatThrownBy(() -> jsonEncoder.encodeTo(new FailingOutputStream(16 * 1024), List.of(page)))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Simulated dropped connection");

            // Encoder remains usable after IOException
            ByteArrayOutputStream healthyOut = new ByteArrayOutputStream();
            DataAttributes attributes = jsonEncoder.encodeTo(healthyOut, List.of(page));
            assertThat(healthyOut.size()).isEqualTo(attributes.get(SEGMENT_SIZE, Integer.class));
        }
        finally {
            jsonEncoder.close();
        }
    }

    @Test
    public void testLz4RoundTrip()
            throws IOException
    {
        List<Type> types = List.of(BIGINT, VARCHAR, VARBINARY);
        List<OutputColumn> columns = outputColumns(types);
        QueryDataEncoder jsonEncoder = new JsonQueryDataEncoder(TEST_SESSION, columns, SERVER_MAPPER);
        Lz4QueryDataEncoder lz4Encoder = new Lz4QueryDataEncoder(jsonEncoder, DEFAULT_THRESHOLD);

        // Small segment below threshold
        Page smallPage = createPayloadPage(10, 16);
        ByteArrayOutputStream smallOut = new ByteArrayOutputStream();
        DataAttributes smallAttributes = lz4Encoder.encodeTo(smallOut, List.of(smallPage));
        assertThat(smallAttributes.getOptional(UNCOMPRESSED_SIZE, Integer.class)).isEmpty();
        assertDecodedRowsMatch(new Lz4QueryDataDecoder(newJsonDecoder(types)), types, smallOut.toByteArray(), smallAttributes, jsonEncoder, List.of(smallPage));

        // Medium segment above threshold
        Page mediumPage = createPayloadPage(1_000, 64);
        AtomicBoolean outputClosed = new AtomicBoolean();
        ByteArrayOutputStream mediumOut = new ByteArrayOutputStream()
        {
            @Override
            public void close()
            {
                outputClosed.set(true);
            }
        };
        DataAttributes mediumAttributes = lz4Encoder.encodeTo(mediumOut, List.of(mediumPage));
        assertThat(outputClosed.get()).isFalse();
        assertThat(mediumAttributes.getOptional(UNCOMPRESSED_SIZE, Integer.class)).isPresent();
        assertDecodedRowsMatch(new Lz4QueryDataDecoder(newJsonDecoder(types)), types, mediumOut.toByteArray(), mediumAttributes, jsonEncoder, List.of(mediumPage));

        lz4Encoder.close();
    }

    @Test
    public void testZstdRoundTrip()
            throws IOException
    {
        List<Type> types = List.of(BIGINT, VARCHAR, VARBINARY);
        List<OutputColumn> columns = outputColumns(types);
        QueryDataEncoder jsonEncoder = new JsonQueryDataEncoder(TEST_SESSION, columns, SERVER_MAPPER);
        QueryDataEncoder zstdEncoder = new ZstdQueryDataEncoder(jsonEncoder, DEFAULT_THRESHOLD);

        Page smallPage = createPayloadPage(10, 16);
        ByteArrayOutputStream smallOut = new ByteArrayOutputStream();
        DataAttributes smallAttributes = zstdEncoder.encodeTo(smallOut, List.of(smallPage));
        assertThat(smallAttributes.getOptional(UNCOMPRESSED_SIZE, Integer.class)).isEmpty();
        assertDecodedRowsMatch(new ZstdQueryDataDecoder(newJsonDecoder(types)), types, smallOut.toByteArray(), smallAttributes, jsonEncoder, List.of(smallPage));

        Page mediumPage = createPayloadPage(1_000, 64);
        ByteArrayOutputStream mediumOut = new ByteArrayOutputStream();
        DataAttributes mediumAttributes = zstdEncoder.encodeTo(mediumOut, List.of(mediumPage));
        assertThat(mediumAttributes.getOptional(UNCOMPRESSED_SIZE, Integer.class)).isPresent();
        assertDecodedRowsMatch(new ZstdQueryDataDecoder(newJsonDecoder(types)), types, mediumOut.toByteArray(), mediumAttributes, jsonEncoder, List.of(mediumPage));

        zstdEncoder.close();
    }

    @Test
    public void testConcurrentMultiThreadedSharedEncoderSafety()
            throws Exception
    {
        DecimalType shortDecimal = createDecimalType(18, 4);
        DecimalType longDecimal = createDecimalType(38, 6);
        TimestampType timestampType = createTimestampType(6);
        TimestampWithTimeZoneType timestampTzType = createTimestampWithTimeZoneType(3);
        CharType charType = createCharType(10);
        ArrayType arrayType = new ArrayType(BIGINT);
        MapType mapType = new MapType(VARCHAR, DOUBLE, new TypeOperators());
        RowType rowType = RowType.rowType(RowType.field("id", BIGINT), RowType.field("tag", VARCHAR));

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
                rowType,
                VARCHAR); // RLE column

        List<OutputColumn> columns = outputColumns(types);
        QueryDataEncoder jsonEncoder = new JsonQueryDataEncoder(TEST_SESSION, columns, SERVER_MAPPER);
        QueryDataEncoder zstdEncoder = new ZstdQueryDataEncoder(new JsonQueryDataEncoder(TEST_SESSION, columns, SERVER_MAPPER), DEFAULT_THRESHOLD);
        QueryDataEncoder lz4Encoder = new Lz4QueryDataEncoder(new JsonQueryDataEncoder(TEST_SESSION, columns, SERVER_MAPPER), DEFAULT_THRESHOLD);

        int threads = 16;
        int iterationsPerThread = 6;
        try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
            for (QueryDataEncoder sharedEncoder : List.of(jsonEncoder, zstdEncoder, lz4Encoder)) {
                List<Callable<Void>> tasks = new ArrayList<>();
                for (int t = 0; t < threads; t++) {
                    int threadId = t;
                    tasks.add(() -> {
                        Page page = createComplexMixedPage(threadId, 256, shortDecimal, longDecimal, timestampType, timestampTzType, charType, arrayType, mapType, rowType);
                        ByteArrayOutputStream expectedOut = new ByteArrayOutputStream();
                        new JsonQueryDataEncoder(TEST_SESSION, columns, SERVER_MAPPER).encodeTo(expectedOut, List.of(page));
                        String expectedJson = expectedOut.toString(UTF_8);

                        for (int iter = 0; iter < iterationsPerThread; iter++) {
                            ByteArrayOutputStream out = new ByteArrayOutputStream();
                            DataAttributes attributes = sharedEncoder.encodeTo(out, List.of(page));
                            QueryDataDecoder decoder = switch (sharedEncoder.encoding()) {
                                case "json" -> newJsonDecoder(types);
                                case "json+zstd" -> new ZstdQueryDataDecoder(newJsonDecoder(types));
                                case "json+lz4" -> new Lz4QueryDataDecoder(newJsonDecoder(types));
                                default -> throw new IllegalStateException("Unexpected encoding: " + sharedEncoder.encoding());
                            };

                            List<List<Object>> actualRows;
                            try (CloseableIterator<List<Object>> iterator = decoder.decode(new ByteArrayInputStream(out.toByteArray()), attributes)) {
                                actualRows = ImmutableList.copyOf(iterator);
                            }
                            List<List<Object>> expectedRows;
                            try (CloseableIterator<List<Object>> iterator = newJsonDecoder(types).decode(new ByteArrayInputStream(expectedJson.getBytes(UTF_8)), DataAttributes.empty())) {
                                expectedRows = ImmutableList.copyOf(iterator);
                            }
                            assertThat(actualRows).usingRecursiveComparison().isEqualTo(expectedRows);
                        }
                        return null;
                    });
                }

                for (Future<Void> future : executor.invokeAll(tasks)) {
                    future.get();
                }
            }
        }
        finally {
            jsonEncoder.close();
            zstdEncoder.close();
            lz4Encoder.close();
        }
    }

    @Test
    public void testDroppedConnectionPropagatesCleanly()
            throws IOException
    {
        List<Type> types = List.of(BIGINT, VARCHAR, VARBINARY);
        List<OutputColumn> columns = outputColumns(types);
        Page largePage = createPayloadPage(4_000, 128);
        Page smallPage = createPayloadPage(5, 16);

        QueryDataEncoder zstdEncoder = new ZstdQueryDataEncoder(
                new JsonQueryDataEncoder(TEST_SESSION, columns, SERVER_MAPPER),
                DEFAULT_THRESHOLD);
        Lz4QueryDataEncoder lz4Encoder = new Lz4QueryDataEncoder(
                new JsonQueryDataEncoder(TEST_SESSION, columns, SERVER_MAPPER),
                DEFAULT_THRESHOLD);

        assertThatThrownBy(() -> zstdEncoder.encodeTo(new FailingOutputStream(0), List.of(largePage)))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Simulated dropped connection");
        assertThatThrownBy(() -> zstdEncoder.encodeTo(new FailingOutputStream(0), List.of(smallPage)))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Simulated dropped connection");

        ByteArrayOutputStream healthyZstd = new ByteArrayOutputStream();
        DataAttributes healthyZstdAttrs = zstdEncoder.encodeTo(healthyZstd, List.of(largePage));
        assertThat(healthyZstdAttrs.getOptional(UNCOMPRESSED_SIZE, Integer.class)).isPresent();
        assertThat(healthyZstd.size()).isEqualTo(healthyZstdAttrs.get(SEGMENT_SIZE, Integer.class));

        assertThatThrownBy(() -> lz4Encoder.encodeTo(new FailingOutputStream(0), List.of(largePage)))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Simulated dropped connection");

        ByteArrayOutputStream healthyLz4 = new ByteArrayOutputStream();
        DataAttributes healthyLz4Attrs = lz4Encoder.encodeTo(healthyLz4, List.of(largePage));
        assertThat(healthyLz4Attrs.getOptional(UNCOMPRESSED_SIZE, Integer.class)).isPresent();

        zstdEncoder.close();
        lz4Encoder.close();
    }

    @Test
    public void testZstdTrinoExceptionDoesNotFlushPartialUncompressedBytes()
    {
        Type intervalKeyType = createIntervalDayTimeType(DAY, SECOND, 9, 12);
        MapType mapType = new MapType(intervalKeyType, BIGINT, new TypeOperators());
        MapBlockBuilder builder = mapType.createBlockBuilder(null, 1);
        builder.buildEntry((keys, values) -> {
            intervalKeyType.writeObject(keys, new LongInterval(1_500_000, 1));
            BIGINT.writeLong(values, 1);
            intervalKeyType.writeObject(keys, new LongInterval(1_500_000, 2));
            BIGINT.writeLong(values, 2);
        });
        Page page = new Page(builder.build());

        Session legacySession = Session.builder(TEST_SESSION)
                .setClientCapabilities(TEST_SESSION.getClientCapabilities().stream()
                        .filter(cap -> !cap.equals(ClientCapabilities.PARAMETRIC_INTERVAL.toString()))
                        .collect(toImmutableSet()))
                .build();

        QueryDataEncoder zstdEncoder = new ZstdQueryDataEncoder(
                new JsonQueryDataEncoder(legacySession, outputColumns(List.of(mapType)), SERVER_MAPPER),
                DEFAULT_THRESHOLD);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        assertThatThrownBy(() -> zstdEncoder.encodeTo(output, List.of(page)))
                .isInstanceOf(TrinoException.class)
                .matches(e -> ((TrinoException) e).getErrorCode().equals(NOT_SUPPORTED.toErrorCode()));
        assertThat(output.size()).isZero();
        zstdEncoder.close();
    }

    private static void assertDecodedRowsMatch(
            QueryDataDecoder decoder,
            List<Type> types,
            byte[] encodedBytes,
            DataAttributes attributes,
            QueryDataEncoder jsonEncoder,
            List<Page> pages)
            throws IOException
    {
        ByteArrayOutputStream rawOut = new ByteArrayOutputStream();
        jsonEncoder.encodeTo(rawOut, pages);

        List<List<Object>> actualRows;
        try (CloseableIterator<List<Object>> it = decoder.decode(new ByteArrayInputStream(encodedBytes), attributes)) {
            actualRows = ImmutableList.copyOf(it);
        }
        List<List<Object>> expectedRows;
        try (CloseableIterator<List<Object>> it = newJsonDecoder(types).decode(new ByteArrayInputStream(rawOut.toByteArray()), DataAttributes.empty())) {
            expectedRows = ImmutableList.copyOf(it);
        }
        assertThat(actualRows).usingRecursiveComparison().isEqualTo(expectedRows);
    }

    private static Page createPayloadPage(int rows, int binaryLength)
    {
        Random random = new Random(1234 + rows);
        BlockBuilder bigintB = BIGINT.createBlockBuilder(null, rows);
        BlockBuilder varcharB = VARCHAR.createBlockBuilder(null, rows);
        BlockBuilder varbinB = VARBINARY.createBlockBuilder(null, rows);
        byte[] bin = new byte[binaryLength];
        for (int i = 0; i < rows; i++) {
            BIGINT.writeLong(bigintB, i * 17L);
            VARCHAR.writeSlice(varcharB, utf8Slice("payload-row-value-" + i + "-compressible-text-segment"));
            random.nextBytes(bin);
            VARBINARY.writeSlice(varbinB, Slices.wrappedBuffer(bin.clone()));
        }
        return new Page(bigintB.build(), varcharB.build(), varbinB.build());
    }

    private static Page createComplexMixedPage(
            int seed,
            int rows,
            DecimalType shortDecimal,
            DecimalType longDecimal,
            TimestampType timestampType,
            TimestampWithTimeZoneType timestampTzType,
            CharType charType,
            ArrayType arrayType,
            MapType mapType,
            RowType rowType)
    {
        Random random = new Random(seed * 31L + 1);
        List<TimeZoneKey> zones = List.of(
                TimeZoneKey.UTC_KEY,
                TimeZoneKey.getTimeZoneKey("Europe/Warsaw"),
                TimeZoneKey.getTimeZoneKey("America/Los_Angeles"),
                TimeZoneKey.getTimeZoneKey("+05:45"));

        BlockBuilder bigintB = BIGINT.createBlockBuilder(null, rows);
        BlockBuilder doubleB = DOUBLE.createBlockBuilder(null, rows);
        BlockBuilder varcharDictB = VARCHAR.createBlockBuilder(null, 16);
        for (int i = 0; i < 16; i++) {
            if (i == 0) {
                varcharDictB.appendNull();
            }
            else {
                VARCHAR.writeSlice(varcharDictB, utf8Slice("dict-t" + seed + "-val-" + i + "-zażółć"));
            }
        }
        int[] dictIds = new int[rows];

        BlockBuilder dateB = DATE.createBlockBuilder(null, rows);
        BlockBuilder tsB = timestampType.createBlockBuilder(null, rows);
        BlockBuilder tsTzB = timestampTzType.createBlockBuilder(null, rows);
        BlockBuilder shortDecB = shortDecimal.createBlockBuilder(null, rows);
        BlockBuilder longDecB = longDecimal.createBlockBuilder(null, rows);
        BlockBuilder uuidB = UuidType.UUID.createBlockBuilder(null, rows);
        BlockBuilder varbinB = VARBINARY.createBlockBuilder(null, rows);
        BlockBuilder jsonB = JSON.createBlockBuilder(null, rows);
        BlockBuilder charB = charType.createBlockBuilder(null, rows);
        ArrayBlockBuilder arrayB = arrayType.createBlockBuilder(null, rows);
        MapBlockBuilder mapB = mapType.createBlockBuilder(null, rows);
        RowBlockBuilder rowB = rowType.createBlockBuilder(null, rows);

        byte[] bin = new byte[29];
        for (int i = 0; i < rows; i++) {
            dictIds[i] = i % 16;
            if (i % 11 == 0) {
                bigintB.appendNull();
                doubleB.appendNull();
                dateB.appendNull();
                tsB.appendNull();
                tsTzB.appendNull();
                shortDecB.appendNull();
                longDecB.appendNull();
                uuidB.appendNull();
                varbinB.appendNull();
                jsonB.appendNull();
                charB.appendNull();
                arrayB.appendNull();
                mapB.appendNull();
                rowB.appendNull();
                continue;
            }
            BIGINT.writeLong(bigintB, seed * 10_000L + i);
            DOUBLE.writeDouble(doubleB, (seed + 1) * (i + 0.125));
            DATE.writeInt(dateB, 19_000 + seed + (i / 8));
            timestampType.writeLong(tsB, 1_711_846_799_000_000L + i * 3_600_000_000L);
            timestampTzType.writeLong(tsTzB, packDateTimeWithZone(1_711_846_799_000L + i * 3_600_000L, zones.get((seed + i) % zones.size())));
            shortDecimal.writeLong(shortDecB, (i % 2 == 0 ? 1L : -1L) * (100_000L + seed * 100L + i));
            longDecimal.writeObject(longDecB, Int128.valueOf(seed, i * 1_000_000_007L));
            UuidType.UUID.writeSlice(uuidB, javaUuidToTrinoUuid(new UUID(random.nextLong(), random.nextLong())));
            random.nextBytes(bin);
            VARBINARY.writeSlice(varbinB, Slices.wrappedBuffer(bin.clone()));
            if (i % 2 == 0) {
                JSON.writeSlice(jsonB, utf8Slice("{\"thread\":" + seed + ",\"row\":" + i + "}"));
            }
            else {
                JSON.writeObject(jsonB, JsonItems.fromText(utf8Slice("{\"typed\":true,\"n\":" + i + "}")));
            }
            charType.writeSlice(charB, utf8Slice("ch" + (i % 100)));
            int rowIndex = i;
            arrayB.buildEntry(el -> {
                BIGINT.writeLong(el, seed);
                BIGINT.writeLong(el, rowIndex);
                el.appendNull();
            });
            mapB.buildEntry((k, v) -> {
                VARCHAR.writeSlice(k, utf8Slice("k_" + seed));
                DOUBLE.writeDouble(v, rowIndex * 1.5);
                VARCHAR.writeSlice(k, utf8Slice("k_null"));
                v.appendNull();
            });
            rowB.buildEntry(fields -> {
                BIGINT.writeLong(fields.get(0), rowIndex);
                VARCHAR.writeSlice(fields.get(1), utf8Slice("r-" + seed + "-" + rowIndex));
            });
        }

        BlockBuilder rleValue = VARCHAR.createBlockBuilder(null, 1);
        VARCHAR.writeSlice(rleValue, utf8Slice("rle-thread-" + seed));
        Block rleBlock = RunLengthEncodedBlock.create(rleValue.build(), rows);

        return new Page(
                bigintB.build(),
                doubleB.build(),
                DictionaryBlock.create(rows, varcharDictB.build(), dictIds),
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
                rowB.build(),
                rleBlock);
    }

    private static List<OutputColumn> outputColumns(List<Type> types)
    {
        ImmutableList.Builder<OutputColumn> builder = ImmutableList.builderWithExpectedSize(types.size());
        for (int i = 0; i < types.size(); i++) {
            builder.add(new OutputColumn(i, "col" + i, types.get(i)));
        }
        return builder.build();
    }

    private static QueryDataDecoder newJsonDecoder(List<Type> types)
    {
        ImmutableList.Builder<Column> columns = ImmutableList.builderWithExpectedSize(types.size());
        for (int i = 0; i < types.size(); i++) {
            columns.add(createColumn("col" + i, types.get(i), true, true, true, false, true));
        }
        return new JsonQueryDataDecoder.Factory().create(columns.build(), DataAttributes.empty(), false);
    }

    private static final class FailingOutputStream
            extends OutputStream
    {
        private final int failAfterBytes;
        private int written;

        private FailingOutputStream(int failAfterBytes)
        {
            this.failAfterBytes = failAfterBytes;
        }

        @Override
        public void write(int b)
                throws IOException
        {
            if (written >= failAfterBytes) {
                throw new IOException("Simulated dropped connection after " + written + " bytes");
            }
            written++;
        }

        @Override
        public void write(byte[] b, int off, int len)
                throws IOException
        {
            if (written + len > failAfterBytes) {
                throw new IOException("Simulated dropped connection after " + written + " bytes");
            }
            written += len;
        }
    }
}
