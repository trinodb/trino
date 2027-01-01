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
package io.trino.server.protocol;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.plugin.geospatial.GeoPlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.server.protocol.arrow.ArrowStreamReader;
import io.trino.testing.DistributedQueryRunner;
import okhttp3.Headers;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.client.ProtocolHeaders.TRINO_HEADERS;
import static io.trino.client.ResultStreamFormat.FRAME_HEADER_SIZE;
import static io.trino.client.ResultStreamFormat.RESULT;
import static io.trino.client.ResultStreamFormat.RESULT_STREAM;
import static io.trino.client.ResultStreamFormat.ROWS;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static java.util.Arrays.asList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

/// Reads results as Arrow, from result streams and from spooled segments.
@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestArrowResults
{
    private static final List<String> STREAMS = List.of("encoding=arrow", "encoding=arrow;compression=lz4", "encoding=arrow;compression=zstd");
    private static final List<String> SPOOLED_ENCODINGS = List.of("arrow", "arrow+lz4", "arrow+zstd");
    private static final String STRICT_TYPES = "arrow_strict_types=true";

    private final OkHttpClient httpClient = new OkHttpClient();
    private final JsonMapper mapper = new JsonMapper();
    private DistributedQueryRunner queryRunner;

    @BeforeAll
    public void setUp()
            throws Exception
    {
        queryRunner = DistributedQueryRunner.builder(testSessionBuilder().build())
                .setWorkerCount(1)
                .withProtocolSpooling("json")
                .build();
        queryRunner.installPlugin(new TpchPlugin());
        queryRunner.createCatalog("tpch", "tpch", Map.of());
        queryRunner.installPlugin(new GeoPlugin());
    }

    @AfterAll
    public void tearDown()
    {
        queryRunner.close();
        queryRunner = null;
        httpClient.dispatcher().executorService().shutdown();
        httpClient.connectionPool().evictAll();
    }

    @Test
    public void testTypes()
            throws IOException
    {
        assertType("NULL", "null", null);
        assertType("true", "bool", true);
        assertType("TINYINT '-7'", "int8", -7L);
        assertType("SMALLINT '300'", "int16", 300L);
        assertType("INTEGER '-70000'", "int32", -70000L);
        assertType("BIGINT '-9223372036854775808'", "int64", Long.MIN_VALUE);
        assertType("REAL '1.5'", "float", 1.5f);
        assertType("DOUBLE '1e-300'", "double", 1e-300);
        assertType("DECIMAL '-1.05'", "decimal128(3, 2)", new BigDecimal("-1.05"));
        assertType("DECIMAL '-12345678901234567890123456.789'", "decimal128(29, 3)", new BigDecimal("-12345678901234567890123456.789"));
        assertType("'zażółć 😀'", "utf8", "zażółć 😀");
        assertType("CAST('ab' AS char(5))", "utf8", "ab   ");
        assertType("X'00ff10'", "binary", "00ff10");
        assertType("DATE '1969-12-30'", "date32", -2L);

        assertType("TIME '01:02:03'", "time64[us]", 3723_000_000L);
        assertType("TIME '01:02:03.123456789'", "time64[ns]", 3723_123_456_789L);
        assertType("TIMESTAMP '1969-12-31 23:59:58'", "timestamp[s]", -2L);
        assertType("TIMESTAMP '1969-12-31 23:59:58.999'", "timestamp[ms]", -1001L);
        assertType("TIMESTAMP '1969-12-31 23:59:58.999999'", "timestamp[us]", -1_000_001L);
        assertType("TIMESTAMP '1969-12-31 23:59:58.999999999'", "timestamp[ns]", -1_000_000_001L);

        assertType("UUID '12151fd2-7586-11e9-8f9e-2a86e4085a59'", "binary[16] arrow.uuid", "12151fd2758611e98f9e2a86e4085a59");
        assertType("JSON '{\"b\": [1, null]}'", "utf8 arrow.json", "{\"b\":[1,null]}");
        assertType("CAST(true AS variant)", "struct<metadata binary not null, value binary not null> arrow.parquet.variant", List.of("010000", "04"));
        assertType("IPADDRESS '2001:db8::1'", opaque("ipaddress"), "2001:db8::1");
        assertType("NUMBER '123.456'", opaque("number"), "123.456");
        assertType("TIME '01:02:03.4 +05:45'", opaque("time(1) with time zone"), "01:02:03.4+05:45");
        assertType("ST_Point(1, 2)", "binary geoarrow.wkb{}", "00000000013ff00000000000004000000000000000");
        assertType(
                "to_spherical_geography(ST_Point(1, 2))",
                "binary geoarrow.wkb{\"crs\":\"OGC:CRS84\",\"crs_type\":\"authority_code\",\"edges\":\"spherical\"}",
                "00000000013ff00000000000004000000000000000");

        assertType("ARRAY[1, NULL]", "list<item int32>", asList(1L, null));
        assertType("MAP(ARRAY['a', 'b'], ARRAY[1, 2])", "map<entries struct<key utf8 not null, value int32> not null>", List.of(List.of("a", 1L), List.of("b", 2L)));
        assertType("CAST(ROW(1, 'x') AS row(a bigint, varchar))", "struct<a int64, field1 utf8>", List.of(1L, "x"));

        assertThat(readStream(STREAMS.getFirst(), "SELECT CAST(JSON '{\"a\": 1}' AS variant) x", "arrow_variant_as_json=true"))
                .isEqualTo(new ArrowStreamReader(List.of("x utf8 arrow.json"), List.of(List.of("{\"a\":1}"))));
    }

    @Test
    public void testStrictTypes()
            throws IOException
    {
        assertType("TIME '01:02:03.123456789123'", "time64[ns]", 3723_123_456_789L, opaque("time(12)"), "01:02:03.123456789123");
        assertType("TIMESTAMP '1970-01-01 00:00:01.123456789123'", "timestamp[ns]", 1_123_456_789L, opaque("timestamp(12)"), "1970-01-01 00:00:01.123456789123");
        assertType(
                "TIMESTAMP '1969-12-31 16:00:01.123 America/Los_Angeles'",
                "timestamp[us, UTC]",
                1_123_000L,
                "struct<timestamp timestamp[ms, UTC] not null, offset_minutes int16 not null> arrow.timestamp_with_offset",
                List.of(1123L, -480L));
        assertType(
                "TIMESTAMP '1970-01-01 05:45:01.123456789 +05:45'",
                "timestamp[ns, UTC]",
                1_123_456_789L,
                "struct<timestamp timestamp[ns, UTC] not null, offset_minutes int16 not null> arrow.timestamp_with_offset",
                List.of(1_123_456_789L, 345L));
        assertType(
                "TIMESTAMP '1970-01-01 00:00:01.123456789123 UTC'",
                "timestamp[ns, UTC]",
                1_123_456_789L,
                opaque("timestamp(12) with time zone"),
                "1970-01-01 00:00:01.123456789123 UTC");

        // the spatial reference has no place in the type
        String geometry = "ST_SetSRID(ST_GeometryFromText('GEOMETRYCOLLECTION Z (POINT Z (1 2 3), LINESTRING Z (0 0 0, 1 1 1))'), 4326)";
        assertThat(readStream(STREAMS.getFirst(), "SELECT %1$s, ST_AsBinary(%1$s)".formatted(geometry)).rows())
                .singleElement().satisfies(row -> assertThat(row.getFirst()).isEqualTo(row.getLast()));
        assertFailure("SELECT " + geometry, STRICT_TYPES, "An Arrow geometry has no spatial reference ID");
        assertFailure("SELECT TIMESTAMP '1800-01-01 00:00:00.000 America/Los_Angeles'", STRICT_TYPES, "An Arrow timestamp with an offset has whole minutes");
        assertFailure("SELECT TIMESTAMP '2300-01-01 00:00:00.000000001'", "", "limited to the years 1677 to 2262");
    }

    @Test
    public void testResults()
            throws IOException
    {
        // several drivers
        assertSameRows("SELECT orderkey, comment, custkey FROM tpch.tiny.orders");
        // repeated values and dictionaries
        assertSameRows("SELECT orderkey, n.name, 'constant' FROM tpch.tiny.orders JOIN tpch.tiny.customer USING (custkey) JOIN tpch.tiny.nation n USING (nationkey)");
    }

    @Test
    public void testNoRows()
            throws IOException
    {
        ArrowStreamReader result = readStream(STREAMS.getFirst(), "SELECT nationkey, name FROM tpch.tiny.nation WHERE false");
        assertThat(result.columns()).containsExactly("nationkey int64", "name utf8");
        assertThat(result.rows()).isEmpty();
    }

    private void assertType(String literal, String type, Object value)
            throws IOException
    {
        assertType(literal, type, value, type, value);
    }

    private void assertType(String literal, String type, Object value, String strictType, Object strictValue)
            throws IOException
    {
        String query = "SELECT x FROM (VALUES ROW(%s), ROW(NULL)) t(x)".formatted(literal);
        assertThat(readStream(STREAMS.getFirst(), query, "")).as(literal).isEqualTo(result(type, value));
        assertThat(readStream(STREAMS.getFirst(), query, STRICT_TYPES)).as(literal).isEqualTo(result(strictType, strictValue));
    }

    private static ArrowStreamReader result(String type, Object value)
    {
        return new ArrowStreamReader(List.of("x " + type), asList(asList(value), asList((Object) null)));
    }

    private static String opaque(String type)
    {
        return "utf8 arrow.opaque{\"type_name\":\"%s\",\"vendor_name\":\"trino\"}".formatted(type);
    }

    private void assertSameRows(String query)
            throws IOException
    {
        List<List<Object>> expected = queryRunner.execute(query).getMaterializedRows().stream()
                .map(row -> List.copyOf(row.getFields()))
                .collect(toImmutableList());
        for (String stream : STREAMS) {
            assertEqualsIgnoreOrder(readStream(stream, query).rows(), expected, stream);
        }
        for (String encoding : SPOOLED_ENCODINGS) {
            assertEqualsIgnoreOrder(readSegments(encoding, query), expected, encoding);
        }
    }

    private void assertFailure(String query, String sessionProperty, String message)
            throws IOException
    {
        try (Response response = startStream(STREAMS.getFirst(), query, sessionProperty)) {
            StreamContent content = readFrames(response);
            assertThat(content.rows()).isEmpty();
            assertThat(content.result().path("error").path("message").asString()).contains(message);
        }
    }

    private ArrowStreamReader readStream(String parameters, String query)
            throws IOException
    {
        return readStream(parameters, query, "");
    }

    private ArrowStreamReader readStream(String parameters, String query, String sessionProperty)
            throws IOException
    {
        try (Response response = startStream(parameters, query, sessionProperty)) {
            StreamContent content = readFrames(response);
            assertThat(content.result().has("error")).as(content.result().toString()).isFalse();
            return new ArrowStreamReader(
                    content.rows().getFirst().columns(),
                    content.rows().stream().flatMap(part -> part.rows().stream()).toList());
        }
    }

    private Response startStream(String parameters, String query, String sessionProperty)
            throws IOException
    {
        return execute(post(query)
                .header("Accept", RESULT_STREAM + ";version=1;" + parameters)
                .header(TRINO_HEADERS.requestSession(), sessionProperty)
                .build());
    }

    private StreamContent readFrames(Response response)
            throws IOException
    {
        Slice stream = Slices.wrappedBuffer(response.body().bytes());
        ImmutableList.Builder<ArrowStreamReader> rows = ImmutableList.builder();
        JsonNode result = null;
        for (int position = Integer.BYTES; position < stream.length(); ) {
            byte type = stream.getByte(position);
            Slice payload = stream.slice(position + FRAME_HEADER_SIZE, stream.getInt(position + 4));
            switch (type) {
                case ROWS -> rows.add(ArrowStreamReader.read(payload));
                case RESULT -> result = mapper.readTree(payload.getBytes());
                default -> {}
            }
            position += FRAME_HEADER_SIZE + payload.length();
        }
        return new StreamContent(rows.build(), result);
    }

    private List<List<Object>> readSegments(String encoding, String query)
            throws IOException
    {
        ImmutableList.Builder<List<Object>> rows = ImmutableList.builder();
        Optional<Request> request = Optional.of(post(query).header(TRINO_HEADERS.requestQueryDataEncoding(), encoding).build());
        while (request.isPresent()) {
            JsonNode result = mapper.readTree(executeForBytes(request.get()));
            for (JsonNode segment : result.path("data").path("segments")) {
                rows.addAll(ArrowStreamReader.read(Slices.wrappedBuffer(readSegment(segment))).rows());
            }
            request = result.path("nextUri").asStringOpt().map(uri -> new Request.Builder().url(uri).build());
        }
        return rows.build();
    }

    private byte[] readSegment(JsonNode segment)
            throws IOException
    {
        if (segment.path("type").asString().equals("inline")) {
            return Base64.getDecoder().decode(segment.path("data").asString());
        }
        Headers.Builder headers = new Headers.Builder();
        segment.path("headers").forEachEntry((name, values) -> headers.add(name, values.get(0).asString()));
        return executeForBytes(new Request.Builder().url(segment.path("uri").asString()).headers(headers.build()).build());
    }

    private Request.Builder post(String query)
    {
        return new Request.Builder()
                .url(queryRunner.getCoordinator().getBaseUrl().resolve("/v1/statement").toString())
                .header(TRINO_HEADERS.requestUser(), "test")
                .post(RequestBody.create(query, null));
    }

    private byte[] executeForBytes(Request request)
            throws IOException
    {
        try (Response response = execute(request)) {
            return response.body().bytes();
        }
    }

    private Response execute(Request request)
            throws IOException
    {
        Response response = httpClient.newCall(request).execute();
        assertThat(response.code()).isEqualTo(200);
        return response;
    }

    private record StreamContent(List<ArrowStreamReader> rows, JsonNode result) {}
}
