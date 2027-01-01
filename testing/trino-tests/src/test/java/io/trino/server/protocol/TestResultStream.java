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
import io.airlift.units.Duration;
import io.trino.client.ClientSession;
import io.trino.client.QueryError;
import io.trino.client.QueryStatusInfo;
import io.trino.client.ResultStreamFormat.Compression;
import io.trino.client.Row;
import io.trino.client.StatementClient;
import io.trino.execution.QueryState;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.server.BasicQueryInfo;
import io.trino.spi.QueryId;
import io.trino.testing.DistributedQueryRunner;
import okhttp3.Interceptor;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import okhttp3.ResponseBody;
import okio.Buffer;
import okio.ForwardingSource;
import okio.Okio;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.io.IOException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.client.ResultStreamFormat.RESULT_STREAM;
import static io.trino.client.StatementClientFactory.newStatementClient;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

/// Compares result streams with the results of the JSON protocol.
@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestResultStream
{
    private static final String LARGE_QUERY = "SELECT orderkey, partkey, extendedprice, shipdate, comment FROM tpch.sf1.lineitem WHERE orderkey <= 800000";

    private DistributedQueryRunner queryRunner;
    private final OkHttpClient httpClient = new OkHttpClient();

    @BeforeAll
    public void setUp()
            throws Exception
    {
        queryRunner = DistributedQueryRunner.builder(testSessionBuilder().build())
                .setWorkerCount(1)
                .build();
        queryRunner.installPlugin(new TpchPlugin());
        queryRunner.createCatalog("tpch", "tpch", Map.of("tpch.splits-per-node", "1"));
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
    {
        List<String> literals = List.of(
                "true",
                "TINYINT '-7'",
                "SMALLINT '300'",
                "INTEGER '-70000'",
                "BIGINT '9223372036854775807'",
                "REAL '1.5'",
                "nan()",
                "-infinity()",
                "DOUBLE '1e-300'",
                "DECIMAL '-0.05'",
                "DECIMAL '12345678901234567890123456.789'",
                "VARCHAR ''",
                "'zażółć 😀'",
                "CHAR 'ab'",
                "CAST('ab' AS char(5))",
                "X'00ff10'",
                "JSON '{\"b\":[1,null],\"a\":\"x\"}'",
                "DATE '0001-01-01'",
                "DATE '2024-02-29'",
                "DATE '12024-02-29'",
                "TIME '01:02:03'",
                "TIME '23:59:59.999999999999'",
                "TIME '01:02:03.4 +05:45'",
                "TIMESTAMP '1969-12-31 23:59:59.999'",
                "TIMESTAMP '2024-02-29 01:02:03'",
                "TIMESTAMP '2024-02-29 01:02:03.123456789012'",
                "TIMESTAMP '2024-07-01 01:02:03.123 America/Los_Angeles'",
                "TIMESTAMP '2024-07-01 01:02:03.123456789012 Asia/Kathmandu'",
                "TIMESTAMP '2024-07-01 01:02:03 -08:30'",
                "INTERVAL '3' DAY",
                "INTERVAL '-5' MONTH",
                "UUID '12151fd2-7586-11e9-8f9e-2a86e4085a59'",
                "IPADDRESS '2001:db8::1'",
                "CAST(ROW(1, 'x') AS row(a bigint, b varchar))",
                "CAST(ROW(1, 'x') AS variant)",
                "NUMBER '123.456'",
                "NULL");
        for (String literal : literals) {
            assertSameAsJson("SELECT x, ARRAY[x, NULL], MAP(ARRAY['k'], ARRAY[x]), ROW(x, 1) FROM (VALUES %1$s, NULL, %1$s) t(x)".formatted(literal));
        }
    }

    @Test
    public void testResults()
    {
        // no rows
        assertSameAsJson("SELECT * FROM tpch.tiny.nation WHERE false");
        // several pages, and each compression
        assertSameAsJson("SELECT * FROM tpch.tiny.lineitem ORDER BY orderkey, linenumber");
        // repeated values and dictionaries
        assertSameAsJson("SELECT n.name, 'constant', o.orderkey FROM tpch.tiny.orders o JOIN tpch.tiny.customer c USING (custkey) JOIN tpch.tiny.nation n USING (nationkey) ORDER BY o.orderkey");
        // not a query
        assertSameAsJson("SHOW CATALOGS");
        assertSameAsJson("EXPLAIN SELECT 1");
    }

    @Test
    public void testErrors()
    {
        assertSameAsJson("SELECT * FROM tpch.tiny.no_such_table");
        assertSameAsJson("SELECT FROM");
        assertSameAsJson("SELECT 1 / (nationkey - 7) FROM tpch.tiny.nation");

        // the error comes after some of the rows
        Result result = executeStream("SELECT orderkey, 1 / (orderkey - 5000000) FROM tpch.sf1.orders", httpClient);
        assertThat(result.rows()).hasSizeBetween(100_000, 1_499_999);
        assertThat(result.errorName()).isEqualTo(Optional.of("DIVISION_BY_ZERO"));
    }

    @Test
    public void testSessionChanges()
    {
        for (Optional<Compression> compression : List.of(Optional.<Compression>empty(), Optional.of(Compression.LZ4))) {
            try (StatementClient client = finish("SET SESSION query_max_run_time = '7m'", compression)) {
                assertThat(client.getSetSessionProperties()).isEqualTo(Map.of("query_max_run_time", "7m"));
            }
            try (StatementClient client = finish("USE tpch.tiny", compression)) {
                assertThat(client.getSetCatalog()).hasValue("tpch");
                assertThat(client.getSetSchema()).hasValue("tiny");
            }
            try (StatementClient client = finish("PREPARE p FROM SELECT 'ż', ? + 1", compression)) {
                assertThat(client.getAddedPreparedStatements()).hasSize(1);
                assertThat(client.getAddedPreparedStatements().get("p")).contains("'ż'");
            }
            try (StatementClient client = finish("START TRANSACTION", compression)) {
                assertThat(client.getStartedTransactionId()).isNotNull();
            }
        }
    }

    @Test
    public void testOneRequest()
    {
        AtomicInteger requests = new AtomicInteger();
        OkHttpClient countingClient = httpClient.newBuilder()
                .addInterceptor(chain -> {
                    requests.incrementAndGet();
                    return chain.proceed(chain.request());
                })
                .build();
        executeStream("SELECT 1", countingClient);
        assertThat(requests).hasValue(1);
        executeStream(LARGE_QUERY, countingClient);
        assertThat(requests).hasValue(2);
    }

    /// The first row has to reach the client although it is small and the query continues. Closing the client then
    /// stops the query.
    @Test
    public void testRowsOfRunningQuery()
    {
        QueryId queryId;
        try (StatementClient client = startStream("SELECT 1 UNION ALL SELECT count(*) FROM tpch.sf10000.lineitem", httpClient)) {
            List<List<Object>> rows = new ArrayList<>();
            while (rows.isEmpty()) {
                client.currentRows().forEach(rows::add);
                assertThat(client.advance()).isTrue();
            }
            assertThat(rows).isEqualTo(List.of(List.of(1L)));
            queryId = new QueryId(client.currentStatusInfo().getId());
            assertThat(queryRunner.getCoordinator().getDispatchManager().getQueryInfo(queryId).getState()).isEqualTo(QueryState.RUNNING);
        }
        assertEventually(() -> assertThat(queryRunner.getCoordinator().getDispatchManager().getQueryInfo(queryId).getState()).isEqualTo(QueryState.FAILED));
    }

    @Test
    public void testLostConnection()
    {
        Result expected = executeStream(LARGE_QUERY, httpClient);
        assertThat(expected.errorName()).isEmpty();
        // before, in, and after the first message, and several times later
        for (long bytesPerResponse : List.of(3L, 20L, 5_000L, 3_000_000L, 4_444_444L)) {
            AtomicInteger requests = new AtomicInteger();
            OkHttpClient unreliableClient = httpClient.newBuilder()
                    .addInterceptor(chain -> {
                        int request = requests.getAndIncrement();
                        Response response = chain.proceed(chain.request());
                        if (bytesPerResponse < 1_000_000 && request >= 3) {
                            return response;
                        }
                        return truncate(response, bytesPerResponse);
                    })
                    .build();
            Result actual = executeStream(LARGE_QUERY, unreliableClient);
            assertThat(requests.get()).isGreaterThan(1);
            assertThat(actual.errorName()).isEmpty();
            assertThat(actual.rows().size()).isEqualTo(expected.rows().size());
            assertThat(actual.rows().equals(expected.rows())).isTrue();
        }
    }

    /// The request that starts a query can reach the server more than once.
    @Test
    public void testRepeatedRequestStartsOneQuery()
    {
        String query = "SELECT 'repeated'";
        OkHttpClient repeatingClient = httpClient.newBuilder()
                .addInterceptor(chain -> {
                    try (Response response = chain.proceed(chain.request())) {
                        assertThat(response.code()).isEqualTo(200);
                    }
                    return chain.proceed(chain.request());
                })
                .build();
        assertThat(executeStream(query, repeatingClient).rows()).hasSize(1);
        assertThat(queryRunner.getCoordinator().getDispatchManager().getQueries().stream()
                .map(BasicQueryInfo::getQuery)
                .filter(query::equals))
                .hasSize(1);
    }

    @Test
    public void testOtherClientsGetJson()
            throws IOException
    {
        for (Optional<String> accept : List.of(Optional.<String>empty(), Optional.of("*/*"), Optional.of("application/json"), Optional.of(RESULT_STREAM + ";version=99, application/json;q=0.5"))) {
            Interceptor acceptInterceptor = chain -> {
                Request.Builder request = chain.request().newBuilder().removeHeader("Accept");
                accept.ifPresent(value -> request.header("Accept", value));
                return chain.proceed(request.build());
            };
            OkHttpClient client = httpClient.newBuilder().addInterceptor(acceptInterceptor).build();
            Request request = new Request.Builder()
                    .url(queryRunner.getCoordinator().getBaseUrl().resolve("/v1/statement").toString())
                    .header("X-Trino-User", "test")
                    .post(RequestBody.create("SELECT 1", MediaType.get("text/plain")))
                    .build();
            try (Response response = client.newCall(request).execute()) {
                assertThat(response.header("Content-Type")).isEqualTo("application/json");
            }
            // a server that does not know the version, or result streams at all
            assertThat(executeStream("SELECT 1", client).rows()).isEqualTo(List.of(List.of("Integer 1")));
        }
    }

    private void assertSameAsJson(String query)
    {
        Result expected = execute(query, Optional.empty(), httpClient);
        for (Compression compression : Compression.values()) {
            Result actual = execute(query, Optional.of(compression), httpClient);
            assertThat(actual).as(query).isEqualTo(expected);
        }
    }

    private Result executeStream(String query, OkHttpClient client)
    {
        return execute(query, Optional.of(Compression.LZ4), client);
    }

    private static Result execute(StatementClient client)
    {
        ImmutableList.Builder<List<Object>> rows = ImmutableList.builder();
        while (client.isRunning()) {
            for (List<Object> row : client.currentRows()) {
                rows.add(row.stream().map(TestResultStream::comparable).collect(toImmutableList()));
            }
            client.advance();
        }
        QueryStatusInfo status = client.finalStatusInfo();
        return new Result(
                Optional.ofNullable(status.getColumns()).stream().flatMap(List::stream).map(column -> column.getName() + " " + column.getType()).collect(toImmutableList()),
                rows.build(),
                Optional.ofNullable(status.getError()).map(QueryError::getErrorName),
                Optional.ofNullable(status.getError()).map(QueryError::getMessage),
                Optional.ofNullable(status.getUpdateType()));
    }

    private Result execute(String query, Optional<Compression> compression, OkHttpClient httpClient)
    {
        try (StatementClient client = start(query, compression, httpClient)) {
            return execute(client);
        }
    }

    private StatementClient finish(String query, Optional<Compression> compression)
    {
        StatementClient client = start(query, compression, httpClient);
        assertThat(execute(client).errorMessage()).isEmpty();
        return client;
    }

    private StatementClient startStream(String query, OkHttpClient httpClient)
    {
        return start(query, Optional.of(Compression.LZ4), httpClient);
    }

    private StatementClient start(String query, Optional<Compression> compression, OkHttpClient httpClient)
    {
        ClientSession session = ClientSession.builder()
                .server(queryRunner.getCoordinator().getBaseUrl())
                .user(Optional.of("test"))
                .source("test")
                .timeZone(ZoneId.of("UTC"))
                .clientRequestTimeout(new Duration(2, MINUTES))
                .compressionDisabled(true)
                .resultStreamCompression(compression)
                .build();
        return newStatementClient(httpClient, session, query);
    }

    /// Breaks the connection after a number of bytes of the body.
    private static Response truncate(Response response, long bytes)
    {
        ResponseBody body = response.body();
        ForwardingSource source = new ForwardingSource(body.source())
        {
            private long remaining = bytes;

            @Override
            public long read(Buffer sink, long byteCount)
                    throws IOException
            {
                if (remaining == 0) {
                    throw new IOException("Connection lost");
                }
                long read = super.read(sink, Math.min(byteCount, remaining));
                if (read > 0) {
                    remaining -= read;
                }
                return read;
            }
        };
        return response.newBuilder()
                .body(ResponseBody.create(Okio.buffer(source), body.contentType(), body.contentLength()))
                .build();
    }

    /// Adds the class of a value, and replaces byte arrays, which have no equality of their own.
    private static Object comparable(Object value)
    {
        return switch (value) {
            case null -> "null";
            case byte[] bytes -> "bytes " + Base64.getEncoder().encodeToString(bytes);
            case Row row -> row.getFields().stream().map(field -> field.getName() + " " + comparable(field.getValue())).collect(toImmutableList());
            case List<?> list -> list.stream().map(TestResultStream::comparable).collect(toImmutableList());
            case Map<?, ?> map -> {
                Map<Object, Object> result = new HashMap<>();
                map.forEach((key, element) -> result.put(comparable(key), comparable(element)));
                yield result;
            }
            case Object _ -> value.getClass().getSimpleName() + " " + value;
        };
    }

    private record Result(List<String> columns, List<List<Object>> rows, Optional<String> errorName, Optional<String> errorMessage, Optional<String> updateType) {}
}
