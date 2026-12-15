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
package io.trino.cli;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpServer;
import io.airlift.units.Duration;
import io.trino.cli.ClientOptions.OutputFormat;
import io.trino.client.ClientSession;
import io.trino.client.ClientTypeSignature;
import io.trino.client.Column;
import io.trino.client.QueryError;
import io.trino.client.QueryResults;
import io.trino.client.StatementStats;
import io.trino.client.TrinoJsonCodec;
import io.trino.client.TypedQueryData;
import io.trino.client.uri.PropertyName;
import io.trino.client.uri.TrinoUri;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.time.ZoneId;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.net.HttpHeaders.CONTENT_TYPE;
import static io.trino.cli.ClientOptions.OutputFormat.CSV;
import static io.trino.cli.ClientOptions.OutputFormat.JSON;
import static io.trino.cli.TerminalUtils.getTerminal;
import static io.trino.cli.TestQueryRunner.createQueryRunner;
import static io.trino.client.ClientStandardTypes.BIGINT;
import static io.trino.client.ClientStandardTypes.VARCHAR;
import static io.trino.client.TrinoJsonCodec.jsonCodec;
import static io.trino.client.auth.external.ExternalRedirectStrategy.PRINT;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
@Isolated
final class TestConsole
{
    private static final TrinoJsonCodec<QueryResults> QUERY_RESULTS_CODEC = jsonCodec(QueryResults.class);

    private HttpServer server;
    private URI serverUri;
    private ConcurrentLinkedQueue<StubResponse> queuedResponses;
    private BlockingQueue<CapturedRequest> capturedRequests;
    private AtomicInteger requestCount;

    @BeforeEach
    void setUp()
            throws IOException
    {
        queuedResponses = new ConcurrentLinkedQueue<>();
        capturedRequests = new LinkedBlockingQueue<>();
        requestCount = new AtomicInteger();

        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            requestCount.incrementAndGet();
            String body = new String(exchange.getRequestBody().readAllBytes(), UTF_8);
            capturedRequests.add(new CapturedRequest(body, exchange.getRequestHeaders()));

            StubResponse response = queuedResponses.poll();
            if (response == null) {
                exchange.sendResponseHeaders(500, -1);
                exchange.close();
                return;
            }
            response.headers().forEach((name, value) -> exchange.getResponseHeaders().add(name, value));
            byte[] responseBytes = response.body().getBytes(UTF_8);
            exchange.sendResponseHeaders(200, responseBytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(responseBytes);
            }
        });
        server.start();
        serverUri = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/");
    }

    @AfterEach
    void tearDown()
    {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void testMultipleStatementsAndJsonOutput()
            throws Exception
    {
        enqueue(jsonResponse(createResults(1)));
        enqueue(jsonResponse(createResults(2)));

        ExecutionResult result = execute("SELECT 1; SELECT 2;", JSON, false);

        assertThat(result.success()).isTrue();
        assertThat(result.stdout()).contains("{\"_col0\":1}", "{\"_col0\":2}");
        assertThat(result.stderr()).isEmpty();
        assertThat(takeRequestBody()).isEqualTo("SELECT 1");
        assertThat(takeRequestBody()).isEqualTo("SELECT 2");
        assertThat(requestCount.get()).isEqualTo(2);
    }

    @Test
    void testEmptyStatements()
    {
        ExecutionResult result = execute(";  ; /* empty */;", CSV, false);

        assertThat(result.success()).isTrue();
        assertThat(result.stdout()).isEmpty();
        assertThat(result.stderr()).isEmpty();
        assertThat(requestCount.get()).isZero();
    }

    @Test
    void testNonTerminatedStatement()
    {
        ExecutionResult result = execute("SELECT 1", CSV, false);

        assertThat(result.success()).isFalse();
        assertThat(result.stdout()).isEmpty();
        assertThat(result.stderr()).contains("Non-terminated statement: SELECT 1");
        assertThat(requestCount.get()).isZero();
    }

    @Test
    void testStopOnError()
            throws Exception
    {
        enqueue(jsonResponse(createTableNotFoundError("Table does not exist")));
        enqueue(jsonResponse(createResults(1)));

        ExecutionResult result = execute("SELECT * FROM missing; SELECT 1;", CSV, false);

        assertThat(result.success()).isFalse();
        assertThat(result.stdout()).isEmpty();
        assertThat(result.stderr()).contains("Table does not exist");
        assertThat(takeRequestBody()).isEqualTo("SELECT * FROM missing");
        assertThat(requestCount.get()).isEqualTo(1);
    }

    @Test
    void testIgnoreErrors()
            throws Exception
    {
        enqueue(jsonResponse(createTableNotFoundError("Table does not exist")));
        enqueue(jsonResponse(createResults(42)));

        ExecutionResult result = execute("SELECT * FROM missing; SELECT 42;", CSV, true);

        assertThat(result.success()).isFalse();
        assertThat(result.stdout().trim()).isEqualTo("\"42\"");
        assertThat(result.stderr()).contains("Table does not exist");
        assertThat(takeRequestBody()).isEqualTo("SELECT * FROM missing");
        assertThat(takeRequestBody()).isEqualTo("SELECT 42");
        assertThat(requestCount.get()).isEqualTo(2);
    }

    @Test
    void testSessionCatalogSchemaAndTransactionPropagation()
            throws Exception
    {
        String transactionId = UUID.randomUUID().toString();
        enqueue(new StubResponse(
                ImmutableMap.of(
                        CONTENT_TYPE, "application/json",
                        "X-Trino-Set-Catalog", "tpch",
                        "X-Trino-Set-Schema", "tiny"),
                createEmptyResult("USE")));
        enqueue(new StubResponse(
                ImmutableMap.of(
                        CONTENT_TYPE, "application/json",
                        "X-Trino-Set-Session", "join_distribution_type=BROADCAST"),
                createEmptyResult("SET SESSION")));
        enqueue(new StubResponse(
                ImmutableMap.of(
                        CONTENT_TYPE, "application/json",
                        "X-Trino-Started-Transaction-Id", transactionId),
                createEmptyResult("START TRANSACTION")));
        enqueue(new StubResponse(
                ImmutableMap.of(
                        CONTENT_TYPE, "application/json",
                        "X-Trino-Clear-Transaction-Id", "true"),
                createEmptyResult("COMMIT")));
        enqueue(jsonResponse(createResults(2)));

        ExecutionResult result = execute("USE tpch.tiny; SET SESSION join_distribution_type = 'BROADCAST'; START TRANSACTION; COMMIT; SELECT 2;", CSV, false);

        assertThat(result.success()).isTrue();
        assertThat(result.stdout().trim()).isEqualTo("\"2\"");
        assertThat(result.stderr()).contains("USE", "SET SESSION", "START TRANSACTION", "COMMIT");

        CapturedRequest useRequest = takeRequest();
        assertThat(useRequest.body()).isEqualTo("USE tpch.tiny");

        CapturedRequest setSessionRequest = takeRequest();
        assertThat(setSessionRequest.body()).isEqualTo("SET SESSION join_distribution_type = 'BROADCAST'");
        assertThat(setSessionRequest.header("X-Trino-Catalog")).isEqualTo("tpch");
        assertThat(setSessionRequest.header("X-Trino-Schema")).isEqualTo("tiny");

        CapturedRequest startRequest = takeRequest();
        assertThat(startRequest.body()).isEqualTo("START TRANSACTION");
        assertThat(startRequest.header("X-Trino-Catalog")).isEqualTo("tpch");
        assertThat(startRequest.header("X-Trino-Schema")).isEqualTo("tiny");
        assertThat(startRequest.header("X-Trino-Session")).contains("join_distribution_type=BROADCAST");

        CapturedRequest commitRequest = takeRequest();
        assertThat(commitRequest.body()).isEqualTo("COMMIT");
        assertThat(commitRequest.header("X-Trino-Catalog")).isEqualTo("tpch");
        assertThat(commitRequest.header("X-Trino-Schema")).isEqualTo("tiny");
        assertThat(commitRequest.header("X-Trino-Session")).contains("join_distribution_type=BROADCAST");
        assertThat(commitRequest.header("X-Trino-Transaction-Id")).isEqualTo(transactionId);

        CapturedRequest selectRequest = takeRequest();
        assertThat(selectRequest.body()).isEqualTo("SELECT 2");
        assertThat(selectRequest.header("X-Trino-Transaction-Id")).isEqualTo("NONE");
    }

    @Test
    void testRolePropagation()
            throws Exception
    {
        enqueue(new StubResponse(
                ImmutableMap.of(
                        CONTENT_TYPE, "application/json",
                        "X-Trino-Set-Role", "hive=ROLE%7Badmin%7D"),
                createEmptyResult("SET ROLE")));
        enqueue(new StubResponse(
                ImmutableMap.of(
                        CONTENT_TYPE, "application/json",
                        "X-Trino-Set-Role", "hive=NONE"),
                createEmptyResult("SET ROLE")));
        enqueue(jsonResponse(createResults(1)));

        ExecutionResult result = execute("SET ROLE admin IN hive; SET ROLE NONE IN hive; SELECT 1;", CSV, false);

        assertThat(result.success()).isTrue();
        assertThat(result.stdout().trim()).isEqualTo("\"1\"");
        assertThat(result.stderr()).contains("SET ROLE");

        assertThat(takeRequestBody()).isEqualTo("SET ROLE admin IN hive");
        CapturedRequest secondRequest = takeRequest();
        assertThat(secondRequest.body()).isEqualTo("SET ROLE NONE IN hive");
        assertThat(secondRequest.header("X-Trino-Role")).isEqualTo("hive=ROLE%7Badmin%7D");

        CapturedRequest thirdRequest = takeRequest();
        assertThat(thirdRequest.body()).isEqualTo("SELECT 1");
        assertThat(thirdRequest.header("X-Trino-Role")).isEqualTo("hive=NONE");
    }

    @Test
    void testTransactionIdPreservedOnErrorUntilRollback()
            throws Exception
    {
        String transactionId = UUID.randomUUID().toString();
        enqueue(new StubResponse(
                ImmutableMap.of(
                        CONTENT_TYPE, "application/json",
                        "X-Trino-Started-Transaction-Id", transactionId),
                createEmptyResult("START TRANSACTION")));
        enqueue(jsonResponse(createTableNotFoundError("Table does not exist")));
        enqueue(new StubResponse(
                ImmutableMap.of(
                        CONTENT_TYPE, "application/json",
                        "X-Trino-Clear-Transaction-Id", "true"),
                createEmptyResult("ROLLBACK")));
        enqueue(jsonResponse(createResults(7)));

        ExecutionResult result = execute("START TRANSACTION; SELECT * FROM missing; ROLLBACK; SELECT 7;", CSV, true);

        assertThat(result.success()).isFalse();
        assertThat(result.stdout().trim()).isEqualTo("\"7\"");
        assertThat(result.stderr()).contains("Table does not exist", "ROLLBACK");

        assertThat(takeRequestBody()).isEqualTo("START TRANSACTION");
        CapturedRequest failedRequest = takeRequest();
        assertThat(failedRequest.body()).isEqualTo("SELECT * FROM missing");
        assertThat(failedRequest.header("X-Trino-Transaction-Id")).isEqualTo(transactionId);

        CapturedRequest rollbackRequest = takeRequest();
        assertThat(rollbackRequest.body()).isEqualTo("ROLLBACK");
        assertThat(rollbackRequest.header("X-Trino-Transaction-Id")).isEqualTo(transactionId);

        CapturedRequest afterRollbackRequest = takeRequest();
        assertThat(afterRollbackRequest.body()).isEqualTo("SELECT 7");
        assertThat(afterRollbackRequest.header("X-Trino-Transaction-Id")).isEqualTo("NONE");
    }

    @Test
    void testExplainAnalyzeInsertPrintsPlan()
            throws Exception
    {
        enqueue(jsonResponse(createExplainAnalyzeInsertResult("Fragment 0 [SINGLE]\n    TableCommit")));

        ExecutionResult result = execute("EXPLAIN ANALYZE INSERT INTO t VALUES 1;", CSV, false);

        assertThat(result.success()).isTrue();
        assertThat(result.stdout()).isEmpty();
        assertThat(result.stderr())
                .contains("INSERT")
                .contains("Fragment 0 [SINGLE]")
                .contains("TableCommit");
        assertThat(takeRequestBody()).isEqualTo("EXPLAIN ANALYZE INSERT INTO t VALUES 1");
    }

    @Test
    void testInteractiveDiagnosticsStayOnSeparateCliErrorChannel()
    {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream cliErr = new ByteArrayOutputStream();
        try (QueryRunner queryRunner = createQueryRunner(createTrinoUri(), createClientSession())) {
            boolean success = Console.process(
                    queryRunner,
                    "SELECT 1",
                    CSV,
                    () -> {},
                    Optional.of(""),
                    false,
                    false,
                    getTerminal(),
                    new PrintStream(out, true, UTF_8),
                    new PrintStream(out, true, UTF_8),
                    new PrintStream(cliErr, true, UTF_8),
                    name -> "TRINO_PREPROCESSOR".equals(name) ? "cat >/dev/null; echo preprocessor-failed >&2; exit 7" : null);
            assertThat(success).isFalse();
            assertThat(out.toString(UTF_8)).isEmpty();
            assertThat(cliErr.toString(UTF_8))
                    .contains("Query preprocessor exited 7")
                    .contains("preprocessor-failed");
            assertThat(requestCount.get()).isZero();
        }
    }

    private ExecutionResult execute(String sql, OutputFormat format, boolean ignoreErrors)
    {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        try (QueryRunner queryRunner = createQueryRunner(createTrinoUri(), createClientSession())) {
            boolean success = Console.executeCommand(
                    queryRunner,
                    new AtomicBoolean(),
                    sql,
                    format,
                    ignoreErrors,
                    false,
                    false,
                    new PrintStream(out, true, UTF_8),
                    new PrintStream(err, true, UTF_8),
                    name -> null);
            return new ExecutionResult(success, out.toString(UTF_8), err.toString(UTF_8));
        }
    }

    private TrinoUri createTrinoUri()
    {
        Properties properties = new Properties();
        properties.setProperty(PropertyName.EXTERNAL_AUTHENTICATION_REDIRECT_HANDLERS.toString(), PRINT.name());
        return TrinoUri.create(serverUri, properties);
    }

    private ClientSession createClientSession()
    {
        return ClientSession.builder()
                .server(serverUri)
                .user(Optional.of("user"))
                .source("source")
                .clientInfo("clientInfo")
                .catalog("catalog")
                .schema("schema")
                .timeZone(ZoneId.of("America/Los_Angeles"))
                .locale(Locale.ENGLISH)
                .transactionId(null)
                .clientRequestTimeout(new Duration(2, MINUTES))
                .compressionDisabled(true)
                .build();
    }

    private void enqueue(StubResponse response)
    {
        queuedResponses.add(response);
    }

    private CapturedRequest takeRequest()
            throws InterruptedException
    {
        CapturedRequest request = capturedRequests.poll(5, SECONDS);
        assertThat(request).isNotNull();
        return request;
    }

    private String takeRequestBody()
            throws InterruptedException
    {
        return takeRequest().body();
    }

    private static StubResponse jsonResponse(String body)
    {
        return new StubResponse(ImmutableMap.of(CONTENT_TYPE, "application/json"), body);
    }

    private String createResults(long value)
    {
        return QUERY_RESULTS_CODEC.toJson(new QueryResults(
                "20160128_214710_00012_rk68b",
                serverUri.resolve("/query.html?20160128_214710_00012_rk68b"),
                null,
                null,
                ImmutableList.of(new Column("_col0", BIGINT, new ClientTypeSignature(BIGINT))),
                TypedQueryData.of(ImmutableList.of(ImmutableList.of(value))),
                StatementStats.builder()
                        .setState("FINISHED")
                        .setProgressPercentage(OptionalDouble.empty())
                        .setRunningPercentage(OptionalDouble.empty())
                        .build(),
                null,
                ImmutableList.of(),
                null,
                OptionalLong.empty()));
    }

    private String createEmptyResult(String updateType)
    {
        return QUERY_RESULTS_CODEC.toJson(new QueryResults(
                "20160128_214710_00012_rk68b",
                serverUri.resolve("/query.html?20160128_214710_00012_rk68b"),
                null,
                null,
                null,
                null,
                StatementStats.builder()
                        .setState("FINISHED")
                        .setProgressPercentage(OptionalDouble.empty())
                        .setRunningPercentage(OptionalDouble.empty())
                        .build(),
                null,
                ImmutableList.of(),
                updateType,
                OptionalLong.empty()));
    }

    private String createExplainAnalyzeInsertResult(String queryPlan)
    {
        return QUERY_RESULTS_CODEC.toJson(new QueryResults(
                "20160128_214710_00012_rk68b",
                serverUri.resolve("/query.html?20160128_214710_00012_rk68b"),
                null,
                null,
                ImmutableList.of(new Column("Query Plan", VARCHAR, new ClientTypeSignature(VARCHAR))),
                TypedQueryData.of(ImmutableList.of(ImmutableList.of(queryPlan))),
                StatementStats.builder()
                        .setState("FINISHED")
                        .setProgressPercentage(OptionalDouble.empty())
                        .setRunningPercentage(OptionalDouble.empty())
                        .build(),
                null,
                ImmutableList.of(),
                "INSERT",
                OptionalLong.empty()));
    }

    private String createTableNotFoundError(String message)
    {
        return QUERY_RESULTS_CODEC.toJson(new QueryResults(
                "20160128_214710_00012_rk68b",
                serverUri.resolve("/query.html?20160128_214710_00012_rk68b"),
                null,
                null,
                null,
                null,
                StatementStats.builder()
                        .setState("FAILED")
                        .setProgressPercentage(OptionalDouble.empty())
                        .setRunningPercentage(OptionalDouble.empty())
                        .build(),
                new QueryError(message, null, 46, "TABLE_NOT_FOUND", "USER_ERROR", null, null),
                ImmutableList.of(),
                null,
                OptionalLong.empty()));
    }

    private static final class StubResponse
    {
        private final Map<String, String> headers;
        private final String body;

        private StubResponse(Map<String, String> headers, String body)
        {
            this.headers = headers;
            this.body = body;
        }

        private Map<String, String> headers()
        {
            return headers;
        }

        private String body()
        {
            return body;
        }
    }

    private static final class CapturedRequest
    {
        private final String body;
        private final Headers headers;

        private CapturedRequest(String body, Headers headers)
        {
            this.body = body;
            this.headers = headers;
        }

        private String body()
        {
            return body;
        }

        private String header(String name)
        {
            return headers.getFirst(name);
        }
    }

    private static final class ExecutionResult
    {
        private final boolean success;
        private final String stdout;
        private final String stderr;

        private ExecutionResult(boolean success, String stdout, String stderr)
        {
            this.success = success;
            this.stdout = stdout;
            this.stderr = stderr;
        }

        private boolean success()
        {
            return success;
        }

        private String stdout()
        {
            return stdout;
        }

        private String stderr()
        {
            return stderr;
        }
    }
}
