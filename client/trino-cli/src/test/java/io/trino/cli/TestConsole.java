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
import io.trino.client.ClientTypeSignature;
import io.trino.client.Column;
import io.trino.client.QueryError;
import io.trino.client.QueryResults;
import io.trino.client.StatementStats;
import io.trino.client.TrinoJsonCodec;
import io.trino.client.TypedQueryData;
import mockwebserver3.MockResponse;
import mockwebserver3.MockWebServer;
import mockwebserver3.RecordedRequest;
import mockwebserver3.junit5.StartStop;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.OptionalDouble;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.google.common.net.HttpHeaders.CONTENT_TYPE;
import static io.trino.cli.ClientOptions.OutputFormat.CSV;
import static io.trino.cli.ClientOptions.OutputFormat.JSON;
import static io.trino.cli.TestQueryRunner.createClientSession;
import static io.trino.cli.TestQueryRunner.createQueryRunner;
import static io.trino.cli.TestQueryRunner.createTrinoUri;
import static io.trino.client.ClientStandardTypes.BIGINT;
import static io.trino.client.TrinoJsonCodec.jsonCodec;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
public class TestConsole
{
    private static final TrinoJsonCodec<QueryResults> QUERY_RESULTS_CODEC = jsonCodec(QueryResults.class);

    @StartStop
    private final MockWebServer server = new MockWebServer();

    @Test
    public void testMultipleStatementsAndJsonOutput()
            throws Exception
    {
        server.enqueue(jsonResponse(createScalarResult(1)));
        server.enqueue(jsonResponse(createScalarResult(2)));

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();

        try (QueryRunner queryRunner = createQueryRunner(createTrinoUri(server, false), createClientSession(server))) {
            boolean success = Console.executeCommand(
                    queryRunner,
                    new AtomicBoolean(),
                    "SELECT 1; SELECT 2;",
                    JSON,
                    false,
                    false,
                    false,
                    new PrintStream(out, true, UTF_8),
                    new PrintStream(err, true, UTF_8));

            assertThat(success).isTrue();
            assertThat(out.toString(UTF_8)).contains("{\"_col0\":1}", "{\"_col0\":2}");
            assertThat(err.toString(UTF_8)).isEmpty();
        }
        assertThat(server.getRequestCount()).isEqualTo(2);
    }

    @Test
    public void testEmptyStatements()
    {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();

        try (QueryRunner queryRunner = createQueryRunner(createTrinoUri(server, false), createClientSession(server))) {
            boolean success = Console.executeCommand(
                    queryRunner,
                    new AtomicBoolean(),
                    ";  ;",
                    CSV,
                    false,
                    false,
                    false,
                    new PrintStream(out, true, UTF_8),
                    new PrintStream(err, true, UTF_8));

            assertThat(success).isTrue();
            assertThat(out.toString(UTF_8)).isEmpty();
            assertThat(err.toString(UTF_8)).isEmpty();
        }
        assertThat(server.getRequestCount()).isZero();
    }

    @Test
    public void testStopOnError()
    {
        server.enqueue(jsonResponse(createErrorResult("Table does not exist")));
        server.enqueue(jsonResponse(createScalarResult(1)));

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();

        try (QueryRunner queryRunner = createQueryRunner(createTrinoUri(server, false), createClientSession(server))) {
            boolean success = Console.executeCommand(
                    queryRunner,
                    new AtomicBoolean(),
                    "SELECT * FROM missing; SELECT 1;",
                    CSV,
                    false,
                    false,
                    false,
                    new PrintStream(out, true, UTF_8),
                    new PrintStream(err, true, UTF_8));

            assertThat(success).isFalse();
            assertThat(out.toString(UTF_8)).isEmpty();
            assertThat(err.toString(UTF_8)).contains("Table does not exist");
        }
        assertThat(server.getRequestCount()).isEqualTo(1);
    }

    @Test
    public void testIgnoreErrors()
    {
        server.enqueue(jsonResponse(createErrorResult("Table does not exist")));
        server.enqueue(jsonResponse(createScalarResult(42)));

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();

        try (QueryRunner queryRunner = createQueryRunner(createTrinoUri(server, false), createClientSession(server))) {
            boolean success = Console.executeCommand(
                    queryRunner,
                    new AtomicBoolean(),
                    "SELECT * FROM missing; SELECT 42;",
                    CSV,
                    true,
                    false,
                    false,
                    new PrintStream(out, true, UTF_8),
                    new PrintStream(err, true, UTF_8));

            assertThat(success).isFalse();
            assertThat(out.toString(UTF_8).trim()).isEqualTo("\"42\"");
            assertThat(err.toString(UTF_8)).contains("Table does not exist");
        }
        assertThat(server.getRequestCount()).isEqualTo(2);
    }

    @Test
    public void testSessionCatalogSchemaAndTransactionPropagation()
            throws Exception
    {
        server.enqueue(new MockResponse.Builder()
                .addHeader(CONTENT_TYPE, "application/json")
                .addHeader("X-Trino-Set-Catalog", "tpch")
                .addHeader("X-Trino-Set-Schema", "tiny")
                .addHeader("X-Trino-Set-Session", "join_distribution_type=BROADCAST")
                .addHeader("X-Trino-Started-Transaction-Id", "tx-123")
                .body(createEmptyResult())
                .build());
        server.enqueue(new MockResponse.Builder()
                .addHeader(CONTENT_TYPE, "application/json")
                .addHeader("X-Trino-Clear-Transaction-Id", "true")
                .body(createScalarResult(1))
                .build());
        server.enqueue(jsonResponse(createScalarResult(2)));

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();

        try (QueryRunner queryRunner = createQueryRunner(createTrinoUri(server, false), createClientSession(server))) {
            boolean success = Console.executeCommand(
                    queryRunner,
                    new AtomicBoolean(),
                    "START TRANSACTION; COMMIT; SELECT 2;",
                    CSV,
                    false,
                    false,
                    false,
                    new PrintStream(out, true, UTF_8),
                    new PrintStream(err, true, UTF_8));

            assertThat(success).isTrue();
            assertThat(err.toString(UTF_8).trim()).isEqualTo("START TRANSACTION");
        }

        server.takeRequest();
        RecordedRequest secondRequest = server.takeRequest();
        assertThat(secondRequest.getHeaders().get("X-Trino-Catalog")).isEqualTo("tpch");
        assertThat(secondRequest.getHeaders().get("X-Trino-Schema")).isEqualTo("tiny");
        assertThat(secondRequest.getHeaders().get("X-Trino-Session")).contains("join_distribution_type=BROADCAST");
        assertThat(secondRequest.getHeaders().get("X-Trino-Transaction-Id")).isEqualTo("tx-123");

        RecordedRequest thirdRequest = server.takeRequest();
        assertThat(thirdRequest.getHeaders().get("X-Trino-Transaction-Id")).isEqualTo("NONE");
    }

    private static MockResponse jsonResponse(String body)
    {
        return new MockResponse.Builder()
                .addHeader(CONTENT_TYPE, "application/json")
                .body(body)
                .build();
    }

    private String createEmptyResult()
    {
        return QUERY_RESULTS_CODEC.toJson(new QueryResults(
                "20160128_214710_00012_rk68b",
                server.url("/query.html?20160128_214710_00012_rk68b").uri(),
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
                "START TRANSACTION",
                OptionalLong.empty()));
    }

    private String createScalarResult(long value)
    {
        return QUERY_RESULTS_CODEC.toJson(new QueryResults(
                "20160128_214710_00012_rk68b",
                server.url("/query.html?20160128_214710_00012_rk68b").uri(),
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

    private String createErrorResult(String message)
    {
        return QUERY_RESULTS_CODEC.toJson(new QueryResults(
                "20160128_214710_00012_rk68b",
                server.url("/query.html?20160128_214710_00012_rk68b").uri(),
                null,
                null,
                null,
                null,
                StatementStats.builder()
                        .setState("FAILED")
                        .setProgressPercentage(OptionalDouble.empty())
                        .setRunningPercentage(OptionalDouble.empty())
                        .build(),
                new QueryError(message, null, 1, "SYNTAX_ERROR", "USER_ERROR", null, null),
                ImmutableList.of(),
                null,
                OptionalLong.empty()));
    }
}
