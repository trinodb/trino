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
import io.airlift.units.Duration;
import io.trino.client.ClientSession;
import io.trino.client.ClientTypeSignature;
import io.trino.client.Column;
import io.trino.client.QueryResults;
import io.trino.client.StatementStats;
import io.trino.client.TrinoJsonCodec;
import io.trino.client.TypedQueryData;
import io.trino.client.uri.PropertyName;
import io.trino.client.uri.TrinoUri;
import mockwebserver3.MockResponse;
import mockwebserver3.MockWebServer;
import mockwebserver3.junit5.StartStop;
import okhttp3.Cache;
import okhttp3.OkHttpClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Path;
import java.time.ZoneId;
import java.util.Locale;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalLong;
import java.util.Properties;

import static com.google.common.net.HttpHeaders.CONTENT_TYPE;
import static com.google.common.net.HttpHeaders.LOCATION;
import static com.google.common.net.HttpHeaders.SET_COOKIE;
import static io.trino.cli.ClientOptions.OutputFormat.CSV;
import static io.trino.cli.TerminalUtils.getTerminal;
import static io.trino.client.ClientStandardTypes.BIGINT;
import static io.trino.client.TrinoJsonCodec.jsonCodec;
import static io.trino.client.auth.external.ExternalRedirectStrategy.PRINT;
import static java.io.OutputStream.nullOutputStream;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.jline.utils.AttributedString.stripAnsi;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
@Isolated("Changes the default locale")
public class TestQueryRunner
{
    private static final TrinoJsonCodec<QueryResults> QUERY_RESULTS_CODEC = jsonCodec(QueryResults.class);

    @StartStop
    private final MockWebServer server = new MockWebServer();

    @TempDir
    private Path tempDirectory;

    @Test
    public void testCookie()
            throws Exception
    {
        server.enqueue(new MockResponse.Builder()
                .code(307)
                .addHeader(LOCATION, server.url("/v1/statement"))
                .addHeader(SET_COOKIE, "a=apple")
                .build());
        server.enqueue(new MockResponse.Builder()
                .addHeader(CONTENT_TYPE, "application/json")
                .body(createResults(server))
                .build());
        server.enqueue(new MockResponse.Builder()
                .addHeader(CONTENT_TYPE, "application/json")
                .body(createResults(server))
                .build());

        QueryRunner queryRunner = createQueryRunner(createTrinoUri(server, false), createClientSession(server));

        try (Query query = queryRunner.startQuery("first query will introduce a cookie")) {
            query.renderOutput(getTerminal(), nullPrintStream(), nullPrintStream(), CSV, Optional.of(""), false, false);
        }
        try (Query query = queryRunner.startQuery("second query should carry the cookie")) {
            query.renderOutput(getTerminal(), nullPrintStream(), nullPrintStream(), CSV, Optional.of(""), false, false);
        }

        assertThat(server.takeRequest().getHeaders().get("Cookie")).isNull();
        assertThat(server.takeRequest().getHeaders().get("Cookie")).isEqualTo("a=apple");
        assertThat(server.takeRequest().getHeaders().get("Cookie")).isEqualTo("a=apple");
    }

    @Test
    public void testCloseClosesAllHttpClients()
    {
        OkHttpClient httpClient = newClientWithCache("http-client");
        OkHttpClient segmentHttpClient = newClientWithCache("segment-http-client");
        QueryRunner queryRunner = new QueryRunner(
                Theme.DARK,
                createClientSession(server),
                false,
                httpClient,
                segmentHttpClient,
                1000,
                500,
                AgentLimits.DEFAULT,
                false);

        queryRunner.close();

        assertThat(httpClient.dispatcher().executorService().isShutdown()).isTrue();
        assertThat(segmentHttpClient.dispatcher().executorService().isShutdown()).isTrue();
        assertThat(httpClient.cache().isClosed()).isTrue();
        assertThat(segmentHttpClient.cache().isClosed()).isTrue();
    }

    static TrinoUri createTrinoUri(MockWebServer server, boolean skipSslVerification)
    {
        Properties properties = new Properties();
        properties.setProperty(PropertyName.EXTERNAL_AUTHENTICATION_REDIRECT_HANDLERS.toString(), PRINT.name());
        properties.setProperty(PropertyName.SSL.toString(), "true");
        if (skipSslVerification) {
            properties.setProperty(PropertyName.SSL_VERIFICATION.toString(), "NONE");
        }
        return TrinoUri.create(server.url("/").uri(), properties);
    }

    @Test
    public void testStatusOutputIsLocaleIndependent()
    {
        StatementStats stats = StatementStats.builder()
                .setState("FINISHED")
                .setNodes(1234)
                .setTotalSplits(5678)
                .setCompletedSplits(5678)
                .setProgressPercentage(OptionalDouble.of(100))
                .setRunningPercentage(OptionalDouble.of(0))
                .setCpuTimeMillis(12_345)
                // over a minute, so the final time is formatted as minutes and seconds
                .setWallTimeMillis(123_450)
                .setElapsedTimeMillis(123_450)
                .setProcessedRows(12_345)
                .setProcessedBytes(1_234_567)
                .build();

        Locale original = Locale.getDefault(Locale.Category.FORMAT);
        try {
            for (String languageTag : ImmutableList.of("en-US", "ar-EG", "fa-IR")) {
                Locale.setDefault(Locale.Category.FORMAT, Locale.forLanguageTag(languageTag));
                server.enqueue(new MockResponse.Builder()
                        .addHeader(CONTENT_TYPE, "application/json")
                        .body(createResults(server, 123, stats))
                        .build());

                ByteArrayOutputStream status = new ByteArrayOutputStream();
                boolean debug = true; // also print the CPU Time, Per Node and Parallelism lines
                try (QueryRunner queryRunner = new QueryRunner(Theme.DARK, createTrinoUri(server, false), createClientSession(server), debug, 1000, 500, AgentLimits.DEFAULT, false);
                        Query query = queryRunner.startQuery("SELECT 1")) {
                    query.renderOutput(getTerminal(), nullPrintStream(), new PrintStream(status, true, UTF_8), CSV, Optional.of(""), true, false);
                }

                assertThat(stripAnsi(status.toString(UTF_8)))
                        .as("status output with default locale %s", languageTag)
                        .contains("Query 20160128_214710_00012_rk68b, FINISHED, 1,234 nodes")
                        .contains("Splits: 5,678 total, 5,678 done (100.00%)")
                        .contains("CPU Time: 12.3s total")
                        .contains("10% active")
                        .contains("Per Node: 0.0 parallelism")
                        .contains("Parallelism: 0.1")
                        .contains("2:03 [12.3K rows");
            }
        }
        finally {
            Locale.setDefault(Locale.Category.FORMAT, original);
        }
    }

    static ClientSession createClientSession(MockWebServer server)
    {
        return ClientSession.builder()
                .server(server.url("/").uri())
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

    static String createResults(MockWebServer server)
    {
        return createResults(server, 123);
    }

    static String createResults(MockWebServer server, long value)
    {
        return createResults(server, value, StatementStats.builder()
                .setState("FINISHED")
                .setProgressPercentage(OptionalDouble.empty())
                .setRunningPercentage(OptionalDouble.empty())
                .build());
    }

    static String createResults(MockWebServer server, long value, StatementStats stats)
    {
        QueryResults queryResults = new QueryResults(
                "20160128_214710_00012_rk68b",
                server.url("/query.html?20160128_214710_00012_rk68b").uri(),
                null,
                null,
                ImmutableList.of(new Column("_col0", BIGINT, new ClientTypeSignature(BIGINT))),
                TypedQueryData.of(ImmutableList.of(ImmutableList.of(value))),
                stats,
                null,
                ImmutableList.of(),
                null,
                OptionalLong.empty());
        return QUERY_RESULTS_CODEC.toJson(queryResults);
    }

    static QueryRunner createQueryRunner(TrinoUri uri, ClientSession clientSession)
    {
        return new QueryRunner(
                Theme.DARK,
                uri,
                clientSession,
                false,
                1000,
                500,
                AgentLimits.DEFAULT,
                false);
    }

    static PrintStream nullPrintStream()
    {
        return new PrintStream(nullOutputStream());
    }

    private OkHttpClient newClientWithCache(String cacheDirectory)
    {
        return new OkHttpClient.Builder()
                .cache(new Cache(tempDirectory.resolve(cacheDirectory).toFile(), 1024))
                .build();
    }
}
