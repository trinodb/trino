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
package io.trino.client;

import com.google.common.collect.ImmutableList;
import io.airlift.units.Duration;
import mockwebserver3.MockResponse;
import mockwebserver3.MockWebServer;
import mockwebserver3.RecordedRequest;
import mockwebserver3.SocketEffect;
import mockwebserver3.junit5.StartStop;
import okhttp3.OkHttpClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.io.UncheckedIOException;
import java.net.URI;
import java.time.ZoneId;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.net.HttpHeaders.AUTHORIZATION;
import static com.google.common.net.HttpHeaders.CONTENT_TYPE;
import static com.google.common.net.HttpHeaders.LOCATION;
import static com.google.common.net.HttpHeaders.RETRY_AFTER;
import static com.google.common.net.MediaType.JSON_UTF_8;
import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static io.trino.client.ProtocolHeaders.TRINO_HEADERS;
import static io.trino.client.StatementClientFactory.newStatementClient;
import static io.trino.client.TrinoJsonCodec.jsonCodec;
import static io.trino.spi.type.StandardTypes.INTEGER;
import static io.trino.spi.type.StandardTypes.VARCHAR;
import static java.lang.String.format;
import static java.net.HttpURLConnection.HTTP_BAD_GATEWAY;
import static java.net.HttpURLConnection.HTTP_OK;
import static java.net.HttpURLConnection.HTTP_SEE_OTHER;
import static java.net.HttpURLConnection.HTTP_UNAUTHORIZED;
import static java.net.HttpURLConnection.HTTP_UNAVAILABLE;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.stream.Collectors.toList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
public class TestRetry
{
    @StartStop
    private final MockWebServer server = new MockWebServer();

    private static final TrinoJsonCodec<QueryResults> QUERY_RESULTS_CODEC = jsonCodec(QueryResults.class);

    @Test
    public void testRetryIncludeErrorOnRetryable()
    {
        java.time.Duration timeout = java.time.Duration.ofMillis(100);
        OkHttpClient httpClient = new OkHttpClient.Builder()
                .connectTimeout(timeout)
                .readTimeout(timeout)
                .writeTimeout(timeout)
                .callTimeout(timeout)
                .build();
        ClientSession session = ClientSession.builder()
                .server(URI.create("http://" + server.getHostName() + ":" + server.getPort()))
                .timeZone(ZoneId.of("UTC"))
                .source("test")
                .clientRequestTimeout(Duration.valueOf("2s"))
                .build();

        for (int i = 0; i < 100; i++) {
            server.enqueue(statusAndBody(HTTP_BAD_GATEWAY, "Failed to proxy request").build());
        }

        assertThatThrownBy(() -> newStatementClient(httpClient, session, "SELECT 1", Optional.empty()))
                .hasMessageContaining("Error fetching next")
                .hasRootCauseInstanceOf(ClientException.class)
                .hasRootCauseMessage("Expected http code 200 but got 502\n" +
                        "Response body was: Failed to proxy request");
    }

    @Test
    public void testRetryOnInitial()
    {
        java.time.Duration timeout = java.time.Duration.ofMillis(100);
        OkHttpClient httpClient = new OkHttpClient.Builder()
                .connectTimeout(timeout)
                .readTimeout(timeout)
                .writeTimeout(timeout)
                .callTimeout(timeout)
                .build();
        ClientSession session = ClientSession.builder()
                .server(URI.create("http://" + server.getHostName() + ":" + server.getPort()))
                .timeZone(ZoneId.of("UTC"))
                .source("test")
                .clientRequestTimeout(Duration.valueOf("2s"))
                .build();

        server.enqueue(statusAndBody(HTTP_OK, newQueryResults("RUNNING"))
                .onRequestStart(SocketEffect.Stall.INSTANCE)
                .build());
        server.enqueue(statusAndBody(HTTP_OK, newQueryResults("FINISHED")).build());

        try (StatementClient client = newStatementClient(httpClient, session, "SELECT 1", Optional.empty())) {
            while (client.advance()) {
                // consume all client data
            }
            assertThat(client.isFinished()).isTrue();
        }
        assertThat(server.getRequestCount()).isEqualTo(2);
    }

    @Test
    public void testNoRetryOnInitialWaitingForResults()
            throws Exception
    {
        OkHttpClient httpClient = new OkHttpClient();
        ClientSession session = ClientSession.builder()
                .server(URI.create("http://" + server.getHostName() + ":" + server.getPort()))
                .timeZone(ZoneId.of("UTC"))
                .source("test")
                .clientRequestTimeout(Duration.valueOf("2s"))
                .build();
        ClientSession waitingSession = ClientSession.builder(session)
                .waitForResults(Duration.valueOf("1s"))
                .build();

        // the request that waits for results runs the statement, so a failure is reported instead of sending it again
        server.enqueue(statusAndBody(HTTP_BAD_GATEWAY, "Failed to proxy request").build());
        assertThatThrownBy(() -> newStatementClient(httpClient, waitingSession, "SELECT 1", Optional.empty()))
                .hasMessageContaining("Error starting query");
        assertThat(server.getRequestCount()).isEqualTo(1);
        RecordedRequest request = server.takeRequest();
        assertThat(request.getMethod()).isEqualTo("POST");
        assertThat(request.getBody().utf8()).isEqualTo("SELECT 1");
        assertThat(request.getHeaders().get(TRINO_HEADERS.requestWaitForResults())).isEqualTo("1000ms");

        // and the HTTP client does not send it again either, even when the server asks for that
        server.enqueue(statusAndBody(HTTP_UNAVAILABLE, "Unavailable")
                .addHeader(RETRY_AFTER, "0")
                .build());
        server.enqueue(statusAndBody(HTTP_OK, newQueryResults("FINISHED")).build());
        assertThatThrownBy(() -> newStatementClient(httpClient, waitingSession, "SELECT 1", Optional.empty()))
                .hasMessageContaining("Error starting query");
        assertThat(server.getRequestCount()).isEqualTo(2);

        // the response it was not sent again for answers a query that does not wait, and leaves a used connection in the pool
        newStatementClient(httpClient, session, "SELECT 1", Optional.empty()).close();
        assertThat(server.getRequestCount()).isEqualTo(3);

        // or when the connection closes after the server read the request
        server.enqueue(statusAndBody(HTTP_OK, newQueryResults("FINISHED"))
                .onResponseStart(new SocketEffect.CloseSocket(true, false, false))
                .build());
        server.enqueue(statusAndBody(HTTP_OK, newQueryResults("FINISHED")).build());
        assertThatThrownBy(() -> newStatementClient(httpClient, waitingSession, "SELECT 1", Optional.empty()))
                .isInstanceOf(UncheckedIOException.class);
        assertThat(server.getRequestCount()).isEqualTo(4);
    }

    @Test
    public void testAuthenticateInitialWaitingForResults()
            throws Exception
    {
        // like the external authenticator, answering a challenge obtains a token that later requests carry
        AtomicReference<String> token = new AtomicReference<>();
        OkHttpClient httpClient = new OkHttpClient.Builder()
                .addInterceptor(chain -> chain.proceed(Optional.ofNullable(token.get())
                        .map(value -> chain.request().newBuilder().header(AUTHORIZATION, value).build())
                        .orElse(chain.request())))
                .authenticator((route, response) -> {
                    if (response.request().header(AUTHORIZATION) != null) {
                        return null;
                    }
                    // a sign-in that takes longer than the client waits for a request
                    sleepUninterruptibly(300, MILLISECONDS);
                    token.set("Bearer t0ken");
                    return response.request().newBuilder().header(AUTHORIZATION, token.get()).build();
                })
                .build();
        ClientSession session = ClientSession.builder()
                .server(URI.create("http://" + server.getHostName() + ":" + server.getPort()))
                .timeZone(ZoneId.of("UTC"))
                .source("test")
                .clientRequestTimeout(Duration.valueOf("100ms"))
                .waitForResults(Duration.valueOf("1s"))
                .build();

        // the server rejects a request it cannot authenticate before running it, so the request is sent again with the token
        server.enqueue(statusAndBody(HTTP_UNAUTHORIZED, "Unauthorized").build());
        server.enqueue(statusAndBody(HTTP_OK, newQueryResults("FINISHED")).build());
        newStatementClient(httpClient, session, "SELECT 1", Optional.empty()).close();
        assertThat(server.getRequestCount()).isEqualTo(2);
        assertThat(server.takeRequest().getHeaders().get(AUTHORIZATION)).isNull();
        RecordedRequest request = server.takeRequest();
        assertThat(request.getMethod()).isEqualTo("POST");
        assertThat(request.getHeaders().get(AUTHORIZATION)).isEqualTo("Bearer t0ken");

        // but not when the challenge answers a request the HTTP client sent after one that may have run the statement
        server.enqueue(new MockResponse.Builder()
                .code(HTTP_SEE_OTHER)
                .addHeader(LOCATION, "/v1/receipt")
                .build());
        server.enqueue(statusAndBody(HTTP_UNAUTHORIZED, "Unauthorized").build());
        server.enqueue(statusAndBody(HTTP_OK, newQueryResults("FINISHED")).build());
        assertThatThrownBy(() -> newStatementClient(httpClient, session, "SELECT 1", Optional.empty()))
                .hasMessageContaining("Authentication failed");
        assertThat(server.getRequestCount()).isEqualTo(4);
        assertThat(server.takeRequest().getMethod()).isEqualTo("POST");
        assertThat(server.takeRequest().getMethod()).isEqualTo("GET");
    }

    @Test
    public void testRetryOnBrokenStream()
    {
        java.time.Duration timeout = java.time.Duration.ofMillis(100);
        OkHttpClient httpClient = new OkHttpClient.Builder()
                .connectTimeout(timeout)
                .readTimeout(timeout)
                .writeTimeout(timeout)
                .callTimeout(timeout)
                .build();
        ClientSession session = ClientSession.builder()
                .server(URI.create("http://" + server.getHostName() + ":" + server.getPort()))
                .timeZone(ZoneId.of("UTC"))
                .source("test")
                .clientRequestTimeout(Duration.valueOf("2s"))
                .build();

        server.enqueue(statusAndBody(HTTP_OK, newQueryResults("RUNNING")).build());
        server.enqueue(statusAndBody(HTTP_OK, newQueryResults("FINISHED"))
                .onResponseBody(SocketEffect.Stall.INSTANCE)
                .build());
        server.enqueue(statusAndBody(HTTP_OK, newQueryResults("FINISHED")).build());

        try (StatementClient client = newStatementClient(httpClient, session, "SELECT 1", Optional.empty())) {
            while (client.advance()) {
                // consume all client data
            }
            assertThat(client.isFinished()).isTrue();
        }
        assertThat(server.getRequestCount()).isEqualTo(3);
    }

    private String newQueryResults(String state)
    {
        String queryId = "20160128_214710_00012_rk68b";
        int numRecords = 10;

        QueryResults queryResults = new QueryResults(
                queryId,
                server.url("/query.html?" + queryId).uri(),
                null,
                state.equals("RUNNING") ? server.url(format("/v1/statement/%s/%s", queryId, "aa")).uri() : null,
                Stream.of(new Column("id", INTEGER, new ClientTypeSignature("integer")),
                                new Column("name", VARCHAR, new ClientTypeSignature("varchar")))
                        .collect(toList()),
                TypedQueryData.of(IntStream.range(0, numRecords)
                        .mapToObj(index -> Stream.of((Object) index, "a").collect(toList()))
                        .collect(toList())),
                new StatementStats(state, state.equals("QUEUED"), true, OptionalDouble.of(0), OptionalDouble.of(0), 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, null),
                null,
                ImmutableList.of(),
                null,
                OptionalLong.empty());

        return QUERY_RESULTS_CODEC.toJson(queryResults);
    }

    private static MockResponse.Builder statusAndBody(int status, String body)
    {
        return new MockResponse.Builder()
                .code(status)
                .addHeader(CONTENT_TYPE, JSON_UTF_8)
                .body(body);
    }
}
