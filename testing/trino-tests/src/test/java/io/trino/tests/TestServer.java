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
package io.trino.tests;

import com.google.common.base.Splitter;
import com.google.common.collect.AbstractSequentialIterator;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Streams;
import io.airlift.http.client.HeaderName;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.HttpClient.HttpResponseFuture;
import io.airlift.http.client.HttpUriBuilder;
import io.airlift.http.client.Request;
import io.airlift.http.client.StatusResponseHandler.StatusResponse;
import io.airlift.http.client.jetty.JettyHttpClient;
import io.trino.client.QueryError;
import io.trino.client.QueryResults;
import io.trino.client.ResultRowsDecoder;
import io.trino.client.TrinoJsonCodec;
import io.trino.plugin.blackhole.BlackHolePlugin;
import io.trino.plugin.memory.MemoryPlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.server.BasicQueryInfo;
import io.trino.server.TrinoJsonResponseHandler.TrinoJsonResponse;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.spi.QueryId;
import io.trino.spi.type.TimeZoneNotSupportedException;
import io.trino.testing.TestingTrinoClient;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;

import java.net.URI;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collector;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.getStackTraceAsString;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.http.client.HeaderNames.LOCATION;
import static io.airlift.http.client.HeaderNames.X_FORWARDED_HOST;
import static io.airlift.http.client.HeaderNames.X_FORWARDED_PORT;
import static io.airlift.http.client.HeaderNames.X_FORWARDED_PROTO;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.airlift.http.client.Request.Builder.prepareHead;
import static io.airlift.http.client.Request.Builder.preparePost;
import static io.airlift.http.client.StaticBodyGenerator.createStaticBodyGenerator;
import static io.airlift.http.client.StatusResponseHandler.createStatusResponseHandler;
import static io.airlift.testing.Closeables.closeAll;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.MAX_HASH_PARTITION_COUNT;
import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY;
import static io.trino.client.ClientCapabilities.PATH;
import static io.trino.client.ClientCapabilities.SESSION_AUTHORIZATION;
import static io.trino.client.ProtocolHeaders.TRINO_HEADERS;
import static io.trino.execution.QueryState.RUNNING;
import static io.trino.server.TrinoJsonResponseHandler.createFullTrinoJsonResponseHandler;
import static io.trino.spi.StandardErrorCode.INCOMPATIBLE_CLIENT;
import static io.trino.spi.StandardErrorCode.TRANSACTION_ALREADY_ABORTED;
import static io.trino.spi.StandardErrorCode.USER_CANCELED;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static jakarta.ws.rs.core.MediaType.APPLICATION_JSON;
import static jakarta.ws.rs.core.Response.Status.BAD_REQUEST;
import static jakarta.ws.rs.core.Response.Status.OK;
import static jakarta.ws.rs.core.Response.Status.SEE_OTHER;
import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Fail.fail;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestServer
{
    private static final TrinoJsonCodec<QueryResults> QUERY_RESULTS_CODEC = TrinoJsonCodec.jsonCodec(QueryResults.class);

    private TestingTrinoServer server;
    private HttpClient client;

    @BeforeAll
    public void setup()
    {
        server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.of("http-server.process-forwarded", "true"))
                .build();

        server.installPlugin(new BlackHolePlugin());
        server.installPlugin(new MemoryPlugin());
        server.installPlugin(new TpchPlugin());
        server.createCatalog("blackhole", "blackhole");
        server.createCatalog("memory", "memory");
        server.createCatalog("tpch", "tpch");

        try (TestingTrinoClient trinoClient = new TestingTrinoClient(server, testSessionBuilder().build())) {
            trinoClient.execute("CREATE TABLE blackhole.default.slow (key bigint) WITH (split_count = 1, pages_per_split = 1, rows_per_page = 1, page_processing_delay = '3s')");
            trinoClient.execute("CREATE TABLE blackhole.default.endless (key bigint) WITH (split_count = 1, pages_per_split = 1, rows_per_page = 1, page_processing_delay = '1h')");
            // the first run of a query on a fresh server can take most of a wait for results
            trinoClient.execute("SHOW CATALOGS");
        }

        client = new JettyHttpClient();
    }

    @AfterAll
    public void tearDown()
            throws Exception
    {
        closeAll(server, client);
        server = null;
        client = null;
    }

    @Test
    public void testInvalidSessionError()
    {
        String invalidTimeZone = "this_is_an_invalid_time_zone";
        QueryResults queryResults = postQuery(request -> request
                .setBodyGenerator(createStaticBodyGenerator("show catalogs", UTF_8))
                .setHeader(HeaderName.of(TRINO_HEADERS.requestCatalog()), "catalog")
                .setHeader(HeaderName.of(TRINO_HEADERS.requestSchema()), "schema")
                .setHeader(HeaderName.of(TRINO_HEADERS.requestPath()), "path")
                .setHeader(HeaderName.of(TRINO_HEADERS.requestTimeZone()), invalidTimeZone))
                .map(TrinoJsonResponse::value)
                .peek(result -> checkState((result.getError() == null) != (result.getNextUri() == null)))
                .collect(last());

        QueryError queryError = queryResults.getError();
        assertThat(queryError).isNotNull();
        TimeZoneNotSupportedException expected = new TimeZoneNotSupportedException(invalidTimeZone);
        assertThat(queryError.getErrorCode()).isEqualTo(expected.getErrorCode().getCode());
        assertThat(queryError.getErrorName()).isEqualTo(expected.getErrorCode().getName());
        assertThat(queryError.getErrorType()).isEqualTo(expected.getErrorCode().getType().name());
        assertThat(queryError.getMessage()).isEqualTo(expected.getMessage());
    }

    @Test
    public void testFirstResponseColumns()
            throws Exception
    {
        List<QueryResults> queryResults = postQuery(request -> request
                .setBodyGenerator(createStaticBodyGenerator("show catalogs", UTF_8))
                .setHeader(HeaderName.of(TRINO_HEADERS.requestCatalog()), "catalog")
                .setHeader(HeaderName.of(TRINO_HEADERS.requestSchema()), "schema")
                .setHeader(HeaderName.of(TRINO_HEADERS.requestPath()), "path"))
                .map(TrinoJsonResponse::value)
                .collect(toImmutableList());

        QueryResults first = queryResults.getFirst();
        QueryResults last = queryResults.getLast();

        Optional<QueryResults> data = queryResults.stream().filter(results -> results.getData() != null).findFirst();

        assertThat(first.getColumns()).isNull();
        assertThat(first.getStats().getState()).isEqualTo("QUEUED");
        assertThat(first.getData()).isNull();

        assertThat(last.getColumns()).hasSize(1);
        assertThat(getOnlyElement(last.getColumns()).getName()).isEqualTo("Catalog");
        assertThat(getOnlyElement(last.getColumns()).getType()).isEqualTo("varchar(9)");
        assertThat(last.getStats().getState()).isEqualTo("FINISHED");

        assertThat(data).isPresent();

        QueryResults results = data.orElseThrow();

        try (ResultRowsDecoder decoder = new ResultRowsDecoder()) {
            assertThat(decoder.toRows(results)).containsOnly(ImmutableList.of("blackhole"), ImmutableList.of("memory"), ImmutableList.of("system"), ImmutableList.of("tpch"));
        }
    }

    @Test
    public void testServerStarts()
    {
        StatusResponse response = client.execute(
                prepareGet().setUri(server.resolve("/v1/info")).build(),
                createStatusResponseHandler());

        assertThat(response.getStatusCode()).isEqualTo(OK.getStatusCode());
    }

    @Test
    public void testQuery()
    {
        ImmutableList.Builder<List<Object>> data = ImmutableList.builder();
        QueryResults queryResults = postQuery(request -> request
                .setBodyGenerator(createStaticBodyGenerator("show catalogs", UTF_8))
                .setHeader(HeaderName.of(TRINO_HEADERS.requestCatalog()), "catalog")
                .setHeader(HeaderName.of(TRINO_HEADERS.requestSchema()), "schema")
                .setHeader(HeaderName.of(TRINO_HEADERS.requestPath()), "path")
                .setHeader(HeaderName.of(TRINO_HEADERS.requestClientInfo()), "{\"clientVersion\":\"testVersion\"}")
                .addHeader(HeaderName.of(TRINO_HEADERS.requestSession()), QUERY_MAX_MEMORY + "=1GB")
                .addHeader(HeaderName.of(TRINO_HEADERS.requestSession()), JOIN_DISTRIBUTION_TYPE + "=partitioned," + MAX_HASH_PARTITION_COUNT + " = 43")
                .addHeader(HeaderName.of(TRINO_HEADERS.requestPreparedStatement()), "foo=select * from bar"))
                .map(TrinoJsonResponse::value)
                .peek(result -> assertThat(result.getError()).isNull())
                .peek(results -> {
                    if (results.getData() != null) {
                        try (ResultRowsDecoder decoder = new ResultRowsDecoder()) {
                            data.addAll(decoder.toRows(results));
                        }
                        catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    }
                })
                .collect(last());

        // get the query info
        BasicQueryInfo queryInfo = server.getQueryManager().getQueryInfo(new QueryId(queryResults.getId()));

        // verify session properties
        assertThat(queryInfo.getSession().getSystemProperties()).isEqualTo(ImmutableMap.builder()
                .put(QUERY_MAX_MEMORY, "1GB")
                .put(JOIN_DISTRIBUTION_TYPE, "partitioned")
                .put(MAX_HASH_PARTITION_COUNT, "43")
                .buildOrThrow());

        // verify client info in session
        assertThat(queryInfo.getSession().getClientInfo().get()).isEqualTo("{\"clientVersion\":\"testVersion\"}");

        // verify prepared statements
        assertThat(queryInfo.getSession().getPreparedStatements()).isEqualTo(ImmutableMap.of("foo", "select * from bar"));

        List<List<Object>> rows = data.build();
        assertThat(rows).isEqualTo(ImmutableList.of(ImmutableList.of("blackhole"), ImmutableList.of("memory"), ImmutableList.of("system"), ImmutableList.of("tpch")));
    }

    @Test
    public void testTransactionSupport()
    {
        TrinoJsonResponse<QueryResults> queryResults = postQuery(request -> request
                .setBodyGenerator(createStaticBodyGenerator("start transaction", UTF_8))
                .setHeader(HeaderName.of(TRINO_HEADERS.requestTransactionId()), "none"))
                .peek(result -> assertThat(result.value().getError()).isNull())
                .collect(last());
        assertThat(queryResults.getHeader(HeaderName.of(TRINO_HEADERS.responseStartedTransactionId()))).isNotNull();
    }

    @Test
    public void testNoTransactionSupport()
    {
        QueryResults queryResults = postQuery(request -> request.setBodyGenerator(createStaticBodyGenerator("start transaction", UTF_8)))
                .map(TrinoJsonResponse::value)
                .filter(result -> result.getError() != null)
                .findFirst()
                .orElseThrow(() -> new RuntimeException("Error expected"));

        assertThat(queryResults.getNextUri()).isNull();
        assertThat(queryResults.getError().getErrorCode()).isEqualTo(INCOMPATIBLE_CLIENT.toErrorCode().getCode());
    }

    @Test
    public void testVersionOnError()
    {
        // fails during parsing
        checkVersionOnError("SELECT query that fails parsing", "ParsingException: line 1:19: mismatched input 'fails'. Expecting");
        // fails during analysis
        checkVersionOnError("SELECT foo FROM some_catalog.some_schema.no_such_table", "TrinoException: line 1:17: Catalog 'some_catalog' not found");
        // fails during Values evaluation in LocalExecutionPlanner
        checkVersionOnError("SELECT 1 / 0", "TrinoException: Division by zero(?s:.*)at io.trino.sql.planner.LocalExecutionPlanner.plan");
        checkVersionOnError("select 1 / a from (values 0) t(a)", "TrinoException: Division by zero(?s:.*)at io.trino.sql.planner.LocalExecutionPlanner.plan");
        // fails during execution
        checkVersionOnError("select 1 / a + x + x from (values (rand(), 0)) t(x, a)", "TrinoException: Division by zero(?s:.*)at io.trino.operator.Driver.processInternal");
    }

    @Test
    public void testVersionOnCompilerFailedError()
    {
        String tableName = "memory.default.test_version_on_compiler_failed";
        try (TestingTrinoClient testingClient = new TestingTrinoClient(server, testSessionBuilder().build())) {
            testingClient.execute("DROP TABLE IF EXISTS " + tableName);
            testingClient.execute("CREATE TABLE " + tableName + " AS SELECT CAST('' AS varchar) as foo");

            // This query is designed to cause a compile failure, and hopefully not run too long.
            // The exact query is not important, just that it causes a failure.
            String expression = IntStream.range(0, 9_000)
                    .mapToObj(i -> format("WHEN foo = '%s' THEN 'x%s'", i, i))
                    .collect(joining(" ", "CASE ", " ELSE foo END"));
            String query = "SELECT " + expression + " FROM " + tableName;

            checkVersionOnError(query, "TrinoException: Failed to execute query; (?s:.*)at io.trino.sql.gen.PageFunctionCompiler.compileProjectionClass");
        }
    }

    @Test
    public void testSetPathSupportByClient()
    {
        try (TestingTrinoClient testingClient = new TestingTrinoClient(server, testSessionBuilder().setClientCapabilities(Set.of()).build())) {
            assertThatThrownBy(() -> testingClient.execute("SET PATH foo"))
                    .hasMessage("SET PATH not supported by client");
        }

        try (TestingTrinoClient testingClient = new TestingTrinoClient(server, testSessionBuilder().setClientCapabilities(Set.of(PATH.name())).build())) {
            testingClient.execute("SET PATH foo");
        }
    }

    @Test
    public void testSetSessionSupportByClient()
    {
        try (TestingTrinoClient testingClient = new TestingTrinoClient(server, testSessionBuilder().setClientCapabilities(Set.of()).build())) {
            assertThatThrownBy(() -> testingClient.execute("SET SESSION AUTHORIZATION userA"))
                    .hasMessage("SET SESSION AUTHORIZATION not supported by client");
        }

        try (TestingTrinoClient testingClient = new TestingTrinoClient(server, testSessionBuilder().setClientCapabilities(Set.of(
                SESSION_AUTHORIZATION.name())).build())) {
            testingClient.execute("SET SESSION AUTHORIZATION userA");
        }
    }

    @Test
    public void testResetSessionSupportByClient()
    {
        try (TestingTrinoClient testingClient = new TestingTrinoClient(server, testSessionBuilder().setClientCapabilities(Set.of()).build())) {
            assertThatThrownBy(() -> testingClient.execute("RESET SESSION AUTHORIZATION"))
                    .hasMessage("RESET SESSION AUTHORIZATION not supported by client");
        }

        try (TestingTrinoClient testingClient = new TestingTrinoClient(server, testSessionBuilder().setClientCapabilities(Set.of(
                SESSION_AUTHORIZATION.name())).build())) {
            testingClient.execute("RESET SESSION AUTHORIZATION");
        }
    }

    private void checkVersionOnError(String query, @Language("RegExp") String proofOfOrigin)
    {
        QueryResults queryResults = postQuery(request -> request
                .setBodyGenerator(createStaticBodyGenerator(query, UTF_8)))
                .map(TrinoJsonResponse::value)
                .filter(result -> result.getError() != null)
                .findFirst()
                .orElseThrow(() -> new RuntimeException("Error expected"));

        assertThat(queryResults.getNextUri()).isNull();
        QueryError queryError = queryResults.getError();
        String stackTrace = getStackTraceAsString(queryError.getFailureInfo().toException());
        assertThat(stackTrace).containsPattern(proofOfOrigin);
        long versionLines = Splitter.on("\n").splitToStream(stackTrace)
                .filter(line -> line.contains("at io.trino.$gen.Trino_testversion___"))
                .count();
        if (versionLines != 1) {
            fail(format("Expected version embedded in the stacktrace exactly once, but was %s: %s", versionLines, stackTrace));
        }
    }

    @Test
    public void testStatusPing()
    {
        Request request = prepareHead()
                .setUri(uriFor("/v1/status"))
                .setHeader(HeaderName.of(TRINO_HEADERS.requestUser()), "unknown")
                .setFollowRedirects(false)
                .build();
        StatusResponse response = client.execute(request, createStatusResponseHandler());
        assertThat(response.getStatusCode())
                .describedAs("Status code")
                .isEqualTo(OK.getStatusCode());
        assertThat(response.getHeader(CONTENT_TYPE))
                .describedAs("Content Type")
                .hasValue(APPLICATION_JSON);
    }

    @Test
    public void testRedirectToUi()
    {
        Request request = prepareGet()
                .setUri(uriFor("/"))
                .setFollowRedirects(false)
                .build();
        StatusResponse response = client.execute(request, createStatusResponseHandler());
        assertThat(response.getStatusCode())
                .describedAs("Status code")
                .isEqualTo(SEE_OTHER.getStatusCode());
        assertThat(response.getHeader(LOCATION))
                .describedAs("Location")
                .hasValue(server.getBaseUrl() + "/ui/");

        // behind a proxy
        request = prepareGet()
                .setUri(uriFor("/"))
                .setHeader(X_FORWARDED_PROTO, "https")
                .setHeader(X_FORWARDED_HOST, "my-load-balancer.local")
                .setHeader(X_FORWARDED_PORT, "443")
                .setFollowRedirects(false)
                .build();
        response = client.execute(request, createStatusResponseHandler());
        assertThat(response.getStatusCode())
                .describedAs("Status code")
                .isEqualTo(SEE_OTHER.getStatusCode());
        assertThat(response.getHeader(LOCATION))
                .describedAs("Location")
                .hasValue("https://my-load-balancer.local/ui/");
    }

    @Test
    public void testInfoUri()
    {
        List<QueryResults> queryResults = postQuery(request -> request
                .setBodyGenerator(createStaticBodyGenerator("SELECT 1", UTF_8)))
                .map(TrinoJsonResponse::value)
                .peek(result -> assertThat(result.getError()).isNull())
                .collect(toImmutableList());

        // both the queued and the executing responses link to the query page of the Web UI
        assertThat(queryResults.getFirst().getStats().getState()).isEqualTo("QUEUED");
        assertThat(queryResults.getLast().getStats().getState()).isEqualTo("FINISHED");
        assertThat(queryResults)
                .extracting(QueryResults::getInfoUri)
                .containsOnly(URI.create(server.getBaseUrl() + "/ui#/queries/" + queryResults.getFirst().getId()));
    }

    @Test
    public void testWaitForResults()
            throws Exception
    {
        // the request that submits a short query answers with all of its rows and its final state
        QueryResults results = postQueryWaitingForResults("show catalogs", "1s", request -> request).collect(onlyElement()).value();
        assertThat(results.getNextUri()).isNull();
        assertThat(results.getStats().getState()).isEqualTo("FINISHED");
        assertThat(getOnlyElement(results.getColumns()).getName()).isEqualTo("Catalog");
        assertThat(rows(ImmutableList.of(results))).containsOnly(ImmutableList.of("blackhole"), ImmutableList.of("memory"), ImmutableList.of("system"), ImmutableList.of("tpch"));

        // and with the error of a query that fails
        for (String failingQuery : ImmutableList.of("SELECT query that fails parsing", "SELECT 1 / 0")) {
            results = postQueryWaitingForResults(failingQuery, "1s", request -> request).collect(onlyElement()).value();
            assertThat(results.getNextUri()).isNull();
            assertThat(results.getStats().getState()).isEqualTo("FAILED");
            assertThat(results.getError()).isNotNull();
        }

        // and with the session changes the query makes
        TrinoJsonResponse<QueryResults> response = postQueryWaitingForResults("START TRANSACTION", "1s", request -> request
                .setHeader(HeaderName.of(TRINO_HEADERS.requestTransactionId()), "none")).collect(onlyElement());
        String transactionId = response.getHeader(HeaderName.of(TRINO_HEADERS.responseStartedTransactionId()));
        assertThat(transactionId).isNotNull();
        response = postQueryWaitingForResults("SET SESSION query_max_memory = '1GB'", "1s", request -> request).collect(onlyElement());
        assertThat(response.getHeader(HeaderName.of(TRINO_HEADERS.responseSetSession()))).isEqualTo(QUERY_MAX_MEMORY + "=1GB");

        // even when the query fails as it starts, such as the commit of a transaction that a failed query aborted
        results = postQuery(request -> request
                .setBodyGenerator(createStaticBodyGenerator("SELECT 1 / 0", UTF_8))
                .setHeader(HeaderName.of(TRINO_HEADERS.requestTransactionId()), transactionId))
                .map(TrinoJsonResponse::value)
                .collect(last());
        assertThat(results.getStats().getState()).isEqualTo("FAILED");
        response = postQueryWaitingForResults("COMMIT", "1s", request -> request
                .setHeader(HeaderName.of(TRINO_HEADERS.requestTransactionId()), transactionId)).collect(onlyElement());
        assertThat(response.value().getError().getErrorName()).isEqualTo(TRANSACTION_ALREADY_ABORTED.name());
        assertThat(response.getHeader(HeaderName.of(TRINO_HEADERS.responseClearTransactionId()))).isEqualTo("true");

        // a query with more rows than one response holds answers with its first rows and a next URI to the rest
        List<QueryResults> queryResults = postQueryWaitingForResults("SELECT orderkey, linenumber, comment FROM tpch.tiny.lineitem", "1s", request -> request)
                .map(TrinoJsonResponse::value)
                .collect(toImmutableList());
        QueryResults first = queryResults.getFirst();
        assertThat(first.getStats().getState()).isNotEqualTo("QUEUED");
        assertThat(rows(ImmutableList.of(first))).isNotEmpty();
        assertThat(first.getNextUri()).isNotNull();
        List<List<Object>> rows = rows(queryResults);
        assertThat(rows).hasSize(60175);
        assertThat(rows.stream().map(row -> row.subList(0, 2)).distinct()).hasSize(60175);

        StatusResponse invalidWait = client.execute(
                preparePost()
                        .setUri(uriFor("/v1/statement"))
                        .setHeader(HeaderName.of(TRINO_HEADERS.requestUser()), "user")
                        .setHeader(HeaderName.of(TRINO_HEADERS.requestWaitForResults()), "soon")
                        .setBodyGenerator(createStaticBodyGenerator("SELECT 1", UTF_8))
                        .build(),
                createStatusResponseHandler());
        assertThat(invalidWait.getStatusCode()).isEqualTo(BAD_REQUEST.getStatusCode());
    }

    @Test
    public void testWaitForResultsTimeout()
            throws Exception
    {
        // a query still running when the wait runs out answers with its progress and a next URI to follow
        List<QueryResults> queryResults = postQueryWaitingForResults("SELECT count(*) FROM blackhole.default.slow", "1s", request -> request)
                .map(TrinoJsonResponse::value)
                .collect(toImmutableList());
        QueryResults first = queryResults.getFirst();
        assertThat(first.getStats().getState()).isNotEqualTo("QUEUED");
        assertThat(first.getNextUri().getPath()).startsWith("/v1/statement/executing/");
        assertThat(queryResults.getLast().getStats().getState()).isEqualTo("FINISHED");
        assertThat(rows(queryResults)).containsExactly(ImmutableList.of(1L));
    }

    @Test
    @Timeout(60)
    public void testWaitForResultsCanceled()
            throws Exception
    {
        String query = "SELECT count(*) FROM blackhole.default.endless";
        HttpResponseFuture<TrinoJsonResponse<QueryResults>> response = client.executeAsync(
                preparePost()
                        .setUri(uriFor("/v1/statement"))
                        .setHeader(HeaderName.of(TRINO_HEADERS.requestUser()), "user")
                        .setHeader(HeaderName.of(TRINO_HEADERS.requestWaitForResults()), "1s")
                        .setBodyGenerator(createStaticBodyGenerator(query, UTF_8))
                        .build(),
                createFullTrinoJsonResponseHandler(QUERY_RESULTS_CODEC));
        try {
            // a query canceled while the request that submitted it waits answers with the cancellation
            long deadline = System.nanoTime() + SECONDS.toNanos(10);
            Optional<BasicQueryInfo> running = Optional.empty();
            while (running.isEmpty()) {
                // the query starts running well within the wait
                assertThat(response).isNotDone();
                assertThat(System.nanoTime() - deadline).isNegative();
                MILLISECONDS.sleep(10);
                running = server.getQueryManager().getQueries().stream()
                        .filter(queryInfo -> queryInfo.getQuery().equals(query) && queryInfo.getState() == RUNNING)
                        .findFirst();
            }
            assertThat(response).isNotDone();
            server.getQueryManager().cancelQuery(running.get().getQueryId());

            TrinoJsonResponse<QueryResults> canceled = response.get(10, SECONDS);
            assertThat(canceled.statusCode()).isEqualTo(OK.getStatusCode());
            assertThat(canceled.value().getNextUri()).isNull();
            assertThat(canceled.value().getStats().getState()).isEqualTo("FAILED");
            assertThat(canceled.value().getError().getErrorName()).isEqualTo(USER_CANCELED.name());
            // only the response of the executing query reports its stages
            assertThat(canceled.value().getStats().getRootStage()).isNotNull();
        }
        finally {
            response.cancel(true);
        }
    }

    private Stream<TrinoJsonResponse<QueryResults>> postQueryWaitingForResults(@Language("SQL") String query, String wait, Function<Request.Builder, Request.Builder> requestConfigurer)
    {
        return postQuery(request -> requestConfigurer.apply(request
                .setBodyGenerator(createStaticBodyGenerator(query, UTF_8))
                .setHeader(HeaderName.of(TRINO_HEADERS.requestWaitForResults()), wait)));
    }

    private static List<List<Object>> rows(List<QueryResults> queryResults)
            throws Exception
    {
        ImmutableList.Builder<List<Object>> rows = ImmutableList.builder();
        try (ResultRowsDecoder decoder = new ResultRowsDecoder()) {
            for (QueryResults results : queryResults) {
                rows.addAll(decoder.toRows(results));
            }
        }
        return rows.build();
    }

    private Stream<TrinoJsonResponse<QueryResults>> postQuery(Function<Request.Builder, Request.Builder> requestConfigurer)
    {
        Request.Builder request = preparePost()
                .setUri(uriFor("/v1/statement"))
                .setHeader(HeaderName.of(TRINO_HEADERS.requestUser()), "user")
                .setHeader(HeaderName.of(TRINO_HEADERS.requestSource()), "source");
        request = requestConfigurer.apply(request);
        TrinoJsonResponse<QueryResults> queryResults = client.execute(request.build(), createFullTrinoJsonResponseHandler(QUERY_RESULTS_CODEC));
        return Streams.stream(new QueryResultsIterator(client, queryResults));
    }

    private URI uriFor(String path)
    {
        return HttpUriBuilder.uriBuilderFrom(server.getBaseUrl()).replacePath(path).build();
    }

    /**
     * Retains last element of a stream. Does not accept null stream elements nor empty streams.
     */
    private static <T> Collector<T, ?, T> last()
    {
        return Collectors.collectingAndThen(Collectors.reducing((_, b) -> b), Optional::get);
    }

    private static class QueryResultsIterator
            extends AbstractSequentialIterator<TrinoJsonResponse<QueryResults>>
    {
        private final HttpClient client;

        QueryResultsIterator(HttpClient client, TrinoJsonResponse<QueryResults> firstResults)
        {
            super(requireNonNull(firstResults, "firstResults is null"));
            this.client = requireNonNull(client, "client is null");
        }

        @Override
        protected TrinoJsonResponse<QueryResults> computeNext(TrinoJsonResponse<QueryResults> previous)
        {
            if (previous.value().getNextUri() == null) {
                return null;
            }

            return client.execute(prepareGet().setUri(previous.value().getNextUri()).build(), createFullTrinoJsonResponseHandler(QUERY_RESULTS_CODEC));
        }
    }
}
