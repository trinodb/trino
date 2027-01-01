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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.Closer;
import com.google.inject.Key;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.Request;
import io.airlift.http.client.StringResponseHandler.StringResponse;
import io.airlift.http.client.jetty.JettyHttpClient;
import io.airlift.json.JsonCodec;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.connector.CatalogManagerConfig.CatalogMangerKind;
import io.trino.connector.ConnectorServicesProvider;
import io.trino.execution.QueryState;
import io.trino.node.InternalNodeManager;
import io.trino.plugin.blackhole.BlackHolePlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.spi.QueryId;
import io.trino.testing.MaterializedResult;
import io.trino.testing.TestingTrinoClient;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.io.Closeable;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.function.Consumer;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.airlift.http.client.Request.Builder.preparePost;
import static io.airlift.http.client.Request.Builder.preparePut;
import static io.airlift.http.client.StaticBodyGenerator.createStaticBodyGenerator;
import static io.airlift.http.client.StringResponseHandler.createStringResponseHandler;
import static io.airlift.json.JsonCodec.mapJsonCodec;
import static io.trino.execution.QueryState.FAILED;
import static io.trino.node.NodeState.ACTIVE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/**
 * Two active coordinators on one pool of two workers, behind a load balancer that sends every request to any coordinator.
 */
@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
class TestMultiCoordinatorHa
{
    private static final JsonCodec<Map<String, Object>> JSON_OBJECT_CODEC = mapJsonCodec(String.class, Object.class);

    private static final String USER = "alice";
    private static final Session SESSION = testSessionBuilder()
            .setCatalog("tpch")
            .setSchema("tiny")
            .build();

    private static final String JOIN_QUERY = "SELECT o.orderpriority, count(*), sum(l.quantity) FROM orders o JOIN lineitem l ON o.orderkey = l.orderkey GROUP BY 1 ORDER BY 1";
    // holds the orders in the memory of the workers while it reads the slow table
    private static final String SLOW_QUERY = "SELECT count(*) FROM blackhole.default.slow s JOIN tpch.tiny.orders o ON s.x = o.orderkey";

    private HttpClient httpClient;
    private Cluster cluster;

    @BeforeAll
    void setUp()
            throws Exception
    {
        httpClient = new JettyHttpClient();
        cluster = new Cluster(ImmutableMap.of());
    }

    @AfterAll
    void tearDown()
            throws Exception
    {
        try (Closer closer = Closer.create()) {
            closer.register(httpClient);
            closer.register(cluster);
        }
    }

    @Test
    void testCoordinatorsShareWorkers()
            throws Exception
    {
        MaterializedResult expected;
        try (TestingTrinoClient client = new TestingTrinoClient(cluster.first, SESSION)) {
            expected = client.execute(JOIN_QUERY).getResult();
        }
        assertThat(expected.getRowCount()).isEqualTo(5);

        try (ExecutorService executor = newVirtualThreadPerTaskExecutor();
                TestingTrinoClient firstClient = new TestingTrinoClient(cluster.first, SESSION);
                TestingTrinoClient secondClient = new TestingTrinoClient(cluster.second, SESSION)) {
            List<Future<MaterializedResult>> results = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                results.add(executor.submit(() -> firstClient.execute(JOIN_QUERY).getResult()));
                results.add(executor.submit(() -> secondClient.execute(JOIN_QUERY).getResult()));
            }
            for (Future<MaterializedResult> result : results) {
                assertThat(result.get().getMaterializedRows()).isEqualTo(expected.getMaterializedRows());
            }
        }

        // every worker ran tasks of both coordinators
        for (TestingTrinoServer worker : cluster.workers) {
            Set<String> coordinatorIds = worker.getTaskManager().getAllTaskInfo(true).stream()
                    .map(task -> coordinatorId(task.taskStatus().taskId().queryId()))
                    .collect(toImmutableSet());
            assertThat(coordinatorIds).contains(cluster.coordinatorId(cluster.first), cluster.coordinatorId(cluster.second));
        }
    }

    @Test
    void testAnyCoordinatorServesResults()
    {
        Statement statement = submit(cluster.first, JOIN_QUERY);
        List<Object> rows = new ArrayList<>(statement.rows());
        List<TestingTrinoServer> loadBalancer = ImmutableList.of(cluster.second, cluster.first);
        for (int request = 0; statement.nextUri().isPresent(); request++) {
            TestingTrinoServer coordinator = loadBalancer.get(request % 2);
            statement = poll(coordinator, statement.nextUri().get());
            rows.addAll(statement.rows());
            // the client never learns the address of the owner
            statement.nextUri().ifPresent(nextUri -> assertThat(nextUri.getAuthority()).isEqualTo(coordinator.getBaseUrl().getAuthority()));
        }
        assertThat(statement.error()).isEmpty();
        assertThat(rows).hasSize(5);

        // query information, which access control checks for the user that the other coordinator authenticated
        assertThat(get(cluster.second, "/v1/query/" + statement.queryId()).getStatusCode()).isEqualTo(200);
        assertThat(get(cluster.second, "/ui/api/query/" + statement.queryId()).getBody()).contains(JOIN_QUERY);
        assertThat(get(cluster.second, "/ui/api/query/" + statement.queryId() + "/plan").getStatusCode()).isEqualTo(200);
    }

    @Test
    void testAnyCoordinatorCancelsQuery()
    {
        cluster.createSlowTable(cluster.first, 1_000_000);

        Statement canceled = runUntilRunning(cluster.first, cluster.second, SLOW_QUERY);
        assertThat(execute(Request.builder()
                .setMethod("DELETE")
                .setUri(onCoordinator(cluster.second, canceled.nextUri().orElseThrow()))
                .build()).getStatusCode()).isEqualTo(204);
        assertEventually(() -> assertThat(cluster.queryState(cluster.first, canceled)).isEqualTo(FAILED));

        Statement killedByProcedure = runUntilRunning(cluster.first, cluster.second, SLOW_QUERY);
        cluster.execute(cluster.second, "CALL system.runtime.kill_query(query_id => '%s', message => 'too slow')".formatted(killedByProcedure.queryId()));
        assertThat(cluster.failureMessage(cluster.first, killedByProcedure)).isEqualTo("Query killed by user '%s'. Message: too slow".formatted(SESSION.getUser()));
        assertThatThrownBy(() -> cluster.execute(cluster.second, "CALL system.runtime.kill_query(query_id => '%s', message => 'again')".formatted(killedByProcedure.queryId())))
                .hasMessage("Target query is not running: " + killedByProcedure.queryId());

        Statement killedInWebUi = runUntilRunning(cluster.first, cluster.second, SLOW_QUERY);
        assertThat(execute(preparePut()
                .setUri(cluster.second.resolve("/ui/api/query/" + killedInWebUi.queryId() + "/killed"))
                .setBodyGenerator(createStaticBodyGenerator("from the UI", UTF_8))
                .build()).getStatusCode()).isEqualTo(202);
        assertThat(cluster.failureMessage(cluster.first, killedInWebUi)).isEqualTo("Query killed by user '%s'. Message: from the UI".formatted(USER));
    }

    @Test
    void testRejectsForgedForwardedRequest()
    {
        StringResponse response = execute(prepareGet()
                .setUri(cluster.first.resolve("/v1/query"))
                .setHeader("X-Trino-User", USER)
                .setHeader("X-Trino-Forwarded-Request", "e30")
                .build());
        assertThat(response.getStatusCode()).isEqualTo(403);
    }

    @Test
    void testRejectsDynamicCatalogs()
    {
        assertThatThrownBy(() -> TestingTrinoServer.builder()
                .addProperty("coordinator.high-availability.enabled", "true")
                .setCatalogMangerKind(CatalogMangerKind.DYNAMIC)
                .build())
                .hasMessageContaining("catalog.management=dynamic is not supported with coordinator.high-availability.enabled=true");
    }

    private Statement submit(TestingTrinoServer coordinator, String sql)
    {
        return readStatement(postStatement(coordinator, sql));
    }

    private static Request postStatement(TestingTrinoServer coordinator, String sql)
    {
        return preparePost()
                .setUri(coordinator.resolve("/v1/statement"))
                .setHeader("X-Trino-User", USER)
                .setHeader("X-Trino-Catalog", "tpch")
                .setHeader("X-Trino-Schema", "tiny")
                .setBodyGenerator(createStaticBodyGenerator(sql, UTF_8))
                .build();
    }

    private Statement poll(TestingTrinoServer coordinator, URI nextUri)
    {
        return readStatement(prepareGet()
                .setUri(onCoordinator(coordinator, nextUri))
                .build());
    }

    private Statement runUntilRunning(TestingTrinoServer owner, TestingTrinoServer poller, String sql)
    {
        Statement statement = submit(owner, sql);
        while (!statement.state().equals("RUNNING")) {
            assertThat(statement.error()).isEmpty();
            statement = poll(poller, statement.nextUri().orElseThrow());
        }
        return statement;
    }

    private String runToCompletion(TestingTrinoServer owner, TestingTrinoServer poller, String sql)
    {
        Statement statement = finish(poller, submit(owner, sql));
        assertThat(statement.error()).isEmpty();
        return statement.queryId();
    }

    private Statement finish(TestingTrinoServer coordinator, Statement statement)
    {
        while (statement.nextUri().isPresent()) {
            statement = poll(coordinator, statement.nextUri().get());
        }
        return statement;
    }

    private Statement readStatement(Request request)
    {
        StringResponse response = execute(request);
        assertThat(response.getStatusCode()).as(response::getBody).isEqualTo(200);
        return Statement.from(JSON_OBJECT_CODEC.fromJson(response.getBody()));
    }

    private StringResponse get(TestingTrinoServer coordinator, String path)
    {
        return execute(prepareGet()
                .setUri(coordinator.resolve(path))
                .setHeader("X-Trino-User", USER)
                .build());
    }

    private StringResponse execute(Request request)
    {
        return httpClient.execute(request, createStringResponseHandler());
    }

    private static URI onCoordinator(TestingTrinoServer coordinator, URI uri)
    {
        return coordinator.resolve(uri.getRawPath());
    }

    private static String coordinatorId(QueryId queryId)
    {
        return queryId.id().substring(queryId.id().lastIndexOf('_') + 1);
    }

    private record Statement(String queryId, String state, Optional<URI> nextUri, List<Object> rows, Optional<Object> error)
    {
        static Statement from(Map<String, Object> results)
        {
            return new Statement(
                    (String) results.get("id"),
                    (String) ((Map<?, ?>) results.get("stats")).get("state"),
                    Optional.ofNullable((String) results.get("nextUri")).map(URI::create),
                    Optional.ofNullable((List<?>) results.get("data")).<List<Object>>map(ImmutableList::copyOf).orElse(ImmutableList.of()),
                    Optional.ofNullable(results.get("error")));
        }
    }

    private static class Cluster
            implements Closeable
    {
        private final Closer closer = Closer.create();
        private final TestingTrinoServer first;
        private final TestingTrinoServer second;
        private final List<TestingTrinoServer> workers;

        Cluster(Map<String, String> extraProperties)
                throws Exception
        {
            Path catalogDirectory = Files.createTempDirectory("catalogs");
            closer.register(() -> deleteRecursively(catalogDirectory, ALLOW_INSECURE));
            Files.writeString(catalogDirectory.resolve("tpch.properties"), "connector.name=tpch\ntpch.splits-per-node=2\n");
            Files.writeString(catalogDirectory.resolve("blackhole.properties"), "connector.name=blackhole\n");

            // every node announces itself to both coordinators, so the addresses must be known before the start
            int firstPort;
            int secondPort;
            try (ServerSocket firstSocket = new ServerSocket(0); ServerSocket secondSocket = new ServerSocket(0)) {
                firstPort = firstSocket.getLocalPort();
                secondPort = secondSocket.getLocalPort();
            }
            Map<String, String> properties = ImmutableMap.<String, String>builder()
                    .put("coordinator.high-availability.enabled", "true")
                    .put("discovery.uri", "http://127.0.0.1:%s,http://127.0.0.1:%s".formatted(firstPort, secondPort))
                    .put("catalog.config-dir", catalogDirectory.toString())
                    .putAll(extraProperties)
                    .buildOrThrow();

            try {
                // a server waits until it announced itself to both coordinators
                CompletableFuture<TestingTrinoServer> firstFuture = CompletableFuture.supplyAsync(() -> startCoordinator(properties, firstPort));
                CompletableFuture<TestingTrinoServer> secondFuture = CompletableFuture.supplyAsync(() -> startCoordinator(properties, secondPort));
                first = closer.register(firstFuture.get());
                second = closer.register(secondFuture.get());
                workers = ImmutableList.of(
                        closer.register(startServer(properties, false)),
                        closer.register(startServer(properties, false)));
                assertEventually(new Duration(30, SECONDS), () -> {
                    for (TestingTrinoServer coordinator : ImmutableList.of(first, second)) {
                        coordinator.refreshNodes();
                        assertThat(coordinator.getInstance(Key.get(InternalNodeManager.class)).getNodes(ACTIVE)).hasSize(4);
                    }
                });
            }
            catch (Throwable e) {
                try (closer) {
                    throw e;
                }
            }
        }

        private static TestingTrinoServer startCoordinator(Map<String, String> properties, int port)
        {
            return startServer(
                    ImmutableMap.<String, String>builder()
                            .putAll(properties)
                            .put("http-server.http.port", Integer.toString(port))
                            .put("web-ui.authentication.type", "fixed")
                            .put("web-ui.user", USER)
                            .buildOrThrow(),
                    true);
        }

        private static TestingTrinoServer startServer(Map<String, String> properties, boolean coordinator)
        {
            Consumer<TestingTrinoServer> loadCatalogs = server -> {
                server.installPlugin(new TpchPlugin());
                server.installPlugin(new BlackHolePlugin());
                server.getInstance(Key.get(ConnectorServicesProvider.class)).loadInitialCatalogs();
            };
            return TestingTrinoServer.builder()
                    .setCoordinator(coordinator)
                    .setEnvironment("multi_coordinator")
                    .setCatalogMangerKind(CatalogMangerKind.STATIC)
                    .setProperties(properties)
                    .setAdditionalConfiguration(loadCatalogs)
                    .build();
        }

        void createSlowTable(TestingTrinoServer coordinator, int pagesPerSplit)
        {
            execute(coordinator, "DROP TABLE IF EXISTS blackhole.default.slow");
            execute(coordinator, "CREATE TABLE blackhole.default.slow (x bigint) WITH (split_count = 4, pages_per_split = %s, rows_per_page = 1, page_processing_delay = '100ms')".formatted(pagesPerSplit));
        }

        MaterializedResult execute(TestingTrinoServer coordinator, String sql)
        {
            try (TestingTrinoClient client = new TestingTrinoClient(coordinator, SESSION)) {
                return client.execute(sql).getResult();
            }
        }

        String coordinatorId(TestingTrinoServer coordinator)
        {
            return TestMultiCoordinatorHa.coordinatorId(coordinator.getDispatchManager().createQueryId());
        }

        QueryState queryState(TestingTrinoServer owner, Statement statement)
        {
            return owner.getDispatchManager().getQueryInfo(new QueryId(statement.queryId())).getState();
        }

        String failureMessage(TestingTrinoServer owner, Statement statement)
        {
            return requireNonNull(owner.getDispatchManager().getFullQueryInfo(new QueryId(statement.queryId())).orElseThrow().getFailureInfo()).message();
        }

        @Override
        public void close()
                throws IOException
        {
            closer.close();
        }
    }
}
