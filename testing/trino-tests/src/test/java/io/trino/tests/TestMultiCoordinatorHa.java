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
import io.airlift.http.server.testing.TestingHttpServer;
import io.airlift.json.JsonCodec;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.connector.CatalogManagerConfig.CatalogMangerKind;
import io.trino.connector.ConnectorServicesProvider;
import io.trino.execution.QueryState;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.v2.control.ForV2ControlPlane;
import io.trino.node.Announcer;
import io.trino.node.InternalNodeManager;
import io.trino.node.NodeState;
import io.trino.node.PeerCoordinator;
import io.trino.operator.ForExchange;
import io.trino.operator.ForScheduler;
import io.trino.plugin.blackhole.BlackHolePlugin;
import io.trino.plugin.resourcegroups.ResourceGroupManagerPlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.server.ha.ForPeerCoordinators;
import io.trino.server.ha.PeerDiscovery;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.server.testing.TestingTrinoServer.TestShutdownAction;
import io.trino.spi.QueryId;
import io.trino.testing.MaterializedResult;
import io.trino.testing.TestingTrinoClient;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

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
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.airlift.http.client.Request.Builder.preparePost;
import static io.airlift.http.client.Request.Builder.preparePut;
import static io.airlift.http.client.StaticBodyGenerator.createStaticBodyGenerator;
import static io.airlift.http.client.StringResponseHandler.createStringResponseHandler;
import static io.airlift.json.JsonCodec.listJsonCodec;
import static io.airlift.json.JsonCodec.mapJsonCodec;
import static io.trino.execution.QueryState.FAILED;
import static io.trino.execution.QueryState.QUEUED;
import static io.trino.execution.QueryState.RUNNING;
import static io.trino.node.NodeState.ACTIVE;
import static io.trino.node.NodeState.SHUTTING_DOWN;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Comparator.comparing;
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
    private static final JsonCodec<List<Object>> JSON_LIST_CODEC = listJsonCodec(Object.class);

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
    void testClusterWideViews()
    {
        String firstQuery = runToCompletion(cluster.first, cluster.first, "SELECT 1");
        String secondQuery = runToCompletion(cluster.second, cluster.second, "SELECT 2");

        for (TestingTrinoServer coordinator : ImmutableList.of(cluster.first, cluster.second)) {
            assertThat(listedQueries(coordinator, "/v1/query")).contains(firstQuery, secondQuery).doesNotHaveDuplicates();
            assertThat(listedQueries(coordinator, "/ui/api/query")).contains(firstQuery, secondQuery).doesNotHaveDuplicates();
            assertThat(cluster.execute(coordinator, "SELECT query_id FROM system.runtime.queries").getOnlyColumnAsSet()).contains(firstQuery, secondQuery);
        }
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

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(120)
    void testCoordinatorCrash(boolean v2ExecutionEnabled)
            throws Exception
    {
        try (Cluster cluster = new Cluster(ImmutableMap.of("experimental.v2-execution-enabled", Boolean.toString(v2ExecutionEnabled)))) {
            cluster.createSlowTable(cluster.first, 1_000_000);
            Statement statement = runUntilRunning(cluster.first, cluster.second, SLOW_QUERY);
            QueryId queryId = new QueryId(statement.queryId());
            assertEventually(() -> assertThat(cluster.workers).anySatisfy(worker ->
                    assertThat(worker.getLocalMemoryManager().getMemoryPool().getQueryMemoryReservation(queryId)).isPositive()));

            cluster.crash(cluster.first);

            // the client learns at once that the query is lost
            StringResponse response = execute(prepareGet()
                    .setUri(onCoordinator(cluster.second, statement.nextUri().orElseThrow()))
                    .build());
            assertThat(response.getStatusCode()).isEqualTo(410);
            assertThat(response.getBody()).contains("COORDINATOR_UNAVAILABLE", statement.queryId());

            // the surviving coordinator keeps running queries and serving cluster-wide views
            assertThat(cluster.execute(cluster.second, JOIN_QUERY).getRowCount()).isEqualTo(5);
            assertThat(cluster.execute(cluster.second, "SELECT query_id FROM system.runtime.queries").getOnlyColumnAsSet()).doesNotContain(statement.queryId());
            assertThat(listedQueries(cluster.second, "/ui/api/query")).doesNotContain(statement.queryId());

            // the workers free everything the lost query used
            assertEventually(new Duration(30, SECONDS), () -> {
                for (TestingTrinoServer worker : cluster.workers) {
                    assertThat(worker.getTaskManager().getAllTaskInfo(true))
                            .filteredOn(task -> task.taskStatus().taskId().queryId().equals(queryId))
                            .allMatch(task -> task.taskStatus().state().isDone());
                    assertThat(worker.getLocalMemoryManager().getMemoryPool().getQueryMemoryReservation(queryId)).isZero();
                }
                assertThat(cluster.second.getInstance(Key.get(InternalNodeManager.class)).getCoordinators()).containsExactly(cluster.second.getCurrentNode());
            });
            assertThat(cluster.execute(cluster.second, JOIN_QUERY).getRowCount()).isEqualTo(5);
        }
    }

    @Test
    @Timeout(120)
    void testAdmissionAcrossCoordinators()
            throws Exception
    {
        try (Cluster cluster = new Cluster(ImmutableMap.of())) {
            cluster.limitRunningQueries(2);
            TestingTrinoServer owner = cluster.admissionOwner();
            TestingTrinoServer survivor = cluster.otherCoordinator(owner);
            cluster.createSlowTable(owner, 1_000_000);
            cluster.createSlowTable(survivor, 1_000_000);

            // the limit applies to the cluster, and not to each coordinator
            Statement ownerRunning = runUntilRunning(owner, owner, SLOW_QUERY);
            Statement survivorRunning = runUntilRunning(survivor, survivor, SLOW_QUERY);
            Statement survivorQueued = runUntilQueued(survivor, SLOW_QUERY);
            Statement secondSurvivorQueued = runUntilQueued(survivor, SLOW_QUERY);
            for (TestingTrinoServer coordinator : ImmutableList.of(owner, survivor)) {
                assertEventually(() -> assertThat(JSON_OBJECT_CODEC.fromJson(get(coordinator, "/v1/resourceGroupState/global").getBody()))
                        .containsEntry("numRunningQueries", 2)
                        .containsEntry("numQueuedQueries", 2));
            }
            assertThat(cluster.queryState(survivor, survivorQueued)).isEqualTo(QUEUED);

            // a query of one coordinator makes room for a query of the other
            owner.getDispatchManager().cancelQuery(new QueryId(ownerRunning.queryId()));
            assertEventually(() -> assertThat(cluster.queryState(survivor, survivorQueued)).isEqualTo(RUNNING));
            assertThat(cluster.queryState(survivor, secondSurvivorQueued)).isEqualTo(QUEUED);

            cluster.crash(owner);

            // the survivor takes over, and still counts the queries that run already
            assertEventually(new Duration(30, SECONDS), () -> assertThat(JSON_OBJECT_CODEC.fromJson(get(survivor, "/v1/resourceGroupState/global").getBody()))
                    .containsEntry("numRunningQueries", 2)
                    .containsEntry("numQueuedQueries", 1));
            assertThat(cluster.queryState(survivor, survivorRunning)).isEqualTo(RUNNING);
            assertThat(cluster.queryState(survivor, secondSurvivorQueued)).isEqualTo(QUEUED);
            survivor.getDispatchManager().cancelQuery(new QueryId(survivorRunning.queryId()));
            assertEventually(() -> assertThat(cluster.queryState(survivor, secondSurvivorQueued)).isEqualTo(RUNNING));
        }
    }

    @Test
    @Timeout(120)
    void testLostCoordinatorReleasesAdmission()
            throws Exception
    {
        try (Cluster cluster = new Cluster(ImmutableMap.of())) {
            cluster.limitRunningQueries(1);
            TestingTrinoServer owner = cluster.admissionOwner();
            TestingTrinoServer lost = cluster.otherCoordinator(owner);
            cluster.createSlowTable(lost, 1_000_000);
            runUntilRunning(lost, lost, SLOW_QUERY);
            Statement queued = runUntilQueued(owner, "SELECT 1");
            assertEventually(() -> assertThat(JSON_OBJECT_CODEC.fromJson(get(owner, "/v1/resourceGroupState/global").getBody()))
                    .containsEntry("numRunningQueries", 1)
                    .containsEntry("numQueuedQueries", 1));

            cluster.crash(lost);

            assertThat(finish(owner, queued).error()).isEmpty();
        }
    }

    @Test
    @Timeout(120)
    void testCoordinatorDrain()
            throws Exception
    {
        try (Cluster cluster = new Cluster(ImmutableMap.of("shutdown.grace-period", "1s"))) {
            cluster.createSlowTable(cluster.first, 100);
            Statement statement = runUntilRunning(cluster.first, cluster.second, SLOW_QUERY);

            StringResponse startTransaction = execute(inTransaction(postStatement(cluster.first, "START TRANSACTION"), "NONE"));
            URI transactionUri = Statement.from(JSON_OBJECT_CODEC.fromJson(startTransaction.getBody())).nextUri().orElseThrow();
            String transactionId = startedTransaction(cluster.first, transactionUri);

            assertThat(get(cluster.first, "/v1/info/coordinator").getStatusCode()).isEqualTo(200);
            cluster.first.getNodeStateManager().transitionState(SHUTTING_DOWN);

            // the load balancer stops sending queries, and the other coordinator runs a query that still arrives
            assertThat(get(cluster.first, "/v1/info/coordinator").getStatusCode()).isEqualTo(503);
            String lateQuery = runToCompletion(cluster.first, cluster.first, "SELECT 1");
            assertThat(coordinatorId(new QueryId(lateQuery))).isEqualTo(cluster.coordinatorId(cluster.second));
            // only this coordinator can finish its transaction
            Statement commit = finish(cluster.first, readStatement(inTransaction(postStatement(cluster.first, "COMMIT"), transactionId)));
            assertThat(commit.error()).isEmpty();

            // the running query stays visible, and finishes
            assertEventually(() -> assertThat(cluster.peerStatesSeenBySecondCoordinator()).contains(SHUTTING_DOWN));
            assertThat(listedQueries(cluster.second, "/v1/query")).contains(statement.queryId());
            // a query that waits for its data is not counted as running
            Map<String, Object> stats = JSON_OBJECT_CODEC.fromJson(get(cluster.second, "/ui/api/stats").getBody());
            assertThat((int) stats.get("runningQueries") + (int) stats.get("blockedQueries")).isEqualTo(1);
            assertThat(cluster.queryState(cluster.first, statement)).isEqualTo(RUNNING);
            Statement finished = finish(cluster.second, statement);
            assertThat(finished.error()).isEmpty();

            TestShutdownAction shutdownAction = (TestShutdownAction) cluster.first.getShutdownAction();
            shutdownAction.waitForShutdownComplete(30_000);
            assertThat(shutdownAction.isWorkerShutdown()).isTrue();
        }
    }

    @Test
    void testNewCoordinatorWaitsForOthers()
            throws Exception
    {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        try (TestingTrinoServer coordinator = Cluster.startCoordinator(ImmutableMap.of("coordinator.high-availability.enabled", "true"), port)) {
            // it cannot know whether the other coordinators only need more time to announce themselves
            assertThat(get(coordinator, "/v1/info/coordinator").getStatusCode()).isEqualTo(503);
            assertThat(execute(postStatement(coordinator, "SELECT 1")).getStatusCode()).isEqualTo(503);
            assertThat(get(coordinator, "/v1/query/20200101_000000_00000_other").getStatusCode()).isEqualTo(503);
        }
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

    private static Request inTransaction(Request request, String transactionId)
    {
        return Request.Builder.fromRequest(request)
                .setHeader("X-Trino-Transaction-Id", transactionId)
                .build();
    }

    private String startedTransaction(TestingTrinoServer coordinator, URI nextUri)
    {
        while (true) {
            StringResponse response = execute(prepareGet().setUri(onCoordinator(coordinator, nextUri)).build());
            String transactionId = response.getHeader("X-Trino-Started-Transaction-Id");
            if (transactionId != null) {
                return transactionId;
            }
            nextUri = Statement.from(JSON_OBJECT_CODEC.fromJson(response.getBody())).nextUri().orElseThrow();
        }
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

    private Statement runUntilQueued(TestingTrinoServer owner, String sql)
    {
        Statement submitted = submit(owner, sql);
        Statement statement = poll(owner, submitted.nextUri().orElseThrow());
        assertEventually(() -> assertThat(owner.getDispatchManager().getQueryInfo(new QueryId(submitted.queryId())).getState()).isEqualTo(QUEUED));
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

    private List<String> listedQueries(TestingTrinoServer coordinator, String path)
    {
        return JSON_LIST_CODEC.fromJson(get(coordinator, path).getBody()).stream()
                .map(query -> (String) ((Map<?, ?>) query).get("queryId"))
                .toList();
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
                        assertThat(coordinator.getInstance(Key.get(PeerDiscovery.class)).isReady()).isTrue();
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

        /**
         * Disconnects the coordinator without letting it cancel its queries, like a process that is killed.
         */
        void crash(TestingTrinoServer coordinator)
                throws Exception
        {
            coordinator.getInstance(Key.get(Announcer.class)).stop();
            coordinator.getInstance(Key.get(TestingHttpServer.class)).stop();
            coordinator.getInstance(Key.get(HttpClient.class, ForScheduler.class)).close();
            coordinator.getInstance(Key.get(HttpClient.class, ForPeerCoordinators.class)).close();
            coordinator.getInstance(Key.get(HttpClient.class, ForExchange.class)).close();
            if (coordinator.getInstance(Key.get(TaskManagerConfig.class)).isV2ExecutionEnabled()) {
                coordinator.getInstance(Key.get(HttpClient.class, ForV2ControlPlane.class)).close();
            }
        }

        void limitRunningQueries(int limit)
                throws IOException
        {
            Path configFile = Files.createTempFile("resource-groups", ".json");
            closer.register(() -> Files.deleteIfExists(configFile));
            Files.writeString(configFile,
                    """
                    {
                        "rootGroups": [{"name": "global", "hardConcurrencyLimit": %s, "maxQueued": 100}],
                        "selectors": [{"group": "global"}]
                    }
                    """.formatted(limit));
            for (TestingTrinoServer coordinator : ImmutableList.of(first, second)) {
                coordinator.installPlugin(new ResourceGroupManagerPlugin());
                coordinator.getResourceGroupManager().orElseThrow().setConfigurationManager("file", ImmutableMap.of("resource-groups.config-file", configFile.toString()));
            }
        }

        TestingTrinoServer admissionOwner()
        {
            return Stream.of(first, second)
                    .min(comparing(coordinator -> coordinator.getCurrentNode().getNodeIdentifier()))
                    .orElseThrow();
        }

        TestingTrinoServer otherCoordinator(TestingTrinoServer coordinator)
        {
            if (coordinator == first) {
                return second;
            }
            return first;
        }

        /**
         * Creates a table that only the given coordinator knows.
         */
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

        Set<NodeState> peerStatesSeenBySecondCoordinator()
        {
            return second.getInstance(Key.get(InternalNodeManager.class)).getPeerCoordinators().stream()
                    .map(PeerCoordinator::state)
                    .collect(toImmutableSet());
        }

        @Override
        public void close()
                throws IOException
        {
            closer.close();
        }
    }
}
