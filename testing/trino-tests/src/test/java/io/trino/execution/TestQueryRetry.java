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
package io.trino.execution;

import com.google.common.collect.ImmutableMap;
import com.google.inject.Scopes;
import io.trino.Session;
import io.trino.plugin.iceberg.IcebergPlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.server.BasicQueryInfo;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.spi.ErrorType;
import io.trino.spi.QueryId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.URI;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static io.airlift.configuration.ConfigBinder.configBinder;
import static io.trino.SystemSessionProperties.QUERY_RETRY_ATTEMPTS;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.SystemSessionProperties.SHARE_COMMON_FRAGMENTS;
import static io.trino.execution.FailureInjector.InjectedFailureType.TASK_FAILURE;
import static io.trino.execution.FailureInjector.InjectedFailureType.TASK_GET_RESULTS_REQUEST_TIMEOUT;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.nio.file.Files.createTempDirectory;
import static java.util.UUID.randomUUID;
import static java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
@Timeout(300)
final class TestQueryRetry
{
    private static final int WORKER_COUNT = 3;

    // Both sides of the join read the same aggregation
    @Language("SQL")
    private static final String SELF_JOIN =
            """
            WITH t AS (SELECT suppkey, partkey, sum(linenumber) lines FROM lineitem GROUP BY suppkey, partkey)
            SELECT count(*), sum(a.lines), sum(b.lines)
            FROM t a JOIN t b ON a.suppkey = b.suppkey AND a.partkey = b.partkey + 1
            """;

    private DistributedQueryRunner queryRunner;

    @BeforeAll
    void setUp()
            throws Exception
    {
        queryRunner = DistributedQueryRunner.builder(testSessionBuilder()
                        .setCatalog("iceberg")
                        .setSchema("test")
                        .build())
                .setWorkerCount(WORKER_COUNT)
                // enables the session property that selects the engine
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                .addExtraProperty("exchange.http-client.idle-timeout", "3s")
                .addExtraProperty("exchange.max-error-duration", "5s")
                .addExtraProperty("query.remote-task.max-error-duration", "5s")
                .addExtraProperty("retry-initial-delay", "50ms")
                .addExtraProperty("task.info-update-interval", "100ms")
                // the injected timeouts only affect HTTP requests
                .addExtraProperty("exchange.local-bypass-enabled", "false")
                .setAdditionalModule(binder -> {
                    configBinder(binder).bindConfig(TestingFailureInjectionConfig.class);
                    newOptionalBinder(binder, FailureInjector.class).setBinding().to(TestingFailureInjector.class).in(Scopes.SINGLETON);
                })
                .addCoordinatorProperty("node-scheduler.include-coordinator", "false")
                .build();
        queryRunner.installPlugin(new TpchPlugin());
        queryRunner.createCatalog("tpch", "tpch", ImmutableMap.of());
        queryRunner.installPlugin(new IcebergPlugin());
        queryRunner.createCatalog("iceberg", "iceberg", ImmutableMap.of(
                "iceberg.catalog.type", "TESTING_FILE_METASTORE",
                "hive.metastore.catalog.dir", "local:///",
                "fs.local.enabled", "true",
                "local.location", createTempDirectory(queryRunner.getCoordinator().getBaseDataDir(), "iceberg").toString()));
        queryRunner.execute("CREATE SCHEMA iceberg.test");
        // Every worker can read every split of this table, unlike the splits of the TPC-H connector
        queryRunner.execute("CREATE TABLE lineitem AS TABLE tpch.tiny.lineitem");
    }

    @AfterAll
    void tearDown()
    {
        queryRunner.close();
        queryRunner = null;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testSharedFragmentWithFailedTask(boolean v2Execution)
    {
        String traceToken = randomUUID().toString();
        int stageId = findSharedStage(execute(session(v2Execution), SELF_JOIN));
        queryRunner.injectTaskFailure(traceToken, stageId, 0, 0, TASK_FAILURE, Optional.of(ErrorType.INTERNAL_ERROR));

        Execution execution = execute(withTraceToken(session(v2Execution), traceToken), SELF_JOIN);
        assertThat(execution.attempts()).containsExactlyInAnyOrder(0, 1);
        assertThat(findSharedStage(execution)).isEqualTo(stageId);
        assertEqualsIgnoreOrder(execution.result(), queryRunner.execute(SELF_JOIN));
    }

    /**
     * Loses a worker after its task is done, but before anybody has read the output of the task.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testSharedFragmentWithLostWorker(boolean v2Execution)
            throws Exception
    {
        String traceToken = randomUUID().toString();
        int stageId = findSharedStage(execute(session(v2Execution), SELF_JOIN));
        queryRunner.injectTaskFailure(traceToken, stageId, 0, 0, TASK_GET_RESULTS_REQUEST_TIMEOUT, Optional.empty());

        Execution execution;
        URI lostWorker;
        try (ExecutorService executor = newVirtualThreadPerTaskExecutor()) {
            Future<Execution> future = executor.submit(() -> execute(withTraceToken(session(v2Execution), traceToken), SELF_JOIN));
            assertEventually(() -> assertThat(findFirstTask(stageId).state()).isEqualTo(TaskState.FLUSHING));
            URI task = findFirstTask(stageId).self();
            TestingTrinoServer worker = queryRunner.getServers().stream()
                    .filter(server -> server.getBaseUrl().getPort() == task.getPort())
                    .collect(onlyElement());
            lostWorker = worker.getBaseUrl();
            queryRunner.killWorker(worker);
            execution = future.get();
        }
        finally {
            queryRunner.addServers(1);
        }

        // the next attempt starts before the coordinator notices that the worker is gone
        assertThat(execution.attempts()).describedAs("failures: %s", execution.failures()).containsExactlyInAnyOrder(0, 1);
        assertThat(execution.workerPorts(0)).contains(lostWorker.getPort());
        assertThat(execution.workerPorts(1)).doesNotContain(lostWorker.getPort());
        assertThat(findSharedStage(execution)).isEqualTo(stageId);
        assertEqualsIgnoreOrder(execution.result(), queryRunner.execute(SELF_JOIN));
    }

    /**
     * The splits of the TPC-H connector can only run on one worker, so the query needs this worker even if it did not respond for a while.
     */
    @Test
    void testRequiredWorkerDoesNotRespond()
    {
        @Language("SQL") String sql = "SELECT nationkey, count(*) FROM tpch.tiny.customer GROUP BY nationkey";
        String traceToken = randomUUID().toString();
        int stageId = execute(session(false), sql).stages().stream()
                .filter(stage -> !stage.plan().getPartitionedSources().isEmpty())
                .map(stage -> stage.stageId().id())
                .collect(onlyElement());
        queryRunner.injectTaskFailure(traceToken, stageId, 0, 0, TASK_GET_RESULTS_REQUEST_TIMEOUT, Optional.empty());

        Session session = Session.builder(withTraceToken(session(false), traceToken))
                .setSystemProperty(QUERY_RETRY_ATTEMPTS, "1")
                .build();
        Execution execution = execute(session, sql);
        // no worker can run some of the splits in the second attempt, which does not count
        assertThat(execution.attempts()).describedAs("failures: %s", execution.failures()).contains(0, 2).doesNotContain(3);
        assertEqualsIgnoreOrder(execution.result(), queryRunner.execute(sql));
    }

    private Session session(boolean v2Execution)
    {
        return Session.builder(queryRunner.getDefaultSession())
                .setSystemProperty(RETRY_POLICY, "QUERY")
                .setSystemProperty(SHARE_COMMON_FRAGMENTS, "true")
                .setSystemProperty(V2_EXECUTION_ENABLED, Boolean.toString(v2Execution))
                .build();
    }

    private static Session withTraceToken(Session session, String traceToken)
    {
        return Session.builder(session)
                .setTraceToken(Optional.of(traceToken))
                .build();
    }

    private Execution execute(Session session, @Language("SQL") String sql)
    {
        assertEventually(() -> {
            queryRunner.getCoordinator().refreshNodes();
            assertThat(queryRunner.getCoordinator().getWorkerCount()).isEqualTo(WORKER_COUNT);
        });
        MaterializedResultWithPlan result = queryRunner.executeWithPlan(session, sql);
        return new Execution(result.result(), queryRunner.getCoordinator().getQueryManager().getFullQueryInfo(result.queryId()));
    }

    private TaskStatus findFirstTask(int stageId)
    {
        QueryId queryId = queryRunner.getCoordinator().getQueryManager().getQueries().stream()
                .filter(query -> !query.getState().isDone())
                .map(BasicQueryInfo::getQueryId)
                .collect(onlyElement());
        return StagesInfo.getAllStages(queryRunner.getCoordinator().getQueryManager().getFullQueryInfo(queryId).getStages()).stream()
                .flatMap(stage -> stage.tasks().stream())
                .map(TaskInfo::taskStatus)
                .filter(status -> status.taskId().equals(new TaskId(new StageId(queryId, stageId), 0, 0)))
                .collect(onlyElement());
    }

    private static int findSharedStage(Execution execution)
    {
        List<RemoteSourceNode> sources = execution.stages().stream()
                .flatMap(stage -> stage.plan().getRemoteSourceNodes().stream())
                .collect(toImmutableList());
        return execution.stages().stream()
                .filter(stage -> sources.stream()
                        .filter(source -> source.getSourceFragmentIds().contains(stage.plan().getId()))
                        .count() == 2)
                .map(stage -> stage.stageId().id())
                .collect(onlyElement());
    }

    private record Execution(MaterializedResult result, QueryInfo queryInfo)
    {
        List<StageInfo> stages()
        {
            return StagesInfo.getAllStages(queryInfo.getStages());
        }

        private List<TaskStatus> tasks()
        {
            return stages().stream()
                    .flatMap(stage -> stage.tasks().stream())
                    .map(TaskInfo::taskStatus)
                    .collect(toImmutableList());
        }

        Set<Integer> attempts()
        {
            return tasks().stream()
                    .map(task -> task.taskId().attemptId())
                    .collect(toImmutableSet());
        }

        Set<Integer> workerPorts(int attempt)
        {
            return tasks().stream()
                    .filter(task -> task.taskId().attemptId() == attempt)
                    .map(task -> task.self().getPort())
                    .collect(toImmutableSet());
        }

        List<String> failures()
        {
            return tasks().stream()
                    .flatMap(task -> task.failures().stream()
                            .map(failure -> "%s: %s".formatted(task.taskId(), failure.message())))
                    .collect(toImmutableList());
        }
    }
}
