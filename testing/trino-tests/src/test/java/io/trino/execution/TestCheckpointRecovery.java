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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.inject.Scopes;
import io.trino.Session;
import io.trino.execution.scheduler.CheckpointRegions;
import io.trino.execution.scheduler.CheckpointRegions.Region;
import io.trino.execution.v2.spill.TestingSpillObjectStore;
import io.trino.execution.v2.spill.TestingSpillObjectStore.Hold;
import io.trino.execution.v2.spill.TestingSpillObjectStore.Operation;
import io.trino.execution.v2.spill.TestingSpillPlugin;
import io.trino.plugin.iceberg.IcebergPlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.spi.ErrorType;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static io.airlift.configuration.ConfigBinder.configBinder;
import static io.trino.SystemSessionProperties.QUERY_CHECKPOINT_MAX_WRITE_RATIO;
import static io.trino.SystemSessionProperties.QUERY_CHECKPOINT_MIN_WORK;
import static io.trino.SystemSessionProperties.QUERY_CHECKPOINT_MODE;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.SystemSessionProperties.SCALE_WRITERS;
import static io.trino.SystemSessionProperties.SHARE_COMMON_FRAGMENTS;
import static io.trino.execution.FailureInjector.InjectedFailureType.TASK_FAILURE;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.nio.file.Files.createTempDirectory;
import static java.util.UUID.randomUUID;
import static java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/**
 * Runs queries with checkpoints, and loses tasks and workers while they run.
 */
@TestInstance(PER_CLASS)
@Timeout(300)
final class TestCheckpointRecovery
{
    private static final int WORKER_COUNT = 3;

    // Has three regions. The first joins and aggregates the orders and their lines, the second joins the customers and nations to the
    // result, and the root region finishes the last aggregation.
    @Language("SQL")
    private static final String QUERY =
            """
            SELECT nation.name, count(*), sum(CAST(customer.acctbal AS decimal(18, 2))), sum(customer_orders.quantity)
            FROM (
                SELECT orders.custkey, CAST(sum(lineitem.quantity) AS bigint) quantity
                FROM lineitem
                JOIN orders ON lineitem.orderkey = orders.orderkey
                GROUP BY orders.custkey
            ) customer_orders
            JOIN customer ON customer.custkey = customer_orders.custkey
            JOIN nation ON nation.nationkey = customer.nationkey
            GROUP BY nation.name
            """;

    // Both sides of the join read the same aggregation
    @Language("SQL")
    private static final String SELF_JOIN =
            """
            WITH t AS (SELECT suppkey, partkey, sum(linenumber) lines FROM lineitem GROUP BY suppkey, partkey)
            SELECT count(*), sum(a.lines), sum(b.lines)
            FROM t a JOIN t b ON a.suppkey = b.suppkey AND a.partkey = b.partkey + 1
            """;

    private static final int ROOT_REGION = 0;

    private final TestingSpillObjectStore store = new TestingSpillObjectStore(0);
    private DistributedQueryRunner queryRunner;
    private MaterializedResult expected;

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
                .addExtraProperty("spill.tier.enabled", "true")
                .addExtraProperty("exchange.max-error-duration", "5s")
                .addExtraProperty("query.remote-task.max-error-duration", "5s")
                .addExtraProperty("retry-initial-delay", "50ms")
                .setAdditionalModule(binder -> {
                    configBinder(binder).bindConfig(TestingFailureInjectionConfig.class);
                    newOptionalBinder(binder, FailureInjector.class).setBinding().to(TestingFailureInjector.class).in(Scopes.SINGLETON);
                })
                .addCoordinatorProperty("node-scheduler.include-coordinator", "false")
                .build();
        queryRunner.installPlugin(new TestingSpillPlugin(store));
        queryRunner.getServers().forEach(TestCheckpointRecovery::loadStore);
        queryRunner.installPlugin(new TpchPlugin());
        queryRunner.createCatalog("tpch", "tpch", ImmutableMap.of());
        queryRunner.installPlugin(new IcebergPlugin());
        queryRunner.createCatalog("iceberg", "iceberg", ImmutableMap.of(
                "iceberg.catalog.type", "TESTING_FILE_METASTORE",
                "hive.metastore.catalog.dir", "local:///",
                "fs.local.enabled", "true",
                "local.location", createTempDirectory(queryRunner.getCoordinator().getBaseDataDir(), "iceberg").toString()));
        // Every worker can read every split of these tables, unlike the splits of the TPC-H connector
        queryRunner.execute("CREATE SCHEMA iceberg.test");
        for (String table : ImmutableList.of("lineitem", "orders", "customer", "nation")) {
            queryRunner.execute("CREATE TABLE %s AS TABLE tpch.tiny.%s".formatted(table, table));
        }
        expected = queryRunner.execute(QUERY);
    }

    @AfterAll
    void tearDown()
    {
        queryRunner.close();
        queryRunner = null;
    }

    private static void loadStore(TestingTrinoServer server)
    {
        server.loadSpillObjectStore("testing", ImmutableMap.of());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDisabled(boolean v2Execution)
    {
        Set<String> objects = store.usedKeys();
        Execution execution = execute(
                Session.builder(checkpointSession(v2Execution))
                        .setSystemProperty(QUERY_CHECKPOINT_MODE, "OFF")
                        .build(),
                QUERY);
        assertThat(execution.regions().regions()).hasSize(1);
        assertEqualsIgnoreOrder(execution.result(), expected);
        assertThat(store.usedKeys()).isEqualTo(objects);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testTaskFailure(boolean v2Execution)
    {
        for (Execution execution : assertTaskFailures(checkpointSession(v2Execution), QUERY, 3)) {
            // no stage falls back to the other engine
            assertThat(execution.stages()).allSatisfy(stage -> assertThat(runsOnV2(stage)).isEqualTo(v2Execution));
        }
    }

    private static boolean runsOnV2(StageInfo stage)
    {
        return stage.stageStats().getOperatorSummaries().stream()
                .anyMatch(operator -> operator.getOperatorType().endsWith("OutputSink"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testSharedCheckpoint(boolean v2Execution)
    {
        Session session = Session.builder(checkpointSession(v2Execution))
                .setSystemProperty(SHARE_COMMON_FRAGMENTS, "true")
                .build();
        for (Execution execution : assertTaskFailures(session, SELF_JOIN, 4)) {
            assertThat(execution.stages())
                    .filteredOn(stage -> CheckpointRegions.writesCheckpoint(stage.plan()) && readerCount(stage, execution.stages()) == 2)
                    .hasSize(1);
        }
    }

    private static long readerCount(StageInfo stage, List<StageInfo> stages)
    {
        return stages.stream()
                .flatMap(reader -> reader.plan().getRemoteSourceNodes().stream())
                .filter(source -> source.getSourceFragmentIds().contains(stage.plan().getId()))
                .count();
    }

    /**
     * Runs a query without a failure, and then once with a failure of each of its stages. Only the region of the stage runs again.
     *
     * @return all executions
     */
    private List<Execution> assertTaskFailures(Session session, @Language("SQL") String sql, int regionCount)
    {
        MaterializedResult expected = queryRunner.execute(sql);
        int[] attempts = new int[regionCount];
        Arrays.fill(attempts, 1);
        Execution undisturbed = execute(session, sql);
        assertExecution(undisturbed, expected, attempts);
        assertCheckpointsDeleted(undisturbed);

        ImmutableList.Builder<Execution> executions = ImmutableList.builder();
        executions.add(undisturbed);
        // Every stage of the plan, except for the one that the coordinator reads from, sends its rows to another one
        for (StageInfo stage : undisturbed.stages()) {
            Execution execution = execute(withTaskFailure(session, stage), sql);
            int[] attemptsWithFailure = attempts.clone();
            attemptsWithFailure[undisturbed.regions().fragmentRegions().get(stage.plan().getId())] = 2;
            assertExecution(execution, expected, attemptsWithFailure);
            assertCheckpointsDeleted(execution);
            executions.add(execution);
        }
        return executions.build();
    }

    /**
     * Returns a session for one query, in which the first task of the stage fails.
     */
    private Session withTaskFailure(Session session, StageInfo stage)
    {
        String traceToken = "task failure " + randomUUID();
        queryRunner.injectTaskFailure(traceToken, stage.stageId().id(), 0, 0, TASK_FAILURE, Optional.of(ErrorType.INTERNAL_ERROR));
        return Session.builder(session)
                .setTraceToken(Optional.of(traceToken))
                .build();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testWorkerLostWhileCheckpointIsRead(boolean v2Execution)
            throws Exception
    {
        // The region in the middle reads the checkpoint below it. That checkpoint stays, and the region above has not started.
        Execution execution = executeAndKillWorker(v2Execution, Operation.READ, 1);
        assertExecution(execution, expected, 1, 2, 1);
        assertCheckpointsDeleted(execution);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testWorkerLostWhileCheckpointIsWritten(boolean v2Execution)
            throws Exception
    {
        // No task has stored its rows yet. Nobody knows what the lost worker still writes, so its objects stay until the storage
        // expires them.
        assertExecution(executeAndKillWorker(v2Execution, Operation.COMMIT, 0), expected, 1, 1, 2);
    }

    private Execution executeAndKillWorker(boolean v2Execution, Operation operation, int completedCalls)
            throws Exception
    {
        TestingTrinoServer worker = queryRunner.getServers().stream()
                .filter(server -> !server.isCoordinator())
                .findFirst()
                .orElseThrow();
        try (ExecutorService executor = newVirtualThreadPerTaskExecutor()) {
            Future<Execution> execution;
            try (Hold hold = store.holdAfter(operation, completedCalls)) {
                execution = executor.submit(() -> execute(checkpointSession(v2Execution), QUERY));
                hold.awaitReached();
                queryRunner.stopWorkerCommunication(worker);
            }
            queryRunner.killWorker(worker);
            return execution.get();
        }
        finally {
            queryRunner.addServers(1);
            loadStore(queryRunner.getServers().getLast());
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void testWrite(boolean v2Execution, boolean scaleWriters)
    {
        // No other checkpoint is small enough
        Session session = Session.builder(checkpointSession(v2Execution))
                .setSystemProperty(QUERY_CHECKPOINT_MAX_WRITE_RATIO, "0")
                .setSystemProperty(SCALE_WRITERS, Boolean.toString(scaleWriters))
                .build();
        String undisturbedTable = "undisturbed_%s_%s".formatted(v2Execution, scaleWriters);
        String disturbedTable = "disturbed_%s_%s".formatted(v2Execution, scaleWriters);
        String sql = "CREATE TABLE %s (nation, customers, balance, quantity) AS " + QUERY;
        Execution undisturbed = execute(session, sql.formatted(undisturbedTable));
        StageInfo writerStage = undisturbed.stages().stream()
                .filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(TableWriterNode.class).matches())
                .collect(onlyElement());
        // the writers share the checkpoint
        assertThat(writerStage.tasks()).allSatisfy(task -> assertThat(task.stats().processedInputPositions()).isPositive());
        Execution execution = execute(withTaskFailure(session, writerStage), sql.formatted(disturbedTable));

        // only the write runs again
        assertThat(execution.regions().regions()).hasSize(2);
        assertThat(execution.attempts(ROOT_REGION)).containsExactlyInAnyOrder(0, 1);
        assertThat(execution.attempts(1)).containsExactly(0);
        assertEqualsIgnoreOrder(queryRunner.execute("TABLE " + disturbedTable), expected);
        assertCheckpointsDeleted(execution);
    }

    /**
     * @param attempts the expected number of attempts for each region
     */
    private static void assertExecution(Execution execution, MaterializedResult expected, int... attempts)
    {
        assertEqualsIgnoreOrder(execution.result(), expected);
        assertThat(execution.regions().regions()).hasSize(attempts.length);
        // the keys of the stored rows are secret
        assertThat(execution.stages())
                .flatExtracting(StageInfo::tasks)
                .allSatisfy(task -> assertThat(task.outputBuffers().checkpointSegments()).isEmpty());
        for (int region = 0; region < attempts.length; region++) {
            assertThat(execution.attempts(region)).describedAs("attempts at region %s, failures: %s", region, execution.failures())
                    .isEqualTo(IntStream.range(0, attempts[region]).boxed().collect(toImmutableSet()));
        }
    }

    private void assertCheckpointsDeleted(Execution execution)
    {
        assertEventually(() -> assertThat(store.objects().keySet()).noneMatch(key -> key.contains(execution.queryInfo().getQueryId().toString())));
    }

    private Session checkpointSession(boolean v2Execution)
    {
        // The minimum is more than the largest scan, and less than the work of the first two regions
        return Session.builder(queryRunner.getDefaultSession())
                .setSystemProperty(RETRY_POLICY, "QUERY")
                .setSystemProperty(V2_EXECUTION_ENABLED, Boolean.toString(v2Execution))
                .setSystemProperty(QUERY_CHECKPOINT_MODE, "BALANCED")
                .setSystemProperty(QUERY_CHECKPOINT_MIN_WORK, "1.5MB")
                .setSystemProperty(QUERY_CHECKPOINT_MAX_WRITE_RATIO, "10")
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

    /**
     * Returns the attempts at a stage that had a task.
     */
    private static Set<Integer> attempts(StageInfo stage)
    {
        return stage.tasks().stream()
                .map(task -> task.taskStatus().taskId().attemptId())
                .collect(toImmutableSet());
    }

    private record Execution(MaterializedResult result, QueryInfo queryInfo)
    {
        List<StageInfo> stages()
        {
            return StagesInfo.getAllStages(queryInfo.getStages());
        }

        List<String> failures()
        {
            return stages().stream()
                    .flatMap(stage -> stage.tasks().stream())
                    .filter(task -> !task.taskStatus().failures().isEmpty())
                    .map(task -> "%s: %s".formatted(task.taskStatus().taskId(), task.taskStatus().failures().getFirst().message()))
                    .collect(toImmutableList());
        }

        CheckpointRegions regions()
        {
            return CheckpointRegions.create(stages().stream()
                    .map(StageInfo::plan)
                    .collect(toImmutableList()));
        }

        private List<StageInfo> stages(int regionId)
        {
            Region region = regions().regions().get(regionId);
            return stages().stream()
                    .filter(stage -> region.fragments().contains(stage.plan().getId()))
                    .collect(toImmutableList());
        }

        /**
         * Returns the attempts at each stage of a region that had a task.
         */
        Set<Integer> attempts(int regionId)
        {
            return stages(regionId).stream()
                    .flatMap(stage -> TestCheckpointRecovery.attempts(stage).stream())
                    .collect(toImmutableSet());
        }
    }
}
