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
package io.trino.tests.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.Uninterruptibles;
import com.google.inject.Scopes;
import io.airlift.http.client.HttpRequestFilter;
import io.airlift.http.client.Request;
import io.airlift.http.client.StaticBodyGenerator;
import io.trino.Session;
import io.trino.connector.CatalogServiceProvider;
import io.trino.execution.FailureInjector;
import io.trino.execution.QueryInfo;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.TestingFailureInjectionConfig;
import io.trino.execution.TestingFailureInjector;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PartitionFunction;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.spi.Page;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.tests.v2.ExecutionRoute.OperatorStep;
import io.trino.tests.v2.ExecutionRoute.TaskRoute;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.LongSummaryStatistics;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getLast;
import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static io.airlift.configuration.ConfigBinder.configBinder;
import static io.airlift.http.client.HttpClientBinder.httpClientBinder;
import static io.trino.SystemSessionProperties.EXCHANGE_COMPRESSION_CODEC;
import static io.trino.SystemSessionProperties.FORCE_SPILLING_JOIN;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_HOT_KEY_SALTING_ENABLED;
import static io.trino.SystemSessionProperties.JOIN_HOT_KEY_SALTING_MAX_BUILD_SIZE;
import static io.trino.SystemSessionProperties.JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY_PER_NODE;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.SystemSessionProperties.SHARE_COMMON_FRAGMENTS;
import static io.trino.SystemSessionProperties.SPILL_ENABLED;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.execution.FailureInjector.InjectedFailureType.TASK_FAILURE;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.spi.ErrorType.INTERNAL_ERROR;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/**
 * Joins whose probe side is dominated by a few keys return the same result with salting on and off, and salting
 * spreads the probe rows of these keys over the join tasks.
 */
@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
public class TestV2JoinHotKeySalting
        extends AbstractTestQueryFramework
{
    private static final int NODES = 4;
    private static final String PACE = "pace(orderkey)";

    // 2.4 million rows with a unique id. Four fifths of them have the hot key 7, and the others are spread over 4,000 keys.
    private static final String PROBE = probe("CASE WHEN partkey % 5 = 0 THEN partkey ELSE 7 END");
    private static final String BUILD = "(SELECT partkey k, size v FROM part)";
    private static final String HUNDRED_ROWS_BUILD = "(SELECT if(partkey <= 100, 7, partkey) k, partkey v FROM part)";
    private static final String BUILD_WITHOUT_HOT_KEY = "(SELECT partkey * 2 k, size v FROM part)";
    // A lost, repeated or wrongly paired row changes the count or a checksum
    private static final String SUMMARY = "SELECT count(*), checksum(p.id), checksum(b.v), checksum(p.id * 100000 + b.v) ";

    private final DelayedSaltedKeys delayedSaltedKeys = new DelayedSaltedKeys();
    private EngineParity parity;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        Path spillDirectory = Files.createTempDirectory("v2-salting-spill");
        Session session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema("sf0.1")
                .setSystemProperty(V2_EXECUTION_ENABLED, "true")
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .setSystemProperty(JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT, "0")
                .setSystemProperty(TASK_CONCURRENCY, "2")
                .build();
        DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(session)
                .setWorkerCount(NODES - 1)
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                // Hot keys are reported with the task status
                .addExtraProperty("task.status-refresh-max-wait", "50ms")
                .addExtraProperty("task.info.max-age", "1m")
                .addExtraProperty("spiller-spill-path", spillDirectory.toString())
                .addExtraProperty("spiller-max-used-space-threshold", "1.0")
                // Spill whenever a session enables it
                .addExtraProperty("memory-revoking-threshold", "0.0")
                .addExtraProperty("memory-revoking-target", "0.0")
                .addExtraProperty("retry-initial-delay", "0s")
                .setAdditionalModule(binder -> {
                    configBinder(binder).bindConfig(TestingFailureInjectionConfig.class);
                    newOptionalBinder(binder, FailureInjector.class).setBinding().to(TestingFailureInjector.class).in(Scopes.SINGLETON);
                    httpClientBinder(binder).bindGlobalFilter(delayedSaltedKeys);
                })
                .build();
        try {
            queryRunner.installPlugin(new TpchPlugin());
            // One split on each node, so that every probe task runs at the pace of one driver
            queryRunner.createCatalog("tpch", "tpch", ImmutableMap.of("tpch.splits-per-node", "1", "tpch.partitioning-enabled", "false"));
            queryRunner.addFunctions(InternalFunctionBundle.builder().scalars(PaceFunction.class).scalars(JoinPartitionFunction.class).build());
            parity = new EngineParity(queryRunner, session, Optional.of(spillDirectory));
            return queryRunner;
        }
        catch (Exception e) {
            queryRunner.close();
            throw e;
        }
    }

    @ParameterizedTest
    @MethodSource("saltedCases")
    public void testSalted(Case testCase)
    {
        assertSalted(testCase);
    }

    public static List<Case> saltedCases()
    {
        String nullProbe = probe("CASE WHEN partkey % 5 = 0 THEN partkey END");
        String varcharBuild = "(SELECT if(partkey <= 100, 7, partkey % 100) k, if(partkey <= 100, 'hot', CAST(partkey AS varchar)) s, partkey v FROM part)";
        return ImmutableList.of(
                new Case("inner", SUMMARY + "FROM " + PROBE + " p JOIN " + BUILD + " b ON p.k = b.k"),
                new Case("inner_hundred_build_rows", SUMMARY + "FROM " + PROBE + " p JOIN " + HUNDRED_ROWS_BUILD + " b ON p.k = b.k"),
                new Case("inner_no_build_rows", SUMMARY + "FROM " + PROBE + " p JOIN " + BUILD_WITHOUT_HOT_KEY + " b ON p.k = b.k"),
                new Case("left_no_build_rows", SUMMARY + "FROM " + PROBE + " p LEFT JOIN " + BUILD_WITHOUT_HOT_KEY + " b ON p.k = b.k"),
                new Case("left_null_key", SUMMARY + "FROM " + nullProbe + " p LEFT JOIN (SELECT if(partkey % 7 = 0, NULL, partkey) k, size v FROM part) b ON p.k = b.k"),
                // The join tasks without build rows still read their probe side
                new Case("left_one_build_row", SUMMARY + "FROM " + PROBE + " p LEFT JOIN (SELECT partkey k, size v FROM part WHERE partkey % 20000 = 7) b ON p.k = b.k"),
                new Case("left_with_filter", SUMMARY + "FROM " + PROBE + " p LEFT JOIN " + HUNDRED_ROWS_BUILD + " b ON p.k = b.k AND (p.id + b.v) % 50 < 10"),
                new Case("inner_two_columns", SUMMARY + "FROM " + probe("CASE WHEN partkey % 5 = 0 THEN partkey % 100 ELSE 7 END", "CASE WHEN partkey % 5 = 0 THEN CAST(partkey AS varchar) ELSE 'hot' END") +
                        " p JOIN " + varcharBuild + " b ON p.k = b.k AND p.s = b.s"),
                // Keys 7 and 11 have the same home
                new Case("inner_two_hot_keys", SUMMARY + "FROM " + probe("CASE partkey % 5 WHEN 0 THEN partkey WHEN 1 THEN 11 WHEN 2 THEN 11 ELSE 7 END") + " p JOIN " + BUILD + " b ON p.k = b.k"),
                new Case("in", "SELECT count(*), checksum(id) FROM " + PROBE + " WHERE k IN (SELECT partkey FROM part)"),
                // The same time in another zone is the same key
                new Case("in_timestamp_with_time_zone", "SELECT x, count(*), checksum(id) FROM (SELECT id, at_timezone(from_unixtime(k), if(id % 20 < 10, 'UTC', 'Asia/Tokyo')) IN (SELECT from_unixtime(partkey) FROM part WHERE partkey % 10 > 0) x FROM " + PROBE + ") GROUP BY x"),
                new Case("in_no_build_rows", "SELECT count(*), checksum(id) FROM " + PROBE + " WHERE k IN (SELECT partkey * 2 FROM part)"),
                new Case("not_in", "SELECT count(*), checksum(id) FROM " + PROBE + " WHERE k NOT IN (SELECT partkey FROM part WHERE partkey % 10 > 0)"),
                // False for a key in the list, and unknown for any other
                new Case("not_in_with_null", "SELECT x, count(*), checksum(id) FROM (SELECT id, k NOT IN (SELECT if(partkey % 10 = 0, NULL, partkey) FROM part) x FROM " + PROBE + ") GROUP BY x"),
                new Case("not_in_with_null_no_build_rows", "SELECT x, count(*), checksum(id) FROM (SELECT id, k NOT IN (SELECT nullif(partkey, 7) FROM part) x FROM " + PROBE + ") GROUP BY x"));
    }

    @ParameterizedTest
    @MethodSource("unsaltedCases")
    public void testUnsalted(Case testCase)
    {
        Session session = withProperties(testCase, true);
        Outcome outcome = run(session, testCase.sql());
        assertEqualsIgnoreOrder(outcome.result().result(), runWithoutSalting(testCase).result().result());
        assertThat(largestShare(outcome)).isGreaterThan(0.75);
    }

    public static List<Case> unsaltedCases()
    {
        return ImmutableList.of(
                // The aggregation relies on each key being in one task
                new Case("aggregation_on_join_key", "SELECT count(*), sum(c), checksum(k), checksum(s) FROM (SELECT p.k, count(*) c, sum(p.id + b.v) s FROM " + PROBE + " p JOIN " + BUILD + " b ON p.k = b.k GROUP BY p.k)"),
                // The join reads the union through two remote sources, which salting does not support
                new Case("inner_union_probe", SUMMARY + "FROM (SELECT * FROM " + PROBE + " WHERE id % 3 = 0 UNION ALL SELECT * FROM " + PROBE + " WHERE id % 3 <> 0) p JOIN " + BUILD + " b ON p.k = b.k"),
                new Case("large_key", SUMMARY + "FROM " + PROBE + " p JOIN " + HUNDRED_ROWS_BUILD + " b ON p.k = b.k", ImmutableMap.of(JOIN_HOT_KEY_SALTING_MAX_BUILD_SIZE, "1kB")));
    }

    @Test
    public void testSharedProbeSource()
    {
        // The window function needs all rows of a key in one task
        String sql =
                """
                WITH p AS (SELECT CASE WHEN partkey % 5 = 0 THEN partkey ELSE 7 END k, slow_order(orderkey) * 10 + linenumber id FROM lineitem)
                SELECT 'join', count(*), checksum(p.id), checksum(b.v) FROM p JOIN %s b ON p.k = b.k
                UNION ALL
                SELECT 'window', count(*), checksum(id), checksum(c) FROM (SELECT id, count(*) OVER (PARTITION BY k) c FROM p)
                """.replace("%s", BUILD);
        Outcome outcome = run(withProperties(new Case("shared_probe", sql, ImmutableMap.of(SHARE_COMMON_FRAGMENTS, "true")), true), sql);
        QueryInfo queryInfo = getDistributedQueryRunner().getCoordinator().getQueryManager().getFullQueryInfo(outcome.result().queryId());
        List<PlanFragmentId> sources = queryInfo.getStages().orElseThrow().getStages().stream()
                .flatMap(stage -> stage.plan().getRemoteSourceNodes().stream())
                .flatMap(source -> source.getSourceFragmentIds().stream())
                .collect(toImmutableList());
        assertThat(sources).describedAs("sources of all exchanges").hasSizeGreaterThan(ImmutableSet.copyOf(sources).size());
        assertEqualsIgnoreOrder(outcome.result().result(), runWithoutSalting(new Case("separate_probes", sql)).result().result());
        assertThat(largestShare(outcome)).isGreaterThan(0.75);
    }

    /**
     * The join tasks without build rows stop reading their probe side. Whether one of them takes the key first
     * depends on timing, so only the result matters.
     */
    @Test
    public void testInnerJoinWithOneBuildRow()
    {
        Case testCase = new Case("one_build_row", SUMMARY + "FROM " + PROBE + " p JOIN (SELECT partkey k, size v FROM part WHERE partkey % 20000 = 7) b ON p.k = b.k");
        assertEqualsIgnoreOrder(run(withProperties(testCase, true), testCase.sql()).result().result(), runWithoutSalting(testCase).result().result());
    }

    /**
     * A user can see the task info of a worker in the web UI, but not the task status.
     */
    @Test
    public void testTaskInfoHasNoHotKeys()
    {
        Outcome outcome = run(withProperties(new Case("task_info", ""), true), SUMMARY + "FROM " + PROBE + " p JOIN " + BUILD + " b ON p.k = b.k");
        int reports = 0;
        for (TestingTrinoServer server : getDistributedQueryRunner().getServers()) {
            for (TaskInfo taskInfo : server.getTaskManager().getAllTaskInfo()) {
                TaskId taskId = taskInfo.taskStatus().taskId();
                if (taskId.queryId().equals(outcome.result().queryId())) {
                    assertThat(taskInfo.taskStatus().outputSkew()).isEmpty();
                    if (server.getTaskManager().getTaskStatus(taskId).outputSkew().isPresent()) {
                        reports++;
                    }
                }
            }
        }
        assertThat(reports).describedAs("probe tasks with a report").isEqualTo(NODES);
    }

    @Test
    public void testSpilledBuild()
    {
        // The home task of the hot key has only its four rows, and the other tasks have builds too large for memory.
        // With more rows, a slow home task would fall behind, and the probe rows waiting for it cannot spill.
        Case testCase = new Case(
                "spilled_build",
                "SELECT count(*), checksum(p.id), checksum(b.v), checksum(b.c) FROM " + PROBE + " p JOIN (" +
                        "SELECT partkey k, suppkey v, comment || comment || comment || comment || comment || comment || comment || comment c FROM partsupp " +
                        "WHERE partkey = 7 OR join_partition(partkey) <> join_partition(7)) b ON p.k = b.k");
        Session session = Session.builder(withProperties(testCase, true))
                .setSystemProperty(SPILL_ENABLED, "true")
                .setSystemProperty(FORCE_SPILLING_JOIN, "true")
                .setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, "20MB")
                // Compression makes pages in flight smaller. Exchange buffers count against the limit and cannot spill.
                .setSystemProperty(EXCHANGE_COMPRESSION_CODEC, "LZ4")
                .build();
        Outcome outcome = run(session, testCase.sql());
        assertEqualsIgnoreOrder(outcome.result().result(), runWithoutSalting(testCase).result().result());

        // Each task gets about 5% of the rows with other keys, so one with many more joins rows of the hot key.
        // The home task always does, and it spills only when the rows waiting for it fill the memory of its node.
        long home = JoinPartitionFunction.joinPartition(7);
        List<Long> probeRows = probeRows(outcome);
        long allRows = probeRows.stream().mapToLong(Long::longValue).sum();
        List<Long> spilledRuns = outcome.joinTasks().stream()
                .map(task -> spilledRuns(outcome, task.taskId()))
                .collect(toImmutableList());
        assertThat(IntStream.range(0, NODES)
                .filter(task -> outcome.joinTasks().get(task).taskId().partitionId() != home)
                .filter(task -> spilledRuns.get(task) > 0 && probeRows.get(task) > allRows * 0.10)
                .count())
                .describedAs("probe rows of the join tasks: %s, runs they spilled: %s", probeRows, spilledRuns)
                .isEqualTo(NODES - 1);
    }

    private long spilledRuns(Outcome outcome, TaskId taskId)
    {
        QueryInfo queryInfo = getDistributedQueryRunner().getCoordinator().getQueryManager().getFullQueryInfo(outcome.result().queryId());
        return queryInfo.getStages().orElseThrow().getStages().stream()
                .flatMap(stage -> stage.tasks().stream())
                .filter(task -> task.taskStatus().taskId().equals(taskId))
                .flatMap(task -> task.stats().pipelines().stream())
                .flatMap(pipeline -> pipeline.getOperatorSummaries().stream())
                .map(operator -> operator.getMetrics().getMetrics().get("Spill runs written"))
                .filter(LongCount.class::isInstance)
                .mapToLong(count -> ((LongCount) count).getTotal())
                .sum();
    }

    @Test
    public void testSaltedKeysReachProbeTasksAtDifferentTimes()
    {
        delayedSaltedKeys.start();
        try {
            assertSalted(new Case("left_delayed", SUMMARY + "FROM " + PROBE + " p LEFT JOIN " + BUILD + " b ON p.k = b.k"));
        }
        finally {
            delayedSaltedKeys.stop();
        }
        assertThat(delayedSaltedKeys.delayedTasks()).hasSize(NODES / 2);
    }

    @Test
    public void testProbeTasksOnStock()
    {
        // V2 declines to unnest the output of a full join
        String probe = "(SELECT CASE WHEN partkey % 5 = 0 THEN partkey ELSE 7 END k, " + PACE + " * 100 + linenumber * 10 + copy id " +
                "FROM lineitem FULL JOIN (SELECT partkey other FROM part WHERE partkey % 2 = 0) ON partkey = other CROSS JOIN UNNEST(sequence(1, 4)) t(copy))";
        Case testCase = new Case("stock_probe", SUMMARY + "FROM " + probe + " p JOIN " + BUILD + " b ON p.k = b.k", ImmutableMap.of(TASK_CONCURRENCY, "1"));
        Outcome outcome = assertSalted(testCase);
        assertThat(outcome.route().tasks().stream().filter(task -> task.engine().equals(Optional.of("stock")))).hasSize(NODES);
        assertThat(outcome.joinTasks()).allMatch(task -> task.engine().equals(Optional.of("v2")));
    }

    @Test
    public void testQueryRetry()
    {
        String traceToken = "salting_query_retry";
        getDistributedQueryRunner().injectTaskFailure(traceToken, 1, 0, 0, TASK_FAILURE, Optional.of(INTERNAL_ERROR));
        Case testCase = new Case("query_retry", SUMMARY + "FROM " + PROBE + " p JOIN " + BUILD + " b ON p.k = b.k");
        Session session = Session.builder(withProperties(testCase, true))
                .setSystemProperty(RETRY_POLICY, "QUERY")
                .setTraceToken(Optional.of(traceToken))
                .build();
        Outcome outcome = run(session, testCase.sql());
        assertThat(outcome.joinTasks().getFirst().taskId().attemptId()).isEqualTo(1);
        assertSpread(outcome);
        assertEqualsIgnoreOrder(outcome.result().result(), runWithoutSalting(testCase).result().result());
    }

    private Outcome assertSalted(Case testCase)
    {
        Outcome salted = run(withProperties(testCase, true), testCase.sql());
        Outcome unsalted = runWithoutSalting(testCase);
        assertEqualsIgnoreOrder(salted.result().result(), unsalted.result().result());
        assertThat(largestShare(unsalted)).isGreaterThan(0.75);
        assertSpread(salted);
        return salted;
    }

    private static void assertSpread(Outcome outcome)
    {
        assertThat(largestShare(outcome))
                .describedAs("probe rows of the join tasks: %s", probeRows(outcome))
                .isLessThan(0.45);
    }

    private Outcome runWithoutSalting(Case testCase)
    {
        // Pacing the probe is of no use without salting
        return run(withProperties(testCase, false), testCase.sql().replace(PACE, "orderkey"));
    }

    private Session withProperties(Case testCase, boolean salting)
    {
        Session.SessionBuilder session = Session.builder(getSession())
                .setSystemProperty(JOIN_HOT_KEY_SALTING_ENABLED, String.valueOf(salting));
        testCase.sessionProperties().forEach(session::setSystemProperty);
        return session.build();
    }

    private Outcome run(Session session, String sql)
    {
        MaterializedResultWithPlan result = getDistributedQueryRunner().executeWithPlan(session, sql);
        ExecutionRoute route = parity.settle(result.queryId());
        List<TaskRoute> joinTasks = route.tasks().stream()
                .filter(task -> !probeOperators(task).isEmpty())
                .collect(toImmutableList());
        // Only the last attempt of a query read all rows
        int lastAttempt = joinTasks.stream().mapToInt(task -> task.taskId().attemptId()).max().orElseThrow();
        joinTasks = joinTasks.stream()
                .filter(task -> task.taskId().attemptId() == lastAttempt)
                .collect(toImmutableList());
        assertThat(joinTasks).hasSize(NODES);
        return new Outcome(result, route, joinTasks);
    }

    private static List<OperatorStep> probeOperators(TaskRoute task)
    {
        return task.pipelines().stream()
                .flatMap(pipeline -> pipeline.operators().stream())
                .filter(operator -> operator.operatorType().equals("HashJoinOperator") || operator.operatorType().equals("HashSemiJoinOperator"))
                .collect(toImmutableList());
    }

    private static List<Long> probeRows(Outcome outcome)
    {
        return outcome.joinTasks().stream()
                .map(task -> probeOperators(task).stream().mapToLong(OperatorStep::inputPositions).sum())
                .collect(toImmutableList());
    }

    private static double largestShare(Outcome outcome)
    {
        LongSummaryStatistics rows = probeRows(outcome).stream()
                .mapToLong(Long::longValue)
                .summaryStatistics();
        return (double) rows.getMax() / rows.getSum();
    }

    private static String probe(String key)
    {
        return probe(key, "0");
    }

    private static String probe(String key, String secondKey)
    {
        return "(SELECT " + key + " k, " + secondKey + " s, " + PACE + " * 100 + linenumber * 10 + copy id FROM lineitem CROSS JOIN UNNEST(sequence(1, 4)) t(copy))";
    }

    public record Case(String name, String sql, Map<String, String> sessionProperties)
    {
        public Case
        {
            requireNonNull(name, "name is null");
            requireNonNull(sql, "sql is null");
            sessionProperties = ImmutableMap.copyOf(sessionProperties);
        }

        public Case(String name, String sql)
        {
            this(name, sql, ImmutableMap.of());
        }

        @Override
        public String toString()
        {
            return name;
        }
    }

    private record Outcome(MaterializedResultWithPlan result, ExecutionRoute route, List<TaskRoute> joinTasks) {}

    /**
     * Slows a scan down, so that a hot key is found and salted long before the scan ends.
     */
    public static final class PaceFunction
    {
        private PaceFunction() {}

        @ScalarFunction(value = "pace", deterministic = false)
        @SqlType(StandardTypes.BIGINT)
        public static long pace(@SqlType(StandardTypes.BIGINT) long orderKey)
        {
            // One order in 320
            if (orderKey % 1280 == 1) {
                Uninterruptibles.sleepUninterruptibly(1, MILLISECONDS);
            }
            return orderKey;
        }

        // Only deterministic fragments are shared
        @ScalarFunction("slow_order")
        @SqlType(StandardTypes.BIGINT)
        public static long slowOrder(@SqlType(StandardTypes.BIGINT) long orderKey)
        {
            return pace(orderKey);
        }
    }

    /**
     * The partition of a join that has a key, when every node has one of the join's tasks.
     */
    public static final class JoinPartitionFunction
    {
        private static final PartitionFunction FUNCTION = new PartitionFunctionProvider(new NullSafeHashCompiler(new TypeOperators()), CatalogServiceProvider.fail())
                .getPartitionFunction(testSessionBuilder().build(), FIXED_HASH_DISTRIBUTION, ImmutableList.of(BIGINT), IntStream.range(0, NODES).toArray());

        private JoinPartitionFunction() {}

        @ScalarFunction("join_partition")
        @SqlType(StandardTypes.BIGINT)
        public static long joinPartition(@SqlType(StandardTypes.BIGINT) long key)
        {
            return FUNCTION.getPartition(new Page(writeNativeValue(BIGINT, key)), 0);
        }
    }

    /**
     * Delays the task updates with salted keys for half of the tasks.
     */
    private static final class DelayedSaltedKeys
            implements HttpRequestFilter
    {
        private final Set<TaskId> delayedTasks = ConcurrentHashMap.newKeySet();
        private volatile boolean active;

        public void start()
        {
            active = true;
        }

        public void stop()
        {
            active = false;
        }

        public Set<TaskId> delayedTasks()
        {
            return delayedTasks;
        }

        @Override
        public Request filterRequest(Request request)
        {
            if (active && request.getBodyGenerator() instanceof StaticBodyGenerator body && new String(body.getBody(), UTF_8).contains("\"saltedKeys\":{")) {
                TaskId taskId = TaskId.valueOf(getLast(ImmutableList.copyOf(request.getUri().getPath().split("/"))));
                if (taskId.partitionId() % 2 == 1) {
                    delayedTasks.add(taskId);
                    Uninterruptibles.sleepUninterruptibly(500, MILLISECONDS);
                }
            }
            return request;
        }
    }
}
