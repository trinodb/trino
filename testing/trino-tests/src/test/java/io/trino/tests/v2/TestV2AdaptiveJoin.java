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

import com.google.common.collect.ImmutableMap;
import io.airlift.units.Duration;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.dispatcher.DispatchManager;
import io.trino.execution.Input;
import io.trino.execution.QueryInfo;
import io.trino.execution.StageInfo;
import io.trino.operator.OperatorStats;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.blackhole.BlackHolePlugin;
import io.trino.plugin.memory.MemoryPlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.server.BasicQueryInfo;
import io.trino.server.DynamicFilterService.DynamicFiltersStats;
import io.trino.spi.QueryId;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.WriterScalingOptions;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.DistributionType;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.SystemSessionProperties.ENABLE_STATS_CALCULATOR;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_MAX_BROADCAST_TABLE_SIZE;
import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY_PER_NODE;
import static io.trino.SystemSessionProperties.SPILL_ENABLED;
import static io.trino.execution.QueryState.RUNNING;
import static io.trino.execution.v2.V2SessionProperties.V2_ADAPTIVE_JOIN_BROADCAST_PROMOTION_MAX_SIZE;
import static io.trino.execution.v2.V2SessionProperties.V2_ADAPTIVE_JOIN_ENABLED;
import static io.trino.spi.StandardErrorCode.DIVISION_BY_ZERO;
import static io.trino.spi.StandardErrorCode.USER_CANCELED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.tracing.TrinoAttributes.ADAPTIVE_JOIN;
import static java.util.Comparator.comparing;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/**
 * Runs joins whose build side turns out larger or smaller than planned, and checks that each returns the rows of the
 * planned join, runs with the distribution the real size calls for, and leaves nothing behind.
 */
@Execution(SAME_THREAD)
@Timeout(300)
public class TestV2AdaptiveJoin
        extends AbstractTestQueryFramework
{
    private static final Duration SETTLE = new Duration(60, SECONDS);

    // Each reads a build side with the columns key and value
    private static final Map<String, String> JOINS = ImmutableMap.<String, String>builder()
            .put("inner", "SELECT o.orderpriority, count(*), sum(o.custkey), sum(b.value) FROM orders o JOIN (%s) b ON o.orderkey = b.key GROUP BY o.orderpriority")
            .put("left", "SELECT o.orderpriority, count(*), sum(o.custkey), sum(b.value) FROM orders o LEFT JOIN (%s) b ON o.orderkey = b.key GROUP BY o.orderpriority")
            .put("semi with null probe keys", "SELECT orderpriority, matched, count(*), sum(custkey) FROM (SELECT orderpriority, custkey, IF(orderkey %% 5 = 0, NULL, orderkey) IN (SELECT key FROM (%s)) matched FROM orders) GROUP BY orderpriority, matched")
            .put("broadcast join in the probe", "SELECT o.name, count(*), sum(o.custkey), sum(b.value) FROM (SELECT * FROM orders CROSS JOIN region) o JOIN (%s) b ON o.orderkey = b.key GROUP BY o.name")
            // Fewer rows than most joins produce, so the join is stopped early
            .put("limit above", "SELECT count(orderpriority), count(custkey), count(value) FROM (SELECT o.orderpriority, o.custkey, b.value FROM orders o JOIN (%s) b ON o.orderkey = b.key LIMIT 10)")
            .put("join above", "SELECT c.mktsegment, count(*), sum(o.custkey), sum(b.value) FROM orders o JOIN (%s) b ON o.orderkey = b.key JOIN customer c ON o.custkey = c.custkey GROUP BY c.mktsegment")
            .buildOrThrow();

    // The optimizer takes the dates for independent and expects a small part of these rows
    private static final String UNDERESTIMATED = "shipdate > DATE '1996-06-01' AND commitdate > DATE '1996-06-01' AND receiptdate > DATE '1996-06-01'";
    private static final String SMALL = "orderkey % 50 = 0";
    // The same dates, which no row has together
    private static final String UNDERESTIMATED_EMPTY = "shipdate > DATE '1996-06-01' AND commitdate < DATE '1994-06-01' AND receiptdate < DATE '1994-06-01'";
    private static final String EMPTY = "orderkey % 2 = 5";

    private static final String SOME_NULL_KEYS = "IF(linenumber = 2, NULL, orderkey)";
    private static final String ONLY_NULL_KEYS = "IF(linenumber > 0, NULL, orderkey)";

    private static final Map<String, String> UNDERESTIMATED_BUILDS = ImmutableMap.of(
            "no null keys", build("orderkey", UNDERESTIMATED),
            "some null keys", build(SOME_NULL_KEYS, UNDERESTIMATED),
            "only null keys", build(ONLY_NULL_KEYS, UNDERESTIMATED),
            "empty", build("orderkey", UNDERESTIMATED_EMPTY));

    private static final Map<String, String> UNESTIMATED_BUILDS = ImmutableMap.<String, String>builder()
            .put("no null keys", build("orderkey", SMALL))
            .put("some null keys", build(SOME_NULL_KEYS, SMALL))
            .put("only null keys", build(ONLY_NULL_KEYS, SMALL))
            .put("empty", build("orderkey", EMPTY))
            .put("without splits", "TABLE memory.default.empty")
            .put("aggregated", "SELECT max(orderkey) key, count(*) value FROM lineitem GROUP BY suppkey")
            .put("large", build("orderkey", UNDERESTIMATED))
            .buildOrThrow();

    private static final Session SESSION = testSessionBuilder()
            .setCatalog("tpch")
            .setSchema("tiny")
            // The query runner partitions every join by default, which leaves nothing to choose
            .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "AUTOMATIC")
            .build();

    private Path spillDirectory;
    private EngineParity parity;
    private ExecutorService executor;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        spillDirectory = Files.createTempDirectory("v2-adaptive-join-spill");
        DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(SESSION)
                .setWorkerCount(2)
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                .addExtraProperty("experimental.v2-adaptive-join-enabled", "true")
                // Cleanup checks read every task's final state, which the default purges after 10 seconds
                .addExtraProperty("task.info.max-age", "5m")
                // Without spill, a task keeps this much of its memory limit free of undecided output
                .addExtraProperty("driver.max-page-partitioning-buffer-size", "2MB")
                .addExtraProperty("sink.max-buffer-size", "2MB")
                .addExtraProperty("spiller-spill-path", spillDirectory.toString())
                .addExtraProperty("spiller-max-used-space-threshold", "1.0")
                .build();
        try {
            queryRunner.installPlugin(new TpchPlugin());
            // A join of bucketed tables does not adapt
            queryRunner.createCatalog("tpch", "tpch", ImmutableMap.of("tpch.partitioning-enabled", "false"));
            queryRunner.installPlugin(new MemoryPlugin());
            queryRunner.createCatalog("memory", "memory");
            queryRunner.installPlugin(new BlackHolePlugin());
            queryRunner.createCatalog("blackhole", "blackhole");
            queryRunner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                    .withGetColumns(_ -> List.of(new ColumnMetadata("custkey", BIGINT), new ColumnMetadata("value", INTEGER)))
                    .withWriterScalingOptions(WriterScalingOptions.ENABLED)
                    .build()));
            queryRunner.createCatalog("mock", "mock");
            queryRunner.execute("CREATE TABLE memory.default.orders AS SELECT * FROM orders");
            queryRunner.execute("CREATE TABLE memory.default.empty (key bigint, value bigint)");
            // Reads for minutes, so a join with this build side stays undecided
            queryRunner.execute("CREATE TABLE blackhole.default.slow (key bigint, value bigint) WITH (split_count = 6, pages_per_split = 1000, rows_per_page = 10, page_processing_delay = '1s')");
            return queryRunner;
        }
        catch (Exception e) {
            queryRunner.close();
            throw e;
        }
    }

    @BeforeAll
    public void setUp()
    {
        parity = new EngineParity(getDistributedQueryRunner(), getSession(), Optional.of(spillDirectory));
        executor = newCachedThreadPool(daemonThreadsNamed("v2-adaptive-join-%s"));
    }

    @AfterAll
    public void tearDown()
    {
        if (executor != null) {
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @CsvSource({
            "inner,                       no null keys,   PARTITIONED",
            "inner,                       empty,          REPLICATED",
            "left,                        some null keys, PARTITIONED",
            "left,                        empty,          REPLICATED",
            "semi with null probe keys,   no null keys,   PARTITIONED",
            "semi with null probe keys,   some null keys, PARTITIONED",
            "semi with null probe keys,   only null keys, PARTITIONED",
            "semi with null probe keys,   empty,          REPLICATED",
            "broadcast join in the probe, no null keys,   PARTITIONED",
            "limit above,                 no null keys,   PARTITIONED",
            "join above,                  no null keys,   PARTITIONED",
    })
    void testBroadcastFallsBackToPartitioned(String join, String build, DistributionType chosen)
    {
        assertAdaptive(join + ", " + build, plannedBroadcast(), JOINS.get(join).formatted(UNDERESTIMATED_BUILDS.get(build)), REPLICATED, chosen);
    }

    @ParameterizedTest
    @CsvSource({
            "inner,                       empty,          REPLICATED",
            "inner,                       without splits, REPLICATED",
            "inner,                       aggregated,     REPLICATED",
            "inner,                       large,          PARTITIONED",
            "left,                        some null keys, REPLICATED",
            "left,                        empty,          REPLICATED",
            "semi with null probe keys,   no null keys,   REPLICATED",
            "semi with null probe keys,   some null keys, REPLICATED",
            "semi with null probe keys,   only null keys, REPLICATED",
            "semi with null probe keys,   empty,          REPLICATED",
            "broadcast join in the probe, no null keys,   REPLICATED",
            "limit above,                 no null keys,   REPLICATED",
            "join above,                  no null keys,   REPLICATED",
    })
    void testPartitionedBecomesBroadcast(String join, String build, DistributionType chosen)
    {
        assertAdaptive(join + ", " + build, plannedPartitioned("80kB"), JOINS.get(join).formatted(UNESTIMATED_BUILDS.get(build)), PARTITIONED, chosen);
    }

    private static String build(String key, String predicate)
    {
        return "SELECT %s key, linenumber value FROM lineitem WHERE %s".formatted(key, predicate);
    }

    @Test
    void testDynamicFilters()
    {
        // The scan of this connector waits for its dynamic filter
        String sql = "SELECT o.orderpriority, count(*), sum(b.value) FROM memory.default.orders o JOIN (%s) b ON o.orderkey = b.key GROUP BY o.orderpriority"
                .formatted(build("orderkey", "orderkey % 500 = 0"));
        ImmutableMap.of("80kB", REPLICATED, "100B", PARTITIONED).forEach((broadcastLimit, distribution) -> {
            QueryInfo info = assertAdaptive("dynamic filter", plannedPartitioned(broadcastLimit), sql, PARTITIONED, distribution);
            DynamicFiltersStats filters = info.getQueryStats().getDynamicFiltersStats();
            assertThat(filters.getTotalDynamicFilters()).isEqualTo(1);
            assertThat(filters.getDynamicFiltersCompleted()).isEqualTo(1);
            assertThat(filters.getReplicatedDynamicFilters()).isEqualTo(distribution == REPLICATED ? 1 : 0);
            // The probe reads 15,000 orders, and the filter keeps those with one of the 30 build keys
            assertThat(info.getQueryStats().getOperatorSummaries().stream()
                    .filter(operator -> operator.getOperatorType().equals("HashJoinOperator"))
                    .mapToLong(OperatorStats::getInputPositions)
                    .sum()).isEqualTo(30);
        });
    }

    @Test
    void testDynamicFiltersAfterFallback()
    {
        // A filter of these few keys lists each of them, so one with only the keys of one task would lose rows.
        // The other join is always a broadcast, and its filter completes with the first task.
        String sql =
                """
                SELECT o.orderpriority, count(*), sum(b.value)
                FROM memory.default.orders o
                JOIN (%s) b ON o.orderkey = b.key
                JOIN (SELECT custkey FROM customer WHERE mktsegment <> 'BUILDING') c ON o.custkey = c.custkey
                GROUP BY o.orderpriority
                """.formatted(build("orderkey % 100", UNDERESTIMATED));
        DynamicFiltersStats filters = assertAdaptive("two dynamic filters", plannedBroadcast(), sql, REPLICATED, PARTITIONED).getQueryStats().getDynamicFiltersStats();
        assertThat(filters.getTotalDynamicFilters()).isEqualTo(2);
        assertThat(filters.getDynamicFiltersCompleted()).isEqualTo(2);
        assertThat(filters.getReplicatedDynamicFilters()).isEqualTo(1);
    }

    @Test
    void testScaledWriters()
    {
        // The writer stage ends once the stage below it does, which is not the join stage it was created with
        String sql = "INSERT INTO mock.default.target SELECT o.custkey, b.value FROM orders o JOIN (%s) b ON o.orderkey = b.key".formatted(build("orderkey", SMALL));
        QueryInfo info = assertAdaptive("scaled writers", plannedPartitioned("80kB"), sql, PARTITIONED, REPLICATED);
        assertThat(info.getStages().orElseThrow().getStages().stream().map(stage -> stage.plan().getPartitioning()).toList())
                .contains(SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION);
    }

    @Test
    void testExplainAnalyze()
    {
        String sql = "EXPLAIN ANALYZE " + JOINS.get("inner").formatted(build("orderkey", SMALL));
        assertThat((String) computeActual(plannedPartitioned("80kB"), sql).getOnlyValue()).contains("Distribution: REPLICATED").doesNotContain("Distribution: PARTITIONED");
        assertThat((String) computeActual(plannedPartitioned("100B"), sql).getOnlyValue()).contains("Distribution: PARTITIONED").doesNotContain("Distribution: REPLICATED");
    }

    @Test
    void testMemoryLimit()
    {
        // One row becomes a build side that is larger than the memory limit of the node that reads it
        String build =
                """
                SELECT key, rpad(CAST(copy AS varchar), 60, 'x') value
                FROM region CROSS JOIN UNNEST(sequence(1, 10000)) k(key) CROSS JOIN UNNEST(sequence(1, 30)) c(copy)
                WHERE regionkey = 1
                """;
        String sql = "SELECT o.orderpriority, count(*), sum(length(b.value)) FROM orders o JOIN (%s) b ON o.orderkey = b.key GROUP BY o.orderpriority".formatted(build);
        Session limited = Session.builder(plannedPartitioned("32MB"))
                .setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, "16MB")
                .build();

        QueryInfo spilled = assertAdaptive("spill", Session.builder(limited).setSystemProperty(SPILL_ENABLED, "true").build(), sql, PARTITIONED, REPLICATED);
        assertThat(spilled.getQueryStats().getOperatorSummaries().stream()
                .filter(operator -> operator.getOperatorType().equals("AdaptiveOutputDrain"))
                .map(operator -> operator.getMetrics().getMetrics().get("Spill runs written"))
                .filter(Objects::nonNull)
                .mapToLong(count -> ((LongCount) count).getTotal())
                .sum()).isPositive();

        // The build side is below the broadcast limit, so only its memory makes the join partition
        assertAdaptive("no spill", limited, sql, PARTITIONED, PARTITIONED);
    }

    @Test
    void testCancelBeforeChoice()
    {
        Session session = Session.builder(plannedPartitioned("1GB"))
                .setSystemProperty(V2_ADAPTIVE_JOIN_BROADCAST_PROMOTION_MAX_SIZE, "1GB")
                .setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, "4MB")
                .setSystemProperty(SPILL_ENABLED, "true")
                .build();
        Future<MaterializedResult> result = executor.submit(() -> computeActual(
                session,
                """
                SELECT count(*), sum(length(b.value))
                FROM orders o
                JOIN (SELECT key, rpad(CAST(copy AS varchar), 60, 'x') value FROM blackhole.default.slow CROSS JOIN UNNEST(sequence(1, 1000)) c(copy)) b ON o.orderkey = b.key
                """));
        assertEventually(SETTLE, () -> assertThat(spillDirectory).isDirectoryRecursivelyContaining("glob:**.bin"));
        QueryInfo running = queryInfo(lastQuery());
        assertThat(running.getState()).isEqualTo(RUNNING);
        assertJoinNeverRan(running);

        dispatchManager().cancelQuery(running.getQueryId());
        assertThatThrownBy(result::get).hasMessageContaining("Query was canceled");
        assertThat(queryInfo(running.getQueryId()).getErrorCode()).isEqualTo(USER_CANCELED.toErrorCode());
        parity.settle(running.getQueryId());
        assertJoinNeverRan(queryInfo(running.getQueryId()));
    }

    @Test
    void testFailureBeforeChoice()
    {
        String sql = JOINS.get("semi with null probe keys").formatted("SELECT 1 / value key FROM blackhole.default.slow");
        assertThatThrownBy(() -> computeActual(plannedPartitioned("80kB"), sql)).hasMessageContaining("Division by zero");
        QueryInfo info = queryInfo(lastQuery());
        assertThat(info.getErrorCode()).isEqualTo(DIVISION_BY_ZERO.toErrorCode());
        parity.settle(info.getQueryId());
        assertJoinNeverRan(queryInfo(info.getQueryId()));
    }

    @Test
    void testFinishBeforeChoice()
    {
        MaterializedResult result = computeActual(
                plannedPartitioned("80kB"),
                """
                SELECT nationkey IN (SELECT key FROM blackhole.default.slow) FROM nation
                UNION ALL
                SELECT true FROM region
                LIMIT 3
                """);
        assertThat(result.getRowCount()).isEqualTo(3);
        QueryId queryId = lastQuery();
        parity.settle(queryId);
        assertJoinNeverRan(queryInfo(queryId));
    }

    private Session plannedBroadcast()
    {
        return Session.builder(getSession())
                .setSystemProperty(JOIN_MAX_BROADCAST_TABLE_SIZE, "80kB")
                .build();
    }

    // Without statistics the optimizer partitions every join
    private Session plannedPartitioned(String broadcastLimit)
    {
        return Session.builder(getSession())
                .setSystemProperty(JOIN_MAX_BROADCAST_TABLE_SIZE, broadcastLimit)
                .setSystemProperty(ENABLE_STATS_CALCULATOR, "false")
                .build();
    }

    private QueryInfo assertAdaptive(String description, Session session, String sql, DistributionType planned, DistributionType chosen)
    {
        MaterializedResultWithPlan expected = getDistributedQueryRunner().executeWithPlan(Session.builder(session).setSystemProperty(V2_ADAPTIVE_JOIN_ENABLED, "false").build(), sql);
        assertThat(joinDistribution(queryInfo(expected.queryId()))).describedAs(description).isEqualTo(planned);
        assertThat(outcomes()).describedAs(description).isEmpty();

        MaterializedResultWithPlan actual = getDistributedQueryRunner().executeWithPlan(session, sql);
        assertEqualsIgnoreOrder(actual.result().getMaterializedRows(), expected.result().getMaterializedRows(), description);
        parity.settle(actual.queryId());
        QueryInfo info = queryInfo(actual.queryId());
        assertThat(joinDistribution(info)).describedAs(description).isEqualTo(chosen);
        String outcome = planned == chosen ? "unchanged" : chosen == REPLICATED ? "promoted" : "fell_back";
        // The span can be exported after the query has finished
        assertEventually(() -> assertThat(outcomes()).describedAs(description).containsExactly(outcome));

        // Every stage ran, and every input belongs to one of them
        List<StageInfo> stages = info.getStages().orElseThrow().getStages();
        assertThat(stages).describedAs(description).allSatisfy(stage -> assertThat(stage.tasks()).isNotEmpty());
        assertThat(stages.stream().map(stage -> stage.plan().getId()).toList())
                .describedAs(description)
                .containsAll(info.getInputs().stream().map(Input::fragmentId).toList());
        return info;
    }

    private List<String> outcomes()
    {
        return getDistributedQueryRunner().getSpans().stream()
                .map(SpanData::getAttributes)
                .map(attributes -> attributes.get(ADAPTIVE_JOIN))
                .filter(Objects::nonNull)
                .collect(toImmutableList());
    }

    private static DistributionType joinDistribution(QueryInfo info)
    {
        return switch (join(getOnlyElement(joinStages(info))).orElseThrow()) {
            case JoinNode join -> join.getDistributionType().orElseThrow();
            case SemiJoinNode join -> DistributionType.valueOf(join.getDistributionType().orElseThrow().name());
            case PlanNode node -> throw new AssertionError(node);
        };
    }

    private static List<StageInfo> joinStages(QueryInfo info)
    {
        return info.getStages().orElseThrow().getStages().stream()
                .filter(stage -> join(stage).isPresent())
                .collect(toImmutableList());
    }

    // The join with the build side of the test, not the one with customer
    private static Optional<PlanNode> join(StageInfo stage)
    {
        return searchFrom(stage.plan().getRoot())
                .where(node -> node instanceof SemiJoinNode ||
                        (node instanceof JoinNode join && !join.getCriteria().isEmpty() && join.getCriteria().stream().noneMatch(clause -> clause.getRight().name().startsWith("custkey"))))
                .findFirst();
    }

    private static void assertJoinNeverRan(QueryInfo info)
    {
        assertThat(getOnlyElement(joinStages(info)).tasks()).isEmpty();
    }

    private QueryId lastQuery()
    {
        return dispatchManager().getQueries().stream()
                .map(BasicQueryInfo::getQueryId)
                .max(comparing(QueryId::toString))
                .orElseThrow();
    }

    private QueryInfo queryInfo(QueryId queryId)
    {
        return getDistributedQueryRunner().getCoordinator().getQueryManager().getFullQueryInfo(queryId);
    }

    private DispatchManager dispatchManager()
    {
        return getDistributedQueryRunner().getCoordinator().getDispatchManager();
    }
}
