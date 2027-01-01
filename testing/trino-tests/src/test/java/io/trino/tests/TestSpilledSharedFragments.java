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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import com.google.inject.Key;
import io.trino.Session;
import io.trino.execution.QueryInfo;
import io.trino.execution.StageInfo;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.memory.MemoryPlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.spi.QueryId;
import io.trino.spiller.LocalSpillManager;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryFailedException;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.services.junit.SequentialMethods;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.trino.SystemSessionProperties.DEFAULT_FILTER_FACTOR_ENABLED;
import static io.trino.SystemSessionProperties.EXECUTION_POLICY;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.MAX_WRITER_TASK_COUNT;
import static io.trino.SystemSessionProperties.REDISTRIBUTE_WRITES;
import static io.trino.SystemSessionProperties.SCALE_WRITERS;
import static io.trino.SystemSessionProperties.SHARE_COMMON_FRAGMENTS;
import static io.trino.SystemSessionProperties.USE_EXACT_PARTITIONING;
import static io.trino.SystemSessionProperties.USE_TABLE_SCAN_NODE_PARTITIONING;
import static io.trino.execution.TaskState.CANCELED;
import static io.trino.execution.buffer.OutputBufferInfo.SPILLED_BYTES_METRIC_NAME;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_BROADCAST_DISTRIBUTION;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.function.Function.identity;
import static java.util.stream.Collectors.counting;
import static java.util.stream.Collectors.groupingBy;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Runs queries that share a fragment on several workers, with output buffers that hold much less than the shared output.
 * A producer that waited for its consumers would deadlock with consumers that wait for each other.
 * <p>
 * Output is spilled in the background, and pages that all consumers have read by then are not spilled. When both sides
 * of a join read the shared output, some of it always spills, however slow the writes are. The probe side stops until
 * the build side has read all of the shared output. The queries pad their rows, so that the tasks have more output than
 * the probe side reads before it stops plus what they may be writing at once. So they have to wait for a write to end.
 * A broadcast gives no such guarantee, see {@code testBroadcast}.
 */
@SequentialMethods // assertNothingLeft looks at the memory and the spill files of the whole cluster
@Timeout(120)
final class TestSpilledSharedFragments
        extends AbstractTestQueryFramework
{
    private Path spillPath;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        spillPath = Files.createTempDirectory("shared-fragments");
        closeAfterClass(() -> deleteRecursively(spillPath, ALLOW_INSECURE));
        Session session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema("tiny")
                .setSystemProperty(SHARE_COMMON_FRAGMENTS, "true")
                // read the copies of a common table expression through remote exchanges, in the order of the query
                .setSystemProperty(USE_TABLE_SCAN_NODE_PARTITIONING, "false")
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .build();
        QueryRunner queryRunner = DistributedQueryRunner.builder(session)
                .setWorkerCount(2)
                .addExtraProperty("spiller-spill-path", spillPath.toString())
                .addExtraProperty("spiller-max-used-space-threshold", "1.0")
                // neither producers nor consumers hold much, so that consumers that wait for each other really stop reading
                .addExtraProperty("driver.max-page-partitioning-buffer-size", "16kB")
                .addExtraProperty("sink.max-buffer-size", "16kB")
                .addExtraProperty("exchange.max-buffer-size", "16kB")
                // An exchange with any free space asks for a response of up to this size, so this limits what the probe side reads
                // before it stops.
                .addExtraProperty("exchange.max-response-size", "1MB")
                // a task waits while it is writing this much output
                .addExtraProperty("spillable-output-buffer.max-in-flight-spill-size", "1MB")
                .build();
        try {
            queryRunner.installPlugin(new TpchPlugin());
            // the size of the pages, and so what the probe side reads before it stops, must not depend on the number of processors
            queryRunner.createCatalog("tpch", "tpch", ImmutableMap.of("tpch.splits-per-node", "4"));
            queryRunner.installPlugin(new MemoryPlugin());
            queryRunner.createCatalog("memory", "memory");
        }
        catch (Throwable e) {
            closeAllSuppress(e, queryRunner);
            throw e;
        }
        return queryRunner;
    }

    @Test
    void testBuildAndProbeOfOneJoin()
    {
        // Exact partitioning makes the join read the result of the aggregation through an exchange. Otherwise both sides
        // would share the input of the final aggregation, which is read to the end without waiting for the join.
        assertSpilledAndSameResults(
                Session.builder(getSession())
                        .setSystemProperty(USE_EXACT_PARTITIONING, "true")
                        .build(),
                """
                WITH t AS (SELECT suppkey, partkey, rpad(max(comment), 2000, '.') comment FROM lineitem GROUP BY suppkey, partkey)
                SELECT count(*), max(a.comment), min(b.comment)
                FROM t a JOIN t b ON a.suppkey = b.suppkey
                WHERE a.partkey < b.partkey
                """,
                2L);
        // the scan of the probe side would have a dynamic filter that depends on the build side
        assertSpilledAndSameResults(
                """
                WITH t AS (SELECT orderkey % 1000 k, linenumber, rpad(comment, 300, '.') comment FROM lineitem)
                SELECT count(*), max(a.comment), min(b.comment)
                FROM t a JOIN t b ON a.k = b.k
                WHERE a.linenumber < b.linenumber
                """,
                2L);
    }

    @Test
    void testConsumersInDifferentStages()
    {
        assertSpilledAndSameResults(
                """
                WITH t AS (SELECT partkey, rpad(comment, 300, '.') comment FROM lineitem)
                SELECT 'join', count(*), max(a.comment), max(b.comment) FROM t a JOIN t b ON a.partkey = b.partkey
                UNION ALL
                SELECT 'part', count(*), max(p.name), max(t.comment) FROM part p JOIN t ON p.partkey = t.partkey
                """,
                3L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"phased", "all-at-once"})
    void testConsumersWaitForEachOther(String executionPolicy)
    {
        // The build side of each join is the probe side of the other one, so neither shared output is read to the end
        // before the other one is. The dynamic filters of the two joins depend on each other in the same way.
        // Whichever output is complete first has spilled by then, because its reader on a probe side still waits for the other.
        assertSpilledAndSameResults(
                Session.builder(getSession())
                        .setSystemProperty(EXECUTION_POLICY, executionPolicy)
                        .build(),
                """
                WITH
                    a AS (SELECT partkey, rpad(comment, 300, '.') comment FROM lineitem),
                    b AS (SELECT partkey, rpad(comment, 2000, '.') comment FROM partsupp)
                SELECT 'ab', count(*), max(a.comment), max(b.comment) FROM a JOIN b ON a.partkey = b.partkey
                UNION ALL
                SELECT 'ba', count(*), max(a.comment), min(b.comment) FROM b JOIN a ON a.partkey = b.partkey
                """,
                2L,
                2L);
    }

    @Test
    void testNestedSharedFragments()
    {
        // The union and p both use s, and p is shared itself. Both sides of the first join read p, so its probe side stops
        // until the build side has read all of p. That join comes first, because the dynamic filter from part would otherwise
        // keep its two sides from sharing p.
        assertSpilledAndSameResults(
                Session.builder(getSession())
                        .setSystemProperty(USE_EXACT_PARTITIONING, "true")
                        .build(),
                """
                WITH
                    s AS (
                        SELECT partkey, suppkey, sum(quantity) quantity, rpad(max(comment), 2000, '.') comment
                        FROM lineitem
                        GROUP BY partkey, suppkey),
                    p AS (SELECT partkey, quantity, comment FROM s WHERE quantity > 10)
                SELECT sum(a.quantity + b.quantity), max(a.comment), min(b.comment) FROM p a JOIN p b ON a.partkey = b.partkey
                UNION ALL
                SELECT sum(u.quantity), max(u.comment), min(u.comment)
                FROM (SELECT partkey, quantity, comment FROM s UNION ALL SELECT partkey, quantity, comment FROM p) u
                JOIN part ON u.partkey = part.partkey
                WHERE part.size = 1
                """,
                2L,
                3L);
    }

    @Test
    void testBroadcast()
    {
        // All consumers of a broadcast are build sides, which never wait. A spill is very likely, but not certain: there
        // is none if the consumers read every page before its write starts. So this does not expect one, and
        // TestSpillableMultiConsumerOutputBuffer.testStalledConsumer checks that a broadcast spills.
        QueryInfo queryInfo = assertSharedAndSameResults(
                Session.builder(getSession())
                        .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                        .build(),
                """
                WITH t AS (SELECT custkey, address, rpad(comment, 10000, '.') comment FROM customer WHERE acctbal > 0)
                SELECT count(*), max(a.address), max(a.comment), max(b.address), max(b.comment), max(c.address), max(c.comment)
                FROM orders o
                JOIN t a ON o.custkey = a.custkey
                JOIN t b ON o.custkey + 1 = b.custkey
                JOIN t c ON o.custkey + 2 = c.custkey
                """,
                3L);
        PlanFragmentId shared = getOnlyElement(consumerCounts(queryInfo).keySet());
        assertThat(stages(queryInfo).stream()
                .filter(stage -> stage.plan().getId().equals(shared))
                .map(stage -> stage.plan().getOutputPartitioningScheme().getPartitioning().getHandle()))
                .containsExactly(FIXED_BROADCAST_DISTRIBUTION);
    }

    @Test
    void testOutputOfUnknownSize()
    {
        assertSpilledAndSameResults(
                Session.builder(getSession())
                        .setSystemProperty(DEFAULT_FILTER_FACTOR_ENABLED, "false")
                        .build(),
                """
                WITH t AS (SELECT partkey, rpad(comment, 400, '.') comment FROM lineitem WHERE regexp_like(comment, 'a.*e'))
                SELECT count(*), max(a.comment), min(b.comment)
                FROM t a JOIN t b ON a.partkey = b.partkey
                """,
                2L);
    }

    @Test
    void testConsumerEndsEarly()
    {
        // The LIMIT ends its stage, which cancels the join below it while that is still reading t. The join of t with itself
        // still gets all rows, and its probe side stops until the build side has read all of t.
        QueryInfo queryInfo = assertSpilledAndSameResults(
                """
                WITH t AS (SELECT partkey, suppkey, rpad(comment, 300, '.') comment FROM lineitem)
                SELECT 'limit', count(comment), NULL, NULL
                FROM (
                    SELECT t.comment
                    FROM t JOIN part p ON t.partkey = p.partkey JOIN supplier s ON t.suppkey = s.suppkey
                    LIMIT 3)
                UNION ALL
                SELECT 'all', count(*), max(a.comment), min(b.comment) FROM t a JOIN t b ON a.partkey = b.partkey WHERE a.suppkey <= b.suppkey
                """,
                3L);
        Set<PlanFragmentId> shared = consumerCounts(queryInfo).keySet();
        assertThat(stages(queryInfo).stream()
                .filter(stage -> sourceFragments(stage).anyMatch(shared::contains))
                .map(stage -> stage.tasks().stream().anyMatch(task -> task.taskStatus().state() == CANCELED)))
                .containsExactlyInAnyOrder(true, false);
    }

    @Test
    void testConsumerThatWrites()
    {
        // The scheduler gives the stage that writes the table fewer partitions than the one with the other reference of t, so they cannot share.
        Session session = Session.builder(getSession())
                .setSystemProperty(MAX_WRITER_TASK_COUNT, "1")
                .setSystemProperty(REDISTRIBUTE_WRITES, "false")
                .setSystemProperty(SCALE_WRITERS, "false")
                .build();
        @Language("SQL") String sql =
                """
                CREATE TABLE memory.default.written AS
                WITH t AS (SELECT custkey, count(*) orders FROM orders GROUP BY custkey)
                SELECT a.custkey, a.orders, b.max_orders
                FROM t a CROSS JOIN (SELECT max(orders) max_orders FROM t) b
                """;
        assertUpdate(session, sql, 1000);
        MaterializedResult actual = computeActual("TABLE memory.default.written");
        assertUpdate("DROP TABLE memory.default.written");

        assertUpdate(Session.builder(session).setSystemProperty(SHARE_COMMON_FRAGMENTS, "false").build(), sql, 1000);
        assertEqualsIgnoreOrder(actual.getMaterializedRows(), computeActual("TABLE memory.default.written").getMaterializedRows());
        assertUpdate("DROP TABLE memory.default.written");
    }

    @Test
    void testConsumerFails()
    {
        // The division fails once the probe side continues, which is after the build side has read all of t. By then some of t
        // has spilled, and the failed query has to clean that up.
        assertThatThrownBy(() -> getQueryRunner().execute(
                """
                WITH t AS (SELECT partkey, suppkey, rpad(comment, 300, '.') comment FROM lineitem)
                SELECT max(a.comment), min(b.comment), sum(a.suppkey / (b.suppkey - b.suppkey)) FROM t a JOIN t b ON a.partkey = b.partkey
                """))
                .hasMessageContaining("Division by zero")
                .isInstanceOfSatisfying(QueryFailedException.class, e -> {
                    QueryInfo queryInfo = finalQueryInfo(e.getQueryId());
                    assertThat(consumerCounts(queryInfo).values()).containsExactly(2L);
                    assertThat(spilledOutputBytes(queryInfo)).isPositive();
                });
        assertNothingLeft();
    }

    @Test
    void testExplainAnalyze()
    {
        @Language("SQL") String sql =
                """
                EXPLAIN ANALYZE
                WITH t AS (SELECT partkey, rpad(comment, 300, '.') comment FROM lineitem)
                SELECT max(a.comment), max(b.comment) FROM t a JOIN t b ON a.partkey = b.partkey
                """;
        assertThat((String) computeScalar(sql)).containsOnlyOnce("Spilled output: ");
    }

    @Test
    void testDynamicFilterStatistics()
    {
        @Language("SQL") String sql =
                """
                WITH t AS (
                    SELECT n.name, c.mktsegment, sum(o.totalprice) total
                    FROM orders o, customer c, nation n
                    WHERE o.custkey = c.custkey AND c.nationkey = n.nationkey
                    GROUP BY n.name, c.mktsegment)
                SELECT count(*), sum(a.total), sum(b.total)
                FROM t a JOIN t b ON a.name = b.name AND a.mktsegment < b.mktsegment
                """;
        // the two joins of the common table expression run once, and nobody reads the two filters of the outer join
        assertDynamicFilters(getSession(), sql, 2);
        assertDynamicFilters(
                Session.builder(getSession())
                        .setSystemProperty(SHARE_COMMON_FRAGMENTS, "false")
                        .build(),
                sql,
                6);
    }

    private void assertDynamicFilters(Session session, @Language("SQL") String sql, int expected)
    {
        QueryId queryId = getQueryRunner().executeWithPlan(session, sql).queryId();
        assertThat(finalQueryInfo(queryId).getQueryStats().getDynamicFiltersStats().getTotalDynamicFilters()).isEqualTo(expected);
    }

    private QueryInfo assertSpilledAndSameResults(@Language("SQL") String sql, Long... consumerCounts)
    {
        return assertSpilledAndSameResults(getSession(), sql, consumerCounts);
    }

    private QueryInfo assertSpilledAndSameResults(Session session, @Language("SQL") String sql, Long... consumerCounts)
    {
        QueryInfo queryInfo = assertSharedAndSameResults(session, sql, consumerCounts);
        // only output with several consumers spills
        assertThat(spilledOutputBytes(queryInfo)).isPositive();
        return queryInfo;
    }

    private QueryInfo assertSharedAndSameResults(Session session, @Language("SQL") String sql, Long... consumerCounts)
    {
        MaterializedResultWithPlan shared = getQueryRunner().executeWithPlan(session, sql);
        QueryInfo queryInfo = finalQueryInfo(shared.queryId());
        assertThat(consumerCounts(queryInfo).values()).containsExactlyInAnyOrder(consumerCounts);
        assertNothingLeft();

        MaterializedResult expected = getQueryRunner().execute(
                Session.builder(session)
                        .setSystemProperty(SHARE_COMMON_FRAGMENTS, "false")
                        .build(),
                sql);
        assertEqualsIgnoreOrder(shared.result().getMaterializedRows(), expected.getMaterializedRows());
        return queryInfo;
    }

    private QueryInfo finalQueryInfo(QueryId queryId)
    {
        // the last statistics of the tasks arrive after the result
        assertEventually(() -> assertThat(getDistributedQueryRunner().getCoordinator().getFullQueryInfo(queryId).isFinalQueryInfo()).isTrue());
        return getDistributedQueryRunner().getCoordinator().getFullQueryInfo(queryId);
    }

    /**
     * How often each shared fragment is read.
     */
    private static Map<PlanFragmentId, Long> consumerCounts(QueryInfo queryInfo)
    {
        Map<PlanFragmentId, Long> counts = stages(queryInfo).stream()
                .flatMap(TestSpilledSharedFragments::sourceFragments)
                .collect(groupingBy(identity(), counting()));
        return Maps.filterValues(counts, count -> count > 1);
    }

    private static Stream<PlanFragmentId> sourceFragments(StageInfo stage)
    {
        return stage.plan().getRemoteSourceNodes().stream()
                .flatMap(source -> source.getSourceFragmentIds().stream());
    }

    private static List<StageInfo> stages(QueryInfo queryInfo)
    {
        return queryInfo.getStages().orElseThrow().getStages();
    }

    private static long spilledOutputBytes(QueryInfo queryInfo)
    {
        return stages(queryInfo).stream()
                .map(stage -> stage.stageStats().getOutputBufferMetrics().getMetrics().get(SPILLED_BYTES_METRIC_NAME))
                .filter(LongCount.class::isInstance)
                .mapToLong(metric -> ((LongCount) metric).getTotal())
                .sum();
    }

    private void assertNothingLeft()
    {
        // segments are deleted in the background
        assertEventually(() -> {
            assertThat(spillFiles()).isEmpty();
            for (TestingTrinoServer server : getDistributedQueryRunner().getServers()) {
                assertThat(server.getInstance(Key.get(LocalSpillManager.class)).getSpillSpaceTracker().getCurrentBytes()).isZero();
                assertThat(server.getLocalMemoryManager().getMemoryPool().getReservedBytes()).isZero();
            }
        });
    }

    private List<Path> spillFiles()
    {
        try (Stream<Path> files = Files.walk(spillPath)) {
            return files.filter(Files::isRegularFile).collect(toImmutableList());
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
