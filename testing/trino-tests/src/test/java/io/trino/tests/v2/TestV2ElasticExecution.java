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
import com.google.inject.Key;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.trino.Session;
import io.trino.execution.QueryInfo;
import io.trino.execution.v2.spill.TieredSpillStorage;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.operator.OperatorStats;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.blackhole.BlackHolePlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.spi.Plugin;
import io.trino.spi.QueryId;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.spill.SpillObjectInput;
import io.trino.spi.spill.SpillObjectOutput;
import io.trino.spi.spill.SpillObjectStore;
import io.trino.spi.spill.SpillObjectStoreContext;
import io.trino.spi.spill.SpillObjectStoreFactory;
import io.trino.spiller.LocalSpillManager;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryFailedException;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.tests.v2.TestV2JoinHotKeySalting.JoinPartitionFunction;
import io.trino.tests.v2.TestV2JoinHotKeySalting.PaceFunction;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.LongSummaryStatistics;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.SystemSessionProperties.ENABLE_STATS_CALCULATOR;
import static io.trino.SystemSessionProperties.FORCE_SPILLING_JOIN;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_HOT_KEY_SALTING_ENABLED;
import static io.trino.SystemSessionProperties.JOIN_MAX_BROADCAST_TABLE_SIZE;
import static io.trino.SystemSessionProperties.JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY_PER_NODE;
import static io.trino.SystemSessionProperties.SHARE_COMMON_FRAGMENTS;
import static io.trino.SystemSessionProperties.SPILL_ENABLED;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.execution.buffer.OutputBufferInfo.SPILLED_BYTES_METRIC_NAME;
import static io.trino.execution.v2.V2SessionProperties.V2_ADAPTIVE_JOIN_ENABLED;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.tracing.TrinoAttributes.ADAPTIVE_JOIN;
import static java.lang.Math.toIntExact;
import static java.util.function.Function.identity;
import static java.util.stream.Collectors.counting;
import static java.util.stream.Collectors.groupingBy;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/**
 * Runs queries with all elastic features of V2 at once: a join that chooses its distribution at run time, hot key salting,
 * shared fragments, and spill that moves from a small local disk to an object store. Each query has the rows it has with
 * the stock engine and without these features, shows which of them it used, and leaves nothing behind.
 */
@Execution(SAME_THREAD) // assertNothingLeft looks at the spill of the whole cluster
@Timeout(300)
final class TestV2ElasticExecution
        extends AbstractTestQueryFramework
{
    private static final int NODES = 4;
    private static final String PACE = "pace(orderkey)";

    // 2.4 million rows with a unique id. Three fifths of them have the hot key 7, and one fifth has no key.
    private static final String PROBE = "(SELECT CASE partkey % 5 WHEN 0 THEN partkey WHEN 1 THEN NULL ELSE 7 END k, " + PACE + " * 100 + linenumber * 10 + copy id FROM lineitem CROSS JOIN UNNEST(sequence(1, 4)) t(copy))";
    // The home task of the hot key has only its rows, so it keeps them in memory, and the other tasks have large builds
    private static final String LARGE_BUILD = "(SELECT if(partkey <= 10, 7, partkey) k, suppkey v, comment || comment || comment || comment || comment c FROM partsupp " +
            "WHERE partkey <= 10 OR join_partition(partkey) <> join_partition(7))";

    // Queries with a shared fragment above the join that adapts, or below its build side
    private static final Map<String, String> ADAPTIVE_JOINS_WITH_SHARED_FRAGMENT = ImmutableMap.of(
            "below the build side",
            """
            WITH p AS (SELECT partkey, size FROM part WHERE partkey % 20 = 0)
            SELECT count(*), checksum(o.orderkey), checksum(b.v)
            FROM orders o JOIN (SELECT p1.size k, p2.size + p2.partkey v FROM p p1 JOIN p p2 ON p1.partkey = p2.partkey) b ON o.custkey = b.k
            """,
            "above the join",
            """
            WITH j AS (
                SELECT o.custkey, count(*) c
                FROM orders o JOIN (SELECT orderkey k FROM lineitem WHERE orderkey % 500 = 0) b ON o.orderkey = b.k
                GROUP BY o.custkey)
            SELECT count(*), checksum(x.custkey), checksum(y.custkey) FROM j x JOIN j y ON x.c = y.c
            """);

    private final MemorySpillObjectStore objectStore = new MemorySpillObjectStore();
    private Path spillDirectory;
    private EngineParity parity;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        spillDirectory = Files.createTempDirectory("v2-elastic-spill");
        closeAfterClass(() -> deleteRecursively(spillDirectory, ALLOW_INSECURE));
        Session session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema("sf0.1")
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "AUTOMATIC")
                // Without statistics the optimizer partitions every join, and the first one of a query can adapt
                .setSystemProperty(ENABLE_STATS_CALCULATOR, "false")
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .setSystemProperty(JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT, "0")
                .setSystemProperty(JOIN_MAX_BROADCAST_TABLE_SIZE, "100kB")
                .setSystemProperty(TASK_CONCURRENCY, "2")
                .build();
        DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(session)
                .setWorkerCount(NODES - 1)
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                .addExtraProperty("experimental.v2-adaptive-join-enabled", "true")
                // Hot keys are reported with the task status
                .addExtraProperty("task.status-refresh-max-wait", "50ms")
                .addExtraProperty("task.info.max-age", "5m")
                .addExtraProperty("spiller-spill-path", spillDirectory.toString())
                .addExtraProperty("spiller-max-used-space-threshold", "1.0")
                // The spill of every query below is larger, and moves on at once
                .addExtraProperty("max-spill-per-node", "2MB")
                .addExtraProperty("spill.tier.enabled", "true")
                .addExtraProperty("spill.tier.min-residency", "0s")
                .addExtraProperty("spill.tier.min-remote-object-size", "64kB")
                // Neither producers nor consumers hold much of a shared output
                .addExtraProperty("driver.max-page-partitioning-buffer-size", "256kB")
                .addExtraProperty("sink.max-buffer-size", "256kB")
                .addExtraProperty("exchange.max-buffer-size", "256kB")
                // Packed blocks would fit in the buffers
                .addExtraProperty("exchange.packed-block-encodings.enabled", "false")
                .build();
        try {
            queryRunner.installPlugin(new MemorySpillPlugin(objectStore));
            queryRunner.getServers().forEach(server -> server.loadSpillObjectStore("memory", ImmutableMap.of()));
            queryRunner.installPlugin(new TpchPlugin());
            // One split on each node, so that every probe task runs at the pace of one driver
            queryRunner.createCatalog("tpch", "tpch", ImmutableMap.of("tpch.splits-per-node", "1", "tpch.partitioning-enabled", "false"));
            queryRunner.installPlugin(new BlackHolePlugin());
            queryRunner.createCatalog("blackhole", "blackhole");
            // Reads for minutes
            queryRunner.execute("CREATE TABLE blackhole.default.slow (key bigint, value bigint) WITH (split_count = 8, pages_per_split = 1000, rows_per_page = 10, page_processing_delay = '1s')");
            queryRunner.addFunctions(InternalFunctionBundle.builder().scalars(PaceFunction.class).scalars(JoinPartitionFunction.class).build());
            parity = new EngineParity(queryRunner, session, Optional.of(spillDirectory));
            return queryRunner;
        }
        catch (Exception e) {
            queryRunner.close();
            throw e;
        }
    }

    @Test
    void testPromotedAndSaltedJoinsWithSharedBuild()
    {
        // The last join reads the probe copy of s only after the build copy, so the output of s spills
        Outcome outcome = assertSameResults(
                elastic("64MB").build(),
                """
                WITH s AS (SELECT partkey, comment || comment comment FROM partsupp)
                SELECT 'promoted', count(*), checksum(o.orderkey), checksum(b.v)
                FROM orders o JOIN (SELECT custkey k, nationkey v FROM customer WHERE custkey %% 50 = 0) b ON o.custkey = b.k
                UNION ALL
                SELECT 'salted', count(*), checksum(p.id), checksum(p.id * 1000 + length(s.comment)) FROM %s p JOIN s ON p.k = s.partkey
                UNION ALL
                SELECT 'shared', count(*), checksum(a.comment), checksum(b.comment) FROM s a JOIN s b ON a.partkey = b.partkey
                """.formatted(PROBE),
                "promoted");
        assertSalted(outcome.queryInfo());
        assertThat(sharedFragmentConsumers(outcome.queryInfo())).containsExactly(3L);
        assertThat(spilledOutputBytes(outcome.queryInfo())).isPositive();
        assertThat(outcome.remoteSpillBytes()).isPositive();
    }

    @Test
    void testSaltedJoinThatStaysPartitionedAndSpills()
    {
        Outcome outcome = assertSameResults(
                elastic("20MB").setSystemProperty(FORCE_SPILLING_JOIN, "true").build(),
                "SELECT count(*), checksum(p.id), checksum(b.v), checksum(b.c) FROM " + PROBE + " p JOIN " + LARGE_BUILD + " b ON p.k = b.k",
                "unchanged");
        assertSalted(outcome.queryInfo());
        assertThat(spilledJoinRuns(outcome.queryInfo())).isPositive();
        assertThat(outcome.remoteSpillBytes()).isPositive();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "SELECT count(*), checksum(p.id), checksum(b.v), checksum(b.c) FROM %s p LEFT JOIN %s b ON p.k = b.k",
            // Null for a probe row without a key, and for one whose key is not in the list
            "SELECT x, count(*), checksum(id) FROM (SELECT id, k IN (SELECT if(v %% 10 = 0, NULL, k) FROM %2$s) x FROM %1$s) GROUP BY x",
    })
    void testNullKeys(@Language("SQL") String sql)
    {
        Outcome outcome = assertSameResults(elastic("20MB").setSystemProperty(FORCE_SPILLING_JOIN, "true").build(), sql.formatted(PROBE, LARGE_BUILD), "unchanged");
        assertSalted(outcome.queryInfo());
    }

    @ParameterizedTest
    @CsvSource({
            "below the build side, 100kB, promoted",
            "below the build side, 100B,  unchanged",
            "above the join,       100kB, promoted",
            "above the join,       100B,  unchanged",
    })
    void testAdaptiveJoinWithSharedFragment(String shared, String broadcastLimit, String choice)
    {
        Session session = elastic("64MB").setSystemProperty(JOIN_MAX_BROADCAST_TABLE_SIZE, broadcastLimit).build();
        Outcome outcome = assertSameResults(session, ADAPTIVE_JOINS_WITH_SHARED_FRAGMENT.get(shared), choice);
        assertThat(sharedFragmentConsumers(outcome.queryInfo())).containsExactly(2L);
    }

    @Test
    void testBroadcastFallsBackToSaltedJoinInSharedStages()
    {
        // Unlike sf0.1, these tables have statistics. The optimizer takes the dates for independent, so it expects a small
        // part of the build rows and plans a broadcast.
        Outcome outcome = assertSameResults(
                elastic("64MB")
                        .setSystemProperty(ENABLE_STATS_CALCULATOR, "true")
                        .setSystemProperty(JOIN_MAX_BROADCAST_TABLE_SIZE, "150kB")
                        .build(),
                """
                WITH j AS (
                    SELECT p.id % 1000 g, count(*) c, sum(b.v) s
                    FROM (SELECT CASE WHEN custkey % 5 = 0 THEN custkey ELSE 7 END k, slow_order(orderkey) id FROM tpch.sf1.orders) p
                    LEFT JOIN (
                        SELECT orderkey k, suppkey v
                        FROM tpch.tiny.lineitem
                        WHERE shipdate > DATE '1996-06-01' AND commitdate > DATE '1996-06-01' AND receiptdate > DATE '1996-06-01') b ON p.k = b.k
                    GROUP BY p.id % 1000)
                SELECT 'sum', count(*), checksum(s), checksum(w) FROM (SELECT s, sum(c) OVER (PARTITION BY s) w FROM j)
                UNION ALL
                SELECT 'max', count(*), checksum(s), checksum(w) FROM (SELECT s, max(c) OVER (PARTITION BY s) w FROM j)
                """,
                "fell_back");
        assertSalted(outcome.queryInfo());
        assertThat(sharedFragmentConsumers(outcome.queryInfo())).containsExactly(2L);
    }

    @Test
    void testConsumerEndsEarly()
    {
        // Each LIMIT ends the join below it, the first one too early to tell whether the hot key is salted. The other readers
        // of s still get all rows.
        Outcome outcome = assertSameResults(
                elastic("64MB").build(),
                """
                WITH s AS (SELECT partkey, comment || comment comment FROM partsupp)
                SELECT 'limit', count(v), NULL FROM (SELECT b.v FROM %s p JOIN %s b ON p.k = b.k LIMIT 10)
                UNION ALL
                SELECT 'shared limit', count(comment), NULL FROM (SELECT s.comment FROM s JOIN part ON s.partkey = part.partkey LIMIT 3)
                UNION ALL
                SELECT 'all', count(*), checksum(a.partkey * 1000 + length(a.comment) + length(b.comment)) FROM s a LEFT JOIN s b ON a.partkey = b.partkey
                """.formatted(PROBE, LARGE_BUILD),
                "unchanged");
        assertThat(sharedFragmentConsumers(outcome.queryInfo())).containsExactly(3L);
        assertThat(spilledOutputBytes(outcome.queryInfo())).isPositive();
        assertThat(outcome.remoteSpillBytes()).isPositive();
    }

    @Test
    void testConsumerEndsBeforeChoice()
    {
        // The join with nation waits for its build side, and the join in there reads no row of s before the LIMIT ends both.
        // The other reader of s still gets all rows.
        Outcome outcome = assertSameResults(
                elastic("64MB").build(),
                """
                WITH s AS (SELECT partkey, comment || comment comment FROM partsupp)
                SELECT 'limit', count(name), NULL FROM (
                    SELECT n.name || b.comment name
                    FROM nation n JOIN (SELECT slow.value k, s.comment FROM s JOIN blackhole.default.slow ON s.partkey = slow.key) b ON n.nationkey = b.k
                    UNION ALL
                    SELECT name FROM region
                    LIMIT 3)
                UNION ALL
                SELECT 'all', count(*), checksum(s.partkey * 1000 + length(s.comment)) FROM s LEFT JOIN part ON s.partkey = part.partkey
                """);
        assertThat(outcome.queryInfo().getStages().orElseThrow().getStages())
                .filteredOn(stage -> searchFrom(stage.plan().getRoot())
                        .where(node -> node instanceof JoinNode join && join.getCriteria().stream().anyMatch(clause -> clause.getLeft().name().startsWith("nationkey")))
                        .matches())
                .singleElement()
                .satisfies(stage -> assertThat(stage.tasks()).isEmpty());
        assertThat(sharedFragmentConsumers(outcome.queryInfo())).containsExactly(2L);
    }

    @Test
    void testFailure()
    {
        // One of the scans ends with these orders, long after the build side is spilled
        String sql =
                """
                WITH s AS (SELECT partkey, comment || comment comment FROM partsupp)
                SELECT max(b.c), sum(IF(p.id > 59900000, 1 / (b.v - b.v), 1)) FROM %s p JOIN %s b ON p.k = b.k
                UNION ALL
                SELECT max(a.comment), sum(length(a.comment) + length(b.comment)) FROM s a JOIN s b ON a.partkey = b.partkey
                """.formatted(PROBE, LARGE_BUILD);
        objectStore.resetWrittenBytes();
        assertThatThrownBy(() -> getQueryRunner().execute(elastic("24MB").setSystemProperty(FORCE_SPILLING_JOIN, "true").build(), sql))
                .hasMessageContaining("Division by zero")
                .isInstanceOfSatisfying(QueryFailedException.class, e -> {
                    parity.settle(e.getQueryId());
                    QueryInfo queryInfo = queryInfo(e.getQueryId());
                    assertAdaptiveJoins("unchanged");
                    assertThat(spilledJoinRuns(queryInfo)).isPositive();
                    assertSalted(queryInfo);
                    assertThat(sharedFragmentConsumers(queryInfo)).containsExactly(2L);
                });
        assertThat(objectStore.getWrittenBytes()).isPositive();
        assertNothingLeft();
    }

    private Session.SessionBuilder elastic(String maxMemoryPerNode)
    {
        return Session.builder(getSession())
                .setSystemProperty(V2_EXECUTION_ENABLED, "true")
                .setSystemProperty(V2_ADAPTIVE_JOIN_ENABLED, "true")
                .setSystemProperty(JOIN_HOT_KEY_SALTING_ENABLED, "true")
                // Shared output can spill, so its size is not limited, and it does not matter that the size is unknown
                .setSystemProperty(SHARE_COMMON_FRAGMENTS, "true")
                .setSystemProperty(SPILL_ENABLED, "true")
                .setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, maxMemoryPerNode);
    }

    /**
     * @param adaptiveJoins what the adaptive join of the query does
     */
    private Outcome assertSameResults(Session session, @Language("SQL") String sql, String... adaptiveJoins)
    {
        objectStore.resetWrittenBytes();
        MaterializedResultWithPlan actual = getDistributedQueryRunner().executeWithPlan(session, sql);
        parity.settle(actual.queryId());
        Outcome outcome = new Outcome(queryInfo(actual.queryId()), objectStore.getWrittenBytes());
        assertAdaptiveJoins(adaptiveJoins);
        assertNothingLeft();

        // Slowing down the probe is of no use without salting
        MaterializedResultWithPlan expected = getDistributedQueryRunner().executeWithPlan(
                Session.builder(getSession()).setSystemProperty(V2_EXECUTION_ENABLED, "false").build(),
                sql.replace(PACE, "orderkey").replace("slow_order(orderkey)", "orderkey"));
        assertEqualsIgnoreOrder(actual.result().getMaterializedRows(), expected.result().getMaterializedRows());
        return outcome;
    }

    private void assertNothingLeft()
    {
        // Runs are deleted in the background
        assertEventually(() -> {
            assertThat(objectStore.getObjects()).isEmpty();
            assertThat(objectStore.getOpenOutputs()).isEmpty();
            for (TestingTrinoServer server : getDistributedQueryRunner().getServers()) {
                assertThat(server.getInstance(Key.get(LocalSpillManager.class)).getSpillSpaceTracker().getCurrentBytes()).isZero();
                TieredSpillStorage spillStorage = server.getInstance(Key.get(TieredSpillStorage.class));
                assertThat(spillStorage.getRemoteSpillSpace().getCurrentBytes()).isZero();
                assertThat(spillStorage.getReadBufferBytes()).isZero();
                assertThat(spillStorage.getWriteBufferBytes()).isZero();
                assertThat(server.getLocalMemoryManager().getMemoryPool().getReservedBytes()).isZero();
            }
        });
    }

    /**
     * One task has most rows of the hot key when it is not salted.
     */
    private static void assertSalted(QueryInfo queryInfo)
    {
        List<List<Long>> probeRows = queryInfo.getStages().orElseThrow().getStages().stream()
                .map(stage -> stage.tasks().stream()
                        .map(task -> task.stats().pipelines().stream()
                                .flatMap(pipeline -> pipeline.getOperatorSummaries().stream())
                                .filter(TestV2ElasticExecution::isJoin)
                                .mapToLong(OperatorStats::getInputPositions)
                                .sum())
                        .collect(toImmutableList()))
                .collect(toImmutableList());
        // The probe side with the hot key is much larger than any other
        assertThat(probeRows).anySatisfy(rows -> {
            LongSummaryStatistics statistics = rows.stream().mapToLong(Long::longValue).summaryStatistics();
            assertThat(statistics.getSum()).isGreaterThan(1_000_000);
            assertThat((double) statistics.getMax() / statistics.getSum()).describedAs("largest share of %s", probeRows).isLessThan(0.45);
        });
    }

    private static boolean isJoin(OperatorStats operator)
    {
        return operator.getOperatorType().equals("HashJoinOperator") || operator.getOperatorType().equals("HashSemiJoinOperator");
    }

    /**
     * The build side is spilled while it is built, or by the join operator when that needs memory. The join operator
     * also spills the probe side.
     */
    private static long spilledJoinRuns(QueryInfo queryInfo)
    {
        return queryInfo.getQueryStats().getOperatorSummaries().stream()
                .filter(operator -> isJoin(operator) || operator.getOperatorType().startsWith("HashBuild"))
                .mapToLong(operator -> count(operator.getMetrics(), "Spill runs written"))
                .sum();
    }

    private static long spilledOutputBytes(QueryInfo queryInfo)
    {
        return queryInfo.getStages().orElseThrow().getStages().stream()
                .mapToLong(stage -> count(stage.stageStats().getOutputBufferMetrics(), SPILLED_BYTES_METRIC_NAME))
                .sum();
    }

    private static long count(Metrics metrics, String name)
    {
        return metrics.getMetrics().get(name) instanceof LongCount count ? count.getTotal() : 0;
    }

    /**
     * How often each shared fragment is read.
     */
    private static Collection<Long> sharedFragmentConsumers(QueryInfo queryInfo)
    {
        return queryInfo.getStages().orElseThrow().getStages().stream()
                .flatMap(stage -> stage.plan().getRemoteSourceNodes().stream())
                .flatMap(source -> source.getSourceFragmentIds().stream())
                .collect(groupingBy(identity(), counting()))
                .values().stream()
                .filter(count -> count > 1)
                .collect(toImmutableList());
    }

    // What the adaptive join of the last query did. The scheduler reports it when it ends, which can be after the query.
    private void assertAdaptiveJoins(String... expected)
    {
        assertEventually(() -> assertThat(getDistributedQueryRunner().getSpans().stream()
                .map(SpanData::getAttributes)
                .map(attributes -> attributes.get(ADAPTIVE_JOIN))
                .filter(Objects::nonNull))
                .containsExactly(expected));
    }

    private QueryInfo queryInfo(QueryId queryId)
    {
        return getDistributedQueryRunner().getCoordinator().getQueryManager().getFullQueryInfo(queryId);
    }

    private record Outcome(QueryInfo queryInfo, long remoteSpillBytes) {}

    private record MemorySpillPlugin(SpillObjectStore store)
            implements Plugin
    {
        @Override
        public Iterable<SpillObjectStoreFactory> getSpillObjectStoreFactories()
        {
            return ImmutableList.of(new SpillObjectStoreFactory()
            {
                @Override
                public String getName()
                {
                    return "memory";
                }

                @Override
                public SpillObjectStore create(Map<String, String> config, SpillObjectStoreContext context)
                {
                    return store;
                }
            });
        }
    }

    /**
     * An object store that all nodes share.
     */
    private static final class MemorySpillObjectStore
            implements SpillObjectStore
    {
        private final Map<String, byte[]> objects = new ConcurrentHashMap<>();
        private final Set<String> openOutputs = ConcurrentHashMap.newKeySet();
        private final AtomicLong writtenBytes = new AtomicLong();

        public Set<String> getObjects()
        {
            return ImmutableSet.copyOf(objects.keySet());
        }

        public Set<String> getOpenOutputs()
        {
            return ImmutableSet.copyOf(openOutputs);
        }

        public long getWrittenBytes()
        {
            return writtenBytes.get();
        }

        public void resetWrittenBytes()
        {
            writtenBytes.set(0);
        }

        @Override
        public SpillObjectOutput createObject(String key)
        {
            openOutputs.add(key);
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            return new SpillObjectOutput()
            {
                @Override
                public void write(int value)
                {
                    bytes.write(value);
                }

                @Override
                public void write(byte[] buffer, int offset, int length)
                {
                    bytes.write(buffer, offset, length);
                }

                @Override
                public void close()
                {
                    if (openOutputs.contains(key)) {
                        objects.put(key, bytes.toByteArray());
                        writtenBytes.addAndGet(bytes.size());
                        openOutputs.remove(key);
                    }
                }

                @Override
                public void abort()
                {
                    openOutputs.remove(key);
                }
            };
        }

        @Override
        public SpillObjectInput openObject(String key, long length)
                throws IOException
        {
            byte[] object = objects.get(key);
            if (object == null) {
                throw new FileNotFoundException(key);
            }
            return new SpillObjectInput()
            {
                @Override
                public void readFully(long position, byte[] buffer, int offset, int readLength)
                {
                    System.arraycopy(object, toIntExact(position), buffer, offset, readLength);
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public void deleteObjects(Collection<String> keys)
        {
            keys.forEach(objects::remove);
        }

        @Override
        public long outputBufferBytes()
        {
            return 0;
        }

        @Override
        public int inputBufferFactor()
        {
            return 0;
        }
    }
}
