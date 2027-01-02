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
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.memory.MemoryPool;
import io.trino.memory.MemoryPoolListener;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.spi.QueryId;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY_PER_NODE;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/**
 * Runs memory-heavy queries on a node with a small memory pool and an elastic budget. One query can use the
 * pool alone, and several spill instead of running out of memory.
 */
@Execution(SAME_THREAD) // each test needs most of the heap
@Timeout(300)
final class TestV2ElasticMemory
{
    // What the heap leaves for queries: the pool and the headroom for spilling
    private static final long QUERY_MEMORY = DataSize.of(512, MEGABYTE).toBytes();

    // Nearly unique keys, so the aggregation has to hold almost all rows
    private static final String AGGREGATION = "SELECT count(*), sum(c) FROM (SELECT comment, count(*) c FROM orders GROUP BY comment)";
    private static final String WIDE_AGGREGATION = "SELECT count(*), sum(c) FROM (SELECT clerk || comment, count(*) c FROM orders GROUP BY 1)";
    private static final String JOIN = "SELECT count(*), max(a.comment), max(b.comment) FROM orders a JOIN orders b ON a.orderkey = b.orderkey";
    private static final List<String> CONCURRENT_QUERIES = ImmutableList.of(
            AGGREGATION,
            WIDE_AGGREGATION,
            JOIN,
            "SELECT count(*), sum(c) FROM (SELECT comment || clerk, count(*) c FROM orders GROUP BY 1)");

    @TempDir
    private Path spillPath;

    @Test
    void testSingleQueryUsesPool()
            throws Exception
    {
        try (Cluster cluster = new Cluster(ImmutableMap.of())) {
            // The build side needs most of the pool
            CompletedQuery query = cluster.run(
                    cluster.session(ImmutableMap.of()),
                    "SELECT count(*), max(a.comment), max(b.comment) FROM sf3.orders a JOIN sf3.orders b ON a.orderkey = b.orderkey");
            assertThat(query.peakBytes()).isGreaterThan(cluster.pool().getMaxBytes() * 3 / 4);
            assertThat(query.spilledBytes()).isZero();
        }
    }

    @Test
    void testConcurrentQueriesSpill()
            throws Exception
    {
        try (Cluster cluster = new Cluster(ImmutableMap.of()); ExecutorService executor = newVirtualThreadPerTaskExecutor()) {
            Session session = cluster.session(ImmutableMap.of());
            List<CompletedQuery> alone = CONCURRENT_QUERIES.stream()
                    .map(sql -> cluster.run(session, sql))
                    .toList();
            assertThat(alone.stream().mapToLong(CompletedQuery::peakBytes).sum()).isGreaterThan(cluster.pool().getMaxBytes());

            CyclicBarrier start = new CyclicBarrier(CONCURRENT_QUERIES.size());
            List<Future<CompletedQuery>> running = CONCURRENT_QUERIES.stream()
                    .map(sql -> executor.submit(() -> {
                        start.await();
                        return cluster.run(session, sql);
                    }))
                    .toList();
            long spilledAlone = alone.stream().mapToLong(CompletedQuery::spilledBytes).sum();
            long spilledTogether = 0;
            for (int i = 0; i < running.size(); i++) {
                CompletedQuery query = running.get(i).get(4, MINUTES);
                assertThat(query.result().getMaterializedRows()).isEqualTo(alone.get(i).result().getMaterializedRows());
                spilledTogether += query.spilledBytes();
            }
            assertThat(spilledTogether).isGreaterThan(spilledAlone);
            assertEventually(new Duration(60, SECONDS), () -> assertThat(cluster.pool().getReservedBytes()).isZero());
        }
    }

    @Test
    void testConfiguredLimitPerNode()
            throws Exception
    {
        long limit = DataSize.of(240, MEGABYTE).toBytes();
        try (Cluster cluster = new Cluster(ImmutableMap.of("query.max-memory-per-node", limit + "B"))) {
            assertSpillsAtLimit(cluster, cluster.session(ImmutableMap.of()), limit);
            // The session can lower the limit
            assertSpillsAtLimit(cluster, cluster.session(ImmutableMap.of(QUERY_MAX_MEMORY_PER_NODE, limit * 3 / 4 + "B")), limit * 3 / 4);
        }
    }

    private static void assertSpillsAtLimit(Cluster cluster, Session session, long limit)
    {
        CompletedQuery query = cluster.run(session, WIDE_AGGREGATION);
        // The query can reserve a little more until it has spilled
        assertThat(query.peakBytes()).isLessThan(limit * 5 / 4);
        assertThat(query.spilledBytes()).isPositive();
    }

    private record CompletedQuery(MaterializedResult result, long peakBytes, long spilledBytes) {}

    private final class Cluster
            implements AutoCloseable
    {
        private final DistributedQueryRunner runner;
        // The statistics of a query sample its peak, but the pool sees every reservation
        private final Map<QueryId, Long> peaks = new ConcurrentHashMap<>();

        public Cluster(Map<String, String> properties)
                throws Exception
        {
            runner = DistributedQueryRunner.builder(session(ImmutableMap.of()))
                    .setWorkerCount(0)
                    .setExtraProperties(ImmutableMap.<String, String>builder()
                            .put("experimental.v2-execution-enabled", "true")
                            .put("experimental.v2-budget-mode", "ELASTIC")
                            .put("memory.heap-headroom-per-node", Runtime.getRuntime().maxMemory() - QUERY_MEMORY + "B")
                            .put("spill-enabled", "true")
                            .put("spiller-spill-path", spillPath.toString())
                            .put("spiller-max-used-space-threshold", "1.0")
                            .putAll(properties)
                            .buildOrThrow())
                    .build();
            runner.installPlugin(new TpchPlugin());
            runner.createCatalog("tpch", "tpch");
            pool().addListener(MemoryPoolListener.onMemoryReserved(pool -> pool.getQueryMemoryReservations()
                    .forEach((queryId, bytes) -> peaks.merge(queryId, bytes, Math::max))));
        }

        public Session session(Map<String, String> properties)
        {
            Session.SessionBuilder builder = testSessionBuilder()
                    .setCatalog("tpch")
                    .setSchema("sf1")
                    .setSystemProperty(TASK_CONCURRENCY, "2");
            properties.forEach(builder::setSystemProperty);
            return builder.build();
        }

        public MemoryPool pool()
        {
            return runner.getCoordinator().getLocalMemoryManager().getMemoryPool();
        }

        public CompletedQuery run(Session session, String sql)
        {
            MaterializedResultWithPlan result = runner.executeWithPlan(session, sql);
            long spilledBytes = runner.getCoordinator().getQueryManager().getFullQueryInfo(result.queryId()).getQueryStats().getSpilledDataSize().toBytes();
            return new CompletedQuery(result.result(), peaks.get(result.queryId()), spilledBytes);
        }

        @Override
        public void close()
        {
            runner.close();
        }
    }
}
