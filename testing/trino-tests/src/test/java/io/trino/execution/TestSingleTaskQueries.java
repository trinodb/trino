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
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.plugin.blackhole.BlackHolePlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.spi.QueryId;
import io.trino.spi.SplitWeight;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.FixedSplitSource;
import io.trino.spi.security.ViewExpression;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.COLLECT_PLAN_STATISTICS_FOR_ALL_QUERIES;
import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY_PER_NODE;
import static io.trino.SystemSessionProperties.SINGLE_TASK_MAX_SPLITS;
import static io.trino.execution.QueryRunnerUtil.cancelQuery;
import static io.trino.execution.QueryRunnerUtil.createQuery;
import static io.trino.execution.QueryRunnerUtil.waitForQueryState;
import static io.trino.execution.QueryState.FAILED;
import static io.trino.execution.QueryState.RUNNING;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/**
 * A query that reads few splits of one table runs as one task, and returns what the distributed query returns.
 */
@TestInstance(PER_CLASS)
final class TestSingleTaskQueries
{
    private static final Session SESSION = testSessionBuilder()
            .setCatalog("mock")
            .setSchema("default")
            .setSystemProperty(COLLECT_PLAN_STATISTICS_FOR_ALL_QUERIES, "true")
            .setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, "100MB")
            .build();

    // the coordinator is the only node
    private final QueryRunner singleNode;
    // the coordinator does not run tasks
    private final QueryRunner multipleNodes;

    TestSingleTaskQueries()
            throws Exception
    {
        singleNode = createQueryRunner(0, true);
        multipleNodes = createQueryRunner(2, false);
    }

    @AfterAll
    void destroy()
    {
        singleNode.close();
        multipleNodes.close();
    }

    @Test
    void testSingleTask()
    {
        for (String sql : ImmutableList.of(
                "SELECT count(*), sum(value), avg(key) FROM small WHERE value > 20",
                "SELECT nullif(key, 3), count(*), sum(value) FROM small GROUP BY 1",
                "SELECT key, count(*) FROM small GROUP BY key HAVING count(*) > 100",
                "SELECT DISTINCT key FROM small",
                "SELECT count(DISTINCT key), sum(DISTINCT value), count(*) FROM small",
                "SELECT key, value, count(*) FROM small GROUP BY GROUPING SETS ((key), (value), ())",
                "SELECT count(*) FROM (SELECT key FROM small LIMIT 7)",
                "SELECT count(*) FROM (SELECT DISTINCT key FROM small LIMIT 2)",
                "SELECT key, value, row_number() OVER (PARTITION BY key ORDER BY value), sum(value) OVER (ORDER BY value) FROM small",
                "SELECT * FROM (SELECT key, value, rank() OVER (PARTITION BY key ORDER BY value DESC) AS position FROM small) WHERE position <= 2",
                "SELECT key, value FROM small WHERE value < 5 UNION ALL VALUES (100, 100)",
                "SELECT count(*), max(value), min(key) FROM no_splits",
                "SELECT key, count(*) FROM no_splits GROUP BY key",
                "SELECT value FROM no_splits ORDER BY value",
                // a row filter keeps the even values, and a column mask negates the key
                "SELECT count(*), sum(key), sum(value) FROM restricted",
                "SELECT key, count(*) FROM restricted GROUP BY key",
                // one task scans a split of unknown size in the distributed plan too
                "SELECT count(*), sum(value) FROM unknown_size",
                // a global aggregation needs little memory
                "SELECT count(*), sum(value) FROM large_statistics")) {
            assertSingleTask(sql, false);
        }
        for (String sql : ImmutableList.of(
                "SELECT value FROM small ORDER BY value",
                "SELECT value, key FROM small ORDER BY value DESC LIMIT 5",
                "SELECT value FROM small ORDER BY value OFFSET 50 ROWS FETCH FIRST 7 ROWS ONLY",
                "SELECT nullif(key, 3), count(*) FROM small GROUP BY 1 ORDER BY 1 NULLS FIRST")) {
            assertSingleTask(sql, true);
        }
    }

    @Test
    void testDistributed()
    {
        for (String sql : ImmutableList.of(
                // too many splits
                "SELECT key, count(*) FROM many_splits GROUP BY key",
                "SELECT count(*) FROM many_splits",
                // the splits can hold more groups than one node should
                "SELECT key, count(*) FROM large_splits GROUP BY key",
                "SELECT key, count(*) FROM large_statistics GROUP BY key",
                "SELECT key, count(*) FROM unknown_size GROUP BY key",
                // more than one table
                "SELECT count(*) FROM small a JOIN small b ON a.value = b.value",
                "SELECT count(*) FROM small WHERE key IN (SELECT key FROM no_splits)",
                "SELECT key FROM small UNION ALL SELECT key FROM small")) {
            for (QueryRunner queryRunner : ImmutableList.of(singleNode, multipleNodes)) {
                MaterializedResultWithPlan result = queryRunner.executeWithPlan(SESSION, sql);
                assertThat(stages(queryRunner, result.queryId())).as(sql).hasSizeGreaterThan(1);
                assertEqualsIgnoreOrder(result.result(), queryRunner.execute(distributed(SESSION), sql), sql);
            }
        }

        // the splits are bound to different nodes
        String sql = "SELECT count(*) FROM tpch.tiny.nation";
        assertThat(stages(singleNode, singleNode.executeWithPlan(SESSION, sql).queryId())).hasSize(1);
        MaterializedResultWithPlan result = multipleNodes.executeWithPlan(SESSION, sql);
        assertThat(stages(multipleNodes, result.queryId())).hasSize(2);
        assertThat(result.result().getOnlyValue()).isEqualTo(25L);
    }

    @Test
    @Timeout(60)
    void testCancel()
            throws Exception
    {
        for (QueryRunner queryRunner : ImmutableList.of(singleNode, multipleNodes)) {
            Session session = Session.builder(SESSION)
                    .setQueryId(queryRunner.getCoordinator().getDispatchManager().createQueryId())
                    .build();
            QueryId queryId = createQuery(queryRunner, session, "SELECT count(*) FROM blackhole.default.slow");
            waitForQueryState(queryRunner, queryId, RUNNING);
            assertThat(stages(queryRunner, queryId)).hasSize(1);

            cancelQuery(queryRunner, queryId);
            waitForQueryState(queryRunner, queryId, FAILED);
            assertEventually(() -> assertThat(getOnlyElement(getOnlyElement(stages(queryRunner, queryId)).tasks()).taskStatus().state().isDone()).isTrue());
        }
    }

    private void assertSingleTask(@Language("SQL") String sql, boolean ordered)
    {
        for (QueryRunner queryRunner : ImmutableList.of(singleNode, multipleNodes)) {
            for (boolean v2Execution : ImmutableList.of(false, true)) {
                Session session = Session.builder(SESSION)
                        .setSystemProperty("v2_execution_enabled", Boolean.toString(v2Execution))
                        .build();
                MaterializedResultWithPlan actual = queryRunner.executeWithPlan(session, sql);
                MaterializedResultWithPlan expected = queryRunner.executeWithPlan(distributed(session), sql);

                assertThat(getOnlyElement(stages(queryRunner, actual.queryId())).tasks()).as(sql).hasSize(1);
                assertThat(stages(queryRunner, expected.queryId())).as(sql).hasSizeGreaterThan(1);
                if (ordered) {
                    assertThat(actual.result().getMaterializedRows()).as(sql).isEqualTo(expected.result().getMaterializedRows());
                }
                else {
                    assertEqualsIgnoreOrder(actual.result(), expected.result(), sql);
                }
            }
        }
    }

    private static Session distributed(Session session)
    {
        return Session.builder(session)
                .setSystemProperty(SINGLE_TASK_MAX_SPLITS, "0")
                .build();
    }

    private static List<StageInfo> stages(QueryRunner queryRunner, QueryId queryId)
    {
        return StagesInfo.getAllStages(queryRunner.getCoordinator().getQueryManager().getFullQueryInfo(queryId).getStages());
    }

    private static QueryRunner createQueryRunner(int workers, boolean includeCoordinator)
            throws Exception
    {
        QueryRunner queryRunner = DistributedQueryRunner.builder(SESSION)
                .setWorkerCount(workers)
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                .addCoordinatorProperty("node-scheduler.include-coordinator", Boolean.toString(includeCoordinator))
                .build();
        try {
            queryRunner.installPlugin(new TpchPlugin());
            queryRunner.createCatalog("tpch", "tpch", ImmutableMap.of("tpch.splits-per-node", "1"));

            queryRunner.installPlugin(new BlackHolePlugin());
            queryRunner.createCatalog("blackhole", "blackhole");
            queryRunner.execute("CREATE TABLE blackhole.default.slow (key bigint) WITH (split_count = 2, pages_per_split = 1000, rows_per_page = 1, page_processing_delay = '1s')");

            queryRunner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                    .withGetColumns(_ -> ImmutableList.of(
                            new ColumnMetadata("key", BIGINT),
                            new ColumnMetadata("value", BIGINT)))
                    .withSplitSources(table -> Optional.of(new FixedSplitSource(switch (table.getTableName()) {
                        case "small", "restricted", "large_statistics" -> createSplits(4, 0.2);
                        case "many_splits" -> createSplits(5, 0.1);
                        case "large_splits" -> createSplits(4, 0.5);
                        case "unknown_size" -> createSplits(1, 1);
                        case "no_splits" -> ImmutableList.of();
                        default -> throw new IllegalArgumentException("Unexpected table: " + table);
                    })))
                    .withData((_, split) -> createRows(((TestSplit) split).id()))
                    // fewer rows than one task should process, but grouping them can take more memory than one node has
                    .withGetTableStatistics(table -> {
                        if (table.getTableName().equals("large_statistics")) {
                            return TableStatistics.builder().setRowCount(Estimate.of(9_000_000)).build();
                        }
                        return TableStatistics.empty();
                    })
                    .withRowFilter(table -> restrict(table.getTableName(), "value % 2 = 0"))
                    .withColumnMask((table, column) -> column.equals("key") ? restrict(table.getTableName(), "-key") : null)
                    .build()));
            queryRunner.createCatalog("mock", "mock", ImmutableMap.of());
            return queryRunner;
        }
        catch (Throwable e) {
            queryRunner.close();
            throw e;
        }
    }

    private static ViewExpression restrict(String tableName, String expression)
    {
        if (!tableName.equals("restricted")) {
            return null;
        }
        return ViewExpression.builder()
                .expression(expression)
                .build();
    }

    private static List<ConnectorSplit> createSplits(int count, double weight)
    {
        return IntStream.range(0, count)
                .mapToObj(id -> new TestSplit(id, SplitWeight.fromProportion(weight)))
                .collect(toImmutableList());
    }

    private static List<List<?>> createRows(int splitId)
    {
        ImmutableList.Builder<List<?>> rows = ImmutableList.builder();
        for (long i = 0; i < 20; i++) {
            // every split has every key, and the values are distinct
            rows.add(ImmutableList.of(i % 5, splitId * 20L + i));
        }
        return rows.build();
    }

    public record TestSplit(int id, SplitWeight splitWeight)
            implements ConnectorSplit
    {
        @Override
        public SplitWeight getSplitWeight()
        {
            return splitWeight;
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return 0;
        }
    }
}
