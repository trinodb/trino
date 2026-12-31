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
import com.google.common.collect.ImmutableMultiset;
import com.google.common.collect.Multiset;
import io.trino.Session;
import io.trino.operator.OperatorStats;
import io.trino.operator.output.PartitionedOutputOperator;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.memory.MemoryQueryRunner;
import io.trino.spi.metrics.Metric;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.RemoteRequest;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.trino.SystemSessionProperties.BLOOM_DYNAMIC_FILTERING_WAIT_TIMEOUT;
import static io.trino.SystemSessionProperties.ENABLE_BLOOM_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_ROW_FILTERING;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.MAX_HASH_PARTITION_COUNT;
import static io.trino.SystemSessionProperties.MIN_HASH_PARTITION_COUNT;
import static io.trino.SystemSessionProperties.SPILL_ENABLED;
import static io.trino.execution.StagesInfo.getAllStages;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.execution.v2.V2SessionProperties.isV2ExecutionEnabled;
import static io.trino.tpch.TpchTable.CUSTOMER;
import static io.trino.tpch.TpchTable.LINE_ITEM;
import static io.trino.tpch.TpchTable.ORDERS;
import static io.trino.tpch.TpchTable.PART;
import static io.trino.tpch.TpchTable.PART_SUPPLIER;
import static org.assertj.core.api.Assertions.assertThat;

/// Partitioned joins filter their probe side with per-partition Bloom filters before the shuffle. The filter returns the
/// same rows, and drops probe rows only for joins that ignore unmatched probe rows. Every query runs on the stock engine
/// and on V2.
final class TestBloomDynamicFiltering
        extends AbstractTestQueryFramework
{
    // builds that keep few keys, so the filters drop most probe rows
    private static final String SELECTIVE_PART = "SELECT partkey FROM part WHERE size < 3 AND type LIKE '%BRASS'";
    private static final String SELECTIVE_PARTSUPP = "SELECT partkey, suppkey FROM partsupp WHERE availqty < 500";

    private static final String STOCK_OUTPUT = PartitionedOutputOperator.class.getSimpleName();
    private static final String V2_OUTPUT = "PartitionedOutputSink";

    private long nonNullProbeRows;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        // A join's request for its filter reaches the tasks producing its probe side a round trip after the join's tasks
        // start, and the rows they send before it arrives go out untested. The memory connector holds back the splits of a
        // scan until the scan's dynamic filter completes, after every task of the join built its side. The join's tasks
        // report the request when they start, so in practice it is on its way with the probe scan's first splits: only a
        // coordinator slower to read a join task's first response than that task is to build its side starts the probe
        // side first.
        Path spillPath = Files.createTempDirectory("bloom-dynamic-filtering");
        closeAfterClass(() -> deleteRecursively(spillPath, ALLOW_INSECURE));
        QueryRunner queryRunner = MemoryQueryRunner.builder()
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                .addExtraProperty("spiller-spill-path", spillPath.toString())
                .addExtraProperty("spiller-max-used-space-threshold", "1.0")
                .amendSession(session -> session
                        // Bloom filters are a kind of dynamic filter
                        .setSystemProperty(ENABLE_DYNAMIC_FILTERING, "true")
                        .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                        .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                        // keep the probe rows from being filtered in the scan, so the partitioner sees them
                        .setSystemProperty(ENABLE_DYNAMIC_ROW_FILTERING, "false")
                        .setSystemProperty(MIN_HASH_PARTITION_COUNT, "3")
                        .setSystemProperty(MAX_HASH_PARTITION_COUNT, "3")
                        // once the request reached it, the probe side waits for its filter, so the rows it drops do not
                        // depend on how long the filter takes
                        .setSystemProperty(BLOOM_DYNAMIC_FILTERING_WAIT_TIMEOUT, "1m"))
                // the coordinator and two workers run the three partitions
                .setWorkerCount(2)
                .setInitialTables(ImmutableList.of(CUSTOMER, LINE_ITEM, ORDERS, PART, PART_SUPPLIER))
                .build();
        try {
            // a probe side with null keys, which always pass the filter
            queryRunner.execute("CREATE TABLE lineitem_with_null_keys AS SELECT orderkey, linenumber, if(linenumber = 1, NULL, partkey) AS partkey FROM lineitem");
            queryRunner.execute("CREATE TABLE lineitem_with_signed_zeros AS SELECT orderkey, linenumber, if(partkey < 100, if(mod(partkey, 2) = 0, 0e0, -0e0), CAST(partkey AS double)) AS key FROM lineitem");
            nonNullProbeRows = (long) queryRunner.execute("SELECT count(partkey) FROM lineitem_with_null_keys").getOnlyValue();
        }
        catch (Throwable e) {
            closeAllSuppress(e, queryRunner);
            throw e;
        }
        return queryRunner;
    }

    @Test
    void testInnerJoin()
    {
        assertDropsRows("SELECT l.orderkey, l.linenumber FROM lineitem l JOIN (" + SELECTIVE_PART + ") p ON l.partkey = p.partkey");

        assertThat((String) computeScalar(bloomEnabled(false), "EXPLAIN ANALYZE VERBOSE SELECT count(*) FROM lineitem l JOIN (" + SELECTIVE_PART + ") p ON l.partkey = p.partkey"))
                .contains("Bloom rows dropped");
        assertThat((String) computeScalar(bloomEnabled(true), "EXPLAIN ANALYZE VERBOSE SELECT count(*) FROM lineitem l JOIN (" + SELECTIVE_PART + ") p ON l.partkey = p.partkey"))
                .contains("Bloom rows dropped");
        assertDropsRowsPassingNullKeys("SELECT l.orderkey, l.linenumber FROM lineitem_with_null_keys l JOIN (" + SELECTIVE_PART + ") p ON l.partkey = p.partkey");
    }

    @Test
    void testInnerJoinOnMultipleKeys()
    {
        // the probe keys reach the partitioner through a projection, as one tuple
        assertDropsRows("SELECT l.orderkey, l.linenumber FROM (SELECT orderkey, linenumber, partkey, suppkey + 0 AS suppkey FROM lineitem) l " +
                "JOIN (" + SELECTIVE_PARTSUPP + ") ps ON l.partkey = ps.partkey AND l.suppkey = ps.suppkey");
    }

    @Test
    void testRightJoin()
    {
        assertDropsRows("SELECT l.orderkey, l.linenumber, p.partkey FROM lineitem l RIGHT JOIN (" + SELECTIVE_PART + ") p ON l.partkey = p.partkey");
        assertDropsRowsPassingNullKeys("SELECT l.orderkey, l.linenumber, p.partkey FROM lineitem_with_null_keys l RIGHT JOIN (" + SELECTIVE_PART + ") p ON l.partkey = p.partkey");
    }

    @Test
    void testRightJoinWithoutEquiJoinKeys()
    {
        // the planner partitions every right join, even one with no keys to filter its probe side on
        assertBindsNoFilter("SELECT l.orderkey, l.linenumber, p.partkey FROM lineitem l RIGHT JOIN (" + SELECTIVE_PART + ") p ON l.partkey IS NOT DISTINCT FROM p.partkey");
        assertBindsNoFilter("SELECT count(*) FROM lineitem l RIGHT JOIN (" + SELECTIVE_PART + ") p ON l.partkey < p.partkey");
    }

    @Test
    void testSemiJoin()
    {
        assertDropsRows("SELECT orderkey, linenumber FROM lineitem WHERE partkey IN (" + SELECTIVE_PART + ")");
        assertDropsRowsPassingNullKeys("SELECT orderkey, linenumber FROM lineitem_with_null_keys WHERE partkey IN (" + SELECTIVE_PART + ")");
    }

    @Test
    void testJoinThatCanSpill()
    {
        String sql = "SELECT l.orderkey, l.linenumber FROM lineitem l JOIN (" + SELECTIVE_PART + ") p ON l.partkey = p.partkey";
        // the build of a join that can spill holds its table until the first probe row arrives, which waits for the filter
        MaterializedResultWithPlan result = assertDropsRows(spillEnabled(true), sql, Long.MAX_VALUE);
        assertThat(longMetric(bloomMetrics(queryInfo(result)), "Bloom wait timeouts")).isZero();
        // the stock engine's spilling join builds no filter
        assertBindsNoFilter(spillEnabled(false), sql);
    }

    @Test
    void testSignedZero()
    {
        // a negative zero equals a positive zero, so it must reach the same partition and pass its filter
        assertDropsRows("SELECT l.orderkey, l.linenumber FROM lineitem_with_signed_zeros l JOIN (SELECT DISTINCT if(size = 1, 0e0, -1e0) AS key FROM part) p ON l.key = p.key");
        assertDropsRows("SELECT l.orderkey, l.linenumber FROM lineitem_with_signed_zeros l JOIN (SELECT DISTINCT if(size = 1, -0e0, -1e0) AS key FROM part) p ON l.key = p.key");
    }

    @Test
    void testExplainAnalyzeCountsEveryOutputPipeline()
    {
        // The orders no lineitem matches leave the right join through a pipeline of their own, whose first operator has the
        // plan node id of the join at the root of the fragment, as its partitioned output does.
        for (boolean v2 : new boolean[] {false, true}) {
            MaterializedResultWithPlan result = getDistributedQueryRunner().executeWithPlan(
                    bloomEnabled(v2),
                    "EXPLAIN ANALYZE VERBOSE SELECT count(*) FROM (SELECT o.custkey FROM (SELECT orderkey FROM lineitem WHERE linenumber = 7) l RIGHT JOIN orders o ON l.orderkey = o.orderkey) x " +
                            "JOIN (SELECT custkey FROM customer WHERE nationkey = 1) c ON x.custkey = c.custkey");
            long rowsTestedInPlan = Pattern.compile("'Bloom rows tested' = LongCount\\{total=(\\d+)}")
                    .matcher((String) result.result().getOnlyValue())
                    .results()
                    .mapToLong(match -> Long.parseLong(match.group(1)))
                    .sum();
            long rowsTested = longMetric(bloomMetrics(queryInfo(result)), "Bloom rows tested");
            assertThat(rowsTested).isPositive();
            assertThat(rowsTestedInPlan).isEqualTo(rowsTested);
        }
    }

    @Test
    void testJoinsKeepingUnmatchedProbeRows()
    {
        assertBindsNoFilter("SELECT l.orderkey, l.linenumber, p.partkey FROM lineitem l LEFT JOIN (" + SELECTIVE_PART + ") p ON l.partkey = p.partkey");
        assertBindsNoFilter("SELECT l.orderkey, l.linenumber, p.partkey FROM lineitem l FULL JOIN (" + SELECTIVE_PART + ") p ON l.partkey = p.partkey");
        assertBindsNoFilter("SELECT orderkey, linenumber FROM lineitem WHERE partkey NOT IN (" + SELECTIVE_PART + ")");
    }

    /// Asserts the join requests a filter, which drops probe rows on each engine.
    private void assertDropsRows(@Language("SQL") String sql)
    {
        assertDropsRows(sql, Long.MAX_VALUE);
    }

    /// Asserts the filter drops rows of a probe side over `lineitem_with_null_keys`, and passes its null keys untested.
    private void assertDropsRowsPassingNullKeys(@Language("SQL") String sql)
    {
        assertDropsRows(sql, nonNullProbeRows);
    }

    private void assertDropsRows(@Language("SQL") String sql, long maxTestedRows)
    {
        assertDropsRows(bloomEnabled(false), sql, maxTestedRows);
        assertDropsRows(bloomEnabled(true), sql, maxTestedRows);
    }

    private MaterializedResultWithPlan assertDropsRows(Session session, @Language("SQL") String sql, long maxTestedRows)
    {
        MaterializedResultWithPlan result = assertSameResults(session, sql);
        QueryInfo queryInfo = queryInfo(result);
        Map<String, Metric<?>> metrics = bloomMetrics(queryInfo);
        assertThat(remoteRequests(queryInfo)).isNotEmpty();
        assertThat(longMetric(metrics, "Bloom rows dropped"))
                .describedAs("Bloom rows dropped, with Bloom metrics %s", metrics)
                .isPositive();
        assertThat(longMetric(metrics, "Bloom rows tested"))
                .describedAs("Bloom rows tested, with Bloom metrics %s", metrics)
                .isPositive()
                .isLessThanOrEqualTo(maxTestedRows);
        return result;
    }

    /// Asserts the join requests no filter on either engine, so no output binds one.
    private void assertBindsNoFilter(@Language("SQL") String sql)
    {
        assertBindsNoFilter(bloomEnabled(false), sql);
        assertBindsNoFilter(bloomEnabled(true), sql);
    }

    private MaterializedResultWithPlan assertBindsNoFilter(Session session, @Language("SQL") String sql)
    {
        MaterializedResultWithPlan result = assertSameResults(session, sql);
        QueryInfo queryInfo = queryInfo(result);
        assertThat(remoteRequests(queryInfo)).isEmpty();
        assertThat(bloomMetrics(queryInfo)).isEmpty();
        return result;
    }

    /// Asserts the query returns the same rows with and without Bloom filters, and returns the result with them.
    private MaterializedResultWithPlan assertSameResults(Session session, @Language("SQL") String sql)
    {
        Session disabled = Session.builder(session)
                .setSystemProperty(ENABLE_BLOOM_DYNAMIC_FILTERING, "false")
                .build();
        Multiset<MaterializedRow> expected = ImmutableMultiset.copyOf(computeActual(disabled, sql).getMaterializedRows());
        MaterializedResultWithPlan result = getDistributedQueryRunner().executeWithPlan(session, sql);
        assertThat(ImmutableMultiset.copyOf(result.result().getMaterializedRows())).isEqualTo(expected);
        boolean v2 = isV2ExecutionEnabled(session);
        assertThat(queryInfo(result).getQueryStats().getOperatorSummaries())
                .extracting(OperatorStats::getOperatorType)
                .contains(v2 ? V2_OUTPUT : STOCK_OUTPUT)
                .doesNotContain(v2 ? STOCK_OUTPUT : V2_OUTPUT);
        return result;
    }

    private QueryInfo queryInfo(MaterializedResultWithPlan result)
    {
        return getDistributedQueryRunner().getCoordinator().getFullQueryInfo(result.queryId());
    }

    /// The requests for filters the query's tasks reported. A join's tasks report its request when they start, so the
    /// requests do not depend on when the probe side ran.
    private static List<RemoteRequest> remoteRequests(QueryInfo queryInfo)
    {
        return getAllStages(queryInfo.getStages()).stream()
                .flatMap(stage -> stage.tasks().stream())
                .flatMap(task -> task.runtimeConstraintWiringReport().remoteRequests().stream())
                .toList();
    }

    /// The metrics of the Bloom filters of the query's partitioned outputs.
    private static Map<String, Metric<?>> bloomMetrics(QueryInfo queryInfo)
    {
        return queryInfo.getQueryStats().getOperatorSummaries().stream()
                .filter(operator -> operator.getOperatorType().equals(STOCK_OUTPUT) || operator.getOperatorType().equals(V2_OUTPUT))
                .map(operator -> PartitionedOutputOperator.bloomFilterMetrics(operator.getMetrics()))
                .reduce(Metrics.EMPTY, Metrics::mergeWith)
                .getMetrics();
    }

    private static long longMetric(Map<String, Metric<?>> metrics, String name)
    {
        Metric<?> metric = metrics.get(name);
        return metric == null ? 0 : ((LongCount) metric).getTotal();
    }

    private Session bloomEnabled(boolean v2)
    {
        return Session.builder(getSession())
                .setSystemProperty(V2_EXECUTION_ENABLED, String.valueOf(v2))
                .setSystemProperty(ENABLE_BLOOM_DYNAMIC_FILTERING, "true")
                .build();
    }

    private Session spillEnabled(boolean v2)
    {
        return Session.builder(bloomEnabled(v2))
                .setSystemProperty(SPILL_ENABLED, "true")
                .build();
    }
}
