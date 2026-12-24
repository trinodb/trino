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

import com.google.common.collect.ImmutableMultiset;
import com.google.common.collect.Multiset;
import io.trino.Session;
import io.trino.operator.output.PartitionedOutputOperator;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.spi.metrics.Metric;
import io.trino.spi.metrics.Metrics;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.regex.Pattern;

import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.trino.SystemSessionProperties.BLOOM_DYNAMIC_FILTERING_WAIT_TIMEOUT;
import static io.trino.SystemSessionProperties.ENABLE_BLOOM_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_ROW_FILTERING;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.LEGACY_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.MAX_HASH_PARTITION_COUNT;
import static io.trino.SystemSessionProperties.MIN_HASH_PARTITION_COUNT;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

/// Partitioned joins filter their probe side with per-partition Bloom filters before the shuffle. The filter returns the
/// same rows, and drops probe rows only for joins that drop unmatched probe rows.
final class TestBloomDynamicFiltering
        extends AbstractTestQueryFramework
{
    // lineitem and orders are colocated on orderkey in the tpch connector, so the selective builds join on partkey
    private static final String SELECTIVE_PART = "SELECT partkey FROM part WHERE size < 3 AND type LIKE '%BRASS'";
    private static final String SELECTIVE_PARTSUPP = "SELECT partkey, suppkey FROM partsupp WHERE availqty < 500";
    // a probe side with null keys, which always pass the filter
    private static final String LINEITEM_WITH_NULL_KEYS = "SELECT orderkey, linenumber, if(linenumber = 1, NULL, partkey) AS partkey FROM lineitem";

    private long nonNullProbeRows;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        Session session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema("tiny")
                // Bloom filters exist only in runtime constraint mode
                .setSystemProperty(ENABLE_DYNAMIC_FILTERING, "true")
                .setSystemProperty(LEGACY_DYNAMIC_FILTERING, "false")
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                // keep the probe rows from being filtered in the scan, so the partitioner sees them
                .setSystemProperty(ENABLE_DYNAMIC_ROW_FILTERING, "false")
                .setSystemProperty(MIN_HASH_PARTITION_COUNT, "3")
                .setSystemProperty(MAX_HASH_PARTITION_COUNT, "3")
                // the probe side waits for its filter, so the rows it drops do not depend on timing
                .setSystemProperty(BLOOM_DYNAMIC_FILTERING_WAIT_TIMEOUT, "1m")
                .build();
        // the coordinator and two workers run the three partitions
        QueryRunner queryRunner = DistributedQueryRunner.builder(session)
                .setWorkerCount(2)
                .build();
        try {
            queryRunner.installPlugin(new TpchPlugin());
            queryRunner.createCatalog("tpch", "tpch");
            nonNullProbeRows = (long) queryRunner.execute("SELECT count(partkey) FROM (" + LINEITEM_WITH_NULL_KEYS + ")").getOnlyValue();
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

        assertThat((String) computeScalar(bloomEnabled(), "EXPLAIN ANALYZE VERBOSE SELECT count(*) FROM lineitem l JOIN (" + SELECTIVE_PART + ") p ON l.partkey = p.partkey"))
                .contains("bloom: 3 partitions")
                .contains("Bloom rows dropped");
        assertDropsRowsPassingNullKeys("SELECT l.orderkey, l.linenumber FROM (" + LINEITEM_WITH_NULL_KEYS + ") l JOIN (" + SELECTIVE_PART + ") p ON l.partkey = p.partkey");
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
        assertDropsRowsPassingNullKeys("SELECT l.orderkey, l.linenumber, p.partkey FROM (" + LINEITEM_WITH_NULL_KEYS + ") l RIGHT JOIN (" + SELECTIVE_PART + ") p ON l.partkey = p.partkey");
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
        assertDropsRowsPassingNullKeys("SELECT orderkey, linenumber FROM (" + LINEITEM_WITH_NULL_KEYS + ") WHERE partkey IN (" + SELECTIVE_PART + ")");
    }

    @Test
    void testExplainAnalyzeCountsEveryOutputPipeline()
    {
        // The orders no lineitem matches leave the right join through a pipeline of their own, whose first operator has the
        // plan node id of the join at the root of the fragment, as its partitioned output does.
        MaterializedResultWithPlan result = getDistributedQueryRunner().executeWithPlan(
                bloomEnabled(),
                "EXPLAIN ANALYZE VERBOSE SELECT count(*) FROM (SELECT o.custkey FROM (SELECT orderkey FROM lineitem WHERE linenumber = 7) l RIGHT JOIN orders o ON l.orderkey = o.orderkey) x " +
                        "JOIN (SELECT custkey FROM customer WHERE nationkey = 1) c ON x.custkey = c.custkey");
        long rowsTestedInPlan = Pattern.compile("'Bloom rows tested' = LongCount\\{total=(\\d+)}")
                .matcher((String) result.result().getOnlyValue())
                .results()
                .mapToLong(match -> Long.parseLong(match.group(1)))
                .sum();
        long rowsTested = getDistributedQueryRunner().getCoordinator().getFullQueryInfo(result.queryId()).getQueryStats().getOperatorSummaries().stream()
                .filter(operator -> operator.getOperatorType().equals(PartitionedOutputOperator.class.getSimpleName()))
                .mapToLong(operator -> longMetric(operator.getMetrics().getMetrics(), "Bloom rows tested"))
                .sum();
        assertThat(rowsTested).isPositive();
        assertThat(rowsTestedInPlan).isEqualTo(rowsTested);
    }

    @Test
    void testJoinsKeepingUnmatchedProbeRows()
    {
        assertBindsNoFilter("SELECT l.orderkey, l.linenumber, p.partkey FROM lineitem l LEFT JOIN (" + SELECTIVE_PART + ") p ON l.partkey = p.partkey");
        assertBindsNoFilter("SELECT l.orderkey, l.linenumber, p.partkey FROM lineitem l FULL JOIN (" + SELECTIVE_PART + ") p ON l.partkey = p.partkey");
        assertBindsNoFilter("SELECT orderkey, linenumber FROM lineitem WHERE partkey NOT IN (" + SELECTIVE_PART + ")");
    }

    @Test
    void testNullSafeJoin()
    {
        // null keys on both sides match each other, so a filter must pass them; today the planner does not partition this join on its keys
        assertSameResults("SELECT l.orderkey, l.linenumber FROM (SELECT orderkey, linenumber, if(linenumber = 1, NULL, partkey) AS partkey FROM lineitem) l " +
                "JOIN (SELECT if(partkey % 7 = 0, NULL, partkey) AS partkey FROM part WHERE size < 3 AND type LIKE '%BRASS') p ON l.partkey IS NOT DISTINCT FROM p.partkey");
    }

    private void assertDropsRows(@Language("SQL") String sql)
    {
        assertThat(longMetric(assertSameResults(sql), "Bloom rows dropped")).isPositive();
    }

    /// Asserts the filter drops rows of a probe side over [#LINEITEM_WITH_NULL_KEYS], and passes its null keys untested.
    private void assertDropsRowsPassingNullKeys(@Language("SQL") String sql)
    {
        Map<String, Metric<?>> metrics = assertSameResults(sql);
        assertThat(longMetric(metrics, "Bloom rows dropped")).isPositive();
        assertThat(longMetric(metrics, "Bloom rows tested")).isPositive().isLessThanOrEqualTo(nonNullProbeRows);
    }

    private void assertBindsNoFilter(@Language("SQL") String sql)
    {
        assertThat(assertSameResults(sql)).isEmpty();
    }

    /// Asserts the query returns the same rows with and without Bloom filters, and returns the metrics of the filters.
    private Map<String, Metric<?>> assertSameResults(@Language("SQL") String sql)
    {
        Session disabled = Session.builder(getSession())
                .setSystemProperty(ENABLE_BLOOM_DYNAMIC_FILTERING, "false")
                .build();
        Multiset<MaterializedRow> expected = ImmutableMultiset.copyOf(computeActual(disabled, sql).getMaterializedRows());
        Metrics[] bloomMetrics = new Metrics[1];
        assertQueryStats(
                bloomEnabled(),
                sql,
                stats -> bloomMetrics[0] = stats.getOperatorSummaries().stream()
                        .filter(operator -> operator.getOperatorType().equals(PartitionedOutputOperator.class.getSimpleName()))
                        .map(operator -> PartitionedOutputOperator.bloomFilterMetrics(operator.getMetrics()))
                        .reduce(Metrics.EMPTY, Metrics::mergeWith),
                result -> assertThat(ImmutableMultiset.copyOf(result.getMaterializedRows())).isEqualTo(expected));
        return bloomMetrics[0].getMetrics();
    }

    private static long longMetric(Map<String, Metric<?>> metrics, String name)
    {
        Metric<?> metric = metrics.get(name);
        return metric == null ? 0 : ((LongCount) metric).getTotal();
    }

    private Session bloomEnabled()
    {
        return Session.builder(getSession())
                .setSystemProperty(ENABLE_BLOOM_DYNAMIC_FILTERING, "true")
                .build();
    }
}
