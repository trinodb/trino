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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableMap;
import com.google.inject.Key;
import io.trino.Session;
import io.trino.memory.LocalMemoryManager;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.StandaloneQueryRunner;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY_PER_NODE;
import static io.trino.SystemSessionProperties.SPILL_ENABLED;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.execution.TestingV2Tasks.assertCompleted;
import static io.trino.execution.v2.V2SessionProperties.V2_RADIX_AGGREGATION_ENABLED;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/// Each query must give the rows that the ordinary aggregation gives.
// The checks of the memory pool require one query at a time.
@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
final class TestRadixAggregation
{
    // 3.6 million rows, of which each scan driver has far more than the groups its local table holds
    private static final String MANY_ROWS = "(SELECT l.*, copy FROM lineitem l CROSS JOIN UNNEST(sequence(0, 59)) t(copy))";

    @TempDir
    private static Path spillDirectory;

    private StandaloneQueryRunner runner;

    @BeforeAll
    void setupRunner()
    {
        Session session = Session.builder(TEST_SESSION)
                .setCatalog("tpch")
                .setSchema("tiny")
                .setSystemProperty(TASK_CONCURRENCY, "4")
                .build();
        runner = new StandaloneQueryRunner(session, builder -> builder
                .addProperty("experimental.v2-execution-enabled", "true")
                .addProperty("spiller-spill-path", spillDirectory.toString())
                .addProperty("spiller-max-used-space-threshold", "1.0"));
        runner.installPlugin(new TpchPlugin());
        runner.createCatalog("tpch", "tpch", ImmutableMap.of("tpch.splits-per-node", "6", "tpch.partitioning-enabled", "false", "tpch.double-type-mapping", "DECIMAL"));
    }

    @AfterAll
    void teardownRunner()
    {
        if (runner != null) {
            runner.close();
            runner = null;
        }
    }

    @AfterEach
    void assertMemoryPoolEmpty()
    {
        var pool = runner.getCoordinator().getInstance(Key.get(LocalMemoryManager.class)).getMemoryPool();
        assertEventually(() -> {
            assertThat(pool.getReservedBytes()).isZero();
            assertThat(pool.getReservedRevocableBytes()).isZero();
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // Few groups
            "SELECT linenumber, count(*), sum(extendedprice) FROM lineitem GROUP BY linenumber",
            "SELECT orderkey, sum(quantity) FROM lineitem GROUP BY orderkey",
            // Every row is a group
            "SELECT count(*), sum(n), sum(s) FROM (SELECT orderkey, linenumber, copy, count(*) n, sum(quantity) s FROM " + MANY_ROWS + " GROUP BY orderkey, linenumber, copy)",
            // More groups than the local tables hold, with many rows each
            "SELECT partkey, suppkey, count(*), sum(quantity), avg(discount) FROM " + MANY_ROWS + " GROUP BY partkey, suppkey",
            // Half of the rows are in one group
            "SELECT count(*), sum(n), max(n), sum(s) FROM (SELECT IF(copy % 2 = 0, orderkey * 60 + copy, -1), count(*) n, sum(extendedprice) s FROM " + MANY_ROWS + " GROUP BY 1)",
            // The kinds of keys
            "SELECT CAST(linenumber AS tinyint), CAST(partkey % 100 AS smallint), CAST(suppkey AS integer) - 50, shipdate, orderkey, count(*) FROM lineitem GROUP BY 1, 2, 3, 4, 5",
            "SELECT CAST(shipdate AS timestamp(3)), quantity, count(*) FROM lineitem GROUP BY 1, 2",
            "SELECT orderkey, partkey, suppkey, orderkey + 1, CAST(linenumber AS bigint), count(*) FROM lineitem GROUP BY 1, 2, 3, 4, 5",
            // Null keys
            "SELECT nullif(partkey % 7, 0), nullif(suppkey % 5, 0), count(*), sum(quantity) FROM lineitem GROUP BY 1, 2",
            "SELECT nullif(orderkey, 1), IF(linenumber > 2, orderkey * 10 + linenumber), count(*) FROM lineitem GROUP BY 1, 2",
            // The partial aggregation applies the filter and the distinct mark
            "SELECT linenumber, count(*) FILTER (WHERE suppkey > 50), sum(quantity) FROM lineitem GROUP BY linenumber",
            "SELECT linenumber, count(DISTINCT partkey), sum(DISTINCT suppkey), sum(quantity) FROM lineitem GROUP BY linenumber",
            // No aggregation, and no rows
            "SELECT DISTINCT partkey, suppkey FROM lineitem",
            "SELECT orderkey, sum(quantity) FROM lineitem WHERE orderkey < 0 GROUP BY orderkey",
    })
    void testSameRows(@Language("SQL") String sql)
    {
        assertSameRows(sql);
    }

    @ParameterizedTest
    // Groups that fit in the local tables, and groups that do not
    @ValueSource(strings = {"linenumber", "orderkey * 10 + linenumber"})
    void testFunctions(String key)
    {
        for (String functions : new String[] {
                // Doubles of whole numbers have the same sum in any order
                "count(*), count(big), count(text), sum(big), avg(big), min(big), max(big), sum(real_number), avg(real_number), min(day), max(day), min(small), max(small)",
                "sum(short_decimal), avg(short_decimal), min(short_decimal), max(short_decimal), sum(small_decimal), avg(small_decimal), sum(long_decimal), avg(long_decimal)",
        }) {
            assertSameRows(
                    """
                    SELECT k, %2$s
                    FROM (
                        SELECT
                            %1$s k,
                            nullif(partkey - 1000, 5) big,
                            IF(suppkey %% 2 = 0, comment) text,
                            IF(suppkey %% 3 = 0, CAST(partkey AS double)) real_number,
                            IF(suppkey %% 5 > 0, quantity - 25) short_decimal,
                            IF(suppkey %% 5 > 0, CAST(quantity - 25 AS decimal(7, 2))) small_decimal,
                            IF(suppkey %% 7 > 0, CAST(extendedprice AS decimal(38, 2)) * -1) long_decimal,
                            IF(suppkey %% 11 > 0, shipdate) day,
                            IF(suppkey %% 13 > 0, CAST(linenumber AS smallint)) small
                        FROM lineitem)
                    GROUP BY k
                    """.formatted(key, functions));
        }
        assertSameRows("SELECT %s, sum(v), avg(v), min(v), max(v), count(v) FROM (SELECT *, CAST(NULL AS bigint) v FROM lineitem) GROUP BY 1".formatted(key));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // A key and functions without a fixed size
            "SELECT shipmode, count(*), sum(quantity) FROM lineitem GROUP BY shipmode",
            "SELECT linenumber, count(*), min(shipmode) FROM lineitem GROUP BY linenumber",
            // Too many words for a row
            "SELECT orderkey, partkey, suppkey, orderkey + 1, partkey + 1, suppkey + 1, count(*) FROM lineitem GROUP BY 1, 2, 3, 4, 5, 6",
            // The window needs all rows of a part on one driver, so the local exchange partitions on less than the grouping keys
            "SELECT partkey, suppkey, sum(count(*)) OVER (PARTITION BY partkey) FROM lineitem GROUP BY partkey, suppkey",
            "SELECT linenumber, approx_distinct(partkey) FROM lineitem GROUP BY linenumber",
            "SELECT linenumber, max(partkey, 3) FROM lineitem GROUP BY linenumber",
            "SELECT linenumber, array_agg(partkey ORDER BY orderkey, linenumber) FROM lineitem GROUP BY linenumber",
            "SELECT linenumber, suppkey, count(*), sum(quantity) FROM lineitem GROUP BY GROUPING SETS ((linenumber), (suppkey), ())",
    })
    void testUnsupportedAggregations(@Language("SQL") String sql)
    {
        MaterializedResultWithPlan actual = runner.executeWithPlan(radix(), sql);
        assertCompleted(runner, actual.queryId());
        assertThat(usesRadixAggregation(actual)).isFalse();
        assertEqualsIgnoreOrder(actual.result().getMaterializedRows(), runner.execute(ordinary(), sql).getMaterializedRows());
    }

    // The buffered rows could make a query fail that the ordinary aggregation completes
    @Test
    void testWithoutSpill()
    {
        Session session = Session.builder(radix())
                .setSystemProperty(SPILL_ENABLED, "false")
                .build();
        MaterializedResultWithPlan actual = runner.executeWithPlan(session, "SELECT partkey, suppkey, count(*) FROM lineitem GROUP BY partkey, suppkey");
        assertCompleted(runner, actual.queryId());
        assertThat(usesRadixAggregation(actual)).isFalse();
    }

    // The rows do not fit in memory, so the query spills them
    @Test
    void testMemoryPressure()
    {
        @Language("SQL") String sql = "SELECT count(*), sum(n), sum(s), sum(a), sum(m) " +
                "FROM (SELECT orderkey * 60 + copy k, linenumber, count(*) n, sum(extendedprice) s, avg(quantity) a, max(partkey) m FROM " + MANY_ROWS + " GROUP BY 1, 2)";
        Session session = Session.builder(radix())
                .setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, "160MB")
                .build();
        MaterializedResultWithPlan actual = runner.executeWithPlan(session, sql);
        assertCompleted(runner, actual.queryId());
        assertThat(usesRadixAggregation(actual)).isTrue();
        assertThat(actual.result().getMaterializedRows()).isEqualTo(runner.execute(ordinary(), sql).getMaterializedRows());
        assertThat(spilledBytes(actual)).isPositive();
    }

    private void assertSameRows(@Language("SQL") String sql)
    {
        MaterializedResultWithPlan actual = runner.executeWithPlan(radix(), sql);
        assertCompleted(runner, actual.queryId());
        assertThat(usesRadixAggregation(actual)).isTrue();
        // The ordinary aggregation took no rows
        assertThat(spilledBytes(actual)).isZero();
        assertEqualsIgnoreOrder(actual.result().getMaterializedRows(), runner.execute(ordinary(), sql).getMaterializedRows());
    }

    private Session radix()
    {
        return Session.builder(runner.getDefaultSession())
                .setSystemProperty(V2_RADIX_AGGREGATION_ENABLED, "true")
                .setSystemProperty(SPILL_ENABLED, "true")
                .build();
    }

    private Session ordinary()
    {
        return Session.builder(runner.getDefaultSession())
                .setSystemProperty(V2_RADIX_AGGREGATION_ENABLED, "false")
                .build();
    }

    private long spilledBytes(MaterializedResultWithPlan query)
    {
        return runner.getCoordinator().getQueryManager().getFullQueryInfo(query.queryId()).getQueryStats().getSpilledDataSize().toBytes();
    }

    private boolean usesRadixAggregation(MaterializedResultWithPlan query)
    {
        return runner.getCoordinator().getQueryManager().getFullQueryInfo(query.queryId()).getQueryStats().getOperatorSummaries().stream()
                .anyMatch(operator -> operator.getOperatorType().equals("RadixAggregationOperator"));
    }
}
