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
package io.trino.sql.query;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.FUSE_GLOBAL_AGGREGATIONS_ENABLED;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.testing.TestingHandles.TEST_CATALOG_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestFuseGlobalAggregations
{
    // The keys have NULL and duplicates on both sides
    private static final Map<String, TestingTable> TABLES = ImmutableMap.of(
            "sales", new TestingTable(
                    ImmutableList.of("time_key", "amount"),
                    ImmutableList.of(
                            row(1L, 10L),
                            row(1L, 11L),
                            row(2L, 20L),
                            row(2L, null),
                            row(3L, 30L),
                            row(3L, 2L),
                            row(4L, 40L),
                            row(5L, 3L),
                            row(6L, 60L),
                            row(null, 70L),
                            row(null, null),
                            row(7L, 1L))),
            "times", new TestingTable(
                    ImmutableList.of("time_key", "hour", "minute"),
                    ImmutableList.of(
                            row(1L, 8L, 45L),
                            row(1L, 8L, 45L),
                            row(1L, 9L, 0L),
                            row(2L, 9L, 15L),
                            row(2L, null, 15L),
                            row(3L, 9L, null),
                            row(3L, 8L, null),
                            row(4L, 8L, 30L),
                            row(5L, null, null),
                            row(null, 8L, 45L))));

    private final QueryAssertions assertions;
    private final Session fuseSession;

    public TestFuseGlobalAggregations()
    {
        Session session = testSessionBuilder()
                .setCatalog(TEST_CATALOG_NAME)
                .setSchema(TINY_SCHEMA_NAME)
                .setSystemProperty(FUSE_GLOBAL_AGGREGATIONS_ENABLED, "false")
                .build();

        QueryRunner runner = new StandaloneQueryRunner(session);
        runner.installPlugin(new TpchPlugin());
        runner.createCatalog(TEST_CATALOG_NAME, "tpch", ImmutableMap.of("tpch.splits-per-node", "1"));

        runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                .withGetColumns(table -> TABLES.get(table.getTableName()).columns().stream()
                        .map(column -> new ColumnMetadata(column, BIGINT))
                        .collect(toImmutableList()))
                .withData(table -> TABLES.get(table.getTableName()).rows())
                .withGetTableStatistics(table -> TableStatistics.builder()
                        .setRowCount(Estimate.of(TABLES.get(table.getTableName()).rows().size()))
                        .build())
                .build()));
        runner.createCatalog("mock", "mock", ImmutableMap.of());

        assertions = new QueryAssertions(runner);
        fuseSession = Session.builder(session)
                .setSystemProperty(FUSE_GLOBAL_AGGREGATIONS_ENABLED, "true")
                .build();
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testEmptyBranch()
    {
        assertFused(
                """
                SELECT
                    (SELECT count(*) FROM orders WHERE orderkey < 0),
                    (SELECT sum(orderkey) FROM orders WHERE orderkey < 0),
                    (SELECT count(orderkey) FROM orders WHERE orderkey < 100)
                """);
    }

    @Test
    public void testOverlappingFiltersWithDistinct()
    {
        assertFused(
                """
                SELECT a.*, b.*
                FROM (
                    SELECT count(DISTINCT custkey), avg(custkey), count(custkey)
                    FROM orders
                    WHERE orderkey BETWEEN 1 AND 3000) a,
                (
                    SELECT count(DISTINCT custkey), avg(custkey), count(DISTINCT custkey) FILTER (WHERE custkey % 2 = 0)
                    FROM orders
                    WHERE orderkey BETWEEN 2000 AND 5000) b
                """);
    }

    @Test
    public void testExpressionFailingForOtherBranch()
    {
        // the division fails for a row that only the second branch reads
        assertFused(
                """
                SELECT
                    (SELECT sum(100 / (orderkey - 1)) FROM orders WHERE orderkey BETWEEN 2 AND 10),
                    (SELECT sum(orderkey) FROM orders WHERE orderkey <= 5)
                """);

        // the condition of the first branch is NULL for the row that its aggregation filter fails for
        assertFused(
                """
                SELECT
                    (SELECT sum(orderkey) FILTER (WHERE 10 / (orderkey - 3) > 0) + count(orderkey) FROM orders WHERE nullif(orderkey, 3) < 10),
                    (SELECT sum(orderkey) FROM orders WHERE nullif(orderkey, 5) < 20)
                """);

        // the cast fails for a value that the filter of the first branch removes
        assertFused(
                """
                SELECT
                    (SELECT max(CAST(CAST(orderkey AS decimal(38,0)) AS decimal(38,37))) FROM orders WHERE orderkey < 10),
                    (SELECT sum(orderkey) FROM orders WHERE orderkey < 100)
                """);
    }

    @Test
    public void testUnfilteredBranch()
    {
        assertFused(
                """
                SELECT
                    (SELECT max(orderkey) FROM orders),
                    (SELECT max(orderkey) FROM orders WHERE orderkey < 100),
                    (SELECT reduce_agg(orderkey, BIGINT '0', (a, b) -> a + b, (a, b) -> a + b) FROM orders WHERE orderkey < 50),
                    (SELECT count(*) + min(orderkey) FROM orders)
                """);
    }

    @Test
    public void testJoin()
    {
        // each condition is NULL for some of the rows that the other one accepts
        assertFused(
                2,
                """
                SELECT *
                FROM (
                    SELECT count(*), sum(amount), count(DISTINCT amount), count(amount) FILTER (WHERE amount > 10), max(hour + minute)
                    FROM mock.default.sales s JOIN mock.default.times t ON s.time_key = t.time_key
                    WHERE hour = 8)
                CROSS JOIN (
                    SELECT count(*), sum(amount), count(DISTINCT amount), min(hour + minute)
                    FROM mock.default.sales s JOIN mock.default.times t ON s.time_key = t.time_key
                    WHERE minute <= 30)
                """);

        // one branch reads all the rows
        assertFused(
                2,
                """
                SELECT *
                FROM (
                    SELECT count(*), sum(amount + hour)
                    FROM mock.default.sales s JOIN mock.default.times t ON s.time_key = t.time_key)
                CROSS JOIN (
                    SELECT count(*), sum(amount)
                    FROM mock.default.sales s JOIN mock.default.times t ON s.time_key = t.time_key
                    WHERE hour = 8)
                """);

        // the division fails for the rows that only the second branch reads
        assertFused(
                2,
                """
                SELECT *
                FROM (
                    SELECT sum(amount * (100 / minute))
                    FROM mock.default.sales s JOIN mock.default.times t ON s.time_key = t.time_key
                    WHERE minute BETWEEN 1 AND 30)
                CROSS JOIN (
                    SELECT sum(amount)
                    FROM mock.default.sales s JOIN mock.default.times t ON s.time_key = t.time_key
                    WHERE minute < 20)
                """);

        // both sides read the same table, with the same columns in different roles
        assertFused(
                2,
                """
                SELECT *
                FROM (
                    SELECT count(*), sum(a.time_key), sum(b.amount)
                    FROM mock.default.sales a JOIN mock.default.sales b ON a.amount = b.time_key
                    WHERE b.amount < 25)
                CROSS JOIN (
                    SELECT count(*), sum(a.time_key), sum(b.amount)
                    FROM mock.default.sales a JOIN mock.default.sales b ON a.amount = b.time_key
                    WHERE b.amount > 15)
                """);
    }

    private void assertFused(@Language("SQL") String query)
    {
        assertFused(1, query);
    }

    private void assertFused(int expectedScans, @Language("SQL") String query)
    {
        Plan plan = assertions.getQueryRunner().executeWithPlan(fuseSession, query).queryPlan().orElseThrow();
        assertThat(searchFrom(plan.getRoot()).whereIsInstanceOfAny(TableScanNode.class).count()).isEqualTo(expectedScans);

        assertThat(assertions.query(fuseSession, query))
                .matches(assertions.getDefaultSession(), query);
    }

    private static List<Long> row(Long... values)
    {
        // ImmutableList does not support NULL
        return Arrays.asList(values);
    }

    private record TestingTable(List<String> columns, List<List<?>> rows) {}
}
