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
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SemiJoinNode;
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
import java.util.Objects;
import java.util.stream.LongStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.COLUMNAR_FILTER_EVALUATION_ENABLED;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.V2_OPTIMIZER_ENABLED;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

/**
 * Checks how often the V2 optimizer reads the tables of queries that it can compute with other joins and aggregations than
 * those they are written with, and that the queries return the same rows as with the default optimizer.
 */
@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestCascadesQueryShapes
{
    // The columns have NULL and duplicates, and some items of each table are missing in the other one
    private static final Map<String, TestingTable> TABLES = ImmutableMap.of(
            "sales", new TestingTable(
                    ImmutableList.of("item", "store", "amount"),
                    ImmutableList.of(
                            row(1L, 1L, 10L),
                            row(1L, 1L, 10L),
                            row(1L, 2L, 30L),
                            row(2L, 1L, 20L),
                            row(2L, null, null),
                            row(3L, 1L, 5L),
                            row(3L, 1L, 6L),
                            row(4L, null, 40L),
                            row(4L, null, 50L),
                            row(5L, 3L, 1L),
                            row(5L, 4L, 1L),
                            row(null, 1L, 70L),
                            row(null, 2L, 1L),
                            row(null, null, null))),
            "items", new TestingTable(
                    ImmutableList.of("item", "category"),
                    ImmutableList.of(
                            row(1L, 1L),
                            row(1L, 2L),
                            row(2L, 1L),
                            row(3L, null),
                            row(3L, 2L),
                            row(3L, 2L),
                            row(4L, 3L),
                            row(6L, 1L),
                            row(null, 1L))),
            // Has so many rows that comparing all pairs of them costs more than reading them again
            "visits", new TestingTable(
                    ImmutableList.of("visitor", "referrer", "day"),
                    LongStream.range(0, 2000)
                            .mapToObj(i -> row(i % 7 == 0 ? null : i % 500, i % 5 == 0 ? null : i * 7 % 400, i % 11 == 0 ? null : i % 10))
                            .collect(toImmutableList())),
            "no_visits", new TestingTable(ImmutableList.of("visitor", "referrer"), ImmutableList.of()));

    private final QueryAssertions assertions;
    private final Session v2Optimizer;

    public TestCascadesQueryShapes()
    {
        Session session = testSessionBuilder()
                .setSystemProperty(V2_EXECUTION_ENABLED, "false")
                .setCatalog("mock")
                .setSchema("default")
                .build();
        QueryRunner runner = new StandaloneQueryRunner(session, builder -> builder.addProperty("experimental.v2-execution-enabled", "true"));
        runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                .withGetColumns(table -> TABLES.get(table.getTableName()).columns().stream()
                        .map(column -> new ColumnMetadata(column, BIGINT))
                        .collect(toImmutableList()))
                .withData(table -> TABLES.get(table.getTableName()).rows())
                .withGetTableStatistics(table -> TABLES.get(table.getTableName()).statistics())
                .build()));
        runner.createCatalog("mock", "mock", ImmutableMap.of());
        assertions = new QueryAssertions(runner);
        v2Optimizer = Session.builder(session)
                .setSystemProperty(V2_OPTIMIZER_ENABLED, "true")
                .build();
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testAggregationOfGroupsOfSubquery()
    {
        // The items repeat the groups of the subquery as often as they repeat the sales
        assertReads(
                """
                SELECT i.category, s.item, sum(s.amount)
                FROM items i JOIN sales s ON i.item = s.item
                WHERE s.item IN (SELECT item FROM sales GROUP BY item HAVING sum(amount) > 15)
                GROUP BY i.category, s.item
                """,
                "items",
                "sales");
        assertReads(
                """
                SELECT i.category, count(*), count(s.amount), min(s.amount), max(s.amount), max(i.item), count(DISTINCT i.item)
                FROM items i JOIN sales s ON i.item = s.item
                WHERE i.item IN (SELECT item FROM sales GROUP BY item HAVING count(*) > 1 AND count(amount) > 0 AND min(amount) < 50 AND max(amount) > 5)
                GROUP BY i.category
                """,
                "items",
                "sales");
        assertReads("SELECT s.item, total, sum(amount) FROM sales s JOIN (SELECT item, sum(amount) total FROM sales GROUP BY item) t ON s.item = t.item GROUP BY s.item, total", "sales");
        // The key of the group without an item does not match
        assertReads("SELECT item, count(*) FROM sales WHERE item IN (SELECT item FROM sales GROUP BY item HAVING count(*) > 2) GROUP BY item", "sales");
        assertReads("SELECT DISTINCT item FROM sales WHERE item IN (SELECT item FROM sales GROUP BY item HAVING count(*) > 1)", "sales");
        // The count of no groups is zero
        assertReads("SELECT count(*), sum(amount) FROM sales WHERE item IN (SELECT item FROM sales GROUP BY item HAVING count(*) + sum(amount) > 1000 AND sum(amount) > 0)", "sales");
        // The same predicate on the sales, and one on the key
        assertReads("SELECT item, sum(amount) FROM sales WHERE store = 1 AND item > 1 AND item IN (SELECT item FROM sales WHERE store = 1 GROUP BY item HAVING sum(amount) > 10) GROUP BY item", "sales");
        assertReads("SELECT s.item, s.store, sum(amount) FROM sales s JOIN (SELECT item, store FROM sales GROUP BY item, store HAVING sum(amount) > 15) t ON s.item = t.item AND s.store = t.store GROUP BY s.item, s.store", "sales");
    }

    @Test
    public void testAggregationOfOtherRowsThanSubquery()
    {
        // The subquery and the outer query select other rows
        assertReads("SELECT item, sum(amount) FROM sales WHERE store = 1 AND item IN (SELECT item FROM sales GROUP BY item HAVING sum(amount) > 15) GROUP BY item", "sales", "sales");
        assertReads("SELECT item, sum(amount) FROM sales WHERE item IN (SELECT item FROM sales WHERE store = 1 GROUP BY item HAVING sum(amount) > 15) GROUP BY item", "sales", "sales");
        // The groups do not have the store of a sale, the number of sales for the sum of another table, or an average
        assertReads("SELECT store, sum(amount) FROM sales WHERE item IN (SELECT item FROM sales GROUP BY item HAVING sum(amount) > 15) GROUP BY store", "sales", "sales");
        assertReads("SELECT sum(s.amount), sum(i.category) FROM items i JOIN sales s ON i.item = s.item WHERE s.item IN (SELECT item FROM sales GROUP BY item HAVING sum(amount) > 15)", "items", "sales", "sales");
        assertReads("SELECT avg(amount) FROM sales WHERE item IN (SELECT item FROM sales GROUP BY item HAVING avg(amount) > 15)", "sales", "sales");
        // Only one of the keys of the groups is joined
        assertReads("SELECT s.item, sum(amount) FROM sales s JOIN (SELECT item, store FROM sales GROUP BY item, store HAVING sum(amount) > 5) t ON s.item = t.item GROUP BY s.item", "sales", "sales");
        // The sale is joined on another column than the key of its group
        assertReads("SELECT sum(amount) FROM sales WHERE store IN (SELECT item FROM sales GROUP BY item HAVING sum(amount) > 15)", "sales", "sales");
    }

    @Test
    public void testSubqueriesThatAreMerged()
    {
        // Some keys of the items and the sales are NULL, and some match in both subqueries
        assertJoins("SELECT item, category FROM items i WHERE EXISTS (SELECT * FROM sales s WHERE s.item = i.item AND amount > 20) OR EXISTS (SELECT * FROM sales s WHERE s.store = i.item AND amount < 6)", 1);
        assertJoins("SELECT category FROM items WHERE item IN (SELECT item FROM sales WHERE amount > 20) OR item IN (SELECT store FROM sales)", 1);
        assertJoins("SELECT category FROM items i WHERE item IN (SELECT item FROM sales WHERE amount > 20) OR EXISTS (SELECT * FROM sales s WHERE s.store = i.item) OR item IN (SELECT amount FROM sales)", 1);
        assertJoins("SELECT count(*) FROM items i WHERE EXISTS (SELECT * FROM sales s WHERE s.item = coalesce(i.item, 5)) OR coalesce(i.item, 5) IN (SELECT store FROM sales)", 1);
        // The same keys in another order
        assertJoins("SELECT item FROM items i WHERE EXISTS (SELECT * FROM sales s WHERE s.item = i.item AND s.store = i.category) OR EXISTS (SELECT * FROM sales s WHERE i.category = s.item AND i.item = s.store)", 1);
        assertJoins("SELECT item FROM items i WHERE category IN (SELECT store FROM sales s WHERE s.item = i.item) OR EXISTS (SELECT * FROM sales s WHERE i.category = s.item AND i.item = s.store)", 1);
        // Another subquery stays between them, or is in one of them
        assertJoins("SELECT item FROM items i WHERE (item IN (SELECT item FROM sales WHERE amount > 20) OR item IN (SELECT store FROM sales)) AND category NOT IN (SELECT amount FROM sales WHERE amount IS NOT NULL) AND category > 0", 2);
        assertJoins("SELECT category FROM items WHERE item IN (SELECT item FROM sales WHERE store IN (SELECT category FROM items WHERE item = 3)) OR item IN (SELECT store FROM sales)", 2);
    }

    @Test
    public void testSubqueriesThatAreNotMerged()
    {
        for (String condition : List.of(
                // Other keys
                "item IN (SELECT item FROM sales WHERE amount > 20) OR category IN (SELECT store FROM sales)",
                "EXISTS (SELECT * FROM sales s WHERE s.item = i.item AND s.store = i.category) OR EXISTS (SELECT * FROM sales s WHERE s.item = i.item)",
                "EXISTS (SELECT * FROM sales s WHERE s.item = i.item AND s.store > i.category) OR EXISTS (SELECT * FROM sales s WHERE s.item = i.item AND s.amount > i.category)",
                // The rows of a key with several columns can have a NULL
                "(item, category) IN (SELECT item, store FROM sales) OR (item, category) IN (SELECT store, item FROM sales)",
                // A row without a match passes
                "item IN (SELECT item FROM sales WHERE amount > 20) OR item NOT IN (SELECT store FROM sales WHERE store > 2)",
                "item IN (SELECT item FROM sales WHERE amount > 20) OR item IN (SELECT store FROM sales) OR category = 1",
                "(item IN (SELECT item FROM sales WHERE amount > 20) OR item IN (SELECT store FROM sales)) IS NULL",
                // The query needs to know which one matches
                "(item IN (SELECT item FROM sales WHERE amount > 20) OR item IN (SELECT store FROM sales)) AND (item IN (SELECT item FROM sales WHERE amount > 20) OR category = 1)")) {
            assertSameResults("SELECT item, category FROM items i WHERE " + condition);
        }
        // The value can overflow, and the query may not need it
        assertJoins("SELECT item FROM items i WHERE EXISTS (SELECT * FROM sales s WHERE s.item = i.item + 1) OR EXISTS (SELECT * FROM sales s WHERE s.store = i.item + 1)", 2);
        assertSameResults("SELECT item, item IN (SELECT item FROM sales WHERE amount > 20) FROM items WHERE item IN (SELECT item FROM sales WHERE amount > 20) OR item IN (SELECT store FROM sales)");
    }

    @Test
    public void testBoundsFromComparisons()
    {
        for (String query : List.of(
                "SELECT * FROM sales WHERE item < store AND store <= 2",
                "SELECT * FROM sales WHERE item <= store AND store <= amount AND amount <= 20 AND item >= 1",
                "SELECT * FROM sales WHERE item < store AND store < 2 AND item > 3",
                "SELECT * FROM sales s JOIN items i ON s.item = i.item AND s.store < i.category WHERE i.category <= 2",
                "SELECT * FROM sales s JOIN items i ON s.store < i.category WHERE i.category <= 2",
                "SELECT * FROM items i LEFT JOIN sales s ON s.item = i.item AND s.store < i.category WHERE i.category <= 2 OR i.category IS NULL",
                "SELECT * FROM items i LEFT JOIN sales s ON s.item = i.item AND s.store < i.category AND s.store > 1",
                "SELECT * FROM sales s RIGHT JOIN items i ON s.item = i.item AND s.store < i.category AND i.category <= 2",
                "SELECT * FROM (SELECT * FROM items WHERE category <= 2) i FULL JOIN sales s ON s.item = i.item AND s.store < i.category",
                "SELECT * FROM items i WHERE category <= 2 AND EXISTS (SELECT * FROM sales s WHERE s.item = i.item AND s.store < i.category)",
                "SELECT * FROM items i WHERE NOT EXISTS (SELECT * FROM sales s WHERE s.item = i.item AND s.store < i.category AND i.category <= 2)",
                "SELECT * FROM (VALUES 1e0, nan(), NULL) a(x) JOIN (VALUES 2e0, 5e0, nan(), NULL) b(y) ON x < y OR x >= y WHERE y <= 2e0",
                "SELECT * FROM (VALUES 1e0, nan(), NULL) a(x) JOIN (VALUES 2e0, 5e0, nan(), NULL) b(y) ON x <= y WHERE y <= 5e0")) {
            assertSameResults(query);
        }
    }

    @Test
    public void testSubqueryThatFailsForOtherRows()
    {
        // Every item in the sales has several of them, but the query only reads an item without sales
        for (String subquery : List.of(
                "EXISTS (SELECT * FROM (SELECT * FROM sales a WHERE a.item = i.item) a WHERE a.amount > (SELECT b.amount FROM sales b WHERE b.item = i.item))",
                "0 < (SELECT count(DISTINCT a.store) FROM (SELECT * FROM sales a WHERE a.item = i.item) a WHERE a.amount > (SELECT b.amount FROM sales b WHERE b.item = i.item))",
                "EXISTS (SELECT * FROM (SELECT * FROM sales a WHERE a.item = i.item) a WHERE a.amount >= (SELECT b.amount FROM sales b WHERE b.item = i.item AND b.store = a.store))")) {
            assertThat(assertions.query(v2Optimizer, "SELECT item, " + subquery + " FROM items i WHERE item - category = 5"))
                    .matches("VALUES (BIGINT '6', false)");
        }

        // The first item has no sale to join it with
        for (String condition : List.of("ON 10 / (i.item - 1) > 1", "ON true WHERE 10 / (i.item - 1) > 1")) {
            // A filter that reads one row at a time evaluates the condition also if the comparison with the amount is null
            for (String columnarFilter : List.of("true", "false")) {
                Session session = Session.builder(v2Optimizer)
                        .setSystemProperty(COLUMNAR_FILTER_EVALUATION_ENABLED, columnarFilter)
                        .build();
                assertThat(assertions.query(session, "SELECT item, sales FROM items i JOIN LATERAL (SELECT count(*) sales FROM sales s WHERE s.amount < i.item HAVING count(*) > 0) " + condition))
                        .matches("VALUES (BIGINT '2', BIGINT '3'), (3, 3), (3, 3), (3, 3), (4, 3), (6, 4)");
            }
        }
    }

    @Test
    public void testFieldOfFailedRow()
    {
        // The row is null if any of its fields fails
        assertThat(assertions.query(v2Optimizer, "SELECT item, TRY_CAST(ROW(item, IF(item = 4, 'x', '1')) AS ROW(a integer, b integer)).a FROM sales WHERE store = 1 OR amount = 40"))
                .matches("VALUES (BIGINT '1', 1), (1, 1), (2, 2), (3, 3), (3, 3), (4, NULL), (NULL, NULL)");
    }

    @Test
    public void testDistinctOfSortedArray()
    {
        // Both zeros are equal, and the first one of the sorted array stays
        assertThat(assertions.query(v2Optimizer, "SELECT 1 / array_distinct(array_sort(ARRAY[item * 0e0, item * -0e0], (a, b) -> IF(1 / a < 1 / b, -1, 1)))[1] FROM sales WHERE amount = 20"))
                .matches("VALUES -infinity()");
        // The comparator fails for equal elements
        assertThat(assertions.query(v2Optimizer, "SELECT array_distinct(array_sort(ARRAY[item, item], (a, b) -> CAST(1 / (a - b) AS integer))) FROM sales WHERE amount = 20"))
                .failure().hasMessage("Division by zero");
    }

    @Test
    public void testPredicateThatFailsForRowsOutsideOfSample()
    {
        assertThat(assertions.query(v2Optimizer, "SELECT item FROM (SELECT * FROM sales TABLESAMPLE BERNOULLI (0.0000000001)) WHERE 1 / (amount - amount) > 0"))
                .returnsEmptyResult();
    }

    @Test
    public void testJoinsThatAreSplit()
    {
        // Some pairs match in several ways, and for some of the others one of the conditions is NULL
        assertJoins("SELECT a.day, b.day, a.visitor, b.visitor FROM visits a JOIN visits b ON a.visitor = b.visitor OR a.referrer = b.referrer", 2);
        assertJoins("SELECT count(*), count(a.day), sum(b.visitor) FROM visits a, visits b WHERE a.visitor = b.referrer OR (a.referrer = b.visitor AND a.day < b.day)", 2);
        assertJoins("SELECT count(*), sum(a.day) FROM visits a, visits b WHERE a.visitor IN (b.visitor, b.referrer)", 2);
        assertJoins("SELECT count(*), sum(a.day) FROM visits a, visits b WHERE a.visitor = b.visitor OR a.referrer = b.referrer OR a.day = b.visitor", 3);
        // Other conditions hold for all pairs
        assertJoins("SELECT count(*), sum(a.day) FROM visits a, visits b WHERE (a.visitor = b.visitor OR a.referrer = b.referrer) AND a.day <> b.day AND (a.day > 3 OR b.day IS NULL)", 2);
        assertJoins("SELECT count(*), sum(a.total) FROM (SELECT visitor, max(referrer) referrer, count(*) total FROM visits GROUP BY visitor, day) a, visits b WHERE a.visitor = b.visitor OR a.referrer = b.referrer", 2);
    }

    @Test
    public void testJoinsThatAreNotSplit()
    {
        // One of the conditions has no equality of both inputs
        assertJoins("SELECT count(*) FROM visits a, visits b WHERE a.visitor = b.visitor OR a.referrer < b.referrer - 390", 1);
        assertJoins("SELECT count(*) FROM visits a, visits b WHERE a.visitor = b.visitor OR a.day = 3", 1);
        // An equality is part of all conditions, or there are few pairs
        assertJoins("SELECT count(*) FROM visits a, visits b WHERE (a.visitor = b.visitor AND a.day = 1) OR (a.visitor = b.visitor AND b.day = 2)", 1);
        assertJoins("SELECT s.item, i.item FROM sales s, items i WHERE s.item = i.item OR s.store = i.category", 1);
        assertJoins("SELECT count(*) FROM no_visits a, no_visits b WHERE a.visitor = b.visitor OR a.referrer = b.referrer", 1);
        // A row without a match is in the output once
        assertJoins("SELECT count(*), count(b.day) FROM visits a LEFT JOIN visits b ON a.visitor = b.visitor OR a.referrer = b.referrer", 1);
        // Each of the joins would use another random value, or fail for other rows
        assertThat(joins("SELECT count(*) FROM (SELECT visitor, random() r FROM visits) a, visits b WHERE a.visitor = b.visitor OR a.r = b.referrer")).hasSize(1);
        assertJoins("SELECT count(*) FROM visits a, visits b WHERE a.visitor = b.visitor OR a.referrer / (b.day + 1) = b.referrer / (a.day + 1)", 1);
    }

    private void assertJoins(@Language("SQL") String query, int joins)
    {
        assertThat(joins(query))
                .as("%s%n%s", query, assertions.execute(v2Optimizer, "EXPLAIN " + query).getOnlyValue())
                .hasSize(joins);
        assertSameResults(query);
    }

    private List<PlanNode> joins(@Language("SQL") String query)
    {
        PlanNode plan = assertions.getQueryRunner().executeWithPlan(v2Optimizer, query).queryPlan().orElseThrow().getRoot();
        return searchFrom(plan).whereIsInstanceOfAny(JoinNode.class, SemiJoinNode.class).findAll();
    }

    /**
     * @param tables the tables that the plan reads, in alphabetical order, once for each time it reads them
     */
    private void assertReads(@Language("SQL") String query, String... tables)
    {
        PlanNode plan = assertions.getQueryRunner().executeWithPlan(v2Optimizer, query).queryPlan().orElseThrow().getRoot();
        assertThat(searchFrom(plan).whereIsInstanceOfAny(TableScanNode.class).findAll().stream()
                .map(scan -> ((MockConnectorTableHandle) ((TableScanNode) scan).getTable().connectorHandle()).getTableName().getTableName())
                .sorted())
                .as("%s%n%s", query, assertions.execute(v2Optimizer, "EXPLAIN " + query).getOnlyValue())
                .containsExactly(tables);
        assertSameResults(query);
    }

    private void assertSameResults(@Language("SQL") String query)
    {
        assertThat(assertions.query(v2Optimizer, query))
                .matches(assertions.getDefaultSession(), query);
    }

    private static List<Long> row(Long... values)
    {
        // ImmutableList does not support NULL
        return Arrays.asList(values);
    }

    private record TestingTable(List<String> columns, List<List<?>> rows)
    {
        TableStatistics statistics()
        {
            TableStatistics.Builder statistics = TableStatistics.builder()
                    .setRowCount(Estimate.of(rows.size()));
            if (rows.isEmpty()) {
                return statistics.build();
            }
            for (int column = 0; column < columns.size(); column++) {
                int index = column;
                long nulls = rows.stream().filter(row -> row.get(index) == null).count();
                long distinct = rows.stream().map(row -> row.get(index)).filter(Objects::nonNull).distinct().count();
                statistics.setColumnStatistics(
                        new MockConnectorColumnHandle(columns.get(column), BIGINT),
                        ColumnStatistics.builder()
                                .setNullsFraction(Estimate.of((double) nulls / rows.size()))
                                .setDistinctValuesCount(Estimate.of(distinct))
                                .build());
            }
            return statistics.build();
        }
    }
}
