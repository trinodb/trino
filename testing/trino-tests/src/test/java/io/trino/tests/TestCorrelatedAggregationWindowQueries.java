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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.Resources;
import io.trino.Session;
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.plugin.tpcds.TpcdsPlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.io.Resources.getResource;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.CORRELATED_AGGREGATION_WINDOWS_ENABLED;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.V2_OPTIMIZER_ENABLED;
import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/**
 * Checks that correlated subqueries that the V2 optimizer computes with a window function over the rows of the outer query
 * return the rows that they return when the subquery reads its tables again, on one node and on several.
 */
@TestInstance(PER_CLASS)
final class TestCorrelatedAggregationWindowQueries
{
    private static final int RANDOM_QUERIES = 300;

    // The keys have NULL and duplicates, and some keys of each table are missing in the other one
    private static final Map<String, TestingTable> TABLES = ImmutableMap.of(
            "sales", new TestingTable(
                    ImmutableList.of("item", "store", "amount"),
                    ImmutableList.of(
                            row(1L, 1L, 10L),
                            row(1L, 1L, 10L),
                            row(1L, 2L, 30L),
                            row(2L, 1L, 20L),
                            row(2L, 2L, null),
                            row(2L, 3L, 7L),
                            row(3L, 1L, 5L),
                            row(4L, null, 40L),
                            row(5L, 5L, 6L),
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
                            row(5L, 1L),
                            row(6L, 2L),
                            row(null, 1L))));

    private static final List<String> TPC_QUERIES = ImmutableList.of(
            "tpch/q02",
            "tpch/q11",
            "tpch/q17",
            "tpcds/q01",
            "tpcds/q06",
            "tpcds/q30",
            "tpcds/q32",
            "tpcds/q81",
            "tpcds/q92");

    private final Map<Integer, QueryRunner> runners = new HashMap<>();

    @BeforeAll
    void setUp()
            throws Exception
    {
        for (int nodes : List.of(1, 3)) {
            QueryRunner runner = DistributedQueryRunner.builder(testSessionBuilder().setCatalog("mock").setSchema("default").build())
                    .addExtraProperty("experimental.v2-execution-enabled", "true")
                    .setWorkerCount(nodes - 1)
                    .build();
            runner.installPlugin(new TpchPlugin());
            runner.createCatalog("tpch", "tpch", ImmutableMap.of());
            runner.installPlugin(new TpcdsPlugin());
            runner.createCatalog("tpcds", "tpcds", ImmutableMap.of());
            runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                    .withGetColumns(table -> TABLES.get(table.getTableName()).columns().stream()
                            .map(column -> new ColumnMetadata(column, BIGINT))
                            .collect(toImmutableList()))
                    .withData(table -> TABLES.get(table.getTableName()).rows())
                    .withGetTableStatistics(table -> TABLES.get(table.getTableName()).statistics())
                    .build()));
            runner.createCatalog("mock", "mock", ImmutableMap.of());
            runners.put(nodes, runner);
        }
    }

    @AfterAll
    void tearDown()
    {
        runners.values().forEach(QueryRunner::close);
        runners.clear();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 3})
    void testTpcQueries(int nodes)
            throws IOException
    {
        for (String query : TPC_QUERIES) {
            String benchmark = query.substring(0, query.indexOf('/'));
            Session session = testSessionBuilder()
                    .setCatalog(benchmark)
                    .setSchema("tiny")
                    .build();
            boolean windowed = assertSameResults(runners.get(nodes), session, readQuery(query));
            // The subquery of q11 aggregates all rows, which a window would compute in a single thread
            assertThat(windowed).as(query).isEqualTo(!query.equals("tpch/q11"));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 3})
    void testRandomQueries(int nodes)
    {
        Session session = testSessionBuilder()
                .setCatalog("mock")
                .setSchema("default")
                .build();
        Random random = new Random(nodes);
        int windowed = 0;
        for (int i = 0; i < RANDOM_QUERIES; i++) {
            if (assertSameResults(runners.get(nodes), session, randomQuery(random))) {
                windowed++;
            }
        }
        // Many of the random subqueries have other filters or joins than the outer query
        assertThat(windowed).isGreaterThan(RANDOM_QUERIES / 5);
    }

    /**
     * Returns whether the plan computes the subquery with a window.
     */
    private static boolean assertSameResults(QueryRunner runner, Session session, String sql)
    {
        Session windowSession = Session.builder(session)
                .setSystemProperty(V2_OPTIMIZER_ENABLED, "true")
                .setSystemProperty(CORRELATED_AGGREGATION_WINDOWS_ENABLED, "true")
                .build();
        Session scanSession = Session.builder(windowSession)
                .setSystemProperty(CORRELATED_AGGREGATION_WINDOWS_ENABLED, "false")
                .build();
        MaterializedResultWithPlan actual = runner.executeWithPlan(windowSession, sql);
        MaterializedResultWithPlan expected = runner.executeWithPlan(scanSession, sql);
        assertEqualsIgnoreOrder(actual.result().getMaterializedRows(), expected.result().getMaterializedRows(), sql);

        Plan windowPlan = actual.queryPlan().orElseThrow();
        Plan scanPlan = expected.queryPlan().orElseThrow();
        boolean windowed = count(windowPlan, WindowNode.class) > count(scanPlan, WindowNode.class);
        // The window replaces the scans of the subquery
        assertThat(count(windowPlan, TableScanNode.class) < count(scanPlan, TableScanNode.class)).as(sql).isEqualTo(windowed);
        return windowed;
    }

    private static long count(Plan plan, Class<? extends PlanNode> type)
    {
        return searchFrom(plan.getRoot()).whereIsInstanceOfAny(type).count();
    }

    /**
     * Returns a query of the sales with a subquery that aggregates sales of the same items or stores. Its filters and joins
     * are often different from those of the outer query.
     */
    private static String randomQuery(Random random)
    {
        String join = pick(random, "", "", " JOIN items i ON s.item = i.item", " JOIN items i ON s.store = i.item", " JOIN items i ON s.item = i.item AND s.store = i.category", " LEFT JOIN items i ON s.item = i.item");
        List<String> keys = pick(random, List.of("item"), List.of("item"), List.of("store"), List.of("item", "store"));
        // The item of the outer query can be that of the items, which the join makes equal to that of the sales
        String itemTable = join.startsWith(" JOIN items i ON s.item") && random.nextBoolean() ? "i" : "s";
        String correlation = keys.stream()
                .map(key -> "x.%s = %s.%s".formatted(key, key.equals("item") ? itemTable : "s", key))
                .collect(joining(" AND "));
        String aggregation = pick(random, "avg(x.amount)", "min(x.amount)", "max(x.amount)", "sum(x.amount)", "count(*)", "count(x.amount)", "sum(x.amount + x.store)", "max(x.amount) - min(x.store)");
        String innerJoin = pick(random, "", "", "", " JOIN items y ON x.store = y.item", " JOIN items y ON x.item = y.item");
        String innerFilter = pick(random, "", "", "", " AND x.store = 1", " AND x.amount > 5", " AND x.item > 1");
        String outerFilter = pick(random, "", "", "", " AND s.store = 1", " AND s.amount > 5", " AND s.item > 1");
        String subquery = "(SELECT %s FROM sales x%s WHERE %s%s)".formatted(aggregation, innerJoin, correlation, innerFilter);
        return switch (random.nextInt(3)) {
            case 0 -> "SELECT s.item, s.store, s.amount FROM sales s%s WHERE s.amount >= %s%s".formatted(join, subquery, outerFilter);
            case 1 -> "SELECT s.item, s.store, %s FROM sales s%s WHERE true%s".formatted(subquery, join, outerFilter);
            default -> "SELECT s.item, coalesce(%s, -1) + s.store FROM sales s%s WHERE true%s".formatted(subquery, join, outerFilter);
        };
    }

    @SafeVarargs
    private static <T> T pick(Random random, T... values)
    {
        return values[random.nextInt(values.length)];
    }

    private static String readQuery(String query)
            throws IOException
    {
        return Resources.toString(getResource("sql/trino/%s.sql".formatted(query)), UTF_8)
                .replaceAll("\\s+;\\s+$", "")
                .replace("${database}.${schema}.", "")
                .replace("\"${database}\".\"${schema}\".\"${prefix}", "\"")
                .replace("${scale}", "1");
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
