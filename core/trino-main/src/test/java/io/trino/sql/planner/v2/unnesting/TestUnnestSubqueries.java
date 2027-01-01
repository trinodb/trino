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
package io.trino.sql.planner.v2.unnesting;

import com.google.common.collect.ImmutableList;
import com.google.inject.Inject;
import io.trino.Session;
import io.trino.cost.ScalarStatsCalculator;
import io.trino.cost.StatsCalculator;
import io.trino.cost.TaskCountEstimator;
import io.trino.split.PageSourceManager;
import io.trino.split.SplitManager;
import io.trino.sql.PlannerContext;
import io.trino.sql.planner.NodePartitioningManager;
import io.trino.sql.planner.OptimizerTuning;
import io.trino.sql.planner.optimizations.PlanOptimizer;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.v2.V2OptimizerFactory;
import io.trino.sql.planner.v2.normalization.PlanNormalizer;
import io.trino.sql.query.QueryAssertions;
import io.trino.testing.PlanTester;
import io.trino.testing.StandaloneQueryRunner;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;

import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.rewrite.SymbolDefinitions.areDefinedOnce;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.V2_OPTIMIZER_ENABLED;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

/**
 * Each query has a correlated subquery that must become a join. The outer table has a duplicate row, a key without a
 * match, and a null key.
 */
@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
final class TestUnnestSubqueries
{
    private static final String TABLES =
            """
            WITH
                t(k, v) AS (VALUES (1, 10), (1, 10), (2, 20), (3, 30), (NULL, 40)),
                r(k, x) AS (VALUES (1, 1), (1, 2), (1, 2), (2, 3), (2, NULL), (NULL, 5)),
                no_rows(k, v) AS (SELECT * FROM t WHERE v < 0)
            """;

    private final Session session = testSessionBuilder()
            .setSystemProperty(V2_EXECUTION_ENABLED, "false")
            .setSystemProperty(V2_OPTIMIZER_ENABLED, "true")
            .build();
    private final QueryAssertions assertions = new QueryAssertions(new StandaloneQueryRunner(session, server -> server
            .addProperty("experimental.v2-execution-enabled", "true")
            .setAdditionalModule(binder -> newOptionalBinder(binder, V2OptimizerFactory.class).setBinding().to(NormalizingOptimizerFactory.class))));
    private final PlanTester planTester = PlanTester.create(testSessionBuilder()
            .setSystemProperty(V2_OPTIMIZER_ENABLED, "true")
            .build());

    @AfterAll
    void teardown()
    {
        assertions.close();
        planTester.close();
    }

    @Test
    void testFilter()
    {
        // Neither of the conditions alone is a key of a join
        assertUnnested(
                "SELECT k, (SELECT count(*) FROM r WHERE r.k = t.k OR r.x = t.v / 4) FROM t",
                "VALUES (1, BIGINT '3'), (1, 3), (2, 3), (3, 0), (NULL, 0)");
        assertUnnested(
                "SELECT k, (SELECT count(*) FROM r WHERE r.x > t.k) FROM t",
                "VALUES (1, BIGINT '4'), (1, 4), (2, 2), (3, 1), (NULL, 0)");
    }

    @Test
    void testNullBinding()
    {
        assertUnnested(
                "SELECT k, (SELECT sum(x) FROM r WHERE r.k IS NOT DISTINCT FROM t.k) FROM t",
                "VALUES (1, BIGINT '5'), (1, 5), (2, 3), (3, NULL), (NULL, 5)");
        assertUnnested(
                "SELECT k, (SELECT count(*) FROM r WHERE t.k IS NULL) FROM t",
                "VALUES (1, BIGINT '0'), (1, 0), (2, 0), (3, 0), (NULL, 6)");
    }

    @Test
    void testAggregationOfNoRows()
    {
        assertUnnested(
                "SELECT k, (SELECT count(*) FROM r WHERE r.k = t.k), (SELECT sum(x) FROM r WHERE r.k = t.k), (SELECT coalesce(max(x), -1) + count(*) FROM r WHERE r.k = t.k) FROM t",
                "VALUES (1, BIGINT '3', BIGINT '5', BIGINT '5'), (1, 3, 5, 5), (2, 2, 3, 5), (3, 0, NULL, -1), (NULL, 0, NULL, -1)");
        // The value for no rows is not known in advance
        assertUnnested(
                "SELECT k, (SELECT approx_distinct(x) FROM r WHERE r.k = t.k) FROM t",
                "VALUES (1, BIGINT '2'), (1, 2), (2, 1), (3, 0), (NULL, 0)");
        assertUnnested(
                "SELECT k, l.c FROM t CROSS JOIN LATERAL (SELECT count(*) AS c FROM r WHERE r.k = t.k HAVING count(*) < 3) l",
                "VALUES (2, BIGINT '2'), (3, 0), (NULL, 0)");
        assertUnnested(
                "SELECT k, l.c FROM t CROSS JOIN LATERAL (SELECT count(*) AS c FROM r WHERE r.k = t.k HAVING count(*) > 0) l",
                "VALUES (1, BIGINT '3'), (1, 3), (2, 2)");
        // The inner aggregation has a row for every binding, which the outer one sees
        assertUnnested(
                "SELECT k, (SELECT max(c) + count(*) FROM (SELECT count(*) AS c FROM r WHERE r.k = t.k)) FROM t",
                "VALUES (1, BIGINT '4'), (1, 4), (2, 3), (3, 1), (NULL, 1)");
    }

    @Test
    void testGroupedAggregation()
    {
        assertUnnested(
                "SELECT t.k, l.* FROM t CROSS JOIN LATERAL (SELECT r.x, count(*) FROM r WHERE r.k = t.k GROUP BY r.x) l",
                "VALUES (1, 1, BIGINT '1'), (1, 2, 2), (1, 1, 1), (1, 2, 2), (2, 3, 1), (2, NULL, 1)");
        assertUnnested(
                "SELECT k, (SELECT count(DISTINCT x) FROM r WHERE r.k = t.k) FROM t",
                "VALUES (1, BIGINT '2'), (1, 2), (2, 1), (3, 0), (NULL, 0)");
        assertUnnested(
                "SELECT t.k, l.x FROM t CROSS JOIN LATERAL (SELECT DISTINCT r.x FROM r WHERE r.k < t.k) l",
                "VALUES (2, 1), (2, 2), (3, 1), (3, 2), (3, 3), (3, NULL)");
    }

    @Test
    void testGroupingSets()
    {
        // The empty grouping set has a row for every binding
        assertUnnested(
                "SELECT t.k, l.* FROM t CROSS JOIN LATERAL (SELECT r.x, count(*) FROM r WHERE r.k = t.k GROUP BY ROLLUP (r.x)) l",
                """
                VALUES
                    (1, 1, BIGINT '1'), (1, 2, 2), (1, NULL, 3),
                    (1, 1, 1), (1, 2, 2), (1, NULL, 3),
                    (2, 3, 1), (2, NULL, 1), (2, NULL, 2),
                    (3, NULL, 0),
                    (NULL, NULL, 0)
                """);
        assertUnnested(
                "SELECT k, (SELECT sum(c) FROM (SELECT count(*) + 1 AS c FROM r WHERE r.k = t.k GROUP BY GROUPING SETS ((), ()))) FROM t",
                "VALUES (1, BIGINT '8'), (1, 8), (2, 6), (3, 2), (NULL, 2)");
    }

    @Test
    void testJoin()
    {
        assertUnnested(
                "SELECT k, (SELECT count(*) FROM (SELECT * FROM r WHERE r.k = t.k) a JOIN (SELECT * FROM r WHERE r.x < t.v / 5) b ON a.x = b.x) FROM t",
                "VALUES (1, BIGINT '1'), (1, 1), (2, 1), (3, 0), (NULL, 0)");
        assertUnnested(
                "SELECT k, (SELECT count(*) FROM (SELECT * FROM r WHERE r.k <= t.k) a JOIN (SELECT count(*) AS c FROM r WHERE r.k = t.k) b ON a.x < b.c) FROM t",
                "VALUES (1, BIGINT '3'), (1, 3), (2, 1), (3, 0), (NULL, 0)");
        // A binding without rows on the left side still has none on the right side
        assertUnnested(
                "SELECT k, (SELECT count(*) + count(b.x) FROM r a LEFT JOIN (SELECT * FROM r WHERE r.k = t.k) b ON a.x = b.x) FROM t",
                "VALUES (1, BIGINT '13'), (1, 13), (2, 7), (3, 6), (NULL, 6)");
        assertUnnested(
                "SELECT k, (SELECT count(*) FROM (SELECT * FROM r WHERE r.k = t.k) a FULL JOIN (SELECT * FROM r WHERE r.x = t.k) b ON a.x = b.x) FROM t",
                "VALUES (1, BIGINT '3'), (1, 3), (2, 4), (3, 1), (NULL, 0)");
        // The column of the outer query is null in a row without a match
        assertUnnested(
                "SELECT k, (SELECT count(b.y) FROM r LEFT JOIN (SELECT t.k AS y, x FROM r) b ON r.x = b.x + 2) FROM t",
                "VALUES (1, BIGINT '2'), (1, 2), (2, 2), (3, 2), (NULL, 0)");
        // The key of the inner join does not replace the column of the outer query
        assertUnnested(
                "SELECT t.k, l.x FROM t LEFT JOIN LATERAL (SELECT r.x FROM r JOIN (SELECT t.k AS y) b ON r.k = b.y) l ON true",
                "VALUES (1, 1), (1, 2), (1, 2), (1, 1), (1, 2), (1, 2), (2, 3), (2, NULL), (3, NULL), (NULL, NULL)");
    }

    @Test
    void testUnion()
    {
        assertUnnested(
                "SELECT k, (SELECT sum(x) FROM (SELECT x FROM r WHERE r.k = t.k UNION ALL SELECT t.v)) FROM t",
                "VALUES (1, BIGINT '15'), (1, 15), (2, 23), (3, 30), (NULL, 40)");
        assertUnnested(
                "SELECT k, (SELECT sum(x + t.v) FROM (SELECT x FROM r UNION ALL SELECT k FROM r)) FROM t",
                "VALUES (1, BIGINT '120'), (1, 120), (2, 220), (3, 320), (NULL, 420)");
        assertUnnested(
                "SELECT t.k, l.x FROM t CROSS JOIN LATERAL (SELECT x FROM r WHERE r.k = t.k EXCEPT SELECT x FROM r WHERE r.x = t.k) l",
                "VALUES (1, 2), (1, 2), (2, 3), (2, NULL)");
    }

    @Test
    void testLimit()
    {
        assertUnnested(
                "SELECT t.k, l.x FROM t CROSS JOIN LATERAL (SELECT x FROM r WHERE r.k <= t.k ORDER BY x DESC NULLS LAST LIMIT 2) l",
                "VALUES (1, 2), (1, 2), (1, 2), (1, 2), (2, 3), (2, 2), (3, 3), (3, 2)");
        assertUnnested(
                "SELECT k, (SELECT x FROM r WHERE r.k = t.k ORDER BY x OFFSET 1 LIMIT 1) FROM t",
                "VALUES (1, 2), (1, 2), (2, NULL), (3, NULL), (NULL, NULL)");
        assertUnnested(
                "SELECT t.k, l.x FROM t CROSS JOIN LATERAL (SELECT x FROM r WHERE r.k = t.k ORDER BY x DESC FETCH FIRST ROW WITH TIES) l",
                "VALUES (1, 2), (1, 2), (1, 2), (1, 2), (2, 3)");
        // All rows are equal in an order by a column of the outer query
        assertUnnested(
                "SELECT k, (SELECT count(*) FROM (SELECT t.k FROM r WHERE r.x < 3 ORDER BY 1 FETCH FIRST ROW WITH TIES)) FROM t",
                "VALUES (1, BIGINT '3'), (1, 3), (2, 3), (3, 3), (NULL, 3)");
        // The subquery does not return the column that it orders by
        assertUnnested(
                "SELECT t.v, l.y FROM t LEFT JOIN LATERAL (SELECT r.x + t.v AS y FROM r WHERE r.k = t.k ORDER BY t.v FETCH FIRST ROW WITH TIES) l ON true",
                "VALUES (10, 11), (10, 12), (10, 12), (10, 11), (10, 12), (10, 12), (20, 23), (20, NULL), (30, NULL), (40, NULL)");
        // Limits of different levels
        assertUnnested(
                "SELECT k, (SELECT sum(x) FROM (SELECT x FROM (SELECT x FROM r WHERE r.k <= t.k ORDER BY x LIMIT 3) ORDER BY x DESC LIMIT 2)) FROM t",
                "VALUES (1, BIGINT '4'), (1, 4), (2, 4), (3, 4), (NULL, NULL)");
        assertUnnested(
                "SELECT k, (SELECT count(*) FROM (SELECT x FROM r WHERE r.k = t.k LIMIT 2)) FROM t",
                "VALUES (1, BIGINT '2'), (1, 2), (2, 2), (3, 0), (NULL, 0)");
        // The column of the inner ordering is gone below the outer limit
        assertUnnested(
                "SELECT k, (SELECT count(*) FROM (SELECT u.y FROM (SELECT r.k FROM r WHERE r.k = t.k ORDER BY r.x LIMIT 2) a CROSS JOIN UNNEST(ARRAY[a.k, 0]) u(y) LIMIT 3)) FROM t",
                "VALUES (1, BIGINT '3'), (1, 3), (2, 3), (3, 0), (NULL, 0)");
    }

    @Test
    void testWindow()
    {
        assertUnnested(
                "SELECT t.k, l.* FROM t CROSS JOIN LATERAL (SELECT r.x, rank() OVER (ORDER BY r.x), count(*) OVER () FROM r WHERE r.k = t.k) l WHERE t.v > 10",
                "VALUES (2, 3, BIGINT '1', BIGINT '2'), (2, NULL, 2, 2)");
        assertUnnested(
                "SELECT k, (SELECT max(n) FROM (SELECT row_number() OVER (PARTITION BY r.x ORDER BY r.k) AS n FROM r WHERE r.k <= t.k)) FROM t",
                "VALUES (1, BIGINT '2'), (1, 2), (2, 2), (3, 2), (NULL, NULL)");
        // The offset of a frame must not be null, but the outer query can have rows without a match
        assertUnnested(
                "SELECT k, (SELECT max(n) FROM (SELECT count(*) OVER (ORDER BY r.x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM r WHERE r.k = t.k)) FROM t",
                "VALUES (1, BIGINT '2'), (1, 2), (2, 2), (3, NULL), (NULL, NULL)");
        // The offset is null for a row that has no match in the outer query
        assertUnnested(
                "SELECT k, (SELECT max(n) FROM (SELECT count(*) OVER (ORDER BY r.x ROWS BETWEEN r.x PRECEDING AND CURRENT ROW) AS n FROM r WHERE r.k = t.k)) FROM t WHERE k <> 2",
                "VALUES (1, BIGINT '3'), (1, 3), (3, NULL)");
    }

    @Test
    void testUnnestAndValues()
    {
        assertUnnested(
                "SELECT k, (SELECT sum(u.x) FROM (VALUES 1, 2) i(i) CROSS JOIN UNNEST(ARRAY[t.v, i.i]) u(x)) FROM t",
                "VALUES (1, BIGINT '23'), (1, 23), (2, 43), (3, 63), (NULL, 83)");
        assertUnnested(
                "SELECT k, (SELECT max(x) FROM (VALUES t.k, 2, t.v / 20) i(x)) FROM t",
                "VALUES (1, 2), (1, 2), (2, 2), (3, 3), (NULL, 2)");
        // The rows have a cast to the common type of their columns
        assertUnnested(
                "SELECT k, l.x FROM t LEFT JOIN LATERAL (VALUES (t.k, 1), (t.v, 2e0), (NULL, 3)) l(x, y) ON l.y < 2 OR l.x = 20",
                "VALUES (1, 1), (1, 1), (2, 2), (2, 20), (3, 3), (NULL, NULL)");
    }

    @Test
    void testScalarSubquery()
    {
        assertThat(assertions.query(TABLES + "SELECT k, (SELECT x FROM r WHERE r.x = t.k) FROM t"))
                .failure().hasMessage("Scalar sub-query has returned multiple rows");
        assertUnnested(
                "SELECT k, (SELECT x + t.v FROM r WHERE r.x = t.k) FROM t WHERE v <> 20",
                "VALUES (1, 11), (1, 11), (3, 33), (NULL, NULL)");
        // A second match only counts for the bindings that the outer query has
        assertUnnested(
                "SELECT k, (SELECT x FROM r WHERE r.x = t.k) FROM t WHERE k <> 2",
                "VALUES (1, 1), (1, 1), (3, 3)");
        // The outer column has another value in a row without a match
        assertUnnested(
                "SELECT k, (SELECT t.k FROM r WHERE r.x = t.k AND r.x = 3) FROM t",
                "VALUES (1, NULL), (1, NULL), (2, NULL), (3, 3), (NULL, NULL)");
    }

    @Test
    void testLateralJoin()
    {
        assertUnnested(
                "SELECT t.k, l.x FROM t LEFT JOIN LATERAL (SELECT x FROM r WHERE r.k = t.k) l ON true",
                "VALUES (1, 1), (1, 2), (1, 2), (1, 1), (1, 2), (1, 2), (2, 3), (2, NULL), (3, NULL), (NULL, NULL)");
        assertUnnested(
                "SELECT t.k, l.c FROM t LEFT JOIN LATERAL (SELECT count(*) AS c FROM r WHERE r.k = t.k) l ON l.c <> 2",
                "VALUES (1, BIGINT '3'), (1, 3), (2, NULL), (3, 0), (NULL, 0)");
        assertUnnested(
                "SELECT t.k, l.c FROM t JOIN LATERAL (SELECT count(*) AS c FROM r WHERE r.k = t.k) l ON l.c <> 2",
                "VALUES (1, BIGINT '3'), (1, 3), (3, 0), (NULL, 0)");
        assertUnnested(
                "SELECT t.k, l.y FROM t LEFT JOIN LATERAL (SELECT 1 AS y FROM r WHERE r.x = t.k + 2) l ON true",
                "VALUES (1, 1), (1, 1), (2, NULL), (3, 1), (NULL, NULL)");
        // Only the condition of the inner lateral join reads the outer query
        assertUnnested(
                "SELECT k, (SELECT count(*) FROM r a JOIN LATERAL (SELECT x FROM r) b ON b.x = t.k) FROM t",
                "VALUES (1, BIGINT '6'), (1, 6), (2, 12), (3, 6), (NULL, 0)");
    }

    @Test
    void testRightAndFullLateralJoin()
    {
        // The lateral query only runs for rows of the left side, so there is no other row
        assertUnnested(
                "SELECT k, (SELECT count(*) FROM (SELECT x FROM r WHERE r.k = t.k) a RIGHT JOIN LATERAL (SELECT x FROM r WHERE r.x < t.v / 5) b ON a.x > 1) FROM t",
                "VALUES (1, BIGINT '3'), (1, 3), (2, 8), (3, 0), (NULL, 0)");
        assertUnnested(
                "SELECT k, (SELECT count(*) FROM (SELECT x FROM r WHERE r.k = t.k) a FULL JOIN LATERAL (SELECT x FROM r WHERE r.x < t.v / 5) b ON true) FROM t",
                "VALUES (1, BIGINT '3'), (1, 3), (2, 8), (3, 0), (NULL, 0)");
        // The column of the outer query is null if the condition is not true
        assertUnnested(
                "SELECT k, (SELECT count(a.y) FROM (SELECT t.k AS y, x FROM r WHERE r.k = t.k GROUP BY x) a RIGHT JOIN LATERAL (SELECT x FROM r) b ON a.x = b.x) FROM t",
                "VALUES (1, BIGINT '3'), (1, 3), (2, 1), (3, 0), (NULL, 0)");

        // A column that the join sets to null is not the column of its input
        PlanNode plan = optimize("SELECT t.k, l.x FROM t RIGHT JOIN LATERAL (SELECT x FROM r) l ON l.x > t.k", (initialPlan, context) ->
                SubqueryUnnester.unnestSubqueries(initialPlan, planTester.getPlannerContext(), context.session(), context.symbolAllocator(), context.idAllocator()));
        assertThat(areDefinedOnce(plan)).isTrue();
    }

    @Test
    void testExists()
    {
        assertUnnested(
                "SELECT k, EXISTS (SELECT 1 FROM r WHERE r.k = t.k OR r.x > t.v / 9), NOT EXISTS (SELECT 1 FROM r WHERE r.k = t.k) FROM t",
                "VALUES (1, true, false), (1, true, false), (2, true, false), (3, true, true), (NULL, true, true)");
        assertUnnested(
                "SELECT k FROM t WHERE k = 3 OR EXISTS (SELECT 1 FROM r WHERE r.k = t.k AND r.x IS NULL)",
                "VALUES 2, 3");
        // An aggregation always has a row
        assertUnnested(
                "SELECT k FROM t WHERE NOT EXISTS (SELECT count(*) FROM r WHERE r.k = t.k)",
                "SELECT 1 WHERE false");
    }

    @Test
    void testQuantifiedComparison()
    {
        assertUnnested(
                "SELECT k, k + 1 IN (SELECT x FROM r WHERE r.k = t.k) FROM t",
                "VALUES (1, true), (1, true), (2, true), (3, false), (NULL, false)");
        // The null in the subquery makes the result of the comparison unknown
        assertUnnested(
                "SELECT k, v NOT IN (SELECT x FROM r WHERE r.k = t.k) FROM t",
                "VALUES (1, true), (1, true), (2, NULL), (3, true), (NULL, true)");
        assertUnnested(
                "SELECT k, k IN (SELECT x FROM r WHERE r.x < t.v / 10) FROM t",
                "VALUES (1, false), (1, false), (2, false), (3, false), (NULL, NULL)");
        assertUnnested(
                "SELECT k, k < ALL (SELECT x FROM r WHERE r.k = t.k), k >= ANY (SELECT x FROM r WHERE r.k = t.k) FROM t",
                "VALUES (1, false, true), (1, false, true), (2, NULL, NULL), (3, true, false), (NULL, true, false)");
        // JSON has no order
        assertUnnested(
                "SELECT k, json_parse('1') = ALL (SELECT json_parse(CAST(r.k AS varchar)) FROM r WHERE r.k = t.k) FROM t",
                "VALUES (1, true), (1, true), (2, false), (3, true), (NULL, true)");
    }

    @Test
    void testRequiredMatch()
    {
        // The value and the correlated column are the keys of one join, which does not repeat a row of the outer query
        for (String query : ImmutableList.of(
                "SELECT k FROM t WHERE v / 10 IN (SELECT x FROM r WHERE r.k = t.k)",
                "SELECT k FROM t WHERE v / 10 = ANY (SELECT x FROM r WHERE r.k = t.k) AND v < 40")) {
            assertUnnested(query, "VALUES 1, 1");
            PlanNode plan = normalize(query);
            assertThat(((JoinNode) searchFrom(plan).where(JoinNode.class::isInstance).findOnlyElement()).getCriteria())
                    .as(query)
                    .hasSize(2);
        }
        // The value and the correlated column come from different queries
        String nestedQuery = "SELECT k FROM t WHERE EXISTS (SELECT * FROM r a WHERE a.x IN (SELECT b.x FROM r b WHERE b.k = t.k))";
        assertUnnested(nestedQuery, "VALUES 1, 1, 2");
        assertThat(searchFrom(normalize(nestedQuery)).where(JoinNode.class::isInstance).findAll())
                .anyMatch(join -> ((JoinNode) join).getCriteria().size() == 2);
        // The value comes from the outermost query
        assertUnnested("SELECT k FROM t WHERE EXISTS (SELECT * FROM r a WHERE EXISTS (SELECT * FROM r b WHERE b.k = a.k AND t.k IN (SELECT c.x FROM r c WHERE c.k = b.k)))", "VALUES 1, 1, 2, 3");
        assertUnnested("SELECT a.k, b.k FROM t a JOIN t b ON a.k = b.k AND b.v / 10 IN (SELECT x FROM r WHERE r.k < b.k)", "VALUES (2, 2), (3, 3)");
        assertUnnested("SELECT k FROM t WHERE v / 10 IN (SELECT x FROM r WHERE r.k < t.k ORDER BY x LIMIT 2)", "VALUES 2");

        // A null in the subquery makes these null and not false
        assertUnnested("SELECT k FROM t WHERE NOT (v IN (SELECT x FROM r WHERE r.k = t.k))", "VALUES 1, 1, 3, NULL");
        assertUnnested("SELECT k FROM t WHERE (v IN (SELECT x FROM r WHERE r.k = t.k)) IS NULL", "VALUES 2");
        assertUnnested("SELECT k FROM t WHERE v IN (SELECT x FROM r WHERE r.k = t.k) OR k = 3", "VALUES 3");

        // The row with key 2 is dropped in the end, but an expression that can tell null from false still sees it
        assertUnnested("SELECT k FROM (SELECT k, m, if(m IS NULL, 1, 1 / 0) AS e FROM (SELECT k, v / 10 IN (SELECT x FROM r WHERE r.k = t.k) AS m FROM t WHERE k = 2)) WHERE m AND e = 1", "SELECT 1 WHERE false");
        assertUnnested("SELECT k, s FROM (SELECT k, m, (SELECT x FROM (VALUES 1, 2) a(x) WHERE if(m IS NULL, x = 1, x > 0)) AS s FROM (SELECT k, v / 10 IN (SELECT x FROM r WHERE r.k = t.k) AS m FROM t WHERE k = 2)) WHERE m", "SELECT 1, 1 WHERE false");
    }

    @Test
    void testNestedCorrelation()
    {
        // The innermost subquery reads columns of both queries around it
        assertUnnested(
                "SELECT k, (SELECT count(*) FROM r a WHERE a.k = t.k AND EXISTS (SELECT 1 FROM r b WHERE b.x = a.x AND b.k = t.k AND b.x < t.v / 5)) FROM t",
                "VALUES (1, BIGINT '1'), (1, 1), (2, 1), (3, 0), (NULL, 0)");
        assertUnnested(
                "SELECT k, (SELECT sum((SELECT count(*) FROM r b WHERE b.x < a.x + t.k)) FROM r a WHERE a.k = t.k) FROM t",
                "VALUES (1, BIGINT '7'), (1, 7), (2, 4), (3, NULL), (NULL, NULL)");
        // Both columns that the innermost subquery reads are the same
        assertUnnested(
                "SELECT k, (SELECT count(*) FROM r a WHERE a.k = t.k AND (SELECT count(*) FROM r b WHERE b.x >= a.k OR b.x >= t.k) > 1) FROM t",
                "VALUES (1, BIGINT '3'), (1, 3), (2, 2), (3, 0), (NULL, 0)");
        // Only the innermost subquery reads the outer query
        assertUnnested(
                "SELECT k, (SELECT count(*) FROM r a WHERE a.x IN (SELECT b.x FROM r b WHERE b.k = t.k)) FROM t",
                "VALUES (1, BIGINT '3'), (1, 3), (2, 1), (3, 0), (NULL, 0)");
    }

    @Test
    void testEmptyOuterQuery()
    {
        assertUnnested(
                "SELECT k, (SELECT count(*) FROM r WHERE r.k = no_rows.k), (SELECT x FROM r WHERE r.x < no_rows.v ORDER BY x LIMIT 1) FROM no_rows",
                "SELECT 1, BIGINT '1', 1 WHERE false");
    }

    @Test
    void testExpressionThatFailsForOtherBindings()
    {
        assertUnnested(
                "SELECT k, (SELECT sum(6 / (r.k - 1)) FROM r WHERE r.k = t.k) FROM t WHERE k <> 1",
                "VALUES (2, BIGINT '12'), (3, NULL)");
        assertUnnested(
                "SELECT s.e, (SELECT approx_distinct(r.k, s.e) FROM r WHERE r.x <> 100) FROM (VALUES 1e0, 1e-1) s(e) JOIN (VALUES 1e-1) u(e) ON s.e = u.e",
                "VALUES (1e-1, BIGINT '2')");
        assertUnnested(
                "SELECT s.k, l.m FROM (VALUES BIGINT '0', BIGINT '1') s(k) JOIN t ON s.k = t.k CROSS JOIN LATERAL (SELECT max(r.x, s.k) AS m FROM r WHERE r.k <> s.k) l",
                "VALUES (BIGINT '1', ARRAY[3]), (1, ARRAY[3])");
        // Only the last row is divided, and no row is for a row of the outer query that the condition excludes
        assertUnnested(
                "SELECT k, (SELECT 6 / (r.x - 1) FROM r WHERE t.v > 10 ORDER BY r.x DESC NULLS LAST LIMIT 1) FROM t",
                "VALUES (1, NULL), (1, NULL), (2, 1), (3, 1), (NULL, 1)");
        assertUnnested(
                "SELECT k, (SELECT r.x FROM r WHERE t.k <> 3 AND r.k = 2 / (3 - t.k) ORDER BY r.x DESC NULLS LAST LIMIT 1) FROM t",
                "VALUES (1, 2), (1, 2), (2, 3), (3, NULL), (NULL, NULL)");
        // The condition only reads the outer query, but the subquery has no row that it is computed for
        assertUnnested(
                "SELECT k, (SELECT count(*) FROM r WHERE r.x > 100 AND 6 / (t.k - 1) = 6) FROM t",
                "VALUES (1, BIGINT '0'), (1, 0), (2, 0), (3, 0), (NULL, 0)");
        assertUnnested(
                "SELECT k, (SELECT x FROM r WHERE t.v > 100) FROM t",
                "VALUES (1, CAST(NULL AS integer)), (1, NULL), (2, NULL), (3, NULL), (NULL, NULL)");
    }

    @Test
    void testOuterQueryWithRandomColumn()
    {
        // The filter must not run again on other random numbers. This would lose bindings, and count no rows for them.
        assertUnnested(
                """
                SELECT count_if(c = 0) FROM (
                    SELECT (SELECT count(*) FROM (SELECT 1 FROM r WHERE r.x >= 0 OR r.k > s.g UNION ALL SELECT 1 FROM r WHERE r.k > s.g)) AS c
                    FROM (SELECT g, max(random()) AS m FROM UNNEST(sequence(1, 200)) u(g) GROUP BY g) s
                    WHERE m > 0.5e0)
                """,
                "VALUES BIGINT '0'");
    }

    @Test
    void testRandomValueIsComputedOnce()
    {
        assertUnnested(
                "SELECT count_if(l.a <> l.b) FROM t CROSS JOIN LATERAL (SELECT x AS a, x + 0e0 AS b FROM (SELECT count(*) + random() AS x FROM r WHERE r.x > t.v)) l",
                "VALUES BIGINT '0'");
        assertUnnested(
                "SELECT count_if((l.a IS NULL) <> (l.b IS NULL)) FROM UNNEST(sequence(1, 100)) u(g) LEFT JOIN LATERAL (SELECT count(*) AS a, count(r.k) AS b FROM r WHERE r.x > u.g) l ON random() < 0.5e0",
                "VALUES BIGINT '0'");
    }

    @Test
    void testEachOuterRowHasItsOwnRandomValues()
    {
        // The subquery has one row for each of the four rows with a key, two of which are equal
        assertUnnested(
                "SELECT count(DISTINCT l.u) FROM t CROSS JOIN LATERAL (SELECT uuid() AS u FROM r WHERE r.x = 1 AND r.k <= t.k) l",
                "VALUES BIGINT '4'");
        assertUnnested(
                "SELECT count(*) BETWEEN 1 AND 99 FROM UNNEST(repeat(1, 100)) u(g) CROSS JOIN LATERAL (SELECT 1 FROM r WHERE r.x = 1 AND r.k = u.g AND random() < 0.5e0) l",
                "VALUES true");
        // The subquery reads the rows of the outer query twice, and equal rows must not share a random result
        assertUnsupported("SELECT k, (SELECT count(*) FROM (SELECT x FROM r WHERE r.k = t.k AND random() < 0.5e0 UNION ALL SELECT x FROM r WHERE r.x = t.k)) FROM t");
    }

    @Test
    void testEqualValuesThatDiffer()
    {
        assertUnnested(
                "SELECT d, (SELECT min(1e0 / t.d) FROM r WHERE r.k = t.k) FROM (VALUES (1, 0e0), (1, -0e0), (1, nan())) t(k, d)",
                "VALUES (0e0, infinity()), (-0e0, -infinity()), (nan(), nan())");
        // Two points in time that a clock change gives the same local time
        assertUnnested(
                "SELECT to_unixtime(s.z), l.u FROM (VALUES from_unixtime(1604208600, 'America/New_York'), from_unixtime(1604212200, 'America/New_York')) s(z) CROSS JOIN LATERAL (SELECT to_unixtime(s.z) AS u, count(*) FROM r WHERE r.x > hour(s.z)) l",
                "VALUES (1604208600e0, 1604208600e0), (1604212200e0, 1604212200e0)");
        // Not a number is not equal to itself
        assertUnnested(
                "SELECT k, (SELECT count(*) FROM (VALUES CAST(1 AS number), CAST(2 AS number)) i(x) WHERE i.x <> s.n) FROM (VALUES (1, CAST(nan() AS number)), (2, CAST(1 AS number))) s(k, n)",
                "VALUES (1, BIGINT '2'), (2, 1)");
        // JSON values can be equal but differ in the order of their fields, which is no difference for a comparison or a test for null
        assertUnnested(
                "SELECT s.id, (SELECT count(*) FROM (SELECT 1 FROM r WHERE json_parse(CAST(r.k AS varchar)) = s.j UNION ALL SELECT 1 FROM r WHERE s.j IS NULL)) FROM (VALUES (1, JSON '1'), (2, NULL)) s(id, j)",
                "VALUES (1, BIGINT '3'), (2, 6)");
    }

    @Test
    void testStructuralBinding()
    {
        // Maps with doubles have no identity, but each row of the outer query has
        assertUnnested(
                "SELECT s.k, (SELECT count(*) FROM r WHERE r.k = s.k AND cardinality(s.m) = 1) FROM (VALUES (1, MAP(ARRAY[1], ARRAY[0e0])), (3, MAP())) s(k, m)",
                "VALUES (1, BIGINT '3'), (3, 0)");
        // A row with a null is not equal to itself, but it is the same binding
        assertUnnested(
                "SELECT s.id, (SELECT count(*) FROM r WHERE r.x > s.a[1] OR r.k = s.b[1]) FROM (VALUES (1, ARRAY[2, NULL], ROW(NULL)), (2, ARRAY[4], ROW(2)), (3, NULL, NULL)) s(id, a, b)",
                "VALUES (1, BIGINT '2'), (2, 3), (3, 0)");
    }

    @Test
    void testSubqueryIsJoinedOnItsOwnKeys()
    {
        // The subquery runs once for the values of its own column. It does not read the outer query a second time.
        for (String query : ImmutableList.of(
                "SELECT k, (SELECT sum(x) FROM r WHERE r.k = t.k) FROM t",
                // The outer query computes what the subquery compares its columns with
                "SELECT k, (SELECT sum(x) FROM r WHERE r.k = CAST(CAST(t.k AS varchar) AS integer)) FROM t",
                "SELECT k, l.x FROM t CROSS JOIN LATERAL (SELECT x FROM r WHERE r.k = t.k AND t.v > 10 ORDER BY x LIMIT 1) l",
                "SELECT k, l.x FROM t LEFT JOIN LATERAL (SELECT x FROM r WHERE t.v > 10 ORDER BY x LIMIT 1) l ON true",
                "SELECT k, (SELECT x + t.v FROM r WHERE r.k = t.k ORDER BY x LIMIT 1) FROM t",
                // An expression that may fail
                "SELECT k, l.y FROM t CROSS JOIN LATERAL (SELECT 6 / x AS y FROM r WHERE r.k = t.k ORDER BY x LIMIT 1) l",
                "SELECT k, l.y FROM t CROSS JOIN LATERAL (SELECT x, sum(6 / x) AS y FROM r WHERE r.k = t.k GROUP BY x) l",
                "SELECT k, (SELECT count(DISTINCT 6 / x) FROM r WHERE r.k = t.k) FROM t",
                "SELECT k, EXISTS (SELECT 1 FROM r WHERE r.k = t.k GROUP BY x HAVING 6 / x > 1) FROM t")) {
            PlanNode plan = normalize(query);
            assertThat(searchFrom(plan).where(JoinNode.class::isInstance).count())
                    .as(query)
                    .isEqualTo(1);
            // The rows of the outer query would have an id if the subquery ran for them
            assertThat(searchFrom(plan).where(AssignUniqueId.class::isInstance).findAll())
                    .as(query)
                    .isEmpty();
        }
    }

    @Test
    void testConditionOnOuterQueryIsNotAHashKey()
    {
        // A hash join on the condition would send all rows that it is true for to one worker
        PlanNode plan = normalize("SELECT k, (SELECT x FROM r WHERE t.v > 10 ORDER BY x LIMIT 1) FROM t");
        assertThat(((JoinNode) searchFrom(plan).where(JoinNode.class::isInstance).findOnlyElement()).getCriteria()).isEmpty();
    }

    @Test
    void testDeeplyNestedSubqueries()
    {
        for (String template : ImmutableList.of(
                "SELECT 1 FROM r r%1$s WHERE r%1$s.x > %2$s AND EXISTS (%3$s)",
                "SELECT 1 FROM r r%1$s WHERE r%1$s.x > %2$s AND EXISTS (%3$s) UNION ALL SELECT 1 FROM r WHERE r.x < %2$s")) {
            // The ids of the nodes tell how many of them were created
            assertThat(largestNodeId(normalize(nestSubqueries(template, 10))))
                    .as(template)
                    .isLessThan(4 * largestNodeId(normalize(nestSubqueries(template, 5))));
        }
    }

    private static String nestSubqueries(String template, int depth)
    {
        String subquery = "SELECT 1 FROM r WHERE r.x > r1.x";
        for (int level = 1; level <= depth; level++) {
            subquery = template.formatted(level, level == depth ? "t.k" : "r%s.x".formatted(level + 1), subquery);
        }
        return "SELECT k FROM t WHERE EXISTS (%s)".formatted(subquery);
    }

    private static int largestNodeId(PlanNode plan)
    {
        return searchFrom(plan).findAll().stream()
                .mapToInt(node -> Integer.parseInt(node.getId().toString()))
                .max()
                .orElseThrow();
    }

    @Test
    void testUnsupportedSubquery()
    {
        assertUnsupported("SELECT * FROM t CROSS JOIN LATERAL (SELECT * FROM (SELECT * FROM r WHERE r.k = t.k) MATCH_RECOGNIZE (MEASURES A.x AS y PATTERN (A) DEFINE A AS true))");
    }

    private void assertUnsupported(@Language("SQL") String query)
    {
        assertThat(assertions.query(TABLES + query))
                .failure().hasMessageContaining("Given correlated subquery is not supported");
    }

    /**
     * A query with a subquery that is not unnested fails.
     */
    private void assertUnnested(@Language("SQL") String query, @Language("SQL") String expected)
    {
        assertThat(assertions.query(TABLES + query)).matches(expected);
    }

    /**
     * Returns the plan that the search of the optimizer starts from.
     */
    private PlanNode normalize(@Language("SQL") String query)
    {
        PlanNormalizer normalizer = new PlanNormalizer(
                planTester.getPlannerContext(),
                planTester.getStatsCalculator(),
                new ScalarStatsCalculator(planTester.getPlannerContext()),
                planTester.getTaskCountEstimator(),
                planTester.getNodePartitioningManager(),
                planTester.getSplitManager(),
                planTester.getPageSourceManager(),
                _ -> false,
                _ -> false,
                OptimizerTuning.DEFAULT.topNMinDeferredSizePerRow());
        return optimize(query, normalizer);
    }

    private PlanNode optimize(@Language("SQL") String query, PlanOptimizer optimizer)
    {
        return planTester.inTransaction(transactionSession -> planTester.createPlan(
                        transactionSession,
                        TABLES + query,
                        ImmutableList.of(optimizer),
                        OPTIMIZED,
                        NOOP,
                        createPlanOptimizersStatsCollector())
                .getRoot());
    }

    /**
     * Normalizes the plan, and leaves the rest to the default optimizers
     */
    private static class NormalizingOptimizerFactory
            implements V2OptimizerFactory
    {
        private final PlanNormalizer normalizer;

        @Inject
        public NormalizingOptimizerFactory(
                PlannerContext plannerContext,
                StatsCalculator statsCalculator,
                ScalarStatsCalculator scalarStatsCalculator,
                TaskCountEstimator taskCountEstimator,
                NodePartitioningManager nodePartitioningManager,
                SplitManager splitManager,
                PageSourceManager pageSourceManager)
        {
            normalizer = new PlanNormalizer(
                    plannerContext,
                    statsCalculator,
                    scalarStatsCalculator,
                    taskCountEstimator,
                    nodePartitioningManager,
                    splitManager,
                    pageSourceManager,
                    _ -> false,
                    _ -> false,
                    OptimizerTuning.DEFAULT.topNMinDeferredSizePerRow());
        }

        @Override
        public List<PlanOptimizer> createOptimizers(List<PlanOptimizer> defaultOptimizers)
        {
            return ImmutableList.<PlanOptimizer>builder()
                    .add(normalizer)
                    .addAll(defaultOptimizers)
                    .build();
        }
    }
}
