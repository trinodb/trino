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
import io.trino.sql.ir.Constant;
import io.trino.sql.planner.plan.JoinNode;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.assertions.PlanMatchPattern.aggregation;
import static io.trino.sql.planner.assertions.PlanMatchPattern.aggregationFunction;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.join;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static java.util.function.Predicate.not;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestJoin
{
    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testFullJoinWithUnmatchedScalarLeft()
    {
        assertThat(assertions.query("SELECT b FROM (VALUES 0) l(a) FULL JOIN (VALUES -1, -2) r(b) ON b > 0"))
                .matches("VALUES -1, -2, CAST(NULL AS integer)");
    }

    @Test
    public void testFullJoinWithUnmatchedScalarRight()
    {
        assertThat(assertions.query("SELECT a FROM (VALUES -1, -2) l(a) FULL JOIN (VALUES 0) r(b) ON a > 0"))
                .matches("VALUES -1, -2, CAST(NULL AS integer)");
    }

    @Test
    public void testFullJoinWithPartiallyMatchedScalar()
    {
        assertThat(assertions.query("SELECT b FROM (VALUES 0) l(a) FULL JOIN (VALUES -1, -2) r(b) ON b > -2"))
                .matches("VALUES -1, -2");

        assertThat(assertions.query("SELECT a FROM (VALUES -1, -2) l(a) FULL JOIN (VALUES 0) r(b) ON a > -2"))
                .matches("VALUES -1, -2");
    }

    @Test
    public void testFullJoinWithConstantFalseConditionAndMultiRowSource()
    {
        assertThat(assertions.query("SELECT b FROM (VALUES 0) l(a) FULL JOIN (VALUES -1, -2) r(b) ON false"))
                .matches("VALUES -1, -2, CAST(NULL AS integer)");
    }

    @Test
    public void testFullJoinWithConstantConditionCount()
    {
        assertions.assertQueryAndPlan(
                "SELECT count(*) FROM (VALUES 1) l(a) FULL JOIN (VALUES 2) r(b) ON true",
                "VALUES BIGINT '1'",
                anyTree(values(ImmutableList.of("count"), ImmutableList.of(ImmutableList.of(new Constant(BIGINT, 1L))))));

        assertions.assertQueryAndPlan(
                "SELECT count(*) FROM (VALUES 1) l(a) FULL JOIN (VALUES 2) r(b) ON false",
                "VALUES BIGINT '2'",
                anyTree(values(2)));

        assertions.assertQueryAndPlan(
                "SELECT count(*) FROM (VALUES 1) l(a) FULL JOIN (VALUES 2) r(b) ON CAST(NULL AS boolean)",
                "VALUES BIGINT '2'",
                anyTree(values(2)));

        assertions.assertQueryAndPlan(
                "SELECT count(*) FROM (VALUES 1) l(a) FULL JOIN (VALUES 2) r(b) ON abs(-1) = 2",
                "VALUES BIGINT '2'",
                anyTree(values(2)));
    }

    @Test
    public void testCrossJoinEliminationWithOuterJoin()
    {
        assertThat(assertions.query(
                """
                WITH
                  a AS (SELECT id FROM (VALUES (1)) AS t(id)),
                  b AS (SELECT id FROM (VALUES (1)) AS t(id)),
                  c AS (SELECT id FROM (VALUES ('1')) AS t(id)),
                  d as (SELECT id FROM (VALUES (1)) AS t(id))
                SELECT a.id
                FROM a
                LEFT JOIN b ON a.id = b.id
                JOIN c ON a.id = CAST(c.id AS bigint)
                JOIN d ON d.id = a.id
                """))
                .matches("VALUES 1");
    }

    @Test
    public void testSingleRowNonDeterministicSource()
    {
        assertThat(assertions.query(
                """
                WITH data(id) AS (SELECT uuid())
                SELECT COUNT(DISTINCT id)
                FROM (VALUES 1, 2, 3, 4, 5, 6, 7, 8)
                CROSS JOIN data
                """))
                .matches("VALUES BIGINT '1'");
    }

    @Test
    public void testJoinOnNan()
    {
        assertThat(assertions.query(
                """
                WITH t(x) AS (VALUES nan())
                SELECT * FROM t t1 JOIN t t2 ON NOT t1.x < t2.x
                """))
                .matches("VALUES (nan(), nan())");
    }

    @Test
    public void testJoinOnComparisonWithNan()
    {
        for (String operator : ImmutableList.of("<", "<=", ">", ">=")) {
            assertThat(assertions.query("SELECT * FROM (VALUES 1e0, 2e0) t(x) JOIN (VALUES 1e0, 3e0) u(y) ON x + y %s nan()".formatted(operator)))
                    .returnsEmptyResult();
        }
    }

    @Test
    public void testDistinctOverJoinOnDistinguishableEqualValues()
    {
        // The 2020 timestamps are one instant in three zones, so a cast tells the matching rows of b apart
        assertThat(assertions.query(
                """
                WITH
                    a(t) AS (VALUES TIMESTAMP '2020-01-01 00:00:00 UTC', TIMESTAMP '2021-01-01 00:00:00 UTC', TIMESTAMP '2022-01-01 00:00:00 UTC', TIMESTAMP '2023-01-01 00:00:00 UTC'),
                    b(t) AS (VALUES TIMESTAMP '2020-01-01 01:00:00 +01:00', TIMESTAMP '2020-01-01 02:00:00 +02:00', TIMESTAMP '2021-01-01 00:00:00 UTC')
                SELECT DISTINCT CAST(b.t AS varchar) FROM a LEFT JOIN b ON a.t = b.t
                """))
                .matches("VALUES VARCHAR '2020-01-01 01:00:00 +01:00', VARCHAR '2020-01-01 02:00:00 +02:00', VARCHAR '2021-01-01 00:00:00 UTC', NULL");
    }

    @Test
    public void testFilterOnDistinguishableEqualJoinKeys()
    {
        // The keys match, but a filter that tells them apart must not be copied to the other side
        assertThat(assertions.query(
                """
                WITH
                    a(t, x) AS (VALUES (TIMESTAMP '2020-01-01 00:00:00 UTC', 1), (TIMESTAMP '2021-01-01 00:00:00 UTC', 2)),
                    b(t, y) AS (VALUES (TIMESTAMP '2020-01-01 01:00:00 +01:00', 10), (TIMESTAMP '2021-01-01 00:00:00 UTC', 20))
                SELECT a.x FROM a JOIN b ON a.t = b.t WHERE CAST(a.t AS varchar) = '2020-01-01 00:00:00 UTC'
                """))
                .matches("VALUES 1");
        assertThat(assertions.query(
                """
                WITH
                    a(t, x) AS (VALUES (TIMESTAMP '2020-01-01 00:00:00 UTC', 1), (TIMESTAMP '2021-01-01 00:00:00 UTC', 2)),
                    b(t, y) AS (VALUES (TIMESTAMP '2020-01-01 01:00:00 +01:00', 10), (TIMESTAMP '2021-01-01 00:00:00 UTC', 20))
                SELECT a.x, b.y FROM a LEFT JOIN b ON a.t = b.t WHERE CAST(a.t AS varchar) = '2020-01-01 00:00:00 UTC'
                """))
                .matches("VALUES (1, 10)");
        assertThat(assertions.query(
                """
                WITH
                    a(t, x) AS (VALUES (TIMESTAMP '2020-01-01 00:00:00 UTC', 1), (TIMESTAMP '2021-01-01 00:00:00 UTC', 2)),
                    b(t, y) AS (VALUES (TIMESTAMP '2020-01-01 01:00:00 +01:00', 10), (TIMESTAMP '2021-01-01 00:00:00 UTC', 20))
                SELECT x FROM a WHERE t IN (SELECT t FROM b) AND CAST(t AS varchar) = '2020-01-01 00:00:00 UTC'
                """))
                .matches("VALUES 1");
        assertThat(assertions.query(
                """
                WITH
                    a(k, x) AS (VALUES (DOUBLE '0.0', 1), (DOUBLE '5.0', 2)),
                    b(k, y) AS (VALUES (DOUBLE '-0.0', 10), (DOUBLE '5.0', 20))
                SELECT a.x FROM a JOIN b ON a.k = b.k WHERE 1 / a.k > 0
                """))
                .matches("VALUES 1, 2");
    }

    @Test
    public void testSelectDistinguishableEqualJoinKeys()
    {
        // The keys match, but each side must keep its own value
        assertThat(assertions.query(
                """
                WITH
                    a(t, x) AS (VALUES (TIMESTAMP '2020-01-01 00:00:00 UTC', 1), (TIMESTAMP '2021-01-01 00:00:00 UTC', 2)),
                    b(t, y) AS (VALUES (TIMESTAMP '2020-01-01 01:00:00 +01:00', 10), (TIMESTAMP '2021-01-01 00:00:00 UTC', 20))
                SELECT CAST(a.t AS varchar), CAST(b.t AS varchar) FROM a JOIN b ON a.t = b.t WHERE a.x = 1
                """))
                .matches("VALUES (VARCHAR '2020-01-01 00:00:00 UTC', VARCHAR '2020-01-01 01:00:00 +01:00')");
        assertThat(assertions.query(
                """
                WITH
                    a(t, x) AS (VALUES (TIMESTAMP '2020-01-01 00:00:00 UTC', 1), (TIMESTAMP '2021-01-01 00:00:00 UTC', 2)),
                    b(t, y) AS (VALUES (TIMESTAMP '2020-01-01 01:00:00 +01:00', 10), (TIMESTAMP '2021-01-01 00:00:00 UTC', 20))
                SELECT CAST(t AS varchar) FROM a JOIN b USING (t) WHERE x = 1
                """))
                .matches("VALUES VARCHAR '2020-01-01 00:00:00 UTC'");
        assertThat(assertions.query(
                """
                WITH
                    a(k, x) AS (VALUES (DOUBLE '0.0', 1), (DOUBLE '5.0', 2)),
                    b(k, y) AS (VALUES (DOUBLE '-0.0', 10), (DOUBLE '5.0', 20))
                SELECT a.x FROM a JOIN b ON a.k = b.k WHERE 1 / b.k < 0
                """))
                .matches("VALUES 1");
        assertThat(assertions.query(
                """
                WITH
                    a(j, x) AS (VALUES (JSON '{"a":1,"b":2}', 1), (JSON '0', 2)),
                    b(j, y) AS (VALUES (JSON '{"b":2,"a":1}', 10), (JSON '0', 20))
                SELECT json_format(a.j), json_format(b.j) FROM a JOIN b ON a.j = b.j WHERE a.x = 1
                """))
                .matches("VALUES (VARCHAR '{\"a\":1,\"b\":2}', VARCHAR '{\"b\":2,\"a\":1}')");
    }

    @Test
    public void testSelectDistinguishableEqualJoinKeysOfEachType()
    {
        assertEachSideKeepsItsKey("REAL '0.0'", "REAL '-0.0'", "CAST(%s AS varchar)");
        assertEachSideKeepsItsKey("TIME '00:00:00 +00:00'", "TIME '01:00:00 +01:00'", "CAST(%s AS varchar)");
        assertEachSideKeepsItsKey("CAST(JSON '1.0' AS variant)", "CAST(JSON '1' AS variant)", "json_format(CAST(%s AS json))");
        assertEachSideKeepsItsKey("MAP(ARRAY[1, 2], ARRAY[3, 4])", "MAP(ARRAY[2, 1], ARRAY[4, 3])", "map_keys(%s)");
        assertEachSideKeepsItsKey("ARRAY[DOUBLE '0.0']", "ARRAY[DOUBLE '-0.0']", "CAST(%s AS array(varchar))");
        assertEachSideKeepsItsKey("ROW(DOUBLE '0.0')", "ROW(DOUBLE '-0.0')", "CAST(%s[1] AS varchar)");
    }

    private void assertEachSideKeepsItsKey(String leftKey, String rightKey, String projection)
    {
        assertThat(assertions.query(
                """
                WITH
                    a(k, x) AS (VALUES (%s, 1), (NULL, 2)),
                    b(k, y) AS (VALUES (%s, 10), (NULL, 20))
                SELECT %s, %s FROM a JOIN b ON a.k = b.k
                """.formatted(leftKey, rightKey, projection.formatted("a.k"), projection.formatted("b.k"))))
                .matches("SELECT %s, %s".formatted(projection.formatted(leftKey), projection.formatted(rightKey)));
    }

    @Test
    public void testJoinWithComplexCriteria()
    {
        // Test for https://github.com/trinodb/trino/issues/13145
        // The issue happens because ReorderJoins evaluates candidates for equality inference
        // based on one form of the join criteria (i.e., CAST(...) = CASE ... END)) and then
        // attempts to make reformulate the join criteria based on another form of the expression
        // with the terms flipped (i.e., CASE ... END = CAST(...)). Because IrExpressions.mayReturnNullOnNonNullInput
        // could return an inconsistent result for both forms, the expression ended being dropped
        // from the join clause.
        assertThat(assertions.query(
                """
                WITH
                    t1 (id, v) as (
                        VALUES
                            (1, 100),
                            (2, 200)),
                    t2 (id, x, y) AS (
                        VALUES
                            (1, 10, 'a'),
                            (2, 10, 'b'))
                SELECT x, y
                FROM t1 JOIN t2 ON (t1.id = t2.id)
                WHERE IF(t1.v = 0, 'cc', y) = 'b'
                """))
                .matches("VALUES (10, 'b')");
    }

    @Test
    public void testAliasingOfNullCasts()
    {
        // Test for https://github.com/trinodb/trino/issues/13565
        assertThat(assertions.query(
                """
                WITH t AS (
                    SELECT CAST(null AS varchar) AS x, CAST(null AS varchar) AS y
                    FROM (VALUES 1) t(a) JOIN (VALUES 1) u(a) USING (a))
                SELECT * FROM t
                WHERE CAST(x AS bigint) IS NOT NULL AND y = 'hello'
                """))
                .result()
                .hasTypes(List.of(VARCHAR, VARCHAR))
                .isEmpty();
    }

    @Test
    public void testInPredicateInJoinCriteria()
    {
        // IN with subquery containing column references
        assertThat(assertions.query(
                """
                WITH
                    t(x, y) AS (VALUES (1, 10), (2, 20)),
                    u(x) AS (VALUES 1, 2),
                    w(z) AS (VALUES 10, 20)
                SELECT *
                FROM t LEFT JOIN u ON t.x = u.x AND t.y IN (SELECT z FROM w)
                """))
                .matches("VALUES (2, 20, 2), (1, 10, 1)");

        assertThat(assertions.query("SELECT * FROM (VALUES 1, 2, NULL) t(x) JOIN (VALUES 1, 3, NULL) u(x) ON t.x IN (VALUES 1)"))
                .matches("VALUES (1, 1), (1, 3), (1, NULL)");

        assertThat(assertions.query("SELECT * FROM (VALUES 1, 2, NULL) t(x) LEFT JOIN (VALUES 1, 3, NULL) u(x) ON t.x IN (VALUES 1)"))
                .matches("VALUES (1, 1), (1, 3), (1, NULL), (2, NULL), (NULL, NULL)");

        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) RIGHT JOIN (VALUES 1, 3, NULL) u(x) ON t.x IN (VALUES 1)"))
                .matches("VALUES (1, 1), (1, 3), (1, NULL)");

        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) FULL JOIN (VALUES 1, 3, NULL) u(x) ON t.x IN (VALUES 1)"))
                .matches("VALUES (1, 1), (1, 3), (1, NULL), (2, NULL), (NULL, NULL)");

        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) JOIN (VALUES 1, 3, NULL) u(x) ON u.x IN (VALUES 1)"))
                .matches("VALUES (1, 1), (2, 1), (NULL, 1)");

        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) LEFT JOIN (VALUES 1, 3, NULL) u(x) ON u.x IN (VALUES 1)"))
                .matches("VALUES (1, 1), (2, 1), (NULL, 1)");

        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) RIGHT JOIN (VALUES 1, 3, NULL) u(x) ON u.x IN (VALUES 1)"))
                .matches("VALUES (1, 1), (2, 1), (NULL, 1), (NULL, 3), (NULL, NULL)");

        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) FULL JOIN (VALUES 1, 3, NULL) u(x) ON u.x IN (VALUES 1)"))
                .matches("VALUES (1, 1), (2, 1), (NULL, 1), (NULL, 3), (NULL, NULL)");

        // correlated subquery in inner join clause
        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) JOIN (VALUES 1, 3, NULL) u(x) ON t.x IN (SELECT v.x FROM (VALUES 1, 2) v(x) WHERE u.x = v.x)"))
                .matches("VALUES (1,1)");

        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) JOIN (VALUES 1, 3, NULL) u(x) ON u.x IN (SELECT v.x FROM (VALUES 1, 2) v(x) WHERE t.x = v.x)"))
                .matches("VALUES (1,1)");

        // correlation in join clause not allowed for outer join
        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) FULL JOIN (VALUES 1, 3, NULL) u(x) ON u.x IN (VALUES t.x)"))
                .failure().hasMessage("line 1:93: Reference to column 't.x' from outer scope not allowed in this context");

        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) FULL JOIN (VALUES 1, 3, NULL) u(x) ON u.x IN (VALUES u.x)"))
                .failure().hasMessage("line 1:93: Reference to column 'u.x' from outer scope not allowed in this context");

        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) FULL JOIN (VALUES 1, 3, NULL) u(x) ON t.x IN (VALUES t.x)"))
                .failure().hasMessage("line 1:93: Reference to column 't.x' from outer scope not allowed in this context");

        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) FULL JOIN (VALUES 1, 3, NULL) u(x) ON t.x IN (VALUES u.x)"))
                .failure().hasMessage("line 1:93: Reference to column 'u.x' from outer scope not allowed in this context");

        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) LEFT JOIN (VALUES 1, 3, NULL) u(x) ON u.x IN (VALUES t.x)"))
                .failure().hasMessage("line 1:93: Reference to column 't.x' from outer scope not allowed in this context");

        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) LEFT JOIN (VALUES 1, 3, NULL) u(x) ON u.x IN (VALUES u.x)"))
                .failure().hasMessage("line 1:93: Reference to column 'u.x' from outer scope not allowed in this context");

        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) LEFT JOIN (VALUES 1, 3, NULL) u(x) ON t.x IN (VALUES t.x)"))
                .failure().hasMessage("line 1:93: Reference to column 't.x' from outer scope not allowed in this context");

        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) LEFT JOIN (VALUES 1, 3, NULL) u(x) ON t.x IN (VALUES u.x)"))
                .failure().hasMessage("line 1:93: Reference to column 'u.x' from outer scope not allowed in this context");

        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) RIGHT JOIN (VALUES 1, 3, NULL) u(x) ON u.x IN (VALUES t.x)"))
                .failure().hasMessage("line 1:94: Reference to column 't.x' from outer scope not allowed in this context");

        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) RIGHT JOIN (VALUES 1, 3, NULL) u(x) ON u.x IN (VALUES u.x)"))
                .failure().hasMessage("line 1:94: Reference to column 'u.x' from outer scope not allowed in this context");

        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) RIGHT JOIN (VALUES 1, 3, NULL) u(x) ON t.x IN (VALUES t.x)"))
                .failure().hasMessage("line 1:94: Reference to column 't.x' from outer scope not allowed in this context");

        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1, 2, NULL) t(x) RIGHT JOIN (VALUES 1, 3, NULL) u(x) ON t.x IN (VALUES u.x)"))
                .failure().hasMessage("line 1:94: Reference to column 'u.x' from outer scope not allowed in this context");
    }

    @Test
    public void testJoinOverUnionWithNonComparableType()
    {
        assertThat(assertions.query(
                """
                SELECT a.id, cardinality(a.sketch)
                FROM (
                    SELECT 1 AS id, empty_approx_set() AS sketch
                    UNION ALL
                    SELECT 2 AS id, empty_approx_set() AS sketch
                ) a
                INNER JOIN (VALUES 1, 2) b(id) ON a.id = b.id
                """))
                .matches("VALUES (1, BIGINT '0'), (2, BIGINT '0')");

        assertThat(assertions.query(
                """
                SELECT a.id, cardinality(a.sketch), b.id
                FROM (
                    SELECT 1 AS id, empty_approx_set() AS sketch
                    UNION ALL
                    SELECT 2 AS id, empty_approx_set() AS sketch
                ) a
                CROSS JOIN (VALUES 3) b(id)
                """))
                .matches("VALUES (1, BIGINT '0', 3), (2, BIGINT '0', 3)");

        // the filters keep the sources from being folded, so their constants meet in an exchange
        assertThat(assertions.query(
                """
                SELECT a.id, cardinality(a.sketch)
                FROM (
                    SELECT 1 AS id, empty_approx_set() AS sketch WHERE random() >= 0
                    UNION ALL
                    SELECT 2 AS id, empty_approx_set() AS sketch WHERE random() >= 0
                ) a
                INNER JOIN (SELECT * FROM (VALUES 1, 2) v(id) WHERE random() >= 0) b ON a.id = b.id
                """))
                .matches("VALUES (1, BIGINT '0'), (2, BIGINT '0')");
    }

    @Test
    public void testSubqueryPredicateOperandReferencingBothSidesOfOuterJoin()
    {
        assertThat(assertions.query("SELECT * FROM (VALUES 1, 2) t(x) JOIN (VALUES 1, 3) u(x) ON t.x + u.x IN (VALUES 2, 5)"))
                .matches("VALUES (1, 1), (2, 3)");

        assertThat(assertions.query("SELECT * FROM (VALUES 1, 2) t(x) LEFT JOIN (VALUES 1, 3) u(x) ON t.x + u.x IN (VALUES 2, 5)"))
                .failure().hasMessage("line 1:70: Subquery predicate in LEFT JOIN criteria involving both sides of the join is not supported");

        assertThat(assertions.query("SELECT * FROM (VALUES 1, 2) t(x) RIGHT JOIN (VALUES 1, 3) u(x) ON t.x + u.x IN (VALUES 2, 5)"))
                .failure().hasMessage("line 1:71: Subquery predicate in RIGHT JOIN criteria involving both sides of the join is not supported");

        assertThat(assertions.query("SELECT * FROM (VALUES 1, 2) t(x) FULL JOIN (VALUES 1, 3) u(x) ON t.x + u.x IN (VALUES 2, 5)"))
                .failure().hasMessage("line 1:70: Subquery predicate in FULL JOIN criteria involving both sides of the join is not supported");

        assertThat(assertions.query("SELECT * FROM (VALUES 1, 2) t(x) LEFT JOIN (VALUES 1, 3) u(x) ON t.x + u.x = ANY (VALUES 2, 5)"))
                .failure().hasMessage("line 1:70: Subquery predicate in LEFT JOIN criteria involving both sides of the join is not supported");

        assertThat(assertions.query("SELECT * FROM (VALUES 1, 2) t(x) LEFT JOIN (VALUES 1, 3) u(x) ON u.x IN (VALUES 3) OR t.x = 1"))
                .matches("VALUES (1, 1), (1, 3), (2, 3)");

        assertThat(assertions.query("SELECT * FROM (VALUES 1, 2) t(x) LEFT JOIN (VALUES 1, 3) u(x) ON t.x IN (VALUES 2) OR u.x = 1"))
                .failure().hasMessage("line 1:66: Subquery predicate in LEFT JOIN criteria involving both sides of the join is not supported");

        assertThat(assertions.query("SELECT * FROM (VALUES 1, 2) t(x) RIGHT JOIN (VALUES 1, 3) u(x) ON t.x IN (VALUES 2) OR u.x = 1"))
                .failure().hasMessage("line 1:67: Subquery predicate in RIGHT JOIN criteria involving both sides of the join is not supported");
    }

    @Test
    public void testQuantifiedComparisonInJoinCriteria()
    {
        assertThat(assertions.query("SELECT * FROM (VALUES 1, 2, NULL) t(x) RIGHT JOIN (VALUES 1, 3, NULL) u(x) ON u.x > ALL (VALUES 1)"))
                .matches("VALUES (1, 3), (2, 3), (NULL, 3), (NULL, 1), (NULL, NULL)");

        assertThat(assertions.query("SELECT * FROM (VALUES 1, 2, NULL) t(x) JOIN (VALUES 1, 3, NULL) u(x) ON t.x + u.x > ALL (VALUES 2)"))
                .matches("VALUES (1, 3), (2, 1), (2, 3)");

        assertThat(assertions.query("SELECT * FROM (VALUES 1, 2, NULL) t(x) RIGHT JOIN (VALUES 1, 3, NULL) u(x) ON t.x + u.x > ALL (VALUES 1)"))
                .failure().hasMessage("line 1:83: Subquery predicate in RIGHT JOIN criteria involving both sides of the join is not supported");
    }

    @Test
    public void testOutputDuplicatesInsensitiveJoin()
    {
        assertions.assertQueryAndPlan(
                "SELECT t.x, count(*) FROM (VALUES random(), 2) t(x) JOIN (VALUES -random(), 2, 2) u(x) ON t.x = u.x GROUP BY t.x",
                "VALUES (DOUBLE '2', BIGINT '2')",
                anyTree(
                        aggregation(
                                ImmutableMap.of("COUNT", aggregationFunction("count", ImmutableList.of())),
                                join(INNER, builder -> builder
                                        .ignoreEquiCriteria()
                                        .left(anyTree(values("t_x")))
                                        .right(anyTree(values("u_x"))))
                                        .with(JoinNode.class, not(JoinNode::isMaySkipOutputDuplicates)))));

        assertions.assertQueryAndPlan(
                "SELECT t.x FROM (VALUES random(), 2) t(x) JOIN (VALUES -random(), 2, 2) u(x) ON t.x = u.x GROUP BY t.x",
                "VALUES DOUBLE '2'",
                anyTree(
                        aggregation(
                                ImmutableMap.of(),
                                FINAL,
                                anyTree(
                                        join(INNER, builder -> builder
                                                .ignoreEquiCriteria()
                                                .left(anyTree(values("t_x")))
                                                .right(anyTree(values("u_x"))))
                                                .with(JoinNode.class, JoinNode::isMaySkipOutputDuplicates)))));
    }

    @Test
    public void testPredicateOverOuterJoin()
    {
        assertThat(assertions.query(
                """
                SELECT 5
                FROM (VALUES (1,'foo')) l(l1, l2)
                LEFT JOIN (VALUES (2,'bar')) r(r1, r2)
                ON l2 = r2
                WHERE l1 >= COALESCE(r1, 0)
                """))
                .matches("VALUES 5");

        assertThat(assertions.query(
                """
                SELECT 5
                FROM (VALUES (2,'foo')) l(l1, l2)
                RIGHT JOIN (VALUES (1,'bar')) r(r1, r2)
                ON l2 = r2
                WHERE r1 >= COALESCE(l1, 0)
                """))
                .matches("VALUES 5");
    }

    @Test
    void testFilterThatMayFail()
    {
        assertThat(assertions.query(
                """
                WITH
                    t(x,y) AS (
                        VALUES
                            ('a', '1'),
                            ('b', 'x'),
                            (null, 'y')
                    ),
                    u(x,y) AS (
                        VALUES
                            ('a', '1'),
                            ('c', 'x'),
                            (null, 'y')
                    )
                SELECT *
                FROM t JOIN u ON t.x = u.x
                WHERE CAST(t.y AS int) = 1
                """))
                .matches("VALUES ('a', '1', 'a', '1')");

        assertThat(assertions.query(
                """
                WITH
                    a(k, v) AS (VALUES if(random() >= 0, (1, CAST('10' AS varchar)))),
                    b(k, v) AS (VALUES if(random() >= 0, (1, CAST('foo' AS varchar)))),
                    t AS (
                        SELECT k, CAST(v AS BIGINT) v1, v
                        FROM a)
                SELECT t.k, b.k
                FROM t JOIN b ON t.k = b.k AND t.v1 = 10 AND t.v = b.v
                """))
                .returnsEmptyResult();
    }

    @Test
    void testNullKeysInEquiJoin()
    {
        // Multi-column varchar keys route through DefaultPagesHash, whose equality codegen assumes non-null keys.
        // EQUAL excludes rows with any null key.
        assertThat(assertions.query(
                """
                SELECT *
                FROM (VALUES ('a', 'x'), ('b', CAST(null AS varchar)), (CAST(null AS varchar), 'z')) t(a, b)
                JOIN (VALUES ('a', 'x'), ('b', CAST(null AS varchar)), (CAST(null AS varchar), 'z')) u(a, b)
                  ON t.a = u.a AND t.b = u.b
                """))
                .skippingTypesCheck()
                .matches("VALUES ('a', 'x', 'a', 'x')");

        // IS NOT DISTINCT FROM matches null to null and stays in the join filter, not the equi-join keys.
        assertThat(assertions.query(
                """
                SELECT *
                FROM (VALUES ('a', 'x'), ('b', CAST(null AS varchar)), (CAST(null AS varchar), 'z')) t(a, b)
                JOIN (VALUES ('a', 'x'), ('b', CAST(null AS varchar)), (CAST(null AS varchar), 'z')) u(a, b)
                  ON t.a IS NOT DISTINCT FROM u.a AND t.b IS NOT DISTINCT FROM u.b
                """))
                .skippingTypesCheck()
                .matches("VALUES ('a', 'x', 'a', 'x'), ('b', null, 'b', null), (null, 'z', null, 'z')");
    }

    @Test
    public void testCountOverOuterJoinWithEmptyInnerSide()
    {
        assertThat(assertions.query(
                """
                SELECT count(*)
                FROM (VALUES 1) l(a)
                LEFT JOIN (SELECT * FROM UNNEST(CAST(ARRAY[] AS array(integer)))) r(b) ON true
                """))
                .matches("VALUES BIGINT '1'");

        assertThat(assertions.query(
                """
                SELECT count(*)
                FROM (SELECT * FROM UNNEST(CAST(ARRAY[] AS array(integer)))) l(a)
                RIGHT JOIN (VALUES 1) r(b) ON true
                """))
                .matches("VALUES BIGINT '1'");
    }

    @Test
    public void testGroupedCountOverOuterJoinWithEmptyInnerSide()
    {
        assertThat(assertions.query(
                """
                SELECT a, count(*)
                FROM (SELECT DISTINCT a FROM (VALUES 1, 2) t(a)) l
                LEFT JOIN (SELECT * FROM UNNEST(CAST(ARRAY[] AS array(integer)))) r(b) ON true
                GROUP BY a
                """))
                .matches("VALUES (1, BIGINT '1'), (2, BIGINT '1')");
    }
}
