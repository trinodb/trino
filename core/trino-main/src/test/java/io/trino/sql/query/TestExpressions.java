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

import io.trino.testing.MaterializedResult;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestExpressions
{
    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testBooleanExpressionInCase()
    {
        assertThat(assertions.query("VALUES CASE 1 IS NULL WHEN true THEN 10 ELSE 20 END")).matches("VALUES 20");
        assertThat(assertions.query("VALUES CASE 1 IS NOT NULL WHEN true THEN 10 ELSE 20 END")).matches("VALUES 10");
        assertThat(assertions.query("VALUES CASE 1 BETWEEN 0 AND 2 WHEN true THEN 10 ELSE 20 END")).matches("VALUES 10");
        assertThat(assertions.query("VALUES CASE 1 NOT BETWEEN 0 AND 2 WHEN true THEN 10 ELSE 20 END")).matches("VALUES 20");
        assertThat(assertions.query("VALUES CASE 1 IN (1, 2) WHEN true THEN 10 ELSE 20 END")).matches("VALUES 10");
        assertThat(assertions.query("VALUES CASE 1 NOT IN (1, 2) WHEN true THEN 10 ELSE 20 END")).matches("VALUES 20");
        assertThat(assertions.query("VALUES CASE 1 = 1 WHEN true THEN 10 ELSE 20 END")).matches("VALUES 10");
        assertThat(assertions.query("VALUES CASE 1 = 2 WHEN true THEN 10 ELSE 20 END")).matches("VALUES 20");
        assertThat(assertions.query("VALUES CASE 1 < 2 WHEN true THEN 10 ELSE 20 END")).matches("VALUES 10");
        assertThat(assertions.query("VALUES CASE 1 > 2 WHEN true THEN 10 ELSE 20 END")).matches("VALUES 20");
    }

    @Test
    public void testContinuousInValuesWithNull()
    {
        // UNNEST keeps the operand nonconstant while the IN predicate is optimized.
        assertThat(assertions.query(
                """
                SELECT x, x IN (1, 2, NULL), x NOT IN (1, 2, NULL), x IN (1, 2), x NOT IN (1, 2)
                FROM UNNEST(ARRAY[NULL, 0, 1, 2, 3]) t(x)
                """))
                .matches(
                        """
                        VALUES
                            (NULL, NULL, NULL, NULL, NULL),
                            (0, NULL, NULL, false, true),
                            (1, true, false, true, false),
                            (2, true, false, true, false),
                            (3, NULL, NULL, false, true)
                        """);

        assertThat(assertions.query("SELECT x FROM UNNEST(ARRAY[NULL, 0, 1, 2, 3]) t(x) WHERE x IN (1, 2, NULL)"))
                .matches("VALUES 1, 2");

        assertThat(assertions.query("SELECT x FROM UNNEST(ARRAY[NULL, 0, 1, 2, 3]) t(x) WHERE x NOT IN (1, 2, NULL)"))
                .returnsEmptyResult();
    }

    @Test
    public void testContinuousInValuesWithNullOnBoundOperand()
    {
        assertThat(assertions.query(
                """
                SELECT x, (x + 1) IN (1, 2, NULL), (x + 1) NOT IN (1, 2, NULL)
                FROM UNNEST(ARRAY[NULL, 0, 1, 2, 3]) t(x)
                """))
                .matches(
                        """
                        VALUES
                            (NULL, NULL, NULL),
                            (0, true, false),
                            (1, true, false),
                            (2, NULL, NULL),
                            (3, NULL, NULL)
                        """);
    }

    @Test
    public void testInWithSimpleCaseInValueList()
    {
        assertThat(assertions.query(
                """
                SELECT
                    x,
                    1 IN (CASE x WHEN 0 THEN 2 ELSE 3 END, 4),
                    6 IN (x, CASE x WHEN 0 THEN 2 ELSE 3 END),
                    5 IN (x + 5, CASE x WHEN 0 THEN 2 ELSE 3 END)
                FROM UNNEST(ARRAY[NULL, 0, 5]) t(x)
                """))
                .matches(
                        """
                        VALUES
                            (NULL, false, NULL, NULL),
                            (0, false, false, true),
                            (5, false, false, false)
                        """);

        assertThat(assertions.query(
                """
                SELECT
                    x,
                    BIGINT '1' IN (CASE x WHEN 0 THEN BIGINT '2' ELSE BIGINT '3' END, BIGINT '4'),
                    BIGINT '6' IN (x, CASE x WHEN 0 THEN BIGINT '2' ELSE BIGINT '3' END)
                FROM UNNEST(ARRAY[NULL, BIGINT '0', BIGINT '5']) t(x)
                """))
                .matches(
                        """
                        VALUES
                            (NULL, false, NULL),
                            (BIGINT '0', false, false),
                            (BIGINT '5', false, false)
                        """);
    }

    @Test
    public void testInSelfMatchWithNaN()
    {
        assertThat(assertions.query(
                """
                SELECT x IN (x, y), a IN (a, b)
                FROM UNNEST(
                    ARRAY[1e0, nan()],
                    ARRAY[2e0, 2e0],
                    ARRAY[ARRAY[1e0], ARRAY[nan()]],
                    ARRAY[ARRAY[2e0], ARRAY[2e0]]) t(x, y, a, b)
                """))
                .matches("VALUES (true, true), (false, false)");
    }

    @Test
    public void testInShortCircuit()
    {
        // Because of the non-deterministic expression `rand()` referenced twice
        // in the projection (`x + x`), the in-predicate cannot be inlined into Values.
        // It is instead processed with the use of generated code which applies the short-circuit
        // logic and finds a match without evaluating the failing item.
        assertThat(assertions.query("SELECT IF(y IN (2, 4, 3, 5 / 0), 1e0, x + x) FROM (VALUES (rand(), 3)) t(x, y)")).matches("VALUES 1e0");

        assertThat(assertions.query("SELECT 3 IN (2, 4, 3, 5 / 0)")).matches("VALUES true");
        assertThat(assertions.query("SELECT NULL IN (5 / 0, 1)")).matches("VALUES CAST(NULL AS boolean)");
    }

    @Test
    public void testInlineNullBind()
    {
        // https://github.com/trinodb/trino/issues/3411
        assertThat(assertions.query("SELECT try(k) FROM (SELECT null) t(k)")).matches("VALUES null");
    }

    @Test
    public void testTryOverLetBoundExpression()
    {
        // NULLIF and BETWEEN bind a non-trivial operand with a Let so it is evaluated once. Inside
        // the lambda that TRY desugars to, that binding must not be treated as a captured symbol.
        assertThat(assertions.query("SELECT try(nullif(trim('harsh'), ''))")).matches("VALUES CAST('harsh' AS varchar(5))");
        assertThat(assertions.query("SELECT try(nullif(trim('  '), ''))")).matches("VALUES CAST(null AS varchar(2))");
        assertThat(assertions.query("SELECT try(nullif(trim(x), '')) FROM (VALUES ' abc ', '   ') t(x)")).matches("VALUES CAST('abc' AS varchar(5)), null");

        assertThat(assertions.query("SELECT try(trim(x) BETWEEN 'a' AND 'z') FROM (VALUES ' abc ', ' zzz ') t(x)")).matches("VALUES true, false");

        // the Let-bound operand may itself fail, in which case TRY must swallow the failure
        assertThat(assertions.query("SELECT try(nullif(x / 0, 1)) FROM (VALUES 1) t(x)")).matches("VALUES cast(null AS integer)");
    }

    @Test
    public void testNullableNonDeterministicConditionsInFilter()
    {
        // The inner IF is always false or NULL, so these predicates must retain every row.
        assertThat(assertions.query("SELECT count(*) FROM UNNEST(sequence(1, 1000)) t(x) WHERE IF(IF(random() < 0.5, CAST(NULL AS boolean), false), false, true)"))
                .matches("VALUES BIGINT '1000'");

        assertThat(assertions.query("SELECT count(*) FROM UNNEST(sequence(1, 1000)) t(x) WHERE CASE WHEN IF(random() < 0.5, CAST(NULL AS boolean), false) THEN false WHEN x < 0 THEN NULL ELSE true END"))
                .matches("VALUES BIGINT '1000'");

        assertThat(assertions.query("SELECT count(*) FROM UNNEST(sequence(1, 1000)) t(x) WHERE NULLIF(true, IF(random() < 0.5, CAST(NULL AS boolean), false))"))
                .matches("VALUES BIGINT '1000'");
    }

    @Test
    public void testNullableNonDeterministicConditionInProjection()
    {
        assertThat(assertions.query("SELECT count_if(IF(IF(random() < 0.5, CAST(NULL AS boolean), false), false, true)) FROM UNNEST(sequence(1, 1000)) t(x)"))
                .matches("VALUES BIGINT '1000'");
    }

    @Test
    public void testNonDeterministicYearInPredicate()
    {
        assertThat(assertions.query("SELECT count(*) FROM UNNEST(sequence(1, 1000)) t(x) WHERE year(date_add('year', 2 * CAST(floor(random() * 2) AS integer), DATE '2019-06-01')) IN (2019, 2021)"))
                .matches("VALUES BIGINT '1000'");
    }

    @Test
    public void testNonDeterministicYearIsNotDistinctFromInPredicate()
    {
        assertThat(assertions.query("SELECT count(*) BETWEEN 4000 AND 6000 FROM UNNEST(sequence(1, 10000)) t(x) WHERE year(IF(random() < 0.5, NULL, DATE '2019-06-01')) IS NOT DISTINCT FROM 2019"))
                .matches("VALUES true");
    }

    @Test
    public void testNonDeterministicDateTruncIsNotDistinctFromInPredicate()
    {
        assertThat(assertions.query("SELECT count(*) BETWEEN 4000 AND 6000 FROM UNNEST(sequence(1, 10000)) t(x) WHERE date_trunc('year', IF(random() < 0.5, NULL, DATE '2019-06-01')) IS NOT DISTINCT FROM DATE '2019-01-01'"))
                .matches("VALUES true");
    }

    @Test
    public void testNonDeterministicEqualityDisjunction()
    {
        // random(0, 5) draws from {0, 1, 2, 3, 4}. Each disjunct draws independently, so a row passes with
        // probability 1 - 0.8^5 (~6723/10000). If the disjuncts are merged into a single IN predicate, this
        // would result in an always-true predicate.
        MaterializedResult result = assertions.execute("SELECT count(*) FROM UNNEST(sequence(1, 10000)) t(x) WHERE random(0, 5) = 0 OR random(0, 5) = 1 OR random(0, 5) = 2 OR random(0, 5) = 3 OR random(0, 5) = 4");
        assertThat((long) result.getOnlyValue()).isBetween(3000L, 9000L);
    }

    @Test
    public void testNonDeterministicInListValues()
    {
        // Each row has high chance of passing. If the IN list was de-duplicated, only 20% of rows would pass.
        // The OR + IN is necessary precondition to trigger NormalizeOrExpressionRewriter.
        MaterializedResult result = assertions.execute("SELECT count(*) FROM UNNEST(sequence(1, 10000)) t(i) WHERE mod(i, 5) = 7 OR mod(i, 5) IN (random(5), random(5), random(5), random(5), random(5), random(5), random(5), random(5), random(5), random(5), random(5), random(5), random(5))");
        assertThat((long) result.getOnlyValue()).isBetween(9000L, 9999L);
    }

    @Test
    public void testNonDeterministicDisjunctAmongMergedDisjuncts()
    {
        // mod(i, 5) is never 7 or 8, so only the non-deterministic disjunct can match, with probability 1/5.
        // Merging the deterministic disjuncts into an IN predicate must not drop it.
        MaterializedResult result = assertions.execute("SELECT count(*) FROM UNNEST(sequence(1, 10000)) t(i) WHERE mod(i, 5) = 7 OR mod(i, 5) = 8 OR mod(i, 5) = random(5)");
        assertThat((long) result.getOnlyValue()).isBetween(1000L, 4000L);
    }

    @Test
    public void testNegatedArrayComparisonWithNaN()
    {
        assertThat(assertions.query(
                """
                SELECT id, NOT (a < b), NOT (a <= b), NOT (a > b), NOT (a >= b)
                FROM (VALUES (1, ARRAY[nan()], ARRAY[1e0]), (2, ARRAY[1e0], ARRAY[2e0])) t(id, a, b)
                """))
                .matches("VALUES (1, true, true, true, true), (2, false, false, true, true)");
    }

    @Test
    public void testNegatedRowComparisonWithNaN()
    {
        assertThat(assertions.query(
                """
                SELECT id, NOT (a < b), NOT (a <= b), NOT (a > b), NOT (a >= b)
                FROM (VALUES (1, ROW(nan()), ROW(1e0)), (2, ROW(1e0), ROW(2e0))) t(id, a, b)
                """))
                .matches("VALUES (1, true, true, true, true), (2, false, false, true, true)");
    }

    @Test
    public void testFilterOnNegatedComparisonWithNaN()
    {
        assertThat(assertions.query(
                """
                SELECT id FROM (VALUES (1, ARRAY[nan()], ARRAY[1e0]), (2, ARRAY[1e0], ARRAY[2e0]), (3, ARRAY[2e0], ARRAY[1e0])) t(id, a, b)
                WHERE NOT (a < b)
                """))
                .matches("VALUES 1, 3");
        assertThat(assertions.query(
                """
                SELECT id FROM (VALUES (1, ROW(nan()), ROW(1e0)), (2, ROW(1e0), ROW(2e0)), (3, ROW(2e0), ROW(1e0))) t(id, a, b)
                WHERE NOT (a < b)
                """))
                .matches("VALUES 1, 3");
        assertThat(assertions.query(
                """
                SELECT id FROM (VALUES (1, ROW(nan())), (2, ROW(1e0)), (3, ROW(2e0))) t(id, a)
                WHERE NOT (a < ROW(1.5e0))
                """))
                .matches("VALUES 1, 3");
    }

    @Test
    public void testNullableIfConditionInFilter()
    {
        assertThat(assertions.query("SELECT x FROM UNNEST(ARRAY[true, false, NULL]) t(x) WHERE IF(x, false, true)"))
                .matches("VALUES false, CAST(NULL AS boolean)");
    }

    @Test
    public void testNestedIfSkipsInnerConditionOnNullOuterCondition()
    {
        assertThat(assertions.query("SELECT IF(x > 0 AND 10 / z > 1, 'v') FROM (VALUES (CAST(NULL AS integer), 0)) t(x, z)"))
                .failure().hasMessage("Division by zero");
        // 10 / z in the inner condition would fail if evaluated eagerly (e.g. by flattening IF)
        assertThat(assertions.query("SELECT IF(x > 0, IF(10 / z > 1, 'v')) FROM (VALUES (CAST(NULL AS integer), 0)) t(x, z)"))
                .matches("VALUES CAST(NULL AS varchar(1))");
    }

    @Test
    public void testIsNullOfComparisonWithNestedNull()
    {
        assertThat(assertions.query(
                """
                SELECT
                    (r = ROW(1, 2)) IS NULL,
                    (r <> ROW(1, 2)) IS NULL,
                    (r IN (ROW(1, 2))) IS NULL,
                    (r = ROW(1, 2)) IS NOT DISTINCT FROM NULL,
                    (r = ROW(1, 2)) IS NOT NULL,
                    (a = ARRAY[2]) IS NULL,
                    (a <> ARRAY[2]) IS NULL,
                    (a IN (ARRAY[2])) IS NULL,
                    (a = ARRAY[2]) IS NOT DISTINCT FROM NULL,
                    (a = ARRAY[2]) IS NOT NULL,
                    (m = MAP(ARRAY[1], ARRAY[2])) IS NULL,
                    (m <> MAP(ARRAY[1], ARRAY[2])) IS NULL,
                    (m IN (MAP(ARRAY[1], ARRAY[2]))) IS NULL,
                    (m = MAP(ARRAY[1], ARRAY[2])) IS NOT DISTINCT FROM NULL,
                    (m = MAP(ARRAY[1], ARRAY[2])) IS NOT NULL
                FROM (VALUES (ROW(1, CAST(NULL AS integer)), ARRAY[CAST(NULL AS integer)], MAP(ARRAY[1], ARRAY[CAST(NULL AS integer)]))) t(r, a, m)
                """))
                .matches("VALUES (true, true, true, true, false, true, true, true, true, false, true, true, true, true, false)");
    }

    @Test
    public void testFilterOnIsNullOfComparisonWithNestedNull()
    {
        assertThat(assertions.query("SELECT x FROM (VALUES (1, ROW(1, CAST(NULL AS integer)))) t(x, r) WHERE (r = ROW(1, 2)) IS NULL"))
                .matches("VALUES 1");
        assertThat(assertions.query("SELECT x FROM (VALUES (1, ARRAY[CAST(NULL AS integer)])) t(x, a) WHERE (a = ARRAY[2]) IS NULL"))
                .matches("VALUES 1");
        assertThat(assertions.query("SELECT x FROM (VALUES (1, MAP(ARRAY[1], ARRAY[CAST(NULL AS integer)]))) t(x, m) WHERE (m = MAP(ARRAY[1], ARRAY[2])) IS NULL"))
                .matches("VALUES 1");
    }

    @Test
    public void testCoalesceOfComparisonWithNestedNull()
    {
        assertThat(assertions.query(
                """
                SELECT
                    coalesce(ROW(x, y) = ROW(1, 2), true),
                    coalesce(ROW(x, y) IN (ROW(1, 2), ROW(3, 4)), true),
                    coalesce(ARRAY[x, y] = ARRAY[1, 2], true),
                    coalesce(ARRAY[x, y] IN (ARRAY[1, 2], ARRAY[3, 4]), true),
                    coalesce(MAP(ARRAY[x], ARRAY[y]) = MAP(ARRAY[1], ARRAY[2]), true),
                    coalesce(MAP(ARRAY[x], ARRAY[y]) IN (MAP(ARRAY[1], ARRAY[2]), MAP(ARRAY[3], ARRAY[4])), true)
                FROM (VALUES (1, CAST(NULL AS integer))) t(x, y)
                """))
                .matches("VALUES (true, true, true, true, true, true)");
    }

    @Test
    public void testNullSafeEqualityFilter()
    {
        // UNNEST keeps operands nonconstant so RecognizeNullSafeEquality rewrites the filter.
        assertThat(assertions.query(
                """
                SELECT id
                FROM UNNEST(
                    ARRAY[1, 2, 3, 4, 5],
                    ARRAY[BIGINT '10', BIGINT '10', BIGINT '10', NULL, NULL],
                    ARRAY[BIGINT '10', BIGINT '20', NULL, BIGINT '10', NULL]) t(id, a, b)
                WHERE a = b OR (a IS NULL AND b IS NULL)
                """))
                .matches("VALUES 1, 5");

        assertThat(assertions.query(
                """
                SELECT id
                FROM UNNEST(
                    ARRAY[1, 2, 3, 4, 5],
                    ARRAY[BIGINT '10', BIGINT '10', BIGINT '10', NULL, NULL],
                    ARRAY[BIGINT '10', BIGINT '20', NULL, BIGINT '10', NULL]) t(id, a, b)
                WHERE (a = b OR a IS NULL) AND (a = b OR b IS NULL)
                """))
                .matches("VALUES 1, 5");

        assertThat(assertions.query(
                """
                SELECT l.id, r.id
                FROM (SELECT id, a FROM UNNEST(ARRAY[1, 2, 3], ARRAY[BIGINT '10', BIGINT '20', NULL]) t(id, a)) l
                LEFT JOIN (SELECT id, b FROM UNNEST(ARRAY[10, 20], ARRAY[BIGINT '10', NULL]) t(id, b)) r
                ON l.a = r.b OR (l.a IS NULL AND r.b IS NULL)
                """))
                .matches("VALUES (1, 10), (2, CAST(NULL AS integer)), (3, 20)");

        // DOUBLE and REAL NaN values
        assertThat(assertions.query(
                """
                SELECT id
                FROM UNNEST(
                    ARRAY[1, 2, 3, 4],
                    ARRAY[nan(), DOUBLE '1.0', NULL, nan()],
                    ARRAY[nan(), DOUBLE '1.0', NULL, NULL]) t(id, a, b)
                WHERE a = b OR (a IS NULL AND b IS NULL)
                """))
                .matches("VALUES 2, 3");

        assertThat(assertions.query(
                """
                SELECT id
                FROM UNNEST(
                    ARRAY[1, 2, 3],
                    ARRAY[CAST(nan() AS real), REAL '1.0', NULL],
                    ARRAY[CAST(nan() AS real), REAL '1.0', NULL]) t(id, a, b)
                WHERE a = b OR (a IS NULL AND b IS NULL)
                """))
                .matches("VALUES 2, 3");

        // Structural values with nested nulls
        assertThat(assertions.query(
                """
                SELECT id
                FROM (
                    SELECT
                        id,
                        CASE id WHEN 1 THEN ROW(1, CAST(NULL AS integer)) WHEN 2 THEN ROW(1, 2) END a,
                        CASE id WHEN 1 THEN ROW(1, CAST(NULL AS integer)) WHEN 2 THEN ROW(1, 2) END b
                    FROM UNNEST(ARRAY[1, 2, 3]) t(id))
                WHERE a = b OR (a IS NULL AND b IS NULL)
                """))
                .matches("VALUES 2, 3");

        assertThat(assertions.query(
                """
                SELECT id
                FROM UNNEST(
                    ARRAY[1, 2, 3],
                    ARRAY[ARRAY[1, CAST(NULL AS integer)], ARRAY[1, 2], CAST(NULL AS ARRAY(integer))],
                    ARRAY[ARRAY[1, CAST(NULL AS integer)], ARRAY[1, 2], CAST(NULL AS ARRAY(integer))]) t(id, a, b)
                WHERE a = b OR (a IS NULL AND b IS NULL)
                """))
                .matches("VALUES 2, 3");

        assertThat(assertions.query(
                """
                SELECT id
                FROM UNNEST(
                    ARRAY[1, 2, 3],
                    ARRAY[MAP(ARRAY[1], ARRAY[CAST(NULL AS integer)]), MAP(ARRAY[1], ARRAY[2]), CAST(NULL AS MAP(integer, integer))],
                    ARRAY[MAP(ARRAY[1], ARRAY[CAST(NULL AS integer)]), MAP(ARRAY[1], ARRAY[2]), CAST(NULL AS MAP(integer, integer))]) t(id, a, b)
                WHERE a = b OR (a IS NULL AND b IS NULL)
                """))
                .matches("VALUES 2, 3");

        // Null pair before an intervening failing term
        assertThat(assertions.query(
                """
                SELECT id
                FROM UNNEST(
                    ARRAY[1, 2, 3],
                    ARRAY[NULL, BIGINT '1', BIGINT '1'],
                    ARRAY[NULL, BIGINT '1', BIGINT '2'],
                    ARRAY[BIGINT '0', BIGINT '0', BIGINT '1']) t(id, a, b, x)
                WHERE (a IS NULL AND b IS NULL) OR (1 / x = 1) OR (a = b)
                """))
                .matches("VALUES 1, 2, 3");

        // Fallible operand short-circuited by = and a later TRUE disjunct
        assertThat(assertions.query(
                """
                SELECT id
                FROM UNNEST(
                    ARRAY[1, 2],
                    ARRAY[NULL, BIGINT '1'],
                    ARRAY[BIGINT '0', BIGINT '1'],
                    ARRAY[true, false]) t(id, a, x, c)
                WHERE (a = (1 / x)) OR c OR (a IS NULL AND (1 / x) IS NULL)
                """))
                .matches("VALUES 1, 2");

        // Repeated IS NULL terms in one conjunct
        assertThat(assertions.query(
                """
                SELECT id
                FROM UNNEST(
                    ARRAY[1, 2, 3, 4],
                    ARRAY[BIGINT '2', BIGINT '2', BIGINT '2', NULL],
                    ARRAY[BIGINT '3', BIGINT '2', NULL, BIGINT '3'],
                    ARRAY[true, true, true, true]) t(id, a, b, f)
                WHERE (a = b OR a IS NULL OR a IS NULL OR b IS NULL OR b IS NULL) AND f
                """))
                .matches("VALUES 2, 3, 4");

        // CNF expansion of (a IS NOT DISTINCT FROM b) OR (c IS NOT DISTINCT FROM d)
        assertThat(assertions.query(
                """
                SELECT id
                FROM UNNEST(
                    ARRAY[1, 2, 3, 4],
                    ARRAY[BIGINT '1', BIGINT '1', NULL, BIGINT '1'],
                    ARRAY[BIGINT '2', BIGINT '1', NULL, BIGINT '2'],
                    ARRAY[CAST(NULL AS bigint), BIGINT '3', BIGINT '4', BIGINT '4'],
                    ARRAY[BIGINT '5', BIGINT '6', BIGINT '7', BIGINT '4']) t(id, a, b, c, d)
                WHERE (a = b OR a IS NULL OR c = d OR c IS NULL)
                    AND (a = b OR a IS NULL OR c = d OR d IS NULL)
                    AND (a = b OR b IS NULL OR c = d OR c IS NULL)
                    AND (a = b OR b IS NULL OR c = d OR d IS NULL)
                """))
                .matches("VALUES 2, 3, 4");
    }
}
