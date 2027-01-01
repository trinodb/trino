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
package io.trino.sql.planner.verifier;

import io.trino.sql.planner.verifier.Verdict.Kind;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static io.trino.sql.planner.verifier.Verdict.Kind.EQUIVALENT;
import static io.trino.sql.planner.verifier.Verdict.Kind.NEW_FAILURE;
import static io.trino.sql.planner.verifier.Verdict.Kind.WRONG_ROWS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/**
 * Checks that the verifier proves the rewrites that are right, and finds tables for the ones that look almost the same but are
 * wrong. Each pair of queries is a rewrite, where the queries are planned without any optimization.
 */
@TestInstance(PER_CLASS)
class TestPlanVerifier
{
    private VerifierPlans plans;

    @BeforeAll
    void setUp()
    {
        plans = new VerifierPlans();
    }

    @AfterAll
    void tearDown()
    {
        plans.close();
        plans = null;
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock =
            """
            # An outer join whose rows of nulls are dropped
            SELECT r.a, s.b FROM r LEFT JOIN s ON r.a = s.a WHERE s.b > 0 | SELECT r.a, s.b FROM r JOIN s ON r.a = s.a WHERE s.b > 0
            SELECT r.a, s.b FROM r FULL JOIN s ON r.a = s.a WHERE s.b > 0 | SELECT r.a, s.b FROM r RIGHT JOIN s ON r.a = s.a WHERE s.b > 0
            SELECT r.a, s.b FROM r FULL JOIN s ON r.a = s.a WHERE r.b = s.b | SELECT r.a, s.b FROM r JOIN s ON r.a = s.a WHERE r.b = s.b
            # Swapped sides
            SELECT r.a, s.b FROM r JOIN s ON r.a = s.a | SELECT r.a, s.b FROM s JOIN r ON r.a = s.a
            SELECT r.a, s.b FROM r LEFT JOIN s ON r.a = s.a AND r.b > s.b | SELECT r.a, s.b FROM s RIGHT JOIN r ON r.a = s.a AND r.b > s.b
            SELECT r.a, s.b FROM r FULL JOIN s ON r.a = s.a | SELECT r.a, s.b FROM s FULL JOIN r ON r.a = s.a
            # Another join first
            SELECT r.c, s.c, t.c FROM (r JOIN s ON r.a = s.a) JOIN t ON s.b = t.b | SELECT r.c, s.c, t.c FROM r JOIN (s JOIN t ON s.b = t.b) ON r.a = s.a
            SELECT r.c, s.c, t.c FROM (r LEFT JOIN s ON r.a = s.a) LEFT JOIN t ON s.b = t.b | SELECT r.c, s.c, t.c FROM r LEFT JOIN (s LEFT JOIN t ON s.b = t.b) ON r.a = s.a
            SELECT r.c, s.c, t.c FROM (r LEFT JOIN s ON r.a = s.a) LEFT JOIN t ON r.b = t.b | SELECT r.c, s.c, t.c FROM (r LEFT JOIN t ON r.b = t.b) LEFT JOIN s ON r.a = s.a
            SELECT c FROM (SELECT * FROM r WHERE a IN (SELECT a FROM s)) WHERE b NOT IN (SELECT b FROM t) | SELECT c FROM (SELECT * FROM r WHERE b NOT IN (SELECT b FROM t)) WHERE a IN (SELECT a FROM s)
            # A semi join is a join with distinct rows, and an anti join of IN also looks for nulls
            SELECT b FROM r WHERE a IN (SELECT a FROM s) | SELECT r.b FROM r JOIN (SELECT DISTINCT a FROM s) s ON r.a = s.a
            SELECT b FROM r WHERE a IN (SELECT a FROM s) | SELECT b FROM r WHERE EXISTS (SELECT 1 FROM s WHERE s.a = r.a)
            SELECT b FROM r WHERE a NOT IN (SELECT a FROM s) | SELECT b FROM r WHERE NOT EXISTS (SELECT 1 FROM s WHERE s.a = r.a OR s.a IS NULL OR r.a IS NULL)
            # Duplicates before a join below INTERSECT
            SELECT a FROM r INTERSECT SELECT a FROM s | SELECT r.a FROM (SELECT DISTINCT a FROM r) r JOIN (SELECT DISTINCT a FROM s) s ON r.a IS NOT DISTINCT FROM s.a
            SELECT a FROM (SELECT r.a FROM r JOIN s ON r.b = s.b) INTERSECT SELECT a FROM t | SELECT DISTINCT r.a FROM (SELECT DISTINCT a, b FROM r) r JOIN (SELECT DISTINCT b FROM s) s ON r.b = s.b JOIN (SELECT DISTINCT a FROM t) t ON r.a IS NOT DISTINCT FROM t.a
            # Predicates below a join or an aggregation
            SELECT r.b, s.b FROM r LEFT JOIN s ON r.a = s.a WHERE r.b > 0 | SELECT r.b, s.b FROM (SELECT * FROM r WHERE b > 0) r LEFT JOIN s ON r.a = s.a
            SELECT a, count(*) FROM r GROUP BY a HAVING a > 0 | SELECT a, count(*) FROM r WHERE a > 0 GROUP BY a
            SELECT a, count(*) FROM r GROUP BY a HAVING IF(count(*) > 1, 10 / a > 2, false) | SELECT a, count(*) FROM r GROUP BY a HAVING count(*) > 1 AND IF(count(*) > 1, 10 / a > 2, false)
            # Conditions
            SELECT a FROM r WHERE NOT (a > 0 AND b > 0) | SELECT a FROM r WHERE NOT (a > 0) OR NOT (b > 0)
            SELECT CASE WHEN a > 0 THEN true ELSE false END FROM r | SELECT coalesce(a > 0, false) FROM r
            SELECT a = a FROM r | SELECT a IS NOT NULL OR CAST(NULL AS boolean) FROM r
            SELECT IF(b <> 0, 10 / b) FROM r | SELECT TRY(10 / b) FROM r
            # The terms of a condition can be evaluated in any order
            SELECT a FROM r WHERE b <> 0 AND 10 / b > 2 | SELECT a FROM r WHERE 10 / b > 2 AND b <> 0
            SELECT a FROM r WHERE (b <> 0 AND 10 / b > 2) OR a > 0 | SELECT a FROM r WHERE (b <> 0 OR a > 0) AND (10 / b > 2 OR a > 0)
            """)
    void testRightRewrites(@Language("SQL") String original, @Language("SQL") String rewritten)
    {
        assertVerdict(original, rewritten, EQUIVALENT);
    }

    /**
     * These proofs take too long for more rows
     */
    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock =
            """
            SELECT r.c, s.c, t.c FROM (r FULL JOIN s ON r.a = s.a) FULL JOIN t ON s.b = t.b | SELECT r.c, s.c, t.c FROM r FULL JOIN (s FULL JOIN t ON s.b = t.b) ON r.a = s.a
            SELECT s.b, sum(r.b) FROM r JOIN s ON r.a = s.a GROUP BY s.b | SELECT s.b, sum(r.total) FROM (SELECT a, sum(b) total FROM r GROUP BY a) r JOIN s ON r.a = s.a GROUP BY s.b
            """)
    void testRightRewritesOfSmallerTables(@Language("SQL") String original, @Language("SQL") String rewritten)
    {
        assertVerdict(new PlanVerifier(2), original, rewritten, EQUIVALENT);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock =
            """
            # The predicate accepts the rows of nulls
            SELECT r.a, s.b FROM r LEFT JOIN s ON r.a = s.a WHERE s.b IS NULL | SELECT r.a, s.b FROM r JOIN s ON r.a = s.a WHERE s.b IS NULL
            SELECT r.a, s.b FROM r LEFT JOIN s ON r.a = s.a WHERE coalesce(s.b, 1) > 0 | SELECT r.a, s.b FROM r JOIN s ON r.a = s.a WHERE coalesce(s.b, 1) > 0
            # Keeps the unmatched rows of the other side
            SELECT r.a, s.b FROM r FULL JOIN s ON r.a = s.a WHERE s.b > 0 | SELECT r.a, s.b FROM r LEFT JOIN s ON r.a = s.a WHERE s.b > 0
            # Swaps the sides, but not the type
            SELECT r.a, s.b FROM r LEFT JOIN s ON r.a = s.a | SELECT r.a, s.b FROM s LEFT JOIN r ON r.a = s.a
            # The second condition is true for the rows of nulls
            SELECT r.c, s.c, t.c FROM (r LEFT JOIN s ON r.a = s.a) LEFT JOIN t ON coalesce(s.b, 1) = t.b | SELECT r.c, s.c, t.c FROM r LEFT JOIN (s LEFT JOIN t ON coalesce(s.b, 1) = t.b) ON r.a = s.a
            SELECT r.c, s.c, t.c FROM (r LEFT JOIN s ON r.a = s.a) JOIN t ON s.b = t.b | SELECT r.c, s.c, t.c FROM r LEFT JOIN (s JOIN t ON s.b = t.b) ON r.a = s.a
            # A condition of an outer join does not filter the outer side
            SELECT r.b, s.b FROM r LEFT JOIN s ON r.a = s.a AND r.b > 0 | SELECT r.b, s.b FROM (SELECT * FROM r WHERE b > 0) r LEFT JOIN s ON r.a = s.a
            # Duplicates of the subquery
            SELECT b FROM r WHERE a IN (SELECT a FROM s) | SELECT r.b FROM r JOIN s ON r.a = s.a
            # Nulls of the subquery
            SELECT b FROM r WHERE a NOT IN (SELECT a FROM s) | SELECT b FROM r WHERE NOT EXISTS (SELECT 1 FROM s WHERE s.a = r.a)
            # Duplicates and nulls of a set operation
            SELECT a FROM r INTERSECT SELECT a FROM s | SELECT a FROM r INTERSECT ALL SELECT a FROM s
            SELECT a FROM r INTERSECT SELECT a FROM s | SELECT r.a FROM (SELECT DISTINCT a FROM r) r JOIN (SELECT DISTINCT a FROM s) s ON r.a = s.a
            SELECT a FROM r INTERSECT ALL SELECT a FROM s | SELECT r.a FROM r JOIN (SELECT DISTINCT a FROM s) s ON r.a IS NOT DISTINCT FROM s.a
            SELECT a FROM r UNION ALL SELECT a FROM s | SELECT a FROM r UNION SELECT a FROM s
            # Drops duplicates that still count
            SELECT r.b, s.b FROM r JOIN s ON r.a = s.a INTERSECT ALL SELECT a, b FROM t | SELECT r.b, s.b FROM (SELECT DISTINCT a, b FROM r) r JOIN s ON r.a = s.a INTERSECT ALL SELECT a, b FROM t
            # A group without a match has no row to count
            SELECT b, (SELECT count(*) FROM s WHERE s.a = r.a) FROM r | SELECT r.b, s.n FROM r LEFT JOIN (SELECT a, count(*) n FROM s GROUP BY a) s ON r.a = s.a
            SELECT r.b, count(*) FROM r CROSS JOIN s GROUP BY r.b | SELECT r.b, CAST(sum(s.n) AS bigint) FROM r CROSS JOIN (SELECT count(*) n FROM s) s GROUP BY r.b
            # The total has a row without any input
            SELECT a, count(*) FROM r GROUP BY ROLLUP (a) HAVING a IS NULL | SELECT a, count(*) FROM r WHERE a IS NULL GROUP BY ROLLUP (a)
            # Conditions
            SELECT a FROM r WHERE NOT (a > 0 AND b > 0) | SELECT a FROM r WHERE NOT (a > 0) AND NOT (b > 0)
            SELECT CASE WHEN a > 0 THEN true ELSE false END FROM r | SELECT a > 0 FROM r
            SELECT a = a FROM r | SELECT true FROM r
            SELECT IF(a > 0, b, c) FROM r | SELECT IF(NOT (a > 0), c, b) FROM r
            """)
    void testWrongRows(@Language("SQL") String original, @Language("SQL") String rewritten)
    {
        assertVerdict(original, rewritten, WRONG_ROWS);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock =
            """
            # Divides for groups that another condition drops
            SELECT a, count(*) FROM r GROUP BY a HAVING IF(count(*) > 1, 10 / a > 2, false) | SELECT a, count(*) FROM r WHERE 10 / a > 2 GROUP BY a HAVING count(*) > 1
            # Divides for rows without a match
            SELECT r.a, s.b FROM r JOIN s ON r.a = s.a WHERE 10 / s.b > 2 | SELECT r.a, s.b FROM r JOIN (SELECT * FROM s WHERE 10 / b > 2) s ON r.a = s.a
            SELECT r.a, s.b FROM r LEFT JOIN s ON r.a = s.a AND 10 / s.b > 2 | SELECT r.a, s.b FROM r LEFT JOIN (SELECT * FROM s WHERE 10 / b > 2) s ON r.a = s.a
            # AND does not protect the division, and neither does a branch that comes later
            SELECT a FROM r WHERE IF(b <> 0, 10 / b > 2, false) | SELECT a FROM r WHERE b <> 0 AND 10 / b > 2
            SELECT CASE WHEN b = 0 THEN 1 WHEN 10 / b > 2 THEN 2 END FROM r | SELECT CASE WHEN 10 / b > 2 THEN 2 WHEN b = 0 THEN 1 END FROM r
            SELECT coalesce(b, 10 / a) FROM r | SELECT IF(10 / a > 0, coalesce(b, 10 / a), coalesce(b, 10 / a)) FROM r
            SELECT TRY(10 / b) FROM r | SELECT 10 / b FROM r
            """)
    void testNewFailures(@Language("SQL") String original, @Language("SQL") String rewritten)
    {
        assertVerdict(original, rewritten, NEW_FAILURE);
    }

    private void assertVerdict(String original, String rewritten, Kind expected)
    {
        assertVerdict(new PlanVerifier(3), original, rewritten, expected);
    }

    private void assertVerdict(PlanVerifier verifier, String original, String rewritten, Kind expected)
    {
        Verdict verdict = verifier.verify(plans.original(original), plans.original(rewritten));
        assertThat(verdict.kind())
                .as("%s%n%s%n%s", original, rewritten, verdict)
                .isEqualTo(expected);
        if (expected != EQUIVALENT) {
            // Duplicates need a second row
            assertThat(verdict.tableRows()).isLessThanOrEqualTo(2);
        }
    }
}
