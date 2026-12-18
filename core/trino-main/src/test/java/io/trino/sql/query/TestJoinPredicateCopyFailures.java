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

import io.trino.Session;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/// Predicates that may fail are not moved below joins.
@TestInstance(PER_CLASS)
public class TestJoinPredicateCopyFailures
{
    // The division fails only for x = 3, which the outer side does not contain
    private static final String OUTER = "UNNEST(ARRAY[1, 2, 4, 5]) t(x)";
    // random() keeps the optimizer from deriving a domain from the values, which would hide the failure
    private static final String INNER = "(SELECT * FROM (VALUES 1, 2, 3, 4, 5) u(y) WHERE random() >= 0) u";

    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testCrossJoinWithEmptySide()
    {
        // The join produces no rows, so SQL never evaluates the predicate
        assertThat(assertions.query(
                """
                SELECT t.x, u.y
                FROM (SELECT x FROM %s WHERE random() < 0) t
                CROSS JOIN %s
                WHERE 10 / (u.y - 3) > 0
                """.formatted(OUTER, INNER)))
                .returnsEmptyResult();
        assertThat(assertions.query(
                """
                SELECT t.x, u.y
                FROM (SELECT x FROM %s WHERE random() < 0) t
                JOIN %s ON 10 / (u.y - 3) > 0
                """.formatted(OUTER, INNER)))
                .returnsEmptyResult();
    }

    @Test
    public void testOuterJoin()
    {
        assertThat(assertions.query(
                """
                SELECT t.x, u.y
                FROM (SELECT x FROM %s WHERE 10 / (x - 3) > 6) t
                LEFT JOIN %s ON u.y = t.x
                """.formatted(OUTER, INNER)))
                .matches("VALUES (4, 4)");
        assertThat(assertions.query(
                """
                SELECT t.x, u.y
                FROM %s
                LEFT JOIN %s ON u.y = t.x
                WHERE 10 / (t.x - 3) > 6
                """.formatted(OUTER, INNER)))
                .matches("VALUES (4, 4)");
        assertThat(assertions.query(
                """
                SELECT t.x, u.y
                FROM %s
                LEFT JOIN %s ON u.y = t.x AND 10 / (t.x - 3) > 6
                """.formatted(OUTER, INNER)))
                .matches("VALUES (1, CAST(NULL AS INTEGER)), (2, NULL), (4, 4), (5, NULL)");
    }

    @Test
    public void testOuterJoinConditionOnInnerSide()
    {
        // The join evaluates the condition only on the inner rows that match an outer row
        assertThat(assertions.query(
                """
                SELECT t.x, u.y
                FROM %s
                LEFT JOIN %s ON u.y = t.x AND 10 / (u.y - 3) > 6
                """.formatted(OUTER, INNER)))
                .matches("VALUES (1, CAST(NULL AS INTEGER)), (2, NULL), (4, 4), (5, NULL)");
        assertThat(assertions.query(
                """
                SELECT t.x, u.y
                FROM (SELECT x FROM %s WHERE random() < 0) t
                LEFT JOIN %s ON u.y = t.x AND 10 / (u.y - 3) > 6
                """.formatted(OUTER, INNER)))
                .returnsEmptyResult();
    }

    @Test
    public void testOuterJoinFallibleEquality()
    {
        assertThat(assertions.query(
                """
                SELECT t.x, u.y
                FROM %s
                LEFT JOIN %s ON u.y = t.x
                WHERE 10 / (t.x - 3) = 10
                """.formatted(OUTER, INNER)))
                .matches("VALUES (4, 4)");
        assertThat(assertions.query(
                """
                SELECT t.x, u.y
                FROM (SELECT x FROM %s WHERE 10 / (x - 3) = 10) t
                LEFT JOIN %s ON u.y = t.x
                """.formatted(OUTER, INNER)))
                .matches("VALUES (4, 4)");
        assertThat(assertions.query(
                """
                SELECT t.x, u.y
                FROM %s
                LEFT JOIN %s ON u.y = t.x AND 10 / (t.x - 3) = 10
                """.formatted(OUTER, INNER)))
                .matches("VALUES (1, CAST(NULL AS INTEGER)), (2, NULL), (4, 4), (5, NULL)");
    }

    @Test
    public void testRightAndFullJoin()
    {
        assertThat(assertions.query(
                """
                SELECT t.x, u.y
                FROM %s
                RIGHT JOIN (SELECT x FROM %s WHERE 10 / (x - 3) > 6) t ON u.y = t.x
                """.formatted(INNER, OUTER)))
                .matches("VALUES (4, 4)");
        assertThat(assertions.query(
                """
                SELECT t.x, u.y
                FROM %s
                RIGHT JOIN (SELECT x FROM %s) t ON u.y = t.x
                WHERE 10 / (t.x - 3) > 6
                """.formatted(INNER, OUTER)))
                .matches("VALUES (4, 4)");
        assertThat(assertions.query(
                """
                SELECT t.x, u.y
                FROM %s
                FULL JOIN %s ON u.y = t.x
                WHERE 10 / (t.x - 3) > 6
                """.formatted(OUTER, INNER)))
                .matches("VALUES (4, 4)");
    }

    @Test
    public void testSemiJoin()
    {
        assertThat(assertions.query(
                """
                SELECT x
                FROM (SELECT x FROM %s WHERE 10 / (x - 3) > 6)
                WHERE x IN (SELECT y FROM %s)
                """.formatted(OUTER, INNER)))
                .matches("VALUES 4");
        assertThat(assertions.query(
                """
                SELECT x
                FROM %s
                WHERE x IN (SELECT y FROM %s) AND 10 / (x - 3) > 6
                """.formatted(OUTER, INNER)))
                .matches("VALUES 4");
        assertThat(assertions.query(
                """
                SELECT y
                FROM %s
                WHERE y IN (SELECT x FROM %s WHERE 10 / (x - 3) > 6)
                """.formatted(INNER, OUTER)))
                .matches("VALUES 4");
    }

    @Test
    public void testSemiJoinInheritedPredicate()
    {
        // The semi join removes x = 3, on which the predicate above it fails
        assertThat(assertions.query(
                """
                SELECT x
                FROM (
                    SELECT x FROM UNNEST(ARRAY[1, 2, 3, 4, 5]) t(x)
                    WHERE x IN (SELECT y FROM (VALUES 1, 2, 4, 5) u(y) WHERE random() >= 0))
                WHERE 10 / (x - 3) > 6
                """))
                .matches("VALUES 4");
    }

    @Test
    public void testSemiJoinFallibleEquality()
    {
        assertThat(assertions.query(
                """
                SELECT x
                FROM %s
                WHERE x IN (SELECT y FROM %s) AND 10 / (x - 3) = 10
                """.formatted(OUTER, INNER)))
                .matches("VALUES 4");
        assertThat(assertions.query(
                """
                SELECT x
                FROM (SELECT x FROM %s WHERE 10 / (x - 3) = 10)
                WHERE x IN (SELECT y FROM %s)
                """.formatted(OUTER, INNER)))
                .matches("VALUES 4");
        assertThat(assertions.query(
                """
                SELECT y
                FROM %s
                WHERE y IN (SELECT x FROM %s WHERE 10 / (x - 3) = 10)
                """.formatted(INNER, OUTER)))
                .matches("VALUES 4");
    }

    @Test
    public void testUnsafePushdown()
    {
        Session session = assertions.sessionBuilder()
                .setSystemProperty("allow_unsafe_pushdown", "true")
                .build();
        assertThat(assertions.query(
                session,
                """
                SELECT t.x, u.y
                FROM (SELECT x FROM %s WHERE 10 / (x - 3) > 6) t
                LEFT JOIN %s ON u.y = t.x
                """.formatted(OUTER, INNER)))
                .failure()
                .hasMessageContaining("Division by zero");
    }
}
