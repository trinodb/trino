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
import org.junit.jupiter.api.parallel.Execution;

import static io.trino.SystemSessionProperties.USE_LEGACY_DECORRELATOR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestLateral
{
    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testUncorrelatedLateral()
    {
        assertThat(assertions.query(
                "SELECT * FROM LATERAL (VALUES 1, 2, 3)"))
                .matches("VALUES 1, 2, 3");

        assertThat(assertions.query(
                "SELECT * FROM LATERAL (VALUES 1), (VALUES 'a')"))
                .matches("VALUES (1, 'a')");

        assertThat(assertions.query(
                "SELECT * FROM LATERAL (VALUES 1) CROSS JOIN (VALUES 'a')"))
                .matches("VALUES (1, 'a')");

        assertThat(assertions.query(
                "SELECT * FROM LATERAL (VALUES 1) t(a)"))
                .matches("VALUES 1");

        // The nested LATERAL is uncorrelated with respect to the subquery it belongs to. The column comes
        // from the outer query
        assertThat(assertions.query(
                "SELECT * FROM (VALUES 1) t(a), LATERAL (SELECT * FROM LATERAL (SELECT a))"))
                .matches("VALUES (1, 1)");

        assertThat(assertions.query(
                "SELECT (SELECT * FROM LATERAL (SELECT a)) FROM (VALUES 1) t(a)"))
                .matches("VALUES 1");
    }

    @Test
    public void testLeftJoinLateralWithDistinctAndProjection()
    {
        String query = "SELECT x, e, p FROM (VALUES 1, 2, 3) t(x) " +
                "LEFT JOIN LATERAL (SELECT e, true p FROM (SELECT DISTINCT ARRAY[y] e FROM (VALUES 1, 2, 2, 3) u(y) WHERE u.y > t.x)) ON true";
        assertThat(assertions.query(query))
                .matches("VALUES (1, ARRAY[2], true), (1, ARRAY[3], true), (2, ARRAY[3], true), (3, NULL, NULL)");
        assertThat(assertions.query(legacyDecorrelator(), query))
                .matches("VALUES (1, ARRAY[2], true), (1, ARRAY[3], true), (2, ARRAY[3], true), (3, NULL, NULL)");
    }

    @Test
    public void testLeftJoinLateralWithDistinctAndNonConstantProjection()
    {
        assertThat(assertions.query(
                "SELECT x, e, p, r FROM (VALUES 1, 2, 3) t(x) " +
                        "LEFT JOIN LATERAL (SELECT e, 42 p, coalesce(e, ARRAY[-1]) r FROM (SELECT DISTINCT ARRAY[y] e FROM (VALUES 1, 2, 2, 3) u(y) WHERE u.y > t.x)) ON true"))
                .matches("VALUES (1, ARRAY[2], 42, ARRAY[2]), (1, ARRAY[3], 42, ARRAY[3]), (2, ARRAY[3], 42, ARRAY[3]), (3, NULL, NULL, NULL)");
    }

    @Test
    public void testLeftJoinLateralWithDistinctAndFilterOnProjection()
    {
        assertThat(assertions.query(
                "SELECT x, e, p FROM (VALUES 1, 2, 3) t(x) " +
                        "LEFT JOIN LATERAL (SELECT e, 42 p FROM (SELECT DISTINCT ARRAY[y] e FROM (VALUES 1, 2, 2, 3) u(y) WHERE u.y > t.x)) ON true " +
                        "WHERE p IS NULL"))
                .matches("VALUES (3, CAST(NULL AS array(integer)), CAST(NULL AS integer))");
    }

    @Test
    public void testLeftJoinLateralWithDistinctAndCorrelatedProjection()
    {
        assertThat(assertions.query(
                "SELECT x, e, p FROM (VALUES 1, 2) t(x) " +
                        "LEFT JOIN LATERAL (SELECT e, t.x p FROM (SELECT DISTINCT ARRAY[y] e FROM (VALUES 1, 2, 2, 3) u(y) WHERE u.y > t.x)) ON true"))
                .matches("VALUES (1, ARRAY[2], 1), (1, ARRAY[3], 1), (2, ARRAY[3], 2)");

        assertThat(assertions.query(
                "SELECT x, e, p FROM (VALUES 1, 2, 3) t(x) " +
                        "LEFT JOIN LATERAL (SELECT e, t.x + 10 p FROM (SELECT DISTINCT ARRAY[y] e FROM (VALUES 1, 2, 2, 3) u(y) WHERE u.y > t.x)) ON true"))
                .matches("VALUES (1, ARRAY[2], 11), (1, ARRAY[3], 11), (2, ARRAY[3], 12), (3, NULL, NULL)");
    }

    @Test
    public void testLeftJoinLateralWithDistinctAndUnusedCorrelatedProjection()
    {
        assertThat(assertions.query(
                "SELECT x, e FROM (VALUES 1, 2, 3) t(x) " +
                        "LEFT JOIN LATERAL (SELECT e, t.x p FROM (SELECT DISTINCT ARRAY[y] e FROM (VALUES 1, 2, 2, 3) u(y) WHERE u.y > t.x)) ON true"))
                .matches("VALUES (1, ARRAY[2]), (1, ARRAY[3]), (2, ARRAY[3]), (3, NULL)");
    }

    @Test
    public void testLeftJoinLateralWithGroupByAndProjection()
    {
        assertThat(assertions.query(
                "SELECT x, e, p, r FROM (VALUES 1, 2, 3) t(x) " +
                        "LEFT JOIN LATERAL (SELECT e, 42 p, coalesce(e, ARRAY[-1]) r FROM (SELECT ARRAY[y] e FROM (VALUES 1, 2, 2, 3) u(y) WHERE u.y > t.x GROUP BY ARRAY[y])) ON true"))
                .matches("VALUES (1, ARRAY[2], 42, ARRAY[2]), (1, ARRAY[3], 42, ARRAY[3]), (2, ARRAY[3], 42, ARRAY[3]), (3, NULL, NULL, NULL)");
    }

    @Test
    public void testLeftJoinLateralWithGroupByAndFilterOnProjection()
    {
        assertThat(assertions.query(
                "SELECT x, e, p FROM (VALUES 1, 2, 3) t(x) " +
                        "LEFT JOIN LATERAL (SELECT ARRAY[y] e, 42 p FROM (VALUES 1, 2, 2, 3) u(y) WHERE u.y > t.x GROUP BY ARRAY[y]) ON true " +
                        "WHERE p IS NULL"))
                .matches("VALUES (3, CAST(NULL AS array(integer)), CAST(NULL AS integer))");
    }

    @Test
    public void testLeftJoinLateralWithDistinctColumnAndProjection()
    {
        assertThat(assertions.query(
                "SELECT x, e, p FROM (VALUES 1, 2, 3) t(x) " +
                        "LEFT JOIN LATERAL (SELECT e, 42 p FROM (SELECT DISTINCT y e FROM (VALUES 1, 2, 2, 3) u(y) WHERE u.y > t.x)) ON true"))
                .matches("VALUES (1, 2, 42), (1, 3, 42), (2, 3, 42), (3, NULL, NULL)");
    }

    @Test
    public void testNotInScope()
    {
        assertThat(assertions.query("SELECT * FROM (VALUES 1) t(a), (SELECT * FROM LATERAL (SELECT a))"))
                .failure().hasMessage("line 1:63: Column 'a' cannot be resolved");
    }

    @Test
    public void testLeftJoinLateralSelectingOuterColumn()
    {
        // the subquery's copy of t.b must be null for the input row without a match
        String query =
                """
                SELECT t.a, l.k, l.b
                FROM (VALUES (1, 10), (2, 20)) t(a, b)
                LEFT JOIN LATERAL (SELECT k, t.b FROM (SELECT k FROM (VALUES 1, 1) w(k) WHERE k = t.a GROUP BY k)) l(k, b) ON true
                """;
        assertThat(assertions.query(query))
                .matches("VALUES (1, 1, 10), (2, NULL, NULL)");
        assertThat(assertions.query(legacyDecorrelator(), query))
                .failure().hasMessageContaining("Given correlated subquery is not supported");
    }

    private Session legacyDecorrelator()
    {
        return Session.builder(assertions.getDefaultSession())
                .setSystemProperty(USE_LEGACY_DECORRELATOR, "true")
                .build();
    }
}
