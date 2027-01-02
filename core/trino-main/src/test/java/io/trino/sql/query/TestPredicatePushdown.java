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

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.testing.TestingHandles.TEST_CATALOG_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestPredicatePushdown
{
    private final QueryAssertions assertions;

    public TestPredicatePushdown()
    {
        Session session = testSessionBuilder()
                .setCatalog(TEST_CATALOG_NAME)
                .setSchema(TINY_SCHEMA_NAME)
                .build();
        QueryRunner runner = new StandaloneQueryRunner(session);
        runner.installPlugin(new TpchPlugin());
        runner.createCatalog(TEST_CATALOG_NAME, "tpch", ImmutableMap.of("tpch.splits-per-node", "1"));
        assertions = new QueryAssertions(runner);
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testBooleanCaseGuardsAggregationResults()
    {
        // Moving the result below the aggregation would evaluate it for groups rejected by the condition.
        assertThat(assertions.query(
                """
                SELECT x FROM (VALUES 0, 1, 1) t(x) GROUP BY x
                HAVING IF(count(*) > 1, 1 / x > 0, false)
                """))
                .matches("VALUES 1");

        assertThat(assertions.query(
                """
                SELECT k, cnt
                FROM (
                    SELECT k, cnt, CAST(k AS integer) AS n
                    FROM (SELECT k, count(*) AS cnt FROM (VALUES '1', '1', 'x') t(k) GROUP BY k))
                WHERE IF(cnt > 1, n > 0, false)
                """))
                .matches("VALUES ('1', BIGINT '2')");

        assertThat(assertions.query(
                """
                SELECT d
                FROM (VALUES
                    (DATE '5881580-07-11', TIMESTAMP '2000-01-01 00:00:00'),
                    (DATE '2001-01-01', TIMESTAMP '2002-01-01 00:00:00'),
                    (DATE '2001-01-01', TIMESTAMP '2002-01-01 00:00:00')) t(d, ts)
                GROUP BY d, ts
                HAVING IF(count(*) > 1, CAST(d AS timestamp(6)) < ts, false)
                """))
                .matches("VALUES DATE '2001-01-01'");
    }

    @Test
    public void testBooleanCoalescePreservesCaseEvaluationOrder()
    {
        assertThat(assertions.query(
                """
                SELECT x FROM (VALUES 0, 1, 1) t(x) GROUP BY x
                HAVING COALESCE(CASE WHEN count(*) = 1 THEN NULL WHEN 1 / x > 0 THEN true ELSE false END, false)
                """))
                .matches("VALUES 1");
    }

    @Test
    public void testConditionalExpressionWithFailingExpression()
    {
        assertThat(assertions.query("" +
                "WITH t (k, a) AS ( " +
                "    VALUES " +
                "        (1, 1), " +
                "        (2, 0) " +
                ")," +
                "u (k, v) AS ( " +
                "    VALUES" +
                "        (1, 'x'), " +
                "        (2, 'y') " +
                ") " +
                "SELECT * " +
                "FROM ( " +
                "    SELECT v, if(v = 'x', 1 / a) AS r" +
                "    FROM t JOIN u ON t.k = u.k " +
                ") " +
                "WHERE v = 'x' AND r IS NOT NULL"))
                .matches("VALUES ('x', 1)");

        assertThat(assertions.query(
                "WITH t (k, v) AS ( " +
                        "    VALUES " +
                        "        (1, 1), " +
                        "        (2, 0) " +
                        "), " +
                        "u (k) AS ( " +
                        "    VALUES 1, 2 " +
                        ") " +
                        "SELECT * " +
                        "FROM ( " +
                        "    SELECT t.k, if(t.k = 1, 1 / t.v) AS r " +
                        "    FROM t JOIN u ON t.k = u.k " +
                        ") " +
                        "WHERE k = 1 AND r <> 0"))
                .matches("VALUES (1, 1)");

        assertThat(assertions.query(
                "WITH t (k, v) AS ( " +
                        "    VALUES " +
                        "        (1, 1), " +
                        "        (2, 0) " +
                        "), " +
                        "u (k) AS ( " +
                        "    VALUES 1, 2 " +
                        ") " +
                        "SELECT * " +
                        "FROM ( " +
                        "    SELECT t.k, if(t.k = 1, 1 / t.v) AS r " +
                        "    FROM t LEFT JOIN u ON t.k = u.k " +
                        ") " +
                        "WHERE k = 1 AND r <> 0"))
                .matches("VALUES (1, 1)");
    }

    @Test
    public void testNotBetweenOverExpression()
    {
        // The CAST in the SQLs below keeps the operand non-trivial so BETWEEN lowers to a Let; a bare column would inline and bypass the negation-dropping path under test.
        assertThat(assertions.query(
                """
                SELECT count(*) FROM orders
                WHERE CAST(orderdate AS timestamp(6)) BETWEEN TIMESTAMP '1995-03-01 00:00:00' AND TIMESTAMP '1995-03-31 23:59:59.999999'
                """))
                .matches(
                        """
                        SELECT count(*) FROM orders
                        WHERE CAST(orderdate AS timestamp(6)) >= TIMESTAMP '1995-03-01 00:00:00'
                            AND CAST(orderdate AS timestamp(6)) <= TIMESTAMP '1995-03-31 23:59:59.999999'
                        """);

        assertThat(assertions.query(
                """
                SELECT count(*) FROM orders
                WHERE CAST(orderdate AS timestamp(6)) NOT BETWEEN TIMESTAMP '1995-03-01 00:00:00' AND TIMESTAMP '1995-03-31 23:59:59.999999'
                """))
                .matches(
                        """
                        SELECT count(*) FROM orders
                        WHERE CAST(orderdate AS timestamp(6)) < TIMESTAMP '1995-03-01 00:00:00'
                            OR CAST(orderdate AS timestamp(6)) > TIMESTAMP '1995-03-31 23:59:59.999999'
                        """);
    }

    @Test
    public void testNotNullIfOverExpression()
    {
        // The CAST in the SQLs below keeps the operand non-trivial so NULLIF lowers to a Let; a bare column would inline and bypass the negation-dropping path under test.
        assertThat(assertions.query(
                """
                SELECT count(*) FROM orders
                WHERE NULLIF(CAST(orderdate AS timestamp(6)) = TIMESTAMP '1995-03-01 00:00:00', true)
                """))
                .matches(
                        """
                        SELECT count(*) FROM orders
                        WHERE CASE WHEN CAST(orderdate AS timestamp(6)) = TIMESTAMP '1995-03-01 00:00:00' THEN NULL
                            ELSE CAST(orderdate AS timestamp(6)) = TIMESTAMP '1995-03-01 00:00:00' END
                        """);

        assertThat(assertions.query(
                """
                SELECT count(*) FROM orders
                WHERE NOT NULLIF(CAST(orderdate AS timestamp(6)) = TIMESTAMP '1995-03-01 00:00:00', true)
                """))
                .matches(
                        """
                        SELECT count(*) FROM orders
                        WHERE NOT(CASE WHEN CAST(orderdate AS timestamp(6)) = TIMESTAMP '1995-03-01 00:00:00' THEN NULL
                            ELSE CAST(orderdate AS timestamp(6)) = TIMESTAMP '1995-03-01 00:00:00' END)
                        """);
    }
}
