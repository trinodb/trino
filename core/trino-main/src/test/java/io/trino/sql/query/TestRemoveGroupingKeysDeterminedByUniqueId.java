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
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestRemoveGroupingKeysDeterminedByUniqueId
{
    private static final String TPCH_Q21 =
            """
            SELECT s.name, count(*) AS numwait
            FROM supplier s, lineitem l1, orders o, nation n
            WHERE s.suppkey = l1.suppkey
              AND o.orderkey = l1.orderkey
              AND o.orderstatus = 'F'
              AND l1.receiptdate > l1.commitdate
              AND EXISTS (
                SELECT * FROM lineitem l2
                WHERE l2.orderkey = l1.orderkey AND l2.suppkey <> l1.suppkey)
              AND NOT EXISTS (
                SELECT * FROM lineitem l3
                WHERE l3.orderkey = l1.orderkey AND l3.suppkey <> l1.suppkey AND l3.receiptdate > l3.commitdate)
              AND s.nationkey = n.nationkey
              AND n.name = 'SAUDI ARABIA'
            GROUP BY s.name
            ORDER BY numwait DESC, s.name
            LIMIT 100
            """;

    private final QueryAssertions assertions;

    public TestRemoveGroupingKeysDeterminedByUniqueId()
    {
        QueryRunner runner = new StandaloneQueryRunner(testSessionBuilder()
                .setCatalog("local")
                .setSchema(TINY_SCHEMA_NAME)
                .build());
        runner.installPlugin(new TpchPlugin());
        runner.createCatalog("local", "tpch", ImmutableMap.of("tpch.splits-per-node", "1", "tpch.partitioning-enabled", "false"));
        assertions = new QueryAssertions(runner);
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testRuleFires()
    {
        String plan = (String) assertions.execute("EXPLAIN " + TPCH_Q21).getOnlyValue();
        assertThat(plan)
                .containsPattern("Aggregate\\[type = .*, keys = \\[unique_[0-9]+\\]\\]")
                .contains("any_value(");
    }

    @Test
    public void testTpchQ21()
    {
        // the subqueries rewritten without correlation
        assertThat(assertions.query(TPCH_Q21))
                .matches(
                        """
                        SELECT s.name, count(*) AS numwait
                        FROM supplier s, lineitem l1, orders o, nation n
                        WHERE s.suppkey = l1.suppkey
                          AND o.orderkey = l1.orderkey
                          AND o.orderstatus = 'F'
                          AND l1.receiptdate > l1.commitdate
                          AND l1.orderkey IN (
                            SELECT orderkey FROM lineitem
                            GROUP BY orderkey
                            HAVING count(DISTINCT suppkey) > 1)
                          AND l1.orderkey IN (
                            SELECT orderkey FROM lineitem
                            WHERE receiptdate > commitdate
                            GROUP BY orderkey
                            HAVING count(DISTINCT suppkey) = 1)
                          AND s.nationkey = n.nationkey
                          AND n.name = 'SAUDI ARABIA'
                        GROUP BY s.name
                        ORDER BY numwait DESC, s.name
                        LIMIT 100
                        """);
    }

    @Test
    public void testNullsAndDuplicates()
    {
        // equal outer rows stay separate, null values and the sign of zero are kept
        assertThat(assertions.query(
                """
                SELECT k, x, 1 / d
                FROM (VALUES (1, NULL, DOUBLE '-0.0'), (2, NULL, DOUBLE '-0.0'), (2, NULL, DOUBLE '-0.0'), (5, 'b', DOUBLE '0.0')) t(k, x, d)
                WHERE EXISTS (SELECT * FROM (VALUES 1, 2, 3) u(v) WHERE u.v <> t.k AND u.v < 2)
                """))
                .matches("VALUES (2, CAST(NULL AS varchar(1)), DOUBLE '-Infinity'), (2, NULL, DOUBLE '-Infinity'), (5, 'b', DOUBLE 'Infinity')");

        assertThat(assertions.query(
                """
                SELECT k, x, 1 / d
                FROM (VALUES (1, NULL, DOUBLE '-0.0'), (1, NULL, DOUBLE '-0.0'), (2, 'a', DOUBLE '0.0')) t(k, x, d)
                WHERE NOT EXISTS (SELECT * FROM (VALUES 1, 1) u(v) WHERE u.v <> t.k)
                """))
                .matches("VALUES (1, CAST(NULL AS varchar(1)), DOUBLE '-Infinity'), (1, NULL, DOUBLE '-Infinity')");

        assertThat(assertions.query(
                """
                SELECT k, x, 1 / d, (SELECT max(v) FROM (VALUES 1, 2, 3) u(v) WHERE u.v > t.k)
                FROM (VALUES (1, NULL, DOUBLE '-0.0'), (1, NULL, DOUBLE '-0.0'), (3, 'a', DOUBLE '0.0')) t(k, x, d)
                """))
                .matches("VALUES (1, CAST(NULL AS varchar(1)), DOUBLE '-Infinity', 3), (1, NULL, DOUBLE '-Infinity', 3), (3, 'a', DOUBLE 'Infinity', NULL)");
    }
}
