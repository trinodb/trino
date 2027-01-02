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
import io.trino.sql.planner.plan.JoinNode;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.time.ZoneId;
import java.time.ZonedDateTime;

import static io.trino.SystemSessionProperties.FLAT_AGGREGATION_STATE_ENABLED;
import static io.trino.SystemSessionProperties.FUSED_AGGREGATION_UPDATE_ENABLED;
import static io.trino.SystemSessionProperties.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.server.testing.TestingTrinoServer.SESSION_START_TIME_PROPERTY;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.sql.planner.assertions.PlanMatchPattern.aggregation;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.testing.TestingHandles.TEST_CATALOG_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestAggregation
{
    private final QueryAssertions assertions;

    public TestAggregation()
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
    public void testFlatAggregationStateMatchesPerField()
    {
        Session flat = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(FLAT_AGGREGATION_STATE_ENABLED, "true")
                .build();
        Session perField = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(FLAT_AGGREGATION_STATE_ENABLED, "false")
                .build();
        // fixed-width states, such as sum, avg, count, min, max, min_by, max_by, bool_and, reduce_agg,
        // sum and avg over decimals, avg over a day to second interval, and min, max, min_by, max_by,
        // and arbitrary over values with a fixed-size flat form, share a flat row, while variance and
        // stddev, which update in a default method of their state, approx_distinct, array_agg, and max
        // over varchar keep their own state
        @Language("SQL") String query =
                """
                WITH t(k, x, d, b, c, w, i, ts, u) AS (
                    SELECT
                        IF(n % 11 = 0, NULL, n % 7),
                        IF(n % 5 = 0, NULL, n),
                        IF(n % 3 = 0, NULL, n / 4e0),
                        IF(n % 4 = 0, NULL, n % 2 = 0),
                        IF(n % 6 = 0, NULL, CAST(n / 8e0 AS decimal(12, 2))),
                        IF(n % 9 = 0, NULL, CAST(n * 1e30 AS decimal(38, 2))),
                        IF(n % 10 = 0, NULL, n * INTERVAL '1' SECOND),
                        IF(n % 8 = 0, NULL, TIMESTAMP '2020-01-01 00:00:00.123456789' + n * INTERVAL '1' SECOND),
                        IF(n % 10 = 0, NULL, CAST(format('%08d-0000-0000-0000-%012d', n % 97, n) AS uuid))
                    FROM UNNEST(sequence(1, 3000)) u(n))
                SELECT
                    k,
                    sum(x), avg(x), avg(d), count(x), count(*), min(x), max(d),
                    min_by(x, d), max_by(d, x), bool_and(b), bool_or(b),
                    round(variance(d), 6), round(stddev(x), 6),
                    sum(x) FILTER (WHERE b), count(*) FILTER (WHERE x > 100), max(d) FILTER (WHERE NOT b),
                    reduce_agg(x, BIGINT '0', (s, v) -> s + v, (s1, s2) -> s1 + s2), max(CAST(x AS real)),
                    sum(c), avg(c), sum(w), avg(w), avg(i),
                    max(w), min(ts), max_by(u, x), arbitrary(TIMESTAMP '2020-01-01 00:00:00.123456789 UTC' + k * INTERVAL '1' DAY),
                    approx_distinct(x), array_sort(array_agg(x)), max(CAST(x AS varchar))
                FROM t
                GROUP BY k
                """;
        assertThat(assertions.query(flat, query))
                .matches(perField, query);
    }

    @Test
    public void testDecimalAverageWithScaledOverflow()
    {
        assertThat(assertions.query("SELECT avg(x) FROM UNNEST(CAST(ARRAY[0.9, 0.9] AS array(decimal(38,38)))) t(x)"))
                .matches("VALUES CAST(0.9 AS decimal(38,38))");
    }

    @Test
    public void testDecimalAverageWithoutOverflow()
    {
        assertThat(assertions.query("SELECT avg(x) FROM UNNEST(CAST(ARRAY[0.8, 0.8] AS array(decimal(38,38)))) t(x)"))
                .matches("VALUES CAST(0.8 AS decimal(38,38))");
    }

    @Test
    public void testDecimalAverageWithScaledOverflowAndZeroValues()
    {
        assertThat(assertions.query(
                """
                SELECT avg(x)
                FROM UNNEST(concat(
                    ARRAY[DECIMAL '9000000000000000000000000000000000000.0', DECIMAL '9000000000000000000000000000000000000.0'],
                    repeat(CAST(0 AS decimal(38,1)), 98))) t(x)
                """))
                .matches("VALUES CAST(DECIMAL '180000000000000000000000000000000000.0' AS decimal(38,1))");
    }

    @Test
    void testDecimalAverageWithMinInt128Sum()
    {
        // Two values of -2^126 sum to exactly -2^127 (Int128.MIN_VALUE) without overflowing the accumulator
        assertThat(assertions.query(
                """
                SELECT avg(x)
                FROM (VALUES
                    CAST('-85070591730234615865843651857942052864' AS DECIMAL(38,0)),
                    CAST('-85070591730234615865843651857942052864' AS DECIMAL(38,0))) t(x)
                """))
                .matches("VALUES CAST('-85070591730234615865843651857942052864' AS DECIMAL(38,0))");

        assertThat(assertions.query(
                """
                SELECT avg(x)
                FROM (VALUES
                    CAST('-85070591730234615865843651857942052864' AS DECIMAL(38,0)),
                    CAST('-85070591730234615865843651857942052864' AS DECIMAL(38,0)),
                    CAST('0' AS DECIMAL(38,0))) t(x)
                """))
                .matches("VALUES CAST('-56713727820156410577229101238628035243' AS DECIMAL(38,0))");
    }

    @Test
    public void testFlatDecimalSumOverflow()
    {
        Session flat = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(FLAT_AGGREGATION_STATE_ENABLED, "true")
                .setSystemProperty(FUSED_AGGREGATION_UPDATE_ENABLED, "true")
                .build();
        // the sum wraps past the 128-bit range to a value within the decimal range, so only the
        // overflow counter, kept outside the flat row, makes the query fail
        assertThat(assertions.query(
                flat,
                """
                SELECT k, sum(v)
                FROM (VALUES
                    (1, DECIMAL '99999999999999999999999999999999999999'),
                    (1, DECIMAL '99999999999999999999999999999999999999'),
                    (1, DECIMAL '99999999999999999999999999999999999999')) t(k, v)
                GROUP BY k
                """))
                .failure().hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE);
    }

    @Test
    public void testQuantifiedComparison()
    {
        assertThat(assertions.query("SELECT v > ALL (VALUES 1) FROM (VALUES (1, 1), (1, 2)) t(k, v) GROUP BY k"))
                .failure().hasMessageContaining("must be an aggregate expression or appear in GROUP BY clause");

        assertThat(assertions.query("SELECT v > ANY (VALUES 1) FROM (VALUES (1, 1), (1, 2)) t(k, v) GROUP BY k"))
                .failure().hasMessageContaining("must be an aggregate expression or appear in GROUP BY clause");

        assertThat(assertions.query("SELECT v > SOME (VALUES 1) FROM (VALUES (1, 1), (1, 2)) t(k, v) GROUP BY k"))
                .failure().hasMessageContaining("must be an aggregate expression or appear in GROUP BY clause");

        assertThat(assertions.query("SELECT count_if(v > ALL (VALUES 0, 1)) FROM (VALUES (1, 1), (1, 2)) t(k, v) GROUP BY k"))
                .matches("VALUES BIGINT '1'");

        assertThat(assertions.query("SELECT count_if(v > ANY (VALUES 0, 1)) FROM (VALUES (1, 1), (1, 2)) t(k, v) GROUP BY k"))
                .matches("VALUES BIGINT '2'");

        assertThat(assertions.query("SELECT 1 > ALL (VALUES k) FROM (VALUES (1, 1), (1, 2)) t(k, v) GROUP BY k"))
                .failure().hasMessageContaining("line 1:17: Given correlated subquery is not supported");
    }

    @Test
    void testSpecialDateTimeFunctionsInAggregation()
    {
        Session session = Session.builder(assertions.getDefaultSession())
                .setStart(ZonedDateTime.of(2024, 3, 12, 12, 24, 0, 0, ZoneId.of("Pacific/Apia")).toInstant())
                .setSystemProperty(SESSION_START_TIME_PROPERTY, ZonedDateTime.of(2024, 3, 12, 12, 24, 0, 0, ZoneId.of("Pacific/Apia")).toInstant().toString())
                .build();

        assertThat(assertions.query(
                session,
                """
                WITH t(x) AS (VALUES 1)
                SELECT max(x), current_timestamp, current_date, current_time, localtimestamp, localtime
                FROM t
                """))
                .matches(
                        """
                        VALUES (
                            1,
                            TIMESTAMP '2024-03-12 12:24:0.000 Pacific/Apia',
                            DATE '2024-03-12',
                            TIME '12:24:0.000+13:00',
                            TIMESTAMP '2024-03-12 12:24:0.000',
                            TIME '12:24:0.000')
                        """);
    }

    /**
     * Regression test for <a href="https://github.com/trinodb/trino/issues/21002">#21002</a>
     */
    @Test
    public void testAggregationMaskOnDictionaryInput()
    {
        assertThat(assertions.query(
                """
                SELECT
                    max(update_ts) FILTER (WHERE step_type = 'Rest')
                FROM (VALUES
                        ('cell_id', 'Rest', TIMESTAMP '2005-09-10 13:31:00.123 Europe/Warsaw'),
                        ('cell_id', 'Rest', TIMESTAMP '2005-09-10 13:31:00.123 Europe/Warsaw')
                    ) AS t(cell_id, step_type, update_ts)
                -- Both input rows fit in one 800-row UNNEST batch (< 1,000), producing a DictionaryBlock,
                -- while staying above the 100-row threshold below which the planner folds UNNEST over VALUES.
                CROSS JOIN UNNEST (sequence(1, 400)) AS a(e)
                GROUP BY cell_id
                """))
                .matches("VALUES TIMESTAMP '2005-09-10 13:31:00.123 Europe/Warsaw'");
    }

    /**
     * Regression test for <a href="https://github.com/trinodb/trino/issues/21099">#21099</a>
     */
    @Test
    public void testLongDecimalPartialAggregation()
    {
        Session session = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN, "true")
                .build();
        assertThat(assertions.query(session,
                """
                -- sum and avg likely use different aggregation state classes
                SELECT l.i, sum(v), avg(v)
                FROM (VALUES 1, 2, 2, 3, 3, 3) l(i)
                JOIN (VALUES
                    (1, DECIMAL '12345678901234567890.1234567890'),
                    (1, DECIMAL '11111111111111111111.1234567890'),
                    (2, DECIMAL '22222222222222222222.1234567890'),
                    (3, DECIMAL '33333333333333333333.1234567890'),
                    (3, DECIMAL '10101010101010101010.0987654321'),
                    (7, DECIMAL '77777777777777777777.1234567890')) r(i, v) ON l.i = r.i
                GROUP BY l.i
                """))
                .matches(
                        """
                        SELECT i, CAST(s AS decimal(38, 10)), v
                        FROM (VALUES
                            (1, DECIMAL '23456790012345679001.2469135780', DECIMAL '11728395006172839500.6234567890'),
                            (2, DECIMAL '44444444444444444444.2469135780', DECIMAL '22222222222222222222.1234567890'),
                            (3, DECIMAL '130303030303030303029.6666666633', DECIMAL '21717171717171717171.6111111106')) t(i, s, v)
                        """);
    }

    @Test
    void testPartialAggregationThroughJoinWithFilterOnDistinguishableEqualValues()
    {
        Session session = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN, "true")
                .build();
        // sales at the same instant are in one group, but the filter sees a different hour depending on the time zone
        assertThat(assertions.query(session,
                """
                SELECT country, city, count(*)
                FROM (VALUES
                    (1, TIMESTAMP '2020-01-01 00:00:00 UTC'), (1, TIMESTAMP '2020-01-01 00:00:00 UTC'), (1, TIMESTAMP '2020-01-02 00:00:00 UTC'),
                    (1, TIMESTAMP '2020-01-01 01:00:00 +01:00'), (1, TIMESTAMP '2020-01-01 01:00:00 +01:00'), (1, TIMESTAMP '2020-01-02 00:00:00 UTC'),
                    (2, TIMESTAMP '2020-01-01 00:00:00 UTC'), (2, TIMESTAMP '2020-01-01 00:00:00 UTC'), (2, TIMESTAMP '2020-01-02 00:00:00 UTC'),
                    (2, TIMESTAMP '2020-01-01 01:00:00 +01:00'), (2, TIMESTAMP '2020-01-01 01:00:00 +01:00'), (2, TIMESTAMP '2020-01-02 00:00:00 UTC')) sales(store_id, sold_at),
                    (VALUES (1, 'US', 'Boston', 0), (2, 'FR', 'Paris', 1)) stores(id, country, city, closing_hour)
                -- in the ON clause, the planner would compute the hour below the join
                WHERE store_id = id AND hour(sold_at) <> closing_hour
                GROUP BY country, city
                """))
                .matches("VALUES ('US', 'Boston', BIGINT '2'), ('FR', 'Paris', 4)");
    }

    @Test
    void testPartialAggregationThroughCrossJoinOverEmptyInput()
    {
        Session session = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN, "true")
                .build();
        // every grouping key comes from nation, so a partial aggregation over orders would have no grouping keys,
        // and the single nation keeps the join from growing, so the rule still considers the move
        assertThat(assertions.query(session,
                """
                SELECT n.name, sum(o.totalprice)
                FROM orders o, nation n
                WHERE o.totalprice < 0 AND n.nationkey = 0
                GROUP BY n.name
                """))
                .returnsEmptyResult();

        // a join on a key fixed to a constant is planned as a cross join
        assertThat(assertions.query(session,
                """
                SELECT n.name, sum(c.acctbal)
                FROM customer c
                JOIN nation n ON c.nationkey = n.nationkey
                WHERE n.nationkey = 5 AND c.acctbal < -100000
                GROUP BY n.name
                """))
                .returnsEmptyResult();

        // with rows on the aggregated side, the result is the same as without the move
        @Language("SQL") String query =
                """
                SELECT n.name, sum(c.acctbal), count(*), count_if(c.acctbal < 0)
                FROM customer c
                JOIN nation n ON c.nationkey = n.nationkey
                WHERE n.nationkey = 5
                GROUP BY n.name
                """;
        Session withoutPushdown = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN, "false")
                .build();
        assertThat(assertions.query(session, query))
                .matches(withoutPushdown, query)
                .hasPlan(anyTree(
                        node(JoinNode.class,
                                anyTree(aggregation(ImmutableMap.of(), PARTIAL, anyTree(tableScan("customer")))),
                                anyTree(tableScan("nation")))));
    }

    @Test
    void testPartialAggregationThroughJoinWithRandomFilter()
    {
        Session session = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN, "true")
                .build();
        // the filter keeps each customer with a fresh draw, so every nation keeps some customers
        assertThat(assertions.query(session,
                """
                SELECT count(customers)
                FROM (
                    SELECT n.name, count(c.custkey) customers
                    FROM customer c
                    JOIN nation n ON c.nationkey = n.nationkey AND random() < 0.5
                    GROUP BY n.name)
                """))
                .matches("VALUES BIGINT '25'");
    }

    @Test
    void testStddevWithVariance()
    {
        assertThat(assertions.query(
                """
                SELECT k, stddev_samp(v), var_samp(v), stddev_pop(v), var_pop(v), stddev(v) FILTER (WHERE v > 1), variance(v)
                FROM (VALUES (1, 1e0), (1, 2e0), (1, 3e0), (1, 4e0), (1, NULL), (2, 5e0), (3, NULL)) t(k, v)
                GROUP BY k
                """))
                .matches(
                        """
                        VALUES
                            (1, sqrt(5e0 / 3), 5e0 / 3, sqrt(5e0 / 4), 5e0 / 4, 1e0, 5e0 / 3),
                            (2, NULL, NULL, 0e0, 0e0, NULL, NULL),
                            (3, NULL, NULL, NULL, NULL, NULL, NULL)
                        """);

        assertThat(assertions.query(
                """
                SELECT stddev(v), variance(v), stddev_pop(v), var_pop(v)
                FROM (VALUES BIGINT '1', 2, 3, 4) t(v)
                """))
                .matches("VALUES (sqrt(5e0 / 3), 5e0 / 3, sqrt(5e0 / 4), 5e0 / 4)");

        assertThat(assertions.query("SELECT stddev(v), variance(v), stddev_pop(v), var_pop(v) FROM (VALUES 1e0) t(v) WHERE v > 1"))
                .matches("VALUES (CAST(NULL AS double), CAST(NULL AS double), CAST(NULL AS double), CAST(NULL AS double))");
    }

    @Test
    void testCountDistinctOverConstant()
    {
        assertThat(assertions.query("SELECT count(DISTINCT 'x'), count(*) FROM (VALUES 1, 2, 3)"))
                .matches("VALUES (BIGINT '1', BIGINT '3')");
    }

    /**
     * The heap backing max_by and min_by with a count writes a new entry over the record of the
     * entry it replaces. A value whose first element is null in the replaced entry and not null in
     * the replacing one leaves the stale null marker behind unless the writer always assigns it.
     * The element is then read as null, and because a null element contributes no variable width
     * data, every element after it is read from the wrong offset.
     */
    @Test
    void testMinMaxByNOverValueReplacingNullElement()
    {
        assertThat(assertions.query(
                """
                SELECT max_by(CAST(ROW(a, b) AS row(a varchar, b varchar)), k, 1)
                FROM (VALUES (0, CAST(null AS varchar), 'second'), (1, 'first', 'second')) t(k, a, b)
                """))
                .matches("VALUES ARRAY[CAST(ROW('first', 'second') AS row(a varchar, b varchar))]");

        assertThat(assertions.query(
                """
                SELECT max_by(ARRAY[a, b], k, 1)
                FROM (VALUES (0, CAST(null AS varchar), 'second'), (1, 'first', 'second')) t(k, a, b)
                """))
                .matches("VALUES ARRAY[ARRAY[VARCHAR 'first', VARCHAR 'second']]");

        assertThat(assertions.query(
                """
                SELECT max_by(MAP(ARRAY['a', 'b'], ARRAY[a, b]), k, 1)
                FROM (VALUES (0, CAST(null AS varchar), 'second'), (1, 'first', 'second')) t(k, a, b)
                """))
                .matches("VALUES ARRAY[MAP(ARRAY['a', 'b'], ARRAY[VARCHAR 'first', VARCHAR 'second'])]");

        // min_by keeps the entry with the smallest key, so the rows are ordered the other way round
        assertThat(assertions.query(
                """
                SELECT min_by(CAST(ROW(a, b) AS row(a varchar, b varchar)), k, 1)
                FROM (VALUES (1, CAST(null AS varchar), 'second'), (0, 'first', 'second')) t(k, a, b)
                """))
                .matches("VALUES ARRAY[CAST(ROW('first', 'second') AS row(a varchar, b varchar))]");
    }

    /**
     * A replaced element of a different length shifts the elements after it, which can split a
     * multibyte character and produce a value that is not valid UTF-8.
     */
    @Test
    void testMinMaxByNOverValueReplacingNullElementKeepsEncoding()
    {
        assertThat(assertions.query(
                """
                SELECT transform(
                        max_by(CAST(ROW(a, b, c) AS row(a varchar, b varchar, c varchar)), k, 1),
                        value -> ARRAY[to_hex(to_utf8(value.a)), to_hex(to_utf8(value.b)), to_hex(to_utf8(value.c))])
                FROM (VALUES
                        (0, CAST(null AS varchar), 'ББ', 'end'),
                        (1, 'aaa', 'ББ', 'end')) t(k, a, b, c)
                """))
                .matches("VALUES ARRAY[ARRAY[VARCHAR '616161', VARCHAR 'D091D091', VARCHAR '656E64']]");
    }

    @Test
    void testMinMaxByNOverValueReplacingNull()
    {
        assertThat(assertions.query(
                """
                SELECT max_by(v, k, 1), min_by(v, k, 1)
                FROM (VALUES (0, CAST(null AS varchar)), (1, 'x'), (-1, 'y')) t(k, v)
                """))
                .matches("VALUES (ARRAY[VARCHAR 'x'], ARRAY[VARCHAR 'y'])");

        assertThat(assertions.query(
                """
                SELECT max_by(v, k, 1), min_by(v, k, 1)
                FROM (VALUES (0, CAST(null AS bigint)), (1, 11), (-1, 22)) t(k, v)
                """))
                .matches("VALUES (ARRAY[BIGINT '11'], ARRAY[BIGINT '22'])");
    }
}
