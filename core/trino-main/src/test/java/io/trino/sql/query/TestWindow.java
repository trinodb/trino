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

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;

import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestWindow
{
    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    @Timeout(10)
    public void testManyFunctionsWithSameWindow()
    {
        assertThat(assertions.query(
                """
                SELECT
                          SUM(a) OVER w,
                          COUNT(a) OVER w,
                          MIN(a) OVER w,
                          MAX(a) OVER w,
                          SUM(b) OVER w,
                          COUNT(b) OVER w,
                          MIN(b) OVER w,
                          MAX(b) OVER w,
                          SUM(c) OVER w,
                          COUNT(c) OVER w,
                          MIN(c) OVER w,
                          MAX(c) OVER w,
                          SUM(d) OVER w,
                          COUNT(d) OVER w,
                          MIN(d) OVER w,
                          MAX(d) OVER w,
                          SUM(e) OVER w,
                          COUNT(e) OVER w,
                          MIN(e) OVER w,
                          MAX(e) OVER w,
                          SUM(f) OVER w,
                          COUNT(f) OVER w,
                          MIN(f) OVER w,
                          MAX(f) OVER w
                        FROM (
                            VALUES (1, 1, 1, 1, 1, 1, 1)
                        ) AS t(k, a, b, c, d, e, f)
                        WINDOW w AS (ORDER BY k ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
                """))
                .matches("VALUES (BIGINT '1', BIGINT '1', 1, 1, BIGINT '1', BIGINT '1', 1, 1, BIGINT '1', BIGINT '1', 1, 1, BIGINT '1', BIGINT '1', 1, 1, BIGINT '1', BIGINT '1', 1, 1, BIGINT '1', BIGINT '1', 1, 1)");
    }

    @Test
    public void testNamedWindowMatchingPartitionColumn()
    {
        // OVER (w) refers to the named window, while OVER (PARTITION BY w) partitions by column w
        assertThat(assertions.query(
                """
                SELECT count(*) OVER (PARTITION BY w), count(*) OVER (w)
                FROM (VALUES (1, 1), (1, 2), (2, 2), (2, 2)) t(g, w)
                WINDOW w AS (PARTITION BY g)
                """))
                .matches("VALUES (BIGINT '1', BIGINT '2'), (BIGINT '3', BIGINT '2'), (BIGINT '3', BIGINT '2'), (BIGINT '3', BIGINT '2')");

        assertThat(assertions.query(
                """
                SELECT count(*) OVER (w), count(*) OVER (PARTITION BY w)
                FROM (VALUES (1, 1), (1, 2), (2, 2), (2, 2)) t(g, w)
                WINDOW w AS (PARTITION BY g)
                """))
                .matches("VALUES (BIGINT '2', BIGINT '1'), (BIGINT '2', BIGINT '3'), (BIGINT '2', BIGINT '3'), (BIGINT '2', BIGINT '3')");
    }

    @Test
    public void testWindowWithOrderBy()
    {
        // window and aggregate ordering on different columns
        assertThat(assertions.query(
                """
                SELECT a, ARRAY_AGG(c ORDER BY c) OVER w
                FROM (
                    VALUES (1, 1, 1), (1, 2, 2), (1, 3, 3), (1, 4, 4), (1, 4, 7), (1, 5, 5),
                           (2, 1, 1), (2, 2, 3), (2, 3, 2), (2, 4, 1)) AS t(a, b, c)
                WINDOW w AS (PARTITION BY a ORDER BY b)
                """))
                .matches(
                        """
                        VALUES
                            (1, ARRAY[1]),
                            (1, ARRAY[1, 2]),
                            (1, ARRAY[1, 2, 3]),
                            (1, ARRAY[1, 2, 3, 4, 7]),
                            (1, ARRAY[1, 2, 3, 4, 7]),
                            (1, ARRAY[1, 2, 3, 4, 5, 7]),
                            (2, ARRAY[1]),
                            (2, ARRAY[1, 3]),
                            (2, ARRAY[1, 2, 3]),
                            (2, ARRAY[1, 1, 2, 3])
                        """);

        // window and aggregate ordering on different columns (different ordering)
        assertThat(assertions.query(
                """
                SELECT a, ARRAY_AGG(c ORDER BY c DESC) OVER w
                FROM (
                    VALUES (1, 1, 1), (1, 2, 2), (1, 3, 3), (1, 4, 4), (1, 4, 7), (1, 5, 5),
                           (2, 1, 1), (2, 2, 3), (2, 3, 2), (2, 4, 1)) AS t(a, b, c)
                WINDOW w AS (PARTITION BY a ORDER BY b)
                """))
                .matches(
                        """
                        VALUES
                            (1, ARRAY[1]),
                            (1, ARRAY[2, 1]),
                            (1, ARRAY[3, 2, 1]),
                            (1, ARRAY[7, 4, 3, 2, 1]),
                            (1, ARRAY[7, 4, 3, 2, 1]),
                            (1, ARRAY[7, 5, 4, 3, 2, 1]),
                            (2, ARRAY[1]),
                            (2, ARRAY[3, 1]),
                            (2, ARRAY[3, 2, 1]),
                            (2, ARRAY[3, 2, 1, 1])
                        """);

        // aggregate ordering on column not in output
        assertThat(assertions.query(
                """
                SELECT a, ARRAY_AGG(c ORDER BY d) OVER w
                FROM (
                    VALUES (1, 1, 1, 5), (1, 2, 2, 4), (1, 3, 3, 1), (1, 4, 4, 2), (1, 4, 7, 6), (1, 5, 5, 3),
                           (2, 1, 1, 4), (2, 2, 3, 3), (2, 3, 2, 2), (2, 4, 1, 1)) AS t(a, b, c, d)
                WINDOW w AS (PARTITION BY a ORDER BY b)
                """))
                .matches(
                        """
                        VALUES
                            (1, ARRAY[1]),
                            (1, ARRAY[2, 1]),
                            (1, ARRAY[3, 2, 1]),
                            (1, ARRAY[3, 4, 2, 1, 7]),
                            (1, ARRAY[3, 4, 2, 1, 7]),
                            (1, ARRAY[3, 4, 5, 2, 1, 7]),
                            (2, ARRAY[1]),
                            (2, ARRAY[3, 1]),
                            (2, ARRAY[2, 3, 1]),
                            (2, ARRAY[1, 2, 3, 1])
                        """);

        // window and aggregate ordering on the same column
        assertThat(assertions.query(
                """
                SELECT a, ARRAY_AGG(c ORDER BY b) OVER w
                FROM (
                    VALUES (1, 1, 1), (1, 2, 2), (1, 3, 3), (1, 4, 4), (1, 5, 5),
                           (2, 1, 1), (2, 2, 3), (2, 3, 2), (2, 4, 1)) AS t(a, b, c)
                WINDOW w AS (PARTITION BY a ORDER BY b)
                """))
                .matches(
                        """
                        VALUES
                            (1, ARRAY[1]),
                            (1, ARRAY[1, 2]),
                            (1, ARRAY[1, 2, 3]),
                            (1, ARRAY[1, 2, 3, 4]),
                            (1, ARRAY[1, 2, 3, 4, 5]),
                            (2, ARRAY[1]),
                            (2, ARRAY[1, 3]),
                            (2, ARRAY[1, 3, 2]),
                            (2, ARRAY[1, 3, 2, 1])
                        """);

        // window and aggregate ordering on same column (different sort order)
        assertThat(assertions.query(
                """
                SELECT a, ARRAY_AGG(c ORDER BY b DESC) OVER w
                FROM (
                    VALUES (1, 1, 1), (1, 2, 2), (1, 3, 3), (1, 4, 4), (1, 5, 5),
                           (2, 1, 1), (2, 2, 3), (2, 3, 2), (2, 4, 1)) AS t(a, b, c)
                WINDOW w AS (PARTITION BY a ORDER BY b)
                """))
                .matches(
                        """
                        VALUES
                            (1, ARRAY[1]),
                            (1, ARRAY[2, 1]),
                            (1, ARRAY[3, 2, 1]),
                            (1, ARRAY[4, 3, 2, 1]),
                            (1, ARRAY[5, 4, 3, 2, 1]),
                            (2, ARRAY[1]),
                            (2, ARRAY[3, 1]),
                            (2, ARRAY[2, 3, 1]),
                            (2, ARRAY[1, 2, 3, 1])
                        """);

        // aggregate ordering on two columns (tiebreaker ASC)
        assertThat(assertions.query(
                """
                SELECT a, ARRAY_AGG(c ORDER BY d, c) OVER w
                FROM (
                    VALUES (1, 1, 1, 5), (1, 2, 2, 4), (1, 3, 3, 4), (1, 4, 4, 5), (1, 4, 7, 1), (1, 5, 5, 2)) AS t(a, b, c, d)
                WINDOW w AS (PARTITION BY a ORDER BY b)
                """))
                .matches(
                        """
                        VALUES
                            (1, ARRAY[1]),
                            (1, ARRAY[2, 1]),
                            (1, ARRAY[2, 3, 1]),
                            (1, ARRAY[7, 2, 3, 1, 4]),
                            (1, ARRAY[7, 2, 3, 1, 4]),
                            (1, ARRAY[7, 5, 2, 3, 1, 4])
                        """);

        // aggregate ordering on two columns (tiebreaker DESC)
        assertThat(assertions.query(
                """
                SELECT a, ARRAY_AGG(c ORDER BY d, c DESC) OVER w
                FROM (
                    VALUES (1, 1, 1, 5), (1, 2, 2, 4), (1, 3, 3, 4), (1, 4, 4, 5), (1, 4, 7, 1), (1, 5, 5, 2)) AS t(a, b, c, d)
                WINDOW w AS (PARTITION BY a ORDER BY b)
                """))
                .matches(
                        """
                        VALUES
                            (1, ARRAY[1]),
                            (1, ARRAY[2, 1]),
                            (1, ARRAY[3, 2, 1]),
                            (1, ARRAY[7, 3, 2, 4, 1]),
                            (1, ARRAY[7, 3, 2, 4, 1]),
                            (1, ARRAY[7, 5, 3, 2, 4, 1])
                        """);

        // multiple aggregate functions
        assertThat(assertions.query(
                """
                SELECT a,
                       ARRAY_AGG(c ORDER BY c) OVER w,
                       ARRAY_AGG(c ORDER BY c DESC) OVER w,
                       ARRAY_AGG(c ORDER BY d) OVER w
                FROM (
                    VALUES (1, 1, 1, 5), (1, 2, 2, 4), (1, 3, 3, 1), (1, 4, 4, 2), (1, 4, 7, 6), (1, 5, 5, 3),
                           (2, 1, 1, 4), (2, 2, 3, 3), (2, 3, 2, 2), (2, 4, 1, 1)) AS t(a, b, c, d)
                WINDOW w AS (PARTITION BY a ORDER BY b)
                """))
                .matches(
                        """
                        VALUES
                            (1, ARRAY[1], ARRAY[1], ARRAY[1]),
                            (1, ARRAY[1, 2], ARRAY[2, 1], ARRAY[2, 1]),
                            (1, ARRAY[1, 2, 3], ARRAY[3, 2, 1], ARRAY[3, 2, 1]),
                            (1, ARRAY[1, 2, 3, 4, 7], ARRAY[7, 4, 3, 2, 1], ARRAY[3, 4, 2, 1, 7]),
                            (1, ARRAY[1, 2, 3, 4, 7], ARRAY[7, 4, 3, 2, 1], ARRAY[3, 4, 2, 1, 7]),
                            (1, ARRAY[1, 2, 3, 4, 5, 7], ARRAY[7, 5, 4, 3, 2, 1], ARRAY[3, 4, 5, 2, 1, 7]),
                            (2, ARRAY[1], ARRAY[1], ARRAY[1]),
                            (2, ARRAY[1, 3], ARRAY[3, 1], ARRAY[3, 1]),
                            (2, ARRAY[1, 2, 3], ARRAY[3, 2, 1], ARRAY[2, 3, 1]),
                            (2, ARRAY[1, 1, 2, 3], ARRAY[3, 2, 1, 1], ARRAY[1, 2, 3, 1])
                        """);

        // test empty frames
        assertThat(assertions.query(
                """
                SELECT a, ARRAY_AGG(c ORDER BY b DESC) OVER w
                FROM (
                    VALUES (1, 1, 1), (1, 2, 2), (1, 3, 3), (1, 4, 4), (1, 5, 5)) t(a, b, c)
                WINDOW w AS (PARTITION BY a ORDER BY b GROUPS BETWEEN 1 FOLLOWING AND 2 FOLLOWING)
                """))
                .matches(
                        """
                        VALUES
                            (1, ARRAY[3, 2]),
                            (1, ARRAY[4, 3]),
                            (1, ARRAY[5, 4]),
                            (1, ARRAY[5]),
                            (1, NULL)
                        """);
    }

    @Test
    public void testWindowWithDistinct()
    {
        // just distinct
        assertThat(assertions.query(
                """
                SELECT a, ARRAY_AGG(DISTINCT c) OVER w
                FROM (
                    VALUES (1, 1, 1), (1, 2, 2), (1, 3, 1), (1, 4, 4), (1, 4, 2), (1, 5, 5),
                           (2, 1, 1), (2, 2, 3), (2, 3, 2), (2, 4, 3)) AS t(a, b, c)
                WINDOW w AS (PARTITION BY a ORDER BY b)
                """))
                .matches(
                        """
                        VALUES
                            (1, ARRAY[1]),
                            (1, ARRAY[1, 2]),
                            (1, ARRAY[1, 2]),
                            (1, ARRAY[1, 2, 4]),
                            (1, ARRAY[1, 2, 4]),
                            (1, ARRAY[1, 2, 4, 5]),
                            (2, ARRAY[1]),
                            (2, ARRAY[1, 3]),
                            (2, ARRAY[1, 3, 2]),
                            (2, ARRAY[1, 3, 2])
                        """);

        assertThat(assertions.query(
                """
                SELECT *, COUNT(DISTINCT b) OVER w
                FROM (VALUES ('x', true), ('x', false)) AS t(a, b)
                WINDOW w AS (PARTITION BY a)
                """))
                .matches(
                        """
                        VALUES
                            ('x', true, BIGINT '2'),
                            ('x', false, BIGINT '2')
                        """);

        // distinct with order by
        assertThat(assertions.query(
                """
                SELECT a, ARRAY_AGG(DISTINCT c ORDER BY c DESC) OVER w
                FROM (
                    VALUES (1, 1, 1), (1, 2, 2), (1, 3, 1), (1, 4, 4), (1, 4, 2), (1, 5, 5),
                           (2, 1, 1), (2, 2, 3), (2, 3, 2), (2, 4, 3)) AS t(a, b, c)
                WINDOW w AS (PARTITION BY a ORDER BY b)
                """))
                .matches(
                        """
                        VALUES
                            (1, ARRAY[1]),
                            (1, ARRAY[2, 1]),
                            (1, ARRAY[2, 1]),
                            (1, ARRAY[4, 2, 1]),
                            (1, ARRAY[4, 2, 1]),
                            (1, ARRAY[5, 4, 2, 1]),
                            (2, ARRAY[1]),
                            (2, ARRAY[3, 1]),
                            (2, ARRAY[3, 2, 1]),
                            (2, ARRAY[3, 2, 1])
                        """);

        // sliding frame, for aggregates that can always, sometimes, and never remove rows
        assertThat(assertions.query(
                """
                SELECT b, COUNT(DISTINCT c) OVER w, SUM(DISTINCT c) OVER w, SUM(DISTINCT IF(b = 2, infinity(), c)) OVER w, ARRAY_AGG(DISTINCT c) OVER w
                FROM (VALUES (1, 1), (2, 2), (3, 1), (4, NULL), (5, 2), (6, NULL), (7, NULL), (8, NULL), (9, 1)) AS t(b, c)
                WINDOW w AS (ORDER BY b ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
                """))
                .matches(
                        """
                        VALUES
                            (1, BIGINT '1', BIGINT '1', DOUBLE '1', ARRAY[1]),
                            (2, BIGINT '2', BIGINT '3', infinity(), ARRAY[1, 2]),
                            (3, BIGINT '2', BIGINT '3', infinity(), ARRAY[1, 2]),
                            (4, BIGINT '2', BIGINT '3', infinity(), ARRAY[2, 1, NULL]),
                            (5, BIGINT '2', BIGINT '3', DOUBLE '3', ARRAY[1, NULL, 2]),
                            (6, BIGINT '1', BIGINT '2', DOUBLE '2', ARRAY[NULL, 2]),
                            (7, BIGINT '1', BIGINT '2', DOUBLE '2', ARRAY[2, NULL]),
                            (8, BIGINT '0', NULL, NULL, ARRAY[NULL]),
                            (9, BIGINT '1', BIGINT '1', DOUBLE '1', ARRAY[NULL, 1])
                        """);
    }

    @Test
    public void testBigintSumOverflowInUnboundedFrame()
    {
        assertThat(assertions.query(
                """
                SELECT sum(a) OVER ()
                FROM (VALUES BIGINT '9223372036854775807', BIGINT '1') t(a)
                """))
                .failure().hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE).hasMessage("bigint addition overflow: 9223372036854775807 + 1");

        // the frame total is in range, but the running sum leaves it, just as sum(a) over the same rows does
        assertThat(assertions.query(
                """
                SELECT sum(a) OVER ()
                FROM (VALUES
                    BIGINT '9223372036854775807',
                    BIGINT '9223372036854775807',
                    BIGINT '-9223372036854775807') t(a)
                """))
                .failure().hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE).hasMessage("bigint addition overflow: 9223372036854775807 + 9223372036854775807");
    }

    @Test
    public void testDoubleSumAndAverageInSlidingFrame()
    {
        // Two rows leave the frame of the last row. Without the first of them the sum is out of range,
        // although it is in range for every frame.
        assertThat(assertions.query(
                """
                SELECT a, sum(b) OVER w, avg(b) OVER w
                FROM (VALUES (0, -1e308), (1, 1e308), (2, 1e308), (3, 0e0), (4, 0e0), (6, 0e0)) AS t(a, b)
                WINDOW w AS (ORDER BY a RANGE BETWEEN 4 PRECEDING AND CURRENT ROW)
                """))
                .matches(
                        """
                        VALUES
                            (0, -1e308, -1e308),
                            (1, 0e0, 0e0),
                            (2, 1e308, 1e308 / 3),
                            (3, 1e308, 1e308 / 4),
                            (4, 1e308, 1e308 / 5),
                            (6, 1e308, 1e308 / 4)
                        """);
    }

    @Test
    public void testBigintSumInSlidingFrame()
    {
        // Two rows leave the frame of the last row. Without the first of them the sum is out of range,
        // although it is in range for every frame.
        assertThat(assertions.query(
                """
                SELECT b, sum(a) OVER w, sum(DISTINCT a) OVER w
                FROM (VALUES
                    (BIGINT '-9223372036854775807', 0),
                    (BIGINT '9223372036854775806', 1),
                    (BIGINT '9223372036854775807', 2),
                    (BIGINT '0', 3),
                    (BIGINT '-1', 4),
                    (BIGINT '-2', 6)) t(a, b)
                WINDOW w AS (ORDER BY b RANGE BETWEEN 4 PRECEDING AND CURRENT ROW)
                """))
                .matches(
                        """
                        VALUES
                            (0, BIGINT '-9223372036854775807', BIGINT '-9223372036854775807'),
                            (1, BIGINT '-1', BIGINT '-1'),
                            (2, BIGINT '9223372036854775806', BIGINT '9223372036854775806'),
                            (3, BIGINT '9223372036854775806', BIGINT '9223372036854775806'),
                            (4, BIGINT '9223372036854775805', BIGINT '9223372036854775805'),
                            (6, BIGINT '9223372036854775804', BIGINT '9223372036854775804')
                        """);

        // the running sum of the last frame is out of range in either direction, just as for sum(a) over the same rows
        assertThat(assertions.query(
                """
                SELECT sum(a) OVER (ORDER BY b ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
                FROM (VALUES
                    (BIGINT '9223372036854775807', 1),
                    (BIGINT '-9223372036854775807', 2),
                    (BIGINT '-2', 3),
                    (BIGINT '5', 4)) t(a, b)
                """))
                .failure().hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE).hasMessage("bigint addition overflow: -9223372036854775807 + -2");
        assertThat(assertions.query(
                """
                SELECT sum(a) OVER (ORDER BY b ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
                FROM (VALUES
                    (BIGINT '-9223372036854775808', 1),
                    (BIGINT '9223372036854775807', 2),
                    (BIGINT '1', 3),
                    (BIGINT '-5', 4)) t(a, b)
                """))
                .failure().hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE).hasMessage("bigint addition overflow: 9223372036854775807 + 1");

        // the smallest bigint is removed from the frame
        assertThat(assertions.query(
                """
                SELECT sum(a) OVER (ORDER BY b ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
                FROM (VALUES
                    (BIGINT '-9223372036854775808', 1),
                    (BIGINT '1', 2),
                    (BIGINT '2', 3),
                    (BIGINT '3', 4)) t(a, b)
                """))
                .matches("VALUES BIGINT '-9223372036854775808', BIGINT '-9223372036854775807', BIGINT '-9223372036854775805', BIGINT '6'");
    }

    @Test
    public void testEquivalentWindowsSeeSameOrderOfPeers()
    {
        // https://github.com/trinodb/trino/issues/33727
        // the outer window depends on only one of the two equivalent windows
        assertThat(assertions.query(
                """
                SELECT n = place, row_number() OVER (ORDER BY n DESC)
                FROM (
                    SELECT
                        count(*) OVER (ORDER BY points ROWS UNBOUNDED PRECEDING) AS n,
                        row_number() OVER (ORDER BY points) AS place
                    FROM (VALUES ('Ann', 20), ('Bob', 20), ('Cid', 20)) t(name, points))
                """))
                .matches("VALUES (true, BIGINT '1'), (true, BIGINT '2'), (true, BIGINT '3')");

        // the outer window depends on an expression over one of the equivalent windows
        assertThat(assertions.query(
                """
                SELECT n = place, row_number() OVER (ORDER BY -n)
                FROM (
                    SELECT
                        count(*) OVER (ORDER BY points ROWS UNBOUNDED PRECEDING) AS n,
                        row_number() OVER (ORDER BY points) AS place
                    FROM (VALUES ('Ann', 20), ('Bob', 20), ('Cid', 20)) t(name, points))
                """))
                .matches("VALUES (true, BIGINT '1'), (true, BIGINT '2'), (true, BIGINT '3')");

        // another window is listed between the equivalent windows
        assertThat(assertions.query(
                """
                SELECT n = place, other, row_number() OVER (ORDER BY n DESC)
                FROM (
                    SELECT
                        count(*) OVER (ORDER BY points ROWS UNBOUNDED PRECEDING) AS n,
                        count(*) OVER (ORDER BY name DESC RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS other,
                        row_number() OVER (ORDER BY points) AS place
                    FROM (VALUES ('Ann', 20), ('Bob', 20), ('Cid', 20)) t(name, points))
                """))
                .matches("VALUES (true, BIGINT '3', BIGINT '1'), (true, BIGINT '3', BIGINT '2'), (true, BIGINT '3', BIGINT '3')");

        // the equivalent windows are written differently
        assertThat(assertions.query(
                """
                SELECT n = place, other, row_number() OVER (ORDER BY n DESC)
                FROM (
                    SELECT
                        count(*) OVER (ORDER BY points ROWS UNBOUNDED PRECEDING) AS n,
                        count(*) OVER (ORDER BY name DESC RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS other,
                        row_number() OVER (ORDER BY t.points ASC NULLS LAST) AS place
                    FROM (VALUES ('Ann', 20), ('Bob', 20), ('Cid', 20)) t(name, points))
                """))
                .matches("VALUES (true, BIGINT '3', BIGINT '1'), (true, BIGINT '3', BIGINT '2'), (true, BIGINT '3', BIGINT '3')");

        // a row pattern recognition window is listed between the equivalent windows
        assertThat(assertions.query(
                """
                SELECT n = place, other >= 0, row_number() OVER (ORDER BY n DESC)
                FROM (
                    SELECT
                        count(*) OVER (ORDER BY points ROWS UNBOUNDED PRECEDING) AS n,
                        count(*) OVER (ORDER BY points ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING PATTERN (A+) DEFINE A AS true) AS other,
                        row_number() OVER (ORDER BY points) AS place
                    FROM (VALUES ('Ann', 20), ('Bob', 20), ('Cid', 20)) t(name, points))
                """))
                .matches("VALUES (true, true, BIGINT '1'), (true, true, BIGINT '2'), (true, true, BIGINT '3')");

        // a filter on the rank applies to only one of the equivalent windows
        assertThat(assertions.query(
                """
                SELECT n = place, place
                FROM (
                    SELECT
                        count(*) OVER (ORDER BY points ROWS UNBOUNDED PRECEDING) AS n,
                        row_number() OVER (ORDER BY points) AS place
                    FROM (VALUES ('Ann', 20), ('Bob', 20), ('Cid', 20)) t(name, points))
                WHERE place <= 2
                """))
                .matches("VALUES (true, BIGINT '1'), (true, BIGINT '2')");
    }
}
