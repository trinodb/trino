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

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static java.lang.String.join;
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
                .failure().hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE).hasMessage("Bigint sum overflow");

        assertThat(assertions.query(
                """
                SELECT sum(a) OVER ()
                FROM (VALUES BIGINT '-9223372036854775808', BIGINT '-1') t(a)
                """))
                .failure().hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE).hasMessage("Bigint sum overflow");

        // 128-bit running accumulation checks range only at output, so transient intermediate overflow succeeds when the frame total fits
        assertThat(assertions.query(
                """
                SELECT sum(a) OVER ()
                FROM (VALUES
                    BIGINT '9223372036854775807',
                    BIGINT '9223372036854775807',
                    BIGINT '-9223372036854775807') t(a)
                """))
                .matches(
                        """
                        VALUES
                            BIGINT '9223372036854775807',
                            BIGINT '9223372036854775807',
                            BIGINT '9223372036854775807'
                        """);
    }

    @Test
    public void testTransientBigintSumOverflow()
    {
        // Window sum(bigint) uses a 128-bit running total checked at output across all frame types,
        // whereas grouped sum(bigint) checks 64-bit overflow on every input addition.
        assertThat(assertions.query(
                """
                SELECT
                    k,
                    sum(v) OVER (),
                    sum(v) OVER (ORDER BY k),
                    sum(v) OVER (ORDER BY r ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING)
                FROM (VALUES
                    (1, 1, BIGINT '9223372036854775807'),
                    (2, 2, BIGINT '1'),
                    (2, 3, BIGINT '-1')) t(k, r, v)
                """))
                .matches(
                        """
                        VALUES
                            (1, BIGINT '9223372036854775807', BIGINT '9223372036854775807', BIGINT '9223372036854775807'),
                            (2, BIGINT '9223372036854775807', BIGINT '9223372036854775807', BIGINT '9223372036854775807'),
                            (2, BIGINT '9223372036854775807', BIGINT '9223372036854775807', BIGINT '9223372036854775807')
                        """);

        assertThat(assertions.query(
                """
                SELECT *
                FROM (VALUES (1, BIGINT '9223372036854775807'), (2, 1), (3, -1)) t(k, v)
                MATCH_RECOGNIZE (
                    ORDER BY k
                    MEASURES FINAL sum(v) AS total
                    ONE ROW PER MATCH
                    PATTERN (A+)
                    DEFINE A AS true)
                """))
                .matches("VALUES BIGINT '9223372036854775807'");

        assertThat(assertions.query(
                """
                SELECT sum(v)
                FROM (VALUES BIGINT '9223372036854775807', BIGINT '1', BIGINT '-1') t(v)
                """))
                .failure().hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE);
    }

    @Test
    public void testDoubleSumAndAverageInSlidingFrame()
    {
        // Two rows leave the frame of the last row. Without the first of them the sum is out of range,
        // although it is in range for every frame. Cast to varchar so MaterializedRow checks all digits.
        assertThat(assertions.query(
                """
                SELECT a, CAST(sum(b) OVER w AS varchar), CAST(avg(b) OVER w AS varchar)
                FROM (VALUES (0, -1e308), (1, 1e308), (2, 1e308), (3, 0e0), (4, 0e0), (6, 0e0)) AS t(a, b)
                WINDOW w AS (ORDER BY a RANGE BETWEEN 4 PRECEDING AND CURRENT ROW)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (0, '-1.0E308', '-1.0E308'),
                            (1, '0E0', '0E0'),
                            (2, '1.0E308', '3.333333333333333E307'),
                            (3, '1.0E308', '2.5E307'),
                            (4, '1.0E308', '2.0E307'),
                            (6, '1.0E308', '2.5E307')
                        """);
    }

    @Test
    public void testDoubleForwardFrameRebuildsNonFiniteState()
    {
        // Removing the first row and then adding the last overflows to positive infinity.
        // Summing the second frame in order overflows to negative infinity instead.
        assertThat(assertions.query(
                """
                SELECT k, CAST(sum(v) OVER w AS varchar), CAST(avg(v) OVER w AS varchar)
                FROM (VALUES (1, 1e308), (2, -1e308), (3, -1e308), (4, 1e308), (5, 1.5e308), (6, 1.5e308)) t(k, v)
                WINDOW w AS (ORDER BY k ROWS BETWEEN CURRENT ROW AND 4 FOLLOWING)
                ORDER BY k OFFSET 1 ROW FETCH FIRST 1 ROW ONLY
                """))
                .skippingTypesCheck()
                .matches("VALUES (2, '-Infinity', '-Infinity')");
    }

    @Test
    public void testDistinctDoubleSumWithSuccessiveExclusions()
    {
        // Removing the first occurrence of 1e308 leaves a duplicate. The next exclusion
        // must rebuild the surviving rows in order, even though the previous sum was infinite.
        assertThat(assertions.query(
                """
                SELECT k, CAST(sum(DISTINCT v) OVER (
                    ORDER BY k ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS varchar)
                FROM (VALUES (1, 1e308), (2, 9e307), (3, -1e308), (4, 1e308), (5, 1e0)) t(k, v)
                ORDER BY k OFFSET 1 ROW FETCH FIRST 1 ROW ONLY
                """))
                .skippingTypesCheck()
                .matches("VALUES (2, '1.0E0')");
    }

    @Test
    public void testDoubleBackwardFrameRebuildsNonFiniteState()
    {
        // On k = 5 the frame sum is Infinity, and on k = 6 the frame start moves backward without removing rows
        // to include -1e308 at k = 1; AggregateWindowFunction must rebuild instead of sticking at Infinity.
        assertThat(assertions.query(
                """
                SELECT k, CAST(sum(v) OVER w AS varchar), CAST(avg(v) OVER w AS varchar)
                FROM (VALUES
                    (1, -1e308, 0, 0),
                    (2, 1e308, 0, 0),
                    (3, 1e308, 0, 0),
                    (4, 0e0, 1, 2),
                    (5, 0e0, 3, 1),
                    (6, 0e0, 5, 0)) t(k, v, d, f)
                WINDOW w AS (ORDER BY k ROWS BETWEEN d PRECEDING AND f FOLLOWING)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, '-1.0E308', '-1.0E308'),
                            (2, '1.0E308', '1.0E308'),
                            (3, '1.0E308', '1.0E308'),
                            (4, '1.0E308', '2.5E307'),
                            (5, 'Infinity', 'Infinity'),
                            (6, '1.0E308', '1.6666666666666666E307')
                        """);

        // DISTINCT delegates ReusableWindowAccumulator state through RemovableDistinctWindowAccumulator
        assertThat(assertions.query(
                """
                SELECT k, CAST(sum(DISTINCT v) OVER w AS varchar), CAST(avg(DISTINCT v) OVER w AS varchar)
                FROM (VALUES
                    (1, -1e308, 0, 0),
                    (2, 1e308, 0, 0),
                    (3, 9e307, 0, 0),
                    (4, 0e0, 1, 2),
                    (5, 0e0, 3, 1),
                    (6, 0e0, 5, 0)) t(k, v, d, f)
                WINDOW w AS (ORDER BY k ROWS BETWEEN d PRECEDING AND f FOLLOWING)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, '-1.0E308', '-1.0E308'),
                            (2, '1.0E308', '1.0E308'),
                            (3, '9.0E307', '9.0E307'),
                            (4, '9.0E307', '4.5E307'),
                            (5, 'Infinity', 'Infinity'),
                            (6, '9.0E307', '2.25E307')
                        """);
    }

    @Test
    public void testDoubleBackwardFrameWithExclusion()
    {
        // At k = 4, prepending the first two rows overflows before they cancel. Rebuilding the full
        // frame before removing 1e308 would lose the final 1. Rebuilding the surviving rows keeps it.
        assertThat(assertions.query(
                """
                SELECT k, CAST(sum(v) OVER w AS varchar), CAST(avg(v) OVER w AS varchar)
                FROM (VALUES (1, 1e308, 0), (2, -1e308, 0), (3, 0e0, 0), (4, 1e308, 3), (5, 1e0, 0)) t(k, v, d)
                WINDOW w AS (ORDER BY k ROWS BETWEEN d PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, '0E0', '0E0'),
                            (2, '1.0E308', '3.333333333333333E307'),
                            (3, '1.0E308', '5.0E307'),
                            (4, '1.0E0', '2.5E-1'),
                            (5, NULL, NULL)
                        """);
    }

    @Test
    public void testFloatingPointSpecialValuesInSlidingFrame()
    {
        assertThat(assertions.query(
                """
                SELECT
                    k,
                    CAST(sum(d) OVER w AS varchar),
                    CAST(avg(d) OVER w AS varchar),
                    CAST(sum(d) OVER w_ex AS varchar),
                    CAST(avg(d) OVER w_ex AS varchar),
                    CAST(sum(CAST(d AS real)) OVER w AS varchar),
                    CAST(avg(CAST(d AS real)) OVER w AS varchar),
                    CAST(sum(CAST(d AS real)) OVER w_ex AS varchar),
                    CAST(avg(CAST(d AS real)) OVER w_ex AS varchar)
                FROM (VALUES
                    (1, 1e0),
                    (2, nan()),
                    (3, infinity()),
                    (4, 2e0),
                    (5, -infinity()),
                    (6, 3e0),
                    (7, 4e0)) t(k, d)
                WINDOW
                    w AS (ORDER BY k ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING),
                    w_ex AS (ORDER BY k ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, 'NaN', 'NaN', 'NaN', 'NaN', 'NaN', 'NaN', 'NaN', 'NaN'),
                            (2, 'NaN', 'NaN', 'Infinity', 'Infinity', 'NaN', 'NaN', 'Infinity', 'Infinity'),
                            (3, 'NaN', 'NaN', 'NaN', 'NaN', 'NaN', 'NaN', 'NaN', 'NaN'),
                            (4, 'NaN', 'NaN', 'NaN', 'NaN', 'NaN', 'NaN', 'NaN', 'NaN'),
                            (5, '-Infinity', '-Infinity', '5.0E0', '2.5E0', '-Infinity', '-Infinity', '5.0E0', '2.5E0'),
                            (6, '-Infinity', '-Infinity', '-Infinity', '-Infinity', '-Infinity', '-Infinity', '-Infinity', '-Infinity'),
                            (7, '7.0E0', '3.5E0', '3.0E0', '3.0E0', '7.0E0', '3.5E0', '3.0E0', '3.0E0')
                        """);
    }

    @Test
    public void testFloatingPointSumAndAverageWithExclude()
    {
        // Floating-point sum and avg over EXCLUDE frames keep master's contiguous-frame-minus-hole order of operations
        assertThat(assertions.query(
                """
                SELECT k, CAST(sum(v) OVER w AS varchar), CAST(avg(v) OVER w AS varchar)
                FROM (VALUES (1, -1e16), (2, 3e0), (3, 1e16), (4, 1e16), (5, 1e0)) t(k, v)
                WINDOW w AS (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, '2.0000000000000004E16', '5.000000000000001E15'),
                            (2, '1.0E16', '2.5E15'),
                            (3, '4.0E0', '1.0E0'),
                            (4, '4.0E0', '1.0E0'),
                            (5, '1.0000000000000004E16', '2.500000000000001E15')
                        """);

        assertThat(assertions.query(
                """
                SELECT k, CAST(sum(v) OVER w AS varchar), CAST(avg(v) OVER w AS varchar)
                FROM (VALUES (1, 1e308), (2, -1e308), (3, -1e308), (4, 1e308)) t(k, v)
                WINDOW w AS (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, '-1.0E308', '-3.333333333333333E307'),
                            (2, '1.0E308', '3.333333333333333E307'),
                            (3, '1.0E308', '3.333333333333333E307'),
                            (4, '-1.0E308', '-3.333333333333333E307')
                        """);

        assertThat(assertions.query(
                """
                SELECT k, CAST(sum(v) OVER w AS varchar), CAST(avg(v) OVER w AS varchar),
                       CAST(sum(DISTINCT v) OVER w AS varchar), CAST(avg(DISTINCT v) OVER w AS varchar)
                FROM (VALUES (1, 1e20), (2, 1e0)) t(k, v)
                WINDOW w AS (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, '0E0', '0E0', '0E0', '0E0'),
                            (2, '1.0E20', '1.0E20', '1.0E20', '1.0E20')
                        """);

        assertThat(assertions.query(
                """
                SELECT k, CAST(sum(v) OVER w AS varchar), CAST(avg(v) OVER w AS varchar)
                FROM (VALUES (1, 1e0), (2, 1e-1), (3, 1e-1), (4, 1e0)) t(k, v)
                WINDOW w AS (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, '1.2000000000000002E0', '4.000000000000001E-1'),
                            (2, '2.1E0', '7.000000000000001E-1'),
                            (3, '2.1E0', '7.000000000000001E-1'),
                            (4, '1.2000000000000002E0', '4.000000000000001E-1')
                        """);

        assertThat(assertions.query(
                """
                SELECT k, CAST(sum(v) OVER w AS varchar), CAST(avg(v) OVER w AS varchar)
                FROM (VALUES (1, 1e-1), (2, 2e-1), (3, 3e-1), (4, 7e-1), (5, 11e-1), (6, 6e-1)) t(k, v)
                WINDOW w AS (ORDER BY k ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING EXCLUDE CURRENT ROW)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, '5.000000000000001E-1', '2.5000000000000006E-1'),
                            (2, '1.1E0', '3.666666666666667E-1'),
                            (3, '2.1000000000000005E0', '5.250000000000001E-1'),
                            (4, '2.2E0', '5.5E-1'),
                            (5, '1.6E0', '5.333333333333333E-1'),
                            (6, '1.8000000000000003E0', '9.000000000000001E-1')
                        """);

        // REAL variants (accumulated in double precision internally before casting output to REAL)
        assertThat(assertions.query(
                """
                SELECT k, CAST(sum(v) OVER w AS varchar), CAST(avg(v) OVER w AS varchar)
                FROM (VALUES (1, REAL '-1e16'), (2, REAL '3'), (3, REAL '1e16'), (4, REAL '1e16'), (5, REAL '1')) t(k, v)
                WINDOW w AS (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, '2.0E16', '5.0E15'),
                            (2, '1.0E16', '2.5E15'),
                            (3, '4.0E0', '1.0E0'),
                            (4, '4.0E0', '1.0E0'),
                            (5, '1.0E16', '2.5E15')
                        """);

        assertThat(assertions.query(
                """
                SELECT k, CAST(sum(v) OVER w AS varchar), CAST(avg(v) OVER w AS varchar),
                       CAST(sum(DISTINCT v) OVER w AS varchar), CAST(avg(DISTINCT v) OVER w AS varchar)
                FROM (VALUES (1, REAL '1e20'), (2, REAL '1')) t(k, v)
                WINDOW w AS (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, '0E0', '0E0', '0E0', '0E0'),
                            (2, '1.0E20', '1.0E20', '1.0E20', '1.0E20')
                        """);

        assertThat(assertions.query(
                """
                SELECT k, CAST(sum(v) OVER w AS varchar), CAST(avg(v) OVER w AS varchar)
                FROM (VALUES (1, REAL '1'), (2, REAL '0.1'), (3, REAL '0.1'), (4, REAL '1')) t(k, v)
                WINDOW w AS (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, '1.2E0', '4.0E-1'),
                            (2, '2.1E0', '7.0E-1'),
                            (3, '2.1E0', '7.0E-1'),
                            (4, '1.2E0', '4.0E-1')
                        """);

        // EXCLUDE GROUP and EXCLUDE TIES
        assertThat(assertions.query(
                """
                SELECT
                    k,
                    r,
                    CAST(sum(v) OVER w_group AS varchar),
                    CAST(avg(v) OVER w_group AS varchar),
                    CAST(sum(v) OVER w_ties AS varchar),
                    CAST(avg(v) OVER w_ties AS varchar)
                FROM (VALUES
                    (1, 1, 1e20),
                    (1, 2, 1e20),
                    (2, 3, 1e0),
                    (2, 4, 1e0),
                    (3, 5, -1e20),
                    (3, 6, -1e20)) t(k, r, v)
                WINDOW
                    w_group AS (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE GROUP),
                    w_ties AS (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, 1, '-2.0E20', '-5.0E19', '-1.0E20', '-2.0E19'),
                            (1, 2, '-2.0E20', '-5.0E19', '-1.0E20', '-2.0E19'),
                            (2, 3, '-2.0E0', '-5.0E-1', '-1.0E0', '-2.0E-1'),
                            (2, 4, '-2.0E0', '-5.0E-1', '-1.0E0', '-2.0E-1'),
                            (3, 5, '2.0E20', '5.0E19', '1.0E20', '2.0E19'),
                            (3, 6, '2.0E20', '5.0E19', '1.0E20', '2.0E19')
                        """);

        // Removing the two peers overflows. Rebuild the remaining rows in frame order.
        assertThat(assertions.query(
                """
                SELECT k, CAST(sum(v) OVER w AS varchar), CAST(avg(v) OVER w AS varchar)
                FROM (VALUES (1, 1e308), (2, -1e308), (2, -1e308), (3, 1e308)) t(k, v)
                WINDOW w AS (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE GROUP)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, '-1.0E308', '-3.333333333333333E307'),
                            (2, 'Infinity', 'Infinity'),
                            (2, 'Infinity', 'Infinity'),
                            (3, '-1.0E308', '-3.333333333333333E307')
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

        // Frames at least three rows wide advance by removing values from the 128-bit running sum without intermediate overflow
        assertThat(assertions.query(
                """
                SELECT b, sum(a) OVER w, sum(DISTINCT a) OVER w
                FROM (VALUES
                    (BIGINT '9223372036854775807', 1),
                    (BIGINT '-9223372036854775807', 2),
                    (BIGINT '-2', 3),
                    (BIGINT '5', 4)) t(a, b)
                WINDOW w AS (ORDER BY b ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
                """))
                .matches(
                        """
                        VALUES
                            (1, BIGINT '9223372036854775807', BIGINT '9223372036854775807'),
                            (2, BIGINT '0', BIGINT '0'),
                            (3, BIGINT '-2', BIGINT '-2'),
                            (4, BIGINT '-9223372036854775804', BIGINT '-9223372036854775804')
                        """);

        assertThat(assertions.query(
                """
                SELECT b, sum(a) OVER (ORDER BY b ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
                FROM (VALUES
                    (BIGINT '-9223372036854775808', 1),
                    (BIGINT '9223372036854775807', 2),
                    (BIGINT '1', 3),
                    (BIGINT '-5', 4)) t(a, b)
                """))
                .matches(
                        """
                        VALUES
                            (1, BIGINT '-9223372036854775808'),
                            (2, BIGINT '-1'),
                            (3, BIGINT '0'),
                            (4, BIGINT '9223372036854775803')
                        """);

        // the smallest bigint is removed from the frame
        assertThat(assertions.query(
                """
                SELECT b, sum(a) OVER (ORDER BY b ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
                FROM (VALUES
                    (BIGINT '-9223372036854775808', 1),
                    (BIGINT '1', 2),
                    (BIGINT '2', 3),
                    (BIGINT '3', 4)) t(a, b)
                """))
                .matches(
                        """
                        VALUES
                            (1, BIGINT '-9223372036854775808'),
                            (2, BIGINT '-9223372036854775807'),
                            (3, BIGINT '-9223372036854775805'),
                            (4, BIGINT '6')
                        """);

        // EXCLUDE frames whose surviving rows fit in BIGINT succeed even when a subset or full partition exceeds Long.MAX_VALUE
        assertThat(assertions.query(
                """
                SELECT k, sum(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW)
                FROM (VALUES
                    (1, BIGINT '-5'),
                    (2, BIGINT '9223372036854775807'),
                    (3, BIGINT '3'),
                    (4, BIGINT '-5')) t(k, v)
                """))
                .matches(
                        """
                        VALUES
                            (1, BIGINT '9223372036854775805'),
                            (2, BIGINT '-7'),
                            (3, BIGINT '9223372036854775797'),
                            (4, BIGINT '9223372036854775805')
                        """);

        assertThat(assertions.query(
                """
                SELECT k, sum(v) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES)
                FROM (VALUES
                    (1, BIGINT '-1'),
                    (1, BIGINT '-1'),
                    (2, BIGINT '9223372036854775807'),
                    (3, BIGINT '1')) t(k, v)
                """))
                .matches(
                        """
                        VALUES
                            (1, BIGINT '9223372036854775807'),
                            (1, BIGINT '9223372036854775807'),
                            (2, BIGINT '9223372036854775806'),
                            (3, BIGINT '9223372036854775806')
                        """);
    }

    @Test
    public void testAnyValueInSlidingAndExcludedFrames()
    {
        // Keep at most one non-null value in each frame so the assertion does not depend on tie-breaking order
        assertThat(assertions.query(
                """
                SELECT
                    k,
                    any_value(v) OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING),
                    arbitrary(v) OVER (ORDER BY k ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW)
                FROM (VALUES
                    (1, CAST(NULL AS VARCHAR)),
                    (2, 'b'),
                    (3, NULL),
                    (4, NULL),
                    (5, 'c')) t(k, v)
                """))
                .matches(
                        """
                        VALUES
                            (1, CAST('b' AS VARCHAR), CAST('b' AS VARCHAR)),
                            (2, 'b', NULL),
                            (3, 'b', 'b'),
                            (4, 'c', 'c'),
                            (5, 'c', NULL)
                        """);

        // Shared partition frame and dynamic backward-expanding frame offset
        assertThat(assertions.query(
                """
                SELECT
                    k,
                    any_value(v) OVER (PARTITION BY p),
                    any_value(v) OVER (PARTITION BY p ORDER BY k ROWS BETWEEN d PRECEDING AND CURRENT ROW)
                FROM (VALUES
                    (1, 1, CAST(NULL AS VARCHAR), 0),
                    (1, 2, 'x', 0),
                    (1, 3, NULL, 0),
                    (1, 4, NULL, 2)) t(p, k, v, d)
                """))
                .matches(
                        """
                        VALUES
                            (1, CAST('x' AS VARCHAR), CAST(NULL AS VARCHAR)),
                            (2, 'x', 'x'),
                            (3, 'x', NULL),
                            (4, 'x', 'x')
                        """);

        // Backward-moving frame start over NULLs exercises the FirstValueFunction jump table;
        // for k = 7 both 'c' and 'g' are valid any_value results, so check nullness and membership rather than tie-breaking.
        assertThat(assertions.query(
                """
                SELECT
                    k,
                    first_value(v) IGNORE NULLS OVER w,
                    count(v) OVER w,
                    any_value(v) OVER w IS NULL,
                    CASE
                        WHEN count(v) OVER w = 0 THEN any_value(v) OVER w IS NULL
                        WHEN count(v) OVER w = 1 THEN any_value(v) OVER w = first_value(v) IGNORE NULLS OVER w
                        ELSE any_value(v) OVER w IN ('c', 'g')
                    END
                FROM (VALUES
                    (1, CAST(NULL AS varchar), 0, 1),
                    (2, NULL, 1, 0),
                    (3, 'c', 0, 0),
                    (4, NULL, 3, 0),
                    (5, NULL, 0, 0),
                    (6, NULL, 1, 0),
                    (7, 'g', 6, 0),
                    (8, NULL, 2, 0)) t(k, v, d, f)
                WINDOW w AS (ORDER BY k ROWS BETWEEN d PRECEDING AND f FOLLOWING)
                """))
                .matches(
                        """
                        VALUES
                            (1, CAST(NULL AS varchar), BIGINT '0', true, true),
                            (2, NULL, BIGINT '0', true, true),
                            (3, 'c', BIGINT '1', false, true),
                            (4, 'c', BIGINT '1', false, true),
                            (5, NULL, BIGINT '0', true, true),
                            (6, NULL, BIGINT '0', true, true),
                            (7, 'c', BIGINT '2', false, true),
                            (8, 'g', BIGINT '1', false, true)
                        """);
    }

    @Test
    public void testBigintAverageAfterFullyExcludedFirstFrame()
    {
        // The second frame spans rows 3 to 32. The segment tree adds 1 to 2^53 in its second leaf
        // before combining with -2^53. Only the last window starts with empty bounds, so it scans
        // the second frame sequentially and cancels the large values first.
        assertThat(assertions.query(
                """
                SELECT k,
                       CAST(avg(v) OVER (w ROWS BETWEEN d FOLLOWING AND f FOLLOWING EXCLUDE CURRENT ROW) AS varchar),
                       CAST(avg(v) OVER (w ROWS BETWEEN d FOLLOWING AND f FOLLOWING EXCLUDE GROUP) AS varchar),
                       CAST(avg(v) OVER (w ROWS BETWEEN d FOLLOWING AND f FOLLOWING) AS varchar),
                       CAST(avg(v) OVER (w ROWS BETWEEN 1 FOLLOWING AND f FOLLOWING) AS varchar)
                FROM (
                    SELECT k,
                           CASE k
                               WHEN 3 THEN BIGINT '-9007199254740992'
                               WHEN 17 THEN BIGINT '9007199254740992'
                               WHEN 18 THEN 1
                               ELSE 0
                           END AS v,
                           IF(k = 1, 0, 1) AS d,
                           IF(k = 1, 0, 30) AS f
                    FROM UNNEST(sequence(1, 32)) t(k))
                WINDOW w AS (ORDER BY k)
                ORDER BY k
                LIMIT 2
                """))
                .skippingTypesCheck()
                .matches("VALUES (BIGINT '1', NULL, NULL, '0E0', NULL), (BIGINT '2', '0E0', '0E0', '0E0', '3.333333333333333E-2')");
    }

    @Test
    public void testSlidingBigintAverage()
    {
        assertThat(assertions.query(
                """
                SELECT b, CAST(avg(a) OVER (ORDER BY b ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS varchar)
                FROM (VALUES
                    (BIGINT '9223372036854775807', 1),
                    (BIGINT '1', 2),
                    (BIGINT '-9223372036854775807', 3),
                    (BIGINT '-1', 4),
                    (BIGINT '1', 5),
                    (BIGINT '1', 6),
                    (BIGINT '1', 7),
                    (BIGINT '1', 8),
                    (BIGINT '5', 9)) t(a, b)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, '9.223372036854776E18'),
                            (2, '4.6116860184273879E18'),
                            (3, '0E0'),
                            (4, '-2.5E-1'),
                            (5, '-2.305843009213694E18'),
                            (6, '-2.305843009213694E18'),
                            (7, '5.0E-1'),
                            (8, '1.0E0'),
                            (9, '2.0E0')
                        """);

        // At 2^53, adding 1 rounds back to 2^53. Rebuild before attempting removal.
        assertThat(assertions.query(
                """
                SELECT b, CAST(avg(a) OVER (ORDER BY b ROWS 2 PRECEDING) AS varchar)
                FROM (VALUES
                    (BIGINT '9007199254740992', 1),
                    (BIGINT '1', 2),
                    (BIGINT '0', 3),
                    (BIGINT '0', 4)) t(a, b)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, '9.007199254740992E15'),
                            (2, '4.503599627370496E15'),
                            (3, '3.0023997515803305E15'),
                            (4, '3.333333333333333E-1')
                        """);

        // Tracking absSum < 2^53 ensures bit-for-bit parity with segment-tree rebuilds even when opposite signs cancel
        assertThat(assertions.query(
                """
                SELECT k, CAST(avg(v) OVER (ORDER BY k ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS varchar)
                FROM (VALUES
                    (1, BIGINT '-9007199254740990'),
                    (2, BIGINT '9007199254740990'),
                    (3, BIGINT '3'),
                    (4, BIGINT '-9007199254740990'),
                    (5, BIGINT '0')) t(k, v)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, '-9.00719925474099E15'),
                            (2, '0E0'),
                            (3, '1.0E0'),
                            (4, '-2.2517998136852468E15'),
                            (5, '5.0E-1')
                        """);

        assertThat(assertions.query(
                """
                SELECT k, CAST(avg(v) OVER (ORDER BY k ROWS BETWEEN d PRECEDING AND CURRENT ROW) AS varchar)
                FROM (VALUES
                    (1, BIGINT '1', 0),
                    (2, BIGINT '-9223372036854775807', 0),
                    (3, BIGINT '9223372036854775807', 1),
                    (4, BIGINT '0', 3)) t(k, v, d)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, '1.0E0'),
                            (2, '-9.223372036854776E18'),
                            (3, '0E0'),
                            (4, '0E0')
                        """);

        assertThat(assertions.query(
                """
                SELECT
                    k,
                    CAST(avg(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS varchar),
                    CAST(avg(v) OVER (ORDER BY k ROWS BETWEEN d PRECEDING AND 2 FOLLOWING) AS varchar)
                FROM (VALUES
                    (1, BIGINT '4503599627370498', 0),
                    (2, BIGINT '0', 0),
                    (3, BIGINT '4503599627370495', 2),
                    (4, BIGINT '-2', 3)) t(k, v, d)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, '1.5011998757901642E15', '3.0023997515803305E15'),
                            (2, '3.00239975158033E15', '1.5011998757901642E15'),
                            (3, '1.5011998757901652E15', '2.2517998136852475E15'),
                            (4, '3.0023997515803305E15', '2.2517998136852475E15')
                        """);

        // Large ~2^60 values with EXCLUDE CURRENT ROW, EXCLUDE GROUP, and EXCLUDE TIES match master down to the last ULP
        assertThat(assertions.query(
                """
                SELECT
                    k,
                    CAST(avg(v) OVER (ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW) AS varchar)
                FROM (VALUES
                    (1, BIGINT '1152921504606846977'),
                    (2, BIGINT '1152921504606847103'),
                    (3, BIGINT '1152921504606847231'),
                    (4, BIGINT '3'),
                    (5, BIGINT '1152921504606846979'),
                    (6, BIGINT '-1152921504606847105'),
                    (7, BIGINT '1152921504606847233')) t(k, v)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, NULL),
                            (2, '1.15292150460684698E18'),
                            (3, '1.15292150460684698E18'),
                            (4, '1.15292150460684698E18'),
                            (5, '8.6469112845513523E17'),
                            (6, '9.2233720368547763E17'),
                            (7, '5.7646075230342349E17')
                        """);

        assertThat(assertions.query(
                """
                SELECT
                    r,
                    CAST(avg(v) OVER (ORDER BY g RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE GROUP) AS varchar),
                    CAST(avg(v) OVER (ORDER BY g RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE TIES) AS varchar)
                FROM (VALUES
                    (1, 1, BIGINT '1152921504606846977'),
                    (2, 1, BIGINT '1152921504606847103'),
                    (3, 2, BIGINT '1152921504606847231'),
                    (4, 2, BIGINT '3'),
                    (5, 3, BIGINT '1152921504606846979'),
                    (6, 3, BIGINT '-1152921504606847105'),
                    (7, 4, BIGINT '1152921504606847233')) t(r, g, v)
                """))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            (1, NULL, '1.15292150460684698E18'),
                            (2, NULL, '1.15292150460684698E18'),
                            (3, '1.15292150460684698E18', '1.15292150460684698E18'),
                            (4, '1.15292150460684698E18', '7.6861433640456461E17'),
                            (5, '8.6469112845513523E17', '9.2233720368547763E17'),
                            (6, '8.6469112845513523E17', '4.6116860184273875E17'),
                            (7, '5.7646075230342349E17', '6.5881228834676966E17')
                        """);
    }

    @Test
    public void testSlidingDecimalAverage()
    {
        // Short and long decimal averages over sliding frames with EXCLUDE CURRENT ROW and 128-bit sum overflow
        assertThat(assertions.query(
                """
                SELECT
                    k,
                    avg(s) OVER w,
                    avg(l) OVER w
                FROM (VALUES
                    (1, DECIMAL '10.00', DECIMAL '900000000000000000000000000000000000.00'),
                    (2, DECIMAL '20.00', DECIMAL '900000000000000000000000000000000000.00'),
                    (3, DECIMAL '30.00', DECIMAL '30.00'),
                    (4, NULL, NULL),
                    (5, DECIMAL '60.00', DECIMAL '60.00')) t(k, s, l)
                WINDOW w AS (ORDER BY k ROWS BETWEEN 2 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW)
                """))
                .matches(
                        """
                        VALUES
                            (1, CAST(NULL AS DECIMAL(4, 2)), CAST(NULL AS DECIMAL(38, 2))),
                            (2, DECIMAL '10.00', DECIMAL '900000000000000000000000000000000000.00'),
                            (3, DECIMAL '15.00', DECIMAL '900000000000000000000000000000000000.00'),
                            (4, DECIMAL '25.00', DECIMAL '450000000000000000000000000000000015.00'),
                            (5, DECIMAL '30.00', DECIMAL '30.00')
                        """);
    }

    @Test
    public void testTransientIntervalDayToSecondSumOverflow()
    {
        // Window sum(interval day to second) uses a 128-bit microsecond running total checked at output across all frames,
        // whereas grouped sum(interval day to second) checks 64-bit overflow on every addition.
        assertThat(assertions.query(
                """
                SELECT
                    r,
                    sum(v) OVER (),
                    sum(v) OVER (ORDER BY k),
                    sum(v) OVER (ORDER BY r ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING),
                    sum(v) OVER (ORDER BY r ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW)
                FROM (VALUES
                    (1, 1, INTERVAL '60000000' DAY(8)),
                    (2, 2, INTERVAL '60000000' DAY(8)),
                    (3, 2, -INTERVAL '60000000' DAY(8))) t(r, k, v)
                """))
                .matches(
                        """
                        VALUES
                            (1, CAST(INTERVAL '60000000' DAY(9) AS INTERVAL DAY(9) TO SECOND(0)), CAST(INTERVAL '60000000' DAY(9) AS INTERVAL DAY(9) TO SECOND(0)), CAST(INTERVAL '60000000' DAY(9) AS INTERVAL DAY(9) TO SECOND(0)), CAST(INTERVAL '60000000' DAY(9) AS INTERVAL DAY(9) TO SECOND(0))),
                            (2, CAST(INTERVAL '60000000' DAY(9) AS INTERVAL DAY(9) TO SECOND(0)), CAST(INTERVAL '60000000' DAY(9) AS INTERVAL DAY(9) TO SECOND(0)), CAST(INTERVAL '60000000' DAY(9) AS INTERVAL DAY(9) TO SECOND(0)), CAST(INTERVAL '0' DAY(9) AS INTERVAL DAY(9) TO SECOND(0))),
                            (3, CAST(INTERVAL '60000000' DAY(9) AS INTERVAL DAY(9) TO SECOND(0)), CAST(INTERVAL '60000000' DAY(9) AS INTERVAL DAY(9) TO SECOND(0)), CAST(INTERVAL '60000000' DAY(9) AS INTERVAL DAY(9) TO SECOND(0)), CAST(INTERVAL '60000000' DAY(9) AS INTERVAL DAY(9) TO SECOND(0)))
                        """);

        assertThat(assertions.query(
                """
                SELECT k, sum(v) OVER (ORDER BY k ROWS BETWEEN s PRECEDING AND CURRENT ROW)
                FROM (VALUES
                    (1, INTERVAL '60000000' DAY(9), 0),
                    (2, INTERVAL '-60000000' DAY(9), 0),
                    (3, INTERVAL '60000000' DAY(9), 0),
                    (4, INTERVAL '0' DAY(9), 3)) t(k, v, s)
                """))
                .matches(
                        """
                        VALUES
                            (1, CAST(INTERVAL '60000000' DAY(9) AS INTERVAL DAY(9) TO SECOND(0))),
                            (2, CAST(INTERVAL '-60000000' DAY(9) AS INTERVAL DAY(9) TO SECOND(0))),
                            (3, CAST(INTERVAL '60000000' DAY(9) AS INTERVAL DAY(9) TO SECOND(0))),
                            (4, CAST(INTERVAL '60000000' DAY(9) AS INTERVAL DAY(9) TO SECOND(0)))
                        """);

        assertThat(assertions.query(
                """
                SELECT *
                FROM (VALUES (1, INTERVAL '60000000' DAY(8)), (2, INTERVAL '60000000' DAY(8)), (3, -INTERVAL '60000000' DAY(8))) t(k, v)
                MATCH_RECOGNIZE (
                    ORDER BY k
                    MEASURES FINAL sum(v) AS total
                    ONE ROW PER MATCH
                    PATTERN (A+)
                    DEFINE A AS true)
                """))
                .matches("VALUES CAST(INTERVAL '60000000' DAY(9) AS INTERVAL DAY(9) TO SECOND(0))");

        assertThat(assertions.query(
                """
                SELECT sum(v) OVER ()
                FROM (VALUES INTERVAL '60000000' DAY(8), INTERVAL '60000000' DAY(8)) t(v)
                """))
                .failure().hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE).hasMessage("Interval day to second sum overflow");

        assertThat(assertions.query(
                """
                SELECT sum(v)
                FROM (VALUES
                    INTERVAL '60000000' DAY(8),
                    INTERVAL '60000000' DAY(8),
                    -INTERVAL '60000000' DAY(8)) t(v)
                """))
                .failure().hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE);
    }

    @Test
    public void testNullsWithFrameExclusions()
    {
        assertThat(assertions.query(
                """
                SELECT
                    r,
                    count(v) OVER w_group,
                    any_value(v) OVER w_group,
                    sum(v) OVER w_group,
                    avg(v) OVER w_group,
                    count(v) OVER w_row,
                    any_value(v) OVER w_row,
                    sum(v) OVER w_row,
                    avg(v) OVER w_row,
                    count(v) OVER w_ties,
                    any_value(v) OVER w_ties,
                    sum(v) OVER w_ties,
                    avg(v) OVER w_ties
                FROM (VALUES
                    (1, 1, CAST(NULL AS bigint)),
                    (2, 1, BIGINT '5'),
                    (3, 2, NULL),
                    (4, 2, NULL),
                    (5, 3, NULL)) t(r, k, v)
                WINDOW
                    w_group AS (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE GROUP),
                    w_row AS (ORDER BY k, r ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW),
                    w_ties AS (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES)
                """))
                .matches(
                        """
                        VALUES
                            (1, BIGINT '0', CAST(NULL AS bigint), CAST(NULL AS bigint), CAST(NULL AS double), BIGINT '1', BIGINT '5', BIGINT '5', DOUBLE '5.0', BIGINT '0', CAST(NULL AS bigint), CAST(NULL AS bigint), CAST(NULL AS double)),
                            (2, BIGINT '0', NULL, NULL, NULL, BIGINT '0', NULL, NULL, NULL, BIGINT '1', BIGINT '5', BIGINT '5', DOUBLE '5.0'),
                            (3, BIGINT '1', BIGINT '5', BIGINT '5', DOUBLE '5.0', BIGINT '1', BIGINT '5', BIGINT '5', DOUBLE '5.0', BIGINT '1', BIGINT '5', BIGINT '5', DOUBLE '5.0'),
                            (4, BIGINT '1', BIGINT '5', BIGINT '5', DOUBLE '5.0', BIGINT '1', BIGINT '5', BIGINT '5', DOUBLE '5.0', BIGINT '1', BIGINT '5', BIGINT '5', DOUBLE '5.0'),
                            (5, BIGINT '1', BIGINT '5', BIGINT '5', DOUBLE '5.0', BIGINT '1', BIGINT '5', BIGINT '5', DOUBLE '5.0', BIGINT '1', BIGINT '5', BIGINT '5', DOUBLE '5.0')
                        """);
    }

    @Test
    public void testRandomizedExactWindowAggregatesMatchFreshEvaluation()
    {
        Random random = new Random(20261231L);
        int rows = 48;
        List<String> tuples = new ArrayList<>(rows);
        int peerKey = 1;
        for (int r = 1; r <= rows; r++) {
            if (r > 1 && random.nextInt(3) != 0) {
                peerKey++;
            }
            String bigintLiteral = random.nextInt(4) == 0 ? "CAST(NULL AS bigint)" : "BIGINT '" + (random.nextInt(2_001) - 1_000) + "'";
            String decimalLiteral = random.nextInt(4) == 0 ? "CAST(NULL AS decimal(22, 2))" : "DECIMAL '" + (random.nextInt(200_001) - 100_000) + ".25'";
            String ymLiteral = random.nextInt(4) == 0 ? "CAST(NULL AS interval year to month)" : "INTERVAL '" + (random.nextInt(201) - 100) + "' MONTH";
            String dsLiteral = random.nextInt(4) == 0 ? "CAST(NULL AS interval day to second)" : "INTERVAL '" + (random.nextInt(20_001) - 10_000) + "' SECOND";
            int preceding = random.nextInt(12);
            int following = random.nextInt(12);
            tuples.add("(%d, %d, %s, %s, %s, %s, %d, %d)".formatted(r, peerKey, bigintLiteral, decimalLiteral, ymLiteral, dsLiteral, preceding, following));
        }
        String valuesClause = join(",\n", tuples);

        for (String exclusion : List.of("EXCLUDE NO OTHERS", "EXCLUDE CURRENT ROW", "EXCLUDE GROUP", "EXCLUDE TIES")) {
            String notExcluded = switch (exclusion) {
                case "EXCLUDE NO OTHERS" -> "true";
                case "EXCLUDE CURRENT ROW" -> "t2.r <> t1.r";
                case "EXCLUDE GROUP" -> "t2.k <> t1.k";
                case "EXCLUDE TIES" -> "(t2.k <> t1.k OR t2.r = t1.r)";
                default -> throw new IllegalStateException(exclusion);
            };
            // Consecutive peer keys let the join compute GROUPS bounds without using a window function.
            boolean usePeerGroups = exclusion.equals("EXCLUDE GROUP") || exclusion.equals("EXCLUDE TIES");
            String frame = usePeerGroups
                    ? "ORDER BY k GROUPS BETWEEN 2 PRECEDING AND 2 FOLLOWING"
                    : "ORDER BY r ROWS BETWEEN d PRECEDING AND f FOLLOWING";
            String inFrame = usePeerGroups
                    ? "t2.k BETWEEN t1.k - 2 AND t1.k + 2"
                    : "t2.r BETWEEN t1.r - t1.d AND t1.r + t1.f";

            String windowQuery =
                    """
                    WITH data(r, k, b, dec, ym, ds, d, f) AS (VALUES %s)
                    SELECT
                        r,
                        count(*) OVER w,
                        count(b) OVER w,
                        sum(b) OVER w,
                        CAST(avg(b) OVER w AS varchar),
                        sum(dec) OVER w,
                        avg(dec) OVER w,
                        sum(ym) OVER w,
                        avg(ym) OVER w,
                        sum(ds) OVER w,
                        avg(ds) OVER w
                    FROM data
                    WINDOW w AS (%s %s)
                    """.formatted(valuesClause, frame, exclusion);

            // Preserve empty frames with a left join and count only matched rows.
            String freshQuery =
                    """
                    WITH data(r, k, b, dec, ym, ds, d, f) AS (VALUES %s)
                    SELECT
                        t1.r,
                        count(t2.r),
                        count(t2.b),
                        sum(t2.b),
                        CAST(avg(t2.b) AS varchar),
                        sum(t2.dec),
                        avg(t2.dec),
                        sum(t2.ym),
                        avg(t2.ym),
                        sum(t2.ds),
                        avg(t2.ds)
                    FROM data t1 LEFT JOIN data t2 ON %s AND %s
                    GROUP BY t1.r
                    """.formatted(valuesClause, inFrame, notExcluded);

            assertThat(assertions.query(windowQuery)).matches(freshQuery);
        }
    }

    @Test
    public void testSlidingIntervalSumAndAverage()
    {
        // 3-row sliding frame (2 PRECEDING) exercises removeInput on year-month and day-time interval sum and avg
        assertThat(assertions.query(
                """
                SELECT
                    k,
                    sum(ym) OVER w,
                    avg(ym) OVER w,
                    sum(ds) OVER w,
                    avg(ds) OVER w
                FROM (VALUES
                    (1, INTERVAL '1' YEAR, INTERVAL '1.600' SECOND),
                    (2, INTERVAL '3' YEAR, INTERVAL '2.600' SECOND),
                    (3, INTERVAL '5' YEAR, INTERVAL '4.800' SECOND),
                    (4, INTERVAL '7' YEAR, INTERVAL '6.400' SECOND),
                    (5, NULL, NULL)) t(k, ym, ds)
                WINDOW w AS (ORDER BY k ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
                """))
                .matches(
                        """
                        VALUES
                            (1, CAST(INTERVAL '1' YEAR AS INTERVAL YEAR(9) TO MONTH), CAST(INTERVAL '1' YEAR AS INTERVAL YEAR(9) TO MONTH), CAST(INTERVAL '1.600' SECOND AS INTERVAL DAY(9) TO SECOND(3)), CAST(INTERVAL '1.600' SECOND AS INTERVAL DAY(9) TO SECOND(3))),
                            (2, CAST(INTERVAL '4' YEAR AS INTERVAL YEAR(9) TO MONTH), CAST(INTERVAL '2' YEAR AS INTERVAL YEAR(9) TO MONTH), CAST(INTERVAL '4.200' SECOND AS INTERVAL DAY(9) TO SECOND(3)), CAST(INTERVAL '2.100' SECOND AS INTERVAL DAY(9) TO SECOND(3))),
                            (3, CAST(INTERVAL '9' YEAR AS INTERVAL YEAR(9) TO MONTH), CAST(INTERVAL '3' YEAR AS INTERVAL YEAR(9) TO MONTH), CAST(INTERVAL '9.000' SECOND AS INTERVAL DAY(9) TO SECOND(3)), CAST(INTERVAL '3.000' SECOND AS INTERVAL DAY(9) TO SECOND(3))),
                            (4, CAST(INTERVAL '15' YEAR AS INTERVAL YEAR(9) TO MONTH), CAST(INTERVAL '5' YEAR AS INTERVAL YEAR(9) TO MONTH), CAST(INTERVAL '13.800' SECOND AS INTERVAL DAY(9) TO SECOND(3)), CAST(INTERVAL '4.600' SECOND AS INTERVAL DAY(9) TO SECOND(3))),
                            (5, CAST(INTERVAL '12' YEAR AS INTERVAL YEAR(9) TO MONTH), CAST(INTERVAL '6' YEAR AS INTERVAL YEAR(9) TO MONTH), CAST(INTERVAL '11.200' SECOND AS INTERVAL DAY(9) TO SECOND(3)), CAST(INTERVAL '5.600' SECOND AS INTERVAL DAY(9) TO SECOND(3)))
                        """);
    }
}
