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

import java.math.BigInteger;

import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static java.lang.String.format;
import static java.math.BigInteger.ONE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestWindowFrameRows
{
    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testOffsetTypes()
    {
        String expected = "VALUES " +
                "ARRAY[null, null, 1], " +
                "ARRAY[null, null, 1, 2], " +
                "ARRAY[null, 1, 2, 2], " +
                "ARRAY[1, 2, 2], " +
                "ARRAY[2, 2]";

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST ROWS BETWEEN TINYINT '1' PRECEDING AND TINYINT '2' FOLLOWING) " +
                "FROM (VALUES 2, 2, 1, null, null) t(a)"))
                .matches(expected);

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST ROWS BETWEEN SMALLINT '1' PRECEDING AND SMALLINT '2' FOLLOWING) " +
                "FROM (VALUES 2, 2, 1, null, null) t(a)"))
                .matches(expected);

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST ROWS BETWEEN INTEGER '1' PRECEDING AND INTEGER '2' FOLLOWING) " +
                "FROM (VALUES 2, 2, 1, null, null) t(a)"))
                .matches(expected);

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST ROWS BETWEEN BIGINT '1' PRECEDING AND BIGINT '2' FOLLOWING) " +
                "FROM (VALUES 2, 2, 1, null, null) t(a)"))
                .matches(expected);

        // short decimal
        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST ROWS BETWEEN DECIMAL '1' PRECEDING AND DECIMAL '2' FOLLOWING) " +
                "FROM (VALUES 2, 2, 1, null, null) t(a)"))
                .matches(expected);

        expected = "VALUES " +
                "ARRAY[null, null, 1, 2, 2], " +
                "ARRAY[null, null, 1, 2, 2], " +
                "ARRAY[null, 1, 2, 2], " +
                "ARRAY[1, 2, 2], " +
                "ARRAY[2, 2]";

        // short decimal: no integer overflow exception when frame offset exceeds integer
        assertThat(assertions.query(format(
                "SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST ROWS BETWEEN 1 PRECEDING AND DECIMAL '%d' FOLLOWING) " +
                        "FROM (VALUES 2, 2, 1, null, null) t(a)",
                1L + Integer.MAX_VALUE)))
                .matches(expected);

        // long decimal: value does not overflow long
        assertThat(assertions.query(format(
                "SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST ROWS BETWEEN 1 PRECEDING AND DECIMAL '%d' FOLLOWING) " +
                        "FROM (VALUES 2, 2, 1, null, null) t(a)",
                Long.MAX_VALUE)))
                .matches(expected);

        // long decimal: value overflows long so it is truncated to max long
        assertThat(assertions.query(format(
                "SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST ROWS BETWEEN 1 PRECEDING AND DECIMAL '%s' FOLLOWING) " +
                        "FROM (VALUES 2, 2, 1, null, null) t(a)",
                BigInteger.valueOf(Long.MAX_VALUE).add(ONE))))
                .matches(expected);

        assertThat(assertions.query("SELECT array_agg(a) OVER(ORDER BY a ASC NULLS FIRST ROWS BETWEEN 1 PRECEDING AND DECIMAL '999999999999999999999999999999' FOLLOWING) " +
                "FROM (VALUES 2, 2, 1, null, null) t(a)"))
                .matches(expected);
    }

    @Test
    public void testWideDecimalOffset()
    {
        assertThat(assertions.query(
                """
                SELECT array_agg(a) OVER (ORDER BY a ROWS BETWEEN CAST(1 AS decimal(38, 0)) PRECEDING AND CAST(1 AS decimal(20, 0)) FOLLOWING)
                FROM (VALUES 1, 2, 3, 4) t(a)
                """))
                .matches("VALUES ARRAY[1, 2], ARRAY[1, 2, 3], ARRAY[2, 3, 4], ARRAY[3, 4]");
    }

    @Test
    public void testNonConstantWideDecimalOffset()
    {
        assertThat(assertions.query(
                """
                SELECT array_agg(a) OVER (ORDER BY a ROWS BETWEEN x PRECEDING AND y FOLLOWING)
                FROM (VALUES
                    (1, DECIMAL '00000000000000000000000000000000000000', DECIMAL '00000000000000000001'),
                    (2, DECIMAL '99999999999999999999999999999999999999', DECIMAL '00000000000000000000'),
                    (3, DECIMAL '00000000000000000000000000000000000001', DECIMAL '99999999999999999999'),
                    (4, DECIMAL '00000000000000000000000000000000000002', DECIMAL '00000000000000000000')) t(a, x, y)
                """))
                .matches("VALUES ARRAY[1, 2], ARRAY[1, 2], ARRAY[2, 3, 4], ARRAY[2, 3, 4]");
    }

    @Test
    public void testEmptyFrame()
    {
        // PRECEDING to PRECEDING: both offsets before partition start
        assertThat(assertions.query("SELECT a, array_agg(a) OVER(ORDER BY a ROWS BETWEEN start_offset PRECEDING AND end_offset PRECEDING) " +
                "FROM (VALUES (1, 0, 0), (2, 5, 3)) t(a, start_offset, end_offset)"))
                .matches("VALUES (1, ARRAY[1]), (2, null)");

        // FOLLOWING to FOLLOWING: start offset past partition end
        assertThat(assertions.query("SELECT a, array_agg(a) OVER(ORDER BY a ROWS BETWEEN start_offset FOLLOWING AND end_offset FOLLOWING) " +
                "FROM (VALUES (1, 0, 0), (2, 3, 5)) t(a, start_offset, end_offset)"))
                .matches("VALUES (1, ARRAY[1]), (2, null)");

        // PRECEDING to PRECEDING: start after end, regular, start clamped, start equal to end
        assertThat(assertions.query("SELECT a, array_agg(a) OVER(ORDER BY a ROWS BETWEEN start_offset PRECEDING AND end_offset PRECEDING) " +
                "FROM (VALUES (1, 0, 1), (2, 1, 0), (3, 5, 2), (4, 2, 2)) t(a, start_offset, end_offset)"))
                .matches("VALUES (2, ARRAY[1, 2]), (1, null), (3, ARRAY[1]), (4, ARRAY[2])");

        // FOLLOWING to FOLLOWING: start after end, regular, end clamped
        assertThat(assertions.query("SELECT a, array_agg(a) OVER(ORDER BY a ROWS BETWEEN start_offset FOLLOWING AND end_offset FOLLOWING) " +
                "FROM (VALUES (1, 1, 0), (2, 0, 1), (3, 0, 10)) t(a, start_offset, end_offset)"))
                .matches("VALUES (2, ARRAY[2, 3]), (1, null), (3, ARRAY[3])");

        // UNBOUNDED PRECEDING to PRECEDING: offset before partition start, regular, offset equal to row position
        assertThat(assertions.query("SELECT a, array_agg(a) OVER(ORDER BY a ROWS BETWEEN UNBOUNDED PRECEDING AND end_offset PRECEDING) " +
                "FROM (VALUES (1, 5), (2, 0), (3, 2)) t(a, end_offset)"))
                .matches("VALUES (2, ARRAY[1, 2]), (1, null), (3, ARRAY[1])");

        // FOLLOWING to UNBOUNDED FOLLOWING: offset past partition end, regular, offset equal to remaining rows
        assertThat(assertions.query("SELECT a, array_agg(a) OVER(ORDER BY a ROWS BETWEEN start_offset FOLLOWING AND UNBOUNDED FOLLOWING) " +
                "FROM (VALUES (1, 5), (2, 0), (3, 0)) t(a, start_offset)"))
                .matches("VALUES (2, ARRAY[2, 3]), (1, null), (3, ARRAY[3])");

        // UNBOUNDED PRECEDING to PRECEDING: offsets read from the current partition, regardless of partition order
        assertThat(assertions.query("SELECT p, a, array_agg(a) OVER(PARTITION BY p ORDER BY a ROWS BETWEEN UNBOUNDED PRECEDING AND end_offset PRECEDING) " +
                "FROM (VALUES (1, 1, 1), (1, 2, 0), (2, 10, 0), (2, 20, 2), (2, 30, 0)) t(p, a, end_offset)"))
                .matches("VALUES (1, 2, ARRAY[1, 2]), (1, 1, null), (2, 10, ARRAY[10]), (2, 20, null), (2, 30, ARRAY[10, 20, 30])");

        // FOLLOWING to UNBOUNDED FOLLOWING: offsets read from the current partition, regardless of partition order
        assertThat(assertions.query("SELECT p, a, array_agg(a) OVER(PARTITION BY p ORDER BY a ROWS BETWEEN start_offset FOLLOWING AND UNBOUNDED FOLLOWING) " +
                "FROM (VALUES (1, 1, 2), (1, 2, 0), (2, 10, 0), (2, 20, 2), (2, 30, 0)) t(p, a, start_offset)"))
                .matches("VALUES (1, 2, ARRAY[2]), (1, 1, null), (2, 10, ARRAY[10, 20, 30]), (2, 20, null), (2, 30, ARRAY[30])");
    }

    @Test
    public void testSlidingMinMax()
    {
        assertThat(assertions.query("SELECT a, min(b) OVER(ORDER BY a ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), max(b) OVER(ORDER BY a ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) " +
                "FROM (VALUES (1, 5), (2, 3), (3, 4), (4, null), (5, null), (6, null), (7, 1), (8, 2)) t(a, b)"))
                .matches("VALUES (1, 3, 5), (2, 3, 5), (3, 3, 4), (4, 4, 4), (5, null, null), (6, 1, 1), (7, 1, 2), (8, 1, 2)");

        // NaN is the result only when the frame has no other value
        assertThat(assertions.query("SELECT a, min(b) OVER(ORDER BY a ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), max(b) OVER(ORDER BY a ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) " +
                "FROM (VALUES (1, 1e0), (2, nan()), (3, 2e0), (4, nan()), (5, nan()), (6, nan())) t(a, b)"))
                .matches("VALUES (1, 1e0, 1e0), (2, 1e0, 2e0), (3, 2e0, 2e0), (4, 2e0, 2e0), (5, nan(), nan()), (6, nan(), nan())");

        // null elements and fields are the last choice for both min and max
        assertThat(assertions.query("SELECT a, min(b) OVER w, max(b) OVER w, min(c) OVER w, max(c) OVER w " +
                "FROM (VALUES " +
                "    (1, ARRAY[1, null], ROW(1, null)), " +
                "    (2, ARRAY[1, 2], ROW(1, 2)), " +
                "    (3, ARRAY[null, 3], ROW(null, 3)), " +
                "    (4, ARRAY[1, null], ROW(1, null)), " +
                "    (5, null, null)) t(a, b, c) " +
                "WINDOW w AS (ORDER BY a ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)"))
                .matches("VALUES " +
                        "(1, ARRAY[1, 2], ARRAY[1, 2], ROW(1, 2), ROW(1, 2)), " +
                        "(2, ARRAY[1, 2], ARRAY[1, 2], ROW(1, 2), ROW(1, 2)), " +
                        "(3, ARRAY[1, 2], ARRAY[1, 2], ROW(1, 2), ROW(1, 2)), " +
                        "(4, ARRAY[1, null], ARRAY[1, null], ROW(1, null), ROW(1, null)), " +
                        "(5, ARRAY[1, null], ARRAY[1, null], ROW(1, null), ROW(1, null))");

        // A single driver processes both partitions, so the second one does not start at the first row of the index.
        // With GROUPS, the frames do not depend on the order of peers.
        Session singleDriver = assertions.sessionBuilder()
                .setSystemProperty(TASK_CONCURRENCY, "1")
                .build();
        assertThat(assertions.query(singleDriver, "SELECT b, " +
                "min(b) OVER (w GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING), " +
                "min(b) OVER (w GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW), " +
                "min(b) OVER (w GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE GROUP), " +
                "min(b) OVER (w GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES) " +
                "FROM (VALUES (1, 1, 7), (1, 2, 2), (2, 1, 5), (2, 2, 3), (2, 2, 1), (2, 3, 4), (2, 4, 6)) t(p, a, b) " +
                "WINDOW w AS (PARTITION BY p ORDER BY a)"))
                .matches("VALUES (7, 2, 2, 2, 2), (2, 2, 7, 7, 2), (5, 1, 1, 1, 1), (3, 1, 1, 4, 3), (1, 1, 3, 4, 1), (4, 1, 1, 1, 1), (6, 4, 4, 4, 4)");
    }

    @Test
    public void testWideFrame()
    {
        // 10 consecutive rows have the same key, and the first of them within the frame is selected
        assertThat(assertions.query(
                """
                SELECT count_if(sliding = greatest(a - 100, 1)), count_if(excluding = a + 1), count(*)
                FROM (
                    SELECT
                        a,
                        min_by(a, a / 10) OVER (ORDER BY a ROWS BETWEEN 100 PRECEDING AND 100 FOLLOWING) sliding,
                        min_by(a, a / 10) OVER (ORDER BY a ROWS BETWEEN CURRENT ROW AND 100 FOLLOWING EXCLUDE CURRENT ROW) excluding
                    FROM UNNEST(sequence(1, 1000)) t(a))
                """))
                .matches("VALUES (BIGINT '1000', BIGINT '999', BIGINT '1000')");
    }
}
