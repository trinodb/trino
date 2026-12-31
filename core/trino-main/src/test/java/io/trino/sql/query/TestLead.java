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
import org.junit.jupiter.api.Test;

import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static org.assertj.core.api.Assertions.assertThat;

public class TestLead
{
    @Test
    public void testNullOffset()
    {
        try (QueryAssertions assertions = new QueryAssertions()) {
            assertThat(assertions.query(
                    """
                    SELECT lead(v, null) OVER (ORDER BY k)
                    FROM (VALUES (1, 10), (2, 20)) t(k, v)
                    """))
                    .failure()
                    .hasMessageMatching("Offset must not be null");

            assertThat(assertions.query(
                    """
                    SELECT lead(v, o, -1) IGNORE NULLS OVER (ORDER BY k)
                    FROM (VALUES (1, 10, 1), (2, 20, 2), (3, 30, CAST(NULL AS BIGINT))) t(k, v, o)
                    """))
                    .failure()
                    .hasMessageMatching("Offset must not be null");
        }
    }

    @Test
    public void testNegativeOffset()
    {
        try (QueryAssertions assertions = new QueryAssertions()) {
            assertThat(assertions.query(
                    """
                    SELECT lead(v, o) IGNORE NULLS OVER (ORDER BY k)
                    FROM (VALUES (1, 10, 1), (2, 20, 2), (3, 30, -1)) t(k, v, o)
                    """))
                    .failure()
                    .hasMessageMatching("Offset must be at least 0");
        }
    }

    @Test
    public void testIgnoreNulls()
    {
        try (QueryAssertions assertions = new QueryAssertions()) {
            // a single driver processes both partitions with the same function instance
            Session singleDriver = assertions.sessionBuilder()
                    .setSystemProperty(TASK_CONCURRENCY, "1")
                    .build();
            assertThat(assertions.query(
                    singleDriver,
                    """
                    SELECT p, k, lead(v, 2, -1) IGNORE NULLS OVER (PARTITION BY p ORDER BY k)
                    FROM (VALUES
                        (1, 1, 10), (1, 2, null), (1, 3, null), (1, 4, 40), (1, 5, null), (1, 6, 60), (1, 7, null), (1, 8, 80),
                        (2, 1, null), (2, 2, null), (2, 3, null), (2, 4, 40), (2, 5, 50), (2, 6, null)) t(p, k, v)
                    """))
                    .matches(
                            """
                            VALUES
                                (1, 1, 60), (1, 2, 60), (1, 3, 60), (1, 4, 80), (1, 5, 80), (1, 6, -1), (1, 7, -1), (1, 8, -1),
                                (2, 1, 50), (2, 2, 50), (2, 3, 50), (2, 4, -1), (2, 5, -1), (2, 6, -1)
                            """);
        }
    }

    @Test
    public void testIgnoreNullsWithChangingOffset()
    {
        try (QueryAssertions assertions = new QueryAssertions()) {
            assertThat(assertions.query(
                    """
                    SELECT k, lead(v, o, -1) IGNORE NULLS OVER (ORDER BY k)
                    FROM (VALUES (1, 10, 2), (2, 20, 0), (3, null, 2), (4, 40, 2), (5, null, 3), (6, 60, 0), (7, null, 1), (8, 80, 2)) t(k, v, o)
                    """))
                    .matches("VALUES (1, 40), (2, 20), (3, 60), (4, 80), (5, -1), (6, 60), (7, 80), (8, -1)");

            // a single driver processes all partitions with the same function instance
            Session singleDriver = assertions.sessionBuilder()
                    .setSystemProperty(TASK_CONCURRENCY, "1")
                    .build();
            assertThat(assertions.query(
                    singleDriver,
                    """
                    SELECT
                        p,
                        k,
                        lead(v, o, d) IGNORE NULLS OVER (PARTITION BY p ORDER BY k),
                        lead(v, o) IGNORE NULLS OVER (PARTITION BY p ORDER BY k),
                        lead(v, o, d) RESPECT NULLS OVER (PARTITION BY p ORDER BY k)
                    FROM (VALUES
                        -- Partition 1: mixed nulls, varying offsets including 0, Long.MAX_VALUE, null/non-null defaults
                        (1, 1, 10,   BIGINT '2',                   -1),
                        (1, 2, null, BIGINT '0',                   -2),
                        (1, 3, 30,   BIGINT '1',                   -3),
                        (1, 4, null, BIGINT '2',                   -4),
                        (1, 5, 50,   BIGINT '1',                   -5),
                        (1, 6, null, BIGINT '9223372036854775807', -6),
                        (1, 7, 70,   BIGINT '1',                   null),
                        (1, 8, null, BIGINT '0',                   -8),
                        -- Partition 2: second varying-offset partition with non-null values to verify reset clears index state
                        (2, 1, 11,   BIGINT '3',                   -11),
                        (2, 2, 22,   BIGINT '1',                   -12),
                        (2, 3, null, BIGINT '2',                   -13),
                        (2, 4, 44,   BIGINT '1',                   -14),
                        (2, 5, 55,   BIGINT '2',                   -15),
                        -- Partition 3: all-null partition with varying offsets
                        (3, 1, null, BIGINT '1',                   -20),
                        (3, 2, null, BIGINT '2',                   -21),
                        (3, 3, null, BIGINT '0',                   -22),
                        (3, 4, null, BIGINT '9223372036854775807', null),
                        -- Partition 4: single-row non-null partition
                        (4, 1, 99,   BIGINT '0',                   -99),
                        -- Partition 5: single-row null partition with offset 1
                        (5, 1, null, BIGINT '1',                   -100),
                        -- Partition 6: constant offset after varying-offset partitions
                        (6, 1, 100,  BIGINT '2',                   -1),
                        (6, 2, null, BIGINT '2',                   -1),
                        (6, 3, 300,  BIGINT '2',                   -1),
                        (6, 4, null, BIGINT '2',                   -1),
                        (6, 5, 500,  BIGINT '2',                   -1)
                    ) AS t(p, k, v, o, d)
                    """))
                    .matches(
                            """
                            VALUES
                                (1, 1, 50, 50, 30),
                                (1, 2, null, null, null),
                                (1, 3, 50, 50, null),
                                (1, 4, 70, 70, null),
                                (1, 5, 70, 70, null),
                                (1, 6, -6, null, -6),
                                (1, 7, null, null, null),
                                (1, 8, null, null, null),
                                (2, 1, 55, 55, 44),
                                (2, 2, 44, 44, null),
                                (2, 3, 55, 55, 55),
                                (2, 4, 55, 55, 55),
                                (2, 5, -15, null, -15),
                                (3, 1, -20, null, null),
                                (3, 2, -21, null, null),
                                (3, 3, null, null, null),
                                (3, 4, null, null, null),
                                (4, 1, 99, 99, 99),
                                (5, 1, -100, null, -100),
                                (6, 1, 500, 500, 300),
                                (6, 2, 500, 500, null),
                                (6, 3, -1, null, 500),
                                (6, 4, -1, null, -1),
                                (6, 5, -1, null, -1)
                            """);
        }
    }
}
