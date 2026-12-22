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
        }
    }
}
