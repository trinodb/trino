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

public class TestLag
{
    @Test
    public void testNullOffset()
    {
        try (QueryAssertions assertions = new QueryAssertions()) {
            assertThat(assertions.query(
                    """
                    SELECT lag(v, null) OVER (ORDER BY k)
                    FROM (VALUES (1, 10), (2, 20)) t(k, v)
                    """))
                    .failure().hasMessageMatching("Offset must not be null");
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
                    SELECT p, k, lag(v, 2, -1) IGNORE NULLS OVER (PARTITION BY p ORDER BY k)
                    FROM (VALUES
                        (1, 1, 10), (1, 2, null), (1, 3, null), (1, 4, 40), (1, 5, null), (1, 6, 60), (1, 7, null), (1, 8, 80),
                        (2, 1, null), (2, 2, null), (2, 3, null), (2, 4, 40), (2, 5, 50), (2, 6, null)) t(p, k, v)
                    """))
                    .matches(
                            """
                            VALUES
                                (1, 1, -1), (1, 2, -1), (1, 3, -1), (1, 4, -1), (1, 5, 10), (1, 6, 10), (1, 7, 40), (1, 8, 40),
                                (2, 1, -1), (2, 2, -1), (2, 3, -1), (2, 4, -1), (2, 5, -1), (2, 6, 40)
                            """);
        }
    }

    @Test
    public void testIgnoreNullsWithChangingOffset()
    {
        try (QueryAssertions assertions = new QueryAssertions()) {
            assertThat(assertions.query(
                    """
                    SELECT k, lag(v, o, -1) IGNORE NULLS OVER (ORDER BY k)
                    FROM (VALUES (1, 10, 2), (2, 20, 0), (3, null, 2), (4, 40, 2), (5, null, 3), (6, 60, 0), (7, null, 1), (8, 80, 2)) t(k, v, o)
                    """))
                    .matches("VALUES (1, -1), (2, 20), (3, 10), (4, 10), (5, 10), (6, 60), (7, 60), (8, 40)");
        }
    }
}
