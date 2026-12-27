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

import static io.trino.SystemSessionProperties.DISTINCT_AGGREGATIONS_STRATEGY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestReduceAgg
{
    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testInWindowFunction()
    {
        assertThat(assertions.query(
                "SELECT reduce_agg(value, 0, (a, b) -> a + b, (a, b) -> a + b) OVER () " +
                        "FROM (VALUES 1, 2, 3, 4) t(value)"))
                .matches("VALUES 10, 10, 10, 10");

        assertThat(assertions.query(
                "SELECT k, reduce_agg(value, 0, (a, b) -> a + b, (a, b) -> a + b) OVER (PARTITION BY k) " +
                        "FROM (VALUES ('a', 1), ('a', 2), ('b', 3), ('b', 4)) t(k, value)"))
                .matches("VALUES ('a', 3), ('a', 3), ('b', 7), ('b', 7)");
    }

    @Test
    public void testWithDistinctAggregation()
    {
        Session session = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .build();
        assertThat(assertions.query(session,
                "SELECT reduce_agg(value, 0, (a, b) -> a + b, (a, b) -> a + b), count(DISTINCT k) " +
                        "FROM (VALUES ('a', 1), ('a', 2), ('b', 3), ('b', 4)) t(k, value)"))
                .matches("VALUES (10, BIGINT '2')");
    }
}
