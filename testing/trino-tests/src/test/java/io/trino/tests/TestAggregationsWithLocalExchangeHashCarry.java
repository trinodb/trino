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
package io.trino.tests;

import io.trino.testing.AbstractTestAggregations;
import io.trino.testing.QueryRunner;
import io.trino.tests.tpch.TpchQueryRunner;
import org.junit.jupiter.api.Test;

public class TestAggregationsWithLocalExchangeHashCarry
        extends AbstractTestAggregations
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return TpchQueryRunner.builder()
                .addExtraProperty("task.local-exchange-hash-carry.enabled", "true")
                .build();
    }

    @Test
    public void testWindowOverAggregationOnKeySubset()
    {
        // the window and the aggregation can share an exchange partitioned on a subset of the grouping keys
        assertQuery(
                """
                SELECT orderstatus, orderpriority, row_number() OVER (PARTITION BY orderstatus ORDER BY orderpriority)
                FROM (SELECT orderstatus, orderpriority FROM orders GROUP BY orderstatus, orderpriority)
                """);
    }
}
