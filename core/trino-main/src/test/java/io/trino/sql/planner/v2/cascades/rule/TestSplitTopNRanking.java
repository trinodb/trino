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
package io.trino.sql.planner.v2.cascades.rule;

import com.google.common.collect.ImmutableList;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.v2.cascades.InputGroup;
import io.trino.sql.planner.v2.cascades.operator.LogicalTopNRanking;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.SortKey;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Sorted;
import org.junit.jupiter.api.Test;

import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.ROW_NUMBER;
import static io.trino.sql.planner.v2.cascades.LogicalPlan.plan;
import static org.assertj.core.api.Assertions.assertThat;

class TestSplitTopNRanking
{
    private static final Symbol CUSTOMER = new Symbol(BIGINT, "customer");
    private static final Symbol DATE = new Symbol(BIGINT, "date");
    private static final Symbol ROW_NUMBER_SYMBOL = new Symbol(BIGINT, "row_number");

    private final CascadesRuleTester tester = new CascadesRuleTester();
    private final InputGroup orders = tester.input(CUSTOMER, DATE);

    @Test
    void testDropsRowsOnEveryTask()
    {
        assertThat(tester.apply(new SplitTopNRanking(), firstOrders(false), orders))
                .containsExactly(plan(firstOrders(false), plan(firstOrders(true), orders)));
    }

    @Test
    void testPartialStep()
    {
        assertThat(tester.apply(new SplitTopNRanking(), firstOrders(true), orders)).isEmpty();
    }

    private LogicalTopNRanking firstOrders(boolean partial)
    {
        return new LogicalTopNRanking(
                tester.ids(CUSTOMER),
                new Sorted(ImmutableList.of(new SortKey(tester.symbols().id(DATE), ASC_NULLS_FIRST))),
                ROW_NUMBER,
                tester.symbols().id(ROW_NUMBER_SYMBOL),
                10,
                partial);
    }
}
