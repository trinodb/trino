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
import com.google.common.collect.ImmutableMap;
import io.trino.spi.connector.SortOrder;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.v2.cascades.InputGroup;
import io.trino.sql.planner.v2.cascades.operator.LogicalLimit;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Unordered;
import org.junit.jupiter.api.Test;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.v2.cascades.LogicalPlan.plan;
import static org.assertj.core.api.Assertions.assertThat;

class TestSplitLimit
{
    private static final Symbol SYMBOL = new Symbol(BIGINT, "symbol");

    @Test
    void testAddsPartialStep()
    {
        CascadesRuleTester tester = new CascadesRuleTester();
        InputGroup input = tester.input(SYMBOL);
        assertThat(tester.apply(new SplitLimit(), limit(false, new Unordered()), input))
                .containsExactly(plan(limit(false, new Unordered()), plan(limit(true, new Unordered()), input)));
        assertThat(tester.apply(new SplitLimit(), limit(true, new Unordered()), input)).isEmpty();
    }

    @Test
    void testSortedInput()
    {
        CascadesRuleTester tester = new CascadesRuleTester();
        InputGroup input = tester.input(SYMBOL);
        OrderingSpec ordering = OrderingSpec.from(new OrderingScheme(ImmutableList.of(SYMBOL), ImmutableMap.of(SYMBOL, SortOrder.ASC_NULLS_FIRST)), tester.symbols());
        assertThat(tester.apply(new SplitLimit(), limit(false, ordering), input)).isEmpty();
    }

    private static LogicalLimit limit(boolean partial, OrderingSpec inputOrdering)
    {
        return new LogicalLimit(10, partial, inputOrdering);
    }
}
