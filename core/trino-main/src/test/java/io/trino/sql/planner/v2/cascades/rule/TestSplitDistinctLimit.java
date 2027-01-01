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

import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.v2.cascades.InputGroup;
import io.trino.sql.planner.v2.cascades.operator.LogicalDistinctLimit;
import org.junit.jupiter.api.Test;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.v2.cascades.LogicalPlan.plan;
import static org.assertj.core.api.Assertions.assertThat;

class TestSplitDistinctLimit
{
    private static final Symbol CUSTOMER = new Symbol(BIGINT, "customer");

    private final CascadesRuleTester tester = new CascadesRuleTester();
    private final InputGroup orders = tester.input(CUSTOMER);

    @Test
    void testKeepsFewRowsOnEveryTask()
    {
        assertThat(tester.apply(new SplitDistinctLimit(), tenCustomers(false), orders))
                .containsExactly(plan(tenCustomers(false), plan(tenCustomers(true), orders)));
    }

    @Test
    void testPartialStep()
    {
        assertThat(tester.apply(new SplitDistinctLimit(), tenCustomers(true), orders)).isEmpty();
    }

    private LogicalDistinctLimit tenCustomers(boolean partial)
    {
        return new LogicalDistinctLimit(10, tester.ids(CUSTOMER), partial);
    }
}
