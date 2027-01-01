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

import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.v2.cascades.InputGroup;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import org.junit.jupiter.api.Test;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.LEFT_ANTI;
import static io.trino.sql.planner.plan.JoinType.LEFT_SEMI;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.plan.JoinType.RIGHT_ANTI;
import static io.trino.sql.planner.plan.JoinType.RIGHT_SEMI;
import static io.trino.sql.planner.v2.cascades.LogicalPlan.plan;
import static org.assertj.core.api.Assertions.assertThat;

class TestCommuteJoin
{
    private static final Symbol ORDER = new Symbol(BIGINT, "order");
    private static final Symbol ORDER_DATE = new Symbol(BIGINT, "order_date");
    private static final Symbol RETURNED_ORDER = new Symbol(BIGINT, "returned_order");
    private static final Symbol RETURN_DATE = new Symbol(BIGINT, "return_date");

    @Test
    void testInputsAndTypeAreSwapped()
    {
        assertCommutesTo(INNER, INNER);
        assertCommutesTo(LEFT, RIGHT);
        assertCommutesTo(RIGHT, LEFT);
        assertCommutesTo(FULL, FULL);
        assertCommutesTo(LEFT_SEMI, RIGHT_SEMI);
        assertCommutesTo(LEFT_ANTI, RIGHT_ANTI);
    }

    private static void assertCommutesTo(JoinType type, JoinType commutedType)
    {
        CascadesRuleTester tester = new CascadesRuleTester();
        InputGroup orders = tester.input(ORDER, ORDER_DATE);
        InputGroup returns = tester.input(RETURNED_ORDER, RETURN_DATE);
        Expression returnedLater = comparison(LESS_THAN, ORDER_DATE.toSymbolReference(), RETURN_DATE.toSymbolReference());
        LogicalJoin join = tester.join(type, ORDER, RETURNED_ORDER).filter(returnedLater).output(ORDER_DATE).build();
        LogicalJoin commutedJoin = tester.join(commutedType, RETURNED_ORDER, ORDER).filter(returnedLater).output(ORDER_DATE).build();
        assertThat(tester.apply(new CommuteJoin(), join, orders, returns))
                .containsExactly(plan(commutedJoin, returns, orders));
    }
}
