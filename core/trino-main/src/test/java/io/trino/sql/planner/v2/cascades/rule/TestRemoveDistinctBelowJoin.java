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

import com.google.common.collect.ImmutableMap;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.v2.cascades.InputGroup;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalProject;
import org.junit.jupiter.api.Test;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.LEFT_ANTI;
import static io.trino.sql.planner.plan.JoinType.LEFT_MARK;
import static io.trino.sql.planner.plan.JoinType.LEFT_SEMI;
import static io.trino.sql.planner.v2.cascades.LogicalPlan.plan;
import static org.assertj.core.api.Assertions.assertThat;

class TestRemoveDistinctBelowJoin
{
    private static final RemoveDistinctBelowJoin RULE = new RemoveDistinctBelowJoin();
    private static final Symbol ORDER = new Symbol(BIGINT, "order");
    private static final Symbol RETURNED_ORDER = new Symbol(BIGINT, "returned_order");
    private static final Symbol RETURNED_ITEM = new Symbol(BIGINT, "returned_item");
    private static final Symbol HAS_RETURN = new Symbol(BOOLEAN, "has_return");

    private final CascadesRuleTester tester = new CascadesRuleTester();
    private final InputGroup orders = tester.input(ORDER);
    private final InputGroup returns = tester.input(RETURNED_ORDER, RETURNED_ITEM);
    private final InputGroup returnedOrders = tester.input(distinct(RETURNED_ORDER), returns);

    @Test
    void testInnerJoinBecomesSemiJoin()
    {
        assertThat(tester.apply(RULE, join(INNER, ORDER), orders, returnedOrders))
                .containsExactly(plan(join(LEFT_SEMI, ORDER), orders, returns));
    }

    @Test
    void testSemiAndAntiJoin()
    {
        InputGroup returnedItems = tester.input(distinct(RETURNED_ORDER, RETURNED_ITEM), returns);
        for (JoinType type : new JoinType[] {LEFT_SEMI, LEFT_ANTI}) {
            assertThat(tester.apply(RULE, join(type, ORDER), orders, returnedItems))
                    .containsExactly(plan(join(type, ORDER), orders, returns));
        }
    }

    @Test
    void testDuplicatesInResult()
    {
        // An order has a row for each of its items
        InputGroup returnedItems = tester.input(distinct(RETURNED_ORDER, RETURNED_ITEM), returns);
        assertThat(tester.apply(RULE, join(INNER, ORDER), orders, returnedItems)).isEmpty();
        assertThat(tester.apply(RULE, join(LEFT, ORDER), orders, returnedOrders)).isEmpty();
    }

    @Test
    void testOuterJoinThatMarksMatchesBecomesMarkJoin()
    {
        // As for: SELECT order, EXISTS (SELECT * FROM returns WHERE returned_order = order) FROM orders
        LogicalProject marker = new LogicalProject(Assignments.builder()
                .put(HAS_RETURN, TRUE)
                .putIdentity(RETURNED_ORDER)
                .build());
        InputGroup markedOrders = tester.input(marker, returnedOrders);
        assertThat(tester.apply(RULE, join(LEFT, ORDER, HAS_RETURN), orders, markedOrders))
                .containsExactly(plan(join(LEFT_MARK, ORDER, HAS_RETURN), orders, plan(marker, returns)));

        // A mark join does not need the distinct step to leave one match for each order
        InputGroup markedItems = tester.input(marker, tester.input(distinct(RETURNED_ORDER, RETURNED_ITEM), returns));
        assertThat(tester.apply(RULE, join(LEFT, ORDER, HAS_RETURN), orders, markedItems)).isEmpty();
        assertThat(tester.apply(RULE, join(LEFT_MARK, ORDER, HAS_RETURN), orders, markedItems))
                .containsExactly(plan(join(LEFT_MARK, ORDER, HAS_RETURN), orders, plan(marker, returns)));

        // Each match could give another value of a column that the join outputs
        assertThat(tester.apply(RULE, join(LEFT, ORDER, RETURNED_ORDER), orders, markedOrders)).isEmpty();
        assertThat(tester.apply(RULE, join(LEFT_MARK, ORDER, HAS_RETURN), orders, tester.input(new LogicalProject(Assignments.builder()
                .put(HAS_RETURN, comparison(LESS_THAN, RETURNED_ORDER.toSymbolReference(), new Constant(BIGINT, 10L)))
                .putIdentity(RETURNED_ORDER)
                .build()), returnedOrders))).isEmpty();
    }

    @Test
    void testUsedColumns()
    {
        assertThat(tester.apply(RULE, join(INNER, ORDER, RETURNED_ORDER), orders, returnedOrders)).isEmpty();
    }

    @Test
    void testRandomJoinCondition()
    {
        // An order has one chance for each row that it is compared with
        Expression random = comparison(LESS_THAN, new TestingFunctionResolution().functionCallBuilder("random").build(), new Constant(DOUBLE, 0.5));
        for (JoinType type : new JoinType[] {INNER, LEFT_SEMI, LEFT_ANTI, LEFT_MARK}) {
            assertThat(tester.apply(RULE, join(type, random), orders, returnedOrders)).isEmpty();
        }
    }

    @Test
    void testFilterDistinguishesEqualValues()
    {
        // The filter can keep 0.0 and drop -0.0, which are one value for the distinct step
        Symbol amount = new Symbol(DOUBLE, "amount");
        Symbol returnedAmount = new Symbol(DOUBLE, "returned_amount");
        InputGroup payments = tester.input(ORDER, amount);
        InputGroup refunds = tester.input(RETURNED_ORDER, returnedAmount);
        InputGroup distinctRefunds = tester.input(distinct(RETURNED_ORDER, returnedAmount), refunds);
        for (JoinType type : new JoinType[] {LEFT_SEMI, LEFT_ANTI}) {
            LogicalJoin filterOnRefund = join(type, comparison(LESS_THAN, amount.toSymbolReference(), returnedAmount.toSymbolReference()));
            assertThat(tester.apply(RULE, filterOnRefund, payments, distinctRefunds)).isEmpty();
            LogicalJoin filterOnPayment = join(type, comparison(LESS_THAN, amount.toSymbolReference(), new Constant(DOUBLE, 1.0)));
            assertThat(tester.apply(RULE, filterOnPayment, payments, distinctRefunds))
                    .containsExactly(plan(filterOnPayment, payments, refunds));
        }
    }

    private LogicalJoin join(JoinType type, Expression filter)
    {
        return tester.join(type, ORDER, RETURNED_ORDER).filter(filter).output(ORDER).build();
    }

    private LogicalAggregation distinct(Symbol... keys)
    {
        return LogicalAggregation.groupBy(SINGLE, tester.ids(keys), ImmutableMap.of());
    }

    private LogicalJoin join(JoinType type, Symbol... outputSymbols)
    {
        return tester.join(type, ORDER, RETURNED_ORDER).output(outputSymbols).build();
    }
}
