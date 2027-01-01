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
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.v2.cascades.InputGroup;
import io.trino.sql.planner.v2.cascades.LogicalPlan;
import io.trino.sql.planner.v2.cascades.operator.LogicalFilter;
import io.trino.sql.planner.v2.cascades.operator.LogicalMarkIn;
import io.trino.sql.planner.v2.cascades.operator.LogicalProject;
import io.trino.sql.planner.v2.cascades.property.RowConstraints;
import org.junit.jupiter.api.Test;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.plan.JoinType.LEFT_ANTI;
import static io.trino.sql.planner.v2.cascades.LogicalPlan.plan;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static org.assertj.core.api.Assertions.assertThat;

class TestReplaceNotInWithAntiJoin
{
    private static final ReplaceNotInWithAntiJoin RULE = new ReplaceNotInWithAntiJoin();
    private static final Symbol CUSTOMER = new Symbol(BIGINT, "customer");
    private static final Symbol BALANCE = new Symbol(BIGINT, "balance");
    private static final Symbol ORDER_CUSTOMER = new Symbol(BIGINT, "order_customer");
    private static final Symbol HAS_ORDER = new Symbol(BOOLEAN, "has_order");
    private static final Expression HAS_NO_ORDER = IrExpressions.not(new TestingFunctionResolution().getMetadata(), SQL_STANDARD, HAS_ORDER.toSymbolReference());

    private final CascadesRuleTester tester = new CascadesRuleTester();
    private final InputGroup customers = tester.input(1000, nonNull(CUSTOMER), CUSTOMER, BALANCE);
    private final InputGroup orders = tester.input(1000, nonNull(ORDER_CUSTOMER), ORDER_CUSTOMER);
    private final LogicalMarkIn markIn = new LogicalMarkIn(tester.symbols().id(CUSTOMER), tester.symbols().id(ORDER_CUSTOMER), tester.symbols().id(HAS_ORDER));

    @Test
    void testNotIn()
    {
        LogicalPlan antiJoin = plan(
                new LogicalProject(Assignments.builder()
                        .putIdentities(ImmutableList.of(CUSTOMER, BALANCE))
                        .put(HAS_ORDER, FALSE)
                        .build()),
                plan(
                        tester.join(LEFT_ANTI, CUSTOMER, ORDER_CUSTOMER).output(CUSTOMER, BALANCE).build(),
                        customers,
                        orders));
        InputGroup matches = tester.input(markIn, customers, orders);
        assertThat(tester.apply(RULE, new LogicalFilter(HAS_NO_ORDER), matches)).containsExactly(antiJoin);

        Expression lowBalance = comparison(LESS_THAN, BALANCE.toSymbolReference(), new Constant(BIGINT, 10L));
        assertThat(tester.apply(RULE, new LogicalFilter(and(lowBalance, HAS_NO_ORDER)), matches))
                .containsExactly(plan(new LogicalFilter(lowBalance), antiJoin));
    }

    @Test
    void testIn()
    {
        assertThat(tester.apply(RULE, new LogicalFilter(HAS_ORDER.toSymbolReference()), tester.input(markIn, customers, orders))).isEmpty();
    }

    @Test
    void testNulls()
    {
        assertThat(tester.apply(RULE, new LogicalFilter(HAS_NO_ORDER), tester.input(markIn, tester.input(CUSTOMER, BALANCE), orders))).isEmpty();
        assertThat(tester.apply(RULE, new LogicalFilter(HAS_NO_ORDER), tester.input(markIn, customers, tester.input(ORDER_CUSTOMER)))).isEmpty();
    }

    @Test
    void testTypes()
    {
        // A comparison of arrays with a null is null, and NaN is not equal to itself
        for (Type type : ImmutableList.of(new ArrayType(BIGINT), DOUBLE)) {
            Symbol value = new Symbol(type, "value_" + type.getBaseName());
            Symbol other = new Symbol(type, "other_" + type.getBaseName());
            LogicalMarkIn join = new LogicalMarkIn(tester.symbols().id(value), tester.symbols().id(other), tester.symbols().id(HAS_ORDER));
            assertThat(tester.apply(RULE, new LogicalFilter(HAS_NO_ORDER), tester.input(join, tester.input(1000, nonNull(value), value), tester.input(1000, nonNull(other), other)))).isEmpty();
        }
    }

    private RowConstraints nonNull(Symbol symbol)
    {
        return RowConstraints.none().withNonNull(tester.set(symbol));
    }
}
