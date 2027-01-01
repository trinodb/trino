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
import com.google.common.collect.ImmutableSet;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.v2.cascades.InputGroup;
import io.trino.sql.planner.v2.cascades.LogicalPlan.Operation;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalGroupId;
import org.junit.jupiter.api.Test;

import java.util.OptionalInt;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.v2.cascades.LogicalPlan.plan;
import static io.trino.sql.planner.v2.cascades.rule.CascadesRuleTester.sum;
import static org.assertj.core.api.Assertions.assertThat;

class TestPushPartialAggregationThroughGroupId
{
    private static final Symbol YEAR = new Symbol(BIGINT, "year");
    private static final Symbol MONTH = new Symbol(BIGINT, "month");
    private static final Symbol YEAR_OR_NULL = new Symbol(BIGINT, "year_or_null");
    private static final Symbol MONTH_OR_NULL = new Symbol(BIGINT, "month_or_null");
    private static final Symbol GROUP_ID = new Symbol(BIGINT, "group_id");
    private static final Symbol CUSTOMER = new Symbol(BIGINT, "customer");
    private static final Symbol AMOUNT = new Symbol(BIGINT, "amount");
    private static final Symbol TOTAL = new Symbol(BIGINT, "total");

    private final CascadesRuleTester tester = new CascadesRuleTester();
    private final InputGroup sales = tester.input(YEAR, MONTH, CUSTOMER, AMOUNT);

    @Test
    void testAggregatesBeforeRowsAreCopied()
    {
        LogicalAggregation rollup = rollup(AMOUNT);

        Operation plan = (Operation) getOnlyElement(tester.apply(new PushPartialAggregationThroughGroupId(), rollup, tester.input(copyRows(CUSTOMER, AMOUNT), sales)));

        assertThat(plan.operator()).isEqualTo(rollup.intermediateStep());
        Operation copy = (Operation) getOnlyElement(plan.inputs());
        assertThat(copy.operator()).isEqualTo(copyRows(CUSTOMER, TOTAL));
        assertThat(copy.inputs()).containsExactly(plan(
                LogicalAggregation.groupBy(PARTIAL, tester.ids(YEAR, MONTH, CUSTOMER), sum(TOTAL, AMOUNT)),
                sales));
    }

    @Test
    void testAggregationOfGroupingColumn()
    {
        assertThat(tester.apply(new PushPartialAggregationThroughGroupId(), rollup(MONTH_OR_NULL), tester.input(copyRows(CUSTOMER, AMOUNT), sales))).isEmpty();
    }

    private LogicalAggregation rollup(Symbol argument)
    {
        return new LogicalAggregation(
                PARTIAL,
                tester.ids(YEAR_OR_NULL, MONTH_OR_NULL, GROUP_ID, CUSTOMER),
                sum(TOTAL, argument),
                1,
                ImmutableSet.of(),
                OptionalInt.empty());
    }

    private static LogicalGroupId copyRows(Symbol... aggregationArguments)
    {
        return new LogicalGroupId(
                ImmutableList.of(ImmutableList.of(YEAR_OR_NULL, MONTH_OR_NULL), ImmutableList.of(YEAR_OR_NULL), ImmutableList.of()),
                ImmutableMap.of(YEAR_OR_NULL, YEAR, MONTH_OR_NULL, MONTH),
                ImmutableList.copyOf(aggregationArguments),
                GROUP_ID);
    }
}
