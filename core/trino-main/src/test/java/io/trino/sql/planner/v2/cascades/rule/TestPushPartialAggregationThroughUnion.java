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
import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.v2.cascades.InputGroup;
import io.trino.sql.planner.v2.cascades.LogicalPlan.Operation;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalProject;
import io.trino.sql.planner.v2.cascades.operator.LogicalUnion;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.OptionalInt;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.v2.cascades.LogicalPlan.plan;
import static io.trino.sql.planner.v2.cascades.rule.CascadesRuleTester.sum;
import static org.assertj.core.api.Assertions.assertThat;

class TestPushPartialAggregationThroughUnion
{
    private static final PushPartialAggregationThroughUnion RULE = new PushPartialAggregationThroughUnion();
    private static final Symbol KEY = new Symbol(BIGINT, "key");
    private static final Symbol VALUE = new Symbol(BIGINT, "value");
    private static final Symbol TOTAL = new Symbol(BIGINT, "total");
    private static final Symbol STORE_KEY = new Symbol(BIGINT, "store_key");
    private static final Symbol STORE_VALUE = new Symbol(BIGINT, "store_value");
    private static final Symbol WEB_KEY = new Symbol(BIGINT, "web_key");
    private static final Symbol WEB_VALUE = new Symbol(BIGINT, "web_value");

    private final CascadesRuleTester tester = new CascadesRuleTester();
    private final InputGroup store = tester.input(STORE_KEY, STORE_VALUE);
    private final InputGroup web = tester.input(WEB_KEY, WEB_VALUE);
    private final InputGroup union = tester.input(
            new LogicalUnion(tester.ids(KEY, VALUE), ImmutableList.of(tester.ids(STORE_KEY, STORE_VALUE), tester.ids(WEB_KEY, WEB_VALUE)), false),
            store,
            web);

    @Test
    void testAggregatesEachInput()
    {
        Operation plan = (Operation) getOnlyElement(tester.apply(RULE, aggregation(sum(TOTAL, VALUE), KEY), union));

        Symbol storeTotal = getOnlyElement(((LogicalAggregation) ((Operation) plan.inputs().getFirst()).operator()).aggregations().keySet());
        Symbol webTotal = getOnlyElement(((LogicalAggregation) ((Operation) plan.inputs().getLast()).operator()).aggregations().keySet());
        assertThat(plan).isEqualTo(plan(
                new LogicalUnion(tester.ids(KEY, TOTAL), ImmutableList.of(tester.ids(STORE_KEY, storeTotal), tester.ids(WEB_KEY, webTotal)), false),
                plan(aggregation(sum(storeTotal, STORE_VALUE), STORE_KEY), store),
                plan(aggregation(sum(webTotal, WEB_VALUE), WEB_KEY), web)));
    }

    @Test
    void testComputesColumnsOfEachInput()
    {
        Symbol valueOrZero = new Symbol(BIGINT, "value_or_zero");
        InputGroup projection = tester.input(new LogicalProject(Assignments.of(KEY, KEY.toSymbolReference(), valueOrZero, orZero(VALUE))), union);

        Operation plan = (Operation) getOnlyElement(tester.apply(RULE, aggregation(sum(TOTAL, valueOrZero), KEY), projection));

        Operation storeProjection = (Operation) getOnlyElement(((Operation) plan.inputs().getFirst()).inputs());
        assertThat(((LogicalProject) storeProjection.operator()).assignments().expressions())
                .containsExactly(STORE_KEY.toSymbolReference(), orZero(STORE_VALUE));
        assertThat(storeProjection.inputs()).containsExactly(store);
    }

    @Test
    void testGlobalAggregation()
    {
        // Every input would return a row
        LogicalAggregation aggregation = new LogicalAggregation(PARTIAL, tester.ids(), sum(TOTAL, VALUE), 1, ImmutableSet.of(0), OptionalInt.empty());
        assertThat(tester.apply(RULE, aggregation, union)).isEmpty();
    }

    private LogicalAggregation aggregation(Map<Symbol, Aggregation> aggregations, Symbol key)
    {
        return LogicalAggregation.groupBy(PARTIAL, tester.ids(key), aggregations);
    }

    private static Expression orZero(Symbol symbol)
    {
        return new Coalesce(symbol.toSymbolReference(), new Constant(BIGINT, 0L));
    }
}
