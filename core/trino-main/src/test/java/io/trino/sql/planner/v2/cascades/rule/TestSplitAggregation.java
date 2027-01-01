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
import io.trino.Session;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.v2.cascades.InputGroup;
import io.trino.sql.planner.v2.cascades.LogicalPlan.Operation;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.PREFER_PARTIAL_AGGREGATION;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static org.assertj.core.api.Assertions.assertThat;

class TestSplitAggregation
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final SplitAggregation RULE = new SplitAggregation(FUNCTIONS.getPlannerContext());
    private static final Symbol KEY = new Symbol(BIGINT, "key");
    private static final Symbol VALUE = new Symbol(BIGINT, "value");
    private static final Symbol SUM = new Symbol(BIGINT, "sum");

    @Test
    void testAddsPartialStep()
    {
        CascadesRuleTester tester = new CascadesRuleTester();
        InputGroup input = tester.input(KEY, VALUE);

        Operation finalStep = (Operation) getOnlyElement(tester.apply(RULE, aggregation(tester, SINGLE, sum(false), ImmutableSet.of()), input));
        Operation partialStep = (Operation) getOnlyElement(finalStep.inputs());

        assertThat(partialStep.inputs()).containsExactly(input);
        LogicalAggregation partialAggregation = (LogicalAggregation) partialStep.operator();
        LogicalAggregation finalAggregation = (LogicalAggregation) finalStep.operator();
        assertThat(partialAggregation.step()).isEqualTo(PARTIAL);
        assertThat(finalAggregation.step()).isEqualTo(FINAL);
        assertThat(finalAggregation.groupingKeys().toIntArray()).isEqualTo(partialAggregation.groupingKeys().toIntArray());
        // the final step returns the original symbol, and reads the one that the partial step returns
        assertThat(finalAggregation.aggregations()).containsOnlyKeys(SUM);
        Symbol intermediate = getOnlyElement(partialAggregation.aggregations().keySet());
        assertThat(finalAggregation.aggregations().get(SUM).getArguments()).containsExactly(intermediate.toSymbolReference());
        assertThat(partialAggregation.aggregations().get(intermediate).getArguments()).containsExactly(VALUE.toSymbolReference());
    }

    @Test
    void testSharedState()
    {
        CascadesRuleTester tester = new CascadesRuleTester();
        Symbol variance = new Symbol(DOUBLE, "variance");
        Symbol deviation = new Symbol(DOUBLE, "deviation");
        Map<Symbol, Aggregation> aggregations = ImmutableMap.of(variance, aggregation("variance", false), deviation, aggregation("stddev", false));

        Operation finalStep = (Operation) getOnlyElement(tester.apply(RULE, aggregation(tester, SINGLE, aggregations, ImmutableSet.of()), tester.input(KEY, VALUE)));
        LogicalAggregation finalAggregation = (LogicalAggregation) finalStep.operator();
        LogicalAggregation partialAggregation = (LogicalAggregation) ((Operation) getOnlyElement(finalStep.inputs())).operator();

        // The partial step computes and returns the state once
        Symbol state = getOnlyElement(partialAggregation.aggregations().keySet());
        assertThat(finalAggregation.aggregations()).containsOnlyKeys(variance, deviation);
        assertThat(finalAggregation.aggregations().values()).allSatisfy(aggregation -> assertThat(aggregation.getArguments()).containsExactly(state.toSymbolReference()));
    }

    @Test
    void testAggregationThatCannotBeSplit()
    {
        CascadesRuleTester tester = new CascadesRuleTester();
        InputGroup input = tester.input(KEY, VALUE);
        assertThat(tester.apply(RULE, aggregation(tester, PARTIAL, sum(false), ImmutableSet.of()), input)).isEmpty();
        assertThat(tester.apply(RULE, aggregation(tester, SINGLE, sum(true), ImmutableSet.of()), input)).isEmpty();
    }

    @Test
    void testDisabled()
    {
        CascadesRuleTester tester = new CascadesRuleTester(Session.builder(TEST_SESSION)
                .setSystemProperty(PREFER_PARTIAL_AGGREGATION, "false")
                .build());
        InputGroup input = tester.input(KEY, VALUE);
        assertThat(tester.apply(RULE, aggregation(tester, SINGLE, sum(false), ImmutableSet.of()), input)).isEmpty();
        // this one could otherwise only run on a single task
        assertThat(tester.apply(RULE, aggregation(tester, SINGLE, sum(false), ImmutableSet.of(1)), input)).hasSize(1);
    }

    private static LogicalAggregation aggregation(CascadesRuleTester tester, Step step, Map<Symbol, Aggregation> aggregations, Set<Integer> globalGroupingSets)
    {
        return new LogicalAggregation(step, tester.ids(KEY), aggregations, 1 + globalGroupingSets.size(), globalGroupingSets, OptionalInt.empty());
    }

    private static Map<Symbol, Aggregation> sum(boolean distinct)
    {
        return ImmutableMap.of(SUM, aggregation("sum", distinct));
    }

    private static Aggregation aggregation(String function, boolean distinct)
    {
        return new Aggregation(
                FUNCTIONS.resolveFunction(function, fromTypes(BIGINT)),
                ImmutableList.of(VALUE.toSymbolReference()),
                distinct,
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
    }
}
