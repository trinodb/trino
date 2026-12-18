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
package io.trino.sql.planner.iterative.rule;

import com.google.common.collect.ImmutableList;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.AggregationNode;
import org.junit.jupiter.api.Test;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;

final class TestFoldMinMaxOverValues
        extends BaseRuleTest
{
    @Test
    void testFold()
    {
        tester().assertThat(new FoldMinMaxOverValues(tester().getPlannerContext()))
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .addAggregation(p.symbol("min_a", BIGINT), PlanBuilder.aggregation("min", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("max_a", BIGINT), PlanBuilder.aggregation("max", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("min_b", VARCHAR), PlanBuilder.aggregation("min", ImmutableList.of(new Reference(VARCHAR, "b"))), ImmutableList.of(VARCHAR))
                        .addAggregation(p.symbol("max_b", VARCHAR), PlanBuilder.aggregation("max", ImmutableList.of(new Reference(VARCHAR, "b"))), ImmutableList.of(VARCHAR))
                        .source(p.values(
                                ImmutableList.of(p.symbol("a", BIGINT), p.symbol("b", VARCHAR)),
                                ImmutableList.of(
                                        ImmutableList.of(new Constant(BIGINT, 3L), new Constant(VARCHAR, utf8Slice("b"))),
                                        ImmutableList.of(new Constant(BIGINT, null), new Constant(VARCHAR, null)),
                                        ImmutableList.of(new Constant(BIGINT, 1L), new Constant(VARCHAR, utf8Slice("c"))),
                                        ImmutableList.of(new Constant(BIGINT, 2L), new Constant(VARCHAR, utf8Slice("a"))))))))
                .matches(values(
                        ImmutableList.of("min_a", "max_a", "min_b", "max_b"),
                        ImmutableList.of(ImmutableList.of(
                                new Constant(BIGINT, 1L),
                                new Constant(BIGINT, 3L),
                                new Constant(VARCHAR, utf8Slice("a")),
                                new Constant(VARCHAR, utf8Slice("c"))))));
    }

    @Test
    void testNaN()
    {
        // min and max must use the same ordering of NaN as the aggregation functions
        tester().assertThat(new FoldMinMaxOverValues(tester().getPlannerContext()))
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .addAggregation(p.symbol("min_a", DOUBLE), PlanBuilder.aggregation("min", ImmutableList.of(new Reference(DOUBLE, "a"))), ImmutableList.of(DOUBLE))
                        .addAggregation(p.symbol("max_a", DOUBLE), PlanBuilder.aggregation("max", ImmutableList.of(new Reference(DOUBLE, "a"))), ImmutableList.of(DOUBLE))
                        .source(p.values(
                                ImmutableList.of(p.symbol("a", DOUBLE)),
                                ImmutableList.of(
                                        ImmutableList.of(new Constant(DOUBLE, Double.NaN)),
                                        ImmutableList.of(new Constant(DOUBLE, 7.0)),
                                        ImmutableList.of(new Constant(DOUBLE, Double.NEGATIVE_INFINITY)))))))
                .matches(values(
                        ImmutableList.of("min_a", "max_a"),
                        ImmutableList.of(ImmutableList.of(
                                new Constant(DOUBLE, Double.NEGATIVE_INFINITY),
                                new Constant(DOUBLE, 7.0)))));
    }

    @Test
    void testEmptyValues()
    {
        tester().assertThat(new FoldMinMaxOverValues(tester().getPlannerContext()))
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .addAggregation(p.symbol("min_a", BIGINT), PlanBuilder.aggregation("min", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .source(p.values(ImmutableList.of(p.symbol("a", BIGINT)), ImmutableList.of()))))
                .matches(values(
                        ImmutableList.of("min_a"),
                        ImmutableList.of(ImmutableList.of(new Constant(BIGINT, null)))));
    }

    @Test
    void testDoesNotFire()
    {
        // grouped aggregation
        tester().assertThat(new FoldMinMaxOverValues(tester().getPlannerContext()))
                .on(p -> p.aggregation(builder -> builder
                        .singleGroupingSet(p.symbol("a", BIGINT))
                        .addAggregation(p.symbol("max_b", BIGINT), PlanBuilder.aggregation("max", ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .source(p.values(
                                ImmutableList.of(p.symbol("a", BIGINT), p.symbol("b", BIGINT)),
                                ImmutableList.of(ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 2L)))))))
                .doesNotFire();

        // not a min or max aggregation
        tester().assertThat(new FoldMinMaxOverValues(tester().getPlannerContext()))
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .addAggregation(p.symbol("min_a", BIGINT), PlanBuilder.aggregation("min", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("count_a", BIGINT), PlanBuilder.aggregation("count", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .source(p.values(
                                ImmutableList.of(p.symbol("a", BIGINT)),
                                ImmutableList.of(ImmutableList.of(new Constant(BIGINT, 1L)))))))
                .doesNotFire();

        // partial aggregation
        tester().assertThat(new FoldMinMaxOverValues(tester().getPlannerContext()))
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .step(AggregationNode.Step.PARTIAL)
                        .addAggregation(p.symbol("min_a", BIGINT), PlanBuilder.aggregation("min", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .source(p.values(
                                ImmutableList.of(p.symbol("a", BIGINT)),
                                ImmutableList.of(ImmutableList.of(new Constant(BIGINT, 1L)))))))
                .doesNotFire();

        // values contain a non-constant expression, e.g. a correlation
        tester().assertThat(new FoldMinMaxOverValues(tester().getPlannerContext()))
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .addAggregation(p.symbol("min_a", BIGINT), PlanBuilder.aggregation("min", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .source(p.values(
                                ImmutableList.of(p.symbol("a", BIGINT)),
                                ImmutableList.of(ImmutableList.of(new Reference(BIGINT, "correlation")))))))
                .doesNotFire();
    }
}
