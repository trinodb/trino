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
import com.google.common.collect.ImmutableMap;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.SymbolStatsEstimate;
import io.trino.cost.TaskCountEstimator;
import io.trino.spi.type.RowType;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ValuesNode;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static io.trino.SystemSessionProperties.DISTINCT_AGGREGATIONS_STRATEGY;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.HyperLogLogType.HYPER_LOG_LOG;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.assertions.PlanMatchPattern.aggregation;
import static io.trino.sql.planner.assertions.PlanMatchPattern.aggregationFunction;
import static io.trino.sql.planner.assertions.PlanMatchPattern.expression;
import static io.trino.sql.planner.assertions.PlanMatchPattern.filter;
import static io.trino.sql.planner.assertions.PlanMatchPattern.globalAggregation;
import static io.trino.sql.planner.assertions.PlanMatchPattern.groupId;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.singleGroupingSet;
import static io.trino.sql.planner.assertions.PlanMatchPattern.symbol;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.sql.planner.iterative.rule.test.PlanBuilder.aggregation;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;

public class TestOptimizeMixedDistinctAggregations
        extends BaseRuleTest
{
    private static final int NODES_COUNT = 4;
    private static final TaskCountEstimator TASK_COUNT_ESTIMATOR = new TaskCountEstimator(() -> NODES_COUNT);

    @Test
    public void testGlobalWithNonDistinct()
    {
        assertMixedDistinctAggregationsWithNonDistinct(ImmutableList.of());
    }

    @Test
    public void testDistinctAggregationsAndNonDistinctAggregationsOnTheSameInput()
    {
        //  distinct aggregations and non-distinct aggregations on the same input
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .addAggregation(p.symbol("non-distinct1", BIGINT), aggregation("sum", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("non-distinct2", BIGINT), aggregation("avg", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct1", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct2", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .source(p.values(p.symbol("a", BIGINT)))))
                .matches(aggregation(
                        globalAggregation(),
                        ImmutableMap.of(
                                "non-distinct1-final", aggregationFunction("any_value", false, ImmutableList.of(symbol("non-distinct1")), "gid-filter-0"),
                                "non-distinct2-final", aggregationFunction("any_value", false, ImmutableList.of(symbol("non-distinct2")), "gid-filter-0"),
                                "distinct1-final", aggregationFunction("sum", false, ImmutableList.of(symbol("a")), "gid-filter-1"),
                                "distinct2-final", aggregationFunction("count", false, ImmutableList.of(symbol("a")), "gid-filter-1")),
                        project(
                                ImmutableMap.of(
                                        "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                        "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L)))),
                                aggregation(
                                        singleGroupingSet("a", "group_id"),
                                        ImmutableMap.of(
                                                "non-distinct1", aggregationFunction("sum", ImmutableList.of("a-non-distinct")),
                                                "non-distinct2", aggregationFunction("avg", ImmutableList.of("a-non-distinct"))),
                                        groupId(
                                                ImmutableList.of(
                                                        ImmutableList.of("a-non-distinct"),
                                                        ImmutableList.of("a")),
                                                ImmutableMap.of("a-non-distinct", "a"),
                                                ImmutableList.of(),
                                                "group_id",
                                                values("a"))))));
    }

    @Test
    public void testNonDistinctWith0OnEmptyInput()
    {
        // global
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .addAggregation(p.symbol("non-distinct", BIGINT), aggregation("count", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .source(p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT)))))
                .matches(project(
                        ImmutableMap.of("non-distinct-final", expression(new Coalesce(new Reference(BIGINT, "non-distinct-expression"), new Constant(BIGINT, 0L)))),
                        aggregation(
                                globalAggregation(),
                                ImmutableMap.of(
                                        "non-distinct-expression", aggregationFunction("any_value", false, ImmutableList.of(symbol("non-distinct")), "gid-filter-0"),
                                        "distinct-final", aggregationFunction("sum", false, ImmutableList.of(symbol("b")), "gid-filter-1")),
                                project(
                                        ImmutableMap.of(
                                                "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                                "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L)))),
                                        aggregation(
                                                singleGroupingSet("b", "group_id"),
                                                ImmutableMap.of("non-distinct", aggregationFunction("count", ImmutableList.of("a-non-distinct"))),
                                                groupId(
                                                        ImmutableList.of(
                                                                ImmutableList.of("a-non-distinct"),
                                                                ImmutableList.of("b")),
                                                        ImmutableMap.of("a-non-distinct", "a"),
                                                        ImmutableList.of(),
                                                        "group_id",
                                                        values("a", "b")))))));

        // group by
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> builder
                        .singleGroupingSet(p.symbol("groupingKey", BIGINT))
                        .addAggregation(p.symbol("non-distinct", BIGINT), aggregation("count", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .source(p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("groupingKey", BIGINT)))))
                .matches(project(
                        ImmutableMap.of("non-distinct-final", expression(new Coalesce(new Reference(BIGINT, "non-distinct-expression"), new Constant(BIGINT, 0L)))),
                        aggregation(
                                singleGroupingSet("groupingKey"),
                                ImmutableMap.of(
                                        "non-distinct-expression", aggregationFunction("any_value", false, ImmutableList.of(symbol("non-distinct")), "gid-filter-0"),
                                        "distinct-final", aggregationFunction("sum", false, ImmutableList.of(symbol("b")), "gid-filter-1")),
                                project(
                                        ImmutableMap.of(
                                                "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                                "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L)))),
                                        aggregation(
                                                singleGroupingSet("groupingKey", "b", "group_id"),
                                                ImmutableMap.of("non-distinct", aggregationFunction("count", ImmutableList.of("a-non-distinct"))),
                                                groupId(
                                                        ImmutableList.of(
                                                                ImmutableList.of("groupingKey", "a-non-distinct"),
                                                                ImmutableList.of("b", "groupingKey")),
                                                        ImmutableMap.of("a-non-distinct", "a"),
                                                        ImmutableList.of(),
                                                        "group_id",
                                                        values("a", "b", "groupingKey")))))));
    }

    @Test
    public void testGlobalWithoutNonDistinct()
    {
        // 1 distinct aggregation
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .addAggregation(p.symbol("distinct", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .source(p.values(p.symbol("b", BIGINT)))))
                .doesNotFire();

        // 2 distinct aggregations
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .addAggregation(p.symbol("distinct1", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct2", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "c"))), ImmutableList.of(BIGINT))
                        .source(p.values(p.symbol("b", BIGINT), p.symbol("c", BIGINT)))))
                .matches(aggregation(
                        globalAggregation(),
                        ImmutableMap.of(
                                "distinct1-final", aggregationFunction("sum", false, ImmutableList.of(symbol("b")), "gid-filter-0"),
                                "distinct2-final", aggregationFunction("count", false, ImmutableList.of(symbol("c")), "gid-filter-1")),
                        project(
                                ImmutableMap.of(
                                        "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                        "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L)))),
                                aggregation(
                                        singleGroupingSet("b", "c", "group_id"),
                                        ImmutableMap.of(),
                                        groupId(ImmutableList.of(
                                                        ImmutableList.of("b"),
                                                        ImmutableList.of("c")),
                                                "group_id",
                                                values("b", "c"))))));

        // 3 distinct aggregations, 2 on the same input
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .addAggregation(p.symbol("distinct1", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct2", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "c"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct3", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "c"))), ImmutableList.of(BIGINT))
                        .source(p.values(p.symbol("b", BIGINT), p.symbol("c", BIGINT)))))
                .matches(aggregation(
                        globalAggregation(),
                        ImmutableMap.of(
                                "distinct1-final", aggregationFunction("sum", false, ImmutableList.of(symbol("b")), "gid-filter-0"),
                                "distinct2-final", aggregationFunction("count", false, ImmutableList.of(symbol("c")), "gid-filter-1"),
                                "distinct3-final", aggregationFunction("sum", false, ImmutableList.of(symbol("c")), "gid-filter-1")),
                        project(
                                ImmutableMap.of(
                                        "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                        "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L)))),
                                aggregation(
                                        singleGroupingSet("b", "c", "group_id"),
                                        ImmutableMap.of(),
                                        groupId(ImmutableList.of(
                                                        ImmutableList.of("b"),
                                                        ImmutableList.of("c")),
                                                "group_id",
                                                values("b", "c"))))));
    }

    @Test
    public void testGlobalWithMasks()
    {
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .addAggregation(p.symbol("non-distinct", BIGINT), aggregation("sum", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT), p.symbol("mask1", BOOLEAN))
                        .addAggregation(p.symbol("distinct", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("masked-distinct", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT), p.symbol("mask2", BOOLEAN))
                        .source(p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("mask1", BOOLEAN), p.symbol("mask2", BOOLEAN)))))
                .matches(aggregation(
                        globalAggregation(),
                        ImmutableMap.of(
                                "non-distinct-final", aggregationFunction("any_value", false, ImmutableList.of(symbol("non-distinct")), "gid-filter-0"),
                                "distinct-final", aggregationFunction("count", false, ImmutableList.of(symbol("b")), "gid-filter-1"),
                                "masked-distinct-final", aggregationFunction("count", false, ImmutableList.of(symbol("b")), "gid-filter-1-masked")),
                        project(
                                ImmutableMap.of(
                                        "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                        "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L))),
                                        "gid-filter-1-masked", expression(new Logical(AND, ImmutableList.of(
                                                comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L)),
                                                comparison(GREATER_THAN, new Reference(BIGINT, "masked_row_count"), new Constant(BIGINT, 0L)))))),
                                aggregation(
                                        singleGroupingSet("b", "group_id"),
                                        ImmutableMap.of(
                                                Optional.of("non-distinct"), aggregationFunction("sum", ImmutableList.of("a-non-distinct")),
                                                Optional.of("masked_row_count"), aggregationFunction("count", ImmutableList.of())),
                                        ImmutableList.of(),
                                        ImmutableList.of("mask1-non-distinct", "group_mask2"),
                                        Optional.empty(),
                                        SINGLE,
                                        groupId(
                                                ImmutableList.of(
                                                        ImmutableList.of("a-non-distinct", "mask1-non-distinct"),
                                                        ImmutableList.of("group_mask2", "b")),
                                                ImmutableMap.of("a-non-distinct", "a", "mask1-non-distinct", "mask1", "group_mask2", "mask2"),
                                                ImmutableList.of(),
                                                "group_id",
                                                values("a", "b", "mask1", "mask2"))))));

        // values that no mask accepts are not aggregated
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .addAggregation(p.symbol("count", BIGINT), aggregation("count", ImmutableList.of()), ImmutableList.of())
                        .addAggregation(p.symbol("masked-distinct", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT), p.symbol("mask", BOOLEAN))
                        .source(p.values(p.symbol("a", BIGINT), p.symbol("mask", BOOLEAN)))))
                .matches(project(node(AggregationNode.class, project(node(AggregationNode.class,
                        filter(
                                new Logical(OR, ImmutableList.of(
                                        comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L)),
                                        new Logical(AND, ImmutableList.of(
                                                comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L)),
                                                new Reference(BOOLEAN, "group_mask"))))),
                                groupId(
                                        ImmutableList.of(
                                                ImmutableList.of(),
                                                ImmutableList.of("group_mask", "a")),
                                        ImmutableMap.of("group_mask", "mask"),
                                        ImmutableList.of(),
                                        "group_id",
                                        values("a", "mask"))))))));

        // without non-distinct aggregations, the first distinct argument has group 0
        // the values of an argument are all aggregated when one of its aggregations has no mask
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .addAggregation(p.symbol("distinct1", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT), p.symbol("mask1", BOOLEAN))
                        .addAggregation(p.symbol("distinct2", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT), p.symbol("mask2", BOOLEAN))
                        .addAggregation(p.symbol("distinct3", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "c"))), ImmutableList.of(BIGINT), p.symbol("mask1", BOOLEAN))
                        .addAggregation(p.symbol("distinct4", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "c"))), ImmutableList.of(BIGINT))
                        .source(p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("c", BIGINT), p.symbol("mask1", BOOLEAN), p.symbol("mask2", BOOLEAN)))))
                .matches(node(AggregationNode.class, project(node(AggregationNode.class,
                        filter(
                                new Logical(OR, ImmutableList.of(
                                        new Logical(AND, ImmutableList.of(
                                                comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L)),
                                                new Reference(BOOLEAN, "group_mask1"))),
                                        new Logical(AND, ImmutableList.of(
                                                comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L)),
                                                new Reference(BOOLEAN, "group_mask2"))),
                                        comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 2L)))),
                                groupId(
                                        ImmutableList.of(
                                                ImmutableList.of("group_mask1", "group_mask2", "a"),
                                                ImmutableList.of("group_mask1", "group_mask2", "b"),
                                                ImmutableList.of("group_mask1", "group_mask2", "c")),
                                        ImmutableMap.of("group_mask1", "mask1", "group_mask2", "mask2"),
                                        ImmutableList.of(),
                                        "group_id",
                                        values("a", "b", "c", "mask1", "mask2")))))));

        // a single distinct argument, whose values are aggregated when any of the masks accepts them
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .addAggregation(p.symbol("distinct1", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT), p.symbol("mask1", BOOLEAN))
                        .addAggregation(p.symbol("distinct2", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT), p.symbol("mask2", BOOLEAN))
                        .source(p.values(p.symbol("a", BIGINT), p.symbol("mask1", BOOLEAN), p.symbol("mask2", BOOLEAN)))))
                .matches(node(AggregationNode.class, project(node(AggregationNode.class,
                        filter(
                                new Logical(AND, ImmutableList.of(
                                        comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L)),
                                        new Logical(OR, ImmutableList.of(
                                                new Reference(BOOLEAN, "group_mask1"),
                                                new Reference(BOOLEAN, "group_mask2"))))),
                                groupId(
                                        ImmutableList.of(ImmutableList.of("group_mask1", "group_mask2", "a")),
                                        ImmutableMap.of("group_mask1", "mask1", "group_mask2", "mask2"),
                                        ImmutableList.of(),
                                        "group_id",
                                        values("a", "mask1", "mask2")))))));

        // grouped aggregation with a mask
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> builder
                        .singleGroupingSet(p.symbol("groupingKey", BIGINT))
                        .addAggregation(p.symbol("non-distinct", BIGINT), aggregation("sum", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT), p.symbol("mask", BOOLEAN))
                        .source(p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("groupingKey", BIGINT), p.symbol("mask", BOOLEAN)))))
                .doesNotFire();

        // non-distinct aggregation whose result for empty input is not known to be restored
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .addAggregation(p.symbol("non-distinct", HYPER_LOG_LOG), aggregation("approx_set", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT), p.symbol("mask", BOOLEAN))
                        .source(p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("mask", BOOLEAN)))))
                .doesNotFire();
    }

    @Test
    public void testDistinctOnNestedType()
    {
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> {
                    Symbol a = p.symbol("a", BIGINT);
                    Symbol nested = p.symbol("nested", RowType.anonymousRow(BIGINT, BIGINT));
                    builder
                            .globalGrouping()
                            .addAggregation(p.symbol("non-distinct", BIGINT), aggregation("sum", ImmutableList.of(a.toSymbolReference())), ImmutableList.of(BIGINT))
                            .addAggregation(p.symbol("distinct", BIGINT), aggregation("count", true, ImmutableList.of(nested.toSymbolReference())), ImmutableList.of(BIGINT))
                            .source(p.values(a, nested));
                }))
                .matches(aggregation(
                        globalAggregation(),
                        ImmutableMap.of(
                                "non-distinct-final", aggregationFunction("any_value", false, ImmutableList.of(symbol("non-distinct")), "gid-filter-0"),
                                "distinct-final", aggregationFunction("count", false, ImmutableList.of(symbol("nested")), "gid-filter-1")),
                        project(
                                ImmutableMap.of(
                                        "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                        "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L)))),
                                aggregation(
                                        singleGroupingSet("nested", "group_id"),
                                        ImmutableMap.of("non-distinct", aggregationFunction("sum", ImmutableList.of("a-non-distinct"))),
                                        groupId(
                                                ImmutableList.of(
                                                        ImmutableList.of("a-non-distinct"),
                                                        ImmutableList.of("nested")),
                                                ImmutableMap.of("a-non-distinct", "a"),
                                                ImmutableList.of(),
                                                "group_id",
                                                values("a", "nested"))))));
    }

    @Test
    public void testNonDistinctWithoutArgument()
    {
        // only count(*) + distinct
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .addAggregation(p.symbol("non-distinct", BIGINT), aggregation("count", ImmutableList.of()), ImmutableList.of())
                        .addAggregation(p.symbol("distinct", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .source(p.values(p.symbol("b", BIGINT)))))
                .matches(project(
                        ImmutableMap.of("non-distinct-final", expression(new Coalesce(new Reference(BIGINT, "non-distinct-expression"), new Constant(BIGINT, 0L)))),
                        aggregation(
                                globalAggregation(),
                                ImmutableMap.of(
                                        "non-distinct-expression", aggregationFunction("any_value", false, ImmutableList.of(symbol("non-distinct")), "gid-filter-0"),
                                        "distinct-final", aggregationFunction("count", false, ImmutableList.of(symbol("b")), "gid-filter-1")),
                                project(
                                        ImmutableMap.of(
                                                "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                                "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L)))),
                                        aggregation(
                                                singleGroupingSet("b", "group_id"),
                                                ImmutableMap.of("non-distinct", aggregationFunction("count", ImmutableList.of())),
                                                groupId(ImmutableList.of(
                                                                ImmutableList.of(),
                                                                ImmutableList.of("b")),
                                                        "group_id",
                                                        values("b")))))));
        //  count(*) + other non-distinct + distinct
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .addAggregation(p.symbol("count", BIGINT), aggregation("count", ImmutableList.of()), ImmutableList.of())
                        .addAggregation(p.symbol("non-distinct", BIGINT), aggregation("count", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .source(p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT)))))
                .matches(project(
                        ImmutableMap.of(
                                "count-final", expression(new Coalesce(new Reference(BIGINT, "count-expression"), new Constant(BIGINT, 0L))),
                                "non-distinct-final", expression(new Coalesce(new Reference(BIGINT, "non-distinct-expression"), new Constant(BIGINT, 0L)))),
                        aggregation(
                                globalAggregation(),
                                ImmutableMap.of(
                                        "count-expression", aggregationFunction("any_value", false, ImmutableList.of(symbol("count")), "gid-filter-0"),
                                        "non-distinct-expression", aggregationFunction("any_value", false, ImmutableList.of(symbol("non-distinct")), "gid-filter-0"),
                                        "distinct-final", aggregationFunction("count", false, ImmutableList.of(symbol("b")), "gid-filter-1")),
                                project(
                                        ImmutableMap.of(
                                                "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                                "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L)))),
                                        aggregation(
                                                singleGroupingSet("b", "group_id"),
                                                ImmutableMap.of(
                                                        "count", aggregationFunction("count", ImmutableList.of()),
                                                        "non-distinct", aggregationFunction("count", ImmutableList.of("a-non-distinct"))),
                                                groupId(
                                                        ImmutableList.of(
                                                                ImmutableList.of("a-non-distinct"),
                                                                ImmutableList.of("b")),
                                                        ImmutableMap.of("a-non-distinct", "a"),
                                                        ImmutableList.of(),
                                                        "group_id",
                                                        values("a", "b")))))));
    }

    @Test
    public void testGroupByOneColumnWithNonDistinct()
    {
        assertMixedDistinctAggregationsWithNonDistinct(ImmutableList.of("groupingKey"));
    }

    @Test
    public void testGroupByOneColumnWithoutNonDistinct()
    {
        // 1 distinct aggregation
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> builder
                        .singleGroupingSet(p.symbol("groupingKey", BIGINT))
                        .addAggregation(p.symbol("distinct", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .source(p.values(p.symbol("b", BIGINT), p.symbol("groupingKey", BIGINT)))))
                .doesNotFire();

        // 2 distinct aggregations
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> builder
                        .singleGroupingSet(p.symbol("groupingKey", BIGINT))
                        .addAggregation(p.symbol("distinct1", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct2", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "c"))), ImmutableList.of(BIGINT))
                        .source(p.values(p.symbol("b", BIGINT), p.symbol("c", BIGINT), p.symbol("groupingKey", BIGINT)))))
                .matches(aggregation(
                        singleGroupingSet("groupingKey"),
                        ImmutableMap.of(
                                "distinct1-final", aggregationFunction("sum", false, ImmutableList.of(symbol("b")), "gid-filter-0"),
                                "distinct2-final", aggregationFunction("count", false, ImmutableList.of(symbol("c")), "gid-filter-1")),
                        project(
                                ImmutableMap.of(
                                        "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                        "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L)))),
                                aggregation(
                                        singleGroupingSet("groupingKey", "b", "c", "group_id"),
                                        ImmutableMap.of(),
                                        groupId(ImmutableList.of(
                                                        ImmutableList.of("b", "groupingKey"),
                                                        ImmutableList.of("c", "groupingKey")),
                                                "group_id",
                                                values("b", "c", "groupingKey"))))));

        // 3 distinct aggregations, 2 on the same input
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> builder
                        .singleGroupingSet(p.symbol("groupingKey", BIGINT))
                        .addAggregation(p.symbol("distinct1", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct2", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "c"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct3", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "c"))), ImmutableList.of(BIGINT))
                        .source(p.values(p.symbol("b", BIGINT), p.symbol("c", BIGINT), p.symbol("groupingKey", BIGINT)))))
                .matches(aggregation(
                        singleGroupingSet("groupingKey"),
                        ImmutableMap.of(
                                "distinct1-final", aggregationFunction("sum", false, ImmutableList.of(symbol("b")), "gid-filter-0"),
                                "distinct2-final", aggregationFunction("count", false, ImmutableList.of(symbol("c")), "gid-filter-1"),
                                "distinct3-final", aggregationFunction("sum", false, ImmutableList.of(symbol("c")), "gid-filter-1")),
                        project(
                                ImmutableMap.of(
                                        "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                        "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L)))),
                                aggregation(
                                        singleGroupingSet("groupingKey", "b", "c", "group_id"),
                                        ImmutableMap.of(),
                                        groupId(ImmutableList.of(
                                                        ImmutableList.of("b", "groupingKey"),
                                                        ImmutableList.of("c", "groupingKey")),
                                                "group_id",
                                                values("b", "c", "groupingKey"))))));
    }

    @Test
    public void testGroupByMultipleColumnWithNonDistinct()
    {
        assertMixedDistinctAggregationsWithNonDistinct(ImmutableList.of("groupingKey1", "groupingKey2"));
    }

    @Test
    public void testAutomaticDecisionForGlobal()
    {
        // global
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "automatic")
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .addAggregation(p.symbol("non-distinct"), aggregation("sum", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct"), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .source(p.values(p.symbol("a"), p.symbol("b")))))
                .matches(aggregation(
                        globalAggregation(),
                        ImmutableMap.of(
                                "non-distinct-final", aggregationFunction("any_value", false, ImmutableList.of(symbol("non-distinct")), "gid-filter-0"),
                                "distinct-final", aggregationFunction("sum", false, ImmutableList.of(symbol("b")), "gid-filter-1")),
                        project(
                                ImmutableMap.of(
                                        "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                        "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L)))),
                                aggregation(
                                        singleGroupingSet("b", "group_id"),
                                        ImmutableMap.of("non-distinct", aggregationFunction("sum", ImmutableList.of("a-non-distinct"))),
                                        groupId(
                                                ImmutableList.of(
                                                        ImmutableList.of("a-non-distinct"),
                                                        ImmutableList.of("b")),
                                                ImmutableMap.of("a-non-distinct", "a"),
                                                ImmutableList.of(),
                                                "group_id",
                                                values("a", "b"))))));

        // only the non-distinct aggregation has a mask
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "automatic")
                .on(p -> p.aggregation(builder -> builder
                        .globalGrouping()
                        .addAggregation(p.symbol("non-distinct", BIGINT), aggregation("sum", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT), p.symbol("mask", BOOLEAN))
                        .addAggregation(p.symbol("distinct", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .source(p.values(p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("mask", BOOLEAN)))))
                .doesNotFire();
    }

    @Test
    public void testAutomaticDecisionForSingleGroupByKeyWithLowCardinality()
    {
        int clusterThreadCount = NODES_COUNT * tester().getSession().getSystemProperty(TASK_CONCURRENCY, Integer.class);
        PlanNodeId aggregationSourceId = new PlanNodeId("aggregationSourceId");
        // single group-by key, low cardinality
        Symbol groupingKey = new Symbol(BIGINT, "groupingKey");
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "automatic")
                .overrideStats(aggregationSourceId.toString(), PlanNodeStatsEstimate.builder()
                        .addSymbolStatistics(groupingKey, SymbolStatsEstimate.builder().setDistinctValuesCount(2 * clusterThreadCount).build()).build())
                .on(p -> p.aggregation(builder -> builder
                        .singleGroupingSet(groupingKey)
                        .addAggregation(p.symbol("non-distinct", BIGINT), aggregation("sum", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .source(p.values(aggregationSourceId, p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("groupingKey", BIGINT)))))
                .matches(aggregation(
                        singleGroupingSet("groupingKey"),
                        ImmutableMap.of(
                                "non-distinct-final", aggregationFunction("any_value", false, ImmutableList.of(symbol("non-distinct")), "gid-filter-0"),
                                "distinct-final", aggregationFunction("sum", false, ImmutableList.of(symbol("b")), "gid-filter-1")),
                        project(
                                ImmutableMap.of(
                                        "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                        "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L)))),
                                aggregation(
                                        singleGroupingSet("groupingKey", "b", "group_id"),
                                        ImmutableMap.of("non-distinct", aggregationFunction("sum", ImmutableList.of("a-non-distinct"))),
                                        groupId(
                                                ImmutableList.of(
                                                        ImmutableList.of("groupingKey", "a-non-distinct"),
                                                        ImmutableList.of("b", "groupingKey")),
                                                ImmutableMap.of("a-non-distinct", "a"),
                                                ImmutableList.of(),
                                                "group_id",
                                                values("a", "b", "groupingKey"))))));
    }

    @Test
    public void testAutomaticDecisionWithUnknownStats()
    {
        PlanNodeId aggregationSourceId = new PlanNodeId("aggregationSourceId");
        Symbol groupingKey = new Symbol(BIGINT, "groupingKey");
        // single group-by key, unknown stats
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "automatic")
                .overrideStats(aggregationSourceId.toString(), PlanNodeStatsEstimate.builder()
                        .addSymbolStatistics(groupingKey, SymbolStatsEstimate.builder().setDistinctValuesCount(Double.NaN).build()).build())
                .on(p -> p.aggregation(builder -> builder
                        .singleGroupingSet(groupingKey)
                        .addAggregation(p.symbol("non-distinct", BIGINT), aggregation("sum", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .source(p.values(aggregationSourceId, p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("groupingKey", BIGINT)))))
                .matches(aggregation(
                        singleGroupingSet("groupingKey"),
                        ImmutableMap.of(
                                "non-distinct-final", aggregationFunction("any_value", false, ImmutableList.of(symbol("non-distinct")), "gid-filter-0"),
                                "distinct-final", aggregationFunction("sum", false, ImmutableList.of(symbol("b")), "gid-filter-1")),
                        project(
                                ImmutableMap.of(
                                        "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                        "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L)))),
                                aggregation(
                                        singleGroupingSet("groupingKey", "b", "group_id"),
                                        ImmutableMap.of("non-distinct", aggregationFunction("sum", ImmutableList.of("a-non-distinct"))),
                                        groupId(
                                                ImmutableList.of(
                                                        ImmutableList.of("groupingKey", "a-non-distinct"),
                                                        ImmutableList.of("b", "groupingKey")),
                                                ImmutableMap.of("a-non-distinct", "a"),
                                                ImmutableList.of(),
                                                "group_id",
                                                values("a", "b", "groupingKey"))))));
    }

    @Test
    public void testAutomaticDecisionForSingleGroupByKeyWithHighCardinality()
    {
        int clusterThreadCount = NODES_COUNT * tester().getSession().getSystemProperty(TASK_CONCURRENCY, Integer.class);
        PlanNodeId aggregationSourceId = new PlanNodeId("aggregationSourceId");
        Symbol groupingKey = new Symbol(BIGINT, "groupingKey");

        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "automatic")
                .overrideStats(aggregationSourceId.toString(), PlanNodeStatsEstimate.builder()
                        .addSymbolStatistics(groupingKey, SymbolStatsEstimate.builder().setDistinctValuesCount(1000 * clusterThreadCount).build()).build())
                .on(p -> p.aggregation(builder -> builder
                        .singleGroupingSet(groupingKey)
                        .addAggregation(p.symbol("non-distinct", BIGINT), aggregation("sum", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .source(p.values(aggregationSourceId, p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("groupingKey", BIGINT)))))
                .doesNotFire();
    }

    @Test
    public void testAutomaticDecisionForTwoGroupByKeyWithLowCardinality()
    {
        int clusterThreadCount = NODES_COUNT * tester().getSession().getSystemProperty(TASK_CONCURRENCY, Integer.class);
        PlanNodeId aggregationSourceId = new PlanNodeId("aggregationSourceId");
        Symbol groupingKey1 = new Symbol(BIGINT, "groupingKey1");
        Symbol groupingKey2 = new Symbol(BIGINT, "groupingKey2");
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "automatic")
                .overrideStats(aggregationSourceId.toString(), PlanNodeStatsEstimate.builder()
                        .addSymbolStatistics(groupingKey1, SymbolStatsEstimate.builder().setDistinctValuesCount(2 * clusterThreadCount).build())
                        .addSymbolStatistics(groupingKey2, SymbolStatsEstimate.builder().setDistinctValuesCount(2 * clusterThreadCount).build()).build())
                .on(p -> p.aggregation(builder -> builder
                        .singleGroupingSet(groupingKey1, groupingKey2)
                        .addAggregation(p.symbol("non-distinct", BIGINT), aggregation("sum", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .source(p.values(aggregationSourceId, p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("groupingKey1", BIGINT), p.symbol("groupingKey2", BIGINT)))))
                .matches(aggregation(
                        singleGroupingSet("groupingKey1", "groupingKey2"),
                        ImmutableMap.of(
                                "non-distinct-final", aggregationFunction("any_value", false, ImmutableList.of(symbol("non-distinct")), "gid-filter-0"),
                                "distinct-final", aggregationFunction("sum", false, ImmutableList.of(symbol("b")), "gid-filter-1")),
                        project(
                                ImmutableMap.of(
                                        "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                        "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L)))),
                                aggregation(
                                        singleGroupingSet("groupingKey1", "groupingKey2", "b", "group_id"),
                                        ImmutableMap.of("non-distinct", aggregationFunction("sum", ImmutableList.of("a-non-distinct"))),
                                        groupId(
                                                ImmutableList.of(
                                                        ImmutableList.of("groupingKey1", "groupingKey2", "a-non-distinct"),
                                                        ImmutableList.of("b", "groupingKey1", "groupingKey2")),
                                                ImmutableMap.of("a-non-distinct", "a"),
                                                ImmutableList.of(),
                                                "group_id",
                                                values("a", "b", "groupingKey1", "groupingKey2"))))));
    }

    @Test
    public void testAutomaticDecisionForTwoGroupByKeyWithHighCardinality()
    {
        int clusterThreadCount = NODES_COUNT * tester().getSession().getSystemProperty(TASK_CONCURRENCY, Integer.class);
        PlanNodeId aggregationSourceId = new PlanNodeId("aggregationSourceId");
        Symbol groupingKey1 = new Symbol(BIGINT, "groupingKey1");
        Symbol groupingKey2 = new Symbol(BIGINT, "groupingKey2");
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "automatic")
                .overrideStats(aggregationSourceId.toString(), PlanNodeStatsEstimate.builder()
                        .addSymbolStatistics(groupingKey1, SymbolStatsEstimate.builder().setDistinctValuesCount(100 * clusterThreadCount).build())
                        .addSymbolStatistics(groupingKey2, SymbolStatsEstimate.builder().setDistinctValuesCount(100 * clusterThreadCount).build()).build())
                .on(p -> p.aggregation(builder -> builder
                        .singleGroupingSet(groupingKey1, groupingKey2)
                        .addAggregation(p.symbol("non-distinct", BIGINT), aggregation("sum", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .source(p.values(aggregationSourceId, p.symbol("a", BIGINT), p.symbol("b", BIGINT), p.symbol("groupingKey1", BIGINT), p.symbol("groupingKey2", BIGINT)))))
                .doesNotFire();
    }

    @Test
    public void testAutomaticDecisionForThreeGroupByKeyWithLowCardinality()
    {
        int clusterThreadCount = NODES_COUNT * tester().getSession().getSystemProperty(TASK_CONCURRENCY, Integer.class);
        PlanNodeId aggregationSourceId = new PlanNodeId("aggregationSourceId");
        Symbol groupingKey1 = new Symbol(BIGINT, "groupingKey1");
        Symbol groupingKey2 = new Symbol(BIGINT, "groupingKey2");
        Symbol groupingKey3 = new Symbol(BIGINT, "groupingKey3");
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "automatic")
                .overrideStats(aggregationSourceId.toString(), PlanNodeStatsEstimate.builder()
                        .addSymbolStatistics(groupingKey1, SymbolStatsEstimate.builder().setDistinctValuesCount(clusterThreadCount).build())
                        .addSymbolStatistics(groupingKey2, SymbolStatsEstimate.builder().setDistinctValuesCount(clusterThreadCount).build())
                        .addSymbolStatistics(groupingKey3, SymbolStatsEstimate.builder().setDistinctValuesCount(clusterThreadCount).build()).build())
                .on(p -> p.aggregation(builder -> builder
                        .singleGroupingSet(groupingKey1, groupingKey2, groupingKey3)
                        .addAggregation(p.symbol("non-distinct", BIGINT), aggregation("sum", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .source(p.values(
                                aggregationSourceId,
                                p.symbol("a", BIGINT),
                                p.symbol("b", BIGINT),
                                p.symbol("groupingKey1", BIGINT),
                                p.symbol("groupingKey2", BIGINT),
                                p.symbol("groupingKey3", BIGINT)))))
                .doesNotFire();

        // three group-by keys, unknown stats - prefer mark-distinct
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "automatic")
                .overrideStats(aggregationSourceId.toString(), PlanNodeStatsEstimate.builder()
                        .addSymbolStatistics(groupingKey1, SymbolStatsEstimate.builder().setDistinctValuesCount(Double.NaN).build())
                        .addSymbolStatistics(groupingKey2, SymbolStatsEstimate.builder().setDistinctValuesCount(Double.NaN).build())
                        .addSymbolStatistics(groupingKey3, SymbolStatsEstimate.builder().setDistinctValuesCount(Double.NaN).build()).build())
                .on(p -> p.aggregation(builder -> builder
                        .singleGroupingSet(groupingKey1, groupingKey2, groupingKey3)
                        .addAggregation(p.symbol("non-distinct", BIGINT), aggregation("sum", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .source(p.values(
                                aggregationSourceId,
                                p.symbol("a", BIGINT),
                                p.symbol("b", BIGINT),
                                p.symbol("groupingKey1", BIGINT),
                                p.symbol("groupingKey2", BIGINT),
                                p.symbol("groupingKey3", BIGINT)))))
                .doesNotFire();
    }

    private void assertMixedDistinctAggregationsWithNonDistinct(List<String> groupingKeys)
    {
        // 0 distinct aggregations
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> builder
                        .singleGroupingSet(groupingKeySymbols(p, groupingKeys))
                        .addAggregation(p.symbol("non-distinct", BIGINT), aggregation("sum", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .source(valuesWithGroupingKeys(p, groupingKeys, "a"))))
                .doesNotFire();

        // 1 distinct aggregation
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> builder
                        .singleGroupingSet(groupingKeySymbols(p, groupingKeys))
                        .addAggregation(p.symbol("non-distinct", BIGINT), aggregation("sum", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .source(valuesWithGroupingKeys(p, groupingKeys, "a", "b"))))
                .matches(aggregation(
                        singleGroupingSet(groupingKeys),
                        ImmutableMap.of(
                                "non-distinct-final", aggregationFunction("any_value", false, ImmutableList.of(symbol("non-distinct")), "gid-filter-0"),
                                "distinct-final", aggregationFunction("sum", false, ImmutableList.of(symbol("b")), "gid-filter-1")),
                        project(
                                ImmutableMap.of(
                                        "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                        "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L)))),
                                aggregation(
                                        singleGroupingSet(concat(groupingKeys, "b", "group_id")),
                                        ImmutableMap.of("non-distinct", aggregationFunction("sum", ImmutableList.of("a-non-distinct"))),
                                        groupId(
                                                ImmutableList.of(
                                                        concat(groupingKeys, "a-non-distinct"),
                                                        concat(ImmutableList.of("b"), groupingKeys)),
                                                ImmutableMap.of("a-non-distinct", "a"),
                                                ImmutableList.of(),
                                                "group_id",
                                                values(concat(ImmutableList.of("a", "b"), groupingKeys)))))));

        // 2 distinct aggregations
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> builder
                        .singleGroupingSet(groupingKeySymbols(p, groupingKeys))
                        .addAggregation(p.symbol("non-distinct", BIGINT), aggregation("sum", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct1", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct2", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "c"))), ImmutableList.of(BIGINT))
                        .source(valuesWithGroupingKeys(p, groupingKeys, "a", "b", "c"))))
                .matches(aggregation(
                        singleGroupingSet(groupingKeys),
                        ImmutableMap.of(
                                "non-distinct-final", aggregationFunction("any_value", false, ImmutableList.of(symbol("non-distinct")), "gid-filter-0"),
                                "distinct1-final", aggregationFunction("sum", false, ImmutableList.of(symbol("b")), "gid-filter-1"),
                                "distinct2-final", aggregationFunction("count", false, ImmutableList.of(symbol("c")), "gid-filter-2")),
                        project(
                                ImmutableMap.of(
                                        "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                        "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L))),
                                        "gid-filter-2", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 2L)))),
                                aggregation(
                                        singleGroupingSet(concat(groupingKeys, "b", "c", "group_id")),
                                        ImmutableMap.of("non-distinct", aggregationFunction("sum", ImmutableList.of("a-non-distinct"))),
                                        groupId(
                                                ImmutableList.of(
                                                        concat(groupingKeys, "a-non-distinct"),
                                                        concat(ImmutableList.of("b"), groupingKeys),
                                                        concat(ImmutableList.of("c"), groupingKeys)),
                                                ImmutableMap.of("a-non-distinct", "a"),
                                                ImmutableList.of(),
                                                "group_id",
                                                values(concat(ImmutableList.of("a", "b", "c"), groupingKeys)))))));

        // 3 distinct aggregations, 2 on the same input
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> builder
                        .singleGroupingSet(groupingKeySymbols(p, groupingKeys))
                        .addAggregation(p.symbol("non-distinct", BIGINT), aggregation("sum", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct1", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct2", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "c"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct3", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "c"))), ImmutableList.of(BIGINT))
                        .source(valuesWithGroupingKeys(p, groupingKeys, "a", "b", "c"))))
                .matches(aggregation(
                        singleGroupingSet(groupingKeys),
                        ImmutableMap.of(
                                "non-distinct-final", aggregationFunction("any_value", false, ImmutableList.of(symbol("non-distinct")), "gid-filter-0"),
                                "distinct1-final", aggregationFunction("sum", false, ImmutableList.of(symbol("b")), "gid-filter-1"),
                                "distinct2-final", aggregationFunction("count", false, ImmutableList.of(symbol("c")), "gid-filter-2"),
                                "distinct3-final", aggregationFunction("sum", false, ImmutableList.of(symbol("c")), "gid-filter-2")),
                        project(
                                ImmutableMap.of(
                                        "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                        "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L))),
                                        "gid-filter-2", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 2L)))),
                                aggregation(
                                        singleGroupingSet(concat(groupingKeys, "b", "c", "group_id")),
                                        ImmutableMap.of("non-distinct", aggregationFunction("sum", ImmutableList.of("a-non-distinct"))),
                                        groupId(
                                                ImmutableList.of(
                                                        concat(groupingKeys, "a-non-distinct"),
                                                        concat(ImmutableList.of("b"), groupingKeys),
                                                        concat(ImmutableList.of("c"), groupingKeys)),
                                                ImmutableMap.of("a-non-distinct", "a"),
                                                ImmutableList.of(),
                                                "group_id",
                                                values(concat(ImmutableList.of("a", "b", "c"), groupingKeys)))))));

        // 2 distinct aggregations, 2 non-distinct
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> builder
                        .singleGroupingSet(groupingKeySymbols(p, groupingKeys))
                        .addAggregation(p.symbol("non-distinct1", BIGINT), aggregation("sum", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("non-distinct2", BIGINT), aggregation("avg", ImmutableList.of(new Reference(BIGINT, "d"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct1", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct2", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "c"))), ImmutableList.of(BIGINT))
                        .source(valuesWithGroupingKeys(p, groupingKeys, "a", "b", "c", "d"))))
                .matches(aggregation(
                        singleGroupingSet(groupingKeys),
                        ImmutableMap.of(
                                "non-distinct1-final", aggregationFunction("any_value", false, ImmutableList.of(symbol("non-distinct1")), "gid-filter-0"),
                                "non-distinct2-final", aggregationFunction("any_value", false, ImmutableList.of(symbol("non-distinct2")), "gid-filter-0"),
                                "distinct1-final", aggregationFunction("sum", false, ImmutableList.of(symbol("b")), "gid-filter-1"),
                                "distinct2-final", aggregationFunction("count", false, ImmutableList.of(symbol("c")), "gid-filter-2")),
                        project(
                                ImmutableMap.of(
                                        "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                        "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L))),
                                        "gid-filter-2", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 2L)))),
                                aggregation(
                                        singleGroupingSet(concat(groupingKeys, "b", "c", "group_id")),
                                        ImmutableMap.of(
                                                "non-distinct1", aggregationFunction("sum", ImmutableList.of("a-non-distinct")),
                                                "non-distinct2", aggregationFunction("avg", ImmutableList.of("d-non-distinct"))),
                                        groupId(
                                                ImmutableList.of(
                                                        concat(groupingKeys, "a-non-distinct", "d-non-distinct"),
                                                        concat(ImmutableList.of("b"), groupingKeys),
                                                        concat(ImmutableList.of("c"), groupingKeys)),
                                                ImmutableMap.of("a-non-distinct", "a", "d-non-distinct", "d"),
                                                ImmutableList.of(),
                                                "group_id",
                                                values(concat(ImmutableList.of("a", "b", "c", "d"), groupingKeys)))))));

        // 2 distinct aggregations, 2 non-distinct on the same input
        tester().assertThat(new OptimizeMixedDistinctAggregations(tester().getPlannerContext(), TASK_COUNT_ESTIMATOR))
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .on(p -> p.aggregation(builder -> builder
                        .singleGroupingSet(groupingKeySymbols(p, groupingKeys))
                        .addAggregation(p.symbol("non-distinct1", BIGINT), aggregation("sum", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("non-distinct2", BIGINT), aggregation("avg", ImmutableList.of(new Reference(BIGINT, "a"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct1", BIGINT), aggregation("sum", true, ImmutableList.of(new Reference(BIGINT, "b"))), ImmutableList.of(BIGINT))
                        .addAggregation(p.symbol("distinct2", BIGINT), aggregation("count", true, ImmutableList.of(new Reference(BIGINT, "c"))), ImmutableList.of(BIGINT))
                        .source(valuesWithGroupingKeys(p, groupingKeys, "a", "b", "c"))))
                .matches(aggregation(
                        singleGroupingSet(groupingKeys),
                        ImmutableMap.of(
                                "non-distinct1-final", aggregationFunction("any_value", false, ImmutableList.of(symbol("non-distinct1")), "gid-filter-0"),
                                "non-distinct2-final", aggregationFunction("any_value", false, ImmutableList.of(symbol("non-distinct2")), "gid-filter-0"),
                                "distinct1-final", aggregationFunction("sum", false, ImmutableList.of(symbol("b")), "gid-filter-1"),
                                "distinct2-final", aggregationFunction("count", false, ImmutableList.of(symbol("c")), "gid-filter-2")),
                        project(
                                ImmutableMap.of(
                                        "gid-filter-0", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 0L))),
                                        "gid-filter-1", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 1L))),
                                        "gid-filter-2", expression(comparison(EQUAL, new Reference(BIGINT, "group_id"), new Constant(BIGINT, 2L)))),
                                aggregation(
                                        singleGroupingSet(concat(groupingKeys, "b", "c", "group_id")),
                                        ImmutableMap.of(
                                                "non-distinct1", aggregationFunction("sum", ImmutableList.of("a-non-distinct")),
                                                "non-distinct2", aggregationFunction("avg", ImmutableList.of("a-non-distinct"))),
                                        groupId(
                                                ImmutableList.of(
                                                        concat(groupingKeys, "a-non-distinct"),
                                                        concat(ImmutableList.of("b"), groupingKeys),
                                                        concat(ImmutableList.of("c"), groupingKeys)),
                                                ImmutableMap.of("a-non-distinct", "a"),
                                                ImmutableList.of(),
                                                "group_id",
                                                values(concat(ImmutableList.of("a", "b", "c"), groupingKeys)))))));
    }

    private static Symbol[] groupingKeySymbols(PlanBuilder p, List<String> groupingKeys)
    {
        return groupingKeys.stream()
                .map(key -> p.symbol(key, BIGINT))
                .toArray(Symbol[]::new);
    }

    private static ValuesNode valuesWithGroupingKeys(PlanBuilder p, List<String> groupingKeys, String... baseColumns)
    {
        ImmutableList.Builder<Symbol> columns = ImmutableList.builder();
        for (String column : baseColumns) {
            columns.add(p.symbol(column, BIGINT));
        }
        for (String groupingKey : groupingKeys) {
            columns.add(p.symbol(groupingKey, BIGINT));
        }
        return p.values(columns.build(), ImmutableList.of());
    }

    private static List<String> concat(List<String> first, String... rest)
    {
        return ImmutableList.<String>builder()
                .addAll(first)
                .add(rest)
                .build();
    }

    private static List<String> concat(List<String> first, List<String> second)
    {
        return ImmutableList.<String>builder()
                .addAll(first)
                .addAll(second)
                .build();
    }
}
