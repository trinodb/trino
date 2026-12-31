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
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.IndexJoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.SpatialJoinNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.rowpattern.ir.IrLabel;
import org.junit.jupiter.api.Test;

import java.util.function.BiFunction;

import static io.trino.SystemSessionProperties.JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.planner.assertions.PlanMatchPattern.aggregation;
import static io.trino.sql.planner.assertions.PlanMatchPattern.exchange;
import static io.trino.sql.planner.assertions.PlanMatchPattern.join;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.RowsPerMatch.ALL_SHOW_EMPTY;
import static io.trino.sql.planner.plan.SkipToPosition.NEXT;
import static java.lang.Double.NaN;

public class TestUseNonPartitionedJoinLookupSource
        extends BaseRuleTest
{
    @Test
    public void testLocalGatheringExchangeNotChanged()
    {
        tester().assertThat(new UseNonPartitionedJoinLookupSource())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    return p.join(
                            INNER,
                            p.values(a),
                            p.gatheringExchange(LOCAL, p.values(b)));
                })
                .doesNotFire();
    }

    @Test
    public void testLocalRepartitioningExchangeChangedToGather()
    {
        tester().assertThat(new UseNonPartitionedJoinLookupSource())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    return p.join(
                            INNER,
                            p.values(a),
                            repartitioningExchange(p, b, p.values(b)));
                })
                .matches(
                        join(INNER, builder -> builder
                                .left(values("a"))
                                .right(exchange(LOCAL, GATHER, values("b")))));
    }

    @Test
    public void testGatherAddedAboveAggregationOverLocalRepartitioningExchange()
    {
        tester().assertThat(new UseNonPartitionedJoinLookupSource())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    return p.join(
                            INNER,
                            p.values(a),
                            p.aggregation(aggregation -> aggregation
                                    .singleGroupingSet(b)
                                    .source(repartitioningExchange(p, b, p.values(b)))));
                })
                .matches(
                        join(INNER, builder -> builder
                                .left(values("a"))
                                .right(exchange(LOCAL, GATHER,
                                        aggregation(ImmutableMap.of(),
                                                exchange(LOCAL, REPARTITION, values("b")))))));
    }

    @Test
    public void testAggregationOverLocalRepartitioningExchangeNotChangedIfBuildSideTooBig()
    {
        tester()
                .assertThat(new UseNonPartitionedJoinLookupSource())
                .overrideStats("source", PlanNodeStatsEstimate.builder()
                        .setOutputRowCount(5_000_001)
                        .build())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    return p.join(
                            INNER,
                            p.values(a),
                            p.aggregation(aggregation -> aggregation
                                    .singleGroupingSet(b)
                                    .source(repartitioningExchange(p, b, p.values(new PlanNodeId("source"), b)))));
                })
                .doesNotFire();
    }

    @Test
    public void testLeftRepartitionNotChanged()
    {
        tester().assertThat(new UseNonPartitionedJoinLookupSource())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    return p.join(
                            INNER,
                            repartitioningExchange(p, a, p.values(a)),
                            p.values(b));
                })
                .doesNotFire();
    }

    @Test
    public void testRepartitioningExchangeNotChangedIfBuildSideTooBig()
    {
        tester()
                .assertThat(new UseNonPartitionedJoinLookupSource())
                .overrideStats("source", PlanNodeStatsEstimate.builder()
                        .setOutputRowCount(5_000_001)
                        .build())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    return p.join(
                            INNER,
                            p.values(a),
                            repartitioningExchange(p, b, p.values(new PlanNodeId("source"), b)));
                })
                .doesNotFire();
    }

    @Test
    public void testRepartitioningExchangeNotChangedIfRuleDisabled()
    {
        tester().assertThat(new UseNonPartitionedJoinLookupSource())
                .setSystemProperty(JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT, "0")
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    return p.join(
                            INNER,
                            p.values(a),
                            repartitioningExchange(p, b, p.values(b)));
                })
                .doesNotFire();
    }

    @Test
    public void testRepartitioningExchangeNotChangedIfBuildSideContainsJoin()
    {
        tester()
                .assertThat(new UseNonPartitionedJoinLookupSource())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    Symbol c = p.symbol("c");
                    return p.join(
                            INNER,
                            p.values(a),
                            repartitioningExchange(p, b, p.join(INNER, p.values(c), p.values(b))));
                })
                .doesNotFire();
    }

    @Test
    public void testRepartitioningExchangeNotChangedIfBuildSideContainsUnnest()
    {
        tester()
                .assertThat(new UseNonPartitionedJoinLookupSource())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    Symbol c = p.symbol("c");
                    return p.join(
                            INNER,
                            p.values(a),
                            repartitioningExchange(p, b, p.unnest(
                                    ImmutableList.of(),
                                    ImmutableList.of(new UnnestNode.Mapping(c, ImmutableList.of(b))),
                                    p.values(c))));
                })
                .doesNotFire();
    }

    @Test
    public void testRepartitioningExchangeNotChangedIfBuildSideContainsTableFunction()
    {
        tester()
                .assertThat(new UseNonPartitionedJoinLookupSource())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    return p.join(
                            INNER,
                            p.values(a),
                            repartitioningExchange(p, b, p.tableFunctionProcessor(function -> function
                                    .name("test_function")
                                    .properOutputs(b))));
                })
                .doesNotFire();
    }

    @Test
    public void testAggregationOverLocalRepartitioningExchangeNotChangedIfBuildSideContainsTableFunction()
    {
        tester()
                .assertThat(new UseNonPartitionedJoinLookupSource())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    Symbol c = p.symbol("c");
                    return p.join(
                            INNER,
                            p.values(a),
                            p.aggregation(aggregation -> aggregation
                                    .singleGroupingSet(b)
                                    .source(repartitioningExchange(p, b, p.tableFunctionProcessor(function -> function
                                            .name("test_function")
                                            .properOutputs(b)
                                            .source(p.values(c)))))));
                })
                .doesNotFire();
    }

    @Test
    public void testAggregationOverLocalRepartitioningExchangeNotChangedIfBuildSideContainsSpatialJoin()
    {
        assertAggregationOverLocalRepartitioningExchangeNotChanged((p, b) -> p.spatialJoin(
                SpatialJoinNode.Type.INNER,
                p.values(b),
                p.values(p.symbol("c")),
                ImmutableList.of(b),
                TRUE));
    }

    @Test
    public void testAggregationOverLocalRepartitioningExchangeNotChangedIfBuildSideContainsIndexJoin()
    {
        assertAggregationOverLocalRepartitioningExchangeNotChanged((p, b) -> new IndexJoinNode(
                new PlanNodeId("index_join"),
                IndexJoinNode.Type.INNER,
                p.values(b),
                p.values(p.symbol("c")),
                ImmutableList.of()));
    }

    @Test
    public void testAggregationOverLocalRepartitioningExchangeNotChangedIfBuildSideContainsGroupId()
    {
        assertAggregationOverLocalRepartitioningExchangeNotChanged((p, b) -> p.groupId(
                ImmutableList.of(ImmutableList.of(b), ImmutableList.of()),
                ImmutableList.of(),
                p.symbol("group_id"),
                p.values(b)));
    }

    @Test
    public void testAggregationOverLocalRepartitioningExchangeNotChangedIfBuildSideContainsPatternRecognition()
    {
        assertAggregationOverLocalRepartitioningExchangeNotChanged((p, b) -> p.patternRecognition(builder -> builder
                .rowsPerMatch(ALL_SHOW_EMPTY)
                .skipTo(NEXT)
                .pattern(new IrLabel("X"))
                .addVariableDefinition(new IrLabel("X"), TRUE)
                .source(p.values(b))));
    }

    @Test
    public void testRepartitioningExchangeNotChangedIfBuildSideRowCountUnknown()
    {
        tester()
                .assertThat(new UseNonPartitionedJoinLookupSource())
                .overrideStats("source", PlanNodeStatsEstimate.builder()
                        .setOutputRowCount(NaN)
                        .build())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    return p.join(
                            INNER,
                            p.values(a),
                            repartitioningExchange(p, b, p.values(new PlanNodeId("source"), b)));
                })
                .doesNotFire();
    }

    private void assertAggregationOverLocalRepartitioningExchangeNotChanged(BiFunction<PlanBuilder, Symbol, PlanNode> source)
    {
        tester()
                .assertThat(new UseNonPartitionedJoinLookupSource())
                .on(p -> {
                    Symbol a = p.symbol("a");
                    Symbol b = p.symbol("b");
                    return p.join(
                            INNER,
                            p.values(a),
                            p.aggregation(aggregation -> aggregation
                                    .singleGroupingSet(b)
                                    .source(repartitioningExchange(p, b, source.apply(p, b)))));
                })
                .doesNotFire();
    }

    private ExchangeNode repartitioningExchange(PlanBuilder p, Symbol symbol, PlanNode source)
    {
        return p.exchange(builder -> builder
                .type(REPARTITION)
                .scope(LOCAL)
                .fixedHashDistributionPartitioningScheme(ImmutableList.of(symbol), ImmutableList.of(symbol))
                .addSource(source)
                .addInputsSet(symbol));
    }
}
