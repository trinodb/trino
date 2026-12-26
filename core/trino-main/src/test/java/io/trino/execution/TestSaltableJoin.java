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
package io.trino.execution;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.cost.StatsAndCosts;
import io.trino.operator.RetryPolicy;
import io.trino.spi.predicate.NullableValue;
import io.trino.sql.ir.Constant;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.DistributionType;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.UnnestNode;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static org.assertj.core.api.Assertions.assertThat;

final class TestSaltableJoin
{
    private static final Symbol A = new Symbol(BIGINT, "a");
    private static final Symbol B = new Symbol(BIGINT, "b");
    private static final Symbol V = new Symbol(BIGINT, "v");
    private static final Symbol X = new Symbol(BIGINT, "x");
    private static final Symbol Y = new Symbol(BIGINT, "y");
    private static final Symbol OTHER = new Symbol(BIGINT, "other");
    private static final Symbol MATCH = new Symbol(BOOLEAN, "match");
    private static final EquiJoinClause A_X = new EquiJoinClause(A, X);
    private static final EquiJoinClause B_Y = new EquiJoinClause(B, Y);
    private static final PlanFragmentId PROBE = new PlanFragmentId("probe");
    private static final PlanFragmentId SECOND_PROBE = new PlanFragmentId("second_probe");

    private final PlanBuilder builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);

    @Test
    void testJoins()
    {
        for (JoinType type : ImmutableList.of(INNER, LEFT)) {
            JoinNode join = join(type, PARTITIONED, probe(), A_X, B_Y);
            assertThat(find(join)).describedAs("%s join", type).contains(new SaltableJoin(join.getId(), ImmutableList.of(PROBE, SECOND_PROBE), ImmutableList.of(0, 2)));
        }
        for (JoinType type : ImmutableList.of(RIGHT, FULL)) {
            assertThat(find(join(type, PARTITIONED, probe(), A_X, B_Y))).describedAs("%s join", type).isEmpty();
        }
        assertThat(find(join(INNER, REPLICATED, probe(), A_X, B_Y))).isEmpty();
        assertThat(find(join(INNER, PARTITIONED, probe()))).describedAs("no criteria").isEmpty();
        assertThat(find(join(INNER, PARTITIONED, probe(), A_X, new EquiJoinClause(A, Y)))).describedAs("probe key used twice").isEmpty();

        SemiJoinNode semiJoin = semiJoin(SemiJoinNode.DistributionType.PARTITIONED);
        assertThat(find(semiJoin)).contains(new SaltableJoin(semiJoin.getId(), ImmutableList.of(PROBE, SECOND_PROBE), ImmutableList.of(0)));
        assertThat(find(semiJoin(SemiJoinNode.DistributionType.REPLICATED))).isEmpty();

        JoinNode join = join(INNER, PARTITIONED, probe(), A_X, B_Y);
        assertThat(SaltableJoin.find(fragment(join, FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of()))).describedAs("not hash partitioned").isEmpty();
        PlanNode withValues = builder.join(INNER, REPLICATED, join, builder.values(new PlanNodeId("scan"), OTHER), new EquiJoinClause(V, OTHER));
        assertThat(SaltableJoin.find(fragment(withValues, FIXED_HASH_DISTRIBUTION, ImmutableList.of(new PlanNodeId("scan"))))).describedAs("partitioned source").isEmpty();
    }

    @Test
    void testNodesAboveJoin()
    {
        JoinNode join = join(INNER, PARTITIONED, probe(), A_X, B_Y);
        Map<String, PlanNode> saltable = ImmutableMap.<String, PlanNode>builder()
                .put("output", builder.output(ImmutableList.of("v"), ImmutableList.of(V), join))
                .put("project", builder.project(Assignments.identity(V), join))
                .put("filter", builder.filter(TRUE, join))
                .put("unnest", builder.unnest(ImmutableList.of(V), ImmutableList.of(new UnnestNode.Mapping(A, ImmutableList.of(OTHER))), join))
                .put("local exchange", localExchange(REPARTITION, V, join))
                .put("partial aggregation", groupByKey(AggregationNode.Step.PARTIAL, join))
                .put("partial limit", builder.limit(10, true, ImmutableList.of(), join))
                .put("partial top n", builder.topN(10, ImmutableList.of(V), TopNNode.Step.PARTIAL, join))
                .put("replicated join", replicatedJoin(INNER, join))
                .put("replicated left join", replicatedJoin(LEFT, join))
                .buildOrThrow();
        saltable.forEach((name, root) -> assertThat(find(root).map(SaltableJoin::joinId)).describedAs(name).contains(join.getId()));

        Map<String, PlanNode> unsaltable = ImmutableMap.<String, PlanNode>builder()
                .put("group by the join key", groupByKey(AggregationNode.Step.SINGLE, join))
                .put("final aggregation", groupByKey(AggregationNode.Step.FINAL, join))
                .put("limit", builder.limit(10, join))
                .put("top n", builder.topN(10, ImmutableList.of(V), join))
                .put("second partitioned join", join(INNER, PARTITIONED, join, A_X))
                .put("build side of a replicated join", builder.join(INNER, REPLICATED, builder.values(OTHER), join, new EquiJoinClause(OTHER, V)))
                .put("mark distinct", builder.markDistinct(MATCH, ImmutableList.of(A, B), join))
                .put("union", builder.exchange(exchange -> exchange
                        .type(GATHER)
                        .scope(LOCAL)
                        .singleDistributionPartitioningScheme(V)
                        .addSource(join)
                        .addInputsSet(V)
                        .addSource(builder.values(OTHER))
                        .addInputsSet(OTHER)))
                .buildOrThrow();
        unsaltable.forEach((name, root) -> assertThat(find(root)).describedAs(name).isEmpty());
    }

    @Test
    void testNodesBelowJoin()
    {
        Symbol renamed = new Symbol(BIGINT, "renamed");
        RemoteSourceNode probe = probe();
        Map<String, PlanNode> saltable = ImmutableMap.<String, PlanNode>builder()
                .put("filter", builder.filter(TRUE, probe))
                .put("project", builder.project(Assignments.identity(B, A), probe))
                .put("unnest", builder.unnest(ImmutableList.of(A, B), ImmutableList.of(new UnnestNode.Mapping(V, ImmutableList.of(OTHER))), probe))
                .put("renames", builder.project(
                        Assignments.of(A, renamed.toSymbolReference(), B, B.toSymbolReference()),
                        builder.exchange(exchange -> exchange
                                .type(REPARTITION)
                                .scope(LOCAL)
                                .fixedHashDistributionPartitioningScheme(ImmutableList.of(renamed, B), ImmutableList.of(renamed))
                                .addSource(probe)
                                .addInputsSet(A, B))))
                .buildOrThrow();
        saltable.forEach((name, source) -> assertThat(find(join(INNER, PARTITIONED, source, A_X, B_Y)).map(SaltableJoin::probeKeyChannels)).describedAs(name).contains(ImmutableList.of(0, 2)));

        Map<String, PlanNode> unsaltable = ImmutableMap.<String, PlanNode>builder()
                .put("computed key", builder.project(Assignments.of(A, new Constant(BIGINT, 1L), B, B.toSymbolReference()), probe))
                .put("unnested key", builder.unnest(ImmutableList.of(A), ImmutableList.of(new UnnestNode.Mapping(V, ImmutableList.of(B))), remote(REPARTITION, A, V)))
                .put("aggregation", groupByKey(AggregationNode.Step.PARTIAL, probe))
                .put("replicated join", builder.join(INNER, REPLICATED, probe, builder.values(OTHER), new EquiJoinClause(V, OTHER)))
                .put("values", builder.values(A, B))
                .put("replicated probe", remote(REPLICATE, A, V, B))
                .buildOrThrow();
        unsaltable.forEach((name, source) -> assertThat(find(join(INNER, PARTITIONED, source, A_X, B_Y))).describedAs(name).isEmpty());
    }

    @Test
    void testKeyOrder()
    {
        SaltableJoin join = find(join(INNER, PARTITIONED, probe(), A_X, B_Y)).orElseThrow();
        // The source names its columns on its own. Only their positions line up with the join's.
        Symbol first = new Symbol(BIGINT, "first");
        Symbol second = new Symbol(BIGINT, "second");
        Symbol third = new Symbol(BIGINT, "third");
        List<Symbol> layout = ImmutableList.of(first, second, third);
        assertThat(join.keyOrder(probeSource(layout, false, first, third))).contains(ImmutableList.of(0, 1));
        assertThat(join.keyOrder(probeSource(layout, false, third, first))).contains(ImmutableList.of(1, 0));

        assertThat(join.keyOrder(probeSource(layout, false, first))).describedAs("a part of the keys").isEmpty();
        assertThat(join.keyOrder(probeSource(layout, false, first, second))).describedAs("not a key").isEmpty();
        assertThat(join.keyOrder(probeSource(layout, false, first, first))).describedAs("repeated key").isEmpty();
        Partitioning withConstant = Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(first, third))
                .translate(new Partitioning.Translator(
                        symbol -> symbol.equals(first) ? Optional.of(first) : Optional.empty(),
                        symbol -> Optional.of(NullableValue.of(symbol.type(), 1L)),
                        _ -> Optional.empty()))
                .orElseThrow();
        assertThat(join.keyOrder(probeSource(layout, false, withConstant))).describedAs("constant").isEmpty();

        SaltableJoin semiJoin = find(semiJoin(SemiJoinNode.DistributionType.PARTITIONED)).orElseThrow();
        assertThat(semiJoin.keyOrder(probeSource(layout, false, first))).contains(ImmutableList.of(0));
        assertThat(semiJoin.keyOrder(probeSource(layout, true, first))).describedAs("replicated nulls").isEmpty();
    }

    private PlanFragment probeSource(List<Symbol> layout, boolean replicateNullsAndAny, Symbol... arguments)
    {
        return probeSource(layout, replicateNullsAndAny, Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.copyOf(arguments)));
    }

    private PlanFragment probeSource(List<Symbol> layout, boolean replicateNullsAndAny, Partitioning partitioning)
    {
        return fragment(
                builder.values(layout.toArray(Symbol[]::new)),
                FIXED_ARBITRARY_DISTRIBUTION,
                ImmutableList.of(),
                new PartitioningScheme(partitioning, layout, replicateNullsAndAny, Optional.empty(), OptionalInt.empty(), OptionalInt.empty()));
    }

    private static Optional<SaltableJoin> find(PlanNode root)
    {
        return SaltableJoin.find(fragment(root, FIXED_HASH_DISTRIBUTION, ImmutableList.of()));
    }

    private static PlanFragment fragment(PlanNode root, PartitioningHandle partitioning, List<PlanNodeId> partitionedSources)
    {
        return fragment(root, partitioning, partitionedSources, new PartitioningScheme(Partitioning.create(FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of()), root.getOutputSymbols()));
    }

    private static PlanFragment fragment(PlanNode root, PartitioningHandle partitioning, List<PlanNodeId> partitionedSources, PartitioningScheme output)
    {
        return new PlanFragment(
                PROBE,
                root,
                ImmutableSet.of(),
                partitioning,
                OptionalInt.empty(),
                partitionedSources,
                output,
                OptionalInt.empty(),
                StatsAndCosts.empty(),
                ImmutableList.of(),
                ImmutableMap.of());
    }

    private RemoteSourceNode probe()
    {
        return remote(REPARTITION, A, V, B);
    }

    private RemoteSourceNode remote(ExchangeNode.Type type, Symbol... outputs)
    {
        return builder.remoteSource(ImmutableList.of(PROBE, SECOND_PROBE), ImmutableList.copyOf(outputs), Optional.empty(), type, RetryPolicy.NONE);
    }

    private JoinNode join(JoinType type, DistributionType distribution, PlanNode probe, EquiJoinClause... criteria)
    {
        RemoteSourceNode build = builder.remoteSource(ImmutableList.of(new PlanFragmentId("build")), ImmutableList.of(X, Y), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        return builder.join(type, distribution, probe, build, criteria);
    }

    private JoinNode replicatedJoin(JoinType type, PlanNode probe)
    {
        return builder.join(type, REPLICATED, probe, builder.remoteSource(ImmutableList.of(new PlanFragmentId("small")), ImmutableList.of(OTHER), Optional.empty(), REPLICATE, RetryPolicy.NONE), new EquiJoinClause(V, OTHER));
    }

    private SemiJoinNode semiJoin(SemiJoinNode.DistributionType distribution)
    {
        return builder.semiJoin(probe(), builder.values(X), A, X, MATCH, Optional.of(distribution));
    }

    private PlanNode localExchange(ExchangeNode.Type type, Symbol output, PlanNode source)
    {
        return builder.exchange(exchange -> exchange
                .type(type)
                .scope(LOCAL)
                .fixedHashDistributionPartitioningScheme(ImmutableList.of(output), ImmutableList.of(output))
                .addSource(source)
                .addInputsSet(output));
    }

    private PlanNode groupByKey(AggregationNode.Step step, PlanNode source)
    {
        return builder.aggregation(aggregation -> aggregation
                .source(source)
                .step(step)
                .singleGroupingSet(A, B));
    }
}
