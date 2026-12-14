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
package io.trino.sql.planner.runtimeconstraint;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.cost.StatsAndCosts;
import io.trino.operator.RetryPolicy;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.SubPlan;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SOURCE_DISTRIBUTION;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintDiscoveryScans.findDiscoveryScans;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintDiscoveryScans.hasRuntimeConstraintOrigin;
import static org.assertj.core.api.Assertions.assertThat;

final class TestRuntimeConstraintDiscoveryScans
{
    private final PlanBuilder builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);

    @Test
    void testScanWithoutOriginOpensAtOnce()
    {
        TableScanNode scan = scan();
        assertThat(findDiscoveryScans(subPlan("0", builder.limit(10, scan)), ImmutableSet.of())).isEmpty();
    }

    @Test
    void testBothInputsOfJoinNeedDiscovery()
    {
        TableScanNode probe = scan();
        TableScanNode build = scan();
        assertThat(findDiscoveryScans(subPlan("0", builder.join(JoinType.INNER, probe, build)), ImmutableSet.of()))
                .containsExactlyInAnyOrder(probe.getId(), build.getId());
    }

    @Test
    void testScanBelowJoinInConsumingFragmentNeedsDiscovery()
    {
        TableScanNode probe = scan();
        TableScanNode remoteScan = scan();
        SubPlan plan = new SubPlan(
                fragment("0", builder.join(JoinType.INNER, probe, remoteSource("1"))),
                ImmutableList.of(subPlan("1", remoteScan)));
        assertThat(findDiscoveryScans(plan, ImmutableSet.of()))
                .containsExactlyInAnyOrder(probe.getId(), remoteScan.getId());
    }

    @Test
    void testScanBelowFragmentWithoutOriginOpensAtOnce()
    {
        TableScanNode remoteScan = scan();
        SubPlan plan = new SubPlan(
                fragment("0", builder.limit(10, remoteSource("1"))),
                ImmutableList.of(subPlan("1", remoteScan)));
        assertThat(findDiscoveryScans(plan, ImmutableSet.of())).isEmpty();
    }

    @Test
    void testJoinBelowScanDoesNotMakeItNeedDiscovery()
    {
        // only origins above a scan can constrain it; a join in a fragment the scan's fragment consumes cannot
        TableScanNode scan = scan();
        TableScanNode joinedScan = scan();
        SubPlan plan = new SubPlan(
                fragment("0", builder.limit(10, scan)),
                ImmutableList.of(subPlan("1", builder.join(JoinType.INNER, joinedScan, scan()))));
        assertThat(findDiscoveryScans(plan, ImmutableSet.of())).doesNotContain(scan.getId()).contains(joinedScan.getId());
    }

    @Test
    void testIntegrationOrigin()
    {
        TableScanNode scan = scan();
        PlanNode root = builder.limit(10, scan);
        RuntimeConstraintOrigin limit = node -> node instanceof LimitNode;
        assertThat(findDiscoveryScans(subPlan("0", root), ImmutableSet.of())).isEmpty();
        assertThat(findDiscoveryScans(subPlan("0", root), Set.of(limit))).containsExactly(scan.getId());
    }

    @Test
    void testTopNOrigin()
    {
        // a single or partial TopN originates an ordering bound for its input
        Symbol key = builder.symbol("key");
        TableScanNode singleScan = builder.tableScan(ImmutableList.of(key), false);
        assertThat(findDiscoveryScans(subPlan("0", builder.topN(10, ImmutableList.of(key), singleScan)), ImmutableSet.of()))
                .containsExactly(singleScan.getId());
        TableScanNode partialScan = builder.tableScan(ImmutableList.of(key), false);
        assertThat(findDiscoveryScans(subPlan("0", builder.topN(10, ImmutableList.of(key), TopNNode.Step.PARTIAL, partialScan)), ImmutableSet.of()))
                .containsExactly(partialScan.getId());
        // a final TopN does not, as its bound cannot pass the partial TopN below it
        TableScanNode finalScan = builder.tableScan(ImmutableList.of(key), false);
        assertThat(findDiscoveryScans(subPlan("0", builder.topN(10, ImmutableList.of(key), TopNNode.Step.FINAL, finalScan)), ImmutableSet.of()))
                .isEmpty();
    }

    @Test
    void testOriginInAnyFragment()
    {
        SubPlan withoutOrigin = new SubPlan(
                fragment("0", builder.limit(10, remoteSource("1"))),
                ImmutableList.of(subPlan("1", scan())));
        assertThat(hasRuntimeConstraintOrigin(withoutOrigin, ImmutableSet.of())).isFalse();

        SubPlan joinInChild = new SubPlan(
                fragment("0", builder.limit(10, remoteSource("1"))),
                ImmutableList.of(subPlan("1", builder.join(JoinType.INNER, scan(), scan()))));
        assertThat(hasRuntimeConstraintOrigin(joinInChild, ImmutableSet.of())).isTrue();

        assertThat(hasRuntimeConstraintOrigin(withoutOrigin, Set.of(node -> node instanceof LimitNode))).isTrue();

        Symbol key = builder.symbol("key");
        SubPlan topN = subPlan("0", builder.topN(10, ImmutableList.of(key), builder.tableScan(ImmutableList.of(key), false)));
        assertThat(hasRuntimeConstraintOrigin(topN, ImmutableSet.of())).isTrue();
    }

    private TableScanNode scan()
    {
        return builder.tableScan(ImmutableList.of(), ImmutableMap.of());
    }

    private PlanNode remoteSource(String fragmentId)
    {
        return builder.remoteSource(ImmutableList.of(new PlanFragmentId(fragmentId)), ImmutableList.of(), Optional.empty(), ExchangeNode.Type.REPARTITION, RetryPolicy.NONE);
    }

    private static SubPlan subPlan(String fragmentId, PlanNode root)
    {
        return new SubPlan(fragment(fragmentId, root), ImmutableList.of());
    }

    private static PlanFragment fragment(String fragmentId, PlanNode root)
    {
        return new PlanFragment(
                new PlanFragmentId(fragmentId),
                root,
                ImmutableSet.of(),
                SOURCE_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(),
                new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), ImmutableList.of()),
                OptionalInt.empty(),
                StatsAndCosts.empty(),
                ImmutableList.of(),
                ImmutableMap.of());
    }
}
