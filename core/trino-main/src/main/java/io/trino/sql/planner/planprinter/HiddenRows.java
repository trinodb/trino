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
package io.trino.sql.planner.planprinter;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.graph.Traverser;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.StatsAndCosts;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AdaptivePlanNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.SimplePlanRewriter;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.v2.analysis.SecurityBarriers;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.SimplePlanRewriter.rewriteWith;
import static io.trino.sql.planner.v2.analysis.SecurityBarriers.isSecurityBarrier;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * Cuts a plan at its security barriers, for showing it to a user from whom row filters hide rows.
 * <p>
 * Whatever is below a barrier goes, with the fragments that only it reads. The estimates for the whole plan go too, because the
 * ones above a barrier derive from the statistics of the hidden rows, and a user could find those with predicates of their own.
 */
public final class HiddenRows
{
    private HiddenRows() {}

    /**
     * @param fragments the fragments of a plan, with the root first
     */
    public static List<PlanFragment> withoutHiddenRows(List<PlanFragment> fragments)
    {
        if (fragments.stream().map(PlanFragment::getRoot).noneMatch(SecurityBarriers::containsSecurityBarrier)) {
            return fragments;
        }
        Map<PlanFragmentId, PlanFragment> cutFragments = fragments.stream()
                .collect(toImmutableMap(PlanFragment::getId, HiddenRows::cutAtSecurityBarriers));
        Set<PlanFragmentId> visible = ImmutableSet.copyOf(Traverser.<PlanFragmentId>forGraph(id -> sourceFragments(cutFragments, id))
                .depthFirstPreOrder(fragments.getFirst().getId()));
        return fragments.stream()
                .map(PlanFragment::getId)
                .filter(visible::contains)
                .map(cutFragments::get)
                .collect(toImmutableList());
    }

    /**
     * Whether this is a barrier that the plan was cut at.
     */
    public static boolean isCut(PlanNode node)
    {
        return isSecurityBarrier(node) && ((FilterNode) node).getSource() instanceof ValuesNode;
    }

    public static boolean containsCut(PlanNode plan)
    {
        return searchFrom(plan)
                .where(HiddenRows::isCut)
                .matches();
    }

    /**
     * Cuts off the whole plan of a fragment that is below a barrier.
     */
    public static PlanFragment withoutPlan(PlanFragment fragment)
    {
        PlanNode root = fragment.getRoot();
        return withRoot(fragment, new ValuesNode(root.getId(), root.getOutputSymbols()));
    }

    /**
     * The size of rows with typical values. The measured size of visible rows tells about the hidden ones, which are in the same
     * batches and dictionaries.
     */
    public static DataSize typicalSize(long positions, Collection<Symbol> symbols)
    {
        return succinctBytes((long) PlanNodeStatsEstimate.builder()
                .setOutputRowCount(positions)
                .build()
                .getOutputSizeInBytes(symbols));
    }

    /**
     * Returns the statistics of the nodes above the barriers and of the barriers themselves. Those that may have read from a
     * barrier have typical sizes, and no details about their operators.
     */
    static Map<PlanNodeId, PlanNodeStats> withoutHiddenRows(Map<PlanNodeId, PlanNodeStats> stats, List<PlanFragment> cutFragments)
    {
        return cutFragments.stream()
                .flatMap(fragment -> searchFrom(fragment.getRoot())
                        .recurseOnlyWhen(node -> !isCut(node))
                        .findAll().stream())
                .filter(node -> stats.containsKey(node.getId()))
                .collect(toImmutableMap(PlanNode::getId, node -> withoutHiddenRows(stats.get(node.getId()), node)));
    }

    private static PlanNodeStats withoutHiddenRows(PlanNodeStats stats, PlanNode node)
    {
        boolean readsBarrier = searchFrom(node)
                .where(source -> isCut(source) || source instanceof RemoteSourceNode)
                .matches();
        if (!readsBarrier) {
            return stats;
        }
        DataSize noData = DataSize.ofBytes(0);
        long outputPositions = stats.getPlanNodeOutputPositions();
        return new PlanNodeStats(
                stats.getPlanNodeId(),
                stats.getPlanNodeScheduledTime(),
                stats.getPlanNodeCpuTime(),
                stats.getPlanNodeBlockedTime(),
                isCut(node) ? outputPositions : stats.getPlanNodeInputPositions(),
                noData,
                noData,
                new Duration(0, NANOSECONDS),
                outputPositions,
                typicalSize(outputPositions, node.getOutputSymbols()),
                noData,
                ImmutableMap.of(),
                Metrics.EMPTY);
    }

    private static PlanFragment cutAtSecurityBarriers(PlanFragment fragment)
    {
        return withRoot(fragment, rewriteWith(new Cutter(), fragment.getRoot()));
    }

    private static PlanFragment withRoot(PlanFragment fragment, PlanNode root)
    {
        return new PlanFragment(
                fragment.getId(),
                root,
                fragment.getSymbols(),
                fragment.getPartitioning(),
                fragment.getPartitionCount(),
                fragment.getPartitionedSources(),
                fragment.getOutputPartitioningScheme(),
                fragment.getOutputSkewedBucketCount(),
                StatsAndCosts.empty(),
                fragment.getActiveCatalogs(),
                fragment.getLanguageFunctions());
    }

    private static List<PlanFragmentId> sourceFragments(Map<PlanFragmentId, PlanFragment> fragments, PlanFragmentId id)
    {
        PlanFragment fragment = fragments.get(id);
        if (fragment == null) {
            return ImmutableList.of();
        }
        return fragment.getRemoteSourceNodes().stream()
                .flatMap(remoteSource -> remoteSource.getSourceFragmentIds().stream())
                .collect(toImmutableList());
    }

    private static class Cutter
            extends SimplePlanRewriter<Void>
    {
        @Override
        public PlanNode visitFilter(FilterNode node, RewriteContext<Void> context)
        {
            if (isSecurityBarrier(node)) {
                PlanNode source = node.getSource();
                return node.replaceChildren(ImmutableList.of(new ValuesNode(source.getId(), source.getOutputSymbols())));
            }
            return context.defaultRewrite(node);
        }

        @Override
        public PlanNode visitAdaptivePlanNode(AdaptivePlanNode node, RewriteContext<Void> context)
        {
            return new AdaptivePlanNode(node.getId(), context.rewrite(node.getInitialPlan()), node.getInitialSymbols(), context.rewrite(node.getCurrentPlan()));
        }
    }
}
