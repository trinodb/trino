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
package io.trino.operator.join;

import com.google.common.collect.ImmutableList;
import io.trino.Session;
import io.trino.operator.RetryPolicy;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.optimizations.PlanNodeSearcher;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.DynamicFilterSourceNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import it.unimi.dsi.fastutil.objects.ObjectArrayList;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static io.trino.SystemSessionProperties.isEnableBloomDynamicFiltering;
import static io.trino.SystemSessionProperties.isEnableDynamicFiltering;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.RIGHT;

/**
 * This class must be public as it is accessed via join compiler reflection.
 */
public final class JoinUtils
{
    private JoinUtils() {}

    public static List<Page> channelsToPages(List<ObjectArrayList<Block>> channels)
    {
        if (channels.isEmpty()) {
            return ImmutableList.of();
        }

        int pagesCount = channels.get(0).size();
        ImmutableList.Builder<Page> pagesBuilder = ImmutableList.builderWithExpectedSize(pagesCount);
        for (int pageIndex = 0; pageIndex < pagesCount; ++pageIndex) {
            Block[] blocks = new Block[channels.size()];
            for (int channelIndex = 0; channelIndex < blocks.length; ++channelIndex) {
                blocks[channelIndex] = channels.get(channelIndex).get(pageIndex);
            }
            pagesBuilder.add(new Page(blocks));
        }
        return pagesBuilder.build();
    }

    public static OptionalInt getSingleBigintJoinChannel(List<Integer> joinChannels, List<Type> types)
    {
        if (joinChannels.size() == 1 && types.get(getOnlyElement(joinChannels)) == BIGINT) {
            return OptionalInt.of(getOnlyElement(joinChannels));
        }
        return OptionalInt.empty();
    }

    public static boolean pageMayHaveNull(Page page)
    {
        for (int channel = 0; channel < page.getChannelCount(); channel++) {
            if (page.getBlock(channel).mayHaveNull()) {
                return true;
            }
        }
        return false;
    }

    public static boolean rowContainsNull(Page page, int position)
    {
        for (int channel = 0; channel < page.getChannelCount(); channel++) {
            if (page.getBlock(channel).isNull(position)) {
                return true;
            }
        }
        return false;
    }

    public static boolean isBuildSideReplicated(PlanNode node)
    {
        checkArgument(node instanceof JoinNode || node instanceof SemiJoinNode);
        if (node instanceof JoinNode joinNode) {
            return PlanNodeSearcher.searchFrom(joinNode.getRight())
                    .recurseOnlyWhen(planNode -> planNode instanceof ProjectNode ||
                            isLocalRepartitionExchange(planNode) ||
                            isLocalGatherExchange(planNode))  // used in cross join case
                    .where(planNode -> isRemoteReplicatedExchange(planNode) || isRemoteReplicatedSourceNode(planNode))
                    .matches();
        }
        return PlanNodeSearcher.searchFrom(((SemiJoinNode) node).getFilteringSource())
                .recurseOnlyWhen(planNode -> planNode instanceof ProjectNode ||
                        isLocalGatherExchange(planNode))
                .where(joinNode -> isRemoteReplicatedExchange(joinNode) || isRemoteReplicatedSourceNode(joinNode))
                .matches();
    }

    public static Map<DynamicFilterId, Symbol> getJoinDynamicFilters(JoinNode joinNode)
    {
        List<PlanNode> dynamicFilterSourceNodes = PlanNodeSearcher.searchFrom(joinNode.getRight())
                .where(DynamicFilterSourceNode.class::isInstance)
                .recurseOnlyWhen(JoinUtils::isDynamicFilterSourcePassThrough)
                .findAll();
        Map<DynamicFilterId, Symbol> dynamicFilters = joinNode.getDynamicFilters();
        // This method maybe called before AddJoinDynamicFilterSource has rewritten join dynamic filters to DynamicFilterSourceNode
        if (dynamicFilterSourceNodes.isEmpty()) {
            return dynamicFilters;
        }
        verify(dynamicFilters.isEmpty(),
                "Dynamic filters %s present in a join with a DynamicFilterSourceNode on it's build side",
                dynamicFilters);
        verify(dynamicFilterSourceNodes.size() == 1, "Expected only 1 dynamic filter source node");
        return ((DynamicFilterSourceNode) getOnlyElement(dynamicFilterSourceNodes)).getDynamicFilters();
    }

    public static Optional<DynamicFilterId> getSemiJoinDynamicFilterId(SemiJoinNode semiJoinNode)
    {
        List<PlanNode> dynamicFilterSourceNodes = PlanNodeSearcher.searchFrom(semiJoinNode.getFilteringSource())
                .where(DynamicFilterSourceNode.class::isInstance)
                .recurseOnlyWhen(JoinUtils::isDynamicFilterSourcePassThrough)
                .findAll();
        Optional<DynamicFilterId> dynamicFilterId = semiJoinNode.getDynamicFilterId();
        // This method maybe called before AddSemiJoinDynamicFilterSource has rewritten join dynamic filters to DynamicFilterSourceNode
        if (dynamicFilterSourceNodes.isEmpty()) {
            return dynamicFilterId;
        }
        verify(dynamicFilterId.isEmpty(),
                "Dynamic filter %s present in a semi join with a DynamicFilterSourceNode on it's filtering source side",
                dynamicFilterId);
        verify(dynamicFilterSourceNodes.size() == 1, "Expected only 1 dynamic filter source node");
        return Optional.of(getOnlyElement(((DynamicFilterSourceNode) getOnlyElement(dynamicFilterSourceNodes)).getDynamicFilters().keySet()));
    }

    /// Whether the session's partitioned joins filter their probe sides with Bloom filters: dynamic filtering and Bloom
    /// dynamic filtering are enabled, and the query runs without retries, whose attempts would need separate generations
    /// of filters. Only then do the query's tasks exchange runtime constraints.
    public static boolean isBloomFilterJoinEnabled(Session session)
    {
        return isEnableDynamicFiltering(session) && isEnableBloomDynamicFiltering(session) && getRetryPolicy(session) == RetryPolicy.NONE;
    }

    /// Whether the join's tasks can drop, before the probe side is shuffled to them, the probe rows that match no build row,
    /// by a Bloom filter of each task's build keys: an inner or right join, which drops unmatched probe rows, partitioned on
    /// equi-join keys whose probe and build types are equal, as the probe side's partitioner hashes the probe keys.
    public static boolean isBloomFilterJoin(JoinNode node)
    {
        return (node.getType() == INNER || node.getType() == RIGHT) &&
                node.getDistributionType().orElse(null) == JoinNode.DistributionType.PARTITIONED &&
                !node.getCriteria().isEmpty() &&
                node.getCriteria().stream().allMatch(clause -> clause.getLeft().type().equals(clause.getRight().type()));
    }

    /// The partitioned semi joins of the plan that can drop their unmatched source rows with a Bloom filter before the
    /// source is shuffled to them: those under a filter that requires their output to be true, so that the filter drops
    /// every row the semi join does not match.
    public static Set<PlanNodeId> findBloomFilterSemiJoins(PlanNode plan)
    {
        return PlanNodeSearcher.searchFrom(plan)
                .where(JoinUtils::isBloomFilterSemiJoinFilter)
                .findAll().stream()
                .map(filter -> ((FilterNode) filter).getSource().getId())
                .collect(toImmutableSet());
    }

    /// Whether some join of the plan can drop its unmatched probe rows with Bloom filters.
    public static boolean hasBloomFilterJoin(PlanNode plan)
    {
        return PlanNodeSearcher.searchFrom(plan)
                .where(node -> (node instanceof JoinNode join && isBloomFilterJoin(join)) || isBloomFilterSemiJoinFilter(node))
                .matches();
    }

    private static boolean isBloomFilterSemiJoinFilter(PlanNode node)
    {
        return node instanceof FilterNode filter &&
                filter.getSource() instanceof SemiJoinNode semiJoin &&
                semiJoin.getDistributionType().orElse(null) == SemiJoinNode.DistributionType.PARTITIONED &&
                semiJoin.getSourceJoinSymbol().type().equals(semiJoin.getFilteringSourceJoinSymbol().type()) &&
                extractConjuncts(filter.getPredicate()).contains(semiJoin.getSemiJoinOutput().toSymbolReference());
    }

    // Keep in sync with AddDynamicFilterSource.canAddDynamicFilterSource, which decides how far the source node can be pushed
    private static boolean isDynamicFilterSourcePassThrough(PlanNode node)
    {
        return node instanceof ExchangeNode || node instanceof ProjectNode || node instanceof AssignUniqueId;
    }

    private static boolean isRemoteReplicatedExchange(PlanNode node)
    {
        if (!(node instanceof ExchangeNode exchangeNode)) {
            return false;
        }

        return exchangeNode.getScope() == REMOTE && exchangeNode.getType() == REPLICATE;
    }

    private static boolean isRemoteReplicatedSourceNode(PlanNode node)
    {
        if (!(node instanceof RemoteSourceNode remoteSourceNode)) {
            return false;
        }

        return remoteSourceNode.getExchangeType() == REPLICATE;
    }

    private static boolean isLocalRepartitionExchange(PlanNode node)
    {
        if (!(node instanceof ExchangeNode exchangeNode)) {
            return false;
        }

        return exchangeNode.getScope() == LOCAL && exchangeNode.getType() == REPARTITION;
    }

    private static boolean isLocalGatherExchange(PlanNode node)
    {
        if (!(node instanceof ExchangeNode exchangeNode)) {
            return false;
        }

        return exchangeNode.getScope() == LOCAL && exchangeNode.getType() == GATHER;
    }
}
