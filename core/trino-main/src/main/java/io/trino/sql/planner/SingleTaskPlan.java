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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.metadata.Split;
import io.trino.spi.HostAddress;
import io.trino.spi.SplitWeight;
import io.trino.sql.planner.Partitioning.ArgumentBinding;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.OffsetNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SimplePlanRewriter;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SystemSessionProperties.getMinInputRowsPerTask;
import static io.trino.SystemSessionProperties.getMinInputSizePerTask;
import static io.trino.SystemSessionProperties.getQueryMaxMemoryPerNode;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_PASSTHROUGH_DISTRIBUTION;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static java.util.Objects.requireNonNull;

/**
 * The plan of a query that reads a single table, with its remote exchanges replaced by local ones, so that one task can run all of it.
 */
public final class SingleTaskPlan
{
    // nodes that compute the same result when one task processes all rows
    private static final Set<Class<? extends PlanNode>> SUPPORTED_NODES = ImmutableSet.of(
            AggregationNode.class,
            DistinctLimitNode.class,
            EnforceSingleRowNode.class,
            ExchangeNode.class,
            FilterNode.class,
            GroupIdNode.class,
            LimitNode.class,
            MarkDistinctNode.class,
            OffsetNode.class,
            OutputNode.class,
            ProjectNode.class,
            RowNumberNode.class,
            SortNode.class,
            TopNNode.class,
            TopNRankingNode.class,
            ValuesNode.class,
            WindowNode.class);

    private final Plan plan;
    private final boolean requiresSmallSplits;

    private SingleTaskPlan(Plan plan, boolean requiresSmallSplits)
    {
        this.plan = requireNonNull(plan, "plan is null");
        this.requiresSmallSplits = requiresSmallSplits;
    }

    /**
     * Returns the single-task form of a distributed plan, or empty when the plan already runs as one stage, does not read exactly one
     * table, contains an unsupported node or exchange, or is expected to read more data than one task should process.
     */
    public static Optional<SingleTaskPlan> create(Session session, Plan plan)
    {
        PlanNode root = plan.getRoot();
        if (searchFrom(root).where(node -> !isSupported(node)).matches() ||
                !searchFrom(root).where(SingleTaskPlan::isRemoteExchange).matches()) {
            return Optional.empty();
        }
        List<PlanNode> tableScans = searchFrom(root).whereIsInstanceOfAny(TableScanNode.class).findAll();
        if (tableScans.size() != 1) {
            return Optional.empty();
        }

        PlanNode tableScan = tableScans.getFirst();
        PlanNodeStatsEstimate statistics = plan.getStatsAndCosts().getStats().getOrDefault(tableScan.getId(), PlanNodeStatsEstimate.unknown());
        double rows = statistics.getOutputRowCount();
        double size = statistics.getOutputSizeInBytes(tableScan.getOutputSymbols());
        // comparisons with an unknown statistic, which is NaN, are false
        if (rows > getMinInputRowsPerTask(session) || size > getMinInputSizePerTask(session).toBytes()) {
            return Optional.empty();
        }
        boolean accumulates = searchFrom(root).where(SingleTaskPlan::isAccumulating).matches();
        // operators generally do not keep more in memory than twice the size of their input
        if (accumulates && size * 2 > getQueryMaxMemoryPerNode(session).toBytes()) {
            return Optional.empty();
        }

        return Optional.of(new SingleTaskPlan(
                new Plan(SimplePlanRewriter.rewriteWith(new Rewriter(), root), plan.getStatsAndCosts()),
                accumulates && statistics.isOutputRowCountUnknown()));
    }

    public Plan getPlan()
    {
        return plan;
    }

    /**
     * Returns whether one task can run this plan over all splits of the table.
     */
    public boolean canProcess(List<Split> splits)
    {
        Set<List<HostAddress>> requiredAddresses = splits.stream()
                .filter(split -> !split.isRemotelyAccessible())
                .map(Split::getAddresses)
                .collect(toImmutableSet());
        if (requiredAddresses.size() > 1) {
            return false;
        }
        // Without table statistics, only the split weights bound the input. A connector that does not know the size of its splits gives
        // each the standard weight, so even one such split can be a huge table.
        return !requiresSmallSplits ||
                SplitWeight.rawValueSum(splits, Split::getSplitWeight) < SplitWeight.standard().getRawValue();
    }

    private static boolean isSupported(PlanNode node)
    {
        if (node instanceof TableScanNode tableScan) {
            return !tableScan.isUseConnectorNodePartitioning();
        }
        if (isRemoteExchange(node)) {
            return isSupportedRemoteExchange((ExchangeNode) node);
        }
        return SUPPORTED_NODES.contains(node.getClass());
    }

    private static boolean isRemoteExchange(PlanNode node)
    {
        return node instanceof ExchangeNode exchange && exchange.getScope() == REMOTE;
    }

    private static boolean isSupportedRemoteExchange(ExchangeNode exchange)
    {
        if (exchange.getType() == GATHER) {
            return true;
        }
        PartitioningScheme scheme = exchange.getPartitioningScheme();
        return exchange.getType() == REPARTITION &&
                isSystemRepartitioning(exchange) &&
                !scheme.isReplicateNullsAndAny() &&
                // a local exchange cannot partition on a constant
                scheme.getPartitioning().getArguments().stream().allMatch(ArgumentBinding::isVariable);
    }

    private static boolean isSystemRepartitioning(ExchangeNode exchange)
    {
        PartitioningHandle handle = exchange.getPartitioningScheme().getPartitioning().getHandle();
        return handle.equals(FIXED_HASH_DISTRIBUTION) || handle.equals(FIXED_ARBITRARY_DISTRIBUTION);
    }

    /**
     * Returns whether the memory of the node grows with the number of its input rows, so the distributed plan spreads it over the cluster.
     */
    private static boolean isAccumulating(PlanNode node)
    {
        return switch (node) {
            case AggregationNode aggregation -> !aggregation.getGroupingKeys().isEmpty();
            case MarkDistinctNode _, RowNumberNode _, SortNode _, TopNRankingNode _, WindowNode _ -> true;
            default -> false;
        };
    }

    private static class Rewriter
            extends SimplePlanRewriter<Void>
    {
        @Override
        public PlanNode visitExchange(ExchangeNode node, RewriteContext<Void> context)
        {
            ExchangeNode exchange = (ExchangeNode) context.defaultRewrite(node);
            if (exchange.getScope() == REMOTE) {
                exchange = toLocalExchange(exchange);
            }
            if (exchange.getSources().size() != 1 || !(exchange.getSources().getFirst() instanceof ExchangeNode source) || source.getScope() != LOCAL) {
                return exchange;
            }

            // a remote exchange often sits next to a local one, and one of the two is enough
            if (exchange.getType() == GATHER && source.getType() == GATHER && isIdentity(exchange) &&
                    (exchange.getOrderingScheme().isEmpty() || exchange.getOrderingScheme().equals(source.getOrderingScheme()))) {
                return source;
            }
            if (exchange.getType() == REPARTITION && source.getType() == REPARTITION &&
                    isSystemRepartitioning(exchange) && isSystemRepartitioning(source) &&
                    source.getSources().size() == 1 && isIdentity(source)) {
                return exchange.replaceChildren(source.getSources());
            }
            return exchange;
        }

        private static ExchangeNode toLocalExchange(ExchangeNode exchange)
        {
            Partitioning partitioning = exchange.getPartitioningScheme().getPartitioning();
            if (exchange.getOrderingScheme().isPresent()) {
                partitioning = Partitioning.create(FIXED_PASSTHROUGH_DISTRIBUTION, ImmutableList.of());
            }
            return new ExchangeNode(
                    exchange.getId(),
                    exchange.getType(),
                    LOCAL,
                    new PartitioningScheme(partitioning, exchange.getOutputSymbols()),
                    exchange.getSources(),
                    exchange.getInputs(),
                    exchange.getOrderingScheme());
        }

        private static boolean isIdentity(ExchangeNode exchange)
        {
            return exchange.getInputs().getFirst().equals(exchange.getOutputSymbols()) &&
                    exchange.getSources().getFirst().getOutputSymbols().equals(exchange.getOutputSymbols());
        }
    }
}
