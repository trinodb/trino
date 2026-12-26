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
import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Partitioning.ArgumentBinding;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.UnnestNode;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static java.util.Objects.requireNonNull;

/**
 * A partitioned join whose probe rows may go to any task that has the build rows of their key, because nothing else in
 * its fragment relies on rows with equal keys being in one task.
 * <p>
 * Keys travel between the coordinator and tasks in the order of the partitioning arguments of the probe side, which the
 * tasks of the join do not know. {@link #keyOrder} gives the join criterion of each argument, and every request that
 * carries a key carries that order.
 *
 * @param joinId the {@link JoinNode} or {@link SemiJoinNode}
 * @param probeSources the fragments that produce the probe rows
 * @param probeKeyChannels for each join criterion, its probe key's position in the output of the probe sources
 */
public record SaltableJoin(PlanNodeId joinId, List<PlanFragmentId> probeSources, List<Integer> probeKeyChannels)
{
    public SaltableJoin
    {
        requireNonNull(joinId, "joinId is null");
        probeSources = ImmutableList.copyOf(probeSources);
        probeKeyChannels = ImmutableList.copyOf(probeKeyChannels);
    }

    /**
     * Finds the join of a fragment whose probe rows can be salted. A plan node this does not know rules the fragment out.
     */
    public static Optional<SaltableJoin> find(PlanFragment fragment)
    {
        if (!fragment.getPartitioning().equals(FIXED_HASH_DISTRIBUTION) || !fragment.getPartitionedSources().isEmpty()) {
            return Optional.empty();
        }
        return findJoin(fragment.getRoot());
    }

    /**
     * Returns the join criterion of each partitioning argument of a probe source, or empty if the source does not
     * partition its rows by exactly the join keys. The join can be salted only when every probe source has an order.
     */
    public Optional<List<Integer>> keyOrder(PlanFragment probeSource)
    {
        checkArgument(probeSources.contains(probeSource.getId()), "Fragment %s is not a probe source of join %s", probeSource.getId(), joinId);
        PartitioningScheme scheme = probeSource.getOutputPartitioningScheme();
        List<ArgumentBinding> arguments = scheme.getPartitioning().getArguments();
        if (!scheme.getPartitioning().getHandle().equals(FIXED_HASH_DISTRIBUTION)
                || scheme.isReplicateNullsAndAny()
                || arguments.size() != probeKeyChannels.size()
                || !arguments.stream().allMatch(ArgumentBinding::isVariable)) {
            return Optional.empty();
        }
        List<Integer> order = arguments.stream()
                .map(argument -> probeKeyChannels.indexOf(scheme.getOutputLayout().indexOf(argument.getColumn())))
                .collect(toImmutableList());
        if (order.contains(-1) || ImmutableSet.copyOf(order).size() != order.size()) {
            return Optional.empty();
        }
        return Optional.of(order);
    }

    // Walks through nodes that treat each row alone, or whose result a later stage completes
    private static Optional<SaltableJoin> findJoin(PlanNode node)
    {
        return switch (node) {
            case OutputNode output -> findJoin(output.getSource());
            case ProjectNode project -> findJoin(project.getSource());
            case FilterNode filter -> findJoin(filter.getSource());
            case UnnestNode unnest -> findJoin(unnest.getSource());
            case ExchangeNode exchange when isLocalPassThrough(exchange) -> findJoin(getOnlyElement(exchange.getSources()));
            case AggregationNode aggregation when aggregation.getStep() == AggregationNode.Step.PARTIAL -> findJoin(aggregation.getSource());
            case LimitNode limit when limit.isPartial() && !limit.isWithTies() && !limit.requiresPreSortedInputs() -> findJoin(limit.getSource());
            case TopNNode topN when topN.getStep() == TopNNode.Step.PARTIAL -> findJoin(topN.getSource());
            case JoinNode join when join.getType() == INNER || join.getType() == LEFT -> {
                if (join.getDistributionType().equals(Optional.of(JoinNode.DistributionType.REPLICATED))) {
                    yield findJoin(join.getLeft());
                }
                if (!join.getDistributionType().equals(Optional.of(JoinNode.DistributionType.PARTITIONED))) {
                    yield Optional.empty();
                }
                yield create(
                        join.getId(),
                        join.getLeft(),
                        join.getCriteria().stream().map(EquiJoinClause::getLeft).collect(toImmutableList()),
                        join.getCriteria().stream().map(EquiJoinClause::getRight).collect(toImmutableList()));
            }
            case SemiJoinNode semiJoin when semiJoin.getDistributionType().equals(Optional.of(SemiJoinNode.DistributionType.PARTITIONED)) -> create(
                    semiJoin.getId(),
                    semiJoin.getSource(),
                    ImmutableList.of(semiJoin.getSourceJoinSymbol()),
                    ImmutableList.of(semiJoin.getFilteringSourceJoinSymbol()));
            default -> Optional.empty();
        };
    }

    private static Optional<SaltableJoin> create(PlanNodeId joinId, PlanNode probe, List<Symbol> probeKeys, List<Symbol> buildKeys)
    {
        if (probeKeys.isEmpty()
                || ImmutableSet.copyOf(probeKeys).size() != probeKeys.size()
                || !probeKeys.stream().map(Symbol::type).toList().equals(buildKeys.stream().map(Symbol::type).toList())) {
            return Optional.empty();
        }
        // The key symbols as the current node outputs them
        List<Symbol> keys = probeKeys;
        PlanNode node = probe;
        while (!(node instanceof RemoteSourceNode source)) {
            List<Symbol> outputKeys = keys;
            switch (node) {
                case FilterNode filter -> node = filter.getSource();
                case ProjectNode project -> {
                    if (!outputKeys.stream().allMatch(key -> project.getAssignments().get(key) instanceof Reference)) {
                        return Optional.empty();
                    }
                    keys = outputKeys.stream().map(key -> Symbol.from(project.getAssignments().get(key))).collect(toImmutableList());
                    node = project.getSource();
                }
                case UnnestNode unnest -> {
                    if (!unnest.getReplicateSymbols().containsAll(outputKeys)) {
                        return Optional.empty();
                    }
                    node = unnest.getSource();
                }
                case ExchangeNode exchange when isLocalPassThrough(exchange) -> {
                    keys = outputKeys.stream()
                            .map(key -> getOnlyElement(exchange.getInputs()).get(exchange.getOutputSymbols().indexOf(key)))
                            .collect(toImmutableList());
                    node = getOnlyElement(exchange.getSources());
                }
                default -> {
                    return Optional.empty();
                }
            }
        }
        if (source.getExchangeType() != REPARTITION || source.getOrderingScheme().isPresent()) {
            return Optional.empty();
        }
        return Optional.of(new SaltableJoin(joinId, source.getSourceFragmentIds(), keys.stream().map(source.getOutputSymbols()::indexOf).collect(toImmutableList())));
    }

    private static boolean isLocalPassThrough(ExchangeNode exchange)
    {
        return exchange.getScope() == LOCAL && exchange.getType() != REPLICATE && exchange.getSources().size() == 1;
    }
}
