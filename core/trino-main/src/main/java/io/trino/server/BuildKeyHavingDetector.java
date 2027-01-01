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
package io.trino.server;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.StatsAndCosts;
import io.trino.server.DynamicFilterBenefitEstimator.NodeSymbol;
import io.trino.server.DynamicFilterBenefitEstimator.OutputSymbols;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SemiJoinNode;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.server.DynamicFilterBenefitEstimator.buildSource;
import static io.trino.server.DynamicFilterBenefitEstimator.buildSymbol;
import static io.trino.server.DynamicFilterBenefitEstimator.equatedSymbols;
import static io.trino.server.DynamicFilterBenefitEstimator.stats;
import static io.trino.sql.DynamicFilters.extractDynamicFilters;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static java.util.Objects.requireNonNull;

/**
 * Finds the filters on an aggregate that restrict the build keys of dynamic filters, as
 * {@link #isHavingOnBuildKey(PlanNode, Set)} describes, once for each build key, since the scans of a
 * plan share the joins that produce their filters.
 */
final class BuildKeyHavingDetector
{
    private final StatsAndCosts statsAndCosts;
    private final OutputSymbols outputSymbols;
    private final Map<NodeSymbol, Boolean> restrictedKeys = new HashMap<>();

    BuildKeyHavingDetector(StatsAndCosts statsAndCosts, OutputSymbols outputSymbols)
    {
        this.statsAndCosts = requireNonNull(statsAndCosts, "statsAndCosts is null");
        this.outputSymbols = requireNonNull(outputSymbols, "outputSymbols is null");
    }

    @VisibleForTesting
    static boolean isHavingOnBuildKey(PlanNode producer, Set<DynamicFilterId> filters, StatsAndCosts statsAndCosts)
    {
        return new BuildKeyHavingDetector(statsAndCosts, new OutputSymbols()).isHavingOnBuildKey(producer, filters);
    }

    /**
     * Whether a filter on an aggregate grouped by the build key of one of the dynamic filters restricts the build rows,
     * as a {@code HAVING} clause on the build key does. Such a filter reads a symbol with no estimated distinct values,
     * so the statistics apply a fixed coefficient to it, and the distinct values of the build key are an upper bound.
     * <p>
     * The key is followed down the build side through the nodes that output only rows of the source the key comes
     * from, since a filter on that source then also restricts the build rows. An inner join restricts its rows by
     * both sources, so the key is also followed into the other source through the equi-join criteria, while an outer
     * join restricts them only by its preserved source, a full join by neither, and a semi join only by its source.
     */
    public boolean isHavingOnBuildKey(PlanNode producer, Set<DynamicFilterId> filters)
    {
        PlanNode buildSource = buildSource(producer);
        return filters.stream()
                .anyMatch(filterId -> isRestricted(new NodeSymbol(buildSource, buildSymbol(producer, filterId))));
    }

    private boolean isRestricted(NodeSymbol buildKey)
    {
        return restrictedKeys.computeIfAbsent(buildKey, this::findRestriction);
    }

    private boolean findRestriction(NodeSymbol buildKey)
    {
        Deque<NodeSymbol> pending = new ArrayDeque<>();
        pending.push(buildKey);
        // follow each node once for each key symbol, even when several equi-joins reach it
        Set<NodeSymbol> visited = new HashSet<>();
        while (!pending.isEmpty()) {
            NodeSymbol key = pending.pop();
            if (!visited.add(key)) {
                continue;
            }
            switch (key.node()) {
                case FilterNode filter -> {
                    NodeSymbol sourceKey = new NodeSymbol(filter.getSource(), key.symbol());
                    if (isGroupedBy(sourceKey) && readsUnestimatedSymbol(filter)) {
                        return true;
                    }
                    pending.push(sourceKey);
                }
                case JoinNode join -> {
                    List<PlanNode> sources = switch (join.getType()) {
                        case INNER -> ImmutableList.of(join.getLeft(), join.getRight());
                        case LEFT, LEFT_SEMI, LEFT_ANTI, LEFT_MARK -> ImmutableList.of(join.getLeft());
                        case RIGHT, RIGHT_SEMI, RIGHT_ANTI, RIGHT_MARK -> ImmutableList.of(join.getRight());
                        case FULL -> ImmutableList.of();
                    };
                    for (PlanNode source : sources) {
                        if (outputSymbols.contains(source, key.symbol())) {
                            pending.push(new NodeSymbol(source, key.symbol()));
                        }
                        else if (join.getType() == INNER) {
                            equatedSymbols(join, source, key.symbol()).forEach(symbol -> pending.push(new NodeSymbol(source, symbol)));
                        }
                    }
                }
                case SemiJoinNode semiJoin -> {
                    if (outputSymbols.contains(semiJoin.getSource(), key.symbol())) {
                        pending.push(new NodeSymbol(semiJoin.getSource(), key.symbol()));
                    }
                }
                case AggregationNode aggregation -> {
                    if (aggregation.producesDistinctRows() && !aggregation.hasEmptyGroupingSet() && aggregation.getGroupingKeys().contains(key.symbol())) {
                        pending.push(new NodeSymbol(aggregation.getSource(), key.symbol()));
                    }
                }
                default -> keySource(key).ifPresent(pending::push);
            }
        }
        return false;
    }

    /**
     * Whether a predicate of the filter, other than a dynamic filter, reads a symbol whose distinct values its source
     * does not estimate.
     */
    private boolean readsUnestimatedSymbol(FilterNode filter)
    {
        PlanNodeStatsEstimate sourceStats = stats(statsAndCosts, filter.getSource());
        return extractUnique(extractDynamicFilters(filter.getPredicate()).staticConjuncts()).stream()
                .anyMatch(symbol -> Double.isNaN(sourceStats.getSymbolStatistics(symbol).getDistinctValuesCount()));
    }

    /**
     * Whether the node is, through projections and single-source exchanges only, a final or single step aggregation
     * whose grouping keys include the symbol.
     */
    private boolean isGroupedBy(NodeSymbol key)
    {
        for (Optional<NodeSymbol> source = keySource(key); source.isPresent(); source = keySource(key)) {
            key = source.get();
        }
        return key.node() instanceof AggregationNode aggregation &&
                (aggregation.getStep() == FINAL || aggregation.getStep() == SINGLE) &&
                aggregation.getGroupingKeys().contains(key.symbol());
    }

    /**
     * The source symbol that carries the key through a projection that passes it through or an exchange with a
     * single source. Empty for any other node.
     */
    private Optional<NodeSymbol> keySource(NodeSymbol key)
    {
        if (key.node() instanceof ProjectNode project && project.getAssignments().get(key.symbol()) instanceof Reference reference) {
            return Optional.of(new NodeSymbol(project.getSource(), Symbol.from(reference)));
        }
        if (key.node() instanceof ExchangeNode exchange && exchange.getSources().size() == 1) {
            int position = outputSymbols.position(exchange, key.symbol());
            if (position >= 0) {
                return Optional.of(new NodeSymbol(exchange.getSources().getFirst(), exchange.getInputs().getFirst().get(position)));
            }
        }
        return Optional.empty();
    }
}
