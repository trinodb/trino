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
import com.google.common.collect.Multiset;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.StatsProvider;
import io.trino.cost.SymbolStatsEstimate;
import io.trino.cost.TaskCountEstimator;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.GroupIdNode;

import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMultiset.toImmutableMultiset;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SystemSessionProperties.getTaskConcurrency;
import static io.trino.SystemSessionProperties.isEnableForcedExchangeBelowGroupId;
import static io.trino.SystemSessionProperties.isEnableStatsCalculator;
import static java.lang.Double.isNaN;
import static java.lang.Math.min;
import static java.util.Comparator.comparing;
import static java.util.Objects.requireNonNull;

/**
 * Chooses whether to partition rows before a GroupId copies them for each grouping set.
 * <p>
 * GroupId increases number of rows (number of times equal to number of grouping sets) and then
 * partial aggregation reduces number of rows. However, under certain conditions, exchanging the rows before
 * GroupId (before multiplication) makes partial aggregation more effective, resulting in less data being
 * exchanged afterwards.
 */
public final class GroupIdInputPartitioning
{
    private static final double GROUPING_SETS_SYMBOL_REQUIRED_FREQUENCY = 0.5;
    private static final double ANTI_SKEWNESS_MARGIN = 3;

    private final TaskCountEstimator taskCountEstimator;
    private final DataSize maxPartialAggregationMemoryUsage;

    public GroupIdInputPartitioning(TaskCountEstimator taskCountEstimator, DataSize maxPartialAggregationMemoryUsage)
    {
        this.taskCountEstimator = requireNonNull(taskCountEstimator, "taskCountEstimator is null");
        this.maxPartialAggregationMemoryUsage = requireNonNull(maxPartialAggregationMemoryUsage, "maxPartialAggregationMemoryUsage is null");
    }

    public static boolean isEnabled(Session session)
    {
        // Old stats calculator is not trust-worthy
        return isEnableStatsCalculator(session) && isEnableForcedExchangeBelowGroupId(session);
    }

    /**
     * Returns the columns of the input of a GroupId to partition it by, or empty if that does not help.
     *
     * @param aggregation the partial or intermediate aggregation of the copied rows
     */
    public Optional<List<Symbol>> choosePartitioningColumns(AggregationNode aggregation, GroupIdNode groupId, Session session, StatsProvider statistics)
    {
        if (groupId.getGroupingSets().size() < 2) {
            return Optional.empty();
        }

        Set<Symbol> groupingKeys = aggregation.getGroupingKeys().stream()
                .filter(symbol -> !groupId.getGroupIdSymbol().equals(symbol))
                .collect(toImmutableSet());

        Multiset<Symbol> groupingSetHistogram = groupId.getGroupingSets().stream()
                .flatMap(Collection::stream)
                .collect(toImmutableMultiset());

        if (!Objects.equals(groupingSetHistogram.elementSet(), groupingKeys)) {
            // TODO handle the case when some aggregation keys are pass-through in GroupId (e.g. common in all grouping sets). However, this is never the case for ROLLUP.
            // TODO handle the case when some grouping set symbols are not used in aggregation (possible?)
            return Optional.empty();
        }

        PlanNodeStatsEstimate sourceStats = statistics.getStats(groupId.getSource());
        double aggregationMemoryRequirements = estimateAggregationMemoryRequirements(groupingKeys, groupId, groupingSetHistogram, sourceStats);
        if (isNaN(aggregationMemoryRequirements) || aggregationMemoryRequirements < maxPartialAggregationMemoryUsage.toBytes()) {
            // Aggregation will be effective even without exchanges (or we have insufficient information).
            return Optional.empty();
        }

        List<Symbol> frequentSymbols = groupingSetHistogram.entrySet().stream()
                // Take only frequently used symbols
                .filter(entry -> entry.getCount() >= groupId.getGroupingSets().size() * GROUPING_SETS_SYMBOL_REQUIRED_FREQUENCY)
                .map(Multiset.Entry::getElement)
                // And only the symbols used in the aggregation (these are usually all symbols)
                .peek(symbol -> verify(groupingKeys.contains(symbol)))
                // Transform to symbols before GroupId
                .map(groupId.getGroupingColumns()::get)
                .collect(toImmutableList());

        // Use only the symbol with the highest cardinality (if we have statistics). This makes partial aggregation more efficient in case of
        // low correlation between symbol that are in every grouping set vs additional symbols.
        List<Symbol> desiredHashSymbols = frequentSymbols.stream()
                .filter(symbol -> !isNaN(sourceStats.getSymbolStatistics(symbol).getDistinctValuesCount()))
                .max(comparing(symbol -> sourceStats.getSymbolStatistics(symbol).getDistinctValuesCount()))
                .map(symbol -> (List<Symbol>) ImmutableList.of(symbol))
                .orElse(frequentSymbols);

        double estimatedGroups = estimatedGroupCount(desiredHashSymbols, sourceStats);
        if (isNaN(estimatedGroups) || estimatedGroups * ANTI_SKEWNESS_MARGIN < maximalConcurrencyAfterRepartition(session)) {
            // Desired hash symbols form too few groups. Hashing over them would harm concurrency.
            // TODO instead of taking symbols with >GROUPING_SETS_SYMBOL_REQUIRED_FREQUENCY presence, we could take symbols from high freq to low until there are enough groups
            return Optional.empty();
        }
        return Optional.of(desiredHashSymbols);
    }

    private int maximalConcurrencyAfterRepartition(Session session)
    {
        return getTaskConcurrency(session) * taskCountEstimator.estimateHashedTaskCount(session);
    }

    private static double estimateAggregationMemoryRequirements(Set<Symbol> groupingKeys, GroupIdNode groupId, Multiset<Symbol> groupingSetHistogram, PlanNodeStatsEstimate sourceStats)
    {
        checkArgument(Objects.equals(groupingSetHistogram.elementSet(), groupingKeys)); // Otherwise math below would be off-topic

        double keysMemoryRequirements = 0;
        for (List<Symbol> groupingSet : groupId.getGroupingSets()) {
            List<Symbol> sourceSymbols = groupingSet.stream()
                    .map(groupId.getGroupingColumns()::get)
                    .collect(toImmutableList());

            double keyWidth = sourceStats.getOutputSizeInBytes(sourceSymbols) / sourceStats.getOutputRowCount();
            double keyNdv = min(estimatedGroupCount(sourceSymbols, sourceStats), sourceStats.getOutputRowCount());

            keysMemoryRequirements += keyWidth * keyNdv;
        }

        // TODO consider also memory requirements for aggregation values
        return keysMemoryRequirements;
    }

    private static double estimatedGroupCount(List<Symbol> symbols, PlanNodeStatsEstimate statsEstimate)
    {
        return symbols.stream()
                .map(statsEstimate::getSymbolStatistics)
                .mapToDouble(GroupIdInputPartitioning::ndvIncludingNull)
                // This assumes no correlation, maximum number of aggregation keys
                .reduce(1, (a, b) -> a * b);
    }

    private static double ndvIncludingNull(SymbolStatsEstimate symbolStatsEstimate)
    {
        if (symbolStatsEstimate.getNullsFraction() == 0.) {
            return symbolStatsEstimate.getDistinctValuesCount();
        }
        return symbolStatsEstimate.getDistinctValuesCount() + 1;
    }
}
