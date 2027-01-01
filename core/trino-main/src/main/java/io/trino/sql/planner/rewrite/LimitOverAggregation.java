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
package io.trino.sql.planner.rewrite;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.StatsProvider;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TopNNode;

import java.util.Comparator;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.sql.planner.AggregationInputLimits.MAX_COUNT;
import static io.trino.sql.planner.AggregationInputLimits.supportsInputLimit;
import static java.lang.Double.isNaN;

/**
 * Chooses which groups a limit keeps, so that the aggregation can skip the input rows of the other groups.
 * <p>
 * Transforms:
 * <pre>
 * - Limit (count = n)
 *    - Aggregation (group by a, b)
 * </pre>
 * Into:
 * <pre>
 * - TopN (count = n, order by a)
 *    - Aggregation (group by a, b)
 * </pre>
 */
public final class LimitOverAggregation
{
    private LimitOverAggregation() {}

    /**
     * @param isStreaming whether the aggregation emits groups as it reads its input, so that a limit can stop it early
     */
    public static Optional<PlanNode> replaceWithTopN(
            LimitNode limit,
            UnaryOperator<PlanNode> resolver,
            Predicate<AggregationNode> isStreaming,
            TypeOperators typeOperators,
            StatsProvider statsProvider,
            PlanNodeIdAllocator idAllocator)
    {
        if (limit.isWithTies() || limit.isPartial() || limit.requiresPreSortedInputs() || limit.getCount() == 0 || limit.getCount() > MAX_COUNT) {
            return Optional.empty();
        }
        PlanNode source = resolver.apply(limit.getSource());
        if (source instanceof ProjectNode project) {
            // A projection computes the grouping keys that are determined by others
            return replaceLimit(limit, resolver.apply(project.getSource()), isStreaming, typeOperators, statsProvider, idAllocator)
                    .map(topN -> project.replaceChildren(ImmutableList.of(topN)));
        }
        return replaceLimit(limit, source, isStreaming, typeOperators, statsProvider, idAllocator);
    }

    private static Optional<PlanNode> replaceLimit(
            LimitNode limit,
            PlanNode source,
            Predicate<AggregationNode> isStreaming,
            TypeOperators typeOperators,
            StatsProvider statsProvider,
            PlanNodeIdAllocator idAllocator)
    {
        if (!(source instanceof AggregationNode aggregation)
                || aggregation.getStep() != AggregationNode.Step.SINGLE
                // A distinct limit stops reading its input
                || aggregation.producesDistinctRows()
                || !supportsInputLimit(aggregation)) {
            return Optional.empty();
        }

        PlanNodeStatsEstimate stats = statsProvider.getStats(aggregation);
        // Fixed width values are cheaper to compare, and the other columns are read only for the rows that are kept
        Optional<Symbol> key = aggregation.getGroupingKeys().stream()
                .filter(symbol -> typeOperators.isSortKeyPrefixSupported(symbol.type()))
                .filter(symbol -> hasEnoughValues(stats, symbol, limit.getCount()))
                .min(Comparator.comparing(symbol -> !(symbol.type() instanceof FixedWidthType)));
        if (key.isEmpty() || isStreaming.test(aggregation)) {
            return Optional.empty();
        }
        return Optional.of(new TopNNode(
                idAllocator.getNextId(),
                aggregation,
                limit.getCount(),
                new OrderingScheme(ImmutableList.of(key.get()), ImmutableMap.of(key.get(), ASC_NULLS_LAST)),
                TopNNode.Step.SINGLE));
    }

    // The input is limited only once it has as many values as the limit
    private static boolean hasEnoughValues(PlanNodeStatsEstimate stats, Symbol key, long count)
    {
        double distinctValues = stats.getSymbolStatistics(key).getDistinctValuesCount();
        return isNaN(distinctValues) || distinctValues >= count;
    }
}
