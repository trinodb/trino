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
package io.trino.sql.planner.optimizations;

import io.trino.Session;
import io.trino.cost.StatsProvider;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedAggregationFunctionMetadata;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeParameter;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;

import static io.trino.SystemSessionProperties.preferPartialAggregation;
import static io.trino.spi.type.StandardTypes.ARRAY;
import static io.trino.spi.type.StandardTypes.MAP;
import static java.lang.Math.max;

public final class PartialAggregationUtil
{
    // an exchange is nearly free when partial aggregation below it removes at least 90% of the aggregation input
    private static final int NEARLY_FREE_EXCHANGE_MIN_INPUT_REDUCTION = 10;
    // partial aggregation reduces its input only as long as all the groups fit in its memory. This many fixed size
    // aggregation states, counted over all groups and aggregations, fit in the default task.max-partial-aggregation-memory (16MB).
    // Sketch states, like the one of approx_percentile, can be larger. In the worst case the input is shuffled one more time.
    private static final int NEARLY_FREE_EXCHANGE_MAX_STATE_COUNT = 100_000;

    private PartialAggregationUtil() {}

    /**
     * Checks if the exchange between the partial and final steps of the aggregation is estimated to carry only a small fraction of the aggregation input.
     * Returns false when the estimates are unknown.
     * <p>
     * The number of groups is estimated as the product of the grouping keys NDVs. It is an upper bound for correlated keys, so the exchange is more
     * likely to be considered too expensive than wrongly considered nearly free.
     * <p>
     * Distinct aggregations cannot be split into partial and final steps. The caller is responsible for checking that there are none, or that they are
     * going to be replaced with non-distinct ones.
     */
    public static boolean isExchangeAbovePartialAggregationNearlyFree(AggregationNode node, Session session, Metadata metadata, StatsProvider statsProvider, int maxConcurrentPartitions)
    {
        if (!preferPartialAggregation(session) || node.getGroupingSetCount() != 1 || node.hasOrderings()) {
            return false;
        }
        if (!node.getAggregations().values().stream()
                .map(Aggregation::getResolvedFunction)
                .map(resolvedFunction -> metadata.getAggregationFunctionMetadata(session, resolvedFunction))
                .allMatch(PartialAggregationUtil::isDecomposableWithBoundedState)) {
            return false;
        }
        // each concurrent partition emits at most one partial row per group, as long as all the groups fit in its memory
        double groupCount = statsProvider.getStats(node).getOutputRowCount();
        double inputRowCount = statsProvider.getStats(node.getSource()).getOutputRowCount();
        // false when any of the estimates is unknown (NaN)
        return groupCount * max(1, node.getAggregations().size()) <= NEARLY_FREE_EXCHANGE_MAX_STATE_COUNT &&
                groupCount * maxConcurrentPartitions * NEARLY_FREE_EXCHANGE_MIN_INPUT_REDUCTION <= inputRowCount;
    }

    private static boolean isDecomposableWithBoundedState(ResolvedAggregationFunctionMetadata functionMetadata)
    {
        // a state containing a collection, like the one of array_agg or histogram, usually grows with the input,
        // so the partial aggregation reduces the number of rows but not the amount of data
        return functionMetadata.isDecomposable() &&
                functionMetadata.intermediateTypes().stream().noneMatch(PartialAggregationUtil::containsCollection);
    }

    private static boolean containsCollection(TypeDescriptor type)
    {
        return type.getBase().equalsIgnoreCase(ARRAY) ||
                type.getBase().equalsIgnoreCase(MAP) ||
                type.getParameters().stream()
                        .anyMatch(parameter -> parameter instanceof TypeParameter.Type(_, TypeDescriptor nestedType) && containsCollection(nestedType));
    }
}
