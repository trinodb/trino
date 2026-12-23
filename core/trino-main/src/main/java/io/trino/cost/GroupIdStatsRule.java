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
package io.trino.cost;

import io.trino.cost.StatsCalculator.Context;
import io.trino.matching.Pattern;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.Patterns;

import java.util.List;
import java.util.Optional;

import static io.trino.spi.type.BigintType.BIGINT;

public class GroupIdStatsRule
        extends SimpleStatsRule<GroupIdNode>
{
    private static final Pattern<GroupIdNode> PATTERN = Patterns.groupId();

    public GroupIdStatsRule(StatsNormalizer normalizer)
    {
        super(normalizer);
    }

    @Override
    public Pattern<GroupIdNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    protected Optional<PlanNodeStatsEstimate> doCalculate(GroupIdNode node, Context context)
    {
        PlanNodeStatsEstimate sourceStats = context.statsProvider().getStats(node.getSource());

        // every source row is emitted once per grouping set
        List<List<Symbol>> groupingSets = node.getGroupingSets();
        int groupingSetCount = groupingSets.size();
        PlanNodeStatsEstimate.Builder result = PlanNodeStatsEstimate.builder()
                .setOutputRowCount(sourceStats.getOutputRowCount() * groupingSetCount);

        for (Symbol groupingSymbol : node.getDistinctGroupingSetSymbols()) {
            // the symbol is null in the rows emitted for the grouping sets that do not contain it
            long containingSetCount = groupingSets.stream()
                    .filter(groupingSet -> groupingSet.contains(groupingSymbol))
                    .count();
            result.addSymbolStatistics(groupingSymbol, sourceStats.getSymbolStatistics(node.getGroupingColumns().get(groupingSymbol))
                    .mapNullsFraction(nullsFraction -> (containingSetCount * nullsFraction + groupingSetCount - containingSetCount) / groupingSetCount));
        }

        for (Symbol aggregationArgument : node.getAggregationArguments()) {
            result.addSymbolStatistics(aggregationArgument, sourceStats.getSymbolStatistics(aggregationArgument));
        }

        // each grouping set gets its own id, and each id holds a copy of every source row
        result.addSymbolStatistics(node.getGroupIdSymbol(), SymbolStatsEstimate.builder()
                .setLowValue(0)
                .setHighValue(groupingSetCount - 1)
                .setDistinctValuesCount(groupingSetCount)
                .setNullsFraction(0)
                .setAverageRowSize(BIGINT.getFixedSize())
                .build());

        return Optional.of(result.build());
    }
}
