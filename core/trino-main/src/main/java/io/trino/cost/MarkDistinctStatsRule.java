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
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.Patterns;

import java.util.Optional;

public class MarkDistinctStatsRule
        extends SimpleStatsRule<MarkDistinctNode>
{
    private static final Pattern<MarkDistinctNode> PATTERN = Patterns.markDistinct();

    public MarkDistinctStatsRule(StatsNormalizer normalizer)
    {
        super(normalizer);
    }

    @Override
    public Pattern<MarkDistinctNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public Optional<PlanNodeStatsEstimate> doCalculate(MarkDistinctNode node, Context context)
    {
        PlanNodeStatsEstimate sourceStats = context.statsProvider().getStats(node.getSource());
        return Optional.of(PlanNodeStatsEstimate.buildFrom(sourceStats)
                // the marker is true or false on every row, never null
                .addSymbolStatistics(node.getMarkerSymbol(), SymbolStatsEstimate.builder()
                        .setNullsFraction(0.0)
                        .build())
                .build());
    }
}
