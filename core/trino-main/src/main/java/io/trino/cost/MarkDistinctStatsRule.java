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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.cost.StatsCalculator.Context;
import io.trino.matching.Pattern;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Lookup;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.Patterns;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.UnionNode;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;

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
    protected Optional<PlanNodeStatsEstimate> doCalculate(MarkDistinctNode node, Context context)
    {
        PlanNodeStatsEstimate sourceStats = context.statsProvider().getStats(node.getSource());
        SymbolStatsEstimate markerStats = calculateMarkerStats(node, sourceStats, context.lookup());

        return Optional.of(PlanNodeStatsEstimate.buildFrom(sourceStats)
                .addSymbolStatistics(node.getMarkerSymbol(), markerStats)
                .build());
    }

    private static SymbolStatsEstimate calculateMarkerStats(MarkDistinctNode node, PlanNodeStatsEstimate sourceStats, Lookup lookup)
    {
        if (sourceStats.isOutputRowCountUnknown()) {
            return SymbolStatsEstimate.builder()
                    .setNullsFraction(0.0)
                    .setAverageRowSize(BOOLEAN.getFixedSize())
                    .build();
        }

        double sourceRows = sourceStats.getOutputRowCount();
        if (sourceRows == 0.0) {
            return SymbolStatsEstimate.zero();
        }

        List<Symbol> distinctSymbols = effectiveDistinctSymbols(node, lookup);
        if (allRowsEstimatedDistinct(sourceStats, distinctSymbols)) {
            return SymbolStatsEstimate.builder()
                    .setLowValue(1.0)
                    .setHighValue(1.0)
                    .setDistinctValuesCount(1.0)
                    .setNullsFraction(0.0)
                    .setAverageRowSize(BOOLEAN.getFixedSize())
                    .build();
        }

        return SymbolStatsEstimate.builder()
                .setLowValue(0.0)
                .setHighValue(1.0)
                .setDistinctValuesCount(2.0)
                .setNullsFraction(0.0)
                .setAverageRowSize(BOOLEAN.getFixedSize())
                .build();
    }

    private static boolean allRowsEstimatedDistinct(PlanNodeStatsEstimate sourceStats, List<Symbol> distinctSymbols)
    {
        double sourceRows = sourceStats.getOutputRowCount();
        if (sourceRows <= 1.0) {
            return true;
        }
        if (AggregationStatsRule.getRowsCount(sourceStats, distinctSymbols) >= sourceRows) {
            return true;
        }
        return distinctSymbols.stream()
                .map(sourceStats::getSymbolStatistics)
                .anyMatch(stats -> stats.getDistinctValuesCount() >= sourceRows);
    }

    static double estimateDistinctRows(MarkDistinctNode node, PlanNodeStatsEstimate sourceStats, Lookup lookup)
    {
        return AggregationStatsRule.getRowsCount(sourceStats, effectiveDistinctSymbols(node, lookup));
    }

    static List<Symbol> effectiveDistinctSymbols(MarkDistinctNode node, Lookup lookup)
    {
        List<Symbol> distinctSymbols = node.getDistinctSymbols();
        if (distinctSymbols.size() <= 1) {
            return distinctSymbols;
        }

        Set<Symbol> distinctSymbolSet = ImmutableSet.copyOf(distinctSymbols);
        return searchFrom(node.getSource(), lookup)
                .where(planNode -> planNode instanceof AssignUniqueId assignUniqueId
                        && distinctSymbolSet.contains(assignUniqueId.getIdColumn())
                        && ImmutableSet.copyOf(assignUniqueId.getOutputSymbols()).containsAll(distinctSymbolSet))
                .recurseOnlyWhen(planNode -> preservesDistinctSymbolDependencies(planNode, distinctSymbols, distinctSymbolSet))
                .findFirst()
                .map(AssignUniqueId.class::cast)
                .map(AssignUniqueId::getIdColumn)
                .<List<Symbol>>map(ImmutableList::of)
                .orElse(distinctSymbols);
    }

    private static boolean preservesDistinctSymbolDependencies(PlanNode planNode, List<Symbol> distinctSymbols, Set<Symbol> distinctSymbolSet)
    {
        if (!planNode.getOutputSymbols().containsAll(distinctSymbolSet)) {
            return false;
        }
        if (planNode instanceof UnionNode) {
            return false;
        }
        if (planNode instanceof ProjectNode project) {
            return distinctSymbols.stream().allMatch(project.getAssignments()::isIdentity);
        }
        if (planNode instanceof ExchangeNode exchange) {
            if (exchange.getSources().size() != 1) {
                return false;
            }
            List<Symbol> outputs = exchange.getOutputSymbols();
            List<Symbol> inputs = exchange.getInputs().getFirst();
            for (int i = 0; i < outputs.size(); i++) {
                if (distinctSymbolSet.contains(outputs.get(i)) && !outputs.get(i).equals(inputs.get(i))) {
                    return false;
                }
            }
        }
        return true;
    }
}
