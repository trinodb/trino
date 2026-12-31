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
package io.trino.sql.planner.iterative.rule;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.matching.Capture;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Lambda;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.DynamicFilterSourceNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;

import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.preferPartialAggregation;
import static io.trino.matching.Capture.newCapture;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.plan.AggregationNode.Step.INTERMEDIATE;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.sql.planner.plan.Patterns.aggregation;
import static io.trino.sql.planner.plan.Patterns.groupId;
import static io.trino.sql.planner.plan.Patterns.source;
import static java.lang.Double.NaN;
import static java.lang.Double.POSITIVE_INFINITY;
import static java.lang.Double.isNaN;
import static java.lang.Math.min;

/**
 * Pre-aggregates rows on all grouping columns before {@link GroupIdNode} multiplies them.
 * <p>
 * Transforms
 * <pre>
 *   - Partial Aggregation (keys: grouping set symbols, group id)
 *     - GroupId
 *       - source
 * </pre>
 * to
 * <pre>
 *   - Intermediate Aggregation (keys: grouping set symbols, group id)
 *     - GroupId (passing through intermediate states)
 *       - Partial Aggregation (keys: all grouping columns)
 *         - source
 * </pre>
 * <p>
 * Rows that agree on all grouping columns fall into the same group in every grouping set, so their
 * partial states can be combined before the rows are copied once per grouping set. GroupId then
 * copies (usually far fewer) pre-aggregated rows, and the pre-aggregation can be pushed further
 * down, e.g. through joins. If the pre-aggregation does not reduce rows, adaptive partial aggregation
 * turns it off.
 */
public class PushPartialAggregationThroughGroupId
        implements Rule<AggregationNode>
{
    private static final Capture<GroupIdNode> GROUP_ID = newCapture();

    private static final Pattern<AggregationNode> PATTERN = aggregation()
            .matching(aggregation -> aggregation.getStep() == PARTIAL
                    && !aggregation.getGroupingKeys().isEmpty()
                    && !aggregation.getAggregations().isEmpty())
            .with(source().matching(groupId().capturedAs(GROUP_ID)));

    @Override
    public Pattern<AggregationNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public boolean isEnabled(Session session)
    {
        return preferPartialAggregation(session);
    }

    @Override
    public Result apply(AggregationNode aggregation, Captures captures, Context context)
    {
        GroupIdNode groupId = captures.get(GROUP_ID);

        if (groupId.getGroupingSets().size() < 2) {
            return Result.empty();
        }

        Set<Symbol> passThroughSymbols = ImmutableSet.copyOf(groupId.getAggregationArguments());
        Set<Symbol> groupingSetSymbols = groupId.getDistinctGroupingSetSymbols();

        // Grouping keys of the pre-aggregation: all grouping columns, in terms of GroupId input symbols,
        // plus grouping keys that are passed through GroupId unchanged
        Set<Symbol> preAggregationKeys = new LinkedHashSet<>(groupId.getGroupingColumns().values());
        List<Symbol> passThroughKeys = aggregation.getGroupingKeys().stream()
                .filter(passThroughSymbols::contains)
                .collect(toImmutableList());
        for (Symbol key : aggregation.getGroupingKeys()) {
            if (!key.equals(groupId.getGroupIdSymbol()) && !groupingSetSymbols.contains(key) && !passThroughSymbols.contains(key)) {
                return Result.empty();
            }
        }
        preAggregationKeys.addAll(passThroughKeys);
        if (preAggregationKeys.isEmpty()) {
            return Result.empty();
        }

        // Aggregation inputs must not depend on GroupId output (grouping set symbols nulled per grouping set, or group id)
        for (Aggregation aggregationFunction : aggregation.getAggregations().values()) {
            if (aggregationFunction.isDistinct() || aggregationFunction.getOrderingScheme().isPresent()) {
                return Result.empty();
            }
            if (!passThroughSymbols.containsAll(SymbolsExtractor.extractUnique(aggregationFunction))) {
                return Result.empty();
            }
        }

        if (isIneffective(preAggregationKeys, groupId, context)) {
            return Result.empty();
        }

        ImmutableMap.Builder<Symbol, Aggregation> preAggregations = ImmutableMap.builder();
        ImmutableMap.Builder<Symbol, Aggregation> intermediateAggregations = ImmutableMap.builder();
        ImmutableList.Builder<Symbol> intermediateSymbols = ImmutableList.builder();
        for (Map.Entry<Symbol, Aggregation> entry : aggregation.getAggregations().entrySet()) {
            Aggregation original = entry.getValue();
            // output of the original partial aggregation already has the intermediate type
            Symbol intermediateSymbol = context.getSymbolAllocator().newSymbol(entry.getKey());
            intermediateSymbols.add(intermediateSymbol);
            preAggregations.put(intermediateSymbol, original);
            intermediateAggregations.put(
                    entry.getKey(),
                    new Aggregation(
                            original.getResolvedFunction(),
                            ImmutableList.<Expression>builder()
                                    .add(intermediateSymbol.toSymbolReference())
                                    .addAll(original.getArguments().stream()
                                            .filter(Lambda.class::isInstance)
                                            .collect(toImmutableList()))
                                    .build(),
                            false,
                            Optional.empty(),
                            Optional.empty(),
                            Optional.empty()));
        }

        AggregationNode preAggregation = AggregationNode.builderFrom(aggregation)
                .setId(context.getIdAllocator().getNextId())
                .setSource(groupId.getSource())
                .setAggregations(preAggregations.buildOrThrow())
                .setGroupingSets(singleGroupingSet(ImmutableList.copyOf(preAggregationKeys)))
                .setPreGroupedSymbols(ImmutableList.of())
                .setGroupIdSymbol(Optional.empty())
                .setStep(PARTIAL)
                .build();

        GroupIdNode newGroupId = new GroupIdNode(
                groupId.getId(),
                preAggregation,
                groupId.getGroupingSets(),
                groupId.getGroupingColumns(),
                ImmutableList.<Symbol>builder()
                        .addAll(passThroughKeys)
                        .addAll(intermediateSymbols.build())
                        .build(),
                groupId.getGroupIdSymbol());

        return Result.ofPlanNode(AggregationNode.builderFrom(aggregation)
                .setSource(newGroupId)
                .setAggregations(intermediateAggregations.buildOrThrow())
                .setPreGroupedSymbols(ImmutableList.of())
                .setStep(INTERMEDIATE)
                .build());
    }

    private static boolean isIneffective(Set<Symbol> preAggregationKeys, GroupIdNode groupId, Context context)
    {
        // Skip when statistics show that the combinations of all grouping columns are close to
        // unique, as then the pre-aggregation is unlikely to reduce rows, and adaptive partial
        // aggregation may turn it off only after it has processed much of the input.
        // Unknown statistics do not prevent it.
        PlanNodeStatsEstimate sourceStats = context.getStatsProvider().getStats(groupId.getSource());
        double rowCount = sourceStats.getOutputRowCount();
        if (isNaN(rowCount)) {
            return false;
        }
        for (Symbol key : preAggregationKeys) {
            double ndv = sourceStats.getSymbolStatistics(key).getDistinctValuesCount();
            if (!isNaN(ndv) && ndv * 2 > rowCount) {
                return true;
            }
        }
        double distinctCombinations = estimateDistinctCombinations(preAggregationKeys, groupId.getSource(), sourceStats, context);
        return !isNaN(distinctCombinations) && distinctCombinations * 2 > rowCount;
    }

    /**
     * Upper estimate of the number of distinct combinations of the keys. Columns are often
     * correlated (e.g. item name, brand and category), so keys that come from the same row of
     * one table scan are bounded together by the number of rows of that scan, and only keys
     * from different scans are assumed to be independent.
     */
    private static double estimateDistinctCombinations(Set<Symbol> keys, PlanNode source, PlanNodeStatsEstimate sourceStats, Context context)
    {
        Map<Symbol, Origin> origins = origins(source, context);
        Map<Object, Double> distinctValuesPerOrigin = new HashMap<>();
        Map<Object, Double> rowsPerOrigin = new HashMap<>();
        double result = 1;
        for (Symbol key : keys) {
            double ndv = sourceStats.getSymbolStatistics(key).getDistinctValuesCount();
            Origin origin = origins.get(key);
            if (origin == null) {
                if (isNaN(ndv)) {
                    return NaN;
                }
                result *= ndv;
                continue;
            }
            distinctValuesPerOrigin.merge(origin.scan(), isNaN(ndv) ? POSITIVE_INFINITY : ndv, (a, b) -> a * b);
            rowsPerOrigin.merge(origin.scan(), origin.rows(), PushPartialAggregationThroughGroupId::minIgnoringNaN);
        }
        for (Map.Entry<Object, Double> entry : distinctValuesPerOrigin.entrySet()) {
            double bound = minIgnoringNaN(entry.getValue(), rowsPerOrigin.get(entry.getKey()));
            if (isNaN(bound) || bound == POSITIVE_INFINITY) {
                return NaN;
            }
            result *= bound;
        }
        return result;
    }

    /**
     * Table scan each output symbol is computed from (a function of the columns of one row of
     * the scan), with the lowest row count estimate along the way from the scan.
     */
    private record Origin(Object scan, double rows)
    {
        Origin withRowsAtMost(double rows)
        {
            return new Origin(scan, minIgnoringNaN(this.rows, rows));
        }
    }

    private static Map<Symbol, Origin> origins(PlanNode planNode, Context context)
    {
        PlanNode node = context.getLookup().resolve(planNode);
        double rows = context.getStatsProvider().getStats(node).getOutputRowCount();
        Map<Symbol, Origin> result = new HashMap<>();
        switch (node) {
            case TableScanNode scan -> {
                Origin origin = new Origin(scan.getId(), rows);
                scan.getOutputSymbols().forEach(symbol -> result.put(symbol, origin));
            }
            case ProjectNode project -> {
                Map<Symbol, Origin> sourceOrigins = origins(project.getSource(), context);
                project.getAssignments().forEach((symbol, expression) -> {
                    if (!isDeterministic(expression)) {
                        // e.g. random(): every row can have its own value
                        return;
                    }
                    Set<Symbol> inputs = SymbolsExtractor.extractUnique(expression);
                    if (inputs.isEmpty()) {
                        // constant: one distinct value
                        result.put(symbol, new Origin(symbol, 1));
                        return;
                    }
                    Set<Object> scans = new HashSet<>();
                    double inputRows = NaN;
                    for (Symbol input : inputs) {
                        Origin origin = sourceOrigins.get(input);
                        if (origin == null) {
                            return;
                        }
                        scans.add(origin.scan());
                        inputRows = minIgnoringNaN(inputRows, origin.rows());
                    }
                    if (scans.size() == 1) {
                        result.put(symbol, new Origin(getOnlyElement(scans), inputRows).withRowsAtMost(rows));
                    }
                });
            }
            case JoinNode join -> {
                Map<Symbol, Origin> sourceOrigins = new HashMap<>(origins(join.getLeft(), context));
                sourceOrigins.putAll(origins(join.getRight(), context));
                passThrough(join.getOutputSymbols(), sourceOrigins, rows, result);
            }
            case SemiJoinNode semiJoin -> passThrough(semiJoin.getOutputSymbols(), origins(semiJoin.getSource(), context), rows, result);
            case ExchangeNode exchange -> {
                if (exchange.getSources().size() == 1) {
                    Map<Symbol, Origin> sourceOrigins = origins(exchange.getSources().getFirst(), context);
                    List<Symbol> inputs = exchange.getInputs().getFirst();
                    for (int i = 0; i < inputs.size(); i++) {
                        Origin origin = sourceOrigins.get(inputs.get(i));
                        if (origin != null) {
                            result.put(exchange.getOutputSymbols().get(i), origin.withRowsAtMost(rows));
                        }
                    }
                }
            }
            case FilterNode _, LimitNode _, SortNode _, TopNNode _, SampleNode _, AssignUniqueId _, DynamicFilterSourceNode _ -> passThrough(node.getOutputSymbols(), origins(getOnlyElement(node.getSources()), context), rows, result);
            default -> {}
        }
        return result;
    }

    private static void passThrough(List<Symbol> outputs, Map<Symbol, Origin> sourceOrigins, double rows, Map<Symbol, Origin> result)
    {
        for (Symbol output : outputs) {
            Origin origin = sourceOrigins.get(output);
            if (origin != null) {
                result.put(output, origin.withRowsAtMost(rows));
            }
        }
    }

    private static double minIgnoringNaN(double a, double b)
    {
        if (isNaN(a)) {
            return b;
        }
        if (isNaN(b)) {
            return a;
        }
        return min(a, b);
    }
}
