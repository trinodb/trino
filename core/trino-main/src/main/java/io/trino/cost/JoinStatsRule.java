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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import io.trino.Session;
import io.trino.cost.StatsCalculator.Context;
import io.trino.matching.Pattern;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.util.MoreMath;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Sets.difference;
import static io.trino.SystemSessionProperties.getJoinMultiClauseIndependenceFactor;
import static io.trino.cost.ComparisonStatsCalculator.estimateSymbolEqualityRowCount;
import static io.trino.cost.ComparisonStatsCalculator.symbolEquality;
import static io.trino.cost.FilterStatsCalculator.UNKNOWN_FILTER_COEFFICIENT;
import static io.trino.cost.PlanNodeStatsEstimateMath.combineCorrelatedConjunctionRowCounts;
import static io.trino.cost.SemiJoinStatsCalculator.computeAntiJoin;
import static io.trino.cost.SemiJoinStatsCalculator.computeSemiJoin;
import static io.trino.cost.SymbolStatsEstimate.buildFrom;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.Patterns.join;
import static io.trino.util.MoreMath.firstNonNaN;
import static java.lang.Double.NaN;
import static java.lang.Double.isNaN;
import static java.lang.Math.min;
import static java.util.Comparator.comparingDouble;
import static java.util.Objects.requireNonNull;

public class JoinStatsRule
        extends SimpleStatsRule<JoinNode>
{
    private static final Pattern<JoinNode> PATTERN = join();
    private static final double DEFAULT_UNMATCHED_JOIN_COMPLEMENT_NDVS_COEFFICIENT = 0.5;

    private final FilterStatsCalculator filterStatsCalculator;
    private final StatsNormalizer normalizer;
    private final double unmatchedJoinComplementNdvsCoefficient;

    public JoinStatsRule(FilterStatsCalculator filterStatsCalculator, StatsNormalizer normalizer)
    {
        this(filterStatsCalculator, normalizer, DEFAULT_UNMATCHED_JOIN_COMPLEMENT_NDVS_COEFFICIENT);
    }

    @VisibleForTesting
    JoinStatsRule(FilterStatsCalculator filterStatsCalculator, StatsNormalizer normalizer, double unmatchedJoinComplementNdvsCoefficient)
    {
        super(normalizer);
        this.filterStatsCalculator = requireNonNull(filterStatsCalculator, "filterStatsCalculator is null");
        this.normalizer = normalizer;
        this.unmatchedJoinComplementNdvsCoefficient = unmatchedJoinComplementNdvsCoefficient;
    }

    @Override
    public Pattern<JoinNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    protected Optional<PlanNodeStatsEstimate> doCalculate(JoinNode node, Context context)
    {
        PlanNodeStatsEstimate leftStats = context.statsProvider().getStats(node.getLeft());
        PlanNodeStatsEstimate rightStats = context.statsProvider().getStats(node.getRight());
        PlanNodeStatsEstimate innerJoinStats = computeInnerJoinStats(node, leftStats, rightStats, context.session());
        return switch (node.getType()) {
            case INNER -> Optional.of(innerJoinStats);
            case LEFT -> Optional.of(computeLeftJoinStats(node, leftStats, rightStats, innerJoinStats));
            case RIGHT -> Optional.of(computeRightJoinStats(node, leftStats, rightStats, innerJoinStats));
            case FULL -> Optional.of(computeFullJoinStats(node, leftStats, rightStats, innerJoinStats));
            case LEFT_SEMI -> Optional.of(computeSemiJoinStats(leftStats, rightStats, node.getCriteria()));
            case LEFT_ANTI -> Optional.of(computeAntiJoinStats(leftStats, rightStats, node.getCriteria()));
            case RIGHT_SEMI -> Optional.of(computeSemiJoinStats(rightStats, leftStats, flippedCriteria(node)));
            case RIGHT_ANTI -> Optional.of(computeAntiJoinStats(rightStats, leftStats, flippedCriteria(node)));
            case LEFT_MARK -> Optional.of(computeMarkJoinStats(leftStats, rightStats, node.getCriteria(), node.getRightOutputSymbols()));
            case RIGHT_MARK -> Optional.of(computeMarkJoinStats(rightStats, leftStats, flippedCriteria(node), node.getLeftOutputSymbols()));
        };
    }

    /**
     * Each kept row once, and the columns of the other side are null in the kept rows without a match
     */
    private static PlanNodeStatsEstimate computeMarkJoinStats(PlanNodeStatsEstimate keptStats, PlanNodeStatsEstimate otherStats, List<EquiJoinClause> criteria, List<Symbol> otherOutputs)
    {
        if (keptStats.isOutputRowCountUnknown()) {
            return PlanNodeStatsEstimate.unknown();
        }
        double keptRowCount = keptStats.getOutputRowCount();
        double matchedRowCount = computeSemiJoinStats(keptStats, otherStats, criteria).getOutputRowCount();
        double matchedFraction = keptRowCount == 0 || isNaN(matchedRowCount) ? NaN : min(1, matchedRowCount / keptRowCount);
        PlanNodeStatsEstimate.Builder result = PlanNodeStatsEstimate.buildFrom(keptStats);
        for (Symbol symbol : otherOutputs) {
            SymbolStatsEstimate stats = otherStats.getSymbolStatistics(symbol);
            result.addSymbolStatistics(symbol, stats.mapNullsFraction(nullsFraction -> 1 - matchedFraction * (1 - nullsFraction)));
        }
        return result.build();
    }

    private static PlanNodeStatsEstimate computeSemiJoinStats(PlanNodeStatsEstimate outputStats, PlanNodeStatsEstimate otherStats, List<EquiJoinClause> criteria)
    {
        // TODO: account for the other criteria and the filter
        EquiJoinClause clause = criteria.getFirst();
        return computeSemiJoin(outputStats, otherStats, clause.getLeft(), clause.getRight());
    }

    private static PlanNodeStatsEstimate computeAntiJoinStats(PlanNodeStatsEstimate outputStats, PlanNodeStatsEstimate otherStats, List<EquiJoinClause> criteria)
    {
        // TODO: account for the other criteria and the filter
        EquiJoinClause clause = criteria.getFirst();
        Symbol key = clause.getLeft();
        PlanNodeStatsEstimate nonNullKeyStats = computeAntiJoin(outputStats, otherStats, key, clause.getRight());
        double nullKeyRowCount = outputStats.getOutputRowCount() * outputStats.getSymbolStatistics(key).getNullsFraction();
        if (nullKeyRowCount == 0 || nonNullKeyStats.isOutputRowCountUnknown()) {
            return nonNullKeyStats;
        }
        // A NULL key matches nothing, so each row with one is in the output
        double outputRowCount = nonNullKeyStats.getOutputRowCount() + nullKeyRowCount;
        return nonNullKeyStats
                .mapOutputRowCount(_ -> outputRowCount)
                .mapSymbolColumnStatistics(key, keyStats -> keyStats.mapNullsFraction(_ -> nullKeyRowCount / outputRowCount));
    }

    @SuppressWarnings("ArgumentSelectionDefectChecker")
    private PlanNodeStatsEstimate computeEquiJoinStats(
            JoinNode node,
            PlanNodeStatsEstimate leftStats,
            PlanNodeStatsEstimate rightStats,
            Session session)
    {
        // Filters and outer join complements can use symbols pruned from the join output.
        boolean outputOnly = node.getType() == INNER && node.getFilter().isEmpty();
        List<Symbol> rightInputs = node.getRight().getOutputSymbols();
        Iterable<Symbol> symbols = outputOnly ? node.getOutputSymbols() : Iterables.concat(node.getLeft().getOutputSymbols(), rightInputs);
        double crossJoinRowCount = leftStats.getOutputRowCount() * rightStats.getOutputRowCount();
        if (isNaN(crossJoinRowCount)) {
            return PlanNodeStatsEstimate.unknown();
        }
        if (crossJoinRowCount == 0) {
            ImmutableMap.Builder<Symbol, SymbolStatsEstimate> result = ImmutableMap.builder();
            for (Symbol symbol : symbols) {
                result.put(symbol, SymbolStatsEstimate.zero());
            }
            return new PlanNodeStatsEstimate(0, result.buildKeepingLast());
        }

        List<EquiJoinClause> clauses = node.getCriteria();
        // The right input wins for symbols present on both sides, even when its statistics are unknown.
        Set<Symbol> rightSymbols = ImmutableSet.copyOf(rightInputs);
        Map<Symbol, SymbolStatsEstimate> clauseStats = HashMap.newHashMap(clauses.size() * 2);
        double[] rowCounts = new double[clauses.size()];
        int knownCount = 0;
        for (EquiJoinClause clause : clauses) {
            Symbol left = clause.getLeft();
            Symbol right = clause.getRight();
            PlanNodeStatsEstimate leftSource = rightSymbols.contains(left) ? rightStats : leftStats;
            SymbolStatsEstimate leftCross = normalizer.normalizeSymbolStats(left, leftSource.getSymbolStatistics(left), crossJoinRowCount);
            SymbolStatsEstimate rightCross = normalizer.normalizeSymbolStats(right, rightStats.getSymbolStatistics(right), crossJoinRowCount);
            double rowCount = estimateSymbolEqualityRowCount(crossJoinRowCount, symbolEquality(left, right, rightCross), leftCross, rightCross);
            if (!isNaN(rowCount)) {
                rowCounts[knownCount++] = rowCount;
            }
            addIntersectedJoinClauseStats(clause, leftCross, rightCross, clauseStats);
        }

        double outputRowCount = combineCorrelatedConjunctionRowCounts(crossJoinRowCount, rowCounts, knownCount, getJoinMultiClauseIndependenceFactor(session));
        if (isNaN(outputRowCount)) {
            return PlanNodeStatsEstimate.unknown();
        }

        ImmutableMap.Builder<Symbol, SymbolStatsEstimate> result = ImmutableMap.builderWithExpectedSize(node.getOutputSymbols().size());
        for (Symbol symbol : symbols) {
            SymbolStatsEstimate stats = clauseStats.get(symbol);
            if (stats == null) {
                PlanNodeStatsEstimate source = rightSymbols.contains(symbol) ? rightStats : leftStats;
                stats = normalizer.normalizeSymbolStats(symbol, source.getSymbolStatistics(symbol), crossJoinRowCount);
                if (stats.isUnknown()) {
                    continue;
                }
            }
            stats = normalizer.normalizeSymbolStats(symbol, stats, outputRowCount);
            if (!stats.isUnknown()) {
                result.put(symbol, stats);
            }
        }
        return new PlanNodeStatsEstimate(outputRowCount, result.buildKeepingLast());
    }

    private static void addIntersectedJoinClauseStats(
            EquiJoinClause clause,
            SymbolStatsEstimate leftStats,
            SymbolStatsEstimate rightStats,
            Map<Symbol, SymbolStatsEstimate> output)
    {
        StatisticRange leftRange = StatisticRange.from(leftStats);
        StatisticRange rightRange = StatisticRange.from(rightStats);

        StatisticRange intersect = leftRange.intersect(rightRange);
        double leftFilterValue = firstNonNaN(leftRange.overlapPercentWith(intersect), 1);
        double rightFilterValue = firstNonNaN(rightRange.overlapPercentWith(intersect), 1);
        double leftNdvInRange = leftFilterValue * leftRange.getDistinctValuesCount();
        double rightNdvInRange = rightFilterValue * rightRange.getDistinctValuesCount();
        double retainedNdv = MoreMath.min(leftNdvInRange, rightNdvInRange);

        SymbolStatsEstimate newLeftStats = buildFrom(leftStats)
                .setNullsFraction(0)
                .setStatisticsRange(intersect)
                .setDistinctValuesCount(retainedNdv)
                .build();

        SymbolStatsEstimate newRightStats = buildFrom(rightStats)
                .setNullsFraction(0)
                .setStatisticsRange(intersect)
                .setDistinctValuesCount(retainedNdv)
                .build();

        output.put(clause.getLeft(), newLeftStats);
        output.put(clause.getRight(), newRightStats);
    }

    @SuppressWarnings("ArgumentSelectionDefectChecker")
    private PlanNodeStatsEstimate computeFullJoinStats(
            JoinNode node,
            PlanNodeStatsEstimate leftStats,
            PlanNodeStatsEstimate rightStats,
            PlanNodeStatsEstimate innerJoinStats)
    {
        PlanNodeStatsEstimate rightJoinComplementStats = calculateJoinComplementStats(node.getFilter(), flippedCriteria(node), rightStats, leftStats);
        return addJoinComplementStats(
                rightStats,
                computeLeftJoinStats(node, leftStats, rightStats, innerJoinStats),
                rightJoinComplementStats);
    }

    private PlanNodeStatsEstimate computeLeftJoinStats(
            JoinNode node,
            PlanNodeStatsEstimate leftStats,
            PlanNodeStatsEstimate rightStats,
            PlanNodeStatsEstimate innerJoinStats)
    {
        PlanNodeStatsEstimate leftJoinComplementStats = calculateJoinComplementStats(node.getFilter(), node.getCriteria(), leftStats, rightStats);
        return addJoinComplementStats(
                leftStats,
                innerJoinStats,
                leftJoinComplementStats);
    }

    @SuppressWarnings("ArgumentSelectionDefectChecker")
    private PlanNodeStatsEstimate computeRightJoinStats(
            JoinNode node,
            PlanNodeStatsEstimate leftStats,
            PlanNodeStatsEstimate rightStats,
            PlanNodeStatsEstimate innerJoinStats)
    {
        PlanNodeStatsEstimate rightJoinComplementStats = calculateJoinComplementStats(node.getFilter(), flippedCriteria(node), rightStats, leftStats);
        return addJoinComplementStats(
                rightStats,
                innerJoinStats,
                rightJoinComplementStats);
    }

    private PlanNodeStatsEstimate computeInnerJoinStats(JoinNode node, PlanNodeStatsEstimate leftStats, PlanNodeStatsEstimate rightStats, Session session)
    {
        if (node.getCriteria().isEmpty()) {
            PlanNodeStatsEstimate crossJoinStats = crossJoinStats(node, leftStats, rightStats);
            if (node.getFilter().isEmpty()) {
                return crossJoinStats;
            }
            // TODO: this might explode stats
            return filterStatsCalculator.filterStats(crossJoinStats, node.getFilter().get(), session);
        }

        PlanNodeStatsEstimate equiJoinEstimate = computeEquiJoinStats(node, leftStats, rightStats, session);

        if (equiJoinEstimate.isOutputRowCountUnknown()) {
            return PlanNodeStatsEstimate.unknown();
        }

        if (node.getFilter().isEmpty()) {
            return equiJoinEstimate;
        }

        PlanNodeStatsEstimate filteredEquiJoinEstimate = filterStatsCalculator.filterStats(equiJoinEstimate, node.getFilter().get(), session);

        if (filteredEquiJoinEstimate.isOutputRowCountUnknown()) {
            return normalizer.normalize(equiJoinEstimate.mapOutputRowCount(rowCount -> rowCount * UNKNOWN_FILTER_COEFFICIENT));
        }

        return filteredEquiJoinEstimate;
    }

    /**
     * Calculates statistics for unmatched left rows.
     */
    @VisibleForTesting
    PlanNodeStatsEstimate calculateJoinComplementStats(
            Optional<Expression> filter,
            List<JoinNode.EquiJoinClause> criteria,
            PlanNodeStatsEstimate leftStats,
            PlanNodeStatsEstimate rightStats)
    {
        if (rightStats.getOutputRowCount() == 0) {
            // no left side rows are matched
            return leftStats;
        }

        if (criteria.isEmpty()) {
            // TODO: account for non-equi conditions
            if (filter.isPresent()) {
                return PlanNodeStatsEstimate.unknown();
            }

            return normalizer.normalize(leftStats.mapOutputRowCount(_ -> 0.0));
        }

        // TODO: add support for non-equality conditions (e.g: <=, !=, >)
        int numberOfFilterClauses = filter.map(expression -> extractConjuncts(expression).size()).orElse(0);

        // Heuristics: select the most selective criteria for join complement clause.
        // Principals behind this heuristics is the same as in computeInnerJoinStats:
        // select "driving join clause" that reduces matched rows the most.
        return criteria.stream()
                .map(drivingClause -> calculateJoinComplementStats(leftStats, rightStats, drivingClause, criteria.size() - 1 + numberOfFilterClauses))
                .filter(estimate -> !estimate.isOutputRowCountUnknown())
                .max(comparingDouble(PlanNodeStatsEstimate::getOutputRowCount))
                .map(normalizer::normalize)
                .orElse(PlanNodeStatsEstimate.unknown());
    }

    private PlanNodeStatsEstimate calculateJoinComplementStats(
            PlanNodeStatsEstimate leftStats,
            PlanNodeStatsEstimate rightStats,
            EquiJoinClause drivingClause,
            int numberOfRemainingClauses)
    {
        PlanNodeStatsEstimate result = leftStats;

        SymbolStatsEstimate leftColumnStats = leftStats.getSymbolStatistics(drivingClause.getLeft());
        SymbolStatsEstimate rightColumnStats = rightStats.getSymbolStatistics(drivingClause.getRight());

        // TODO: use range methods when they have defined (and consistent) semantics
        double leftNDV = leftColumnStats.getDistinctValuesCount();
        double matchingRightNDV = rightColumnStats.getDistinctValuesCount() * unmatchedJoinComplementNdvsCoefficient;

        if (leftNDV > matchingRightNDV) {
            // Assume "excessive" left NDVs and left null rows are unmatched.
            double nonMatchingLeftValuesFraction = leftColumnStats.getValuesFraction() * (leftNDV - matchingRightNDV) / leftNDV;
            double scaleFactor = nonMatchingLeftValuesFraction + leftColumnStats.getNullsFraction();
            double newLeftNullsFraction = leftColumnStats.getNullsFraction() / scaleFactor;
            result = result.mapSymbolColumnStatistics(drivingClause.getLeft(), columnStats ->
                    SymbolStatsEstimate.buildFrom(columnStats)
                            .setLowValue(leftColumnStats.getLowValue())
                            .setHighValue(leftColumnStats.getHighValue())
                            .setNullsFraction(newLeftNullsFraction)
                            .setDistinctValuesCount(leftNDV - matchingRightNDV)
                            .build());
            result = result.mapOutputRowCount(rowCount -> rowCount * scaleFactor);
        }
        else if (leftNDV <= matchingRightNDV) {
            // Assume all non-null left rows are matched. Therefore only null left rows are unmatched.
            result = result.mapSymbolColumnStatistics(drivingClause.getLeft(), columnStats ->
                    SymbolStatsEstimate.buildFrom(columnStats)
                            .setLowValue(NaN)
                            .setHighValue(NaN)
                            .setNullsFraction(1.0)
                            .setDistinctValuesCount(0.0)
                            .build());
            result = result.mapOutputRowCount(rowCount -> rowCount * leftColumnStats.getNullsFraction());
        }
        else {
            // either leftNDV or rightNDV is NaN
            return PlanNodeStatsEstimate.unknown();
        }

        // limit the number of complement rows (to left row count) and account for remaining clauses
        result = result.mapOutputRowCount(rowCount -> min(leftStats.getOutputRowCount(), rowCount / Math.pow(UNKNOWN_FILTER_COEFFICIENT, numberOfRemainingClauses)));

        return result;
    }

    @VisibleForTesting
    PlanNodeStatsEstimate addJoinComplementStats(
            PlanNodeStatsEstimate sourceStats,
            PlanNodeStatsEstimate innerJoinStats,
            PlanNodeStatsEstimate joinComplementStats)
    {
        double innerJoinRowCount = innerJoinStats.getOutputRowCount();
        double joinComplementRowCount = joinComplementStats.getOutputRowCount();
        if (joinComplementRowCount == 0) {
            return innerJoinStats;
        }

        double outputRowCount = innerJoinRowCount + joinComplementRowCount;

        PlanNodeStatsEstimate.Builder outputStats = PlanNodeStatsEstimate.buildFrom(innerJoinStats);
        outputStats.setOutputRowCount(outputRowCount);

        for (Symbol symbol : joinComplementStats.getSymbolsWithKnownStatistics()) {
            SymbolStatsEstimate leftSymbolStats = sourceStats.getSymbolStatistics(symbol);
            SymbolStatsEstimate innerJoinSymbolStats = innerJoinStats.getSymbolStatistics(symbol);
            SymbolStatsEstimate joinComplementSymbolStats = joinComplementStats.getSymbolStatistics(symbol);

            // weighted average
            double newNullsFraction = (innerJoinSymbolStats.getNullsFraction() * innerJoinRowCount + joinComplementSymbolStats.getNullsFraction() * joinComplementRowCount) / outputRowCount;
            outputStats.addSymbolStatistics(symbol, SymbolStatsEstimate.buildFrom(innerJoinSymbolStats)
                    // in outer join low value, high value and NDVs of outer side columns are preserved
                    .setLowValue(leftSymbolStats.getLowValue())
                    .setHighValue(leftSymbolStats.getHighValue())
                    .setDistinctValuesCount(leftSymbolStats.getDistinctValuesCount())
                    .setNullsFraction(newNullsFraction)
                    .build());
        }

        // add nulls to columns that don't exist in right stats
        for (Symbol symbol : difference(innerJoinStats.getSymbolsWithKnownStatistics(), joinComplementStats.getSymbolsWithKnownStatistics())) {
            SymbolStatsEstimate innerJoinSymbolStats = innerJoinStats.getSymbolStatistics(symbol);
            double newNullsFraction = (innerJoinSymbolStats.getNullsFraction() * innerJoinRowCount + joinComplementRowCount) / outputRowCount;
            outputStats.addSymbolStatistics(symbol, innerJoinSymbolStats.mapNullsFraction(_ -> newNullsFraction));
        }

        return outputStats.build();
    }

    private PlanNodeStatsEstimate crossJoinStats(JoinNode node, PlanNodeStatsEstimate leftStats, PlanNodeStatsEstimate rightStats)
    {
        double outputRowCount = leftStats.getOutputRowCount() * rightStats.getOutputRowCount();
        List<Symbol> leftOutputSymbols = node.getLeft().getOutputSymbols();
        List<Symbol> rightOutputSymbols = node.getRight().getOutputSymbols();
        Map<Symbol, SymbolStatsEstimate> symbolStatistics = LinkedHashMap.newLinkedHashMap(leftOutputSymbols.size() + rightOutputSymbols.size());
        for (Symbol symbol : leftOutputSymbols) {
            SymbolStatsEstimate stats = leftStats.getSymbolStatistics(symbol);
            if (outputRowCount == 0) {
                symbolStatistics.put(symbol, SymbolStatsEstimate.zero());
            }
            else if (!stats.isUnknown()) {
                symbolStatistics.put(symbol, stats);
            }
        }
        for (Symbol symbol : rightOutputSymbols) {
            SymbolStatsEstimate stats = rightStats.getSymbolStatistics(symbol);
            if (outputRowCount == 0) {
                symbolStatistics.put(symbol, SymbolStatsEstimate.zero());
            }
            else if (!stats.isUnknown()) {
                symbolStatistics.put(symbol, stats);
            }
            else {
                // An unknown right-side estimate supersedes any left-side estimate for the same symbol.
                symbolStatistics.remove(symbol);
            }
        }

        PlanNodeStatsEstimate estimate = new PlanNodeStatsEstimate(outputRowCount, symbolStatistics);
        return outputRowCount == 0 ? estimate : normalizer.normalize(estimate);
    }

    private List<JoinNode.EquiJoinClause> flippedCriteria(JoinNode node)
    {
        return node.getCriteria().stream()
                .map(EquiJoinClause::flip)
                .collect(toImmutableList());
    }
}
