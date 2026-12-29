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
import io.trino.Session;
import io.trino.cost.ComposableStatsCalculator.Rule;
import io.trino.cost.StatsCalculator.Context;
import io.trino.matching.Pattern;
import io.trino.metadata.Metadata;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IsNull;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.util.MoreMath;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Sets.difference;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.getJoinMultiClauseIndependenceFactor;
import static io.trino.cost.FilterStatsCalculator.UNKNOWN_FILTER_COEFFICIENT;
import static io.trino.cost.PlanNodeStatsEstimate.normalizeSymbolStats;
import static io.trino.cost.PlanNodeStatsEstimateMath.estimateCorrelatedConjunctionRowCount;
import static io.trino.cost.SymbolStatsEstimate.buildFrom;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.Patterns.join;
import static io.trino.type.BooleanOperators.NOT_FUNCTION_NAME;
import static io.trino.util.MoreMath.firstNonNaN;
import static java.lang.Double.NaN;
import static java.lang.Double.isInfinite;
import static java.lang.Double.isNaN;
import static java.lang.Math.min;
import static java.util.Comparator.comparingDouble;
import static java.util.Objects.requireNonNull;

public class JoinStatsRule
        implements Rule<JoinNode>
{
    private static final Pattern<JoinNode> PATTERN = join();
    private static final double DEFAULT_UNMATCHED_JOIN_COMPLEMENT_NDVS_COEFFICIENT = 0.5;
    private static final int LAZY_JOIN_MIN_OUTPUT_SYMBOLS = 16;
    private static final int MAX_LAZY_JOIN_DEPTH = 32;
    private static final int MAX_LAZY_JOIN_LEAVES = 64;
    private static final int MAX_LAZY_DROPPED_SYMBOLS = 16;

    private final FilterStatsCalculator filterStatsCalculator;
    private final StatsNormalizer normalizer;
    private final Metadata metadata;
    private final double unmatchedJoinComplementNdvsCoefficient;

    public JoinStatsRule(FilterStatsCalculator filterStatsCalculator, StatsNormalizer normalizer, Metadata metadata)
    {
        this(filterStatsCalculator, normalizer, metadata, DEFAULT_UNMATCHED_JOIN_COMPLEMENT_NDVS_COEFFICIENT);
    }

    @VisibleForTesting
    JoinStatsRule(FilterStatsCalculator filterStatsCalculator, StatsNormalizer normalizer, Metadata metadata, double unmatchedJoinComplementNdvsCoefficient)
    {
        this.filterStatsCalculator = requireNonNull(filterStatsCalculator, "filterStatsCalculator is null");
        this.normalizer = requireNonNull(normalizer, "normalizer is null");
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.unmatchedJoinComplementNdvsCoefficient = unmatchedJoinComplementNdvsCoefficient;
    }

    @Override
    public Pattern<JoinNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public Optional<PlanNodeStatsEstimate> calculate(JoinNode node, Context context)
    {
        PlanNodeStatsEstimate leftStats = context.statsProvider().getStats(node.getLeft());
        PlanNodeStatsEstimate rightStats = context.statsProvider().getStats(node.getRight());

        if (node.getType() == INNER && !node.getCriteria().isEmpty()) {
            double crossJoinRowCount = leftStats.getOutputRowCount() * rightStats.getOutputRowCount();
            if (isNaN(crossJoinRowCount)) {
                return Optional.of(PlanNodeStatsEstimate.unknown());
            }

            Optional<PlanNodeStatsEstimate> lazyEstimate = tryComputeLazyInnerJoinStats(node, leftStats, rightStats, crossJoinRowCount, context.session());
            if (lazyEstimate.isPresent()) {
                return lazyEstimate;
            }
        }

        PlanNodeStatsEstimate crossJoinStats = crossJoinStats(node, leftStats, rightStats);

        PlanNodeStatsEstimate result = switch (node.getType()) {
            case INNER -> computeInnerJoinStats(node, crossJoinStats, context.session());
            case LEFT -> computeLeftJoinStats(node, leftStats, rightStats, crossJoinStats, context.session());
            case RIGHT -> computeRightJoinStats(node, leftStats, rightStats, crossJoinStats, context.session());
            case FULL -> computeFullJoinStats(node, leftStats, rightStats, crossJoinStats, context.session());
        };
        return Optional.of(normalizer.normalize(result, node.getOutputSymbols()));
    }

    private Optional<PlanNodeStatsEstimate> tryComputeLazyInnerJoinStats(
            JoinNode node,
            PlanNodeStatsEstimate leftStats,
            PlanNodeStatsEstimate rightStats,
            double crossJoinRowCount,
            Session session)
    {
        List<Symbol> outputSymbols = node.getOutputSymbols();
        if (outputSymbols.size() < LAZY_JOIN_MIN_OUTPUT_SYMBOLS) {
            return Optional.empty();
        }
        if (isInfinite(crossJoinRowCount)) {
            return Optional.empty();
        }
        if (Math.max(leftStats.lazyDepth(), rightStats.lazyDepth()) + 1 > MAX_LAZY_JOIN_DEPTH
                || leftStats.lazyLeafCount() + rightStats.lazyLeafCount() > MAX_LAZY_JOIN_LEAVES) {
            return Optional.empty();
        }

        Optional<Expression> filter = node.getFilter();
        if (filter.isPresent() && !isSingleSideEffectFreeFilter(filter.get())) {
            return Optional.empty();
        }

        Set<Symbol> droppedSymbols = collectDroppedSymbols(
                node.getLeft().getOutputSymbols(),
                node.getLeftOutputSymbols(),
                node.getRight().getOutputSymbols(),
                node.getRightOutputSymbols());
        if (droppedSymbols == null) {
            return Optional.empty();
        }

        if (crossJoinRowCount == 0.0) {
            return Optional.of(PlanNodeStatsEstimate.createLazyJoinStats(
                    0.0,
                    0.0,
                    0.0,
                    false,
                    leftStats,
                    rightStats,
                    ImmutableMap.of(),
                    droppedSymbols,
                    node.getLeftOutputSymbols(),
                    node.getRightOutputSymbols(),
                    outputSymbols));
        }

        List<EquiJoinClause> clauses = node.getCriteria();
        List<PlanNodeStatsEstimate> clauseEstimates = new ArrayList<>(clauses.size());
        Map<Symbol, SymbolStatsEstimate> crossClauseStats = new HashMap<>(clauses.size() * 4);
        for (int i = 0; i < clauses.size(); i++) {
            EquiJoinClause clause = clauses.get(i);
            Symbol leftSym = clause.getLeft();
            Symbol rightSym = clause.getRight();

            SymbolStatsEstimate leftCross = crossClauseStats.computeIfAbsent(
                    leftSym,
                    sym -> normalizeSymbolStats(sym, leftStats.getSymbolStatistics(sym), crossJoinRowCount));
            SymbolStatsEstimate rightCross = crossClauseStats.computeIfAbsent(
                    rightSym,
                    sym -> normalizeSymbolStats(sym, rightStats.getSymbolStatistics(sym), crossJoinRowCount));

            PlanNodeStatsEstimate clauseInput = buildClauseStats(crossJoinRowCount, leftSym, leftCross, rightSym, rightCross);
            Expression predicate = comparison(metadata, getCharVarcharCoercion(session), EQUAL, leftSym.toSymbolReference(), rightSym.toSymbolReference());
            clauseEstimates.add(filterStatsCalculator.filterStats(clauseInput, predicate, session));
        }

        PlanNodeStatsEstimate crossRowCountEstimate = new PlanNodeStatsEstimate(crossJoinRowCount, ImmutableMap.of());
        double equiJoinRowCount = estimateCorrelatedConjunctionRowCount(
                crossRowCountEstimate,
                clauseEstimates,
                getJoinMultiClauseIndependenceFactor(session));
        if (isNaN(equiJoinRowCount)) {
            return Optional.of(PlanNodeStatsEstimate.unknown());
        }

        Map<Symbol, SymbolStatsEstimate> equiOverrides = new HashMap<>(clauses.size() * 4);
        for (int i = 0; i < clauses.size(); i++) {
            EquiJoinClause clause = clauses.get(i);
            SymbolStatsEstimate leftCross = crossClauseStats.get(clause.getLeft());
            SymbolStatsEstimate rightCross = crossClauseStats.get(clause.getRight());
            StatisticRange leftRange = StatisticRange.from(leftCross);
            StatisticRange rightRange = StatisticRange.from(rightCross);

            StatisticRange intersect = leftRange.intersect(rightRange);
            double leftFilterValue = firstNonNaN(leftRange.overlapPercentWith(intersect), 1);
            double rightFilterValue = firstNonNaN(rightRange.overlapPercentWith(intersect), 1);
            double leftNdvInRange = leftFilterValue * leftRange.getDistinctValuesCount();
            double rightNdvInRange = rightFilterValue * rightRange.getDistinctValuesCount();
            double retainedNdv = MoreMath.min(leftNdvInRange, rightNdvInRange);

            SymbolStatsEstimate newLeftStats = buildFrom(leftCross)
                    .setNullsFraction(0)
                    .setStatisticsRange(intersect)
                    .setDistinctValuesCount(retainedNdv)
                    .build();

            SymbolStatsEstimate newRightStats = buildFrom(rightCross)
                    .setNullsFraction(0)
                    .setStatisticsRange(intersect)
                    .setDistinctValuesCount(retainedNdv)
                    .build();

            equiOverrides.put(clause.getLeft(), newLeftStats);
            equiOverrides.put(clause.getRight(), newRightStats);
        }

        // Normalize equi-join overrides at equiJoinRowCount (matching filterByEquiJoinClauses)
        for (Map.Entry<Symbol, SymbolStatsEstimate> entry : equiOverrides.entrySet()) {
            entry.setValue(normalizeSymbolStats(entry.getKey(), entry.getValue(), equiJoinRowCount));
        }

        if (filter.isEmpty()) {
            // Apply SimpleStatsRule normalization pass at equiJoinRowCount to overrides
            ImmutableMap.Builder<Symbol, SymbolStatsEstimate> finalOverrides = ImmutableMap.builderWithExpectedSize(equiOverrides.size());
            for (Map.Entry<Symbol, SymbolStatsEstimate> entry : equiOverrides.entrySet()) {
                Symbol sym = entry.getKey();
                if (!droppedSymbols.contains(sym)) {
                    finalOverrides.put(sym, normalizeSymbolStats(sym, entry.getValue(), equiJoinRowCount));
                }
            }
            return Optional.of(PlanNodeStatsEstimate.createLazyJoinStats(
                    equiJoinRowCount,
                    crossJoinRowCount,
                    equiJoinRowCount,
                    false,
                    leftStats,
                    rightStats,
                    finalOverrides.buildOrThrow(),
                    droppedSymbols,
                    node.getLeftOutputSymbols(),
                    node.getRightOutputSymbols(),
                    outputSymbols));
        }

        // Single side-effect-free non-equi filter: evaluate on only the filter's referenced symbols
        Expression filterExpression = filter.get();
        Set<Symbol> filterSymbols = extractUnique(filterExpression);
        PlanNodeStatsEstimate.Builder filterInputBuilder = PlanNodeStatsEstimate.builder()
                .setOutputRowCount(equiJoinRowCount);
        for (Symbol sym : filterSymbols) {
            SymbolStatsEstimate symStats = equiOverrides.get(sym);
            if (symStats == null) {
                SymbolStatsEstimate base = leftStats.findSymbolStatistics(sym);
                if (base == null) {
                    base = rightStats.findSymbolStatistics(sym);
                }
                if (base != null && !base.isUnknown()) {
                    symStats = normalizeSymbolStats(sym, normalizeSymbolStats(sym, base, crossJoinRowCount), equiJoinRowCount);
                }
            }
            if (symStats != null && !symStats.isUnknown()) {
                filterInputBuilder.addSymbolStatistics(sym, symStats);
            }
        }

        PlanNodeStatsEstimate filteredStats = filterStatsCalculator.filterStats(filterInputBuilder.build(), filterExpression, session);
        if (filteredStats.isOutputRowCountUnknown()) {
            double finalRowCount = equiJoinRowCount * UNKNOWN_FILTER_COEFFICIENT;
            ImmutableMap.Builder<Symbol, SymbolStatsEstimate> finalOverrides = ImmutableMap.builderWithExpectedSize(equiOverrides.size());
            for (Map.Entry<Symbol, SymbolStatsEstimate> entry : equiOverrides.entrySet()) {
                Symbol sym = entry.getKey();
                if (!droppedSymbols.contains(sym)) {
                    SymbolStatsEstimate norm = normalizeSymbolStats(sym, entry.getValue(), finalRowCount);
                    finalOverrides.put(sym, normalizeSymbolStats(sym, norm, finalRowCount));
                }
            }
            return Optional.of(PlanNodeStatsEstimate.createLazyJoinStats(
                    finalRowCount,
                    crossJoinRowCount,
                    equiJoinRowCount,
                    true,
                    leftStats,
                    rightStats,
                    finalOverrides.buildOrThrow(),
                    droppedSymbols,
                    node.getLeftOutputSymbols(),
                    node.getRightOutputSymbols(),
                    outputSymbols));
        }

        double finalRowCount = filteredStats.getOutputRowCount();
        Map<Symbol, SymbolStatsEstimate> finalOverrides = new HashMap<>(equiOverrides.size() + filterSymbols.size());
        for (Map.Entry<Symbol, SymbolStatsEstimate> entry : equiOverrides.entrySet()) {
            Symbol sym = entry.getKey();
            if (!droppedSymbols.contains(sym) && !filterSymbols.contains(sym)) {
                SymbolStatsEstimate norm = normalizeSymbolStats(sym, entry.getValue(), finalRowCount);
                finalOverrides.put(sym, normalizeSymbolStats(sym, norm, finalRowCount));
            }
        }
        for (Symbol sym : filterSymbols) {
            if (!droppedSymbols.contains(sym)) {
                SymbolStatsEstimate symStats = filteredStats.getSymbolStatistics(sym);
                finalOverrides.put(sym, normalizeSymbolStats(sym, symStats, finalRowCount));
            }
        }

        return Optional.of(PlanNodeStatsEstimate.createLazyJoinStats(
                finalRowCount,
                crossJoinRowCount,
                equiJoinRowCount,
                true,
                leftStats,
                rightStats,
                ImmutableMap.copyOf(finalOverrides),
                droppedSymbols,
                node.getLeftOutputSymbols(),
                node.getRightOutputSymbols(),
                outputSymbols));
    }

    private static boolean isSingleSideEffectFreeFilter(Expression filter)
    {
        if (matchComparison(filter) != null) {
            return true;
        }
        if (filter instanceof IsNull) {
            return true;
        }
        if (filter instanceof Call call
                && call.function().name().equals(builtinFunctionName(NOT_FUNCTION_NAME))
                && call.arguments().size() == 1
                && call.arguments().getFirst() instanceof IsNull) {
            return true;
        }
        return false;
    }

    @Nullable
    private static Set<Symbol> collectDroppedSymbols(
            List<Symbol> leftSourceSymbols,
            List<Symbol> leftOutputSymbols,
            List<Symbol> rightSourceSymbols,
            List<Symbol> rightOutputSymbols)
    {
        int leftDroppedCount = leftSourceSymbols.size() - leftOutputSymbols.size();
        int rightDroppedCount = rightSourceSymbols.size() - rightOutputSymbols.size();
        if (leftDroppedCount < 0 || rightDroppedCount < 0 || leftDroppedCount + rightDroppedCount > MAX_LAZY_DROPPED_SYMBOLS) {
            return null;
        }
        if (leftDroppedCount == 0 && rightDroppedCount == 0) {
            // Fast check: when sizes match, verify exact order unless same list reference
            if ((leftSourceSymbols == leftOutputSymbols || leftSourceSymbols.equals(leftOutputSymbols))
                    && (rightSourceSymbols == rightOutputSymbols || rightSourceSymbols.equals(rightOutputSymbols))) {
                return ImmutableSet.of();
            }
            return null;
        }
        ImmutableSet.Builder<Symbol> dropped = ImmutableSet.builderWithExpectedSize(leftDroppedCount + rightDroppedCount);
        if (!collectDroppedFromSide(leftSourceSymbols, leftOutputSymbols, dropped)
                || !collectDroppedFromSide(rightSourceSymbols, rightOutputSymbols, dropped)) {
            return null;
        }
        return dropped.build();
    }

    private static boolean collectDroppedFromSide(List<Symbol> sourceSymbols, List<Symbol> outputSymbols, ImmutableSet.Builder<Symbol> dropped)
    {
        if (sourceSymbols == outputSymbols) {
            return true;
        }
        int outSize = outputSymbols.size();
        int srcSize = sourceSymbols.size();
        int outIdx = 0;
        for (int srcIdx = 0; srcIdx < srcSize; srcIdx++) {
            Symbol srcSym = sourceSymbols.get(srcIdx);
            if (outIdx < outSize && srcSym.equals(outputSymbols.get(outIdx))) {
                outIdx++;
            }
            else {
                dropped.add(srcSym);
            }
        }
        return outIdx == outSize;
    }

    private static PlanNodeStatsEstimate buildClauseStats(
            double outputRowCount,
            Symbol leftSym,
            SymbolStatsEstimate leftStats,
            Symbol rightSym,
            SymbolStatsEstimate rightStats)
    {
        boolean leftKnown = !leftStats.isUnknown();
        boolean rightKnown = !rightStats.isUnknown();
        if (!leftKnown && !rightKnown) {
            return new PlanNodeStatsEstimate(outputRowCount, ImmutableMap.of());
        }
        if (leftSym.equals(rightSym)) {
            return new PlanNodeStatsEstimate(outputRowCount, ImmutableMap.of(leftSym, leftStats));
        }
        if (leftKnown && rightKnown) {
            return new PlanNodeStatsEstimate(outputRowCount, ImmutableMap.of(leftSym, leftStats, rightSym, rightStats));
        }
        if (leftKnown) {
            return new PlanNodeStatsEstimate(outputRowCount, ImmutableMap.of(leftSym, leftStats));
        }
        return new PlanNodeStatsEstimate(outputRowCount, ImmutableMap.of(rightSym, rightStats));
    }

    @SuppressWarnings("ArgumentSelectionDefectChecker")
    private PlanNodeStatsEstimate computeFullJoinStats(
            JoinNode node,
            PlanNodeStatsEstimate leftStats,
            PlanNodeStatsEstimate rightStats,
            PlanNodeStatsEstimate crossJoinStats,
            Session session)
    {
        PlanNodeStatsEstimate rightJoinComplementStats = calculateJoinComplementStats(node.getFilter(), flippedCriteria(node), rightStats, leftStats);
        return addJoinComplementStats(
                rightStats,
                computeLeftJoinStats(node, leftStats, rightStats, crossJoinStats, session),
                rightJoinComplementStats);
    }

    private PlanNodeStatsEstimate computeLeftJoinStats(
            JoinNode node,
            PlanNodeStatsEstimate leftStats,
            PlanNodeStatsEstimate rightStats,
            PlanNodeStatsEstimate crossJoinStats,
            Session session)
    {
        PlanNodeStatsEstimate innerJoinStats = computeInnerJoinStats(node, crossJoinStats, session);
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
            PlanNodeStatsEstimate crossJoinStats,
            Session session)
    {
        PlanNodeStatsEstimate innerJoinStats = computeInnerJoinStats(node, crossJoinStats, session);
        PlanNodeStatsEstimate rightJoinComplementStats = calculateJoinComplementStats(node.getFilter(), flippedCriteria(node), rightStats, leftStats);
        return addJoinComplementStats(
                rightStats,
                innerJoinStats,
                rightJoinComplementStats);
    }

    private PlanNodeStatsEstimate computeInnerJoinStats(JoinNode node, PlanNodeStatsEstimate crossJoinStats, Session session)
    {
        List<EquiJoinClause> equiJoinCriteria = node.getCriteria();

        if (equiJoinCriteria.isEmpty()) {
            if (node.getFilter().isEmpty()) {
                return crossJoinStats;
            }
            // TODO: this might explode stats
            return filterStatsCalculator.filterStats(crossJoinStats, node.getFilter().get(), session);
        }

        PlanNodeStatsEstimate equiJoinEstimate = filterByEquiJoinClauses(crossJoinStats, node.getCriteria(), session);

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

    private PlanNodeStatsEstimate filterByEquiJoinClauses(
            PlanNodeStatsEstimate stats,
            Collection<EquiJoinClause> clauses,
            Session session)
    {
        checkArgument(!clauses.isEmpty(), "clauses is empty");
        // Join equality clauses are usually correlated. Therefore, we shouldn't treat each join equality
        // clause separately because stats estimates would be way off.
        // Only the clause symbols influence FilterStatsCalculator's outputRowCount, so restrict the
        // input estimate to those two symbols to avoid cloning and normalizing unrelated wide columns.
        List<PlanNodeStatsEstimate> knownEstimates = new ArrayList<>(clauses.size());
        for (EquiJoinClause clause : clauses) {
            PlanNodeStatsEstimate clauseInput = buildClauseStats(
                    stats.getOutputRowCount(),
                    clause.getLeft(),
                    stats.getSymbolStatistics(clause.getLeft()),
                    clause.getRight(),
                    stats.getSymbolStatistics(clause.getRight()));
            Expression predicate = comparison(metadata, getCharVarcharCoercion(session), EQUAL, clause.getLeft().toSymbolReference(), clause.getRight().toSymbolReference());
            knownEstimates.add(filterStatsCalculator.filterStats(clauseInput, predicate, session));
        }

        double outputRowCount = estimateCorrelatedConjunctionRowCount(
                stats,
                knownEstimates,
                getJoinMultiClauseIndependenceFactor(session));
        if (isNaN(outputRowCount)) {
            return PlanNodeStatsEstimate.unknown();
        }
        return normalizer.normalize(new PlanNodeStatsEstimate(outputRowCount, intersectCorrelatedJoinClause(stats, clauses)));
    }

    private static Map<Symbol, SymbolStatsEstimate> intersectCorrelatedJoinClause(
            PlanNodeStatsEstimate stats,
            Collection<EquiJoinClause> clauses)
    {
        // Add initial statistics (including stats for columns which are not part of equi-join clauses)
        PlanNodeStatsEstimate.Builder result = PlanNodeStatsEstimate.builder()
                .addSymbolStatistics(stats.getSymbolStatistics());

        for (EquiJoinClause clause : clauses) {
            // we just clear null fraction and adjust ranges here, selectivity is handled outside this function
            SymbolStatsEstimate leftStats = stats.getSymbolStatistics(clause.getLeft());
            SymbolStatsEstimate rightStats = stats.getSymbolStatistics(clause.getRight());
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

            result.addSymbolStatistics(clause.getLeft(), newLeftStats)
                    .addSymbolStatistics(clause.getRight(), newRightStats);
        }
        return result.build().getSymbolStatistics();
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
        if (outputRowCount == 0.0) {
            List<Symbol> leftSymbols = node.getLeft().getOutputSymbols();
            List<Symbol> rightSymbols = node.getRight().getOutputSymbols();
            ImmutableMap.Builder<Symbol, SymbolStatsEstimate> zeroStats = ImmutableMap.builderWithExpectedSize(leftSymbols.size() + rightSymbols.size());
            for (int i = 0; i < leftSymbols.size(); i++) {
                zeroStats.put(leftSymbols.get(i), SymbolStatsEstimate.zero());
            }
            for (int i = 0; i < rightSymbols.size(); i++) {
                zeroStats.put(rightSymbols.get(i), SymbolStatsEstimate.zero());
            }
            return new PlanNodeStatsEstimate(0.0, zeroStats.buildOrThrow());
        }

        PlanNodeStatsEstimate.Builder builder = PlanNodeStatsEstimate.builder()
                .setOutputRowCount(outputRowCount);

        Map<Symbol, SymbolStatsEstimate> leftSymbolStats = leftStats.getSymbolStatistics();
        if (!leftSymbolStats.isEmpty()) {
            List<Symbol> leftSymbols = node.getLeft().getOutputSymbols();
            for (int i = 0; i < leftSymbols.size(); i++) {
                Symbol symbol = leftSymbols.get(i);
                SymbolStatsEstimate symbolStats = leftSymbolStats.get(symbol);
                if (symbolStats != null && !symbolStats.isUnknown()) {
                    builder.addSymbolStatistics(symbol, symbolStats);
                }
            }
        }

        Map<Symbol, SymbolStatsEstimate> rightSymbolStats = rightStats.getSymbolStatistics();
        if (!rightSymbolStats.isEmpty()) {
            List<Symbol> rightSymbols = node.getRight().getOutputSymbols();
            for (int i = 0; i < rightSymbols.size(); i++) {
                Symbol symbol = rightSymbols.get(i);
                SymbolStatsEstimate symbolStats = rightSymbolStats.get(symbol);
                if (symbolStats != null && !symbolStats.isUnknown()) {
                    builder.addSymbolStatistics(symbol, symbolStats);
                }
            }
        }

        return normalizer.normalize(builder.build());
    }

    private List<JoinNode.EquiJoinClause> flippedCriteria(JoinNode node)
    {
        return node.getCriteria().stream()
                .map(EquiJoinClause::flip)
                .collect(toImmutableList());
    }
}
