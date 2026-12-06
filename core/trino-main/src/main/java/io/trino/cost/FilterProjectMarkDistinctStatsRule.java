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

import io.trino.Session;
import io.trino.cost.StatsCalculator.Context;
import io.trino.matching.Pattern;
import io.trino.sql.ir.Booleans;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Lookup;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static io.trino.SystemSessionProperties.isDefaultFilterFactorEnabled;
import static io.trino.cost.FilterStatsCalculator.UNKNOWN_FILTER_COEFFICIENT;
import static io.trino.cost.FilterStatsCalculator.isFailExpression;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.plan.Patterns.filter;
import static io.trino.type.BooleanOperators.NOT_FUNCTION_NAME;
import static java.lang.Double.isNaN;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

public class FilterProjectMarkDistinctStatsRule
        extends SimpleStatsRule<FilterNode>
{
    private static final Pattern<FilterNode> PATTERN = filter();

    private final StatsNormalizer normalizer;
    private final FilterStatsCalculator filterStatsCalculator;

    public FilterProjectMarkDistinctStatsRule(StatsNormalizer normalizer, FilterStatsCalculator filterStatsCalculator)
    {
        super(normalizer);
        this.normalizer = requireNonNull(normalizer, "normalizer is null");
        this.filterStatsCalculator = requireNonNull(filterStatsCalculator, "filterStatsCalculator is null");
    }

    @Override
    public Pattern<FilterNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    protected Optional<PlanNodeStatsEstimate> doCalculate(FilterNode node, Context context)
    {
        PlanNode nodeSource = context.lookup().resolve(node.getSource());
        MarkDistinctNode markDistinctNode;
        if (nodeSource instanceof ProjectNode projectNode) {
            if (!projectNode.isIdentity()) {
                return Optional.empty();
            }
            PlanNode projectNodeSource = context.lookup().resolve(projectNode.getSource());
            if (!(projectNodeSource instanceof MarkDistinctNode value)) {
                return Optional.empty();
            }
            markDistinctNode = value;
        }
        else if (nodeSource instanceof MarkDistinctNode value) {
            markDistinctNode = value;
        }
        else {
            return Optional.empty();
        }

        return calculate(node, markDistinctNode, context.statsProvider(), context.lookup(), context.session());
    }

    private Optional<PlanNodeStatsEstimate> calculate(
            FilterNode filterNode,
            MarkDistinctNode markDistinctNode,
            StatsProvider statsProvider,
            Lookup lookup,
            Session session)
    {
        PlanNodeStatsEstimate markDistinctSourceStats = statsProvider.getStats(markDistinctNode.getSource());
        if (markDistinctSourceStats.isOutputRowCountUnknown()) {
            return Optional.empty();
        }

        Optional<MarkerFilter> markerFilter = extractMarkerFilter(filterNode.getPredicate(), markDistinctNode.getMarkerSymbol());
        if (markerFilter.isEmpty()) {
            return Optional.empty();
        }

        double sourceRows = markDistinctSourceStats.getOutputRowCount();
        if (sourceRows == 0.0) {
            return Optional.of(PlanNodeStatsEstimate.buildFrom(markDistinctSourceStats)
                    .setOutputRowCount(0.0)
                    .addSymbolStatistics(markDistinctNode.getMarkerSymbol(), SymbolStatsEstimate.zero())
                    .build());
        }

        double distinctRows = MarkDistinctStatsRule.estimateDistinctRows(markDistinctNode, markDistinctSourceStats, lookup);
        Optional<MarkerEstimate> markerEstimate = switch (markerFilter.get().kind()) {
            case POSITIVE_FILTER -> {
                if (isNaN(distinctRows)) {
                    yield Optional.empty();
                }
                yield Optional.of(new MarkerEstimate(min(distinctRows, sourceRows), constantBooleanStats(true)));
            }
            case NEGATIVE_FILTER -> {
                if (isNaN(distinctRows)) {
                    yield Optional.empty();
                }
                double outputRows = max(sourceRows - min(distinctRows, sourceRows), 0.0);
                SymbolStatsEstimate markerStats = outputRows == 0.0 ? SymbolStatsEstimate.zero() : constantBooleanStats(false);
                yield Optional.of(new MarkerEstimate(outputRows, markerStats));
            }
            case DISTINCT_ASSERTION -> {
                double outputRows = isNaN(distinctRows) ? sourceRows : min(distinctRows, sourceRows);
                yield Optional.of(new MarkerEstimate(outputRows, constantBooleanStats(true)));
            }
        };
        if (markerEstimate.isEmpty()) {
            return Optional.empty();
        }

        PlanNodeStatsEstimate baseStats = normalizer.normalize(
                PlanNodeStatsEstimate.buildFrom(markDistinctSourceStats)
                        .setOutputRowCount(markerEstimate.get().outputRows())
                        .addSymbolStatistics(markDistinctNode.getMarkerSymbol(), markerEstimate.get().markerStats())
                        .build(),
                filterNode.getSource().getOutputSymbols());

        PlanNodeStatsEstimate filteredStats = filterStatsCalculator.filterStats(baseStats, markerFilter.get().remainingPredicate(), session);
        if (isDefaultFilterFactorEnabled(session) && filteredStats.isOutputRowCountUnknown()) {
            return Optional.of(baseStats.mapOutputRowCount(rowCount -> rowCount * UNKNOWN_FILTER_COEFFICIENT));
        }
        return Optional.of(filteredStats);
    }

    private static SymbolStatsEstimate constantBooleanStats(boolean value)
    {
        double statsValue = value ? 1.0 : 0.0;
        return SymbolStatsEstimate.builder()
                .setLowValue(statsValue)
                .setHighValue(statsValue)
                .setDistinctValuesCount(1.0)
                .setNullsFraction(0.0)
                .setAverageRowSize(BOOLEAN.getFixedSize())
                .build();
    }

    private static Optional<MarkerFilter> extractMarkerFilter(Expression predicate, Symbol markerSymbol)
    {
        List<Expression> conjuncts = extractConjuncts(predicate);
        MarkerFilterKind matchedKind = null;
        Expression matchedConjunct = null;
        List<Expression> remainingConjuncts = new ArrayList<>(conjuncts.size());

        for (Expression conjunct : conjuncts) {
            Optional<MarkerFilterKind> kind = classifyMarkerConjunct(conjunct, markerSymbol);
            if (kind.isPresent()) {
                if (matchedConjunct != null) {
                    return Optional.empty();
                }
                matchedKind = kind.get();
                matchedConjunct = conjunct;
            }
            else {
                remainingConjuncts.add(conjunct);
            }
        }

        if (matchedConjunct == null) {
            return Optional.empty();
        }

        return Optional.of(new MarkerFilter(matchedKind, combineConjuncts(remainingConjuncts)));
    }

    private static Optional<MarkerFilterKind> classifyMarkerConjunct(Expression conjunct, Symbol markerSymbol)
    {
        Reference marker = markerSymbol.toSymbolReference();
        if (isMarkerTruePredicate(conjunct, marker)) {
            return Optional.of(MarkerFilterKind.POSITIVE_FILTER);
        }
        if (isMarkerFalsePredicate(conjunct, marker)) {
            return Optional.of(MarkerFilterKind.NEGATIVE_FILTER);
        }
        if (isDistinctAssertion(conjunct, marker)) {
            return Optional.of(MarkerFilterKind.DISTINCT_ASSERTION);
        }
        return Optional.empty();
    }

    private static boolean isMarkerTruePredicate(Expression expression, Reference marker)
    {
        if (expression.equals(marker)) {
            return true;
        }
        if (matchComparison(expression) instanceof Comparison.Equal(Expression left, Expression right)) {
            return (left.equals(marker) && right.equals(Booleans.TRUE))
                    || (right.equals(marker) && left.equals(Booleans.TRUE));
        }
        if (matchComparison(expression) instanceof Comparison.NotEqual(Expression left, Expression right)) {
            return (left.equals(marker) && right.equals(Booleans.FALSE))
                    || (right.equals(marker) && left.equals(Booleans.FALSE));
        }
        return false;
    }

    private static boolean isMarkerFalsePredicate(Expression expression, Reference marker)
    {
        if (expression instanceof Call call
                && call.function().name().equals(builtinFunctionName(NOT_FUNCTION_NAME))
                && call.arguments().size() == 1
                && call.arguments().getFirst().equals(marker)) {
            return true;
        }
        if (matchComparison(expression) instanceof Comparison.Equal(Expression left, Expression right)) {
            return (left.equals(marker) && right.equals(Booleans.FALSE))
                    || (right.equals(marker) && left.equals(Booleans.FALSE));
        }
        if (matchComparison(expression) instanceof Comparison.NotEqual(Expression left, Expression right)) {
            return (left.equals(marker) && right.equals(Booleans.TRUE))
                    || (right.equals(marker) && left.equals(Booleans.TRUE));
        }
        return false;
    }

    private static boolean isDistinctAssertion(Expression expression, Reference marker)
    {
        if (expression instanceof Match match
                && match.operand().equals(marker)
                && match.clauses().size() == 1) {
            MatchClause clause = match.clauses().getFirst();
            if (isMatchEqualityClause(clause, Booleans.TRUE)
                    && clause.result().equals(Booleans.TRUE)
                    && isFailExpression(match.defaultValue())) {
                return true;
            }
        }
        if (expression instanceof Case caseExpression && caseExpression.whenClauses().size() == 1) {
            WhenClause whenClause = caseExpression.whenClauses().getFirst();
            if (isMarkerFalsePredicate(whenClause.operand(), marker)
                    && isFailExpression(whenClause.result())
                    && caseExpression.defaultValue().equals(Booleans.TRUE)) {
                return true;
            }
            if (isMarkerTruePredicate(whenClause.operand(), marker)
                    && whenClause.result().equals(Booleans.TRUE)
                    && isFailExpression(caseExpression.defaultValue())) {
                return true;
            }
        }
        return false;
    }

    static boolean isMatchEqualityClause(MatchClause clause, Constant expected)
    {
        if (clause.bind() != null) {
            return false;
        }
        Reference parameter = clause.lambda().arguments().getFirst().toSymbolReference();
        if (matchComparison(clause.lambda().body()) instanceof Comparison.Equal(Expression left, Expression right)) {
            return (left.equals(parameter) && right.equals(expected))
                    || (right.equals(parameter) && left.equals(expected));
        }
        return false;
    }

    private enum MarkerFilterKind
    {
        POSITIVE_FILTER,
        NEGATIVE_FILTER,
        DISTINCT_ASSERTION,
    }

    private record MarkerEstimate(double outputRows, SymbolStatsEstimate markerStats)
    {
        private MarkerEstimate
        {
            requireNonNull(markerStats, "markerStats is null");
        }
    }

    private record MarkerFilter(MarkerFilterKind kind, Expression remainingPredicate)
    {
        private MarkerFilter
        {
            requireNonNull(kind, "kind is null");
            requireNonNull(remainingPredicate, "remainingPredicate is null");
        }
    }
}
