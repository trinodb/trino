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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Inject;
import io.trino.Session;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Booleans;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionRewriter;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.IrVisitor;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.DomainTranslator;
import io.trino.sql.planner.DomainTranslator.ExtractionResult;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.util.DisjointSet;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.getFilterConjunctionIndependenceFactor;
import static io.trino.cost.ComparisonStatsCalculator.estimateExpressionToExpressionComparison;
import static io.trino.cost.ComparisonStatsCalculator.estimateExpressionToLiteralComparison;
import static io.trino.cost.PlanNodeStatsEstimateMath.addStatsAndSumDistinctValues;
import static io.trino.cost.PlanNodeStatsEstimateMath.capStats;
import static io.trino.cost.PlanNodeStatsEstimateMath.estimateCorrelatedConjunctionRowCount;
import static io.trino.cost.PlanNodeStatsEstimateMath.intersectCorrelatedStats;
import static io.trino.cost.PlanNodeStatsEstimateMath.subtractSubsetStats;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.statistics.StatsUtil.toStatsRepresentation;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.DynamicFilters.isDynamicFilter;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrExpressions.isConstantNull;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.type.BooleanOperators.NOT_FUNCTION_NAME;
import static java.lang.Double.NaN;
import static java.lang.Double.isNaN;
import static java.lang.Double.min;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public class FilterStatsCalculator
{
    static final double UNKNOWN_FILTER_COEFFICIENT = 0.9;

    private final PlannerContext plannerContext;
    private final ScalarStatsCalculator scalarStatsCalculator;
    private final StatsNormalizer normalizer;

    @Inject
    public FilterStatsCalculator(PlannerContext plannerContext, ScalarStatsCalculator scalarStatsCalculator, StatsNormalizer normalizer)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.scalarStatsCalculator = requireNonNull(scalarStatsCalculator, "scalarStatsCalculator is null");
        this.normalizer = requireNonNull(normalizer, "normalizer is null");
    }

    public PlanNodeStatsEstimate filterStats(
            PlanNodeStatsEstimate statsEstimate,
            Expression predicate,
            Session session)
    {
        return filterStats(statsEstimate, predicate, session, TupleDomain.all());
    }

    PlanNodeStatsEstimate filterStats(PlanNodeStatsEstimate statsEstimate, Expression predicate, Session session, TupleDomain<Symbol> enforced)
    {
        Expression simplifiedExpression = simplifyExpression(session, predicate);
        return new FilterExpressionStatsCalculatingVisitor(statsEstimate, session)
                .process(withInferredBounds(simplifiedExpression, session, enforced));
    }

    // Calls without a dedicated estimator (e.g. LIKE and starts_with) can imply
    // bounds on an input column. Use those bounds only for costing, retaining
    // the unknown selectivity of any residual. Never expand an IN or an OR here.
    private Expression withInferredBounds(Expression predicate, Session session, TupleDomain<Symbol> enforced)
    {
        List<Expression> conjuncts = extractConjuncts(predicate);
        if (conjuncts.stream().noneMatch(FilterStatsCalculator::needsDomainEstimate)) {
            return predicate;
        }

        Function<Expression, ExtractionResult> extract = DomainTranslator.extractor(plannerContext, session);
        List<TupleDomain<Symbol>> domains = new ArrayList<>();
        List<Expression> remaining = new ArrayList<>();
        for (Expression conjunct : conjuncts) {
            if (needsDomainEstimate(conjunct)) {
                ExtractionResult result = extract.apply(conjunct);
                domains.add(result.tupleDomain());
                remaining.add(result.remainingExpression());
            }
            else {
                remaining.add(conjunct);
            }
        }
        TupleDomain<Symbol> inferred = TupleDomain.intersect(domains);
        if (inferred.isAll()) {
            return predicate;
        }
        if (inferred.isNone()) {
            return Booleans.FALSE;
        }

        // Intersect explicit and inferred bounds before estimating selectivity.
        // A bound already present in the filter must only be estimated once.
        Set<Symbol> constrained = inferred.getDomains().orElseThrow().keySet();
        List<Expression> residuals = new ArrayList<>();
        for (Expression term : remaining) {
            if (isBoundOn(term, constrained)) {
                ExtractionResult result = extract.apply(term);
                domains.add(result.tupleDomain());
                residuals.add(result.remainingExpression());
            }
            else {
                residuals.add(term);
            }
        }
        // The source statistics already account for bounds enforced by the scan.
        TupleDomain<Symbol> unenforced = TupleDomain.intersect(domains)
                .filter((symbol, domain) -> !domain.contains(enforced.getDomain(symbol, symbol.type())));
        Expression bounds = new DomainTranslator(plannerContext.getMetadata()).toPredicate(getCharVarcharCoercion(session), unenforced);
        return combineConjuncts(bounds, combineConjuncts(residuals));
    }

    private static boolean needsDomainEstimate(Expression expression)
    {
        return expression instanceof Call call &&
                !call.function().name().equals(builtinFunctionName(NOT_FUNCTION_NAME)) &&
                matchComparison(call) == null &&
                !isDynamicFilter(call);
    }

    private static boolean isBoundOn(Expression expression, Set<Symbol> symbols)
    {
        Comparison comparison = matchComparison(expression);
        if (!(comparison instanceof Comparison.Equal || comparison instanceof Comparison.LessThan || comparison instanceof Comparison.LessThanOrEqual)) {
            return false;
        }
        return (comparison.left() instanceof Reference left && comparison.right() instanceof Constant && symbols.contains(Symbol.from(left))) ||
                (comparison.right() instanceof Reference right && comparison.left() instanceof Constant && symbols.contains(Symbol.from(right)));
    }

    private Expression simplifyExpression(Session session, Expression predicate)
    {
        // TODO reuse io.trino.sql.planner.iterative.rule.SimplifyExpressions.rewrite
        Expression value = plannerContext.getExpressionOptimizer().process(predicate, session, new SymbolAllocator(extractUnique(predicate)), ImmutableMap.of()).orElse(predicate);

        if (value instanceof Constant constant && constant.value() == null) {
            // Expression evaluates to SQL null, which in Filter is equivalent to false. This assumes the expression is a top-level expression (eg. not in NOT).
            value = Booleans.FALSE;
        }

        return value;
    }

    private class FilterExpressionStatsCalculatingVisitor
            extends IrVisitor<PlanNodeStatsEstimate, Void>
    {
        private final PlanNodeStatsEstimate input;
        private final Session session;

        FilterExpressionStatsCalculatingVisitor(PlanNodeStatsEstimate input, Session session)
        {
            this.input = input;
            this.session = session;
        }

        @Override
        public PlanNodeStatsEstimate process(Expression node, @Nullable Void context)
        {
            PlanNodeStatsEstimate output;
            if (input.getOutputRowCount() == 0 || input.isOutputRowCountUnknown()) {
                output = input;
            }
            else {
                output = super.process(node, context);
            }
            return normalizer.normalize(output);
        }

        @Override
        protected PlanNodeStatsEstimate visitExpression(Expression node, Void context)
        {
            return PlanNodeStatsEstimate.unknown();
        }

        @Override
        protected PlanNodeStatsEstimate visitLogical(Logical node, Void context)
        {
            return switch (node.operator()) {
                case AND -> estimateLogicalAnd(node.terms());
                case OR -> estimateLogicalOr(node.terms());
            };
        }

        private PlanNodeStatsEstimate estimateLogicalAnd(List<Expression> terms)
        {
            double filterConjunctionIndependenceFactor = getFilterConjunctionIndependenceFactor(session);
            List<PlanNodeStatsEstimate> estimates = estimateCorrelatedExpressions(terms, filterConjunctionIndependenceFactor);
            double outputRowCount = estimateCorrelatedConjunctionRowCount(
                    input,
                    estimates,
                    filterConjunctionIndependenceFactor);
            if (isNaN(outputRowCount)) {
                return PlanNodeStatsEstimate.unknown();
            }
            return normalizer.normalize(new PlanNodeStatsEstimate(outputRowCount, intersectCorrelatedStats(estimates)));
        }

        /**
         * There can be multiple predicate expressions for the same symbol, e.g. x > 0 AND x <= 1, x BETWEEN 1 AND 10.
         * We attempt to detect such cases in extractCorrelatedGroups and calculate a combined estimate for each
         * such group of expressions. This is done so that we don't apply the above scaling factors when combining estimates
         * from conjunction of multiple predicates on the same symbol and underestimate the output.
         **/
        private List<PlanNodeStatsEstimate> estimateCorrelatedExpressions(List<Expression> terms, double filterConjunctionIndependenceFactor)
        {
            List<List<Expression>> extractedCorrelatedGroups = extractCorrelatedGroups(terms, filterConjunctionIndependenceFactor);
            ImmutableList.Builder<PlanNodeStatsEstimate> estimatesBuilder = ImmutableList.builderWithExpectedSize(extractedCorrelatedGroups.size());
            boolean hasUnestimatedTerm = false;
            for (List<Expression> correlatedExpressions : extractedCorrelatedGroups) {
                PlanNodeStatsEstimate combinedEstimate = PlanNodeStatsEstimate.unknown();
                for (Expression expression : correlatedExpressions) {
                    PlanNodeStatsEstimate estimate;
                    // combinedEstimate is unknown until the 1st known estimated term
                    if (combinedEstimate.isOutputRowCountUnknown()) {
                        estimate = process(expression);
                    }
                    else {
                        estimate = new FilterExpressionStatsCalculatingVisitor(combinedEstimate, session)
                                .process(expression);
                    }

                    if (estimate.isOutputRowCountUnknown()) {
                        hasUnestimatedTerm = true;
                    }
                    else {
                        // update combinedEstimate only when the term estimate is known so that all the known estimates
                        // can be applied progressively through FilterExpressionStatsCalculatingVisitor calls.
                        combinedEstimate = estimate;
                    }
                }
                estimatesBuilder.add(combinedEstimate);
            }
            if (hasUnestimatedTerm) {
                estimatesBuilder.add(PlanNodeStatsEstimate.unknown());
            }
            return estimatesBuilder.build();
        }

        private PlanNodeStatsEstimate estimateLogicalOr(List<Expression> terms)
        {
            // A null term matches no rows, so it adds nothing to the union
            List<Expression> nonNullTerms = terms.stream()
                    .filter(term -> !isConstantNull(term))
                    .collect(toImmutableList());
            if (nonNullTerms.isEmpty()) {
                return process(Booleans.FALSE);
            }

            PlanNodeStatsEstimate previous = process(nonNullTerms.get(0));
            if (previous.isOutputRowCountUnknown()) {
                return PlanNodeStatsEstimate.unknown();
            }

            for (int i = 1; i < nonNullTerms.size(); i++) {
                PlanNodeStatsEstimate current = process(nonNullTerms.get(i));
                if (current.isOutputRowCountUnknown()) {
                    return PlanNodeStatsEstimate.unknown();
                }

                PlanNodeStatsEstimate andEstimate = new FilterExpressionStatsCalculatingVisitor(previous, session).process(nonNullTerms.get(i));
                if (andEstimate.isOutputRowCountUnknown()) {
                    return PlanNodeStatsEstimate.unknown();
                }

                previous = capStats(
                        subtractSubsetStats(
                                addStatsAndSumDistinctValues(previous, current),
                                andEstimate),
                        input);
            }

            return previous;
        }

        @Override
        protected PlanNodeStatsEstimate visitConstant(Constant node, Void context)
        {
            if (node.type().equals(BOOLEAN) && node.value() != null) {
                if ((boolean) node.value()) {
                    return input;
                }

                PlanNodeStatsEstimate.Builder result = PlanNodeStatsEstimate.builder();
                result.setOutputRowCount(0.0);
                input.getSymbolsWithKnownStatistics().forEach(symbol -> result.addSymbolStatistics(symbol, SymbolStatsEstimate.zero()));
                return result.build();
            }

            return super.visitConstant(node, context);
        }

        @Override
        protected PlanNodeStatsEstimate visitIsNull(IsNull node, Void context)
        {
            if (node.value() instanceof Reference reference) {
                Symbol symbol = Symbol.from(reference);
                SymbolStatsEstimate symbolStats = input.getSymbolStatistics(symbol);
                PlanNodeStatsEstimate.Builder result = PlanNodeStatsEstimate.buildFrom(input);
                result.setOutputRowCount(input.getOutputRowCount() * symbolStats.getNullsFraction());
                result.addSymbolStatistics(symbol, SymbolStatsEstimate.builder()
                        .setNullsFraction(1.0)
                        .setLowValue(NaN)
                        .setHighValue(NaN)
                        .setDistinctValuesCount(0.0)
                        .build());
                return result.build();
            }
            return PlanNodeStatsEstimate.unknown();
        }

        @Override
        protected PlanNodeStatsEstimate visitLet(Let node, Void context)
        {
            // Inline the bound reference back into the body and re-estimate. Stats estimation has no
            // side effects, so the runtime "evaluate value once" guarantee of `Let` doesn't need to be
            // preserved here — what matters is that the dissolved expression has the same symbol-level
            // statistics as the bound form.
            Expression inlined = ExpressionTreeRewriter.rewriteWith(
                    new ExpressionRewriter<>()
                    {
                        @Override
                        public Expression rewriteReference(Reference reference, Void context, ExpressionTreeRewriter<Void> treeRewriter)
                        {
                            return reference.name().equals(node.name().name()) ? node.value() : reference;
                        }
                    },
                    node.body());
            return process(inlined);
        }

        @Override
        protected PlanNodeStatsEstimate visitIn(In node, Void context)
        {
            SymbolStatsEstimate valueStats = getExpressionStats(node.value());
            if (valueStats.isUnknown()) {
                return PlanNodeStatsEstimate.unknown();
            }

            Optional<Symbol> valueSymbol = node.value() instanceof Reference reference
                    ? Optional.of(Symbol.from(reference))
                    : Optional.empty();
            Set<Symbol> valueSymbols = extractUnique(node.value());
            FilterExpressionStatsCalculatingVisitor narrowedValueVisitor =
                    new FilterExpressionStatsCalculatingVisitor(narrowInput(valueSymbols), session);

            PlanNodeStatsEstimate inEstimate = null;
            for (Expression inValue : node.valueList()) {
                // A constant item left by the optimizer never equals a constant value
                if (inValue instanceof Constant && node.value() instanceof Constant) {
                    continue;
                }

                FilterExpressionStatsCalculatingVisitor equalityVisitor;
                if (inValue instanceof Constant) {
                    equalityVisitor = narrowedValueVisitor;
                }
                else {
                    Set<Symbol> inValueSymbols = extractUnique(inValue);
                    if (inValueSymbols.isEmpty() || valueSymbols.containsAll(inValueSymbols)) {
                        equalityVisitor = narrowedValueVisitor;
                    }
                    else {
                        ImmutableSet<Symbol> equalitySymbols = ImmutableSet.<Symbol>builderWithExpectedSize(valueSymbols.size() + inValueSymbols.size())
                                .addAll(valueSymbols)
                                .addAll(inValueSymbols)
                                .build();
                        equalityVisitor = new FilterExpressionStatsCalculatingVisitor(narrowInput(equalitySymbols), session);
                    }
                }

                PlanNodeStatsEstimate equalityEstimate = normalizer.normalize(equalityVisitor.estimateComparison(EQUAL, node.value(), inValue));
                if (equalityEstimate.isOutputRowCountUnknown()) {
                    return PlanNodeStatsEstimate.unknown();
                }

                // Only outputRowCount and valueSymbol stats are read from inEstimate; keep only valueSymbol
                // when folding across items so the reduction stays O(K) even if valueList references symbols.
                if (valueSymbol.isPresent()) {
                    Symbol symbol = valueSymbol.get();
                    Map<Symbol, SymbolStatsEstimate> equalitySymbolStats = equalityEstimate.getSymbolStatistics();
                    if (equalitySymbolStats.size() > 1 || (equalitySymbolStats.size() == 1 && !equalitySymbolStats.containsKey(symbol))) {
                        SymbolStatsEstimate symbolStats = equalitySymbolStats.get(symbol);
                        equalityEstimate = new PlanNodeStatsEstimate(
                                equalityEstimate.getOutputRowCount(),
                                symbolStats != null ? ImmutableMap.of(symbol, symbolStats) : ImmutableMap.of());
                    }
                }
                else if (!equalityEstimate.getSymbolStatistics().isEmpty()) {
                    equalityEstimate = new PlanNodeStatsEstimate(equalityEstimate.getOutputRowCount(), ImmutableMap.of());
                }

                inEstimate = inEstimate == null
                        ? equalityEstimate
                        : addStatsAndSumDistinctValues(inEstimate, equalityEstimate);
            }

            if (inEstimate == null || inEstimate.isOutputRowCountUnknown()) {
                return PlanNodeStatsEstimate.unknown();
            }

            double notNullValuesBeforeIn = input.getOutputRowCount() * (1 - valueStats.getNullsFraction());

            PlanNodeStatsEstimate.Builder result = PlanNodeStatsEstimate.buildFrom(input);
            result.setOutputRowCount(min(inEstimate.getOutputRowCount(), notNullValuesBeforeIn));

            if (valueSymbol.isPresent()) {
                Symbol symbol = valueSymbol.get();
                SymbolStatsEstimate newSymbolStats = inEstimate.getSymbolStatistics(symbol)
                        .mapDistinctValuesCount(newDistinctValuesCount -> min(newDistinctValuesCount, valueStats.getDistinctValuesCount()));
                result.addSymbolStatistics(symbol, newSymbolStats);
            }
            return result.build();
        }

        private PlanNodeStatsEstimate narrowInput(Set<Symbol> symbols)
        {
            if (symbols.isEmpty()) {
                return new PlanNodeStatsEstimate(input.getOutputRowCount(), ImmutableMap.of());
            }
            Map<Symbol, SymbolStatsEstimate> inputSymbolStats = input.getSymbolStatistics();
            if (inputSymbolStats.isEmpty()) {
                return input;
            }
            ImmutableMap.Builder<Symbol, SymbolStatsEstimate> narrowed = ImmutableMap.builderWithExpectedSize(symbols.size());
            for (Symbol symbol : symbols) {
                SymbolStatsEstimate symbolStats = inputSymbolStats.get(symbol);
                if (symbolStats != null) {
                    narrowed.put(symbol, symbolStats);
                }
            }
            return new PlanNodeStatsEstimate(input.getOutputRowCount(), narrowed.buildOrThrow());
        }

        @SuppressWarnings("ArgumentSelectionDefectChecker")
        private PlanNodeStatsEstimate estimateComparison(ComparisonOperator operator, Expression left, Expression right)
        {
            checkArgument(!(left instanceof Constant && right instanceof Constant), "Literal-to-literal not supported here, should be eliminated earlier");

            if (!(left instanceof Reference) && right instanceof Reference) {
                // normalize so that symbol is on the left
                return estimateComparison(operator.flip(), right, left);
            }

            if (left instanceof Constant) {
                // normalize so that literal is on the right
                return estimateComparison(operator.flip(), right, left);
            }

            if (left instanceof Reference && left.equals(right)) {
                return process(not(plannerContext.getMetadata(), getCharVarcharCoercion(session), new IsNull(left)));
            }

            SymbolStatsEstimate leftStats = getExpressionStats(left);
            Optional<Symbol> leftSymbol = left instanceof Reference ? Optional.of(Symbol.from(left)) : Optional.empty();
            if (right instanceof Constant constant) {
                Type type = right.type();
                Object literalValue = constant.value();
                if (literalValue == null) {
                    // Comparison with NULL is never true
                    return input.mapOutputRowCount(_ -> 0.);
                }
                OptionalDouble literal = toStatsRepresentation(type, literalValue);
                return estimateExpressionToLiteralComparison(input, leftStats, leftSymbol, literal, operator);
            }

            SymbolStatsEstimate rightStats = getExpressionStats(right);
            if (rightStats.isSingleValue()) {
                OptionalDouble value = isNaN(rightStats.getLowValue()) ? OptionalDouble.empty() : OptionalDouble.of(rightStats.getLowValue());
                return estimateExpressionToLiteralComparison(input, leftStats, leftSymbol, value, operator);
            }

            Optional<Symbol> rightSymbol = right instanceof Reference ? Optional.of(Symbol.from(right)) : Optional.empty();
            return estimateExpressionToExpressionComparison(input, leftStats, leftSymbol, rightStats, rightSymbol, operator);
        }

        @Override
        protected PlanNodeStatsEstimate visitCall(Call node, Void context)
        {
            if (matchComparison(node) instanceof Comparison comparison) {
                return estimateComparison(comparison.operator(), comparison.left(), comparison.right());
            }

            if (isDynamicFilter(node)) {
                return process(Booleans.TRUE, context);
            }
            else if (node.function().name().equals(builtinFunctionName(NOT_FUNCTION_NAME))) {
                Expression argument = node.arguments().getFirst();
                if (argument instanceof IsNull inner) {
                    if (inner.value() instanceof Reference reference) {
                        Symbol symbol = Symbol.from(reference);
                        SymbolStatsEstimate symbolStats = input.getSymbolStatistics(symbol);
                        PlanNodeStatsEstimate.Builder result = PlanNodeStatsEstimate.buildFrom(input);
                        result.setOutputRowCount(input.getOutputRowCount() * (1 - symbolStats.getNullsFraction()));
                        result.addSymbolStatistics(symbol, symbolStats.mapNullsFraction(_ -> 0.0));
                        return result.build();
                    }
                    return PlanNodeStatsEstimate.unknown();
                }
                return subtractSubsetStats(input, process(argument));
            }

            return PlanNodeStatsEstimate.unknown();
        }

        private SymbolStatsEstimate getExpressionStats(Expression expression)
        {
            if (expression instanceof Reference reference) {
                Symbol symbol = Symbol.from(reference);
                return requireNonNull(input.getSymbolStatistics(symbol), () -> format("No statistics for symbol %s", symbol));
            }
            return scalarStatsCalculator.calculate(expression, input, session);
        }
    }

    private static List<List<Expression>> extractCorrelatedGroups(List<Expression> terms, double filterConjunctionIndependenceFactor)
    {
        if (filterConjunctionIndependenceFactor == 1) {
            // Allows the filters to be estimated as if there is no correlation between any of the terms
            return ImmutableList.of(terms);
        }

        List<Set<Symbol>> termSymbols = new ArrayList<>(terms.size());
        // Partition symbols into disjoint sets such that the symbols belonging to different disjoint sets
        // do not appear together in any expression.
        DisjointSet<Symbol> symbolsPartitioner = new DisjointSet<>();
        for (Expression term : terms) {
            Set<Symbol> expressionSymbols = extractUnique(term);
            termSymbols.add(expressionSymbols);
            if (expressionSymbols.isEmpty()) {
                continue;
            }
            Iterator<Symbol> iterator = expressionSymbols.iterator();
            Symbol first = iterator.next();
            // Ensure that symbol is added to DisjointSet when there is only one symbol in the set
            symbolsPartitioner.find(first);
            while (iterator.hasNext()) {
                symbolsPartitioner.findAndUnion(first, iterator.next());
            }
        }

        // Group terms by the root of their symbols' set, in order of first appearance.
        // Terms with no symbols form one group placed last, because the combined estimate depends on group order.
        Map<Symbol, List<Expression>> expressionsByGroup = new LinkedHashMap<>();
        List<Expression> symbollessTerms = new ArrayList<>();
        for (int i = 0; i < terms.size(); i++) {
            Expression term = terms.get(i);
            Set<Symbol> expressionSymbols = termSymbols.get(i);
            if (expressionSymbols.isEmpty()) {
                symbollessTerms.add(term);
            }
            else {
                Symbol groupKey = symbolsPartitioner.find(expressionSymbols.iterator().next());
                expressionsByGroup.computeIfAbsent(groupKey, _ -> new ArrayList<>()).add(term);
            }
        }

        ImmutableList.Builder<List<Expression>> groups = ImmutableList.builderWithExpectedSize(
                expressionsByGroup.size() + (symbollessTerms.isEmpty() ? 0 : 1));
        groups.addAll(expressionsByGroup.values());
        if (!symbollessTerms.isEmpty()) {
            groups.add(symbollessTerms);
        }
        return groups.build();
    }
}
