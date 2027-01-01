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
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.TrinoException;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;

import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.ImmutableSetMultimap.toImmutableSetMultimap;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.sql.ir.IrExpressions.cast;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrExpressions.mayFail;
import static io.trino.sql.ir.IrUtils.or;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

/**
 * Transforms selected aggregations from:
 * <pre> {@code
 * - Aggregation[key]: sum(aggr1), sum(aggr2), ..., sum(aggrN)
 *   - Project:
 *       aggr1 = CASE WHEN col=1 THEN expr ELSE 0
 *       aggr2 = CASE WHEN col=2 THEN expr ELSE null
 *       ...
 *       aggrN = CASE WHEN col=N THEN expr
 *     - source
 * }
 * </pre>
 * into:
 * <pre> {@code
 * - Aggregation[key]: sum(aggr1), sum(aggr2), ..., sum(aggrN)
 *   - Project:
 *       aggr1 = CASE WHEN col=1 THEN pre_aggregate
 *       aggr2 = CASE WHEN col=2 THEN pre_aggregate
 *       ..
 *       aggrN = CASE WHEN col=N THEN pre_aggregate
 *     - Aggregation[key, col]: pre_aggregate = sum(expr)
 *       - source
 * }
 * </pre>
 */
public final class CaseAggregations
{
    private static final int MIN_AGGREGATION_COUNT = 4;

    // BE EXTREMELY CAREFUL WHEN ADDING NEW FUNCTIONS TO THIS SET
    // This code appears to be generic, but is not. It only works because the allowed functions have very specific behavior.
    private static final CatalogSchemaFunctionName MAX = builtinFunctionName("max");

    private static final CatalogSchemaFunctionName MIN = builtinFunctionName("min");

    private static final CatalogSchemaFunctionName SUM = builtinFunctionName("sum");

    private static final Set<CatalogSchemaFunctionName> ALLOWED_FUNCTIONS = ImmutableSet.of(MAX, MIN, SUM);

    private CaseAggregations() {}

    public static Optional<PlanNode> preAggregate(
            AggregationNode aggregationNode,
            UnaryOperator<PlanNode> resolver,
            PlannerContext plannerContext,
            Session session,
            SymbolAllocator symbolAllocator,
            PlanNodeIdAllocator idAllocator)
    {
        if (aggregationNode.getStep() != SINGLE
                || aggregationNode.getGroupingSetCount() != 1
                || !(resolver.apply(aggregationNode.getSource()) instanceof ProjectNode projectNode)
                // prevents a loop
                || resolver.apply(projectNode.getSource()) instanceof AggregationNode) {
            return Optional.empty();
        }
        Optional<List<CaseAggregation>> aggregationsOptional = extractCaseAggregations(aggregationNode, projectNode, plannerContext, session, symbolAllocator);
        if (aggregationsOptional.isEmpty()) {
            return Optional.empty();
        }

        List<CaseAggregation> aggregations = aggregationsOptional.get();
        if (aggregations.size() < MIN_AGGREGATION_COUNT) {
            return Optional.empty();
        }

        Set<Symbol> extraGroupingKeys = aggregations.stream()
                .flatMap(expression -> SymbolsExtractor.extractUnique(expression.getOperand()).stream())
                .collect(toImmutableSet());
        if (extraGroupingKeys.size() != 1) {
            // pre-aggregation can have single extra symbol
            return Optional.empty();
        }

        Map<PreAggregationKey, PreAggregation> preAggregations = getPreAggregations(aggregations, plannerContext, session, symbolAllocator);
        if (preAggregations.size() == aggregations.size()) {
            // Aggregating every case separately has no gain in performance, and could be repeated forever
            return Optional.empty();
        }

        Assignments.Builder preGroupingExpressionsBuilder = Assignments.builder();
        preGroupingExpressionsBuilder.putIdentities(extraGroupingKeys);
        aggregationNode.getGroupingKeys().forEach(symbol -> preGroupingExpressionsBuilder.put(symbol, projectNode.getAssignments().get(symbol)));
        Assignments preGroupingExpressions = preGroupingExpressionsBuilder.build();

        ProjectNode preProjection = createPreProjection(
                projectNode.getSource(),
                preGroupingExpressions,
                preAggregations,
                idAllocator);
        AggregationNode preAggregation = createPreAggregation(
                preProjection,
                preGroupingExpressions.outputs(),
                preAggregations,
                idAllocator);
        Map<CaseAggregation, Symbol> newProjectionSymbols = getNewProjectionSymbols(aggregations, symbolAllocator);
        ProjectNode newProjection = createNewProjection(
                preAggregation,
                aggregationNode,
                projectNode,
                newProjectionSymbols,
                preAggregations);
        return Optional.of(createNewAggregation(newProjection, aggregationNode, newProjectionSymbols));
    }

    private static AggregationNode createNewAggregation(
            PlanNode source,
            AggregationNode aggregationNode,
            Map<CaseAggregation, Symbol> newProjectionSymbols)
    {
        return new AggregationNode(
                aggregationNode.getId(),
                source,
                newProjectionSymbols.entrySet().stream()
                        .collect(toImmutableMap(
                                entry -> entry.getKey().getAggregationSymbol(),
                                entry -> new Aggregation(
                                        entry.getKey().getCumulativeFunction(),
                                        ImmutableList.of(entry.getValue().toSymbolReference()),
                                        false,
                                        Optional.empty(),
                                        Optional.empty(),
                                        Optional.empty()))),
                aggregationNode.getGroupingSets(),
                aggregationNode.getPreGroupedSymbols(),
                aggregationNode.getStep(),
                aggregationNode.getGroupIdSymbol());
    }

    private static ProjectNode createNewProjection(
            PlanNode source,
            AggregationNode aggregationNode,
            ProjectNode projectNode,
            Map<CaseAggregation, Symbol> newProjectionSymbols,
            Map<PreAggregationKey, PreAggregation> preAggregations)
    {
        Assignments.Builder assignments = Assignments.builder();
        // grouping key expressions are already evaluated in pre-projection
        assignments.putIdentities(aggregationNode.getGroupingKeys());
        newProjectionSymbols.forEach((aggregation, symbol) -> assignments.put(
                symbol,
                new Case(ImmutableList.of(
                        new WhenClause(
                                aggregation.getOperand(),
                                preAggregations.get(new PreAggregationKey(aggregation)).getAggregationSymbol().toSymbolReference())),
                        aggregation.getCumulativeAggregationDefaultValue())));
        return new ProjectNode(projectNode.getId(), source, assignments.build());
    }

    private static Map<CaseAggregation, Symbol> getNewProjectionSymbols(List<CaseAggregation> aggregations, SymbolAllocator symbolAllocator)
    {
        return aggregations.stream()
                .collect(toImmutableMap(
                        identity(),
                        // new projection has the same type as original aggregation
                        aggregation -> symbolAllocator.newSymbol(aggregation.getAggregationSymbol())));
    }

    private static AggregationNode createPreAggregation(
            PlanNode source,
            Set<Symbol> groupingKeys,
            Map<PreAggregationKey, PreAggregation> preAggregations,
            PlanNodeIdAllocator idAllocator)
    {
        return new AggregationNode(
                idAllocator.getNextId(),
                source,
                preAggregations.entrySet().stream()
                        .collect(toImmutableMap(
                                entry -> entry.getValue().getAggregationSymbol(),
                                entry -> new Aggregation(
                                        entry.getKey().getFunction(),
                                        ImmutableList.of(entry.getValue().getProjectionSymbol().toSymbolReference()),
                                        false,
                                        Optional.empty(),
                                        Optional.empty(),
                                        Optional.empty()))),
                singleGroupingSet(groupingKeys),
                ImmutableList.of(),
                SINGLE,
                Optional.empty());
    }

    private static ProjectNode createPreProjection(
            PlanNode source,
            Assignments groupingExpressions,
            Map<PreAggregationKey, PreAggregation> preAggregations,
            PlanNodeIdAllocator idAllocator)
    {
        Assignments.Builder assignments = Assignments.builder();
        assignments.putAll(groupingExpressions);
        preAggregations.values().forEach(aggregation -> assignments.put(aggregation.getProjectionSymbol(), aggregation.getProjection()));
        return new ProjectNode(idAllocator.getNextId(), source, assignments.build());
    }

    private static Map<PreAggregationKey, PreAggregation> getPreAggregations(
            List<CaseAggregation> aggregations,
            PlannerContext plannerContext,
            Session session,
            SymbolAllocator symbolAllocator)
    {
        return aggregations.stream()
                .collect(toImmutableSetMultimap(PreAggregationKey::new, identity()))
                .asMap().entrySet().stream().collect(toImmutableMap(
                        Entry::getKey,
                        entry -> {
                            PreAggregationKey key = entry.getKey();
                            Set<CaseAggregation> caseAggregations = (Set<CaseAggregation>) entry.getValue();
                            Expression preProjection = key.projection;

                            // Cast pre-projection if needed to match aggregation input type.
                            // This is because entire "CASE WHEN" expression could be wrapped in CAST.
                            Type preProjectionType = getType(preProjection);
                            Type aggregationInputType = getOnlyElement(key.getFunction().signature().getArgumentTypes());
                            if (!preProjectionType.equals(aggregationInputType)) {
                                preProjection = cast(plannerContext.getTypeManager(), getCharVarcharCoercion(session), preProjection, aggregationInputType);
                            }

                            // Wrap the preProjection with IF to retain the conditional nature on the CASE aggregation(s) during pre-aggregation
                            if (mayFail(plannerContext, getCharVarcharCoercion(session), preProjection)) {
                                Expression unionConditions = or(caseAggregations.stream()
                                        .map(CaseAggregation::getOperand)
                                        .collect(toImmutableSet()));
                                preProjection = ifExpression(unionConditions, preProjection);
                            }

                            Symbol preProjectionSymbol = symbolAllocator.newSymbol(preProjection);
                            Symbol preAggregationSymbol = symbolAllocator.newSymbol(caseAggregations.iterator().next().getAggregationSymbol());
                            return new PreAggregation(preAggregationSymbol, preProjection, preProjectionSymbol);
                        }));
    }

    private static Optional<List<CaseAggregation>> extractCaseAggregations(
            AggregationNode aggregationNode,
            ProjectNode projectNode,
            PlannerContext plannerContext,
            Session session,
            SymbolAllocator symbolAllocator)
    {
        ImmutableList.Builder<CaseAggregation> caseAggregations = ImmutableList.builder();
        for (Entry<Symbol, Aggregation> aggregation : aggregationNode.getAggregations().entrySet()) {
            Optional<CaseAggregation> caseAggregation = extractCaseAggregation(
                    aggregation.getKey(),
                    aggregation.getValue(),
                    projectNode,
                    plannerContext,
                    session,
                    symbolAllocator);
            if (caseAggregation.isEmpty()) {
                return Optional.empty();
            }
            caseAggregations.add(caseAggregation.get());
        }
        return Optional.of(caseAggregations.build());
    }

    private static Optional<CaseAggregation> extractCaseAggregation(
            Symbol aggregationSymbol,
            Aggregation aggregation,
            ProjectNode projectNode,
            PlannerContext plannerContext,
            Session session,
            SymbolAllocator symbolAllocator)
    {
        if (aggregation.getArguments().size() != 1
                || !(aggregation.getArguments().get(0) instanceof Reference)
                || aggregation.isDistinct()
                || aggregation.getFilter().isPresent()
                || aggregation.getMask().isPresent()
                || aggregation.getOrderingScheme().isPresent()) {
            // aggregation must be a basic aggregation
            return Optional.empty();
        }

        ResolvedFunction resolvedFunction = aggregation.getResolvedFunction();
        CatalogSchemaFunctionName name = resolvedFunction.signature().getName();
        if (!ALLOWED_FUNCTIONS.contains(name)) {
            // only cumulative aggregations (e.g. that can be split into aggregation of aggregations) are supported
            return Optional.empty();
        }

        Symbol projectionSymbol = Symbol.from(aggregation.getArguments().get(0));
        Expression projection = projectNode.getAssignments().get(projectionSymbol);
        Expression unwrappedProjection;
        // unwrap top-level cast
        if (projection instanceof Cast cast) {
            unwrappedProjection = cast.expression();
        }
        else {
            unwrappedProjection = projection;
        }

        if (!(unwrappedProjection instanceof Case caseExpression)) {
            return Optional.empty();
        }

        if (caseExpression.whenClauses().size() != 1) {
            return Optional.empty();
        }

        // The pre-aggregation evaluates the operand once per group and shares one result between aggregations
        if (!isDeterministic(caseExpression)) {
            return Optional.empty();
        }

        Type aggregationType = resolvedFunction.signature().getReturnType();
        ResolvedFunction cumulativeFunction;
        try {
            cumulativeFunction = plannerContext.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), name.functionName(), ImmutableList.of(aggregationType));
        }
        catch (TrinoException e) {
            // there is no cumulative aggregation
            return Optional.empty();
        }

        if (!cumulativeFunction.signature().getReturnType().equals(aggregationType)) {
            // aggregation type after rewrite must not change
            return Optional.empty();
        }

        Expression defaultValue = optimizeExpression(caseExpression.defaultValue(), plannerContext, session, symbolAllocator);
        if (defaultValue instanceof Constant(Type type, Object value)) {
            if (value != null) {
                if (!name.equals(SUM)) {
                    return Optional.empty();
                }

                // sum aggregation is only supported if default value is null or 0, otherwise it wouldn't be cumulative
                if (!value.equals(0L) && !value.equals(0.0d) && !value.equals(Int128.ZERO)) {
                    return Optional.empty();
                }

                if (!(type instanceof BigintType)
                        && type != INTEGER
                        && type != SMALLINT
                        && type != TINYINT
                        && type != DOUBLE
                        && type != REAL
                        && !(type instanceof DecimalType)) {
                    return Optional.empty();
                }
            }

            return Optional.of(new CaseAggregation(
                    aggregationSymbol,
                    resolvedFunction,
                    cumulativeFunction,
                    caseExpression.whenClauses().get(0).operand(),
                    caseExpression.whenClauses().get(0).result(),
                    cast(plannerContext.getTypeManager(), getCharVarcharCoercion(session), caseExpression.defaultValue(), aggregationType)));
        }

        return Optional.empty();
    }

    private static Type getType(Expression expression)
    {
        return expression.type();
    }

    private static Expression optimizeExpression(Expression expression, PlannerContext plannerContext, Session session, SymbolAllocator symbolAllocator)
    {
        return plannerContext.getExpressionOptimizer().process(expression, session, symbolAllocator, ImmutableMap.of()).orElse(expression);
    }

    private static class CaseAggregation
    {
        // original aggregation symbol
        private final Symbol aggregationSymbol;
        // original aggregation function
        private final ResolvedFunction function;
        // cumulative aggregation function (e.g. aggregation of aggregations)
        private final ResolvedFunction cumulativeFunction;
        // CASE expression only operand expression
        private final Expression operand;
        // CASE expression only result expression
        private final Expression result;
        // default value of cumulative aggregation
        private final Expression cumulativeAggregationDefaultValue;

        public CaseAggregation(
                Symbol aggregationSymbol,
                ResolvedFunction function,
                ResolvedFunction cumulativeFunction,
                Expression operand,
                Expression result,
                Expression cumulativeAggregationDefaultValue)
        {
            this.aggregationSymbol = requireNonNull(aggregationSymbol, "aggregationSymbol is null");
            this.function = requireNonNull(function, "function is null");
            this.cumulativeFunction = requireNonNull(cumulativeFunction, "cumulativeFunction is null");
            this.operand = requireNonNull(operand, "operand is null");
            this.result = requireNonNull(result, "result is null");
            this.cumulativeAggregationDefaultValue = requireNonNull(cumulativeAggregationDefaultValue, "cumulativeAggregationDefaultValue is null");
        }

        public Symbol getAggregationSymbol()
        {
            return aggregationSymbol;
        }

        public ResolvedFunction getFunction()
        {
            return function;
        }

        public ResolvedFunction getCumulativeFunction()
        {
            return cumulativeFunction;
        }

        public Expression getOperand()
        {
            return operand;
        }

        public Expression getResult()
        {
            return result;
        }

        public Expression getCumulativeAggregationDefaultValue()
        {
            return cumulativeAggregationDefaultValue;
        }
    }

    private static class PreAggregationKey
    {
        // original aggregation function
        private final ResolvedFunction function;
        // projected input to aggregation (CASE expression only result expression)
        private final Expression projection;

        private PreAggregationKey(CaseAggregation aggregation)
        {
            this.function = aggregation.getFunction();
            this.projection = aggregation.getResult();
        }

        public ResolvedFunction getFunction()
        {
            return function;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            PreAggregationKey that = (PreAggregationKey) o;
            return Objects.equals(function, that.function) &&
                    Objects.equals(projection, that.projection);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(function, projection);
        }
    }

    private static class PreAggregation
    {
        private final Symbol aggregationSymbol;
        private final Expression projection;
        private final Symbol projectionSymbol;

        public PreAggregation(Symbol aggregationSymbol, Expression projection, Symbol projectionSymbol)
        {
            this.aggregationSymbol = requireNonNull(aggregationSymbol, "aggregationSymbol is null");
            this.projection = requireNonNull(projection, "projection is null");
            this.projectionSymbol = requireNonNull(projectionSymbol, "projectionSymbol is null");
        }

        public Symbol getAggregationSymbol()
        {
            return aggregationSymbol;
        }

        public Expression getProjection()
        {
            return projection;
        }

        public Symbol getProjectionSymbol()
        {
            return projectionSymbol;
        }
    }
}
