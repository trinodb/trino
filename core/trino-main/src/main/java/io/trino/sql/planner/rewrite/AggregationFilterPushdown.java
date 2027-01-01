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
import io.trino.Session;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.DomainTranslator;
import io.trino.sql.planner.DomainTranslator.ExtractionResult;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.ValuesNode;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.predicate.Domain.singleValue;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.DomainTranslator.getExtractionResult;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static java.util.stream.Collectors.partitioningBy;

/**
 * Replaces a filter on the result of a grouped aggregation with a filter on its input.
 */
public final class AggregationFilterPushdown
{
    private static final CatalogSchemaFunctionName COUNT_NAME = builtinFunctionName("count");
    private static final CatalogSchemaFunctionName BOOL_OR = builtinFunctionName("bool_or");

    private AggregationFilterPushdown() {}

    /**
     * Removes the groups whose masked {@code count()} is zero, or whose {@code bool_or} is not true, before the
     * aggregation, when the filter above the aggregation drops them anyway. A {@code count()} without a mask is never zero.
     * The nodes below the filter are read as they are, so the plan must not contain group references.
     */
    public static Optional<PlanNode> pushFilter(FilterNode filter, PlannerContext plannerContext, Session session, PlanNodeIdAllocator idAllocator)
    {
        PlanNode source = filter.getSource();
        Optional<ProjectNode> project = Optional.empty();
        if (source instanceof ProjectNode projectNode && projectNode.isIdentity()) {
            project = Optional.of(projectNode);
            source = projectNode.getSource();
        }
        if (!(source instanceof AggregationNode aggregation)) {
            return Optional.empty();
        }
        if (isGroupedCount(aggregation)) {
            return pushThroughCount(filter, aggregation, project, plannerContext, session, idAllocator);
        }
        if (isGroupedBoolOr(aggregation)) {
            return pushThroughBoolOr(filter, aggregation, project, plannerContext, session, idAllocator);
        }
        return Optional.empty();
    }

    /**
     * Push down aggregation's mask based on filter predicate.
     * <p>
     * The AggregationNode must satisfy {@link #isGroupedCount}.
     * <p>
     * If the filter predicate is `false` for the aggregation's result value `0`,
     * then the aggregation's mask can be removed from the aggregation, and
     * applied as a filter below the AggregationNode. After such transformation,
     * any group such that no rows of that group pass the filter, is removed
     * by the pushed down FilterNode, and so it is not processed by the
     * AggregationNode. Before the transformation, the group would be processed
     * by the AggregationNode, and return `0`, which would then be filtered out
     * by the root FilterNode.
     * <p>
     * After the mask pushdown, it is checked whether the root FilterNode is
     * still needed, based on the fact that the aggregation never returns `0`.
     * A `count()` without a mask never returns `0` either, so for it the filter
     * is only simplified.
     * <p>
     * Transforms:
     * <pre> {@code
     * - filter (count > 0 AND predicate)
     *     - aggregation
     *       group by a
     *       count <- count() mask: m
     *         - source (a, m)
     *       }
     * </pre>
     * into:
     * <pre> {@code
     * - filter (predicate)
     *     - aggregation
     *       group by a
     *       count <- count()
     *         - filter (m)
     *             - source (a, m)
     *       }
     * </pre>
     */
    public static Optional<PlanNode> pushThroughCount(
            FilterNode filterNode,
            AggregationNode aggregationNode,
            Optional<ProjectNode> projectNode,
            PlannerContext plannerContext,
            Session session,
            PlanNodeIdAllocator idAllocator)
    {
        Symbol countSymbol = getOnlyElement(aggregationNode.getAggregations().keySet());
        Aggregation aggregation = getOnlyElement(aggregationNode.getAggregations().values());

        DomainTranslator.ExtractionResult extractionResult = getExtractionResult(plannerContext, session, filterNode.getPredicate());
        TupleDomain<Symbol> tupleDomain = extractionResult.tupleDomain();

        if (tupleDomain.isNone()) {
            // Filter predicate is never satisfied. Replace filter with empty values.
            return Optional.of(new ValuesNode(filterNode.getId(), filterNode.getOutputSymbols()));
        }
        Domain countDomain = tupleDomain.getDomains().get().get(countSymbol);
        if (countDomain == null) {
            // Filter predicate domain contains all countSymbol values. Cannot filter out `0`.
            return Optional.empty();
        }
        if (countDomain.contains(Domain.singleValue(countDomain.getType(), 0L))) {
            // Filter predicate domain contains `0`. Cannot filter out `0`.
            return Optional.empty();
        }

        boolean containsAllCounts = countDomain.getValues().contains(ValueSet.ofRanges(Range.greaterThanOrEqual(countDomain.getType(), 1L)));
        if (aggregation.getMask().isEmpty() && !containsAllCounts) {
            return Optional.empty();
        }

        // Push down the aggregation's mask.
        PlanNode source = aggregation.getMask()
                .<PlanNode>map(mask -> new FilterNode(idAllocator.getNextId(), aggregationNode.getSource(), mask.toSymbolReference()))
                .orElse(aggregationNode.getSource());

        // Remove mask from the aggregation.
        Aggregation newAggregation = new Aggregation(
                aggregation.getResolvedFunction(),
                aggregation.getArguments(),
                aggregation.isDistinct(),
                aggregation.getFilter(),
                aggregation.getOrderingScheme(),
                Optional.empty());

        AggregationNode newAggregationNode = AggregationNode.builderFrom(aggregationNode)
                .setSource(source)
                .setAggregations(ImmutableMap.of(countSymbol, newAggregation))
                .build();

        // Restore identity projection if it is present in the original plan.
        PlanNode filterSource = projectNode.map(project -> project.replaceChildren(ImmutableList.of(newAggregationNode))).orElse(newAggregationNode);

        // Try to simplify filter above the aggregation.
        if (containsAllCounts) {
            // After filtering out `0` values, filter predicate's domain contains all remaining countSymbol values. Remove the countSymbol domain.
            TupleDomain<Symbol> newTupleDomain = tupleDomain.filter((symbol, _) -> !symbol.equals(countSymbol));
            Expression newPredicate = combineConjuncts(
                    new DomainTranslator(plannerContext.getMetadata()).toPredicate(getCharVarcharCoercion(session), newTupleDomain),
                    extractionResult.remainingExpression());
            if (newPredicate.equals(TRUE)) {
                return Optional.of(filterSource);
            }
            return Optional.of(new FilterNode(filterNode.getId(), filterSource, newPredicate));
        }

        // Filter predicate cannot be simplified.
        return Optional.of(filterNode.replaceChildren(ImmutableList.of(filterSource)));
    }

    public static boolean isGroupedCount(AggregationNode aggregationNode)
    {
        if (!isGroupedAggregation(aggregationNode)) {
            return false;
        }
        if (aggregationNode.getAggregations().size() != 1) {
            return false;
        }
        Aggregation aggregation = getOnlyElement(aggregationNode.getAggregations().values());

        if (aggregation.getFilter().isPresent()) {
            return false;
        }

        BoundSignature signature = aggregation.getResolvedFunction().signature();
        return signature.getArgumentTypes().isEmpty() && signature.getName().equals(COUNT_NAME);
    }

    private static boolean isGroupedAggregation(AggregationNode aggregationNode)
    {
        return aggregationNode.hasNonEmptyGroupingSet() &&
                aggregationNode.getGroupingSetCount() == 1 &&
                aggregationNode.getStep() == SINGLE;
    }

    /**
     * Push down aggregation's bool_or based on filter predicate.
     * <p>
     * The AggregationNode must satisfy {@link #isGroupedBoolOr}.
     * <p>
     * If the filter predicate is `false` for the aggregation's result value `false` or `null`,
     * then the aggregation can be removed from the aggregation node, and
     * applied as a filter below the AggregationNode. After such transformation,
     * any group such that no rows of that group pass the filter, is removed
     * by the pushed down FilterNode, and so it is not processed by the
     * AggregationNode. Before the transformation, the group would be processed
     * by the AggregationNode, and return `false` or `null`, which would then be filtered out
     * by the root FilterNode.
     * <p>
     * After the symbol pushdown, it is checked whether the root FilterNode is
     * still needed, based on the fact that the aggregation never returns `false` or `null`.
     * <p>
     * Transforms:
     * <pre> {@code
     * - filter (aggr_bool AND predicate)
     *   - aggregation
     *     group by a
     *     aggr_bool <- bool_or(s)
     *       - source (a, s)
     *       }
     * </pre>
     * into:
     * <pre> {@code
     * - filter (predicate)
     *   - project (aggr_bool=true)
     *     - aggregation
     *       group by a
     *         - filter (s)
     *           - source (a, s)
     *       }
     * </pre>
     */
    public static Optional<PlanNode> pushThroughBoolOr(
            FilterNode filterNode,
            AggregationNode aggregationNode,
            Optional<ProjectNode> projectNode,
            PlannerContext plannerContext,
            Session session,
            PlanNodeIdAllocator idAllocator)
    {
        Symbol boolOrSymbol = getOnlyElement(aggregationNode.getAggregations().keySet());
        Aggregation aggregation = getOnlyElement(aggregationNode.getAggregations().values());

        ExtractionResult extractionResult = getExtractionResult(plannerContext, session, filterNode.getPredicate());
        TupleDomain<Symbol> tupleDomain = extractionResult.tupleDomain();
        Expression remainingExpression = extractionResult.remainingExpression();

        if (tupleDomain.isNone()) {
            // Filter predicate is never satisfied. Replace filter with empty values.
            return Optional.of(new ValuesNode(filterNode.getId(), filterNode.getOutputSymbols()));
        }

        // boolOrSymbol (in remaining expressions) should only be used in Coalesce(boolOrSymbol, FALSE) expression
        List<Expression> conjuncts = extractConjuncts(remainingExpression);
        Map<Boolean, List<Expression>> expressions = conjuncts.stream()
                .filter(expression -> SymbolsExtractor.extractUnique(expression).contains(boolOrSymbol))
                .collect(partitioningBy(expression -> isSupportedCoalesce(expression, boolOrSymbol)));

        // unsupported expressions present
        if (!expressions.get(Boolean.FALSE).isEmpty()) {
            return Optional.empty();
        }
        Optional<Expression> boolOrCoalesce = Optional.ofNullable(expressions.get(Boolean.TRUE)).filter(expr -> !expr.isEmpty()).map(List::getFirst);
        Optional<Domain> boolOrDomain = Optional.ofNullable(tupleDomain.getDomains().get().get(boolOrSymbol));
        if (boolOrDomain.isPresent() && !boolOrDomain.get().equals(singleValue(BOOLEAN, true))) {
            return Optional.empty();
        }

        if (boolOrCoalesce.isEmpty() && boolOrDomain.isEmpty()) {
            return Optional.empty();
        }

        // Push down the aggregation's symbol.
        FilterNode source = new FilterNode(
                idAllocator.getNextId(),
                aggregationNode.getSource(),
                aggregation.getArguments().getFirst());

        // Remove boolOr symbol from the aggregation.
        AggregationNode newAggregationNode = AggregationNode.builderFrom(aggregationNode)
                .setSource(source)
                .setAggregations(ImmutableMap.of())
                .build();

        // Add boolOr projection.
        ProjectNode newProjectNode = new ProjectNode(
                idAllocator.getNextId(),
                newAggregationNode,
                Assignments.builder()
                        .putIdentities(newAggregationNode.getOutputSymbols())
                        .put(boolOrSymbol, TRUE)
                        .build());

        // Restore identity projection if it is present in the original plan.
        PlanNode filterSource = projectNode.map(project -> project.replaceChildren(ImmutableList.of(newProjectNode))).orElse(newProjectNode);

        if (boolOrCoalesce.isPresent()) {
            remainingExpression = combineConjuncts(conjuncts.stream().filter(expression -> !expression.equals(boolOrCoalesce.get())).toList());
        }

        TupleDomain<Symbol> newTupleDomain = tupleDomain.filter((symbol, _) -> !symbol.equals(boolOrSymbol));
        Expression newPredicate = combineConjuncts(
                new DomainTranslator(plannerContext.getMetadata()).toPredicate(getCharVarcharCoercion(session), newTupleDomain),
                remainingExpression);
        if (!newPredicate.equals(TRUE)) {
            return Optional.of(new FilterNode(filterNode.getId(), filterSource, newPredicate));
        }

        return Optional.of(filterSource);
    }

    private static boolean isSupportedCoalesce(Expression expression, Symbol boolOrSymbol)
    {
        if (!(expression instanceof Coalesce coalesce) || coalesce.operands().size() != 2) {
            return false;
        }
        Expression firstOperand = coalesce.operands().getFirst();
        Expression secondOperand = coalesce.operands().getLast();

        return firstOperand.equals(boolOrSymbol.toSymbolReference()) && secondOperand.equals(FALSE);
    }

    public static boolean isGroupedBoolOr(AggregationNode node)
    {
        if (!isGroupedAggregation(node)) {
            return false;
        }

        if (node.getAggregations().size() != 1) {
            return false;
        }

        Aggregation aggregation = getOnlyElement(node.getAggregations().values());
        if (aggregation.getFilter().isPresent() || aggregation.getMask().isPresent()) {
            return false;
        }

        return aggregation.getResolvedFunction().name().equals(BOOL_OR) && aggregation.getArguments().getFirst() instanceof Reference;
    }
}
