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
import com.google.common.collect.Iterables;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.FunctionId;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.optimizations.Cardinality;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.ValuesNode;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.combineDisjunctsWithDefault;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static java.util.Objects.requireNonNull;

/**
 * Simplifies aggregations and turns their filters into masks.
 */
public final class AggregationRewrites
{
    private static final CatalogSchemaFunctionName BOOL_OR_NAME = builtinFunctionName("bool_or");
    private static final CatalogSchemaFunctionName ANY_VALUE_NAME = builtinFunctionName("any_value");

    private static final CatalogSchemaFunctionName COUNT_NAME = builtinFunctionName("count");

    private AggregationRewrites() {}

    public static boolean hasFilters(AggregationNode aggregation)
    {
        return aggregation.getAggregations()
                .values().stream()
                .anyMatch(e -> e.getFilter().isPresent());
    }

    /**
     * Implements filtered aggregations by transforming plans of the following shape:
     * <pre>
     * - Aggregation
     *        F1(...) FILTER (WHERE C1(...)),
     *        F2(...) FILTER (WHERE C2(...)), mask (m)
     *     - X
     * </pre>
     * into
     * <pre>
     * - Aggregation
     *        F1(...) mask ($0)
     *        F2(...) mask ($2)
     *     - Filter(mask ($0) OR mask ($2))
     *     - Project
     *            &lt;identity projections for existing fields&gt;
     *            $2 = m AND $1
     *     - Project
     *            &lt;identity projections for existing fields&gt;
     *            $0 = C1(...)
     *            $1 = C2(...)
     *         - X
     * </pre>
     */
    public static Optional<PlanNode> implementFilters(AggregationNode aggregationNode, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator)
    {
        Assignments.Builder newAssignments = Assignments.builder();
        ImmutableMap.Builder<Symbol, Aggregation> aggregations = ImmutableMap.builder();
        ImmutableList.Builder<Expression> maskSymbols = ImmutableList.builder();
        boolean aggregateWithoutFilterOrMaskPresent = false;

        for (Entry<Symbol, Aggregation> entry : aggregationNode.getAggregations().entrySet()) {
            Symbol output = entry.getKey();

            // strip the filters
            Aggregation aggregation = entry.getValue();
            Optional<Symbol> mask = aggregation.getMask();

            if (aggregation.getFilter().isPresent()) {
                Symbol filter = aggregation.getFilter().get();
                if (mask.isPresent()) {
                    Symbol newMask = symbolAllocator.newSymbol("mask", BOOLEAN);
                    Expression expression = and(mask.get().toSymbolReference(), filter.toSymbolReference());
                    newAssignments.put(newMask, expression);
                    mask = Optional.of(newMask);
                    maskSymbols.add(newMask.toSymbolReference());
                }
                else {
                    mask = Optional.of(filter);
                    maskSymbols.add(filter.toSymbolReference());
                }
            }
            else if (mask.isPresent()) {
                maskSymbols.add(mask.get().toSymbolReference());
            }
            else {
                aggregateWithoutFilterOrMaskPresent = true;
            }

            aggregations.put(output, new Aggregation(
                    aggregation.getResolvedFunction(),
                    aggregation.getArguments(),
                    aggregation.isDistinct(),
                    Optional.empty(),
                    aggregation.getOrderingScheme(),
                    mask));
        }

        Expression predicate = TRUE;
        if (!aggregationNode.hasNonEmptyGroupingSet() && !aggregateWithoutFilterOrMaskPresent) {
            predicate = combineDisjunctsWithDefault(maskSymbols.build(), TRUE);
        }

        // identity projection for all existing inputs
        newAssignments.putIdentities(aggregationNode.getSource().getOutputSymbols());

        return Optional.of(
                AggregationNode.builderFrom(aggregationNode)
                        .setId(idAllocator.getNextId())
                        .setSource(new FilterNode(
                                idAllocator.getNextId(),
                                new ProjectNode(
                                        idAllocator.getNextId(),
                                        aggregationNode.getSource(),
                                        newAssignments.build()),
                                predicate))
                        .setAggregations(aggregations.buildOrThrow())
                        .setPreGroupedSymbols(ImmutableList.of())
                        .build());
    }

    /// Limit the source of a global `bool_or` aggregation over a constant `true`
    /// argument to a single row.
    ///
    /// The result of `bool_or` over rows that are all `true` depends only on whether
    /// the source produces any row, so a single arbitrary row is sufficient. This is the
    /// shape of an uncorrelated EXISTS subquery, where the inserted limit prevents a full
    /// scan of the subquery source.
    ///
    /// Transforms:
    /// ```
    /// - aggregation
    ///   global grouping
    ///   bool <- bool_or(s)
    ///     - project (s := true)
    ///       - source
    /// ```
    /// into:
    /// ```
    /// - aggregation
    ///   global grouping
    ///   bool <- bool_or(s)
    ///     - project (s := true)
    ///       - limit (1)
    ///         - source
    /// ```
    ///
    /// Use it only after subquery planning is complete, when the aggregation source can no
    /// longer contain correlated references. Inserting the limit earlier could prevent
    /// decorrelation of EXISTS subqueries correlated with an outer query.
    ///
    /// @param node an aggregation that is a [global bool_or][#isGlobalBoolOr(AggregationNode)]
    /// @param project the resolved source of the aggregation
    public static Optional<PlanNode> limitBoolOrSource(AggregationNode node, ProjectNode project, Function<PlanNode, Cardinality> cardinality, PlanNodeIdAllocator idAllocator)
    {
        Aggregation aggregation = getOnlyElement(node.getAggregations().values());
        Symbol argument = Symbol.from(aggregation.getArguments().getFirst());
        if (!TRUE.equals(project.getAssignments().get(argument))) {
            return Optional.empty();
        }

        if (cardinality.apply(project.getSource()).isAtMostScalar()) {
            return Optional.empty();
        }

        LimitNode limit = new LimitNode(
                idAllocator.getNextId(),
                project.getSource(),
                1L,
                false);
        return Optional.of(node.replaceChildren(ImmutableList.of(project.replaceChildren(ImmutableList.of(limit)))));
    }

    public static boolean isGlobalBoolOr(AggregationNode node)
    {
        if (!node.hasSingleGlobalAggregation() || node.getStep() != SINGLE) {
            return false;
        }

        if (node.getAggregations().size() != 1) {
            return false;
        }

        Aggregation aggregation = getOnlyElement(node.getAggregations().values());
        if (aggregation.isDistinct() ||
                aggregation.getFilter().isPresent() ||
                aggregation.getMask().isPresent() ||
                aggregation.getOrderingScheme().isPresent()) {
            return false;
        }

        if (!aggregation.getResolvedFunction().name().equals(BOOL_OR_NAME)) {
            return false;
        }

        List<Expression> arguments = aggregation.getArguments();
        return arguments.size() == 1 && arguments.getFirst() instanceof Reference;
    }

    /**
     * Replaces a grouped single any_value aggregation with a RowNumberNode that keeps
     * one row per group. This is currently supported only when the argument is a row
     * constructor.
     *
     * @param node an aggregation that is a {@link #isGroupedSingleAnyValue grouped single any_value}
     * @param source the resolved source of the aggregation
     */
    public static Optional<PlanNode> optimizeSingleAnyValue(AggregationNode node, ProjectNode source, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator)
    {
        Aggregation aggregation = getOnlyElement(node.getAggregations().values());
        Symbol value = Symbol.from(getOnlyElement(aggregation.getArguments()));

        // TODO: support any non-null input when we support nullability in the planner
        if (!(source.getAssignments().get(value) instanceof Row)) {
            return Optional.empty();
        }

        Symbol rowNumber = symbolAllocator.newSymbol("row_number", BIGINT);
        RowNumberNode rowNumberNode = new RowNumberNode(
                idAllocator.getNextId(),
                node.getSource(),
                node.getGroupingKeys(),
                false,
                rowNumber,
                Optional.of(1));

        Symbol output = getOnlyElement(node.getAggregations().keySet());
        Assignments assignments = Assignments.builder()
                .putIdentities(node.getGroupingKeys())
                .put(output, value.toSymbolReference())
                .build();

        return Optional.of(new ProjectNode(idAllocator.getNextId(), rowNumberNode, assignments));
    }

    public static boolean isGroupedSingleAnyValue(AggregationNode node)
    {
        if (node.getStep() != SINGLE ||
                node.hasSingleGlobalAggregation() ||
                node.isStreamable() ||
                node.getGroupingSetCount() != 1 ||
                node.getAggregations().size() != 1) {
            return false;
        }

        var aggregation = getOnlyElement(node.getAggregations().values());
        return !aggregation.isDistinct() &&
                aggregation.getFilter().isEmpty() &&
                aggregation.getMask().isEmpty() &&
                aggregation.getOrderingScheme().isEmpty() &&
                aggregation.getArguments().size() == 1 &&
                getOnlyElement(aggregation.getArguments()) instanceof Reference &&
                aggregation.getResolvedFunction().signature().getName().equals(ANY_VALUE_NAME);
    }

    /**
     * Whether all aggregations are distinct over the same input, so that {@link #distinctToGroupBy} supports them
     */
    public static boolean isSingleDistinctAggregation(AggregationNode aggregationNode)
    {
        return hasSingleDistinctInput(aggregationNode) &&
                allDistinctAggregates(aggregationNode) &&
                !hasFilters(aggregationNode) &&
                !hasOrdering(aggregationNode) &&
                !hasMasks(aggregationNode);
    }

    private static boolean hasSingleDistinctInput(AggregationNode aggregationNode)
    {
        return extractArgumentSets(aggregationNode)
                .count() == 1;
    }

    private static boolean allDistinctAggregates(AggregationNode aggregationNode)
    {
        return aggregationNode.getAggregations()
                .values().stream()
                .allMatch(Aggregation::isDistinct);
    }

    private static boolean hasOrdering(AggregationNode aggregationNode)
    {
        return aggregationNode.getAggregations()
                .values().stream()
                .anyMatch(aggregation -> aggregation.getOrderingScheme().isPresent());
    }

    public static boolean hasMasks(AggregationNode aggregationNode)
    {
        return aggregationNode.getAggregations()
                .values().stream()
                .anyMatch(aggregation -> aggregation.getMask().isPresent());
    }

    private static Stream<Set<Expression>> extractArgumentSets(AggregationNode aggregationNode)
    {
        return aggregationNode.getAggregations()
                .values().stream()
                .filter(Aggregation::isDistinct)
                .map(Aggregation::getArguments)
                .<Set<Expression>>map(HashSet::new)
                .distinct();
    }

    /**
     * Implements distinct aggregations with similar inputs by transforming plans of the following shape:
     * <pre>
     * - Aggregation
     *        GROUP BY (k)
     *        F1(DISTINCT s0, s1, ...),
     *        F2(DISTINCT s0, s1, ...),
     *     - X
     * </pre>
     * into
     * <pre>
     * - Aggregation
     *          GROUP BY (k)
     *          F1(s0, s1, ...)
     *          F2(s0, s1, ...)
     *      - Aggregation
     *             GROUP BY (k, s0, s1, ...)
     *          - X
     * </pre>
     * <p>
     * Assumes s0, s1, ... are symbol references (i.e., complex expressions have been pre-projected)
     */
    public static Optional<PlanNode> distinctToGroupBy(AggregationNode aggregation, PlanNodeIdAllocator idAllocator)
    {
        List<Set<Expression>> argumentSets = extractArgumentSets(aggregation)
                .collect(Collectors.toList());

        Set<Symbol> symbols = Iterables.getOnlyElement(argumentSets).stream()
                .map(Symbol::from)
                .collect(Collectors.toSet());

        return Optional.of(
                AggregationNode.builderFrom(aggregation)
                        .setSource(
                                singleAggregation(
                                        idAllocator.getNextId(),
                                        aggregation.getSource(),
                                        ImmutableMap.of(),
                                        singleGroupingSet(ImmutableList.<Symbol>builder()
                                                .addAll(aggregation.getGroupingKeys())
                                                .addAll(symbols)
                                                .build())))
                        .setAggregations(
                                // remove DISTINCT flag from function calls
                                aggregation.getAggregations()
                                        .entrySet().stream()
                                        .collect(toImmutableMap(
                                                Map.Entry::getKey,
                                                e -> removeDistinct(e.getValue()))))
                        .setPreGroupedSymbols(ImmutableList.of())
                        .build());
    }

    private static Aggregation removeDistinct(Aggregation aggregation)
    {
        checkArgument(aggregation.isDistinct(), "Expected aggregation to have DISTINCT input");

        return new Aggregation(
                aggregation.getResolvedFunction(),
                aggregation.getArguments(),
                false,
                aggregation.getFilter(),
                aggregation.getOrderingScheme(),
                aggregation.getMask());
    }

    /**
     * A count over a subquery can be reduced to a VALUES(1) provided
     * the subquery is a scalar.
     * <p>
     * This ignores filters and masks, which can exclude the only row.
     */
    public static Optional<PlanNode> pruneCountOverScalar(AggregationNode parent, Function<PlanNode, Cardinality> cardinality, Metadata metadata, Session session)
    {
        if (!parent.hasDefaultOutput() || parent.getOutputSymbols().size() != 1) {
            return Optional.empty();
        }
        FunctionId countFunctionId = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of()).functionId();
        Map<Symbol, AggregationNode.Aggregation> assignments = parent.getAggregations();
        for (Entry<Symbol, AggregationNode.Aggregation> entry : assignments.entrySet()) {
            AggregationNode.Aggregation aggregation = entry.getValue();
            requireNonNull(aggregation, "aggregation is null");
            ResolvedFunction resolvedFunction = aggregation.getResolvedFunction();
            // A filter can exclude the only row
            if (!countFunctionId.equals(resolvedFunction.functionId()) || aggregation.getFilter().isPresent() || aggregation.getMask().isPresent()) {
                return Optional.empty();
            }
        }
        if (!assignments.isEmpty() && cardinality.apply(parent.getSource()).isScalar()) {
            return Optional.of(new ValuesNode(parent.getId(), parent.getOutputSymbols(), ImmutableList.of(new Row(ImmutableList.of(new Constant(BIGINT, 1L))))));
        }
        return Optional.empty();
    }

    public static Optional<PlanNode> pruneOrderBy(AggregationNode node, Metadata metadata, Session session)
    {
        if (!node.hasOrderings()) {
            return Optional.empty();
        }

        boolean anyRewritten = false;
        ImmutableMap.Builder<Symbol, Aggregation> aggregations = ImmutableMap.builder();
        for (Entry<Symbol, Aggregation> entry : node.getAggregations().entrySet()) {
            Aggregation aggregation = entry.getValue();

            // getAggregationFunctionMetadata can be expensive, so check it last.
            if (aggregation.getOrderingScheme().isPresent() &&
                    !metadata.getAggregationFunctionMetadata(session, aggregation.getResolvedFunction()).orderSensitive()) {
                aggregation = new Aggregation(
                        aggregation.getResolvedFunction(),
                        aggregation.getArguments(),
                        aggregation.isDistinct(),
                        aggregation.getFilter(),
                        Optional.empty(),
                        aggregation.getMask());
                anyRewritten = true;
            }
            aggregations.put(entry.getKey(), aggregation);
        }

        if (!anyRewritten) {
            return Optional.empty();
        }
        return Optional.of(AggregationNode.builderFrom(node)
                .setAggregations(aggregations.buildOrThrow())
                .build());
    }

    /**
     * Counts rows instead of the values of a constant that is not null.
     *
     * @param child the resolved source of the aggregation
     * @param keepFilters whether a count keeps its filter. Without the filter it also counts the rows that the filter excludes.
     */
    public static Optional<PlanNode> simplifyCountOverConstant(AggregationNode parent, ProjectNode child, boolean keepFilters, Metadata metadata, Session session)
    {
        boolean changed = false;
        Map<Symbol, AggregationNode.Aggregation> aggregations = new LinkedHashMap<>(parent.getAggregations());

        ResolvedFunction countFunction = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of());

        for (Entry<Symbol, AggregationNode.Aggregation> entry : parent.getAggregations().entrySet()) {
            Symbol symbol = entry.getKey();
            AggregationNode.Aggregation aggregation = entry.getValue();

            if (isCountOverConstant(aggregation, child.getAssignments())) {
                changed = true;
                Optional<Symbol> filter = Optional.empty();
                if (keepFilters) {
                    filter = aggregation.getFilter();
                }
                aggregations.put(symbol, new AggregationNode.Aggregation(
                        countFunction,
                        ImmutableList.of(),
                        false,
                        filter,
                        Optional.empty(),
                        aggregation.getMask()));
            }
        }

        if (!changed) {
            return Optional.empty();
        }

        return Optional.of(AggregationNode.builderFrom(parent)
                .setSource(child)
                .setAggregations(aggregations)
                .setPreGroupedSymbols(ImmutableList.of())
                .build());
    }

    private static boolean isCountOverConstant(AggregationNode.Aggregation aggregation, Assignments inputs)
    {
        BoundSignature signature = aggregation.getResolvedFunction().signature();
        if (!signature.getName().equals(COUNT_NAME) || signature.getArgumentTypes().size() != 1) {
            return false;
        }

        if (aggregation.isDistinct()) {
            return false;
        }

        Expression argument = aggregation.getArguments().get(0);
        if (argument instanceof Reference reference) {
            argument = inputs.get(Symbol.from(reference));
        }

        return argument instanceof Constant constant && constant.value() != null;
    }

    /**
     * Removes DISTINCT only aggregation, when the input source is already distinct over a subset of
     * the grouping keys as a result of another aggregation.
     *
     * Given:
     * <pre>
     * - Aggregate[keys = [a, max]]
     *   - Aggregate[keys = [a]]
     *     max := max(b)
     * </pre>
     * <p>
     * Produces:
     * <pre>
     *   - Aggregate[keys = [a]]
     *     max := max(b)
     * </pre>
     */
    public static Optional<PlanNode> removeRedundantDistinct(AggregationNode aggregationNode, UnaryOperator<PlanNode> resolver)
    {
        if (isDistinctOverGroupingKeys(resolver.apply(aggregationNode.getSource()), resolver, new HashSet<>(aggregationNode.getGroupingKeys()))) {
            return Optional.of(aggregationNode.getSource());
        }
        else {
            return Optional.empty();
        }
    }

    private static boolean isDistinctOverGroupingKeys(PlanNode node, UnaryOperator<PlanNode> resolver, Set<Symbol> parentSymbols)
    {
        return switch (node) {
            case AggregationNode aggregationNode -> aggregationNode.getGroupingSets().getGroupingSetCount() == 1 && parentSymbols.containsAll(aggregationNode.getGroupingSets().getGroupingKeys());

            // Project nodes introduce new symbols for computed expressions, and therefore end up preserving distinctness
            // between the distinct aggregation and the child aggregation nodes so long as all child aggregation keys
            // remain present (without transformation by the project) in the distinct aggregation grouping keys
            case ProjectNode projectNode -> isDistinctOverGroupingKeys(resolver.apply(projectNode.getSource()), resolver, translateProjectReferences(projectNode, parentSymbols));

            // Filter nodes end up preserving distinctness over the input source
            case FilterNode filterNode -> isDistinctOverGroupingKeys(resolver.apply(filterNode.getSource()), resolver, parentSymbols);
            case null, default -> false;
        };
    }

    private static Set<Symbol> translateProjectReferences(ProjectNode projectNode, Set<Symbol> groupingKeys)
    {
        Set<Symbol> translated = new HashSet<>();
        Assignments assignments = projectNode.getAssignments();
        for (Symbol parentSymbol : groupingKeys) {
            Expression expression = assignments.get(parentSymbol);
            if (expression instanceof Reference reference) {
                translated.add(Symbol.from(reference));
            }
        }
        return translated;
    }
}
