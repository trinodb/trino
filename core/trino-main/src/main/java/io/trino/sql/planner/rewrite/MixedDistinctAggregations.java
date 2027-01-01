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
import io.trino.metadata.GlobalFunctionCatalog;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.security.AllowAllAccessControl;
import io.trino.spi.TrinoException;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.tree.QualifiedName;
import io.trino.type.CharVarcharCoercion;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.or;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.optimizations.SymbolMapper.symbolMapper;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static java.util.Map.Entry.comparingByValue;
import static java.util.function.Function.identity;

/*
 * Converts a query of form:
 *
 *  SELECT a1, a2,..., an, F1(b1), F2(b2), F3(b3), ...., Fm(bm), F1(distinct c1), ...., Fm(distinct ck) FROM Table GROUP BY a1, a2, ..., an
 *
 *  INTO
 *
 *  SELECT a1, a2,..., an, arbitrary(f1) FILTER (WHERE group=0),...., arbitrary(fm) FILTER (WHERE group=0), F(c1) FILTER (WHERE group=1), ...., F(cm) FILTER (WHERE group=m) FROM
 *      SELECT a1, a2,..., an, F1(b1) as f1, F2(b2) as f2,...., Fm(bm) as fm, c1,..., ck, group FROM
 *        SELECT a1, a2,..., an, b1, b2, ... ,bn, c1,..., ck, group FROM Table
 *        GROUP-ID GROUPING SETS ((a1, a2,..., an, b1, b2, ... ,bn), (a1, a2,..., an, c1), ..., ((a1, a2,..., an, ck)))
 *      GROUP BY a1, a2,..., an, c1,..., ck, group
 *  GROUP BY a1, a2,..., an
 *
 * A global aggregation may also have masks. Non-distinct aggregations keep their mask in the inner aggregation. For every mask m of a distinct
 * aggregation, the inner aggregation counts the rows that pass it, so the outer aggregation sees which values of c passed the mask at least once:
 *
 *  SELECT F1(b1) FILTER (WHERE m1), F2(distinct c1) FILTER (WHERE m2) FROM Table
 *
 *  INTO
 *
 *  SELECT arbitrary(f1) FILTER (WHERE group=0), F2(c1) FILTER (WHERE group=1 AND h2 > 0) FROM
 *      SELECT F1(b1) FILTER (WHERE m1) as f1, count(*) FILTER (WHERE m2) as h2, c1, group FROM
 *        SELECT b1, c1, m1, m2, group FROM Table
 *        GROUP-ID GROUPING SETS ((b1, m1, m2), (c1, m1, m2))
 *      WHERE group=0 OR (group=1 AND m2)
 *      GROUP BY c1, group
 */
public final class MixedDistinctAggregations
{
    private static final CatalogSchemaFunctionName COUNT_NAME = builtinFunctionName("count");

    private static final CatalogSchemaFunctionName COUNT_IF_NAME = builtinFunctionName("count_if");

    private static final CatalogSchemaFunctionName APPROX_DISTINCT_NAME = builtinFunctionName("approx_distinct");

    private static final CatalogSchemaFunctionName AVG_NAME = builtinFunctionName("avg");

    private static final CatalogSchemaFunctionName SUM_NAME = builtinFunctionName("sum");

    // An average of these types adds the values as doubles
    private static final Set<Type> AVERAGED_TYPES = ImmutableSet.of(BIGINT, DOUBLE);

    // Functions whose result for a group is the same function of their results for the parts of the group
    private static final Set<CatalogSchemaFunctionName> REAGGREGATED_FUNCTIONS = Stream.of("any_value", "bool_and", "bool_or", "max", "min")
            .map(GlobalFunctionCatalog::builtinFunctionName)
            .collect(toImmutableSet());

    // The outer aggregation returns NULL for non-distinct aggregations when there are no input rows at all.
    // This is the correct result for the functions below. A plugin function may return something else, which we have no way to find out.
    private static final Set<CatalogSchemaFunctionName> NULL_ON_EMPTY_INPUT_FUNCTIONS = Stream.of(
                    "any_value",
                    "approx_percentile",
                    "array_agg",
                    "avg",
                    "bool_and",
                    "bool_or",
                    "corr",
                    "covar_pop",
                    "covar_samp",
                    "geometric_mean",
                    "max",
                    "max_by",
                    "min",
                    "min_by",
                    "stddev",
                    "stddev_pop",
                    "sum",
                    "var_pop",
                    "variance")
            .map(GlobalFunctionCatalog::builtinFunctionName)
            .collect(toImmutableSet());

    private MixedDistinctAggregations() {}

    public static boolean canUsePreAggregate(AggregationNode aggregationNode)
    {
        // A single distinct aggregation without a mask becomes an aggregation over the distinct rows, which is a simpler plan (without group-id)
        return (hasMultipleDistincts(aggregationNode) || hasMixedDistinctAndNonDistincts(aggregationNode) || hasMaskedDistinct(aggregationNode)) &&
                allDistinctAggregationsHaveSingleArgument(aggregationNode) &&
                noFilters(aggregationNode) &&
                (noMasks(aggregationNode) || canPreAggregateWithMasks(aggregationNode)) &&
                !aggregationNode.hasOrderings() &&
                aggregationNode.getStep().equals(SINGLE);
    }

    static boolean hasMultipleDistincts(AggregationNode aggregationNode)
    {
        return distinctAggregationsUniqueArgumentCount(aggregationNode) > 1;
    }

    static long distinctAggregationsUniqueArgumentCount(AggregationNode aggregationNode)
    {
        return aggregationNode.getAggregations()
                .values().stream()
                .filter(Aggregation::isDistinct)
                .map(Aggregation::getArguments)
                .map(HashSet::new)
                .distinct()
                .count();
    }

    static boolean hasMixedDistinctAndNonDistincts(AggregationNode aggregationNode)
    {
        long distincts = aggregationNode.getAggregations()
                .values().stream()
                .filter(Aggregation::isDistinct)
                .count();

        return distincts > 0 && distincts < aggregationNode.getAggregations().size();
    }

    static boolean hasMaskedDistinct(AggregationNode aggregationNode)
    {
        return aggregationNode.getAggregations()
                .values().stream()
                .anyMatch(aggregation -> aggregation.isDistinct() && aggregation.getMask().isPresent());
    }

    // Limited to a global aggregation, where a distinct aggregation with a mask otherwise runs on a single thread
    private static boolean canPreAggregateWithMasks(AggregationNode aggregationNode)
    {
        return aggregationNode.hasSingleGlobalAggregation() &&
                aggregationNode.getAggregations()
                        .values().stream()
                        .filter(aggregation -> !aggregation.isDistinct())
                        .map(aggregation -> aggregation.getResolvedFunction().signature().getName())
                        .allMatch(name -> isZeroOnEmptyInput(name) || NULL_ON_EMPTY_INPUT_FUNCTIONS.contains(name));
    }

    private static boolean isZeroOnEmptyInput(CatalogSchemaFunctionName name)
    {
        return name.equals(COUNT_NAME) || name.equals(COUNT_IF_NAME) || name.equals(APPROX_DISTINCT_NAME);
    }

    private static boolean allDistinctAggregationsHaveSingleArgument(AggregationNode aggregation)
    {
        return aggregation.getAggregations()
                .values().stream()
                .filter(Aggregation::isDistinct)
                .allMatch(node -> node.getArguments().size() == 1);
    }

    private static boolean noFilters(AggregationNode aggregationNode)
    {
        return aggregationNode.getAggregations()
                .values().stream()
                .noneMatch(aggregation -> aggregation.getFilter().isPresent());
    }

    static boolean noMasks(AggregationNode aggregationNode)
    {
        return aggregationNode.getAggregations()
                .values().stream()
                .noneMatch(aggregation -> aggregation.getMask().isPresent());
    }

    /**
     * @param renameDistinctArguments whether the distinct arguments get new symbols in the output of the GroupId,
     *         because they are null in the rows of the other grouping sets
     */
    public static Optional<PlanNode> preAggregate(
            AggregationNode node,
            PlannerContext plannerContext,
            Session session,
            SymbolAllocator symbolAllocator,
            PlanNodeIdAllocator idAllocator,
            boolean renameDistinctArguments)
    {
        Metadata metadata = plannerContext.getMetadata();
        CharVarcharCoercion charVarcharCoercion = getCharVarcharCoercion(session);

        Set<Symbol> originalDistinctAggregationArguments = node.getAggregations().values()
                .stream()
                .filter(Aggregation::isDistinct)
                .flatMap(aggregation -> aggregation.getArguments().stream())
                .map(Symbol::from)
                .collect(toImmutableSet());
        boolean hasNonDistinctAggregation = node.getAggregations().values().stream().anyMatch(aggregation -> !aggregation.isDistinct());

        // each distinct aggregation argument will be part of the GroupId output so first
        // create a mapping between distinct aggregation argument and a id of a group that this symbol is going to be part of
        ImmutableMap.Builder<Symbol, Integer> distinctAggregationArgumentToGroupIdMapBuilder = ImmutableMap.builder();
        // if there are no non-distinct aggregations, we don't add the non-distinct grouping set
        int distinctGroupId = hasNonDistinctAggregation ? 1 : 0;
        for (Symbol distinctAggregationInput : originalDistinctAggregationArguments) {
            distinctAggregationArgumentToGroupIdMapBuilder.put(distinctAggregationInput, distinctGroupId++);
        }
        Map<Symbol, Integer> distinctAggregationArgumentToGroupIdMap = distinctAggregationArgumentToGroupIdMapBuilder.buildOrThrow();

        // A distinct argument is null in the other grouping sets, so it needs a new output symbol. A grouping key is in all of them.
        Map<Symbol, Symbol> distinctArgumentToGroupIdOutput = originalDistinctAggregationArguments.stream()
                .collect(toImmutableMap(identity(), argument -> !renameDistinctArguments || node.getGroupingKeys().contains(argument) ? argument : symbolAllocator.newSymbol(argument)));

        ImmutableMap.Builder<Symbol, Symbol> groupIdOutputToInputColumnMapping = ImmutableMap.builder();
        distinctArgumentToGroupIdOutput.forEach((argument, output) -> groupIdOutputToInputColumnMapping.put(output, argument));
        for (Symbol groupingKey : node.getGroupingKeys()) {
            groupIdOutputToInputColumnMapping.put(groupingKey, groupingKey);
        }

        Symbol groupSymbol = symbolAllocator.newSymbol("group", BIGINT);
        // groupIdFilters are expressions like group == X, that are going to be used in the outer aggregation to aggregate only the specific group
        Assignments.Builder groupIdFilters = Assignments.builder();
        Symbol nonDistinctGroupFilterSymbol = symbolAllocator.newSymbol("non-distinct-gid-filter", BOOLEAN);
        if (hasNonDistinctAggregation) {
            groupIdFilters.put(nonDistinctGroupFilterSymbol, comparison(
                    metadata,
                    charVarcharCoercion,
                    EQUAL,
                    groupSymbol.toSymbolReference(),
                    new Constant(BIGINT, 0L)));
        }

        // Masks are part of every grouping set. They need their own output symbols, because a mask can also be an aggregation argument.
        Map<Symbol, Symbol> groupIdMasks = new LinkedHashMap<>();
        for (Aggregation aggregation : node.getAggregations().values()) {
            aggregation.getMask().ifPresent(mask -> groupIdMasks.computeIfAbsent(mask, _ -> symbolAllocator.newSymbol(mask)));
        }
        groupIdMasks.forEach((mask, groupIdMask) -> groupIdOutputToInputColumnMapping.put(groupIdMask, mask));

        ImmutableMap.Builder<Symbol, Aggregation> innerAggregations = ImmutableMap.builder();
        // for every mask of a distinct aggregation, the number of rows of the inner group that pass the mask
        Map<Symbol, Symbol> maskedRowCounts = new HashMap<>();
        for (Aggregation aggregation : node.getAggregations().values()) {
            if (aggregation.isDistinct() && aggregation.getMask().isPresent()) {
                maskedRowCounts.computeIfAbsent(aggregation.getMask().get(), mask -> {
                    Symbol maskedRowCount = symbolAllocator.newSymbol("masked_row_count", BIGINT);
                    innerAggregations.put(maskedRowCount, new Aggregation(
                            metadata.resolveBuiltinFunction(charVarcharCoercion, "count", ImmutableList.of()),
                            ImmutableList.of(),
                            false,
                            Optional.empty(),
                            Optional.empty(),
                            Optional.of(groupIdMasks.get(mask))));
                    return maskedRowCount;
                });
            }
        }

        ImmutableMap.Builder<Symbol, Aggregation> outerAggregations = ImmutableMap.builder();
        // for de-duplication of group id filters
        Map<DistinctInput, Symbol> groupIdFilterSymbols = new HashMap<>();
        // prepare outer aggregations and filter expression, symbol for distinct aggregations
        for (Entry<Symbol, Aggregation> entry : node.getAggregations().entrySet()) {
            Aggregation originalAggregation = entry.getValue();
            if (originalAggregation.isDistinct()) {
                // for the outer aggregation node, replace distinct aggregation with non-distinct aggregation with FILTER (WHERE group_id=X)
                Symbol aggregationInput = Symbol.from(originalAggregation.getArguments().getFirst());
                Integer groupId = distinctAggregationArgumentToGroupIdMap.get(aggregationInput);
                Symbol groupIdFilterSymbol = groupIdFilterSymbols.computeIfAbsent(new DistinctInput(groupId, originalAggregation.getMask()), _ -> {
                    Symbol filterSymbol = symbolAllocator.newSymbol("gid-filter-" + groupId, BOOLEAN);
                    Expression groupIdFilter = comparison(
                            metadata,
                            charVarcharCoercion,
                            EQUAL,
                            groupSymbol.toSymbolReference(),
                            new Constant(BIGINT, (long) groupId));
                    if (originalAggregation.getMask().isPresent()) {
                        groupIdFilter = and(groupIdFilter, comparison(
                                metadata,
                                charVarcharCoercion,
                                GREATER_THAN,
                                maskedRowCounts.get(originalAggregation.getMask().get()).toSymbolReference(),
                                new Constant(BIGINT, 0L)));
                    }
                    groupIdFilters.put(filterSymbol, groupIdFilter);
                    return filterSymbol;
                });

                outerAggregations.put(entry.getKey(), new Aggregation(
                        originalAggregation.getResolvedFunction(),
                        ImmutableList.of(distinctArgumentToGroupIdOutput.get(aggregationInput).toSymbolReference()),
                        false,
                        Optional.of(groupIdFilterSymbol),
                        Optional.empty(),
                        Optional.empty()));
            }
        }

        // Add coalesce projection node to handle count(), count_if(), approx_distinct() functions return a non-null result without any input
        ImmutableMap.Builder<Symbol, Symbol> coalesceSymbolsBuilder = ImmutableMap.builder();
        // each non-distinct aggregation argument gets a new GroupIdNode output, so it is aggregated in grouping set 0 but never grouped by,
        // even if a later optimizer finds the argument equal to a distinct aggregation argument (e.g. through a join condition)
        Map<Symbol, Symbol> nonDistinctArgumentToGroupIdOutput = node.getAggregations().values().stream()
                .filter(aggregation -> !aggregation.isDistinct())
                .flatMap(aggregation -> extractUnique(aggregation.getArguments()).stream())
                .distinct()
                .collect(toImmutableMap(identity(), symbol -> symbolAllocator.newSymbol("gid-non-distinct", symbol.type())));
        nonDistinctArgumentToGroupIdOutput.forEach((argument, output) -> groupIdOutputToInputColumnMapping.put(output, argument));
        SymbolMapper nonDistinctArgumentMapper = symbolMapper(nonDistinctArgumentToGroupIdOutput);
        if (hasNonDistinctAggregation) {
            // prepare inner and outer aggregations for the non-distinct aggregation
            for (Entry<Symbol, Aggregation> entry : node.getAggregations().entrySet()) {
                Aggregation originalAggregation = entry.getValue();
                if (!originalAggregation.isDistinct()) {
                    // non-distinct aggregation, we need both inner aggregation that does the actual aggregation,
                    // and outer aggregation that get the result from inner using arbitrary function
                    Symbol origalAggregationOutputSymbol = entry.getKey();
                    // first, let's create inner aggregation
                    Symbol innerAggregationOutputSymbol = symbolAllocator.newSymbol("inner", origalAggregationOutputSymbol.type());

                    Aggregation innerAggregation = new Aggregation(
                            originalAggregation.getResolvedFunction(),
                            originalAggregation.getArguments().stream()
                                    .map(nonDistinctArgumentMapper::map)
                                    .collect(toImmutableList()),
                            false,
                            Optional.empty(),
                            Optional.empty(),
                            originalAggregation.getMask().map(groupIdMasks::get));
                    innerAggregations.put(innerAggregationOutputSymbol, innerAggregation);

                    // second, let's create outer aggregation
                    // The inner aggregation node already does non-distinct aggregations, just extract the single value per group
                    Aggregation outerAggregation = new Aggregation(
                            plannerContext.getFunctionResolver().resolveFunction(
                                    session,
                                    QualifiedName.of("arbitrary"),
                                    fromTypes(originalAggregation.getResolvedFunction().signature().getReturnType()),
                                    new AllowAllAccessControl()),
                            ImmutableList.of(innerAggregationOutputSymbol.toSymbolReference()),
                            false,
                            Optional.of(nonDistinctGroupFilterSymbol),
                            Optional.empty(),
                            Optional.empty());
                    Symbol outerAggregationOutputSymbol = origalAggregationOutputSymbol;
                    // handle 0 on empty input aggregations
                    if (isZeroOnEmptyInput(originalAggregation.getResolvedFunction().signature().getName())) {
                        Symbol coalesceSymbol = symbolAllocator.newSymbol("coalesce_expr", origalAggregationOutputSymbol.type());
                        outerAggregationOutputSymbol = coalesceSymbol;
                        coalesceSymbolsBuilder.put(coalesceSymbol, origalAggregationOutputSymbol);
                    }

                    outerAggregations.put(outerAggregationOutputSymbol, outerAggregation);
                }
            }
        }

        // we now have all the preparation done, let's create a new plan

        // 1. Add GroupIdNode that will duplicate the input for every distinct aggregation input + for special group 0 for non-distinct aggregations
        GroupIdNode groupIdNode = new GroupIdNode(
                idAllocator.getNextId(),
                node.getSource(),
                createGroups(node.getGroupingKeys(), groupIdMasks.values(), nonDistinctArgumentToGroupIdOutput.values(), hasNonDistinctAggregation, distinctAggregationArgumentToGroupIdMap, distinctArgumentToGroupIdOutput),
                groupIdOutputToInputColumnMapping.buildKeepingLast(), // not buildOrThrow: a distinct aggregation argument can be a grouping key
                ImmutableList.of(),
                groupSymbol);
        PlanNode innerAggregationSource = createMaskFilter(metadata, charVarcharCoercion, node, groupSymbol, hasNonDistinctAggregation, distinctAggregationArgumentToGroupIdMap, groupIdMasks)
                .<PlanNode>map(filter -> new FilterNode(idAllocator.getNextId(), groupIdNode, filter))
                .orElse(groupIdNode);

        // 2. Add inner Aggregation node which has aggregations on non-distinct symbols from the original plan,
        // and for every mask of a distinct aggregation the number of rows that pass the mask. Generates
        //      SELECT a1, a2,..., an, F1(b1) as f1, F2(b2) as f2,...., Fm(bm) as fm, c1,...., (ck), group
        // part in the optimized plan mentioned above.
        //
        // The inner AggregateNode aggregates on the GroupIdNode outputs of the symbols that the original AggregationNode aggregated on.
        // Outer aggregation node will aggregate on the output symbols of this new node
        //
        Set<Symbol> innerAggregationGropingKeys = ImmutableSet.<Symbol>builder()
                .addAll(node.getGroupingKeys())
                .addAll(distinctArgumentToGroupIdOutput.values())
                .add(groupSymbol).build();
        AggregationNode innerAggregationNode = new AggregationNode(
                idAllocator.getNextId(),
                innerAggregationSource,
                innerAggregations.buildOrThrow(),
                singleGroupingSet(ImmutableList.copyOf(innerAggregationGropingKeys)),
                ImmutableList.of(),
                SINGLE,
                Optional.empty());

        // 3. Add a new project node with FILTER expressions
        groupIdFilters.putIdentities(innerAggregationNode.getOutputSymbols());
        ProjectNode groupIdFiltersProjectNode = new ProjectNode(idAllocator.getNextId(), innerAggregationNode, groupIdFilters.build());

        // 4. Add outer aggregate node to do second aggregation, handles this part of optimized plan mentioned above:
        //          SELECT a1, a2,..., an, arbitrary(if(group = 0, f1)),...., arbitrary(if(group = 0, fm)), F1(if(group = 1, c)),...., Fm(if(group = 1, c))
        AggregationNode outerAggregationNode = new AggregationNode(
                idAllocator.getNextId(),
                groupIdFiltersProjectNode,
                outerAggregations.buildOrThrow(),
                node.getGroupingSets(),
                ImmutableList.of(),
                node.getStep(),
                node.getGroupIdSymbol());

        Map<Symbol, Symbol> coalesceSymbols = coalesceSymbolsBuilder.buildOrThrow();
        if (coalesceSymbols.isEmpty()) {
            return Optional.of(outerAggregationNode);
        }

        Assignments.Builder outputSymbols = Assignments.builder();
        for (Symbol symbol : outerAggregationNode.getOutputSymbols()) {
            if (coalesceSymbols.containsKey(symbol)) {
                Expression expression = new Coalesce(symbol.toSymbolReference(), new Constant(BIGINT, 0L));
                outputSymbols.put(coalesceSymbols.get(symbol), expression);
            }
            else {
                outputSymbols.putIdentity(symbol);
            }
        }

        return Optional.of(new ProjectNode(idAllocator.getNextId(), outerAggregationNode, outputSymbols.build()));
    }

    /**
     * Aggregates the distinct rows first, as for a lone distinct aggregation, when all distinct aggregations have the same arguments and every other
     * aggregation can be computed from its results for parts of a group:
     *
     *  SELECT a, F(b), G(DISTINCT c) FROM Table GROUP BY a
     *
     *  INTO
     *
     *  SELECT a, R(f), G(c) FROM
     *      SELECT a, c, F(b) AS f FROM Table GROUP BY a, c
     *  GROUP BY a
     *
     * where R aggregates the results of F, such as a sum for a count. An average is a sum of doubles divided by a count. Unlike {@link #preAggregate},
     * this neither copies the input rows nor marks the distinct ones, so all rows of a group need not meet in one place before they are aggregated.
     */
    public static Optional<PlanNode> aggregateDistinctRowsFirst(
            AggregationNode node,
            PlannerContext plannerContext,
            Session session,
            SymbolAllocator symbolAllocator,
            PlanNodeIdAllocator idAllocator)
    {
        if (node.getStep() != SINGLE ||
                node.getGroupingSetCount() != 1 ||
                node.getGroupIdSymbol().isPresent() ||
                node.getInputLimit().isPresent() ||
                !hasMixedDistinctAndNonDistincts(node) ||
                distinctAggregationsUniqueArgumentCount(node) != 1 ||
                !noFilters(node) ||
                !noMasks(node) ||
                node.hasOrderings() ||
                !node.getAggregations().values().stream().allMatch(aggregation -> aggregation.getArguments().stream().allMatch(Reference.class::isInstance))) {
            return Optional.empty();
        }
        Metadata metadata = plannerContext.getMetadata();
        CharVarcharCoercion charVarcharCoercion = getCharVarcharCoercion(session);
        boolean global = node.getGroupingKeys().isEmpty();

        Assignments.Builder innerInputs = Assignments.builder()
                .putIdentities(node.getSource().getOutputSymbols());
        boolean innerInputsProjected = false;
        ImmutableMap.Builder<Symbol, Aggregation> innerAggregations = ImmutableMap.builder();
        ImmutableMap.Builder<Symbol, Aggregation> outerAggregations = ImmutableMap.builder();
        Assignments.Builder outputs = Assignments.builder()
                .putIdentities(node.getGroupingKeys());
        boolean outputsProjected = false;
        Set<Symbol> distinctArguments = new LinkedHashSet<>();
        for (Entry<Symbol, Aggregation> entry : node.getAggregations().entrySet()) {
            Symbol output = entry.getKey();
            Aggregation aggregation = entry.getValue();
            if (aggregation.isDistinct()) {
                // Each distinct row is an input row of the outer aggregation once
                aggregation.getArguments().stream().map(Symbol::from).forEach(distinctArguments::add);
                outerAggregations.put(output, new Aggregation(
                        aggregation.getResolvedFunction(),
                        aggregation.getArguments(),
                        false,
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty()));
                outputs.putIdentity(output);
                continue;
            }

            CatalogSchemaFunctionName name = aggregation.getResolvedFunction().signature().getName();
            Type type = output.type();
            if (name.equals(AVG_NAME)) {
                if (aggregation.getArguments().size() != 1 || !type.equals(DOUBLE) || !AVERAGED_TYPES.contains(aggregation.getArguments().getFirst().type())) {
                    return Optional.empty();
                }
                // The average adds the values as doubles and divides the sum by the count, so the sums of the parts give the same result
                Expression argument = aggregation.getArguments().getFirst();
                Expression doubleArgument = argument;
                if (!argument.type().equals(DOUBLE)) {
                    Symbol doubleSymbol = symbolAllocator.newSymbol(Symbol.from(argument).name(), DOUBLE);
                    innerInputs.put(doubleSymbol, new Cast(argument, DOUBLE));
                    innerInputsProjected = true;
                    doubleArgument = doubleSymbol.toSymbolReference();
                }
                Symbol innerSum = symbolAllocator.newSymbol("sum", DOUBLE);
                Symbol innerCount = symbolAllocator.newSymbol("count", BIGINT);
                ResolvedFunction doubleSum = metadata.resolveBuiltinFunction(charVarcharCoercion, "sum", ImmutableList.of(DOUBLE));
                ResolvedFunction bigintSum = metadata.resolveBuiltinFunction(charVarcharCoercion, "sum", ImmutableList.of(BIGINT));
                innerAggregations.put(innerSum, plainAggregation(doubleSum, doubleArgument));
                innerAggregations.put(innerCount, plainAggregation(metadata.resolveBuiltinFunction(charVarcharCoercion, "count", ImmutableList.of(argument.type())), argument));
                Symbol outerSum = symbolAllocator.newSymbol("sum", DOUBLE);
                Symbol outerCount = symbolAllocator.newSymbol("count", BIGINT);
                outerAggregations.put(outerSum, plainAggregation(doubleSum, innerSum.toSymbolReference()));
                outerAggregations.put(outerCount, plainAggregation(bigintSum, innerCount.toSymbolReference()));
                // Without a value the sum is null, and so is the average
                outputs.put(output, new Call(
                        metadata.resolveOperator(charVarcharCoercion, DIVIDE, ImmutableList.of(DOUBLE, DOUBLE)),
                        ImmutableList.of(outerSum.toSymbolReference(), new Cast(outerCount.toSymbolReference(), DOUBLE))));
                outputsProjected = true;
                continue;
            }

            Optional<ResolvedFunction> reaggregation = reaggregation(metadata, charVarcharCoercion, name, aggregation.getArguments().size(), type);
            if (reaggregation.isEmpty()) {
                return Optional.empty();
            }
            Symbol inner = symbolAllocator.newSymbol("inner", type);
            innerAggregations.put(inner, aggregation);
            if (global && isZeroOnEmptyInput(name)) {
                // Without input the outer aggregation has no counts to add
                Symbol outer = symbolAllocator.newSymbol("coalesce_expr", type);
                outerAggregations.put(outer, plainAggregation(reaggregation.get(), inner.toSymbolReference()));
                outputs.put(output, new Coalesce(outer.toSymbolReference(), new Constant(BIGINT, 0L)));
                outputsProjected = true;
            }
            else {
                outerAggregations.put(output, plainAggregation(reaggregation.get(), inner.toSymbolReference()));
                outputs.putIdentity(output);
            }
        }

        PlanNode innerSource = node.getSource();
        if (innerInputsProjected) {
            innerSource = new ProjectNode(idAllocator.getNextId(), innerSource, innerInputs.build());
        }
        AggregationNode innerAggregation = new AggregationNode(
                idAllocator.getNextId(),
                innerSource,
                innerAggregations.buildOrThrow(),
                singleGroupingSet(ImmutableList.copyOf(ImmutableSet.<Symbol>builder()
                        .addAll(node.getGroupingKeys())
                        .addAll(distinctArguments)
                        .build())),
                ImmutableList.of(),
                SINGLE,
                Optional.empty());
        AggregationNode outerAggregation = AggregationNode.builderFrom(node)
                .setSource(innerAggregation)
                .setAggregations(outerAggregations.buildOrThrow())
                .setPreGroupedSymbols(ImmutableList.of())
                .build();
        if (!outputsProjected) {
            return Optional.of(outerAggregation);
        }
        return Optional.of(new ProjectNode(idAllocator.getNextId(), outerAggregation, outputs.build()));
    }

    /**
     * The aggregation that combines the results of a function for the parts of a group into its result for the group
     */
    private static Optional<ResolvedFunction> reaggregation(Metadata metadata, CharVarcharCoercion charVarcharCoercion, CatalogSchemaFunctionName name, int argumentCount, Type type)
    {
        ResolvedFunction function;
        if (isZeroOnEmptyInput(name) && !name.equals(APPROX_DISTINCT_NAME)) {
            function = metadata.resolveBuiltinFunction(charVarcharCoercion, "sum", ImmutableList.of(BIGINT));
        }
        // A decimal or real sum keeps more precision in its state than in its result, and max(x, n) and min(x, n) return arrays
        else if (argumentCount == 1 && ((name.equals(SUM_NAME) && (type.equals(BIGINT) || type.equals(DOUBLE))) || REAGGREGATED_FUNCTIONS.contains(name))) {
            try {
                function = metadata.resolveBuiltinFunction(charVarcharCoercion, name.functionName(), ImmutableList.of(type));
            }
            catch (TrinoException e) {
                return Optional.empty();
            }
        }
        else {
            return Optional.empty();
        }
        if (!function.signature().getReturnType().equals(type)) {
            return Optional.empty();
        }
        return Optional.of(function);
    }

    private static Aggregation plainAggregation(ResolvedFunction function, Expression argument)
    {
        return new Aggregation(function, ImmutableList.of(argument), false, Optional.empty(), Optional.empty(), Optional.empty());
    }

    /**
     * Removes the rows with values of distinct arguments that no mask accepts, so that they are not aggregated.
     */
    private static Optional<Expression> createMaskFilter(
            Metadata metadata,
            CharVarcharCoercion charVarcharCoercion,
            AggregationNode node,
            Symbol groupSymbol,
            boolean hasNonDistinctAggregation,
            Map<Symbol, Integer> distinctAggregationArgumentToGroupIdMap,
            Map<Symbol, Symbol> groupIdMasks)
    {
        // masks of the distinct aggregations by group, without the groups that have a distinct aggregation without a mask
        Map<Integer, Set<Expression>> groupMasks = new HashMap<>();
        Set<Integer> unmaskedGroups = new HashSet<>();
        for (Aggregation aggregation : node.getAggregations().values()) {
            if (aggregation.isDistinct()) {
                int groupId = distinctAggregationArgumentToGroupIdMap.get(Symbol.from(aggregation.getArguments().getFirst()));
                if (aggregation.getMask().isPresent()) {
                    groupMasks.computeIfAbsent(groupId, _ -> new LinkedHashSet<>()).add(groupIdMasks.get(aggregation.getMask().get()).toSymbolReference());
                }
                else {
                    unmaskedGroups.add(groupId);
                }
            }
        }
        groupMasks.keySet().removeAll(unmaskedGroups);
        if (groupMasks.isEmpty()) {
            return Optional.empty();
        }

        ImmutableList.Builder<Expression> groupFilters = ImmutableList.builder();
        int groupCount = distinctAggregationArgumentToGroupIdMap.size() + (hasNonDistinctAggregation ? 1 : 0);
        for (int groupId = 0; groupId < groupCount; groupId++) {
            Expression groupFilter = comparison(
                    metadata,
                    charVarcharCoercion,
                    EQUAL,
                    groupSymbol.toSymbolReference(),
                    new Constant(BIGINT, (long) groupId));
            if (groupMasks.containsKey(groupId)) {
                groupFilter = and(groupFilter, or(groupMasks.get(groupId)));
            }
            groupFilters.add(groupFilter);
        }
        return Optional.of(or(groupFilters.build()));
    }

    // non-distinct group = {grouping keys + masks + nonDistinctAggregationArguments}
    // distinct groups = {grouping keys + masks + distinct aggregation argument}
    // symbols present in Group_i will be set, rest will be Null
    private static List<List<Symbol>> createGroups(
            List<Symbol> groupingKeys,
            Collection<Symbol> masks,
            Collection<Symbol> nonDistinctAggregationArguments,
            boolean hasNonDistinctAggregation,
            Map<Symbol, Integer> distinctAggregationArgumentToGroupIdMap,
            Map<Symbol, Symbol> distinctArgumentToGroupIdOutput)
    {
        ImmutableList.Builder<List<Symbol>> groups = ImmutableList.builder();

        if (hasNonDistinctAggregation) {
            // non-distinct group
            groups.add(ImmutableList.copyOf(ImmutableSet.<Symbol>builder()
                    .addAll(groupingKeys)
                    .addAll(masks)
                    .addAll(nonDistinctAggregationArguments)
                    .build()));
        }
        // distinct groups
        distinctAggregationArgumentToGroupIdMap.entrySet().stream()
                .sorted(comparingByValue()) // sorting is necessary because group id is based on the order of grouping sets and must match the id in distinctAggregationArgumentToGroupIdMap
                .forEach(entry -> {
                    Symbol distinctAggregationInput = distinctArgumentToGroupIdOutput.get(entry.getKey());
                    groups.add(ImmutableList.copyOf(ImmutableSet.<Symbol>builder().addAll(groupingKeys).addAll(masks).add(distinctAggregationInput).build()));
                });
        return groups.build();
    }

    private record DistinctInput(int groupId, Optional<Symbol> mask) {}
}
