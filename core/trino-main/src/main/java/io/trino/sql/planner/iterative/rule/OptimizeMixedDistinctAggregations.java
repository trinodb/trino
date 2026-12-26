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
import io.trino.cost.TaskCountEstimator;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.metadata.FunctionResolver;
import io.trino.metadata.GlobalFunctionCatalog;
import io.trino.metadata.Metadata;
import io.trino.security.AllowAllAccessControl;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.OptimizerConfig.DistinctAggregationsStrategy;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.tree.QualifiedName;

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

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SystemSessionProperties.distinctAggregationsStrategy;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.or;
import static io.trino.sql.planner.OptimizerConfig.DistinctAggregationsStrategy.AUTOMATIC;
import static io.trino.sql.planner.OptimizerConfig.DistinctAggregationsStrategy.PRE_AGGREGATE;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.iterative.rule.DistinctAggregationStrategyChooser.createDistinctAggregationStrategyChooser;
import static io.trino.sql.planner.optimizations.SymbolMapper.symbolMapper;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.sql.planner.plan.Patterns.aggregation;
import static java.util.Map.Entry.comparingByValue;
import static java.util.function.Function.identity;

/*
 * This optimizer rule convert query of form:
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
 *        GROUP-ID GROUPING SETS ((b1, m1), (c1, m2))
 *      WHERE group=0 OR (group=1 AND m2)
 *      GROUP BY c1, group
 */
public class OptimizeMixedDistinctAggregations
        implements Rule<AggregationNode>
{
    private static final CatalogSchemaFunctionName COUNT_NAME = builtinFunctionName("count");
    private static final CatalogSchemaFunctionName COUNT_IF_NAME = builtinFunctionName("count_if");
    private static final CatalogSchemaFunctionName APPROX_DISTINCT_NAME = builtinFunctionName("approx_distinct");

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

    private static final Pattern<AggregationNode> PATTERN = aggregation()
            .matching(OptimizeMixedDistinctAggregations::canUsePreAggregate);

    public static boolean canUsePreAggregate(AggregationNode aggregationNode)
    {
        // single distinct without a mask can be supported in this rule, but it is already supported by SingleDistinctAggregationToGroupBy, which produces simpler plans (without group-id)
        return (hasMultipleDistincts(aggregationNode) || hasMixedDistinctAndNonDistincts(aggregationNode) || hasMaskedDistinct(aggregationNode)) &&
                allDistinctAggregationsHaveSingleArgument(aggregationNode) &&
                noFilters(aggregationNode) &&
                (noMasks(aggregationNode) || canPreAggregateWithMasks(aggregationNode)) &&
                !aggregationNode.hasOrderings() &&
                aggregationNode.getStep().equals(SINGLE);
    }

    public static boolean hasMultipleDistincts(AggregationNode aggregationNode)
    {
        return distinctAggregationsUniqueArgumentCount(aggregationNode) > 1;
    }

    public static long distinctAggregationsUniqueArgumentCount(AggregationNode aggregationNode)
    {
        return aggregationNode.getAggregations()
                .values().stream()
                .filter(Aggregation::isDistinct)
                .map(Aggregation::getArguments)
                .map(HashSet::new)
                .distinct()
                .count();
    }

    private static boolean hasMixedDistinctAndNonDistincts(AggregationNode aggregationNode)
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

    private final Metadata metadata;
    private final FunctionResolver functionResolver;
    private final DistinctAggregationStrategyChooser distinctAggregationStrategyChooser;

    public OptimizeMixedDistinctAggregations(PlannerContext plannerContext, TaskCountEstimator taskCountEstimator)
    {
        this.metadata = plannerContext.getMetadata();
        this.functionResolver = plannerContext.getFunctionResolver();
        this.distinctAggregationStrategyChooser = createDistinctAggregationStrategyChooser(taskCountEstimator, plannerContext.getMetadata());
    }

    @Override
    public Pattern<AggregationNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public Result apply(AggregationNode node, Captures captures, Context context)
    {
        DistinctAggregationsStrategy distinctAggregationsStrategy = distinctAggregationsStrategy(context.getSession());

        if (!(distinctAggregationsStrategy.equals(PRE_AGGREGATE) ||
                (distinctAggregationsStrategy.equals(AUTOMATIC) && distinctAggregationStrategyChooser.shouldUsePreAggregate(node, context.getSession(), context.getStatsProvider(), context.getLookup())))) {
            return Result.empty();
        }

        SymbolAllocator symbolAllocator = context.getSymbolAllocator();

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

        ImmutableMap.Builder<Symbol, Symbol> groupIdOutputToInputColumnMapping = ImmutableMap.builder();
        for (Symbol distinctArgumentSymbol : originalDistinctAggregationArguments) {
            groupIdOutputToInputColumnMapping.put(distinctArgumentSymbol, distinctArgumentSymbol);
        }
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
                    getCharVarcharCoercion(context.getSession()),
                    EQUAL,
                    groupSymbol.toSymbolReference(),
                    new Constant(BIGINT, 0L)));
        }

        // The masks of distinct aggregations are part of the grouping set of every distinct argument. They need their own output symbols,
        // because a mask can also be a distinct argument.
        Map<Symbol, Symbol> groupIdMasks = new LinkedHashMap<>();
        for (Aggregation aggregation : node.getAggregations().values()) {
            if (aggregation.isDistinct()) {
                aggregation.getMask().ifPresent(mask -> groupIdMasks.computeIfAbsent(mask, _ -> symbolAllocator.newSymbol(mask)));
            }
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
                            metadata.resolveBuiltinFunction(getCharVarcharCoercion(context.getSession()), "count", ImmutableList.of()),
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
                            getCharVarcharCoercion(context.getSession()),
                            EQUAL,
                            groupSymbol.toSymbolReference(),
                            new Constant(BIGINT, (long) groupId));
                    if (originalAggregation.getMask().isPresent()) {
                        groupIdFilter = and(groupIdFilter, comparison(
                                metadata,
                                getCharVarcharCoercion(context.getSession()),
                                GREATER_THAN,
                                maskedRowCounts.get(originalAggregation.getMask().get()).toSymbolReference(),
                                new Constant(BIGINT, 0L)));
                    }
                    groupIdFilters.put(filterSymbol, groupIdFilter);
                    return filterSymbol;
                });

                outerAggregations.put(entry.getKey(), new Aggregation(
                        originalAggregation.getResolvedFunction(),
                        originalAggregation.getArguments(), // GroupIdNode uses distinct aggregation arguments symbols as outputs
                        false,
                        Optional.of(groupIdFilterSymbol),
                        Optional.empty(),
                        Optional.empty()));
            }
        }

        // Add coalesce projection node to handle count(), count_if(), approx_distinct() functions return a non-null result without any input
        ImmutableMap.Builder<Symbol, Symbol> coalesceSymbolsBuilder = ImmutableMap.builder();
        // each column that a non-distinct aggregation reads, including its mask, gets a new GroupIdNode output, so it is aggregated in
        // grouping set 0 but never grouped by, even if a later optimizer finds the column equal to a distinct aggregation argument
        // (e.g. through a join condition)
        Map<Symbol, Symbol> nonDistinctArgumentToGroupIdOutput = node.getAggregations().values().stream()
                .filter(aggregation -> !aggregation.isDistinct())
                .flatMap(aggregation -> extractUnique(aggregation).stream())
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
                    innerAggregations.put(innerAggregationOutputSymbol, nonDistinctArgumentMapper.map(originalAggregation));

                    // second, let's create outer aggregation
                    // The inner aggregation node already does non-distinct aggregations, just extract the single value per group
                    Aggregation outerAggregation = new Aggregation(
                            functionResolver.resolveFunction(
                                    context.getSession(),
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
                context.getIdAllocator().getNextId(),
                node.getSource(),
                createGroups(node.getGroupingKeys(), groupIdMasks.values(), nonDistinctArgumentToGroupIdOutput.values(), hasNonDistinctAggregation, distinctAggregationArgumentToGroupIdMap),
                groupIdOutputToInputColumnMapping.buildKeepingLast(), // not buildOrThrow: a distinct aggregation argument can be a grouping key
                ImmutableList.of(),
                groupSymbol);
        PlanNode innerAggregationSource = createMaskFilter(context, node, groupSymbol, hasNonDistinctAggregation, distinctAggregationArgumentToGroupIdMap, groupIdMasks)
                .<PlanNode>map(filter -> new FilterNode(context.getIdAllocator().getNextId(), groupIdNode, filter))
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
                .addAll(originalDistinctAggregationArguments)
                .add(groupSymbol).build();
        AggregationNode innerAggregationNode = new AggregationNode(
                context.getIdAllocator().getNextId(),
                innerAggregationSource,
                innerAggregations.buildOrThrow(),
                singleGroupingSet(ImmutableList.copyOf(innerAggregationGropingKeys)),
                ImmutableList.of(),
                SINGLE,
                Optional.empty());

        // 3. Add a new project node with FILTER expressions
        groupIdFilters.putIdentities(innerAggregationNode.getOutputSymbols());
        ProjectNode groupIdFiltersProjectNode = new ProjectNode(context.getIdAllocator().getNextId(), innerAggregationNode, groupIdFilters.build());

        // 4. Add outer aggregate node to do second aggregation, handles this part of optimized plan mentioned above:
        //          SELECT a1, a2,..., an, arbitrary(if(group = 0, f1)),...., arbitrary(if(group = 0, fm)), F1(if(group = 1, c)),...., Fm(if(group = 1, c))
        AggregationNode outerAggregationNode = new AggregationNode(
                context.getIdAllocator().getNextId(),
                groupIdFiltersProjectNode,
                outerAggregations.buildOrThrow(),
                node.getGroupingSets(),
                ImmutableList.of(),
                node.getStep(),
                node.getGroupIdSymbol());

        Map<Symbol, Symbol> coalesceSymbols = coalesceSymbolsBuilder.buildOrThrow();
        if (coalesceSymbols.isEmpty()) {
            return Result.ofPlanNode(outerAggregationNode);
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

        return Result.ofPlanNode(new ProjectNode(context.getIdAllocator().getNextId(), outerAggregationNode, outputSymbols.build()));
    }

    /**
     * Removes the rows with values of distinct arguments that no mask accepts, so that they are not aggregated.
     */
    private Optional<Expression> createMaskFilter(
            Context context,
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
                    getCharVarcharCoercion(context.getSession()),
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

    // non-distinct group = {grouping keys + nonDistinctAggregationArguments}
    // distinct groups = {grouping keys + distinct masks + distinct aggregation argument}
    // symbols present in Group_i will be set, rest will be Null
    private static List<List<Symbol>> createGroups(
            List<Symbol> groupingKeys,
            Collection<Symbol> distinctMasks,
            Collection<Symbol> nonDistinctAggregationArguments,
            boolean hasNonDistinctAggregation,
            Map<Symbol, Integer> distinctAggregationArgumentToGroupIdMap)
    {
        ImmutableList.Builder<List<Symbol>> groups = ImmutableList.builder();

        if (hasNonDistinctAggregation) {
            // non-distinct group
            groups.add(ImmutableList.copyOf(ImmutableSet.<Symbol>builder()
                    .addAll(groupingKeys)
                    .addAll(nonDistinctAggregationArguments)
                    .build()));
        }
        // distinct groups
        distinctAggregationArgumentToGroupIdMap.entrySet().stream()
                .sorted(comparingByValue()) // sorting is necessary because group id is based on the order of grouping sets and must match the id in distinctAggregationArgumentToGroupIdMap
                .forEach(entry -> {
                    Symbol distinctAggregationInput = entry.getKey();
                    groups.add(ImmutableList.copyOf(ImmutableSet.<Symbol>builder().addAll(groupingKeys).addAll(distinctMasks).add(distinctAggregationInput).build()));
                });
        return groups.build();
    }

    private record DistinctInput(int groupId, Optional<Symbol> mask) {}
}
