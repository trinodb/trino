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
package io.trino.sql.planner.v2.unnesting;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.connector.SortOrder;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.NodeAndMappings;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.TopNRankingNode.RankingType;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.v2.unnesting.DependentPlan.NoRows;
import io.trino.sql.planner.v2.unnesting.DependentPlan.Padding;
import io.trino.sql.planner.v2.unnesting.DependentPlan.Renamed;
import io.trino.sql.planner.v2.unnesting.SubqueryBindings.BindingPlan;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.Sets.intersection;
import static com.google.common.collect.Sets.union;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.IrExpressions.constantNull;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.optimizations.QueryCardinalityUtil.extractTotalCardinality;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.AggregationNode.groupingSets;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.RANK;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.ROW_NUMBER;
import static io.trino.sql.planner.plan.WindowNode.Frame.DEFAULT_FRAME;
import static io.trino.sql.planner.v2.analysis.Correlations.findCorrelation;
import static io.trino.sql.planner.v2.unnesting.BindingJoins.withoutColumns;
import static io.trino.sql.planner.v2.unnesting.SubqueryUnnester.canReplaceRightOrFullJoin;
import static io.trino.sql.planner.v2.unnesting.SubqueryUnnester.replaceRightOrFullJoin;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

/**
 * Turns a correlated subquery into a plan that returns its rows for all bindings of the outer query at once.
 * <p>
 * A dependent join runs its right side again for each row of its left side, here a subquery for each binding. It moves
 * down through the nodes of the subquery until its right side does not depend on the bindings, where it is a normal join.
 * On the way, each node learns to keep the rows of different bindings apart. An aggregation, for example, also groups by
 * the binding.
 * <p>
 * The left side is either a {@link BindingDomain}, see {@link BindingDomainPushDown}, or all {@link OuterRows}, see
 * {@link OuterRowPushDown}. This class has the nodes that treat both in the same way. They differ in the nodes that have
 * several sources, and in what a node does for the bindings that nothing below it matches.
 */
abstract sealed class DependentJoinPushDown
        permits BindingDomainPushDown, OuterRowPushDown
{
    protected final SubqueryUnnester unnester;
    protected final UnnestingContext context;
    protected final Set<Symbol> correlation;
    protected final CorrelatedNodes correlatedNodes;
    private final CorrelationPullUp pullUp;
    private final SubqueryBindings bindings;

    /**
     * @param unnester plans the subqueries inside of this one
     */
    protected DependentJoinPushDown(SubqueryUnnester unnester, UnnestingContext context, SubqueryBindings bindings)
    {
        this.unnester = requireNonNull(unnester, "unnester is null");
        this.context = requireNonNull(context, "context is null");
        this.bindings = requireNonNull(bindings, "bindings is null");
        this.correlation = ImmutableSet.copyOf(bindings.correlatedColumns());
        this.correlatedNodes = new CorrelatedNodes(correlation);
        this.pullUp = new CorrelationPullUp(correlatedNodes, context);
    }

    /**
     * Returns the rows of a subquery for all bindings.
     */
    final DependentPlan push(PlanNode subquery)
    {
        return push(subquery, false);
    }

    /**
     * @param ordered whether a limit above needs the order of the rows
     */
    protected final DependentPlan push(PlanNode node, boolean ordered)
    {
        Optional<PulledUpCorrelation> pulledUp = pullUp.pullUp(node);
        if (pulledUp.isPresent()) {
            return joinBindings(pulledUp.get(), node.getOutputSymbols(), ordered && isOrdered(node));
        }
        return switch (node) {
            case FilterNode filter -> pushThroughFilter(filter, ordered);
            case ProjectNode project -> pushThroughProject(project, ordered);
            case AggregationNode aggregation -> pushThroughAggregation(aggregation);
            case GroupIdNode groupId -> pushThroughGroupId(groupId);
            case JoinNode join when join.getType().isSemiOrAnti() -> throw new UnsupportedSubqueryException("Correlation below join of type " + join.getType());
            case JoinNode join -> pushThroughJoin(join);
            case SemiJoinNode join -> pushThroughSemiJoin(join);
            case CorrelatedJoinNode join when canReplaceRightOrFullJoin(join) -> {
                requireOwnColumns(join, join.getInput().getOutputSymbols());
                yield push(replaceRightOrFullJoin(join, context));
            }
            case CorrelatedJoinNode join -> pushThroughCorrelatedJoin(join);
            case ApplyNode apply -> pushThroughApply(apply);
            case UnionNode union -> pushThroughUnion(union);
            case UnnestNode unnest -> pushThroughUnnest(unnest);
            case ValuesNode values -> pushThroughValues(values);
            case WindowNode window -> pushThroughWindow(window);
            case RowNumberNode rowNumber -> pushThroughRowNumber(rowNumber);
            case TopNRankingNode ranking -> pushThroughRanking(ranking);
            case LimitNode limit -> pushThroughLimit(limit);
            case TopNNode topN -> pushThroughTopN(topN);
            case SortNode sort -> pushThroughSort(sort);
            case DistinctLimitNode limit -> pushThroughDistinctLimit(limit);
            case MarkDistinctNode markDistinct -> pushThroughMarkDistinct(markDistinct);
            case EnforceSingleRowNode enforce -> pushThroughEnforceSingleRow(enforce);
            // The rows of different bindings are different rows
            case AssignUniqueId assign -> {
                DependentPlan source = pushWithAllRows(assign.getSource());
                yield source.withPlan(new AssignUniqueId(context.nextId(), source.plan(), assign.getIdColumn()));
            }
            case SampleNode sample -> pushThroughSample(sample);
            default -> throw new UnsupportedSubqueryException("Correlation below " + node.getClass().getSimpleName());
        };
    }

    /**
     * Returns the rows for all bindings, in no order. The plan has all the rows that the subquery returns.
     */
    protected final DependentPlan pushWithAllRows(PlanNode node)
    {
        return addDescribedRows(push(node, false), node.getOutputSymbols())
                .withOrdering(Optional.empty());
    }

    /**
     * Adds the rows that a dependent plan only describes to the plan itself.
     *
     * @param outputs outputs of the subquery
     */
    protected abstract DependentPlan addDescribedRows(DependentPlan dependent, List<Symbol> outputs);

    /**
     * Joins the bindings with a part of the subquery that does not depend on them, except for the predicates.
     */
    protected abstract DependentPlan joinBindings(List<Expression> predicates, PlanNode source);

    protected abstract DependentPlan pushThroughFilter(FilterNode node, boolean ordered);

    /**
     * Replaces the outputs of the subquery.
     */
    protected abstract DependentPlan project(DependentPlan source, Map<Symbol, Expression> outputs);

    protected abstract DependentPlan pushThroughAggregation(AggregationNode node);

    protected abstract DependentPlan pushThroughJoin(JoinNode node);

    protected abstract DependentPlan pushThroughCorrelatedJoin(CorrelatedJoinNode node);

    /**
     * Fails the query if a binding has more than one row, and returns a row of nulls for a binding that has none.
     *
     * @param isAtMostScalar whether it is known that no binding has more than one row
     */
    protected abstract DependentPlan requireSingleRow(DependentPlan source, List<Symbol> outputs, boolean isAtMostScalar);

    protected DependentPlan pushThroughSample(SampleNode node)
    {
        DependentPlan source = pushWithAllRows(node.getSource());
        return source.withPlan(new SampleNode(context.nextId(), source.plan(), node.getSampleRatio(), node.getSampleType()));
    }

    /**
     * Drops all rows of the subquery.
     */
    protected DependentPlan withoutRows(DependentPlan source)
    {
        return new DependentPlan(context.filter(source.plan(), FALSE), source.keys(), source.nonNullKeys());
    }

    /**
     * Joins the bindings with a part of the subquery that does not depend on them, except for conditions and
     * columns above it.
     */
    private DependentPlan joinBindings(PulledUpCorrelation subquery, List<Symbol> outputs, boolean ordered)
    {
        PlanNode source = unnester.rewrite(subquery.source());
        Optional<OrderingScheme> ordering = Optional.empty();
        if (ordered) {
            Symbol position = context.symbolAllocator().newSymbol("position", BIGINT);
            source = new RowNumberNode(context.nextId(), source, ImmutableList.of(), true, position, Optional.empty());
            ordering = Optional.of(new OrderingScheme(ImmutableList.of(position), ImmutableMap.of(position, SortOrder.ASC_NULLS_LAST)));
        }

        DependentPlan joined = joinBindings(subquery.predicates(), source).withOrdering(ordering);
        if (subquery.columns().isEmpty()) {
            return joined;
        }
        SymbolMapper mapper = bindings.mapper(joined.keys());
        Map<Symbol, Expression> columns = ImmutableSet.copyOf(withoutCorrelation(outputs)).stream()
                .collect(toImmutableMap(identity(), output -> mapper.map(subquery.columns().getOrDefault(output, output.toSymbolReference()))));
        return project(joined, columns);
    }

    /**
     * Returns the pairs of a binding and a row of the source that match all conjuncts.
     */
    protected final DependentPlan joinMatches(BindingPlan bindingPlan, List<Expression> conjuncts, PlanNode source)
    {
        Expression filter = combineConjuncts(conjuncts);
        PlanNode plan = isSingleEmptyRow(source) ? context.filter(bindingPlan.plan(), filter) : BindingJoins.joinOnFilter(INNER, source, bindingPlan.plan(), filter, context);
        return new DependentPlan(plan, bindingPlan.keys(), nonNullKeys(conjuncts, bindingPlan.keys()));
    }

    /**
     * Returns whether a join with the source would return the other side as it is.
     */
    protected static boolean isSingleEmptyRow(PlanNode source)
    {
        return source instanceof ValuesNode values && values.getRowCount() == 1 && values.getOutputSymbols().isEmpty();
    }

    protected final List<Expression> mapToKeys(List<Expression> expressions, List<Symbol> keys)
    {
        SymbolMapper mapper = bindings.mapper(keys);
        return expressions.stream()
                .map(mapper::map)
                .collect(toImmutableList());
    }

    /**
     * Drops the rows that do not match a predicate over the plan. The source must not describe any other rows.
     */
    protected final DependentPlan filterRows(DependentPlan source, Expression predicate)
    {
        return new DependentPlan(
                context.filter(source.plan(), predicate),
                source.keys(),
                union(source.nonNullKeys(), nonNullKeys(extractConjuncts(predicate), source.keys())),
                source.ordering(),
                new NoRows());
    }

    /**
     * Returns the keys that are not null in any row that matches the conjuncts.
     */
    protected static Set<Symbol> nonNullKeys(List<Expression> conjuncts, List<Symbol> keys)
    {
        ImmutableSet.Builder<Symbol> nonNullKeys = ImmutableSet.builder();
        for (Expression conjunct : conjuncts) {
            Comparison comparison = matchComparison(conjunct);
            if (comparison == null || comparison instanceof Comparison.Identical) {
                continue;
            }
            for (Expression operand : ImmutableList.of(comparison.left(), comparison.right())) {
                if (operand instanceof Reference reference && keys.contains(Symbol.from(reference))) {
                    nonNullKeys.add(Symbol.from(reference));
                }
            }
        }
        return nonNullKeys.build();
    }

    /**
     * Returns whether the rows of a plan have an order that a limit above it relies on.
     */
    private static boolean isOrdered(PlanNode node)
    {
        return switch (node) {
            case SortNode _, TopNNode _ -> true;
            case RowNumberNode rowNumber -> rowNumber.isOrderSensitive();
            case FilterNode _, ProjectNode _, LimitNode _ -> isOrdered(node.getSources().getFirst());
            default -> false;
        };
    }

    private DependentPlan pushThroughProject(ProjectNode node, boolean ordered)
    {
        DependentPlan source = push(node.getSource(), ordered);
        boolean changesColumn = changesColumn(node.getAssignments(), source);
        if (changesColumn || !node.getAssignments().expressions().stream().allMatch(DeterminismEvaluator::isDeterministic)) {
            // Nodes above could read a value of a default row that is not deterministic more than once
            source = addDescribedRows(source, node.getSource().getOutputSymbols());
        }
        UnaryOperator<Expression> mapper = bindings.mapper(source.keys())::map;
        if (changesColumn) {
            SymbolMapper toKeys = bindings.mapper(source.keys());
            Renamed renamed = source.withNewSymbols(source.plan().getOutputSymbols(), context);
            source = renamed.dependent();
            mapper = expression -> renamed.mapper().map(toKeys.map(expression));
        }
        Map<Symbol, Expression> outputs = new LinkedHashMap<>();
        for (Symbol output : withoutCorrelation(node.getOutputSymbols())) {
            outputs.put(output, mapper.apply(node.getAssignments().get(output)));
        }
        return project(source, outputs);
    }

    /**
     * Returns whether a projection gives a column another value. The replacement for a right join does this.
     */
    private static boolean changesColumn(Assignments assignments, DependentPlan source)
    {
        return source.plan().getOutputSymbols().stream()
                .anyMatch(symbol -> assignments.outputs().contains(symbol) && !assignments.isIdentity(symbol));
    }

    protected final Map<Symbol, Aggregation> mapAggregations(AggregationNode node, DependentPlan source)
    {
        SymbolMapper mapper = bindings.mapper(source.keys());
        return node.getAggregations().entrySet().stream()
                .collect(toImmutableMap(Map.Entry::getKey, aggregation -> mapper.map(aggregation.getValue())));
    }

    /**
     * Aggregates the rows of each binding on their own. A global grouping set only has groups for the bindings with rows.
     *
     * @param input the plan of the source, with the masks that the aggregations use
     */
    protected final DependentPlan aggregate(AggregationNode node, DependentPlan source, PlanNode input, Map<Symbol, Aggregation> aggregations)
    {
        GroupedKeys groupedKeys = groupKeys(source);
        ImmutableList.Builder<Symbol> groupingKeys = ImmutableList.<Symbol>builder()
                .addAll(groupedKeys.groupingKeys());
        if (!node.hasSingleGlobalAggregation()) {
            // Padding rows are a group of their own, but a global grouping set also has one for a binding without rows
            source.padding().map(Padding::present).ifPresent(groupingKeys::add);
        }
        AggregationNode aggregation = AggregationNode.builderFrom(node)
                .setId(context.nextId())
                .setSource(input)
                .setAggregations(ImmutableMap.<Symbol, Aggregation>builder()
                        .putAll(aggregations)
                        .putAll(groupedKeys.aggregations())
                        .buildOrThrow())
                .setGroupingSets(groupingSets(withKeys(bindings.mapper(source.keys()).map(node.getGroupingKeys()), groupingKeys.build()), node.getGroupingSetCount(), ImmutableSet.of()))
                .setPreGroupedSymbols(ImmutableList.of())
                .build();
        DependentPlan result = new DependentPlan(aggregation, groupedKeys.keys(), source.nonNullKeys());
        if (node.hasSingleGlobalAggregation()) {
            return result;
        }
        return withGroupedPadding(result, source, ImmutableSet.copyOf(aggregation.getGroupingKeys()));
    }

    protected static void requireSingleStep(AggregationNode node)
    {
        if (node.getStep() != SINGLE) {
            throw new UnsupportedSubqueryException("Correlation below aggregation step " + node.getStep());
        }
    }

    /**
     * @param groupingKeys keys to group the rows by, so that each group has the rows of one binding
     * @param aggregations return the other keys, which are the same in all rows of a group
     * @param keys the keys after the aggregation
     */
    private record GroupedKeys(List<Symbol> groupingKeys, Map<Symbol, Aggregation> aggregations, List<Symbol> keys) {}

    private GroupedKeys groupKeys(DependentPlan source)
    {
        ImmutableList.Builder<Symbol> groupingKeys = ImmutableList.builder();
        ImmutableMap.Builder<Symbol, Aggregation> aggregations = ImmutableMap.builder();
        ImmutableList.Builder<Symbol> keys = ImmutableList.builder();
        for (Symbol key : source.keys()) {
            Symbol output = key;
            if (key.type().isComparable()) {
                groupingKeys.add(key);
            }
            else {
                output = context.symbolAllocator().newSymbol(key);
                aggregations.put(output, context.aggregation("any_value", key));
            }
            keys.add(output);
        }
        return new GroupedKeys(groupingKeys.build(), aggregations.buildOrThrow(), keys.build());
    }

    /**
     * Returns the distinct rows of each binding.
     */
    private DependentPlan distinct(DependentPlan source, List<Symbol> columns)
    {
        GroupedKeys groupedKeys = groupKeys(source);
        ImmutableSet<Symbol> groupingKeys = ImmutableSet.<Symbol>builder()
                .addAll(columns)
                .addAll(groupedKeys.groupingKeys())
                .addAll(source.padding().stream().map(Padding::present).iterator())
                .build();
        // A rule that removes a redundant distinct aggregation returns its source as it is
        PlanNode input = context.restrictOutputs(source.plan(), union(groupingKeys, ImmutableSet.copyOf(source.keys())));
        PlanNode aggregation = singleAggregation(context.nextId(), input, groupedKeys.aggregations(), singleGroupingSet(groupingKeys));
        return withGroupedPadding(new DependentPlan(aggregation, groupedKeys.keys(), source.nonNullKeys()), source, groupingKeys);
    }

    /**
     * Returns the padding rows after they were grouped, also by {@link Padding#present}
     */
    private static DependentPlan withGroupedPadding(DependentPlan grouped, DependentPlan source, Set<Symbol> groupingKeys)
    {
        return source.padding()
                .map(padding -> grouped.withPadding(padding.withNulls(intersection(padding.nulls(), groupingKeys))))
                .orElse(grouped);
    }

    private DependentPlan pushThroughGroupId(GroupIdNode node)
    {
        requireOwnColumns(node, node.getGroupingColumns().keySet());
        DependentPlan source = pushWithAllRows(node.getSource());
        requireNoPadding(source, "grouping sets would have groups for them");
        SymbolMapper mapper = bindings.mapper(source.keys());
        List<Symbol> keys = source.keys().stream()
                .map(key -> context.symbolAllocator().newSymbol(key))
                .collect(toImmutableList());
        ImmutableMap.Builder<Symbol, Symbol> groupingColumns = ImmutableMap.builder();
        node.getGroupingColumns().forEach((output, input) -> groupingColumns.put(output, mapper.map(input)));
        ImmutableSet.Builder<Symbol> nonNullKeys = ImmutableSet.builder();
        for (int i = 0; i < keys.size(); i++) {
            Symbol sourceKey = source.keys().get(i);
            groupingColumns.put(keys.get(i), sourceKey);
            if (source.nonNullKeys().contains(sourceKey)) {
                nonNullKeys.add(keys.get(i));
            }
        }
        return new DependentPlan(
                new GroupIdNode(
                        context.nextId(),
                        source.plan(),
                        node.getGroupingSets().stream()
                                .map(groupingSet -> withKeys(groupingSet, keys))
                                .collect(toImmutableList()),
                        groupingColumns.buildOrThrow(),
                        // The aggregation reads the keys instead of the columns of the outer query
                        withoutCorrelation(node.getAggregationArguments()),
                        node.getGroupIdSymbol()),
                keys,
                nonNullKeys.build());
    }

    protected final Expression combineConditions(List<EquiJoinClause> criteria, Optional<Expression> filter)
    {
        return combineConjuncts(ImmutableList.<Expression>builder()
                .addAll(criteria.stream()
                        .map(clause -> context.comparison(EQUAL, clause.getLeft().toSymbolReference(), clause.getRight().toSymbolReference()))
                        .iterator())
                .addAll(filter.stream().iterator())
                .build());
    }

    private DependentPlan pushThroughSemiJoin(SemiJoinNode node)
    {
        if (!correlatedNodes.isCorrelated(node.getFilteringSource())) {
            DependentPlan source = pushWithAllRows(node.getSource());
            return source.withPlan(new SemiJoinNode(
                    context.nextId(),
                    source.plan(),
                    unnester.rewrite(node.getFilteringSource()),
                    bindings.mapper(source.keys()).map(node.getSourceJoinSymbol()),
                    node.getFilteringSourceJoinSymbol(),
                    node.getSemiJoinOutput(),
                    Optional.empty(),
                    Optional.empty()));
        }
        Set<Symbol> read = ImmutableSet.<Symbol>builder()
                .addAll(findCorrelation(node.getFilteringSource(), correlation))
                .add(node.getSourceJoinSymbol())
                .build();
        return pushThroughInput(
                pushWithAllRows(node.getSource()),
                node.getFilteringSource(),
                read,
                input -> unnester.unnestComparison(
                        input,
                        node.getFilteringSource(),
                        node.getSemiJoinOutput(),
                        new ApplyNode.QuantifiedComparison(ApplyNode.Operator.EQUAL, ApplyNode.Quantifier.ANY, node.getSourceJoinSymbol(), node.getFilteringSourceJoinSymbol())));
    }

    private DependentPlan pushThroughApply(ApplyNode node)
    {
        Set<Symbol> read = ImmutableSet.<Symbol>builder()
                .addAll(findCorrelation(node.getSubquery(), correlation))
                .addAll(node.getSubqueryAssignments().values().stream()
                        .flatMap(expression -> expression.inputs().stream())
                        .iterator())
                .build();
        return pushThroughInput(
                pushWithAllRows(node.getInput()),
                node.getSubquery(),
                read,
                input -> unnester.unnest(new ApplyNode(
                        context.nextId(),
                        input,
                        node.getSubquery(),
                        node.getSubqueryAssignments(),
                        input.getOutputSymbols(),
                        node.getOriginSubquery())));
    }

    /**
     * Unnests a subquery inside of this one, once the bindings are pushed into its input. Then it only depends on its
     * input, and can be unnested on its own.
     *
     * @param read columns that the inner subquery reads
     */
    protected final DependentPlan pushThroughInput(DependentPlan source, PlanNode subquery, Set<Symbol> read, UnaryOperator<PlanNode> unnest)
    {
        if (context.mayFail(subquery)) {
            requireNoPadding(source, "an expression could fail for them");
        }
        SymbolMapper mapper = bindings.mapper(source.keys());
        // The inner subquery knows the keys under the names that the columns have in the outer query
        Map<Symbol, Expression> columns = read.stream()
                .filter(correlation::contains)
                .collect(toImmutableMap(identity(), column -> mapper.map(column).toSymbolReference()));
        PlanNode result = unnest.apply(context.append(source.plan(), columns));
        return source.withPlan(renameSymbols(result, withoutCorrelation(result.getOutputSymbols())));
    }

    /**
     * Gives new names to all symbols of a plan, because the columns of the outer query are symbols of the outer
     * query as well. Only the outputs keep their names.
     */
    private PlanNode renameSymbols(PlanNode plan, List<Symbol> outputs)
    {
        NodeAndMappings renamed = context.withNewSymbols(plan, outputs);
        Assignments.Builder assignments = Assignments.builder();
        for (int i = 0; i < outputs.size(); i++) {
            assignments.put(outputs.get(i), renamed.getFields().get(i).toSymbolReference());
        }
        return context.project(renamed.getNode(), assignments.build());
    }

    private DependentPlan pushThroughUnion(UnionNode node)
    {
        requireOwnColumns(node, node.getOutputSymbols());
        List<DependentPlan> sources = node.getSources().stream()
                .map(this::pushWithAllRows)
                .collect(toImmutableList());
        ImmutableListMultimap.Builder<Symbol, Symbol> outputToInputs = ImmutableListMultimap.builder();
        for (Symbol output : node.getSymbolMapping().keySet()) {
            for (int i = 0; i < sources.size(); i++) {
                outputToInputs.put(output, bindings.mapper(sources.get(i).keys()).map(node.getSymbolMapping().get(output).get(i)));
            }
        }
        ImmutableList.Builder<Symbol> keys = ImmutableList.builder();
        ImmutableSet.Builder<Symbol> nonNullKeys = ImmutableSet.builder();
        for (int i = 0; i < bindings.columns().size(); i++) {
            int index = i;
            Symbol key = context.symbolAllocator().newSymbol(bindings.columns().get(i));
            keys.add(key);
            sources.forEach(source -> outputToInputs.put(key, source.keys().get(index)));
            if (sources.stream().allMatch(source -> source.nonNullKeys().contains(source.keys().get(index)))) {
                nonNullKeys.add(key);
            }
        }
        List<Symbol> outputKeys = keys.build();
        return new DependentPlan(
                new UnionNode(
                        context.nextId(),
                        sources.stream()
                                .map(DependentPlan::plan)
                                .collect(toImmutableList()),
                        outputToInputs.build(),
                        withKeys(node.getOutputSymbols(), outputKeys)),
                outputKeys,
                nonNullKeys.build());
    }

    private DependentPlan pushThroughUnnest(UnnestNode node)
    {
        if (node.getJoinType() != INNER && node.getJoinType() != LEFT) {
            throw new UnsupportedSubqueryException("Correlation below unnest of type " + node.getJoinType());
        }
        return unnest(node, pushWithAllRows(node.getSource()));
    }

    protected DependentPlan unnest(UnnestNode node, DependentPlan source)
    {
        return source.withPlan(createUnnest(node, source, node.getJoinType(), node.getOrdinalitySymbol()));
    }

    protected final UnnestNode createUnnest(UnnestNode node, DependentPlan source, JoinType type, Optional<Symbol> ordinality)
    {
        SymbolMapper mapper = bindings.mapper(source.keys());
        return new UnnestNode(
                context.nextId(),
                source.plan(),
                withKeys(withoutCorrelation(node.getReplicateSymbols()), source.hiddenColumns()),
                node.getMappings().stream()
                        .map(mapping -> new UnnestNode.Mapping(mapper.map(mapping.getInput()), mapping.getOutputs()))
                        .collect(toImmutableList()),
                ordinality,
                type);
    }

    private DependentPlan pushThroughValues(ValuesNode node)
    {
        requireOwnColumns(node, node.getOutputSymbols());
        // Number the rows, and compute them after the join with the bindings
        List<Expression> rows = node.getRows().orElseThrow();
        Symbol number = context.symbolAllocator().newSymbol("row_number", BIGINT);
        ImmutableList.Builder<Expression> numbers = ImmutableList.builder();
        List<List<WhenClause>> columns = new ArrayList<>();
        node.getOutputSymbols().forEach(_ -> columns.add(new ArrayList<>()));
        for (int i = 0; i < rows.size(); i++) {
            Expression row = rows.get(i);
            Constant rowNumber = new Constant(BIGINT, (long) i);
            numbers.add(new Row(ImmutableList.of(rowNumber)));
            for (int column = 0; column < columns.size(); column++) {
                // A row that is a constant or a cast has no expressions for its fields
                Expression value = row instanceof Row(List<Expression> items, _) ? items.get(column) : new FieldReference(row, column);
                columns.get(column).add(new WhenClause(context.comparison(EQUAL, number.toSymbolReference(), rowNumber), value));
            }
        }
        DependentPlan joined = joinBindings(ImmutableList.of(), new ValuesNode(context.nextId(), ImmutableList.of(number), numbers.build()));
        SymbolMapper mapper = bindings.mapper(joined.keys());
        Assignments.Builder assignments = Assignments.builder()
                .putIdentities(joined.keys());
        for (int i = 0; i < columns.size(); i++) {
            Symbol output = node.getOutputSymbols().get(i);
            assignments.put(output, mapper.map(new Case(columns.get(i), constantNull(output.type()))));
        }
        return joined.withPlan(context.project(joined.plan(), assignments.build()));
    }

    private DependentPlan pushThroughWindow(WindowNode node)
    {
        DependentPlan source = pushWithAllRows(node.getSource());
        if (node.getWindowFunctions().values().stream().anyMatch(context::mayFail)) {
            requireNoPadding(source, "an expression could fail for them");
        }
        WindowNode window = bindings.mapper(source.keys()).map(node, source.plan());
        Optional<OrderingScheme> ordering = window.getSpecification().orderingScheme();
        // Other frames can depend on the values that the rows are sorted by
        if (window.getWindowFunctions().values().stream().allMatch(function -> function.getFrame().equals(DEFAULT_FRAME))) {
            ordering = ordering.flatMap(scheme -> withoutKeys(scheme, source.keys()));
        }
        return source.withPlan(new WindowNode(
                context.nextId(),
                source.plan(),
                new DataOrganizationSpecification(withKeys(window.getSpecification().partitionBy(), partitionKeys(source)), ordering),
                window.getWindowFunctions(),
                ImmutableSet.of(),
                0));
    }

    private DependentPlan pushThroughRowNumber(RowNumberNode node)
    {
        DependentPlan pushed = push(node.getSource(), node.isOrderSensitive());
        DependentPlan source = addDescribedRows(pushed, node.getSource().getOutputSymbols());
        List<Symbol> partitionBy = withKeys(bindings.mapper(source.keys()).map(node.getPartitionBy()), partitionKeys(source));
        Symbol rowNumber = node.getRowNumberSymbol();
        Optional<Integer> limit = node.getMaxRowCountPerPartition();
        // The rows can be numbered in any order if they have none
        PlanNode numbered = source.ordering()
                .map(ordering -> limit
                        .map(count -> context.rank(source.plan(), partitionBy, ordering, ROW_NUMBER, count, rowNumber))
                        .orElseGet(() -> context.number(source.plan(), partitionBy, ordering, "row_number", rowNumber)))
                .orElseGet(() -> new RowNumberNode(context.nextId(), source.plan(), partitionBy, false, rowNumber, limit));
        return source.withPlan(numbered);
    }

    private DependentPlan pushThroughRanking(TopNRankingNode node)
    {
        DependentPlan source = pushWithAllRows(node.getSource());
        List<Symbol> partitionBy = withKeys(bindings.mapper(source.keys()).map(node.getSpecification().partitionBy()), partitionKeys(source));
        Optional<OrderingScheme> ordering = withoutKeys(node.getSpecification().orderingScheme().orElseThrow(), source.keys());
        if (ordering.isPresent()) {
            return source.withPlan(new TopNRankingNode(
                    context.nextId(),
                    source.plan(),
                    new DataOrganizationSpecification(partitionBy, ordering),
                    node.getRankingType(),
                    node.getRankingSymbol(),
                    node.getMaxRankingPerPartition(),
                    node.isPartial()));
        }
        // All rows of a partition are equal
        return source.withPlan(switch (node.getRankingType()) {
            case ROW_NUMBER -> new RowNumberNode(context.nextId(), source.plan(), partitionBy, false, node.getRankingSymbol(), Optional.of(node.getMaxRankingPerPartition()));
            case RANK, DENSE_RANK -> context.append(source.plan(), ImmutableMap.of(node.getRankingSymbol(), new Constant(BIGINT, 1L)));
        });
    }

    private DependentPlan pushThroughLimit(LimitNode node)
    {
        DependentPlan source = push(node.getSource(), true);
        if (node.getCount() == 0) {
            return withoutRows(source);
        }
        if (source.defaultRow().isPresent()) {
            // There is only one row
            return source;
        }
        if (node.isWithTies()) {
            Optional<OrderingScheme> ties = withoutKeys(node.getTiesResolvingScheme().orElseThrow(), source.keys());
            if (ties.isEmpty()) {
                // All rows are equal
                return source;
            }
            return source.withPlan(limitByRanking(source, PaddingRows.presentRowsFirst(source, ties).orElseThrow(), RANK, node.getCount()));
        }
        return limit(source, node.getCount(), node.getOutputSymbols());
    }

    private DependentPlan pushThroughTopN(TopNNode node)
    {
        if (node.getStep() != TopNNode.Step.SINGLE) {
            throw new UnsupportedSubqueryException("Correlation below top N step " + node.getStep());
        }
        DependentPlan source = push(node.getSource());
        if (node.getCount() == 0) {
            return withoutRows(source);
        }
        if (source.defaultRow().isPresent()) {
            return source;
        }
        return limit(source.withOrdering(withoutKeys(node.getOrderingScheme(), source.keys())), node.getCount(), node.getOutputSymbols());
    }

    private DependentPlan pushThroughSort(SortNode node)
    {
        DependentPlan source = push(node.getSource());
        if (source.defaultRow().isPresent()) {
            return source;
        }
        return source.withOrdering(withoutKeys(node.getOrderingScheme(), source.keys()));
    }

    private DependentPlan pushThroughDistinctLimit(DistinctLimitNode node)
    {
        DependentPlan source = pushWithAllRows(node.getSource());
        DependentPlan distinct = distinct(source, bindings.mapper(source.keys()).map(node.getDistinctSymbols()));
        if (node.getLimit() == 0) {
            return withoutRows(distinct);
        }
        return limit(distinct, node.getLimit(), node.getOutputSymbols());
    }

    private DependentPlan pushThroughMarkDistinct(MarkDistinctNode node)
    {
        DependentPlan source = pushWithAllRows(node.getSource());
        return source.withPlan(new MarkDistinctNode(
                context.nextId(),
                source.plan(),
                node.getMarkerSymbol(),
                withKeys(bindings.mapper(source.keys()).map(node.getDistinctSymbols()), partitionKeys(source))));
    }

    private DependentPlan pushThroughEnforceSingleRow(EnforceSingleRowNode node)
    {
        DependentPlan source = push(node.getSource());
        if (source.defaultRow().isPresent()) {
            return source;
        }
        // The keys stand for columns of the outer query, but these must be null in a row that is added
        requireOwnColumns(node, node.getOutputSymbols());
        return requireSingleRow(source, node.getOutputSymbols(), extractTotalCardinality(node.getSource()).isAtMostScalar());
    }

    /**
     * Limits the number of rows of each binding.
     *
     * @param outputs outputs of the subquery
     */
    private DependentPlan limit(DependentPlan source, long count, List<Symbol> outputs)
    {
        PlanNode plan = source.plan();
        List<Symbol> partitionBy = bindings.identifyingKeys(source.keys());
        if (count == 1 && withoutCorrelation(outputs).isEmpty()) {
            return distinct(source, ImmutableList.of());
        }
        Optional<OrderingScheme> ordering = PaddingRows.presentRowsFirst(source, source.ordering());
        if (ordering.isPresent()) {
            return source
                    .withPlan(limitByRanking(source, ordering.get(), ROW_NUMBER, count))
                    .mapPadding(padding -> padding.withMayRepeat(padding.mayRepeat() && count > 1));
        }
        Symbol position = context.symbolAllocator().newSymbol("position", BIGINT);
        if (count <= Integer.MAX_VALUE) {
            return source.withPlan(context.limitRows(plan, partitionBy, toIntExact(count), position));
        }
        PlanNode numbered = new RowNumberNode(context.nextId(), plan, partitionBy, false, position, Optional.empty());
        return source.withPlan(context.filter(numbered, isAtMost(position, count)));
    }

    private PlanNode limitByRanking(DependentPlan source, OrderingScheme ordering, RankingType rankingType, long limit)
    {
        Symbol ranking = context.symbolAllocator().newSymbol("ranking", BIGINT);
        if (limit <= Integer.MAX_VALUE) {
            return context.rank(source.plan(), bindings.identifyingKeys(source.keys()), ordering, rankingType, toIntExact(limit), ranking);
        }
        String functionName = switch (rankingType) {
            case ROW_NUMBER -> "row_number";
            case RANK -> "rank";
            case DENSE_RANK -> "dense_rank";
        };
        PlanNode ranked = context.number(source.plan(), bindings.identifyingKeys(source.keys()), ordering, functionName, ranking);
        return context.filter(ranked, isAtMost(ranking, limit));
    }

    private Expression isAtMost(Symbol ranking, long limit)
    {
        return context.comparison(LESS_THAN_OR_EQUAL, ranking.toSymbolReference(), new Constant(BIGINT, limit));
    }

    /**
     * Returns the order within one binding, which is empty if all rows of a binding are equal in it.
     */
    private Optional<OrderingScheme> withoutKeys(OrderingScheme ordering, List<Symbol> keys)
    {
        OrderingScheme mapped = bindings.mapper(keys).map(ordering);
        List<Symbol> columns = withoutColumns(mapped.orderBy(), ImmutableSet.copyOf(keys));
        if (columns.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(new OrderingScheme(columns, columns.stream()
                .collect(toImmutableMap(identity(), mapped::ordering))));
    }

    /**
     * Returns the columns that a node must partition its rows by, so that they only affect each other like in the subquery.
     */
    private List<Symbol> partitionKeys(DependentPlan source)
    {
        return ImmutableList.<Symbol>builder()
                .addAll(bindings.identifyingKeys(source.keys()))
                .addAll(source.padding().stream()
                        .filter(Padding::mayRepeat)
                        .map(Padding::present)
                        .iterator())
                .build();
    }

    protected static List<Symbol> withKeys(List<Symbol> columns, Collection<Symbol> keys)
    {
        return ImmutableSet.<Symbol>builder()
                .addAll(columns)
                .addAll(keys)
                .build()
                .asList();
    }

    /**
     * Returns the columns that the subquery computes itself. A subquery can also return a column of the outer query
     * as it is, but this is a key of the dependent plan.
     */
    protected final List<Symbol> withoutCorrelation(List<Symbol> columns)
    {
        return withoutColumns(columns, correlation);
    }

    protected static void requireNoPadding(DependentPlan source, String reason)
    {
        if (source.padding().isPresent()) {
            throw new UnsupportedSubqueryException("Plan has rows that the subquery does not return: " + reason);
        }
    }

    /**
     * @param columns outputs of the node that can have other values than in its sources
     */
    protected final void requireOwnColumns(PlanNode node, Collection<Symbol> columns)
    {
        if (columns.stream().anyMatch(correlation::contains)) {
            throw new UnsupportedSubqueryException(node.getClass().getSimpleName() + " in the subquery can change a column of the outer query");
        }
    }
}
