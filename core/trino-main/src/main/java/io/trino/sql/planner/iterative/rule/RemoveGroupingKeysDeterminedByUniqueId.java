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
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.iterative.Lookup;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.Patterns.aggregation;
import static java.util.Objects.requireNonNull;

/**
 * Removes grouping keys that are determined by a grouping key produced by {@link AssignUniqueId},
 * and computes them with {@code any_value} instead:
 * <pre> {@code
 * - Aggregation[keys = [unique, a, b], bool_or(x)]
 *   - Join
 *     - AssignUniqueId[unique]
 *       - source[a, b]
 *     - ...
 * }
 * </pre>
 * into:
 * <pre> {@code
 * - Project: unique, a = a_value, b = b_value, ...
 *   - Aggregation[keys = [unique], bool_or(x), a_value = any_value(a), b_value = any_value(b)]
 *     - Join
 *       - AssignUniqueId[unique]
 *         - source[a, b]
 *       - ...
 * }
 * </pre>
 * Decorrelated subqueries take this shape: the outer rows are numbered, joined with the subquery,
 * and then grouped by the number and all outer columns.
 * <p>
 * All rows with the same unique id are copies of one row of the source of {@link AssignUniqueId}, so
 * in each group the values of a column of that source are identical, or all null (also when the rows
 * are null-extended by an outer join, which makes the unique id null as well). {@code any_value}
 * returns that value, so the result does not change. A key on the other side of an inner join is
 * determined as well when an equi-join criterion makes it equal to a determined key, provided equal
 * values of its type are indistinguishable.
 * <p>
 * Keys on which the source of the aggregation may already be partitioned (by a partitioned join, an
 * aggregation or a window function below) are kept, so that the aggregation does not need an additional
 * exchange. The rule does not apply when a table scan below may use the partitioning of the connector.
 */
public class RemoveGroupingKeysDeterminedByUniqueId
        implements Rule<AggregationNode>
{
    private static final Pattern<AggregationNode> PATTERN = aggregation()
            .matching(aggregation -> aggregation.getStep() == SINGLE
                    && aggregation.getGroupingSetCount() == 1
                    && aggregation.getGroupIdSymbol().isEmpty()
                    && aggregation.getGroupingKeys().size() > 1);

    private final PlannerContext plannerContext;

    public RemoveGroupingKeysDeterminedByUniqueId(PlannerContext plannerContext)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
    }

    @Override
    public Pattern<AggregationNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public Result apply(AggregationNode aggregationNode, Captures captures, Context context)
    {
        List<Symbol> groupingKeys = aggregationNode.getGroupingKeys();
        Set<Symbol> dependentKeys = ImmutableSet.of();
        for (Symbol key : groupingKeys) {
            if (!(key.type() instanceof BigintType)) {
                continue;
            }
            Optional<Set<Symbol>> determined = determinedBy(aggregationNode.getSource(), key, context.getLookup());
            if (determined.isEmpty()) {
                continue;
            }
            Set<Symbol> dependent = groupingKeys.stream()
                    .filter(symbol -> !symbol.equals(key) && determined.get().contains(symbol))
                    .collect(toImmutableSet());
            if (dependent.size() > dependentKeys.size()) {
                dependentKeys = dependent;
            }
        }
        if (dependentKeys.isEmpty()) {
            return Result.empty();
        }

        // Keep the keys on which the source may be partitioned, so that the aggregation can still use that partitioning
        Optional<List<Set<Symbol>>> partitionings = sourcePartitionings(aggregationNode.getSource(), context.getLookup());
        if (partitionings.isEmpty()) {
            return Result.empty();
        }
        Set<Symbol> keptKeys = new HashSet<>();
        for (Set<Symbol> partitioning : partitionings.get()) {
            if (!partitioning.isEmpty() && groupingKeys.containsAll(partitioning)) {
                keptKeys.addAll(partitioning);
            }
        }
        dependentKeys = Sets.difference(dependentKeys, keptKeys).immutableCopy();
        if (dependentKeys.isEmpty()) {
            return Result.empty();
        }

        Map<Symbol, Aggregation> aggregations = new LinkedHashMap<>(aggregationNode.getAggregations());
        Assignments.Builder outputAssignments = Assignments.builder();
        for (Symbol output : aggregationNode.getOutputSymbols()) {
            if (dependentKeys.contains(output)) {
                Symbol value = context.getSymbolAllocator().newSymbol(output.name(), output.type());
                aggregations.put(value, anyValue(output, context));
                outputAssignments.put(output, value.toSymbolReference());
            }
            else {
                outputAssignments.putIdentity(output);
            }
        }

        Set<Symbol> removedKeys = dependentKeys;
        AggregationNode newAggregation = AggregationNode.builderFrom(aggregationNode)
                .setGroupingSets(singleGroupingSet(groupingKeys.stream()
                        .filter(key -> !removedKeys.contains(key))
                        .collect(toImmutableList())))
                .setAggregations(aggregations)
                .setPreGroupedSymbols(aggregationNode.getPreGroupedSymbols().stream()
                        .filter(symbol -> !removedKeys.contains(symbol))
                        .collect(toImmutableList()))
                .build();
        return Result.ofPlanNode(new ProjectNode(context.getIdAllocator().getNextId(), newAggregation, outputAssignments.build()));
    }

    private Aggregation anyValue(Symbol symbol, Context context)
    {
        ResolvedFunction function = plannerContext.getMetadata().resolveBuiltinFunction(
                getCharVarcharCoercion(context.getSession()),
                "any_value",
                ImmutableList.of(symbol.type()));
        return new Aggregation(
                function,
                ImmutableList.of(symbol.toSymbolReference()),
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
    }

    /**
     * Returns the output symbols of {@code node} that are determined by {@code unique}, if {@code unique}
     * is produced by an {@link AssignUniqueId} below {@code node} and passed through unchanged.
     */
    private static Optional<Set<Symbol>> determinedBy(PlanNode node, Symbol unique, Lookup lookup)
    {
        node = lookup.resolve(node);
        if (!node.getOutputSymbols().contains(unique)) {
            return Optional.empty();
        }

        switch (node) {
            case AssignUniqueId assignUniqueId -> {
                if (assignUniqueId.getIdColumn().equals(unique)) {
                    return Optional.of(ImmutableSet.copyOf(assignUniqueId.getOutputSymbols()));
                }
                return determinedBy(assignUniqueId.getSource(), unique, lookup);
            }
            case ProjectNode project -> {
                if (!(project.getAssignments().get(unique) instanceof Reference reference)) {
                    return Optional.empty();
                }
                return determinedBy(project.getSource(), Symbol.from(reference), lookup)
                        .map(determined -> {
                            ImmutableSet.Builder<Symbol> result = ImmutableSet.builder();
                            for (Map.Entry<Symbol, Expression> assignment : project.getAssignments().entrySet()) {
                                Expression expression = assignment.getValue();
                                if (isDeterministic(expression) && determined.containsAll(SymbolsExtractor.extractUnique(expression))) {
                                    result.add(assignment.getKey());
                                }
                            }
                            return result.build();
                        });
            }
            case FilterNode filter -> {
                return determinedBy(filter.getSource(), unique, lookup);
            }
            case JoinNode join -> {
                boolean left = lookup.resolve(join.getLeft()).getOutputSymbols().contains(unique);
                Optional<Set<Symbol>> determined = determinedBy(left ? join.getLeft() : join.getRight(), unique, lookup);
                if (determined.isEmpty()) {
                    return Optional.empty();
                }
                Set<Symbol> result = new HashSet<>(determined.get());
                if (join.getType() == INNER) {
                    // the other side of an equi-join criterion is equal to a determined key in every row
                    for (JoinNode.EquiJoinClause clause : join.getCriteria()) {
                        Symbol determinedSide = left ? clause.getLeft() : clause.getRight();
                        Symbol otherSide = left ? clause.getRight() : clause.getLeft();
                        if (result.contains(determinedSide) && isGroupingIdentity(otherSide.type()) && otherSide.type().equals(determinedSide.type())) {
                            result.add(otherSide);
                        }
                    }
                }
                result.retainAll(join.getOutputSymbols());
                return Optional.of(result);
            }
            case SemiJoinNode semiJoin -> {
                return determinedBy(semiJoin.getSource(), unique, lookup);
            }
            case AggregationNode aggregation -> {
                if (aggregation.getGroupingSetCount() != 1 || aggregation.getGroupIdSymbol().isPresent() || !aggregation.getGroupingKeys().contains(unique)) {
                    return Optional.empty();
                }
                return determinedBy(aggregation.getSource(), unique, lookup)
                        .map(determined -> {
                            if (determined.containsAll(aggregation.getGroupingKeys())) {
                                // each group is the group of a unique id
                                return ImmutableSet.copyOf(aggregation.getOutputSymbols());
                            }
                            return aggregation.getGroupingKeys().stream()
                                    .filter(determined::contains)
                                    .collect(toImmutableSet());
                        });
            }
            case LimitNode limit -> {
                return determinedBy(limit.getSource(), unique, lookup);
            }
            case SortNode sort -> {
                return determinedBy(sort.getSource(), unique, lookup);
            }
            case TopNNode topN -> {
                return determinedBy(topN.getSource(), unique, lookup);
            }
            case MarkDistinctNode markDistinct -> {
                return determinedBy(markDistinct.getSource(), unique, lookup);
            }
            case WindowNode window -> {
                return determinedBy(window.getSource(), unique, lookup);
            }
            default -> {
                return Optional.empty();
            }
        }
    }

    /**
     * Returns the sets of symbols on which the nodes below may partition their output, or empty when
     * a table scan may use the partitioning of the connector.
     */
    private static Optional<List<Set<Symbol>>> sourcePartitionings(PlanNode node, Lookup lookup)
    {
        ImmutableList.Builder<Set<Symbol>> partitionings = ImmutableList.builder();
        if (!collectPartitionings(node, lookup, partitionings)) {
            return Optional.empty();
        }
        return Optional.of(partitionings.build());
    }

    private static boolean collectPartitionings(PlanNode node, Lookup lookup, ImmutableList.Builder<Set<Symbol>> partitionings)
    {
        node = lookup.resolve(node);
        switch (node) {
            case TableScanNode tableScan -> {
                return tableScan.getUseConnectorNodePartitioning().equals(Optional.of(false));
            }
            case JoinNode join -> {
                if (!join.getDistributionType().equals(Optional.of(REPLICATED))) {
                    partitionings.add(join.getCriteria().stream().map(JoinNode.EquiJoinClause::getLeft).collect(toImmutableSet()));
                    partitionings.add(join.getCriteria().stream().map(JoinNode.EquiJoinClause::getRight).collect(toImmutableSet()));
                }
            }
            case SemiJoinNode semiJoin -> {
                if (!semiJoin.getDistributionType().equals(Optional.of(SemiJoinNode.DistributionType.REPLICATED))) {
                    partitionings.add(ImmutableSet.of(semiJoin.getSourceJoinSymbol()));
                }
            }
            case AggregationNode aggregation -> partitionings.add(ImmutableSet.copyOf(aggregation.getGroupingKeys()));
            case WindowNode window -> partitionings.add(ImmutableSet.copyOf(window.getSpecification().partitionBy()));
            case MarkDistinctNode markDistinct -> partitionings.add(ImmutableSet.copyOf(markDistinct.getDistinctSymbols()));
            default -> {}
        }
        for (PlanNode source : node.getSources()) {
            if (!collectPartitionings(source, lookup, partitionings)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether values of the type that are equal are also indistinguishable by any expression.
     */
    private static boolean isGroupingIdentity(Type type)
    {
        return type instanceof BigintType
                || type instanceof IntegerType
                || type instanceof SmallintType
                || type instanceof TinyintType
                || type instanceof BooleanType
                || type instanceof DateType
                || type instanceof DecimalType
                || type instanceof TimestampType
                || type instanceof VarcharType
                || type instanceof VarbinaryType;
    }
}
