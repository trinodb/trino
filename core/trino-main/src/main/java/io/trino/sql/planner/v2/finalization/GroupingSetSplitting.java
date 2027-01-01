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
package io.trino.sql.planner.v2.finalization;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import io.trino.Session;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.StatsProvider;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Constant;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.GroupIdInputPartitioning;
import io.trino.sql.planner.NodeAndMappings;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.optimizations.PlanNodeSearcher;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.UnionNode;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SystemSessionProperties.isUseExactPartitioning;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.PlanCopier.copyWithNewIds;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.groupingSets;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.plan.ExchangeNode.partitionedExchange;
import static io.trino.sql.planner.rewrite.SymbolUnaliasing.reallocateSymbols;
import static java.util.Objects.requireNonNull;

/**
 * Computes the grouping sets with many groups apart from those with few groups.
 * <p>
 * A partial aggregation removes many copies of a row if the rows are partitioned by a frequent grouping column first. If
 * there are nearly as many groups as rows, though, the groups are as expensive to exchange as the rows were. But a task
 * already has all rows of the groups that have this column, so these are complete. Only the other groups, which are few,
 * need another exchange. They read the input a second time, so it must be cheap to compute.
 * <pre>
 *     final by rollup(brand, product, day)                 union
 *       exchange by brand, product, day, group id            final by (brand, product, day), (brand, product)
 *         partial by rollup(brand, product, day)               partial by (brand, product, day), (brand, product)
 *           sales                                     -->        exchange by product
 *                                                                  sales
 *                                                            final by (brand), ()
 *                                                              exchange by brand, group id
 *                                                                partial by (brand), ()
 *                                                                  sales
 * </pre>
 */
final class GroupingSetSplitting
{
    // The input is read again to save an exchange and an aggregation of its rows, which takes much longer than to read a row of a table
    private static final double MAX_SCANNED_ROWS_PER_INPUT_ROW = 10;

    // One task computes all groups without a value in the partitioning columns
    private static final double MAX_NULLS_FRACTION = 0.1;

    private final PlannerContext plannerContext;
    private final Session session;
    private final SymbolAllocator symbolAllocator;
    private final PlanNodeIdAllocator idAllocator;
    private final StatsProvider statistics;
    private final GroupIdInputPartitioning groupIdInputPartitioning;
    private final Set<PlanNodeId> aggregationsWithFewGroups = new HashSet<>();

    GroupingSetSplitting(
            PlannerContext plannerContext,
            Session session,
            SymbolAllocator symbolAllocator,
            PlanNodeIdAllocator idAllocator,
            StatsProvider statistics,
            GroupIdInputPartitioning groupIdInputPartitioning)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.session = requireNonNull(session, "session is null");
        this.symbolAllocator = requireNonNull(symbolAllocator, "symbolAllocator is null");
        this.idAllocator = requireNonNull(idAllocator, "idAllocator is null");
        this.statistics = requireNonNull(statistics, "statistics is null");
        this.groupIdInputPartitioning = requireNonNull(groupIdInputPartitioning, "groupIdInputPartitioning is null");
    }

    PlanNode split(PlanNode plan)
    {
        if (!GroupIdInputPartitioning.isEnabled(session) || isUseExactPartitioning(session)) {
            return plan;
        }
        return rewrite(plan);
    }

    /**
     * Returns the partial aggregations that have few groups even if their input is not partitioned.
     */
    Set<PlanNodeId> aggregationsWithFewGroups()
    {
        return ImmutableSet.copyOf(aggregationsWithFewGroups);
    }

    private PlanNode rewrite(PlanNode node)
    {
        PlanNode result = replaceChildren(node, node.getSources().stream()
                .map(this::rewrite)
                .collect(toImmutableList()));
        // The new aggregations number the grouping sets on their own, so nothing else may need the number
        if (result instanceof ProjectNode project &&
                project.getSource() instanceof AggregationNode aggregation &&
                aggregation.getStep() == FINAL &&
                aggregation.getGroupIdSymbol().isPresent() &&
                !SymbolsExtractor.extractUnique(project.getAssignments().expressions()).contains(aggregation.getGroupIdSymbol().get())) {
            return splitAggregation(aggregation)
                    .map(union -> replaceChildren(project, ImmutableList.of(union)))
                    .orElse(project);
        }
        return result;
    }

    private Optional<PlanNode> splitAggregation(AggregationNode finalStep)
    {
        Symbol groupIdSymbol = finalStep.getGroupIdSymbol().orElseThrow();
        if (!(finalStep.getSource() instanceof ExchangeNode exchange) ||
                exchange.getScope() != REMOTE ||
                !exchange.getPartitioningScheme().getPartitioning().getHandle().equals(FIXED_HASH_DISTRIBUTION) ||
                // The plan above does not know the group id, so it cannot rely on this partitioning
                !exchange.getPartitioningScheme().getPartitioning().getColumns().contains(groupIdSymbol) ||
                !exchange.getInputs().equals(ImmutableList.of(exchange.getOutputSymbols())) ||
                !(exchange.getSources().getFirst() instanceof AggregationNode partialStep) ||
                !partialStep.getStep().isOutputPartial() ||
                !partialStep.getGroupIdSymbol().equals(finalStep.getGroupIdSymbol()) ||
                !(partialStep.getSource() instanceof GroupIdNode groupId) ||
                aggregatesGroupingColumns(partialStep, groupId)) {
            return Optional.empty();
        }

        Optional<List<Symbol>> partitioningColumns = groupIdInputPartitioning.choosePartitioningColumns(partialStep, groupId, session, statistics);
        if (partitioningColumns.isEmpty()) {
            return Optional.empty();
        }
        List<Integer> partitionedSets = IntStream.range(0, groupId.getGroupingSets().size())
                .filter(set -> inputColumns(groupId, set).containsAll(partitioningColumns.get()))
                .boxed()
                .collect(toImmutableList());
        List<Integer> otherSets = IntStream.range(0, groupId.getGroupingSets().size())
                .filter(set -> !partitionedSets.contains(set))
                .boxed()
                .collect(toImmutableList());
        // A single task computes an aggregation without any columns
        if (partitionedSets.isEmpty() ||
                otherSets.stream().allMatch(set -> groupId.getGroupingSets().get(set).isEmpty()) ||
                mayHaveManyNulls(groupId.getSource(), partitioningColumns.get()) ||
                !hasGroupForMostRows(groupId, partitionedSets) ||
                !isCheapToRepeat(groupId.getSource())) {
            return Optional.empty();
        }

        PlanNode input = groupId.getSource();
        OptionalInt partitionCount = exchange.getPartitioningScheme().getPartitionCount();
        ExchangeNode partitionedInput = exchangeBy(partitioningColumns.get(), input, partitionCount);
        AggregationNode partitionedGroups = withGroupingSets(finalStep, groupId, partitionedSets, withGroupingSets(partialStep, groupId, partitionedSets, withGroupingSets(groupId, partitionedSets, partitionedInput)));

        AggregationNode otherPartialStep = withGroupingSets(partialStep, groupId, otherSets, withGroupingSets(groupId, otherSets, input));
        AggregationNode otherGroups = withGroupingSets(finalStep, groupId, otherSets, exchangeBy(otherPartialStep.getGroupingKeys(), otherPartialStep, partitionCount));

        List<Symbol> outputs = finalStep.getOutputSymbols().stream()
                .filter(symbol -> !symbol.equals(groupIdSymbol))
                .collect(toImmutableList());
        NodeAndMappings partitionedCopy = copyWithOutputs(partitionedGroups, outputs);
        NodeAndMappings otherCopy = copyWithOutputs(otherGroups, outputs);
        PlanNodeSearcher.searchFrom(otherCopy.getNode())
                .where(node -> node instanceof AggregationNode aggregation && aggregation.getSource() instanceof GroupIdNode)
                .findAll()
                .forEach(aggregation -> aggregationsWithFewGroups.add(aggregation.getId()));

        ImmutableListMultimap.Builder<Symbol, Symbol> outputsToInputs = ImmutableListMultimap.builder();
        for (int i = 0; i < outputs.size(); i++) {
            outputsToInputs.putAll(outputs.get(i), partitionedCopy.getFields().get(i), otherCopy.getFields().get(i));
        }
        return Optional.of(new UnionNode(idAllocator.getNextId(), ImmutableList.of(partitionedCopy.getNode(), otherCopy.getNode()), outputsToInputs.build(), outputs));
    }

    private ExchangeNode exchangeBy(List<Symbol> columns, PlanNode source, OptionalInt partitionCount)
    {
        return partitionedExchange(
                idAllocator.getNextId(),
                REMOTE,
                source,
                new PartitioningScheme(
                        Partitioning.create(FIXED_HASH_DISTRIBUTION, columns),
                        source.getOutputSymbols(),
                        false,
                        Optional.empty(),
                        OptionalInt.empty(),
                        partitionCount));
    }

    private static boolean aggregatesGroupingColumns(AggregationNode aggregation, GroupIdNode groupId)
    {
        return aggregation.getAggregations().values().stream()
                .map(SymbolsExtractor::extractUnique)
                .anyMatch(symbols -> !groupId.getAggregationArguments().containsAll(symbols));
    }

    private static Set<Symbol> inputColumns(GroupIdNode groupId, int set)
    {
        return groupId.getGroupingSets().get(set).stream()
                .map(groupId.getGroupingColumns()::get)
                .collect(toImmutableSet());
    }

    private boolean mayHaveManyNulls(PlanNode input, List<Symbol> columns)
    {
        // The estimate for an aggregation has a single group without a value, but there can be one for each value of another column
        PlanNode rows = input instanceof AggregationNode aggregation && aggregation.getStep().isOutputPartial() ? aggregation.getSource() : input;
        PlanNodeStatsEstimate estimate = statistics.getStats(rows);
        return columns.stream()
                .noneMatch(column -> estimate.getSymbolStatistics(column).getNullsFraction() <= MAX_NULLS_FRACTION);
    }

    /**
     * Whether an aggregation by one of the grouping sets returns nearly as many rows as it gets.
     */
    private boolean hasGroupForMostRows(GroupIdNode groupId, List<Integer> sets)
    {
        double rows = statistics.getStats(groupId.getSource()).getOutputRowCount();
        return sets.stream()
                .map(set -> singleAggregation(idAllocator.getNextId(), groupId.getSource(), ImmutableMap.of(), singleGroupingSet(inputColumns(groupId, set))))
                .anyMatch(groups -> statistics.getStats(groups).getOutputRowCount() > rows / 2);
    }

    /**
     * Whether another plan could compute the same rows again, with less work than it takes to exchange them.
     */
    private boolean isCheapToRepeat(PlanNode input)
    {
        double rows = statistics.getStats(input).getOutputRowCount();
        return PlanNodeSearcher.searchFrom(input).findAll().stream()
                .allMatch(node -> switch (node) {
                    case TableScanNode scan -> statistics.getStats(scan).getOutputRowCount() <= rows * MAX_SCANNED_ROWS_PER_INPUT_ROW &&
                            plannerContext.getMetadata().allowSplittingReadIntoMultipleSubQueries(session, scan.getTable());
                    case FilterNode filter -> isDeterministic(filter.getPredicate());
                    case ProjectNode project -> project.getAssignments().expressions().stream().allMatch(DeterminismEvaluator::isDeterministic);
                    case JoinNode join -> join.getFilter().map(DeterminismEvaluator::isDeterministic).orElse(true);
                    case AggregationNode aggregation -> aggregation.getStep().isOutputPartial() &&
                            aggregation.getAggregations().values().stream()
                                    .flatMap(function -> function.getArguments().stream())
                                    .allMatch(DeterminismEvaluator::isDeterministic);
                    case ExchangeNode exchange -> exchange.getType() == REPLICATE && !exchange.isSharedRead();
                    default -> false;
                });
    }

    private GroupIdNode withGroupingSets(GroupIdNode groupId, List<Integer> sets, PlanNode source)
    {
        List<List<Symbol>> groupingSets = sets.stream()
                .map(groupId.getGroupingSets()::get)
                .collect(toImmutableList());
        Set<Symbol> columns = groupingColumns(groupId, sets);
        return new GroupIdNode(
                idAllocator.getNextId(),
                source,
                groupingSets,
                Maps.filterKeys(groupId.getGroupingColumns(), columns::contains),
                groupId.getAggregationArguments(),
                groupId.getGroupIdSymbol());
    }

    private static AggregationNode withGroupingSets(AggregationNode aggregation, GroupIdNode groupId, List<Integer> sets, PlanNode source)
    {
        Set<Symbol> columns = groupingColumns(groupId, sets);
        List<Symbol> groupingKeys = aggregation.getGroupingKeys().stream()
                .filter(key -> columns.contains(key) || key.equals(groupId.getGroupIdSymbol()))
                .collect(toImmutableList());
        Set<Integer> globalGroupingSets = IntStream.range(0, sets.size())
                .filter(set -> aggregation.getGlobalGroupingSets().contains(sets.get(set)))
                .boxed()
                .collect(toImmutableSet());
        return AggregationNode.builderFrom(aggregation)
                .setSource(source)
                .setGroupingSets(groupingSets(groupingKeys, sets.size(), globalGroupingSets))
                .build();
    }

    private static Set<Symbol> groupingColumns(GroupIdNode groupId, List<Integer> sets)
    {
        return sets.stream()
                .flatMap(set -> groupId.getGroupingSets().get(set).stream())
                .collect(toImmutableSet());
    }

    /**
     * Copies a plan, with a null for each of the outputs that it does not have.
     */
    private NodeAndMappings copyWithOutputs(PlanNode plan, List<Symbol> outputs)
    {
        List<Symbol> missing = outputs.stream()
                .filter(symbol -> !plan.getOutputSymbols().contains(symbol))
                .collect(toImmutableList());
        PlanNode result = plan;
        if (!missing.isEmpty()) {
            Assignments.Builder assignments = Assignments.builder()
                    .putIdentities(outputs.stream().filter(symbol -> !missing.contains(symbol)).collect(toImmutableList()));
            missing.forEach(symbol -> assignments.put(symbol, new Constant(symbol.type(), null)));
            result = new ProjectNode(idAllocator.getNextId(), plan, assignments.build());
        }
        return reallocateSymbols(copyWithNewIds(result, idAllocator), outputs, symbolAllocator);
    }
}
