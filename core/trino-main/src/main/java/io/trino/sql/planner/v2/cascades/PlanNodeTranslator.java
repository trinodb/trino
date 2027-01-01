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
package io.trino.sql.planner.v2.cascades;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import io.trino.spi.connector.SortOrder;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteBroadcast;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteGather;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteHash;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteMerge;
import io.trino.sql.planner.v2.cascades.operator.EnforceRemoteRoundRobin;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalDistinctLimit;
import io.trino.sql.planner.v2.cascades.operator.LogicalFilter;
import io.trino.sql.planner.v2.cascades.operator.LogicalGroupId;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalLimit;
import io.trino.sql.planner.v2.cascades.operator.LogicalMarkIn;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaqueLeaf;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.operator.LogicalOutput;
import io.trino.sql.planner.v2.cascades.operator.LogicalProject;
import io.trino.sql.planner.v2.cascades.operator.LogicalSecurityBarrier;
import io.trino.sql.planner.v2.cascades.operator.LogicalSpatialJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalTableScan;
import io.trino.sql.planner.v2.cascades.operator.LogicalTableWriter;
import io.trino.sql.planner.v2.cascades.operator.LogicalTopN;
import io.trino.sql.planner.v2.cascades.operator.LogicalTopNRanking;
import io.trino.sql.planner.v2.cascades.operator.LogicalUnion;
import io.trino.sql.planner.v2.cascades.operator.LogicalValues;
import io.trino.sql.planner.v2.cascades.operator.PhysicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.PhysicalDistinctLimit;
import io.trino.sql.planner.v2.cascades.operator.PhysicalExchangeTableWriter;
import io.trino.sql.planner.v2.cascades.operator.PhysicalExchangeUnion;
import io.trino.sql.planner.v2.cascades.operator.PhysicalFilter;
import io.trino.sql.planner.v2.cascades.operator.PhysicalGroupId;
import io.trino.sql.planner.v2.cascades.operator.PhysicalHashJoin;
import io.trino.sql.planner.v2.cascades.operator.PhysicalLimit;
import io.trino.sql.planner.v2.cascades.operator.PhysicalMarkIn;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOpaque;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOpaqueLeaf;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOutput;
import io.trino.sql.planner.v2.cascades.operator.PhysicalProject;
import io.trino.sql.planner.v2.cascades.operator.PhysicalSecurityBarrier;
import io.trino.sql.planner.v2.cascades.operator.PhysicalSort;
import io.trino.sql.planner.v2.cascades.operator.PhysicalSpatialJoin;
import io.trino.sql.planner.v2.cascades.operator.PhysicalTableScan;
import io.trino.sql.planner.v2.cascades.operator.PhysicalTableWriter;
import io.trino.sql.planner.v2.cascades.operator.PhysicalTopN;
import io.trino.sql.planner.v2.cascades.operator.PhysicalTopNRanking;
import io.trino.sql.planner.v2.cascades.operator.PhysicalUnion;
import io.trino.sql.planner.v2.cascades.operator.PhysicalValues;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Any;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Broadcast;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Colocated;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Hash;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.HashWithReplicatedNulls;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Scattered;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Single;
import io.trino.sql.planner.v2.cascades.property.GroupProperties;
import io.trino.sql.planner.v2.cascades.property.InputGoals;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.SortKey;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Sorted;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.plan.AggregationNode.groupingSets;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.gatheringExchange;
import static io.trino.sql.planner.plan.ExchangeNode.mergingExchange;
import static io.trino.sql.planner.plan.ExchangeNode.partitionedExchange;
import static io.trino.sql.planner.plan.ExchangeNode.replicatedExchange;
import static io.trino.sql.planner.plan.ExchangeNode.roundRobinExchange;
import static java.util.Objects.requireNonNull;

/**
 * Turns operators into plan nodes.
 */
public final class PlanNodeTranslator
{
    private final SymbolTable symbols;
    private final Supplier<PlanNodeId> nextId;

    /**
     * @param nextId supplies ids for new plan nodes
     */
    public PlanNodeTranslator(SymbolTable symbols, Supplier<PlanNodeId> nextId)
    {
        this.symbols = requireNonNull(symbols, "symbols is null");
        this.nextId = requireNonNull(nextId, "nextId is null");
    }

    /**
     * Returns the plan node for a logical operator, without any decision on how to run it. This is
     * used to estimate statistics.
     */
    PlanNode toPlanNode(LogicalOperator operator, List<PlanNode> inputs)
    {
        return switch (operator) {
            case LogicalTableScan(TableScanNode node) -> node;
            case LogicalValues(ValuesNode node) -> node;
            case LogicalFilter(Expression predicate) -> new FilterNode(nextId.get(), getOnlyElement(inputs), predicate);
            case LogicalSecurityBarrier(Expression marker) -> new FilterNode(nextId.get(), getOnlyElement(inputs), marker);
            case LogicalProject(Assignments assignments) -> new ProjectNode(nextId.get(), getOnlyElement(inputs), assignments);
            case LogicalJoin join -> toJoinNode(join, Optional.empty(), inputs.get(0), inputs.get(1));
            case LogicalMarkIn markIn -> toSemiJoinNode(markIn, Optional.empty(), inputs.get(0), inputs.get(1));
            case LogicalSpatialJoin join -> join.node().replaceChildren(inputs);
            case LogicalAggregation aggregation -> toAggregationNode(aggregation, getOnlyElement(inputs));
            case LogicalTopN(long count, Sorted ordering, TopNNode.Step step) -> new TopNNode(nextId.get(), getOnlyElement(inputs), count, toOrderingScheme(ordering, symbols::symbol), step);
            case LogicalLimit(long count, boolean partial, _) -> new LimitNode(nextId.get(), getOnlyElement(inputs), count, Optional.empty(), partial, ImmutableList.of());
            case LogicalUnion union -> toUnionNode(union, inputs);
            case LogicalGroupId(List<List<Symbol>> groupingSets, Map<Symbol, Symbol> groupingColumns, List<Symbol> aggregationArguments, Symbol groupId) -> new GroupIdNode(nextId.get(), getOnlyElement(inputs), groupingSets, groupingColumns, aggregationArguments, groupId);
            case LogicalTopNRanking ranking -> toTopNRankingNode(ranking, getOnlyElement(inputs));
            case LogicalDistinctLimit(long count, IntImmutableList distinctSymbols, boolean partial) -> new DistinctLimitNode(nextId.get(), getOnlyElement(inputs), count, partial, symbols.symbols(distinctSymbols));
            case LogicalOutput output -> output.node().replaceChildren(inputs);
            case LogicalTableWriter writer -> writer.node().replaceChildren(inputs);
            case LogicalOpaqueLeaf leaf -> leaf.node();
            case LogicalOpaque opaque -> opaque.node().replaceChildren(inputs);
        };
    }

    /**
     * Returns the plan node for a physical operator.
     *
     * @param inputGoals the way to run the operator
     * @param output the properties of the group the operator belongs to
     */
    PlanNode toPlanNode(PhysicalOperator operator, InputGoals inputGoals, GroupProperties output, List<PlanNode> inputs)
    {
        return switch (operator) {
            case PhysicalTableScan(TableScanNode node, _) -> node;
            case PhysicalValues(LogicalValues values) -> toPlanNode(values, inputs);
            case PhysicalFilter(LogicalFilter filter) -> toPlanNode(filter, inputs);
            case PhysicalSecurityBarrier(LogicalSecurityBarrier barrier) -> toPlanNode(barrier, inputs);
            case PhysicalProject(LogicalProject project) -> toPlanNode(project, inputs);
            case PhysicalAggregation(LogicalAggregation aggregation) -> toPlanNode(aggregation, inputs);
            case PhysicalTopN(LogicalTopN topN) -> toPlanNode(topN, inputs);
            case PhysicalLimit(LogicalLimit limit) -> toPlanNode(limit, inputs);
            case PhysicalUnion(LogicalUnion union) -> toPlanNode(union, inputs);
            case PhysicalGroupId(LogicalGroupId groupId) -> toPlanNode(groupId, inputs);
            case PhysicalTopNRanking(LogicalTopNRanking ranking) -> toPlanNode(ranking, inputs);
            case PhysicalDistinctLimit(LogicalDistinctLimit limit) -> toPlanNode(limit, inputs);
            case PhysicalOpaque(LogicalOpaque opaque) -> toPlanNode(opaque, inputs);
            case PhysicalOpaqueLeaf(LogicalOpaqueLeaf leaf) -> toPlanNode(leaf, inputs);
            case PhysicalTableWriter(LogicalTableWriter writer) -> toPlanNode(writer, inputs);
            case PhysicalExchangeTableWriter(LogicalTableWriter writer) -> toPlanNode(writer, ImmutableList.of(partitionedExchange(nextId.get(), REMOTE, getOnlyElement(inputs), writer.exchange().orElseThrow())));
            case PhysicalOutput(LogicalOutput logicalOutput) -> switch (logicalOutput.consumer()) {
                case CLIENT -> toPlanNode(logicalOutput, inputs);
                case COORDINATOR -> toPlanNode(logicalOutput, ImmutableList.of(gatheringExchange(nextId.get(), REMOTE, getOnlyElement(inputs))));
            };
            case PhysicalHashJoin(LogicalJoin join) -> toJoinNode(join, Optional.of(joinDistributionType(join, inputGoals)), inputs.get(0), inputs.get(1));
            case PhysicalMarkIn(LogicalMarkIn markIn) -> toSemiJoinNode(markIn, Optional.of(semiJoinDistributionType(inputGoals)), inputs.get(0), inputs.get(1));
            case PhysicalSpatialJoin(LogicalSpatialJoin join) -> toPlanNode(join, inputs);
            case PhysicalExchangeUnion(LogicalUnion union) -> new ExchangeNode(
                    nextId.get(),
                    ExchangeNode.Type.REPARTITION,
                    REMOTE,
                    new PartitioningScheme(Partitioning.create(FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of()), symbols.symbols(union.output())),
                    inputs,
                    inputSymbols(union),
                    Optional.empty());
            case PhysicalSort(Sorted ordering) -> {
                boolean partial = !inputGoals.distribution(0).isSingleTask();
                yield new SortNode(nextId.get(), getOnlyElement(inputs), toOrderingScheme(ordering, key -> outputSymbol(key, output)), partial);
            }
            case EnforceRemoteGather _ -> gatheringExchange(nextId.get(), REMOTE, getOnlyElement(inputs));
            case EnforceRemoteMerge(Sorted ordering) -> mergingExchange(nextId.get(), REMOTE, getOnlyElement(inputs), toOrderingScheme(ordering, key -> outputSymbol(key, output)));
            case EnforceRemoteHash(IntImmutableList keys, PartitioningHandle function, boolean replicateNulls) -> partitionedExchange(
                    nextId.get(),
                    REMOTE,
                    getOnlyElement(inputs),
                    new PartitioningScheme(
                            Partitioning.create(function, outputSymbols(keys, output)),
                            getOnlyElement(inputs).getOutputSymbols(),
                            replicateNulls,
                            Optional.empty(),
                            OptionalInt.empty(),
                            OptionalInt.empty()));
            case EnforceRemoteBroadcast _ -> replicatedExchange(nextId.get(), REMOTE, getOnlyElement(inputs));
            case EnforceRemoteRoundRobin _ -> roundRobinExchange(nextId.get(), REMOTE, getOnlyElement(inputs));
        };
    }

    private JoinNode toJoinNode(LogicalJoin join, Optional<JoinNode.DistributionType> distributionType, PlanNode left, PlanNode right)
    {
        List<EquiJoinClause> criteria = IntStream.range(0, join.leftKeys().size())
                .mapToObj(i -> new EquiJoinClause(symbols.symbol(join.leftKeys().getInt(i)), symbols.symbol(join.rightKeys().getInt(i))))
                .collect(toImmutableList());
        return new JoinNode(
                nextId.get(),
                join.type(),
                left,
                right,
                criteria,
                neededSymbols(left, join.outputSymbols()),
                neededSymbols(right, join.outputSymbols()),
                join.maySkipOutputDuplicates(),
                join.filter(),
                distributionType,
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
    }

    private List<Symbol> neededSymbols(PlanNode input, SymbolSet needed)
    {
        return input.getOutputSymbols().stream()
                .filter(symbol -> needed.contains(symbols.id(symbol)))
                .collect(toImmutableList());
    }

    private static JoinNode.DistributionType joinDistributionType(LogicalJoin join, InputGoals inputGoals)
    {
        return switch (join.type()) {
            // A join on a single task has all build rows, just like one with a replicated build side
            case INNER, LEFT, LEFT_SEMI, LEFT_ANTI, LEFT_MARK -> isPartitioned(inputGoals) ? JoinNode.DistributionType.PARTITIONED : JoinNode.DistributionType.REPLICATED;
            case RIGHT, FULL, RIGHT_SEMI, RIGHT_ANTI, RIGHT_MARK -> JoinNode.DistributionType.PARTITIONED;
        };
    }

    private static SemiJoinNode.DistributionType semiJoinDistributionType(InputGoals inputGoals)
    {
        return isPartitioned(inputGoals) ? SemiJoinNode.DistributionType.PARTITIONED : SemiJoinNode.DistributionType.REPLICATED;
    }

    private static boolean isPartitioned(InputGoals inputGoals)
    {
        return switch (inputGoals.distribution(1)) {
            case Hash _, Colocated _, HashWithReplicatedNulls _ -> true;
            case Any _, Single _, Scattered _, Broadcast _ -> false;
        };
    }

    private SemiJoinNode toSemiJoinNode(LogicalMarkIn markIn, Optional<SemiJoinNode.DistributionType> distributionType, PlanNode source, PlanNode filteringSource)
    {
        return new SemiJoinNode(
                nextId.get(),
                source,
                filteringSource,
                symbols.symbol(markIn.sourceKey()),
                symbols.symbol(markIn.filteringSourceKey()),
                symbols.symbol(markIn.match()),
                distributionType,
                Optional.empty());
    }

    private AggregationNode toAggregationNode(LogicalAggregation aggregation, PlanNode input)
    {
        AggregationNode node = new AggregationNode(
                nextId.get(),
                input,
                aggregation.aggregations(),
                groupingSets(symbols.symbols(aggregation.groupingKeys()), aggregation.groupingSetCount(), aggregation.globalGroupingSets()),
                ImmutableList.of(),
                aggregation.step(),
                aggregation.groupId().stream().mapToObj(symbols::symbol).findFirst());
        // A partial step is there to reduce the rows of the exchange above it
        return AggregationNode.builderFrom(node)
                .setIsInputReducingAggregation(aggregation.step().isOutputPartial())
                .build();
    }

    private TopNRankingNode toTopNRankingNode(LogicalTopNRanking ranking, PlanNode input)
    {
        return new TopNRankingNode(
                nextId.get(),
                input,
                new DataOrganizationSpecification(symbols.symbols(ranking.partitionBy()), Optional.of(toOrderingScheme(ranking.ordering(), symbols::symbol))),
                ranking.rankingType(),
                symbols.symbol(ranking.ranking()),
                ranking.maxRanking(),
                ranking.partial());
    }

    private UnionNode toUnionNode(LogicalUnion union, List<PlanNode> inputs)
    {
        List<Symbol> outputSymbols = symbols.symbols(union.output());
        ImmutableListMultimap.Builder<Symbol, Symbol> outputToInputs = ImmutableListMultimap.builder();
        for (List<Symbol> inputSymbols : inputSymbols(union)) {
            for (int i = 0; i < outputSymbols.size(); i++) {
                outputToInputs.put(outputSymbols.get(i), inputSymbols.get(i));
            }
        }
        return new UnionNode(nextId.get(), inputs, outputToInputs.build(), outputSymbols);
    }

    private List<List<Symbol>> inputSymbols(LogicalUnion union)
    {
        return union.inputSymbols().stream()
                .map(symbols::symbols)
                .collect(toImmutableList());
    }

    private static OrderingScheme toOrderingScheme(Sorted ordering, IntFunction<Symbol> toSymbol)
    {
        ImmutableList.Builder<Symbol> orderBy = ImmutableList.builder();
        // Two keys can turn out to be the same symbol, and then only the first one matters
        ImmutableMap.Builder<Symbol, SortOrder> orderings = ImmutableMap.builder();
        Set<Symbol> seen = new HashSet<>();
        for (SortKey key : ordering.keys()) {
            Symbol symbol = toSymbol.apply(key.symbol());
            if (seen.add(symbol)) {
                orderBy.add(symbol);
                orderings.put(symbol, key.order());
            }
        }
        return new OrderingScheme(orderBy.build(), orderings.buildOrThrow());
    }

    private List<Symbol> outputSymbols(IntImmutableList ids, GroupProperties output)
    {
        return ids.intStream()
                .mapToObj(id -> outputSymbol(id, output))
                .collect(toImmutableList());
    }

    /**
     * Returns the output symbol that holds the value of the given one. Properties refer to one
     * arbitrary symbol out of several equal ones, which may not be the symbol the plan still has.
     */
    private Symbol outputSymbol(int id, GroupProperties output)
    {
        int outputSymbol = output.outputSymbolFor(id);
        checkState(outputSymbol >= 0, "%s is not an output of the plan", symbols.symbol(id));
        return symbols.symbol(outputSymbol);
    }
}
