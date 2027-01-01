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
package io.trino.sql.planner.v2;

import com.google.common.collect.Lists;
import io.trino.Session;
import io.trino.connector.CatalogHandle;
import io.trino.sql.PlannerContext;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.Partitioning.ArgumentBinding;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.ExplainAnalyzeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MergeWriterNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.SpatialJoinNode;
import io.trino.sql.planner.plan.StatisticsWriterNode;
import io.trino.sql.planner.plan.TableExecuteNode;
import io.trino.sql.planner.plan.TableFinishNode;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.sql.planner.plan.TableWriterNode.WriterTarget;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.v2.cascades.MemoBuilder;
import io.trino.sql.planner.v2.cascades.cost.CascadesCostModel;
import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.sql.planner.v2.cascades.join.JoinIslandCollector;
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
import io.trino.sql.planner.v2.cascades.operator.LogicalOutput.Consumer;
import io.trino.sql.planner.v2.cascades.operator.LogicalProject;
import io.trino.sql.planner.v2.cascades.operator.LogicalSecurityBarrier;
import io.trino.sql.planner.v2.cascades.operator.LogicalSpatialJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalTableScan;
import io.trino.sql.planner.v2.cascades.operator.LogicalTableWriter;
import io.trino.sql.planner.v2.cascades.operator.LogicalTopN;
import io.trino.sql.planner.v2.cascades.operator.LogicalTopNRanking;
import io.trino.sql.planner.v2.cascades.operator.LogicalUnion;
import io.trino.sql.planner.v2.cascades.operator.LogicalValues;
import io.trino.sql.planner.v2.cascades.operator.OpaqueNodes;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Hash;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Sorted;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Unordered;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.List;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.isScaleWriters;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.optimizations.WriterPartitioning.writerExchangePartitioning;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.v2.analysis.SecurityBarriers.isSecurityBarrier;
import static io.trino.sql.planner.v2.cascades.operator.LogicalOpaque.Trait.KEEPS_ORDER;
import static java.util.Objects.requireNonNull;

/**
 * Adds a plan to the memo.
 */
public final class PlanIngester
{
    private final MemoBuilder memo;
    private final PlannerContext plannerContext;
    private final Session session;
    private final CascadesSettings settings;
    private final CascadesCostModel costModel;
    private final SymbolAllocator symbolAllocator;
    private final PlanNodeIdAllocator idAllocator;
    private final BooleanSupplier timeout;

    /**
     * @param timeout returns whether to stop looking for more join orders
     */
    public PlanIngester(MemoBuilder memo, PlannerContext plannerContext, Session session, CascadesSettings settings, CascadesCostModel costModel, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator, BooleanSupplier timeout)
    {
        this.memo = requireNonNull(memo, "memo is null");
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.session = requireNonNull(session, "session is null");
        this.settings = requireNonNull(settings, "settings is null");
        this.costModel = requireNonNull(costModel, "costModel is null");
        this.symbolAllocator = requireNonNull(symbolAllocator, "symbolAllocator is null");
        this.idAllocator = requireNonNull(idAllocator, "idAllocator is null");
        this.timeout = requireNonNull(timeout, "timeout is null");
    }

    /**
     * Returns the group for the root of a plan. The plan must be normalized, and define every symbol only once.
     */
    public int ingest(PlanNode plan)
    {
        return ingestNode(plan).group();
    }

    /**
     * A sort does not become an operator. Its order is passed up to the node that depends on it. When
     * there is none, such as for a sort below an aggregation, the sort has no effect and disappears.
     */
    private record OrderedGroup(int group, OrderingSpec ordering)
    {
        private OrderedGroup
        {
            requireNonNull(ordering, "ordering is null");
        }
    }

    private OrderedGroup ingestNode(PlanNode node)
    {
        if (settings.reorderJoins() && JoinIslandCollector.countRelations(node) > 1) {
            return unordered(ingestJoinIsland(node));
        }
        return switch (node) {
            case TableScanNode scan -> unordered(memo.group(new LogicalTableScan(scan)));
            case ValuesNode values -> unordered(memo.group(new LogicalValues(values)));
            case FilterNode filter when isSecurityBarrier(filter) -> ingestKeepingOrder(new LogicalSecurityBarrier(filter.getPredicate()), filter.getSource());
            case FilterNode filter -> ingestKeepingOrder(new LogicalFilter(filter.getPredicate()), filter.getSource());
            case ProjectNode project -> ingestKeepingOrder(new LogicalProject(project.getAssignments()), project.getSource());
            case JoinNode join -> unordered(memo.group(toLogicalJoin(join), ingest(join.getLeft()), ingest(join.getRight())));
            case SemiJoinNode semiJoin -> unordered(memo.group(LogicalMarkIn.from(semiJoin, memo.symbols()), ingest(semiJoin.getSource()), ingest(semiJoin.getFilteringSource())));
            case SpatialJoinNode spatialJoin -> unordered(memo.group(LogicalSpatialJoin.from(spatialJoin, memo.symbols()), ingest(spatialJoin.getLeft()), ingest(spatialJoin.getRight())));
            case AggregationNode aggregation -> unordered(memo.group(toLogicalAggregation(aggregation), ingest(aggregation.getSource())));
            case SortNode sort -> new OrderedGroup(ingest(sort.getSource()), OrderingSpec.from(sort.getOrderingScheme(), memo.symbols()));
            case TopNNode topN -> {
                Sorted ordering = OrderingSpec.from(topN.getOrderingScheme(), memo.symbols());
                yield new OrderedGroup(memo.group(new LogicalTopN(topN.getCount(), ordering, topN.getStep()), ingest(topN.getSource())), ordering);
            }
            case LimitNode limit -> {
                checkState(!limit.isWithTies(), "Ties of a limit must be planned as a ranking");
                checkState(!limit.requiresPreSortedInputs(), "Only the finalizer uses the order of the input of a limit");
                OrderedGroup input = ingestNode(limit.getSource());
                LogicalLimit operator = new LogicalLimit(limit.getCount(), limit.isPartial(), input.ordering());
                yield new OrderedGroup(memo.group(operator, input.group()), input.ordering());
            }
            case GroupIdNode groupId -> unordered(memo.group(LogicalGroupId.from(groupId), ingest(groupId.getSource())));
            case TopNRankingNode ranking -> {
                int input = ingest(ranking.getSource());
                yield unordered(memo.group(LogicalTopNRanking.from(ranking, memo.symbols()), input));
            }
            case DistinctLimitNode limit -> {
                int input = ingest(limit.getSource());
                yield unordered(memo.group(LogicalDistinctLimit.from(limit, memo.symbols()), input));
            }
            case UnionNode union -> unordered(memo.group(toLogicalUnion(union), union.getSources().stream().mapToInt(this::ingest).toArray()));
            case OutputNode output -> ingestOutput(output, Consumer.CLIENT, output.getSource());
            case ExplainAnalyzeNode _, TableFinishNode _, StatisticsWriterNode _ -> ingestOutput(node, Consumer.COORDINATOR, getOnlyElement(node.getSources()));
            case TableWriterNode writer -> ingestTableWriter(writer, writer.getPartitioningScheme(), writer.getTarget(), isScaleWriters(session));
            // Several writers could leave files that are smaller than the user asked for
            case TableExecuteNode execute -> ingestTableWriter(execute, execute.getPartitioningScheme(), execute.getTarget(), execute.getPartitioningScheme().isEmpty() && isScaleWriters(session));
            // The changes of a partition have to be written by a single writer
            case MergeWriterNode writer -> ingestTableWriter(writer, writer.getPartitioningScheme(), writer.getTarget(), false);
            default -> ingestOpaque(node);
        };
    }

    private static OrderedGroup unordered(int group)
    {
        return new OrderedGroup(group, new Unordered());
    }

    private OrderedGroup ingestKeepingOrder(LogicalOperator operator, PlanNode source)
    {
        OrderedGroup input = ingestNode(source);
        return new OrderedGroup(memo.group(operator, input.group()), input.ordering());
    }

    private OrderedGroup ingestOutput(PlanNode node, Consumer consumer, PlanNode source)
    {
        OrderedGroup input = ingestNode(source);
        return unordered(memo.group(new LogicalOutput(node, consumer, input.ordering()), input.group()));
    }

    private OrderedGroup ingestTableWriter(PlanNode writer, Optional<PartitioningScheme> partitioningScheme, WriterTarget target, boolean scaleWriters)
    {
        PlanNode source = getOnlyElement(writer.getSources());
        Optional<PartitioningScheme> exchange = writerExchangePartitioning(partitioningScheme, target, source.getOutputSymbols(), scaleWriters, plannerContext.getMetadata(), session);
        return unordered(memo.group(new LogicalTableWriter(writer, exchange, exchange.flatMap(this::acceptedDistribution)), ingest(source)));
    }

    /**
     * Returns the distribution of rows that are already where the exchange of a writer would send them.
     */
    private Optional<Hash> acceptedDistribution(PartitioningScheme exchange)
    {
        Partitioning partitioning = exchange.getPartitioning();
        // An exchange that scales the writers spreads a large partition over several tasks
        if (partitioning.getHandle().isScaleWriters() || partitioning.getArguments().isEmpty() || partitioning.getArguments().stream().anyMatch(ArgumentBinding::isConstant)) {
            return Optional.empty();
        }
        return Optional.of(new Hash(
                memo.symbols().ids(Lists.transform(partitioning.getArguments(), ArgumentBinding::getColumn)),
                partitioning.getHandle()));
    }

    private OrderedGroup ingestOpaque(PlanNode node)
    {
        Optional<LogicalOpaqueLeaf> leaf = OpaqueNodes.describeLeaf(node);
        if (leaf.isPresent()) {
            return unordered(memo.group(leaf.get()));
        }
        checkArgument(node.getSources().size() == 1, "Unsupported plan node: %s", node.getClass().getSimpleName());
        OrderedGroup input = ingestNode(getOnlyElement(node.getSources()));
        LogicalOpaque operator = OpaqueNodes.describe(node, input.ordering(), memo.symbols())
                .orElseThrow(() -> new IllegalArgumentException("Unsupported plan node: " + node.getClass().getSimpleName()));
        return new OrderedGroup(memo.group(operator, input.group()), operator.has(KEEPS_ORDER) ? input.ordering() : new Unordered());
    }

    private int ingestJoinIsland(PlanNode node)
    {
        return new JoinIslandCollector(memo, plannerContext, session, settings, costModel, symbolAllocator, idAllocator, timeout, this::ingest).ingest(node);
    }

    private LogicalJoin toLogicalJoin(JoinNode join)
    {
        return new LogicalJoin(
                join.getType(),
                memo.symbols().ids(Lists.transform(join.getCriteria(), EquiJoinClause::getLeft)),
                memo.symbols().ids(Lists.transform(join.getCriteria(), EquiJoinClause::getRight)),
                join.getFilter(),
                memo.symbols().set(join.getOutputSymbols()),
                join.isMaySkipOutputDuplicates());
    }

    private LogicalAggregation toLogicalAggregation(AggregationNode aggregation)
    {
        checkState(aggregation.getStep() == SINGLE, "Only the search splits an aggregation into steps");
        return new LogicalAggregation(
                aggregation.getStep(),
                memo.symbols().ids(aggregation.getGroupingKeys()),
                aggregation.getAggregations(),
                aggregation.getGroupingSetCount(),
                aggregation.getGlobalGroupingSets(),
                aggregation.getGroupIdSymbol().stream().mapToInt(memo.symbols()::id).findFirst());
    }

    private LogicalUnion toLogicalUnion(UnionNode union)
    {
        List<IntImmutableList> inputs = IntStream.range(0, union.getSources().size())
                .mapToObj(i -> memo.symbols().ids(union.sourceOutputLayout(i)))
                .collect(toImmutableList());
        boolean singleCatalog = searchFrom(union)
                .findAll().stream()
                .map(PlanIngester::sourceCatalog)
                .flatMap(Optional::stream)
                .distinct()
                .count() == 1;
        return new LogicalUnion(memo.symbols().ids(union.getOutputSymbols()), inputs, singleCatalog);
    }

    /**
     * Returns the catalog that a node reads splits from.
     */
    private static Optional<CatalogHandle> sourceCatalog(PlanNode node)
    {
        return switch (node) {
            case TableScanNode scan -> Optional.of(scan.getTable().catalogHandle());
            case TableFunctionProcessorNode function when function.getSource().isEmpty() -> Optional.of(function.getHandle().catalogHandle());
            default -> Optional.empty();
        };
    }
}
