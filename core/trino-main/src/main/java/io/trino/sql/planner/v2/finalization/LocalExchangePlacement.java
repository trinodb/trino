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
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.cost.StatsProvider;
import io.trino.spi.connector.WriterScalingOptions;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.AggregationSteps;
import io.trino.sql.planner.GroupIdInputPartitioning;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.SystemPartitioningHandle;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.DynamicFilterSourceNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.ExplainAnalyzeNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.MergeWriterNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PatternRecognitionNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SimpleTableExecuteNode;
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
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getJoinPartitionedBuildMinRowCount;
import static io.trino.SystemSessionProperties.getTaskConcurrency;
import static io.trino.SystemSessionProperties.getTaskMaxWriterCount;
import static io.trino.SystemSessionProperties.getTaskMinWriterCount;
import static io.trino.SystemSessionProperties.isDistributedSortEnabled;
import static io.trino.SystemSessionProperties.isEnableIntermediateAggregations;
import static io.trino.SystemSessionProperties.isSpillEnabled;
import static io.trino.SystemSessionProperties.isTaskScaleWritersEnabled;
import static io.trino.SystemSessionProperties.preferPartialAggregation;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.gatheringExchange;
import static io.trino.sql.planner.plan.ExchangeNode.mergingExchange;
import static io.trino.sql.planner.plan.ExchangeNode.partitionedExchange;
import static io.trino.sql.planner.plan.ExchangeNode.roundRobinExchange;
import static io.trino.sql.planner.plan.TopNNode.Step.PARTIAL;
import static io.trino.sql.planner.v2.finalization.StreamRequirement.any;
import static io.trino.sql.planner.v2.finalization.StreamRequirement.fixedStreams;
import static io.trino.sql.planner.v2.finalization.StreamRequirement.parallelStreams;
import static io.trino.sql.planner.v2.finalization.StreamRequirement.singleStream;
import static io.trino.sql.planner.v2.finalization.StreamRequirement.streamsHashedBy;
import static io.trino.sql.planner.v2.finalization.StreamRequirement.streamsPartitionedOn;
import static io.trino.sql.planner.v2.finalization.Streams.Kind.FIXED;
import static java.lang.Double.NaN;
import static java.util.Objects.requireNonNull;

/**
 * Adds local exchanges, which spread the rows of a task over its drivers.
 * <p>
 * One walk over the plan returns each operator with the streams it produces. If its consumer cannot use these streams,
 * it gets an exchange on top. The walk goes down with what the consumer prefers, so that an operator that
 * needs an exchange itself can choose one that its consumer can use as well.
 */
final class LocalExchangePlacement
{
    private final PlannerContext plannerContext;
    private final Session session;
    private final SymbolAllocator symbolAllocator;
    private final PlanNodeIdAllocator idAllocator;
    private final StatsProvider statistics;
    private final GroupIdInputPartitioning groupIdInputPartitioning;
    private final Set<PlanNodeId> aggregationsWithFewGroups;
    private final IntermediateAggregations intermediateAggregations;
    private final StreamDeriver streamDeriver;
    private final boolean parallel;

    /**
     * @param aggregationsWithFewGroups partial aggregations that have few groups even if their input is not partitioned
     */
    LocalExchangePlacement(
            PlannerContext plannerContext,
            Session session,
            SymbolAllocator symbolAllocator,
            PlanNodeIdAllocator idAllocator,
            StatsProvider statistics,
            GroupIdInputPartitioning groupIdInputPartitioning,
            Set<PlanNodeId> aggregationsWithFewGroups)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.session = requireNonNull(session, "session is null");
        this.symbolAllocator = requireNonNull(symbolAllocator, "symbolAllocator is null");
        this.idAllocator = requireNonNull(idAllocator, "idAllocator is null");
        this.statistics = requireNonNull(statistics, "statistics is null");
        this.groupIdInputPartitioning = requireNonNull(groupIdInputPartitioning, "groupIdInputPartitioning is null");
        this.aggregationsWithFewGroups = ImmutableSet.copyOf(aggregationsWithFewGroups);
        this.streamDeriver = new StreamDeriver(plannerContext, session);
        this.parallel = getTaskConcurrency(session) > 1;
        this.intermediateAggregations = new IntermediateAggregations(idAllocator, parallel);
    }

    PlanNode place(PlanNode plan)
    {
        return place(plan, any()).plan();
    }

    /**
     * A plan with its local exchanges.
     */
    private record Placed(PlanNode plan, Streams streams)
    {
        private Placed
        {
            requireNonNull(plan, "plan is null");
            requireNonNull(streams, "streams is null");
        }
    }

    /**
     * @param preferred the streams that the consumer can use without an exchange. The result can have other streams.
     */
    private Placed place(PlanNode node, StreamRequirement preferred)
    {
        return switch (node) {
            case OutputNode _ -> placeInputs(node, any().withOrderSensitivity(), any().withOrderSensitivity());
            // The query has the same plan as without EXPLAIN ANALYZE, which includes the order of the rows
            case ExplainAnalyzeNode _ -> placeInputs(node, singleStream().withOrderSensitivity(), singleStream().withOrderSensitivity());
            case ProjectNode project when isFree(project) -> placeFreeProject(project, preferred);

            // Operators that need all rows in a single stream. Below them, any other streams are fine.
            case SortNode sort when isDistributedSortEnabled(session) -> placeDistributedSort(sort);
            case SortNode _, StatisticsWriterNode _, TableFinishNode _, EnforceSingleRowNode _ -> placeInputs(node, singleStream(), parallelIfEnabled());
            case TopNNode topN when topN.getStep() != PARTIAL -> placeInputs(node, singleStream(), parallelIfEnabled());
            case LimitNode limit -> placeLimit(limit, preferred);
            case DistinctLimitNode distinctLimit when !distinctLimit.isPartial() -> placeInputs(node, singleStream(), parallelIfEnabled());
            case SimpleTableExecuteNode _ -> placeInputs(node, singleStream(), singleStream());

            // Operators that need the rows of a group in the same stream
            case AggregationNode aggregation when !aggregation.getStep().isOutputPartial() -> placeAggregation(aggregation, preferred);
            // The groups are exchanged above, where they are few. The keys of the consumer can be skewed, so do not partition the rows by them.
            case AggregationNode _ -> placeInputs(node, parallelIfEnabled(preferred.onlyOrder()), parallelIfEnabled(preferred.onlyOrder()));
            case WindowNode window -> placeWindow(window, preferred);
            case PatternRecognitionNode patternRecognition -> placePatternRecognition(patternRecognition, preferred);
            case TableFunctionProcessorNode function -> placeTableFunction(function, preferred);
            case MarkDistinctNode markDistinct -> placeMarkDistinct(markDistinct, preferred);
            case RowNumberNode rowNumber -> {
                StreamRequirement required;
                if (rowNumber.isOrderSensitive()) {
                    verify(rowNumber.getPartitionBy().isEmpty(), "unexpected partitioning");
                    required = singleStream().withOrderSensitivity();
                }
                else {
                    required = parallelIfEnabled(preferred).withPartitioning(rowNumber.getPartitionBy());
                }
                yield placeInputs(node, required, required);
            }
            case TopNRankingNode ranking -> {
                StreamRequirement required = parallelIfEnabled(preferred);
                if (!ranking.isPartial()) {
                    required = required.withPartitioning(ranking.getPartitionBy());
                }
                yield placeInputs(node, required, required);
            }

            // Writers
            case TableWriterNode writer -> {
                WriterScalingOptions scalingOptions = writer.getTarget().getWriterScalingOptions(plannerContext.getMetadata(), session);
                boolean scaled = isTaskScaleWritersEnabled(session) && scalingOptions.isPerTaskWriterScalingEnabled();
                yield placeWriter(writer, writer.getPartitioningScheme(), writer.getSource(), preferred, writer.getTarget(), scaled);
            }
            // Fewer writers would write files below the size that the procedure is supposed to reach
            case TableExecuteNode writer -> placeWriter(writer, writer.getPartitioningScheme(), writer.getSource(), preferred, writer.getTarget(), false);
            case MergeWriterNode writer -> placeWriter(writer, writer.getPartitioningScheme(), writer.getSource(), preferred, writer.getTarget(), false);

            // Operators with several inputs
            case ExchangeNode exchange -> placeRemoteExchange(exchange);
            case UnionNode union -> placeUnion(union, preferred);
            case JoinNode join -> placeJoin(join, preferred);
            case SemiJoinNode join -> withInputs(
                    join,
                    placeProbe(join.getSource(), preferred),
                    placeRequired(join.getFilteringSource(), singleStream(), singleStream()));
            case SpatialJoinNode join -> withInputs(
                    join,
                    placeProbe(join.getLeft(), preferred),
                    placeRequired(join.getRight(), singleStream(), singleStream()));

            // The rows go through this operator on their way to a remote exchange
            case DynamicFilterSourceNode filterSource -> withInputs(filterSource, place(filterSource.getSource(), preferred));

            // Operators that work on any rows. These include the partial steps, as a final step combines their results.
            default -> placeInputs(node, parallelIfEnabled(preferred.onlyOrder()), parallelIfEnabled(preferred));
        };
    }

    //
    // Operators that need a single stream
    //

    private static boolean isFree(ProjectNode node)
    {
        return node.getAssignments().expressions().stream()
                .allMatch(expression -> expression instanceof Reference || (expression instanceof Constant constant && constant.value() != null));
    }

    /**
     * It is not worth it to spread the rows for a projection that does nothing. An exchange that the consumer needs goes above
     * the projection, unless it is one for parallel streams. Below the projection, that one also helps its input.
     */
    private Placed placeFreeProject(ProjectNode node, StreamRequirement preferred)
    {
        if (preferred.wantsSingleStream() || preferred.partitionedOn().isPresent()) {
            return placeInputs(node, preferred.onlyOrder(), parallelIfEnabled(preferred));
        }
        return placeInputs(node, preferred, parallelIfEnabled(preferred));
    }

    private Placed placeDistributedSort(SortNode node)
    {
        Placed sort = placeInputs(node, fixedStreams(), fixedStreams());
        if (sort.streams().isSingle()) {
            return sort;
        }
        return withInputs(mergingExchange(idAllocator.getNextId(), LOCAL, sort.plan(), node.getOrderingScheme()), sort);
    }

    private Placed placeLimit(LimitNode node, StreamRequirement preferred)
    {
        checkArgument(!node.isWithTies(), "Unexpected limit with ties");
        if (!node.isPartial()) {
            return placeInputs(node, singleStream(), parallelIfEnabled());
        }
        StreamRequirement required = parallelIfEnabled(preferred.onlyOrder());
        StreamRequirement preferredInput = parallelIfEnabled(preferred);
        if (node.requiresPreSortedInputs()) {
            required = required.withOrderSensitivity();
            preferredInput = preferredInput.withOrderSensitivity();
        }
        return placeInputs(node, required, preferredInput);
    }

    //
    // Operators that need partitioned streams
    //

    private Placed placeAggregation(AggregationNode node, StreamRequirement preferred)
    {
        if (node.hasSingleNodeExecutionPreference(session, plannerContext.getMetadata())) {
            if (parallel && node.getStep() == SINGLE && preferPartialAggregation(session) && node.isDecomposable(session, plannerContext.getMetadata())) {
                // Its partial steps run in this task, so they need no intermediate steps
                return placeGlobalAggregation(node);
            }
            Placed aggregation = placeAggregationSteps(node, singleStream(), parallelIfEnabled());
            if (!isEnableIntermediateAggregations(session)) {
                return aggregation;
            }
            return new Placed(intermediateAggregations.addSteps((AggregationNode) aggregation.plan()), aggregation.streams());
        }

        List<Symbol> groupingKeys = node.getGroupingKeys();
        if (node.hasDefaultOutput() || readsDefaultOutputOfDrivers(node)) {
            // Without input, each partial step returns a default row. Only an exchange brings these rows together.
            checkState(node.isDecomposable(session, plannerContext.getMetadata()), "aggregation with default output must have a partial step");
            Placed source = placeRequired(node.getSource(), any(), parallelIfEnabled());
            AggregationNode finalStep = node;
            if (node.getStep() == SINGLE) {
                finalStep = splitSteps(node);
                source = withInputs((AggregationNode) finalStep.getSource(), source);
            }
            return withInputs(finalStep, withInputs(partitionedExchange(idAllocator.getNextId(), LOCAL, source.plan(), groupingKeys), source));
        }

        StreamRequirement required = parallelIfEnabled(preferred.constrainTo(node.getSource().getOutputSymbols()))
                .withPartitioning(groupingKeys);
        return placeAggregationSteps(node, required, required);
    }

    /**
     * All rows of a global aggregation are in one group. If they come in several streams, each driver aggregates its own
     * rows first, so that one driver does not have to read all of them.
     */
    private Placed placeGlobalAggregation(AggregationNode node)
    {
        Placed source = placeRequired(node.getSource(), any(), parallelIfEnabled());
        if (singleStream().isSatisfiedBy(source.streams())) {
            return aggregate(node, source);
        }
        AggregationNode finalStep = splitSteps(node);
        Placed states = withInputs((AggregationNode) finalStep.getSource(), source);
        return withInputs(finalStep, withRequired(states, singleStream()));
    }

    /**
     * Splits a single step aggregation into a partial step and a final step above it, which all functions must allow.
     */
    private AggregationNode splitSteps(AggregationNode node)
    {
        AggregationSteps steps = AggregationSteps.split(node.getAggregations(), plannerContext, session, symbolAllocator).withSharedStates();
        AggregationNode partialStep = AggregationNode.builderFrom(node)
                .setId(idAllocator.getNextId())
                .setAggregations(steps.partialStep())
                .setStep(AggregationNode.Step.PARTIAL)
                .setIsInputReducingAggregation(true)
                .build();
        return AggregationNode.builderFrom(node)
                .setSource(partialStep)
                .setAggregations(steps.finalStep())
                .setStep(FINAL)
                .build();
    }

    private Placed placeAggregationSteps(AggregationNode node, StreamRequirement required, StreamRequirement preferred)
    {
        if (node.getStep() != FINAL || !(node.getSource() instanceof AggregationNode partialStep) || partialStep.getStep() != AggregationNode.Step.PARTIAL) {
            return aggregate(node, placeRequired(node.getSource(), required, preferred));
        }
        Placed input = placeRequired(partialStep.getSource(), parallelIfEnabled(), parallelIfEnabled());
        Placed states = withInputs(partialStep, input);
        if (required.isSatisfiedBy(states.streams())) {
            // Without an exchange between the steps, one step does the work of both, and can use the order of the input
            return aggregate(AggregationSteps.mergeSteps(node, partialStep), input);
        }
        return aggregate(node, withRequired(states, required));
    }

    private Placed aggregate(AggregationNode node, Placed source)
    {
        List<Symbol> groupingKeys = node.getGroupingKeys();
        boolean preGrouped = source.streams().organization().isGroupedBy(groupingKeys);
        AggregationNode result = AggregationNode.builderFrom(node)
                .setSource(source.plan())
                .setPreGroupedSymbols(preGrouped ? groupingKeys : ImmutableList.of())
                .build();
        return withStreams(result, source);
    }

    // Every driver of a partial aggregation in the same stage returns a row for the empty grouping set
    private static boolean readsDefaultOutputOfDrivers(AggregationNode node)
    {
        return node.getStep() == FINAL && node.hasEmptyGroupingSet() && !readsRemoteExchange(node);
    }

    private static boolean readsRemoteExchange(AggregationNode node)
    {
        // A remote source takes the place of an exchange whose stages already run
        return node.getSource() instanceof RemoteSourceNode || (node.getSource() instanceof ExchangeNode exchange && exchange.getScope() == REMOTE);
    }

    private Placed placePartitioned(PlanNode source, List<Symbol> partitionBy, StreamRequirement preferred)
    {
        StreamRequirement required = parallelIfEnabled(preferred.constrainTo(source.getOutputSymbols())).withPartitioning(partitionBy);
        return placeRequired(source, required, required);
    }

    private Placed placeWindow(WindowNode node, StreamRequirement preferred)
    {
        Placed source = placePartitioned(node.getSource(), node.getPartitionBy(), preferred);
        OrganizedRows.Match match = source.streams().organization().match(node.getPartitionBy(), node.getOrderingScheme());
        return withStreams(
                new WindowNode(
                        node.getId(),
                        source.plan(),
                        node.getSpecification(),
                        node.getWindowFunctions(),
                        match.grouped(),
                        match.sortedPrefix()),
                source);
    }

    private Placed placePatternRecognition(PatternRecognitionNode node, StreamRequirement preferred)
    {
        Placed source = placePartitioned(node.getSource(), node.getPartitionBy(), preferred);
        OrganizedRows.Match match = source.streams().organization().match(node.getPartitionBy(), node.getOrderingScheme());
        return withStreams(
                new PatternRecognitionNode(
                        node.getId(),
                        source.plan(),
                        node.getSpecification(),
                        match.grouped(),
                        match.sortedPrefix(),
                        node.getWindowFunctions(),
                        node.getMeasures(),
                        node.getCommonBaseFrame(),
                        node.getRowsPerMatch(),
                        node.getSkipToLabels(),
                        node.getSkipToPosition(),
                        node.isInitial(),
                        node.getPattern(),
                        node.getVariableDefinitions()),
                source);
    }

    private Placed placeTableFunction(TableFunctionProcessorNode node, StreamRequirement preferred)
    {
        if (node.getSource().isEmpty()) {
            return withInputs(node);
        }
        if (node.getSpecification().isEmpty()) {
            // The function reads each row on its own
            return withInputs(node, placeRequired(node.getSource().get(), any(), any()));
        }

        List<Symbol> partitionBy = node.getSpecification().get().partitionBy();
        Optional<OrderingScheme> orderingScheme = node.getSpecification().flatMap(DataOrganizationSpecification::orderingScheme);
        Placed source;
        if (node.isPruneWhenEmpty()) {
            source = placePartitioned(node.getSource().get(), partitionBy, preferred);
        }
        else {
            // The function returns rows for an empty input, and must do this only once
            source = placeRequired(node.getSource().get(), singleStream(), singleStream());
        }
        OrganizedRows.Match match = source.streams().organization().match(partitionBy, orderingScheme);
        return withStreams(
                new TableFunctionProcessorNode(
                        node.getId(),
                        node.getName(),
                        node.getProperOutputs(),
                        Optional.of(source.plan()),
                        node.isPruneWhenEmpty(),
                        node.getPassThroughSpecifications(),
                        node.getRequiredSymbols(),
                        node.getMarkerSymbols(),
                        node.getSpecification(),
                        match.grouped(),
                        match.sortedPrefix(),
                        node.getHandle()),
                source);
    }

    private Placed placeMarkDistinct(MarkDistinctNode node, StreamRequirement preferred)
    {
        Placed source = placePartitioned(node.getSource(), node.getDistinctSymbols(), preferred);

        // Two rows that agree on some columns also agree on the columns that depend on them, for example on all columns
        // of a table if they agree on its unique id. It is cheaper not to compare those.
        Set<Symbol> dependent = source.streams().organization().functionallyDependent(node.getDistinctSymbols());
        List<Symbol> distinctSymbols = node.getDistinctSymbols().stream()
                .filter(symbol -> !dependent.contains(symbol))
                .collect(toImmutableList());
        if (distinctSymbols.isEmpty()) {
            distinctSymbols = ImmutableList.of(node.getDistinctSymbols().getFirst());
        }
        return withStreams(new MarkDistinctNode(node.getId(), source.plan(), node.getMarkerSymbol(), distinctSymbols), source);
    }

    //
    // Writers
    //

    private Placed placeWriter(
            PlanNode node,
            Optional<PartitioningScheme> partitioningScheme,
            PlanNode source,
            StreamRequirement preferred,
            WriterTarget target,
            boolean scaled)
    {
        if (partitioningScheme.isEmpty()) {
            if (scaled) {
                Placed placed = place(source, parallelIfEnabled());
                PartitioningScheme roundRobin = new PartitioningScheme(
                        Partitioning.create(SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION, ImmutableList.of()),
                        placed.plan().getOutputSymbols());
                return withInputs(node, repartition(placed, roundRobin));
            }
            if (getTaskMinWriterCount(session) == 1) {
                return placeInputs(node, singleStream(), parallelIfEnabled());
            }
            return placeInputs(node, fixedStreams(), fixedStreams());
        }

        if (getTaskMaxWriterCount(session) == 1) {
            return placeInputs(node, singleStream(), parallelIfEnabled());
        }

        PartitioningScheme scheme = partitioningScheme.get();
        Partitioning partitioning = scheme.getPartitioning();
        PartitioningHandle handle = partitioning.getHandle();
        boolean scaledPartitions = scaled && target.supportsMultipleWritersPerPartition(plannerContext.getMetadata(), session);
        if (handle.equals(FIXED_HASH_DISTRIBUTION)) {
            if (scaledPartitions) {
                return withInputs(node, repartition(place(source, parallelIfEnabled()), scheme.withPartitioningHandle(SCALED_WRITER_HASH_DISTRIBUTION)));
            }
            StreamRequirement required = streamsPartitionedOn(partitioning.getColumns());
            return placeInputs(node, required, required);
        }

        // The connector decides which writer gets a row
        verify(!(handle.getConnectorHandle() instanceof SystemPartitioningHandle), "unexpected partitioning of a table writer: %s", handle);
        verify(partitioning.getArguments().stream().noneMatch(Partitioning.ArgumentBinding::isConstant), "Table writer partitioning has constant arguments");
        if (scaledPartitions) {
            PartitioningHandle scaledHandle = new PartitioningHandle(handle.getCatalogHandle(), handle.getTransactionHandle(), handle.getConnectorHandle(), true);
            return withInputs(node, repartition(place(source, parallelIfEnabled()), scheme.withPartitioningHandle(scaledHandle)));
        }
        return withInputs(node, repartition(place(source, preferred.constrainTo(source.getOutputSymbols())), scheme));
    }

    private Placed repartition(Placed source, PartitioningScheme partitioningScheme)
    {
        return withInputs(partitionedExchange(idAllocator.getNextId(), LOCAL, source.plan(), partitioningScheme), source);
    }

    //
    // Operators with several inputs
    //

    private Placed placeRemoteExchange(ExchangeNode node)
    {
        checkArgument(node.getScope() == REMOTE, "plan already has a local exchange");
        // The rows leave the task, so the consumer cannot use the streams
        if (node.getOrderingScheme().isPresent()) {
            return placeInputs(node, any().withOrderSensitivity(), any().withOrderSensitivity());
        }
        Placed exchange = placeInputs(node, any(), parallelIfEnabled());
        if (exchange.plan().getSources().size() != 1) {
            return exchange;
        }
        PlanNode source = exchange.plan().getSources().getFirst();
        source = switch (source) {
            case TopNNode topN when node.getType() == GATHER && topN.getStep() == PARTIAL && !isLocalGather(topN.getSource()) -> combinePartialTopN(topN);
            case AggregationNode aggregation -> partitionBelowGroupId(aggregation, node);
            case ProjectNode project when project.getSource() instanceof AggregationNode aggregation -> replaceChildren(project, ImmutableList.of(partitionBelowGroupId(aggregation, node)));
            default -> source;
        };
        return new Placed(replaceChildren(exchange.plan(), ImmutableList.of(source)), exchange.streams());
    }

    private static boolean isLocalGather(PlanNode node)
    {
        return node instanceof ExchangeNode exchange && exchange.getScope() == LOCAL && exchange.getType() == GATHER;
    }

    /**
     * Each driver returns its own top rows. Before all of them go over the network to a single task, this finds the top
     * rows of the task.
     */
    private PlanNode combinePartialTopN(TopNNode topN)
    {
        TopNNode spread = new TopNNode(
                idAllocator.getNextId(),
                roundRobinExchange(idAllocator.getNextId(), LOCAL, topN),
                topN.getCount(),
                topN.getOrderingScheme(),
                PARTIAL);
        return new LimitNode(
                idAllocator.getNextId(),
                mergingExchange(idAllocator.getNextId(), LOCAL, spread, topN.getOrderingScheme()),
                topN.getCount(),
                Optional.empty(),
                true,
                topN.getOrderingScheme().orderBy());
    }

    /**
     * Exchanges the rows that a GroupId copies, if this lets the partial aggregation above it remove many more of the copies.
     *
     * @param consumer the exchange above the partial aggregation
     */
    private PlanNode partitionBelowGroupId(AggregationNode aggregation, ExchangeNode consumer)
    {
        if (!GroupIdInputPartitioning.isEnabled(session) || aggregationsWithFewGroups.contains(aggregation.getId()) || !aggregation.getStep().isOutputPartial() || !(aggregation.getSource() instanceof GroupIdNode groupId)) {
            return aggregation;
        }
        Optional<List<Symbol>> columns = groupIdInputPartitioning.choosePartitioningColumns(aggregation, groupId, session, statistics)
                // An exchange on no columns would send all rows to one driver
                .filter(symbols -> !symbols.isEmpty());
        if (columns.isEmpty() || fixedStreams().withPartitioning(columns.get()).isSatisfiedBy(deriveStreams(groupId.getSource()))) {
            return aggregation;
        }
        PlanNode source = groupId.getSource();
        ExchangeNode remoteExchange = partitionedExchange(
                idAllocator.getNextId(),
                REMOTE,
                source,
                new PartitioningScheme(
                        Partitioning.create(FIXED_HASH_DISTRIBUTION, columns.get()),
                        source.getOutputSymbols(),
                        false,
                        Optional.empty(),
                        OptionalInt.empty(),
                        consumer.getPartitioningScheme().getPartitionCount()));
        ExchangeNode localExchange = partitionedExchange(idAllocator.getNextId(), LOCAL, remoteExchange, columns.get());
        return aggregation.replaceChildren(ImmutableList.of(groupId.replaceChildren(ImmutableList.of(localExchange))));
    }

    private Placed placeUnion(UnionNode node, StreamRequirement preferred)
    {
        ImmutableList.Builder<Placed> sources = ImmutableList.builder();
        ImmutableList.Builder<List<Symbol>> inputs = ImmutableList.builder();
        for (int i = 0; i < node.getSources().size(); i++) {
            sources.add(place(node.getSources().get(i), any()));
            inputs.add(node.sourceOutputLayout(i));
        }

        // A union is an exchange that reads from several sources, so it can produce whatever the consumer prefers
        ExchangeNode.Type type = REPARTITION;
        Partitioning partitioning;
        if (preferred.wantsSingleStream()) {
            type = GATHER;
            partitioning = Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of());
        }
        else if (preferred.partitionedOn().isPresent()) {
            partitioning = Partitioning.create(FIXED_HASH_DISTRIBUTION, preferred.partitionedOn().get());
        }
        else {
            partitioning = Partitioning.create(FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of());
        }
        List<Placed> placedSources = sources.build();
        ExchangeNode exchange = new ExchangeNode(
                idAllocator.getNextId(),
                type,
                LOCAL,
                new PartitioningScheme(partitioning, node.getOutputSymbols()),
                placedSources.stream().map(Placed::plan).collect(toImmutableList()),
                inputs.build(),
                Optional.empty());
        return withInputs(exchange, placedSources);
    }

    private Placed placeJoin(JoinNode node, StreamRequirement preferred)
    {
        Placed probe = placeProbe(node.getLeft(), preferred);
        JoinNode join = node;
        if (isSpillEnabled(session)) {
            // Spilling needs a fixed number of streams. An exchange just for that costs more than it is worth if the join never spills.
            join = node.withSpillable(probe.streams().kind() == FIXED);
        }

        StreamRequirement buildRequirement = singleStream();
        if (parallel) {
            // Each driver builds the part of the lookup source that the hash of the join keys selects
            buildRequirement = streamsHashedBy(node.getCriteria().stream()
                    .map(EquiJoinClause::getRight)
                    .collect(toImmutableList()));
        }
        Placed build = placeRequired(node.getRight(), buildRequirement, buildRequirement);
        if (build.plan() instanceof ExchangeNode exchange && isSmallPartitionedBuild(exchange)) {
            build = gather(exchange, build.streams());
        }
        return withInputs(join, probe, build);
    }

    /**
     * Returns whether one driver builds the lookup source faster than several, because there is so little to build.
     * The probe is faster as well, because it does not have to find the partition of each row.
     */
    private boolean isSmallPartitionedBuild(ExchangeNode exchange)
    {
        long minPartitionedRows = getJoinPartitionedBuildMinRowCount(session);
        return minPartitionedRows > 0
                && exchange.getScope() == LOCAL
                && exchange.getType() != GATHER
                && exchange.getPartitioningScheme().getBucketToPartition().isEmpty()
                && !exchange.getPartitioningScheme().isReplicateNullsAndAny()
                && maxRows(exchange) < minPartitionedRows;
    }

    /**
     * Returns an upper bound for the rows of a plan, or NaN if there is none. It only uses what is known about tables,
     * because it is worse to build a large lookup source with one driver than a small one with several.
     */
    private double maxRows(PlanNode node)
    {
        return switch (node) {
            case JoinNode _, UnnestNode _ -> NaN;
            case TableScanNode _, ValuesNode _, RemoteSourceNode _ -> statistics.getStats(node).getOutputRowCount();
            default -> {
                double rows = 0;
                for (PlanNode source : node.getSources()) {
                    rows += maxRows(source);
                    if (Double.isNaN(rows)) {
                        break;
                    }
                }
                yield rows;
            }
        };
    }

    private static Placed gather(ExchangeNode exchange, Streams streams)
    {
        ExchangeNode gather = new ExchangeNode(
                exchange.getId(),
                GATHER,
                LOCAL,
                new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), exchange.getOutputSymbols()),
                exchange.getSources(),
                exchange.getInputs(),
                Optional.empty());
        // The join does not depend on how the build side is spread
        return new Placed(gather, streams);
    }

    private Placed placeProbe(PlanNode node, StreamRequirement preferred)
    {
        return placeRequired(node, parallelIfEnabled(), parallelIfEnabled(preferred.constrainTo(node.getOutputSymbols())));
    }

    //
    // Helpers
    //

    private StreamRequirement parallelIfEnabled()
    {
        return parallel ? parallelStreams() : any();
    }

    private StreamRequirement parallelIfEnabled(StreamRequirement requirement)
    {
        return parallel ? requirement.withParallelStreams() : requirement;
    }

    private Placed placeInputs(PlanNode node, StreamRequirement required, StreamRequirement preferred)
    {
        ImmutableList.Builder<Placed> sources = ImmutableList.builderWithExpectedSize(node.getSources().size());
        for (PlanNode source : node.getSources()) {
            List<Symbol> symbols = source.getOutputSymbols();
            sources.add(placeRequired(source, required.constrainTo(symbols), preferred.constrainTo(symbols)));
        }
        return withInputs(node, sources.build());
    }

    /**
     * Returns the plan with streams that meet the requirement.
     */
    private Placed placeRequired(PlanNode node, StreamRequirement required, StreamRequirement preferred)
    {
        return withRequired(place(node, preferred), required);
    }

    private Placed withRequired(Placed plan, StreamRequirement required)
    {
        if (required.isSatisfiedBy(plan.streams())) {
            return plan;
        }
        Placed result = withInputs(exchangeFor(required, plan.plan()), plan);
        checkState(required.isSatisfiedBy(result.streams()), "local exchange does not produce the required streams");
        return result;
    }

    private ExchangeNode exchangeFor(StreamRequirement required, PlanNode source)
    {
        if (required.wantsSingleStream()) {
            return gatheringExchange(idAllocator.getNextId(), LOCAL, source);
        }
        if (required.partitionedOn().isEmpty()) {
            return roundRobinExchange(idAllocator.getNextId(), LOCAL, source);
        }
        if (required.wantsParallelStreams()) {
            return partitionedExchange(idAllocator.getNextId(), LOCAL, source, required.partitionedOn().get());
        }
        // Without a need for parallel streams, it is cheaper to have all groups in the same stream
        return gatheringExchange(idAllocator.getNextId(), LOCAL, source);
    }

    private Placed withInputs(PlanNode node, Placed... sources)
    {
        return withInputs(node, ImmutableList.copyOf(sources));
    }

    /**
     * Replaces the inputs of an operator, and derives the streams that it produces from them.
     */
    private Placed withInputs(PlanNode node, List<Placed> sources)
    {
        PlanNode result = replaceChildren(node, sources.stream()
                .map(Placed::plan)
                .collect(toImmutableList()));
        return new Placed(result, streamDeriver.derive(result, sources.stream()
                .map(Placed::streams)
                .collect(toImmutableList())));
    }

    private Placed withStreams(PlanNode node, Placed source)
    {
        return new Placed(node, streamDeriver.derive(node, ImmutableList.of(source.streams())));
    }

    private Streams deriveStreams(PlanNode node)
    {
        return streamDeriver.derive(node, node.getSources().stream()
                .map(this::deriveStreams)
                .collect(toImmutableList()));
    }
}
