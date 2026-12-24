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
package io.trino.tests.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.operator.AggregationOperator;
import io.trino.operator.AssignUniqueIdOperator;
import io.trino.operator.DevNullOperator;
import io.trino.operator.DistinctLimitOperator;
import io.trino.operator.DynamicFilterSourceOperator;
import io.trino.operator.EnforceSingleRowOperator;
import io.trino.operator.ExchangeOperator;
import io.trino.operator.ExplainAnalyzeOperator;
import io.trino.operator.FilterAndProjectOperator;
import io.trino.operator.FinishedOperator;
import io.trino.operator.GroupIdOperator;
import io.trino.operator.HashAggregationOperator;
import io.trino.operator.HashSemiJoinOperator;
import io.trino.operator.LeafTableFunctionOperator;
import io.trino.operator.LimitOperator;
import io.trino.operator.MarkDistinctOperator;
import io.trino.operator.MergeOperator;
import io.trino.operator.MergeProcessorOperator;
import io.trino.operator.MergeWriterOperator;
import io.trino.operator.OrderByOperator;
import io.trino.operator.OutputValidatingSourceOperator;
import io.trino.operator.PageSourceOperator;
import io.trino.operator.RowNumberOperator;
import io.trino.operator.ScanFilterAndProjectOperator;
import io.trino.operator.SetBuilderOperator;
import io.trino.operator.SimpleTableExecuteOperator;
import io.trino.operator.SpatialIndexBuilderOperator;
import io.trino.operator.SpatialJoinOperator;
import io.trino.operator.StatisticsWriterOperator;
import io.trino.operator.StreamingAggregationOperator;
import io.trino.operator.TableFinishOperator;
import io.trino.operator.TableMutationOperator;
import io.trino.operator.TableScanOperator;
import io.trino.operator.TableWriterOperator;
import io.trino.operator.TopNOperator;
import io.trino.operator.TopNRankingOperator;
import io.trino.operator.ValuesOperator;
import io.trino.operator.WindowOperator;
import io.trino.operator.WorkProcessorOperatorAdapter;
import io.trino.operator.WorkProcessorSourceOperatorAdapter;
import io.trino.operator.exchange.LocalExchangeSinkOperator;
import io.trino.operator.exchange.LocalExchangeSourceOperator;
import io.trino.operator.exchange.LocalMergeSourceOperator;
import io.trino.operator.function.TableFunctionOperator;
import io.trino.operator.index.IndexSourceOperator;
import io.trino.operator.index.PageBufferOperator;
import io.trino.operator.index.PagesIndexBuilderOperator;
import io.trino.operator.join.LookupOuterOperator;
import io.trino.operator.join.NestedLoopBuildOperator;
import io.trino.operator.join.NestedLoopJoinOperator;
import io.trino.operator.output.PartitionedOutputOperator;
import io.trino.operator.output.TaskOutputOperator;
import io.trino.operator.unnest.UnnestOperator;
import io.trino.sql.planner.MergePartitioningHandle;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.iterative.GroupReference;
import io.trino.sql.planner.plan.AdaptivePlanNode;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.DynamicFilterSourceNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExceptNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.ExplainAnalyzeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.IndexJoinNode;
import io.trino.sql.planner.plan.IndexSourceNode;
import io.trino.sql.planner.plan.IntersectNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.MergeProcessorNode;
import io.trino.sql.planner.plan.MergeWriterNode;
import io.trino.sql.planner.plan.OffsetNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PatternRecognitionNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SimpleTableExecuteNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.SpatialJoinNode;
import io.trino.sql.planner.plan.StatisticsWriterNode;
import io.trino.sql.planner.plan.TableDeleteNode;
import io.trino.sql.planner.plan.TableExecuteNode;
import io.trino.sql.planner.plan.TableFinishNode;
import io.trino.sql.planner.plan.TableFunctionNode;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableUpdateNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.testing.NullOutputOperator;
import io.trino.testing.PageConsumerOperator;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.sql.planner.SystemPartitioningHandle.COORDINATOR_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_BROADCAST_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.tests.v2.ExecutionRouteInventory.V2Implementation.MISSING;
import static io.trino.tests.v2.ExecutionRouteInventory.V2Implementation.NATIVE;
import static io.trino.tests.v2.ExecutionRouteInventory.V2Implementation.SHARED_INTERNALS;
import static io.trino.tests.v2.OperatorFamily.AGGREGATION;
import static io.trino.tests.v2.OperatorFamily.EXCHANGE;
import static io.trino.tests.v2.OperatorFamily.JOIN;
import static io.trino.tests.v2.OperatorFamily.ORDERING;
import static io.trino.tests.v2.OperatorFamily.SCAN_AND_PROJECTION;
import static io.trino.tests.v2.OperatorFamily.SIMPLE;
import static io.trino.tests.v2.OperatorFamily.WINDOW;
import static io.trino.tests.v2.OperatorFamily.WRITE_AND_SPECIALIZED;
import static java.util.Objects.requireNonNull;

/**
 * Every stock operator and every plan node type, with the V2 status that operator owners
 * declare. The qualification tests check each declaration against what actually ran.
 */
public final class ExecutionRouteInventory
{
    public enum V2Implementation
    {
        /**
         * No V2 implementation and no decision yet. A task containing it must not select V2.
         */
        MISSING,
        /**
         * A V2 operator that owns its lifecycle over shared internals: the stock algorithms, data
         * structures or compilers.
         */
        SHARED_INTERNALS,
        /**
         * A V2 operator with its own implementation.
         */
        NATIVE,
    }

    /**
     * @param operatorType the name reported in operator statistics, usually the simple class name.
     *         The spilling and non-spilling joins share one, as do the two index loader sinks.
     */
    public record OperatorRoute(Class<?> operatorClass, String operatorType, OperatorFamily family, V2Implementation v2Implementation)
    {
        public OperatorRoute
        {
            requireNonNull(operatorClass, "operatorClass is null");
            requireNonNull(operatorType, "operatorType is null");
            requireNonNull(family, "family is null");
            requireNonNull(v2Implementation, "v2Implementation is null");
        }

        public OperatorRoute(Class<?> operatorClass, OperatorFamily family, V2Implementation v2Implementation)
        {
            this(operatorClass, operatorClass.getSimpleName(), family, v2Implementation);
        }
    }

    public sealed interface PlanRoute
            permits LocalRoute, NotPlannedLocally {}

    /**
     * The plan node reaches the local execution planner and becomes some of these operators.
     */
    public record LocalRoute(OperatorFamily family, Set<Class<?>> operators)
            implements PlanRoute
    {
        public LocalRoute
        {
            requireNonNull(family, "family is null");
            operators = ImmutableSet.copyOf(operators);
        }
    }

    /**
     * The optimizer or fragmenter removes the plan node before local planning.
     */
    public record NotPlannedLocally(String reason)
            implements PlanRoute
    {
        public NotPlannedLocally
        {
            requireNonNull(reason, "reason is null");
        }
    }

    private static final Class<?> OUTPUT_SPOOLING_OPERATOR = loadClass("io.trino.operator.OutputSpoolingOperatorFactory$OutputSpoolingOperator");
    private static final Class<?> PASSTHROUGH_DYNAMIC_FILTER_SOURCE_OPERATOR = loadClass("io.trino.operator.DynamicFilterSourceOperator$PassthroughDynamicFilterSourceOperator");

    public static final List<OperatorRoute> OPERATORS = ImmutableList.of(
            new OperatorRoute(TableScanOperator.class, SCAN_AND_PROJECTION, SHARED_INTERNALS),
            new OperatorRoute(ScanFilterAndProjectOperator.class, SCAN_AND_PROJECTION, SHARED_INTERNALS),
            new OperatorRoute(FilterAndProjectOperator.class, SCAN_AND_PROJECTION, SHARED_INTERNALS),
            new OperatorRoute(ValuesOperator.class, SCAN_AND_PROJECTION, NATIVE),
            new OperatorRoute(OutputValidatingSourceOperator.class, SCAN_AND_PROJECTION, MISSING),

            new OperatorRoute(LimitOperator.class, SIMPLE, NATIVE),
            new OperatorRoute(EnforceSingleRowOperator.class, SIMPLE, NATIVE),
            new OperatorRoute(AssignUniqueIdOperator.class, SIMPLE, NATIVE),
            new OperatorRoute(GroupIdOperator.class, SIMPLE, NATIVE),
            new OperatorRoute(UnnestOperator.class, SIMPLE, SHARED_INTERNALS),

            new OperatorRoute(AggregationOperator.class, AGGREGATION, SHARED_INTERNALS),
            new OperatorRoute(HashAggregationOperator.class, AGGREGATION, SHARED_INTERNALS),
            new OperatorRoute(StreamingAggregationOperator.class, AGGREGATION, SHARED_INTERNALS),
            new OperatorRoute(MarkDistinctOperator.class, AGGREGATION, SHARED_INTERNALS),
            new OperatorRoute(DistinctLimitOperator.class, AGGREGATION, SHARED_INTERNALS),

            new OperatorRoute(io.trino.operator.join.nonspilling.HashBuilderOperator.class, JOIN, SHARED_INTERNALS),
            new OperatorRoute(io.trino.operator.join.nonspilling.LookupJoinOperator.class, JOIN, SHARED_INTERNALS),
            new OperatorRoute(io.trino.operator.join.spilling.HashBuilderOperator.class, JOIN, MISSING),
            new OperatorRoute(io.trino.operator.join.spilling.LookupJoinOperator.class, JOIN, MISSING),
            new OperatorRoute(LookupOuterOperator.class, JOIN, SHARED_INTERNALS),
            new OperatorRoute(NestedLoopBuildOperator.class, JOIN, SHARED_INTERNALS),
            new OperatorRoute(NestedLoopJoinOperator.class, JOIN, SHARED_INTERNALS),
            new OperatorRoute(SetBuilderOperator.class, JOIN, SHARED_INTERNALS),
            new OperatorRoute(HashSemiJoinOperator.class, JOIN, SHARED_INTERNALS),
            new OperatorRoute(DynamicFilterSourceOperator.class, JOIN, SHARED_INTERNALS),
            // V2 binds no pass-through: its collector passes rows on itself once the filters are published
            new OperatorRoute(PASSTHROUGH_DYNAMIC_FILTER_SOURCE_OPERATOR, "DynamicFilterSourceOperator", JOIN, MISSING),
            new OperatorRoute(SpatialIndexBuilderOperator.class, JOIN, SHARED_INTERNALS),
            new OperatorRoute(SpatialJoinOperator.class, JOIN, SHARED_INTERNALS),
            new OperatorRoute(IndexSourceOperator.class, JOIN, MISSING),
            new OperatorRoute(PagesIndexBuilderOperator.class, "IndexBuilder", JOIN, MISSING),
            new OperatorRoute(PageBufferOperator.class, "IndexBuilder", JOIN, MISSING),
            new OperatorRoute(PageSourceOperator.class, JOIN, MISSING),
            new OperatorRoute(FinishedOperator.class, JOIN, MISSING),

            new OperatorRoute(OrderByOperator.class, ORDERING, SHARED_INTERNALS),
            new OperatorRoute(TopNOperator.class, ORDERING, SHARED_INTERNALS),

            new OperatorRoute(WindowOperator.class, WINDOW, SHARED_INTERNALS),
            new OperatorRoute(RowNumberOperator.class, WINDOW, NATIVE),
            new OperatorRoute(TopNRankingOperator.class, WINDOW, SHARED_INTERNALS),

            new OperatorRoute(ExchangeOperator.class, EXCHANGE, SHARED_INTERNALS),
            new OperatorRoute(MergeOperator.class, EXCHANGE, SHARED_INTERNALS),
            new OperatorRoute(LocalExchangeSinkOperator.class, EXCHANGE, SHARED_INTERNALS),
            new OperatorRoute(LocalExchangeSourceOperator.class, EXCHANGE, SHARED_INTERNALS),
            new OperatorRoute(LocalMergeSourceOperator.class, EXCHANGE, SHARED_INTERNALS),
            new OperatorRoute(PartitionedOutputOperator.class, EXCHANGE, SHARED_INTERNALS),
            new OperatorRoute(TaskOutputOperator.class, EXCHANGE, SHARED_INTERNALS),
            new OperatorRoute(OUTPUT_SPOOLING_OPERATOR, EXCHANGE, SHARED_INTERNALS),

            new OperatorRoute(TableWriterOperator.class, WRITE_AND_SPECIALIZED, NATIVE),
            new OperatorRoute(TableFinishOperator.class, WRITE_AND_SPECIALIZED, SHARED_INTERNALS),
            // Stands in for the statistics a stock writer or finisher does not collect. V2 collects any
            // statistics inside its writer and finisher and binds no such operator, so a task that
            // reports it ran on stock.
            new OperatorRoute(DevNullOperator.class, WRITE_AND_SPECIALIZED, MISSING),
            new OperatorRoute(StatisticsWriterOperator.class, WRITE_AND_SPECIALIZED, SHARED_INTERNALS),
            new OperatorRoute(MergeProcessorOperator.class, WRITE_AND_SPECIALIZED, SHARED_INTERNALS),
            new OperatorRoute(MergeWriterOperator.class, WRITE_AND_SPECIALIZED, NATIVE),
            new OperatorRoute(TableMutationOperator.class, WRITE_AND_SPECIALIZED, NATIVE),
            new OperatorRoute(SimpleTableExecuteOperator.class, WRITE_AND_SPECIALIZED, NATIVE),
            new OperatorRoute(ExplainAnalyzeOperator.class, WRITE_AND_SPECIALIZED, SHARED_INTERNALS),
            new OperatorRoute(LeafTableFunctionOperator.class, WRITE_AND_SPECIALIZED, NATIVE),
            new OperatorRoute(TableFunctionOperator.class, WRITE_AND_SPECIALIZED, SHARED_INTERNALS));

    /**
     * Operator implementations that belong to the stock driver protocol or to tests rather than to a plan route.
     */
    public static final Set<Class<?>> NOT_ROUTES = ImmutableSet.of(
            WorkProcessorOperatorAdapter.class,
            WorkProcessorSourceOperatorAdapter.class,
            NullOutputOperator.class,
            PageConsumerOperator.class);

    /**
     * The operator type each V2 binding reports, and the stock route it takes over. A V2 binding
     * that keeps a stock name takes over the route of that name. The route declares whether the
     * binding is native or runs over shared internals.
     */
    public static final Map<String, Class<?>> V2_BINDINGS = ImmutableMap.<String, Class<?>>builder()
            .put("ValuesSource", ValuesOperator.class)
            .put("LimitOperator", LimitOperator.class)
            .put("EnforceSingleRowOperator", EnforceSingleRowOperator.class)
            .put("AssignUniqueIdOperator", AssignUniqueIdOperator.class)
            .put("GroupIdOperator", GroupIdOperator.class)
            .put("UnnestOperator", UnnestOperator.class)
            .put("GlobalAggregationOperator", AggregationOperator.class)
            .put("HashAggregationOperator", HashAggregationOperator.class)
            .put("StreamingAggregationOperator", StreamingAggregationOperator.class)
            .put("StreamingDistinctOperator", StreamingAggregationOperator.class)
            .put("MarkDistinctOperator", MarkDistinctOperator.class)
            .put("DistinctLimitOperator", DistinctLimitOperator.class)
            .put("HashBuilderSink", io.trino.operator.join.nonspilling.HashBuilderOperator.class)
            .put("HashBuildStagingSink", io.trino.operator.join.nonspilling.HashBuilderOperator.class)
            .put("FinalizerSource", io.trino.operator.join.nonspilling.HashBuilderOperator.class)
            .put("HashBuildFinalizer", io.trino.operator.join.nonspilling.HashBuilderOperator.class)
            .put("HashJoinOperator", io.trino.operator.join.nonspilling.LookupJoinOperator.class)
            .put("LookupOuterSource", LookupOuterOperator.class)
            .put("ReplayAndOuterSource", io.trino.operator.join.nonspilling.LookupJoinOperator.class)
            .put("NestedLoopBuildSink", NestedLoopBuildOperator.class)
            .put("NestedLoopJoinOperator", NestedLoopJoinOperator.class)
            .put("SetBuilderSink", SetBuilderOperator.class)
            .put("HashSemiJoinOperator", HashSemiJoinOperator.class)
            .put("DynamicFilterCollectorOperator", DynamicFilterSourceOperator.class)
            .put("SpatialIndexBuilderSink", SpatialIndexBuilderOperator.class)
            .put("SpatialJoinOperator", SpatialJoinOperator.class)
            .put("TopNOperator", TopNOperator.class)
            .put("OrderByOperator", OrderByOperator.class)
            .put("RowNumberOperator", RowNumberOperator.class)
            .put("TopNRankingOperator", TopNRankingOperator.class)
            .put("WindowOperator", WindowOperator.class)
            .put("RemoteExchangeSource", ExchangeOperator.class)
            .put("RemoteMergeSource", MergeOperator.class)
            .put("LocalExchangeSink", LocalExchangeSinkOperator.class)
            .put("LocalExchangeSource", LocalExchangeSourceOperator.class)
            .put("LocalMergeSource", LocalMergeSourceOperator.class)
            .put("PartitionedOutputSink", PartitionedOutputOperator.class)
            .put("TaskOutputSink", TaskOutputOperator.class)
            .put("OutputSpoolingOperator", OUTPUT_SPOOLING_OPERATOR)
            .put("TableWriterOperator", TableWriterOperator.class)
            .put("TableFinishOperator", TableFinishOperator.class)
            .put("StatisticsWriterOperator", StatisticsWriterOperator.class)
            .put("MergeProcessorOperator", MergeProcessorOperator.class)
            .put("MergeWriterOperator", MergeWriterOperator.class)
            .put("TableMutationSource", TableMutationOperator.class)
            .put("SimpleTableExecuteSource", SimpleTableExecuteOperator.class)
            .put("ExplainAnalyzeOperator", ExplainAnalyzeOperator.class)
            .put("LeafTableFunctionSource", LeafTableFunctionOperator.class)
            .put("TableFunctionOperator", TableFunctionOperator.class)
            .put("TableScanBatchSource", TableScanOperator.class)
            .put("FilterOperator", FilterAndProjectOperator.class)
            .put("ProjectOperator", FilterAndProjectOperator.class)
            .buildOrThrow();

    /**
     * System fragment outputs V2 writes through its task output and partitioned output sinks,
     * including those of scaled writers.
     */
    private static final Set<PartitioningHandle> OUTPUTS_ON_V2 = ImmutableSet.of(
            SINGLE_DISTRIBUTION,
            COORDINATOR_DISTRIBUTION,
            FIXED_BROADCAST_DISTRIBUTION,
            FIXED_ARBITRARY_DISTRIBUTION,
            FIXED_HASH_DISTRIBUTION,
            SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION,
            SCALED_WRITER_HASH_DISTRIBUTION);

    /**
     * Whether V2 writes a fragment output partitioned this way: one of the system outputs above, a
     * connector's buckets, or a merge's routing of each change to the connector's layouts.
     */
    public static boolean outputOnV2(PartitioningHandle handle)
    {
        return OUTPUTS_ON_V2.contains(handle) || handle.getCatalogHandle().isPresent() || handle.getConnectorHandle() instanceof MergePartitioningHandle;
    }

    public static final Map<Class<? extends PlanNode>, PlanRoute> PLAN_NODES = ImmutableMap.<Class<? extends PlanNode>, PlanRoute>builder()
            .put(TableScanNode.class, local(SCAN_AND_PROJECTION, TableScanOperator.class, ScanFilterAndProjectOperator.class, OutputValidatingSourceOperator.class))
            .put(FilterNode.class, local(SCAN_AND_PROJECTION, ScanFilterAndProjectOperator.class, FilterAndProjectOperator.class))
            .put(ProjectNode.class, local(SCAN_AND_PROJECTION, ScanFilterAndProjectOperator.class, FilterAndProjectOperator.class))
            .put(ValuesNode.class, local(SCAN_AND_PROJECTION, ValuesOperator.class))
            // SYSTEM sampling removes splits during scheduling. BERNOULLI sampling becomes a filter.
            .put(SampleNode.class, local(SCAN_AND_PROJECTION))
            .put(LimitNode.class, local(SIMPLE, LimitOperator.class))
            .put(EnforceSingleRowNode.class, local(SIMPLE, EnforceSingleRowOperator.class))
            .put(AssignUniqueId.class, local(SIMPLE, AssignUniqueIdOperator.class))
            .put(GroupIdNode.class, local(SIMPLE, GroupIdOperator.class))
            .put(UnnestNode.class, local(SIMPLE, UnnestOperator.class))
            .put(AggregationNode.class, local(AGGREGATION, AggregationOperator.class, HashAggregationOperator.class, StreamingAggregationOperator.class))
            .put(MarkDistinctNode.class, local(AGGREGATION, MarkDistinctOperator.class))
            .put(DistinctLimitNode.class, local(AGGREGATION, DistinctLimitOperator.class))
            .put(JoinNode.class, local(
                    JOIN,
                    io.trino.operator.join.nonspilling.HashBuilderOperator.class,
                    io.trino.operator.join.nonspilling.LookupJoinOperator.class,
                    io.trino.operator.join.spilling.HashBuilderOperator.class,
                    io.trino.operator.join.spilling.LookupJoinOperator.class,
                    LookupOuterOperator.class,
                    NestedLoopBuildOperator.class,
                    NestedLoopJoinOperator.class,
                    DynamicFilterSourceOperator.class,
                    PASSTHROUGH_DYNAMIC_FILTER_SOURCE_OPERATOR))
            .put(SemiJoinNode.class, local(JOIN, SetBuilderOperator.class, HashSemiJoinOperator.class, DynamicFilterSourceOperator.class, PASSTHROUGH_DYNAMIC_FILTER_SOURCE_OPERATOR))
            .put(DynamicFilterSourceNode.class, local(JOIN, DynamicFilterSourceOperator.class, PASSTHROUGH_DYNAMIC_FILTER_SOURCE_OPERATOR))
            .put(SpatialJoinNode.class, local(JOIN, SpatialIndexBuilderOperator.class, SpatialJoinOperator.class))
            .put(IndexJoinNode.class, local(JOIN, io.trino.operator.join.nonspilling.LookupJoinOperator.class))
            .put(IndexSourceNode.class, local(JOIN, IndexSourceOperator.class, PagesIndexBuilderOperator.class, PageBufferOperator.class, PageSourceOperator.class, FinishedOperator.class))
            .put(SortNode.class, local(ORDERING, OrderByOperator.class))
            .put(TopNNode.class, local(ORDERING, TopNOperator.class))
            .put(WindowNode.class, local(WINDOW, WindowOperator.class))
            .put(PatternRecognitionNode.class, local(WINDOW, WindowOperator.class))
            .put(RowNumberNode.class, local(WINDOW, RowNumberOperator.class))
            .put(TopNRankingNode.class, local(WINDOW, TopNRankingOperator.class))
            .put(ExchangeNode.class, local(EXCHANGE, LocalExchangeSinkOperator.class, LocalExchangeSourceOperator.class, LocalMergeSourceOperator.class))
            // A remote exchange is the producer's fragment output plus the consumer's remote source
            .put(RemoteSourceNode.class, local(EXCHANGE, ExchangeOperator.class, MergeOperator.class, PartitionedOutputOperator.class, TaskOutputOperator.class, OutputValidatingSourceOperator.class))
            .put(OutputNode.class, local(EXCHANGE, OUTPUT_SPOOLING_OPERATOR))
            .put(TableWriterNode.class, local(WRITE_AND_SPECIALIZED, TableWriterOperator.class, DevNullOperator.class))
            .put(TableFinishNode.class, local(WRITE_AND_SPECIALIZED, TableFinishOperator.class, DevNullOperator.class))
            .put(StatisticsWriterNode.class, local(WRITE_AND_SPECIALIZED, StatisticsWriterOperator.class))
            .put(TableExecuteNode.class, local(WRITE_AND_SPECIALIZED, TableWriterOperator.class, DevNullOperator.class))
            .put(SimpleTableExecuteNode.class, local(WRITE_AND_SPECIALIZED, SimpleTableExecuteOperator.class))
            .put(MergeProcessorNode.class, local(WRITE_AND_SPECIALIZED, MergeProcessorOperator.class))
            .put(MergeWriterNode.class, local(WRITE_AND_SPECIALIZED, MergeWriterOperator.class))
            .put(TableDeleteNode.class, local(WRITE_AND_SPECIALIZED, TableMutationOperator.class))
            .put(TableUpdateNode.class, local(WRITE_AND_SPECIALIZED, TableMutationOperator.class))
            .put(ExplainAnalyzeNode.class, local(WRITE_AND_SPECIALIZED, ExplainAnalyzeOperator.class))
            .put(TableFunctionProcessorNode.class, local(WRITE_AND_SPECIALIZED, LeafTableFunctionOperator.class, TableFunctionOperator.class, OutputValidatingSourceOperator.class))
            .put(AdaptivePlanNode.class, new NotPlannedLocally("planned as its current plan"))
            .put(UnionNode.class, new NotPlannedLocally("replaced by exchanges"))
            .put(ApplyNode.class, new NotPlannedLocally("decorrelated into joins"))
            .put(CorrelatedJoinNode.class, new NotPlannedLocally("decorrelated into joins"))
            .put(IntersectNode.class, new NotPlannedLocally("rewritten into aggregation"))
            .put(ExceptNode.class, new NotPlannedLocally("rewritten into aggregation"))
            .put(OffsetNode.class, new NotPlannedLocally("rewritten into row numbering and a filter"))
            .put(TableFunctionNode.class, new NotPlannedLocally("rewritten into a table function processor"))
            .put(GroupReference.class, new NotPlannedLocally("exists only inside the iterative optimizer"))
            .buildOrThrow();

    private ExecutionRouteInventory() {}

    /**
     * The routes reported under a stock operator type, or the route a V2 binding takes over.
     */
    public static List<OperatorRoute> routesForOperatorType(String operatorType)
    {
        Optional<Class<?>> replaced = Optional.ofNullable(V2_BINDINGS.get(operatorType));
        List<OperatorRoute> routes = OPERATORS.stream()
                .filter(route -> route.operatorType().equals(operatorType) || replaced.equals(Optional.of(route.operatorClass())))
                .collect(toImmutableList());
        if (routes.isEmpty()) {
            throw new IllegalArgumentException("Operator type is not in the inventory: " + operatorType);
        }
        return routes;
    }

    public static Set<String> operatorTypes(OperatorFamily family)
    {
        return OPERATORS.stream()
                .filter(route -> route.family() == family)
                .map(OperatorRoute::operatorType)
                .collect(toImmutableSet());
    }

    private static LocalRoute local(OperatorFamily family, Class<?>... operators)
    {
        return new LocalRoute(family, ImmutableSet.copyOf(operators));
    }

    private static Class<?> loadClass(String name)
    {
        try {
            return Class.forName(name, false, ExecutionRouteInventory.class.getClassLoader());
        }
        catch (ClassNotFoundException e) {
            throw new IllegalStateException("Operator class not found: " + name, e);
        }
    }
}
