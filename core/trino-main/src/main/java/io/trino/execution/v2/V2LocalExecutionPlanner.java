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
package io.trino.execution.v2;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.HashMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ImmutableSetMultimap;
import com.google.common.collect.ListMultimap;
import com.google.common.collect.SetMultimap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.inject.Inject;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.cache.NonEvictableCache;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.ExplainAnalyzeContext;
import io.trino.execution.TableExecuteContextManager;
import io.trino.execution.TaskId;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.buffer.OutputBuffer;
import io.trino.execution.v2.HashJoin.DirectFilterFactory;
import io.trino.execution.v2.HashJoin.ProbeBound;
import io.trino.execution.v2.HashJoin.SortedSearchSpec;
import io.trino.execution.v2.HashJoin.StagingProducer;
import io.trino.execution.v2.join.JoinRowFormat;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.geospatial.KdbTreeUtils;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TableFunctionHandle;
import io.trino.operator.DirectExchangeClientSupplier;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.FlatSortCodecCompiler;
import io.trino.operator.FlatSortCodecCompiler.CompiledSort;
import io.trino.operator.MergeRowChangeProcessor;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.PagesIndex;
import io.trino.operator.TableMutationOperator.Operation;
import io.trino.operator.TaskContext;
import io.trino.operator.WindowFunctionDefinition;
import io.trino.operator.aggregation.AccumulatorFactory;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.DistinctWindowAccumulator;
import io.trino.operator.aggregation.OrderedWindowAccumulator;
import io.trino.operator.aggregation.partial.PartialAggregationController;
import io.trino.operator.exchange.LocalExchange;
import io.trino.operator.function.RegularTableFunctionPartition.PassThroughColumnSpecification;
import io.trino.operator.join.InternalJoinFilterFunction;
import io.trino.operator.join.JoinType;
import io.trino.operator.window.AggregateWindowFunction;
import io.trino.operator.window.AggregationWindowFunctionSupplier;
import io.trino.operator.window.FrameInfo;
import io.trino.operator.window.PartitionerSupplier;
import io.trino.plugin.base.util.UncheckedCloseable;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.server.protocol.spooling.QueryDataEncoders;
import io.trino.spi.NodeVersion;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.SqlRow;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.connector.WriterScalingOptions;
import io.trino.spi.function.AggregationImplementation;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.FunctionKind;
import io.trino.spi.function.WindowAccumulator;
import io.trino.spi.function.WindowFunction;
import io.trino.spi.function.WindowFunctionSupplier;
import io.trino.spi.function.table.TableFunctionProcessorProvider;
import io.trino.spi.spool.SpoolingManager;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import io.trino.split.PageSinkManager;
import io.trino.split.PageSourceManager;
import io.trino.sql.DynamicFilters;
import io.trino.sql.PlannerContext;
import io.trino.sql.gen.JoinFilterFunctionCompiler;
import io.trino.sql.gen.JoinFilterFunctionCompiler.JoinFilterFunctionFactory;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.gen.columnar.ColumnarFilterCompiler;
import io.trino.sql.gen.columnar.DynamicPageFilter;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.IrUtils;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.AdaptivePlanner;
import io.trino.sql.planner.CompilerConfig;
import io.trino.sql.planner.LocalExecutionPlanner;
import io.trino.sql.planner.MergePartitioningHandle;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.SortExpressionContext;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.AdaptivePlanNode;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.DynamicFilterSourceNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.ExplainAnalyzeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.MergeProcessorNode;
import io.trino.sql.planner.plan.MergeWriterNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PatternRecognitionNode;
import io.trino.sql.planner.plan.PatternRecognitionNode.Measure;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SimpleTableExecuteNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.SpatialJoinNode;
import io.trino.sql.planner.plan.StatisticAggregations;
import io.trino.sql.planner.plan.StatisticAggregationsDescriptor;
import io.trino.sql.planner.plan.StatisticsWriterNode;
import io.trino.sql.planner.plan.StatisticsWriterNode.WriteStatisticsHandle;
import io.trino.sql.planner.plan.TableDeleteNode;
import io.trino.sql.planner.plan.TableExecuteNode;
import io.trino.sql.planner.plan.TableFinishNode;
import io.trino.sql.planner.plan.TableFunctionNode.PassThroughColumn;
import io.trino.sql.planner.plan.TableFunctionNode.PassThroughSpecification;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableUpdateNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.sql.planner.plan.TableWriterNode.CreateTarget;
import io.trino.sql.planner.plan.TableWriterNode.InsertTarget;
import io.trino.sql.planner.plan.TableWriterNode.MergeTarget;
import io.trino.sql.planner.plan.TableWriterNode.RefreshMaterializedViewTarget;
import io.trino.sql.planner.plan.TableWriterNode.TableExecuteTarget;
import io.trino.sql.planner.plan.TableWriterNode.WriterTarget;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.type.BlockTypeOperators;
import io.trino.type.CharVarcharCoercion;
import io.trino.type.IntervalDayTimeType;
import io.trino.type.IpAddressType;
import io.trino.util.SpatialJoinUtils.SpatialRelationship;
import jakarta.annotation.Nullable;

import java.lang.reflect.Constructor;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.Sets.difference;
import static com.google.common.collect.Sets.union;
import static com.google.common.util.concurrent.Futures.allAsList;
import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static io.trino.SystemSessionProperties.getAdaptivePartialAggregationUniqueRowsRatioThreshold;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.getDynamicRowFilterSelectivityThreshold;
import static io.trino.SystemSessionProperties.getTaskConcurrency;
import static io.trino.SystemSessionProperties.getTaskMaxWriterCount;
import static io.trino.SystemSessionProperties.getTaskMinWriterCount;
import static io.trino.SystemSessionProperties.getWriterScalingMinDataProcessed;
import static io.trino.SystemSessionProperties.isAdaptiveFilterReorderingEnabled;
import static io.trino.SystemSessionProperties.isAdaptivePartialAggregationEnabled;
import static io.trino.SystemSessionProperties.isEnableDynamicRowFiltering;
import static io.trino.SystemSessionProperties.isFlatSortBufferEnabled;
import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.execution.buffer.PagesSerdes.createExchangePagesSerdeFactory;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.MergeProcessorOperator.createRowChangeProcessor;
import static io.trino.operator.RetryPolicy.NONE;
import static io.trino.operator.aggregation.AccumulatorCompiler.generateAccumulatorFactory;
import static io.trino.operator.join.JoinUtils.isBuildSideReplicated;
import static io.trino.operator.window.FrameInfo.Ordering.ASCENDING;
import static io.trino.operator.window.FrameInfo.Ordering.DESCENDING;
import static io.trino.server.DynamicFilterService.getOutboundDynamicFilters;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.LocalExecutionPlanner.getWriterCount;
import static io.trino.sql.planner.LocalExecutionPlanner.shouldOutputRowCount;
import static io.trino.sql.planner.SortExpressionExtractor.extractSortExpression;
import static io.trino.sql.planner.SystemPartitioningHandle.COORDINATOR_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SOURCE_DISTRIBUTION;
import static io.trino.sql.planner.TableFinishers.createTableFinisher;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.plan.FrameBoundType.CURRENT_ROW;
import static io.trino.sql.planner.plan.FrameBoundType.FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.PRECEDING;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.plan.RowsPerMatch.ONE;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.RANK;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.ROW_NUMBER;
import static io.trino.sql.planner.plan.WindowFrameType.RANGE;
import static io.trino.sql.planner.plan.WindowFrameType.ROWS;
import static io.trino.util.SpatialJoinUtils.findSpatialRelationship;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.HOURS;

/**
 * Plans a task fragment for V2 in two phases.
 * <p>
 * {@link #prepare} is a preflight walk over the fragment's current plan, with any adaptive
 * wrapper stripped, and has no side effects. It checks that every node is supported, that each
 * expression reads only symbols its source produces (expressions compile in bind), that only a
 * filter directly over a scan carries dynamic filters, and that each node's stream requirement
 * can be met. It returns either {@link Declined}, so the task runs on stock before any V2 task
 * context, factory or memory exists, or {@link Prepared}, a deferred recipe of a source and its
 * operations for each pipeline.
 * <p>
 * {@link #bind} runs that recipe bottom-up on a binding for one task. It builds linear
 * {@link PipelinePlan}s, each a {@link Source}, a chain of {@link Operator}s and a
 * {@link Sink}, wires the local exchanges between them, the remote sources and the task
 * output, and returns the {@link V2LocalExecutionPlan}. Once binding starts there is no
 * fallback: a failure fails the task.
 */
public final class V2LocalExecutionPlanner
{
    private final PlannerContext plannerContext;
    private final PageSourceManager pageSourceManager;
    private final PageSinkManager pageSinkManager;
    private final TableExecuteContextManager tableExecuteContextManager;
    private final PartitionFunctionProvider partitionFunctionProvider;
    private final BlockTypeOperators blockTypeOperators;
    private final TaskOutputEndpoints outputs;
    private final DataSize maxLocalExchangeBufferSize;
    private final DataSize maxPartialMemory;
    private final FlatHashStrategyCompiler hashStrategyCompiler;
    private final boolean specializeAggregationLoops;
    private final NonEvictableCache<ResolvedFunction, AccumulatorFactory> accumulators = buildNonEvictableCache(CacheBuilder.newBuilder()
            .maximumSize(1000)
            .expireAfterAccess(1, HOURS));
    private final NonEvictableCache<ResolvedFunction, AggregationWindowFunctionSupplier> windowAggregates = buildNonEvictableCache(CacheBuilder.newBuilder()
            .maximumSize(1000)
            .expireAfterAccess(1, HOURS));
    private final NonEvictableCache<DirectJoinFilterCacheKey, DirectFilterFactory> directJoinFilters = buildNonEvictableCache(CacheBuilder.newBuilder()
            .maximumSize(1000)
            .expireAfterAccess(1, HOURS));
    private final ColumnarFilterCompiler columnarFilterCompiler;
    private final PageFunctionCompiler pageFunctionCompiler;
    private final JoinFilterFunctionCompiler joinFilterCompiler;
    private final DirectExchangeClientSupplier exchangeClients;
    private final ExchangeManagerRegistry exchangeManagerRegistry;
    private final OrderingCompiler orderingCompiler;
    private final FlatSortCodecCompiler flatSortCodecCompiler;
    private final NullSafeHashCompiler hashCompiler;
    private final PagesIndex.Factory pagesIndexFactory;
    private final DynamicFilterConfig dynamicFilterConfig;
    private final int maxSpillMergeFanIn;
    private final Optional<SpillStorage> spillStorage;
    private final QueryDataEncoders encoders;
    private final Optional<SpoolingManager> spoolingManager;
    private final NodeVersion version;
    private final Optional<ExplainAnalyzeContext> explainAnalyzeContext;

    @Inject
    public V2LocalExecutionPlanner(
            PlannerContext plannerContext,
            PageSourceManager pageSourceManager,
            PageSinkManager pageSinkManager,
            TableExecuteContextManager tableExecuteContextManager,
            PartitionFunctionProvider partitionFunctionProvider,
            BlockTypeOperators blockTypeOperators,
            TaskManagerConfig config,
            FlatHashStrategyCompiler hashStrategyCompiler,
            CompilerConfig compilerConfig,
            ColumnarFilterCompiler columnarFilterCompiler,
            PageFunctionCompiler pageFunctionCompiler,
            JoinFilterFunctionCompiler joinFilterCompiler,
            DirectExchangeClientSupplier exchangeClients,
            ExchangeManagerRegistry exchangeManagerRegistry,
            OrderingCompiler orderingCompiler,
            FlatSortCodecCompiler flatSortCodecCompiler,
            NullSafeHashCompiler hashCompiler,
            PagesIndex.Factory pagesIndexFactory,
            DynamicFilterConfig dynamicFilterConfig,
            Optional<SpillStorage> spillStorage,
            QueryDataEncoders encoders,
            Optional<SpoolingManager> spoolingManager,
            NodeVersion version,
            Optional<ExplainAnalyzeContext> explainAnalyzeContext)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.pageSourceManager = requireNonNull(pageSourceManager, "pageSourceManager is null");
        this.pageSinkManager = requireNonNull(pageSinkManager, "pageSinkManager is null");
        this.tableExecuteContextManager = requireNonNull(tableExecuteContextManager, "tableExecuteContextManager is null");
        this.partitionFunctionProvider = requireNonNull(partitionFunctionProvider, "partitionFunctionProvider is null");
        this.blockTypeOperators = requireNonNull(blockTypeOperators, "blockTypeOperators is null");
        this.outputs = new TaskOutputEndpoints(partitionFunctionProvider, blockTypeOperators, config);
        this.maxLocalExchangeBufferSize = config.getMaxLocalExchangeBufferSize();
        this.maxPartialMemory = config.getMaxPartialAggregationMemoryUsage();
        this.maxSpillMergeFanIn = config.getV2SpillMaxMergeFanIn();
        this.hashStrategyCompiler = requireNonNull(hashStrategyCompiler, "hashStrategyCompiler is null");
        this.specializeAggregationLoops = compilerConfig.isSpecializeAggregationLoops();
        this.columnarFilterCompiler = requireNonNull(columnarFilterCompiler, "columnarFilterCompiler is null");
        this.pageFunctionCompiler = requireNonNull(pageFunctionCompiler, "pageFunctionCompiler is null");
        this.joinFilterCompiler = requireNonNull(joinFilterCompiler, "joinFilterCompiler is null");
        this.exchangeClients = requireNonNull(exchangeClients, "exchangeClients is null");
        this.exchangeManagerRegistry = requireNonNull(exchangeManagerRegistry, "exchangeManagerRegistry is null");
        this.orderingCompiler = requireNonNull(orderingCompiler, "orderingCompiler is null");
        this.flatSortCodecCompiler = requireNonNull(flatSortCodecCompiler, "flatSortCodecCompiler is null");
        this.hashCompiler = requireNonNull(hashCompiler, "hashCompiler is null");
        this.pagesIndexFactory = requireNonNull(pagesIndexFactory, "pagesIndexFactory is null");
        this.dynamicFilterConfig = requireNonNull(dynamicFilterConfig, "dynamicFilterConfig is null");
        this.spillStorage = requireNonNull(spillStorage, "spillStorage is null");
        this.encoders = requireNonNull(encoders, "encoders is null");
        this.spoolingManager = requireNonNull(spoolingManager, "spoolingManager is null");
        this.version = requireNonNull(version, "version is null");
        this.explainAnalyzeContext = requireNonNull(explainAnalyzeContext, "explainAnalyzeContext is null");
    }

    /// Backstop for task teardown, once every driver of the task has ended:
    /// delete the spill runs and close the spill streams its operators left.
    public void deleteTaskSpill(TaskId taskId)
    {
        spillStorage.ifPresent(storage -> storage.deleteTaskRuns(taskId));
    }

    enum StreamRequirement
    {
        ANY,
        FIXED,
        SINGLE,
        PER_SPLIT,
    }

    private record JoinKeys(List<Symbol> probe, List<Symbol> build) {}

    // The scans in the task that wait for the build, and the subset of build filters they consume locally
    record JoinDynamicFilters(Map<DynamicFilterId, Symbol> buildSymbols, Set<DynamicFilterId> localFilters, Set<PlanNodeId> localProbes, boolean replicated)
    {
        JoinDynamicFilters(Map<DynamicFilterId, Symbol> buildSymbols, Set<PlanNodeId> localProbes, boolean replicated)
        {
            this(buildSymbols, localProbes.isEmpty() ? ImmutableSet.of() : buildSymbols.keySet(), localProbes, replicated);
        }
    }

    // How a hash join binds its build streams, dynamic filters, streaming distinct, and sorted-link build symbol
    record JoinBinding(StreamRequirement buildStreams, Optional<JoinDynamicFilters> dynamicFilters, Optional<PlanNodeId> streamingDistinct, Optional<Symbol> sortSymbol)
    {
        JoinBinding(StreamRequirement buildStreams, Optional<JoinDynamicFilters> dynamicFilters, Optional<PlanNodeId> streamingDistinct)
        {
            this(buildStreams, dynamicFilters, streamingDistinct, Optional.empty());
        }
    }

    private record ExtractedBound(Expression probeExpression, boolean upper, boolean inclusive) {}

    private record SortedBounds(Symbol sortSymbol, List<ExtractedBound> bounds) {}

    // A local exchange hashing a stream, and the nodes from the stream down to it
    private record LocalStream(ExchangeNode exchange, List<PlanNode> path) {}

    // A table writer, or the writer of a table procedure that rewrites the table's data or of a
    // row-level change, both without statistics. A merge writer's columns are the changes it stores.
    private record Writer(PlanNode node, WriterTarget target, Symbol rowCount, Symbol fragment, List<Symbol> columns, Optional<PartitioningScheme> partitioningScheme, Optional<StatisticAggregations> statistics)
    {
        Writer(TableWriterNode writer)
        {
            this(writer, writer.getTarget(), writer.getRowCountSymbol(), writer.getFragmentSymbol(), writer.getColumns(), writer.getPartitioningScheme(), writer.getStatisticsAggregation());
        }

        Writer(TableExecuteNode execute)
        {
            this(execute, execute.getTarget(), execute.getRowCountSymbol(), execute.getFragmentSymbol(), execute.getColumns(), execute.getPartitioningScheme(), Optional.empty());
        }

        Writer(MergeWriterNode merge)
        {
            this(merge, merge.getTarget(), merge.getOutputSymbols().get(0), merge.getOutputSymbols().get(1), merge.getProjectedSymbols(), merge.getPartitioningScheme(), Optional.empty());
        }
    }

    public sealed interface Preparation
            permits Declined, Prepared {}

    public record Declined(String reason)
            implements Preparation {}

    // One deferred source and a sequence of operations per pipeline. Only preparation
    // appends to this list. Every bind owns its factories and shared state.
    public static final class Prepared
            implements Preparation
    {
        private final Session session;
        private PlanFragment fragment;
        private final Function<Binding, Pipeline> source;
        private final List<BiConsumer<Binding, Pipeline>> operations = new ArrayList<>();
        // The RIGHT or FULL join whose outer pipeline will run the operations appended above it
        private Optional<JoinNode> outerJoin = Optional.empty();
        // The pipeline runs one driver per split
        private boolean splitDriven;
        // The pipeline's rows arrive in an order the plan relies on
        private boolean ordered;

        private Prepared(Session session, PlanFragment fragment, Function<Binding, Pipeline> source)
        {
            this.session = session;
            this.fragment = fragment;
            this.source = source;
        }

        // A join or a probe bound inside another binding continues its probe's pipeline
        private Prepared continuing(Prepared probe)
        {
            outerJoin = probe.outerJoin;
            splitDriven = probe.splitDriven;
            ordered = probe.ordered;
            return this;
        }

        private Pipeline bind(Binding binding)
        {
            Pipeline input = source.apply(binding);
            for (var operation : operations) {
                operation.accept(binding, input);
            }
            return input;
        }
    }

    /**
     * Check the entire fragment before binding any factories. In particular, planning VALUES
     * evaluates expressions and exchange factories can own task memory.
     * A failure during binding must fail the task, never retry it on another engine.
     */
    public static Preparation prepare(Session session, PlanFragment fragment)
    {
        Optional<String> output = TaskOutputEndpoints.unsupportedReason(fragment);
        if (output.isPresent()) {
            return new Declined(output.orElseThrow());
        }

        PlanFragment current = unwrapAdaptivePlan(fragment);
        var planning = new Planning(session, current);
        Preparation result = planning.prepare(current.getRoot(), StreamRequirement.ANY);
        if (!(result instanceof Prepared prepared)) {
            return result;
        }
        if (!planning.scans.isEmpty()) {
            return new Declined("Missing split sources: " + planning.scans);
        }
        // An exchange sibling can be visited before or after a producer. Every local
        // consumer must be the direct probe scan for which we bind a build dependency.
        for (var entry : planning.expectedConsumers.entrySet()) {
            if (!planning.consumers.get(entry.getKey()).equals(entry.getValue())) {
                return new Declined("Unsupported local dynamic filter");
            }
        }
        // Keep the original fragment so the output sink uses its root node id, matching stock.
        prepared.fragment = fragment;
        return prepared;
    }

    // Stock's LocalExecutionPlanner plans AdaptivePlanNode as its current plan. Strip
    // the wrapper once up front so structural checks see the plan that will run.
    private static PlanFragment unwrapAdaptivePlan(PlanFragment fragment)
    {
        PlanNode current = unwrapAdaptivePlan(fragment.getRoot());
        return current == fragment.getRoot() ? fragment : fragment.withRoot(current);
    }

    private static PlanNode unwrapAdaptivePlan(PlanNode node)
    {
        return searchFrom(node).whereIsInstanceOfAny(AdaptivePlanNode.class).matches()
                ? AdaptivePlanner.getCurrentPlan(node)
                : node;
    }

    // The flat sort buffer compares a ROW or ARRAY key by rebuilding both values as blocks on every
    // call, so a sort with one at any position uses a pages index. A leading IPADDRESS, long TIME WITH
    // TIME ZONE or long INTERVAL DAY TO SECOND key has no sort key prefix, so the buffer quicksorts as a
    // pages index does but reads a wrapper per side for each comparison; a pages index loses nothing.
    @VisibleForTesting
    static boolean usesFlatSort(List<Type> sortTypes)
    {
        if (sortTypes.stream().anyMatch(type -> type instanceof RowType || type instanceof ArrayType)) {
            return false;
        }
        if (sortTypes.isEmpty()) {
            return true;
        }
        Type firstType = sortTypes.getFirst();
        return !(firstType instanceof IpAddressType
                || (firstType instanceof TimeWithTimeZoneType timeWithTimeZone && !timeWithTimeZone.isShort())
                || (firstType instanceof IntervalDayTimeType interval && !interval.isShort()));
    }

    @VisibleForTesting
    static boolean usesFastAggregationPath(Session session, PlanFragment fragment, AggregationNode node)
    {
        var planning = new Planning(session, unwrapAdaptivePlan(fragment));
        AggregationNode current = (AggregationNode) unwrapAdaptivePlan(node);
        return planning.supportsStreamingAggregation(current) || planning.supportsSingleGlobal(current) || planning.supports(current);
    }

    @VisibleForTesting
    static Map<PlanNodeId, JoinBinding> joinBindings(Session session, PlanFragment fragment)
    {
        PlanFragment current = unwrapAdaptivePlan(fragment);
        var planning = new Planning(session, current);
        planning.prepare(current.getRoot(), StreamRequirement.ANY);
        return ImmutableMap.copyOf(planning.joinBindings);
    }

    private static final class Planning
    {
        // These signatures also support grouped INTERMEDIATE.
        private static final SetMultimap<CatalogSchemaFunctionName, List<Type>> AGGREGATES = ImmutableSetMultimap.<CatalogSchemaFunctionName, List<Type>>builder()
                .putAll(builtinFunctionName("count"), ImmutableList.of(), ImmutableList.of(DOUBLE))
                .putAll(builtinFunctionName("avg"), ImmutableList.of(BIGINT), ImmutableList.of(DOUBLE))
                .putAll(builtinFunctionName("sum"),
                        ImmutableList.of(BIGINT),
                        ImmutableList.of(DOUBLE),
                        ImmutableList.of(createDecimalType(18, 2)),
                        ImmutableList.of(createDecimalType(24, 4)))
                .build();
        private static final Set<CatalogSchemaFunctionName> DECIMAL_AGGREGATES = ImmutableSet.of(
                builtinFunctionName("sum"),
                builtinFunctionName("avg"),
                builtinFunctionName("count"));
        // Extrema of these types and of decimals keep a copy of the value, never a view of the input.
        private static final Set<Type> FIXED_WIDTH_EXTREMA = ImmutableSet.of(TINYINT, SMALLINT, INTEGER, BIGINT, REAL, DOUBLE);
        private static final RowType BIGINT_AVERAGE_STATE = RowType.anonymousRow(DOUBLE, BIGINT);
        private static final Map<BoundSignature, Type> MASKED_PARTIAL_STATES = ImmutableMap.of(
                new BoundSignature(builtinFunctionName("count"), BIGINT, ImmutableList.of()), BIGINT,
                new BoundSignature(builtinFunctionName("sum"), BIGINT, ImmutableList.of(BIGINT)), BIGINT,
                new BoundSignature(builtinFunctionName("avg"), DOUBLE, ImmutableList.of(BIGINT)), BIGINT_AVERAGE_STATE);
        private static final RowType STDDEV_STATE = RowType.anonymousRow(BIGINT, DOUBLE, DOUBLE);

        private final Session session;
        private final PlanFragment fragment;
        private final Set<PlanNodeId> scans;
        // Filters this fragment consumes that another stage produces
        private final Set<DynamicFilterId> remoteFilters;
        // Filters the cross joins of this fragment produce
        private final Set<DynamicFilterId> crossJoinFilters;
        private final Map<FilterNode, DynamicFilters.ExtractResult> predicates = new IdentityHashMap<>();
        private final Map<DynamicFilterId, Set<PlanNodeId>> expectedConsumers = new HashMap<>();
        private final Map<PlanNodeId, JoinBinding> joinBindings = new HashMap<>();
        private final SetMultimap<DynamicFilterId, PlanNodeId> consumers = HashMultimap.create();
        // A spilled join defers rows to its replay, and a probe driven by splits replays them on
        // one extra branch driver. From the consumers above a node in its pipeline: whether a
        // join below may spill, and whether one may replay on a branch driver.
        private boolean allowJoinSpill = true;
        private boolean allowBranchReplay = true;

        private Planning(Session session, PlanFragment fragment)
        {
            this.session = session;
            this.fragment = fragment;
            scans = new HashSet<>(fragment.getPartitionedSources());
            remoteFilters = getOutboundDynamicFilters(fragment);
            crossJoinFilters = searchFrom(fragment.getRoot())
                    .where(node -> node instanceof JoinNode join && join.isCrossJoin())
                    .findAll().stream()
                    .flatMap(join -> ((JoinNode) join).getDynamicFilters().keySet().stream())
                    .collect(toImmutableSet());
        }

        private Preparation prepare(PlanNode node, StreamRequirement required)
        {
            // A sort establishes a fresh order, so a FIXED join below it may still spill
            // (for example under a local merge), while allowBranchReplay stays unchanged.
            boolean joinSpill = allowJoinSpill || node instanceof SortNode;
            // PER_SPLIT also blocks joinSpill in defense in depth for non-split-driven sources
            if (required == StreamRequirement.PER_SPLIT || reliesOnArrivalOrder(node)) {
                joinSpill = false;
            }
            boolean branchReplay = allowBranchReplay && joinSpill && required == StreamRequirement.ANY && preservesBranchRows(node);
            Preparation preparation = withJoinSpill(joinSpill, branchReplay, () -> prepareNode(node, required));
            if (preparation instanceof Prepared prepared && prepared.outerJoin.filter(join -> !join.getId().equals(node.getId())).isPresent() && !preservesOuterRows(node)) {
                JoinNode join = prepared.outerJoin.orElseThrow();
                return new Declined("Unsupported %s above %s join %s".formatted(node.getClass().getSimpleName(), join.getType(), join.getId()));
            }
            return preparation;
        }

        // The outer pipeline of a RIGHT or FULL join runs the operators above the join in its pipeline
        // over the unmatched build rows, beside the probe drivers. Each of these gives the same rows
        // whichever driver a row reaches. An INNER or CROSS join with an empty build can stop its
        // input early and leave the outer driver empty, which is safe because it emits no rows for
        // any input and any outer join above it still finishes.
        private static boolean preservesOuterRows(PlanNode node)
        {
            return switch (node) {
                case ProjectNode _, FilterNode _, GroupIdNode _, JoinNode _, OutputNode _ -> true;
                // A spatial probe handles each row on its own against a shared index, which the outer pipeline's reference keeps alive
                case SpatialJoinNode _ -> true;
                case AggregationNode aggregation -> aggregation.getStep() == Step.PARTIAL;
                default -> false;
            };
        }

        // A streaming aggregation needs each group's rows contiguous, and a row number needs the
        // rows in arrival order, which a spilled join below would defer to its replay. Any future
        // admission that relies on pre-grouped or arrival-ordered input must be added here.
        private boolean reliesOnArrivalOrder(PlanNode node)
        {
            return switch (node) {
                case AggregationNode aggregation -> usesStreamingAggregation(aggregation);
                case RowNumberNode rowNumber -> rowNumber.isOrderSensitive();
                case WindowNode window -> !window.getPrePartitionedInputs().isEmpty() || window.getPreSortedOrderPrefix() > 0;
                case PatternRecognitionNode recognition -> !recognition.getPrePartitionedInputs().isEmpty() || recognition.getPreSortedOrderPrefix() > 0;
                default -> false;
            };
        }

        // A branch driver runs the operators above a join in its pipeline over the replayed rows,
        // beside the probe drivers. Each of these gives the same rows whichever driver a row
        // reaches, and only partial steps reduce rows on a driver.
        private static boolean preservesBranchRows(PlanNode node)
        {
            return switch (node) {
                case ProjectNode _, FilterNode _, UnnestNode _, GroupIdNode _, AssignUniqueId _, JoinNode _, SemiJoinNode _, OutputNode _ -> true;
                case AggregationNode aggregation -> aggregation.getStep() == Step.PARTIAL || aggregation.getStep() == Step.INTERMEDIATE;
                case TopNNode topN -> topN.getStep() == TopNNode.Step.PARTIAL;
                case LimitNode limit -> limit.isPartial();
                case DistinctLimitNode distinctLimit -> distinctLimit.isPartial();
                case TopNRankingNode ranking -> ranking.isPartial();
                default -> false;
            };
        }

        private Preparation withJoinSpill(boolean joinSpill, boolean branchReplay, Supplier<Preparation> preparation)
        {
            boolean previousJoinSpill = allowJoinSpill;
            boolean previousBranchReplay = allowBranchReplay;
            allowJoinSpill = joinSpill;
            allowBranchReplay = branchReplay;
            try {
                return preparation.get();
            }
            finally {
                allowJoinSpill = previousJoinSpill;
                allowBranchReplay = previousBranchReplay;
            }
        }

        // The source's rows leave in the order the node establishes
        private static Preparation ordered(Preparation preparation)
        {
            if (preparation instanceof Prepared prepared) {
                prepared.ordered = true;
            }
            return preparation;
        }

        // Trino's AddLocalExchanges optimizer has already inserted the local GATHER and REPARTITION
        // exchanges that give each node the streams it needs. This walk passes that need down as a
        // StreamRequirement: ANY stream count, a FIXED count of producers (those of a local merge),
        // a SINGLE stream (below a final LIMIT, for example), or a stream PER_SPLIT (below a
        // single-step aggregation over a connector-partitioned scan, for example). A node that
        // cannot meet it, such as a scan under a SINGLE requirement, declines the fragment rather
        // than inserting an exchange, turning a parallel source into a singleton, or applying a
        // single-stream operator, such as a final limit, independently to each split.
        private Preparation prepareNode(PlanNode node, StreamRequirement required)
        {
            return switch (node) {
                // The scheduler already dropped the splits a SYSTEM sample leaves out
                case SampleNode sample when sample.getSampleType() == SampleNode.Type.SYSTEM -> prepare(sample.getSource(), required);
                // As in stock, only the output spools, and only for a client that reads spooled segments
                case OutputNode output when session.getQueryDataEncoding().isPresent() &&
                        ImmutableSet.copyOf(output.getSource().getOutputSymbols()).containsAll(output.getOutputSymbols()) -> append(output.getSource(), required, (binding, input) -> binding.spool(output, input));
                case ValuesNode values when !containsDynamicFilter(values.getRows().orElse(ImmutableList.of())) -> new Prepared(session, fragment, binding -> binding.values(values));
                case LimitNode limit when !limit.isWithTies() -> append(
                        limit.getSource(),
                        limit.isPartial() ? required : StreamRequirement.SINGLE,
                        (_, input) -> input.builder.add(limit(input.nextOperatorId++, limit)));
                case TopNNode topN -> ordered(append(
                        topN.getSource(),
                        topN.getStep() == TopNNode.Step.PARTIAL ? required : StreamRequirement.SINGLE,
                        (binding, input) -> binding.topN(topN, input)));
                case SortNode sort when sort.getOutputSymbols().containsAll(sort.getOrderingScheme().orderBy()) -> ordered(append(
                        sort.getSource(),
                        sort.isPartial() || feedsLocalMerge(sort) ? required : StreamRequirement.SINGLE,
                        (binding, input) -> binding.sort(sort, input)));
                case EnforceSingleRowNode scalar -> append(
                        scalar.getSource(),
                        StreamRequirement.SINGLE,
                        (_, input) -> input.builder.add(EnforceSingleRowOperator.createOperatorFactory(input.nextOperatorId++, scalar.getId(), input.layout.types())));
                case RowNumberNode rowNumber when supports(rowNumber) -> {
                    boolean single = rowNumber.getPartitionBy().isEmpty() ||
                            (!partitionedOn(rowNumber.getSource(), rowNumber.getPartitionBy()) &&
                                    localStream(rowNumber.getSource(), rowNumber.getPartitionBy()).isEmpty());
                    yield append(
                            rowNumber.getSource(),
                            single ? StreamRequirement.SINGLE : required,
                            (binding, input) -> binding.rowNumber(rowNumber, input));
                }
                case AssignUniqueId uniqueId when uniqueId.getIdColumn().type().equals(BIGINT) &&
                        !uniqueId.getSource().getOutputSymbols().contains(uniqueId.getIdColumn()) -> append(
                        uniqueId.getSource(),
                        required,
                        (binding, input) -> binding.assignUniqueId(uniqueId, input));
                // With task retries, a join's filters are collected at the root of its build's fragment
                case DynamicFilterSourceNode filterSource -> append(filterSource.getSource(), required, (binding, input) -> binding.dynamicFilterSource(filterSource, input));
                case GroupIdNode groupId when supports(groupId) -> append(groupId.getSource(), required, (binding, input) -> binding.groupId(groupId, input));
                case UnnestNode unnest when supports(unnest) -> append(unnest.getSource(), required, (_, input) -> {
                    List<Symbol> unnestSymbols = unnest.getMappings().stream()
                            .map(UnnestNode.Mapping::getInput)
                            .collect(toImmutableList());
                    List<Type> unnestTypes = unnestSymbols.stream()
                            .map(Symbol::type)
                            .collect(toImmutableList());
                    boolean outer = unnest.getJoinType() == LEFT || unnest.getJoinType() == FULL;
                    input.builder.add(UnnestOperator.createOperatorFactory(
                            input.nextOperatorId++,
                            unnest.getId(),
                            input.layout.channels(unnest.getReplicateSymbols()),
                            input.layout.channels(unnestSymbols),
                            unnestTypes,
                            unnest.getOrdinalitySymbol().isPresent(),
                            outer));
                    input.layout = new ChannelLayout(unnest.getOutputSymbols());
                });
                case WindowNode window when supports(window) -> {
                    boolean partitioned = !window.getPartitionBy().isEmpty();
                    if (partitioned && hasWindowPartitionStream(window.getSource(), window.getPartitionBy())) {
                        yield append(window.getSource(), required, (binding, input) -> binding.window(window, input));
                    }
                    if (partitioned && isPartitionedSplitScan(window.getSource(), required)) {
                        yield append(window.getSource(), StreamRequirement.PER_SPLIT, (binding, input) -> binding.window(window, input));
                    }
                    Preparation single = append(window.getSource(), StreamRequirement.SINGLE, (binding, input) -> binding.window(window, input));
                    if (partitioned && single instanceof Declined declined && declined.reason().startsWith("Single stream required")) {
                        yield new Declined("Unproven window partition stream at " + window.getId());
                    }
                    yield single;
                }
                case PatternRecognitionNode recognition when supports(recognition) -> {
                    boolean partitioned = !recognition.getPartitionBy().isEmpty();
                    if (partitioned && hasWindowPartitionStream(recognition.getSource(), recognition.getPartitionBy())) {
                        yield append(recognition.getSource(), required, (binding, input) -> binding.patternRecognition(recognition, input));
                    }
                    Preparation single = append(recognition.getSource(), StreamRequirement.SINGLE, (binding, input) -> binding.patternRecognition(recognition, input));
                    if (partitioned && single instanceof Declined declined && declined.reason().startsWith("Single stream required")) {
                        yield new Declined("Unproven window partition stream at " + recognition.getId());
                    }
                    yield single;
                }
                case TopNRankingNode ranking when supports(ranking) -> {
                    boolean single = !ranking.isPartial() && !partitionedOn(ranking.getSource(), ranking.getPartitionBy()) &&
                            localStream(ranking.getSource(), ranking.getPartitionBy()).isEmpty();
                    yield append(ranking.getSource(),
                            single ? StreamRequirement.SINGLE : required,
                            (binding, input) -> binding.rank(ranking, input));
                }
                case TableFunctionProcessorNode function when function.getSource().isPresent() && !function.getPrePartitioned().isEmpty() -> new Declined("Unsupported pre-partitioned TableFunctionProcessorNode at " + function.getId());
                case TableFunctionProcessorNode function when function.getSource().isPresent() && supports(function) -> append(
                        function.getSource().orElseThrow(),
                        requiresSingleStream(function) ? StreamRequirement.SINGLE : required,
                        (binding, input) -> binding.tableFunction(function, input));
                case MarkDistinctNode mark when supports(mark) -> append(
                        mark.getSource(),
                        required,
                        (binding, input) -> binding.markDistinct(mark, input));
                case DistinctLimitNode distinctLimit when supports(distinctLimit) -> {
                    if (!distinctLimit.isPartial() && required != StreamRequirement.ANY && required != StreamRequirement.SINGLE) {
                        yield new Declined("Incompatible stream requirement above final DistinctLimitNode " + distinctLimit.getId());
                    }
                    yield append(
                            distinctLimit.getSource(),
                            distinctLimit.isPartial() ? required : StreamRequirement.SINGLE,
                            (binding, input) -> binding.distinctLimit(distinctLimit, input));
                }
                case AggregationNode aggregation when supportsStreamingAggregation(aggregation) -> append(
                        aggregation.getSource(),
                        required,
                        (binding, input) -> binding.streamingAggregate(aggregation, input));
                case AggregationNode aggregation when supportsSingleGlobal(aggregation) -> {
                    if (required != StreamRequirement.ANY && required != StreamRequirement.SINGLE) {
                        yield new Declined("Incompatible stream requirement above single global aggregation " + aggregation.getId());
                    }
                    yield append(aggregation.getSource(), StreamRequirement.SINGLE, (binding, input) -> binding.aggregate(aggregation, input));
                }
                case AggregationNode aggregation when supports(aggregation) -> {
                    StreamRequirement streams = required;
                    if (aggregation.getStep() == Step.SINGLE && localStream(aggregation.getSource(), aggregation.getGroupingKeys()).isPresent()) {
                        // Each stream of the local exchange below already holds complete groups.
                        streams = required;
                    }
                    else if (aggregation.getStep() == Step.SINGLE) {
                        // Split counts cannot satisfy a fixed or singleton downstream.
                        if (required != StreamRequirement.ANY) {
                            yield new Declined("Incompatible stream requirement above split aggregation " + aggregation.getId());
                        }
                        streams = StreamRequirement.PER_SPLIT;
                    }
                    else if (aggregation.getStep() == Step.FINAL && !partitionedOn(aggregation.getSource(), aggregation.getGroupingKeys())) {
                        streams = StreamRequirement.SINGLE;
                    }
                    yield append(aggregation.getSource(),
                            streams,
                            (binding, input) -> binding.aggregate(aggregation, input));
                }
                case AggregationNode aggregation when supportsGeneralAggregation(aggregation) -> prepareGeneralAggregation(aggregation, required);
                case RemoteSourceNode remote when supports(remote) -> {
                    int readers = remote.getOrderingScheme().isPresent() ? 1 : getTaskConcurrency(session);
                    if (required == StreamRequirement.SINGLE && readers != 1) {
                        yield new Declined("Single stream required above remote source " + remote.getId());
                    }
                    Preparation prepared = new Prepared(session, fragment, binding -> binding.remote(remote, readers));
                    yield remote.getOrderingScheme().isPresent() ? ordered(prepared) : prepared;
                }
                case ExchangeNode exchange when exchange.getScope() == LOCAL && exchange.getType() != REPLICATE -> exchange(exchange, required);
                case SemiJoinNode join when join.getDynamicFilterId().isEmpty() -> {
                    Preparation build = withJoinSpill(true, true, () -> prepare(join.getFilteringSource(), StreamRequirement.SINGLE));
                    if (!(build instanceof Prepared prepared)) {
                        yield build;
                    }
                    yield append(join.getSource(), required, (binding, probe) -> binding.semiJoin(join, probe, prepared.bind(binding), Optional.empty()));
                }
                case SemiJoinNode join -> {
                    // The build collects the semi join's filter for other stages and for a probe scan
                    // below the semi join, which waits for the build as stock's does.
                    DynamicFilterId id = join.getDynamicFilterId().orElseThrow();
                    Set<PlanNodeId> consumers = searchFrom(join.getSource())
                            .where(candidate -> candidate instanceof FilterNode filter && conjuncts(filter).dynamicConjuncts().stream().anyMatch(descriptor -> descriptor.getId().equals(id)))
                            .findAll().stream()
                            .map(filter -> getOnlyElement(filter.getSources()).getId())
                            .collect(toImmutableSet());
                    Set<PlanNodeId> localProbes = nestedLocalProbes(join.getSource()).stream()
                            .filter(consumers::contains)
                            .collect(toImmutableSet());
                    // Only a build that scans nothing in this stage can finish before the probe scan opens
                    if (!consumers.equals(localProbes) ||
                            (!localProbes.isEmpty() && searchFrom(join.getFilteringSource()).whereIsInstanceOfAny(TableScanNode.class).matches())) {
                        yield new Declined("Unsupported semi join dynamic filter at " + join.getId());
                    }
                    if (expectedConsumers.putIfAbsent(id, consumers) != null) {
                        yield new Declined("Duplicate dynamic filter " + id);
                    }
                    var filters = new JoinDynamicFilters(ImmutableMap.of(id, join.getFilteringSourceJoinSymbol()), consumers, isBuildSideReplicated(join));
                    Preparation build = withJoinSpill(true, true, () -> prepare(join.getFilteringSource(), StreamRequirement.SINGLE));
                    if (!(build instanceof Prepared prepared)) {
                        yield build;
                    }
                    if (localProbes.isEmpty()) {
                        yield append(join.getSource(), required, (binding, probe) -> binding.semiJoin(join, probe, prepared.bind(binding), Optional.of(filters)));
                    }
                    // The scan binds after its build dependency is registered
                    Preparation probe = prepare(join.getSource(), required);
                    if (!(probe instanceof Prepared preparedProbe)) {
                        yield probe;
                    }
                    yield new Prepared(session, fragment, binding -> binding.semiJoin(join, prepared.bind(binding), preparedProbe, filters))
                            .continuing(preparedProbe);
                }
                case JoinNode join when !join.getCriteria().isEmpty() -> hashJoin(join, required);
                case JoinNode join when supportsCrossJoin(join) -> {
                    // The build collects the join's own filters for other stages and for a
                    // probe scan below the join, which waits for the build as stock's does.
                    Optional<JoinDynamicFilters> filters = Optional.empty();
                    if (!join.getDynamicFilters().isEmpty()) {
                        Optional<PlanNodeId> localProbe = crossJoinLocalProbe(join.getLeft());
                        Set<PlanNodeId> expected = localProbe.stream().collect(toImmutableSet());
                        for (DynamicFilterId id : join.getDynamicFilters().keySet()) {
                            if (expectedConsumers.putIfAbsent(id, expected) != null) {
                                yield new Declined("Duplicate dynamic filter " + id);
                            }
                        }
                        filters = Optional.of(new JoinDynamicFilters(join.getDynamicFilters(), expected, true));
                    }
                    Preparation build = withJoinSpill(true, true, () -> prepare(join.getRight(), StreamRequirement.SINGLE));
                    if (!(build instanceof Prepared prepared)) {
                        yield build;
                    }
                    Optional<JoinDynamicFilters> dynamicFilters = filters;
                    if (dynamicFilters.map(JoinDynamicFilters::localProbes).orElse(ImmutableSet.of()).isEmpty()) {
                        yield append(join.getLeft(), required, (binding, probe) -> binding.crossJoin(join, probe, prepared.bind(binding), dynamicFilters));
                    }
                    // The scan binds after its build dependency is registered
                    Preparation probe = prepare(join.getLeft(), required);
                    if (!(probe instanceof Prepared preparedProbe)) {
                        yield probe;
                    }
                    yield new Prepared(session, fragment, binding -> binding.crossJoin(join, prepared.bind(binding), preparedProbe, dynamicFilters.orElseThrow()))
                            .continuing(preparedProbe);
                }
                case JoinNode join when supportsZeroKeyJoin(join) -> hashJoin(join, new JoinKeys(ImmutableList.of(), ImmutableList.of()), required);
                // Stock fails a spatial join whose filter has no relationship its index can
                // evaluate. The build is one stream, as stock's builder cannot be duplicated.
                case SpatialJoinNode join -> {
                    Optional<SpatialRelationship> relationship = findSpatialRelationship(join);
                    if (relationship.isEmpty()) {
                        yield new Declined("Unsupported SpatialJoinNode at " + join.getId());
                    }
                    Preparation build = withJoinSpill(true, true, () -> prepare(join.getRight(), StreamRequirement.SINGLE));
                    if (!(build instanceof Prepared prepared)) {
                        yield build;
                    }
                    yield append(join.getLeft(), required, (binding, probe) -> binding.spatialJoin(join, relationship.orElseThrow(), probe, prepared.bind(binding)));
                }
                case TableWriterNode writer when writer.getSource() instanceof RemoteSourceNode remote && supports(new Writer(writer), remote) -> write(new Writer(writer), remote);
                case TableWriterNode writer when writer.getSource() instanceof ExchangeNode exchange && supports(new Writer(writer), exchange) -> write(new Writer(writer), exchange);
                case TableWriterNode writer when supportsSingleStream(new Writer(writer), writer.getSource()) -> append(writer.getSource(), StreamRequirement.SINGLE, (binding, input) -> binding.write(new Writer(writer), input, 1));
                // A table procedure such as optimize rewrites the data it scans through the same writer
                case TableExecuteNode execute when execute.getSource() instanceof RemoteSourceNode remote && supports(new Writer(execute), remote) -> write(new Writer(execute), remote);
                case TableExecuteNode execute when execute.getSource() instanceof ExchangeNode exchange && supports(new Writer(execute), exchange) -> write(new Writer(execute), exchange);
                // A DELETE, UPDATE or MERGE the connector cannot run itself stores the changes the processor derives
                case MergeWriterNode merge when merge.getSource() instanceof RemoteSourceNode remote && supports(new Writer(merge), remote) -> write(new Writer(merge), remote);
                case MergeWriterNode merge when merge.getSource() instanceof ExchangeNode exchange && supports(new Writer(merge), exchange) -> write(new Writer(merge), exchange);
                case MergeProcessorNode processor -> append(processor.getSource(), required, (binding, input) -> binding.mergeProcessor(processor, input));
                case TableFinishNode finish when supports(finish) -> append(finish.getSource(), StreamRequirement.SINGLE, (binding, input) -> binding.tableFinish(finish, input));
                // Only the coordinator plans these fragments. As in stock, each change to a table runs in one driver.
                case TableDeleteNode delete -> new Prepared(session, fragment, binding -> binding.tableDelete(delete));
                case TableUpdateNode update -> new Prepared(session, fragment, binding -> binding.tableUpdate(update));
                case SimpleTableExecuteNode execute -> new Prepared(session, fragment, binding -> binding.simpleTableExecute(execute));
                case StatisticsWriterNode writer -> append(writer.getSource(), StreamRequirement.SINGLE, (binding, input) -> binding.statisticsWriter(writer, input));
                // Only the coordinator plans this fragment
                case ExplainAnalyzeNode explain -> append(explain.getSource(), StreamRequirement.SINGLE, (binding, input) -> binding.explainAnalyze(explain, input));
                case OutputNode output when ImmutableSet.copyOf(output.getSource().getOutputSymbols()).containsAll(output.getOutputSymbols()) -> prepare(output.getSource(), required);
                // Keep the split scan and each transform independent. Only a filter directly over
                // the scan applies dynamic filters, which bind with the scan. Any other dynamic
                // predicate declines the whole task before registration.
                case TableScanNode scan when hasDistinctSymbols(scan.getOutputSymbols()) -> scan(scan, required, binding -> binding.batchScan(scan, DynamicFilter.EMPTY));
                case TableFunctionProcessorNode function when function.getSource().isEmpty() && hasDistinctSymbols(function.getOutputSymbols()) -> scan(function, required, binding -> binding.leafTableFunction(function));
                case FilterNode filter when filter.getPredicate().type().equals(BOOLEAN) && filter.getSource() instanceof TableScanNode scan &&
                        hasDistinctSymbols(scan.getOutputSymbols()) && !conjuncts(filter).dynamicConjuncts().isEmpty() -> filterBatchScan(filter, scan, required);
                case FilterNode filter when filter.getPredicate().type().equals(BOOLEAN) &&
                        supportsExpressions(filter.getSource(), ImmutableList.of(filter.getPredicate())) -> append(filter.getSource(), required, (binding, input) -> binding.filter(filter, input));
                case ProjectNode project when supportsExpressions(project.getSource(), project.getAssignments().expressions()) -> {
                    // An identity assignment may still drop or reorder channels.
                    if (project.isIdentity() && project.getOutputSymbols().equals(project.getSource().getOutputSymbols())) {
                        yield prepare(project.getSource(), required);
                    }
                    yield append(project.getSource(), required, (binding, input) -> binding.project(project, input));
                }
                default -> new Declined("Unsupported %s at %s".formatted(node.getClass().getSimpleName(), node.getId()));
            };
        }

        // The scan hands its dynamic filters to the connector, and the filter
        // applies them to the rows when dynamic row filtering is enabled.
        private Preparation filterBatchScan(FilterNode filter, TableScanNode scan, StreamRequirement required)
        {
            var conjuncts = conjuncts(filter);
            if (!supportsExpressions(scan, conjuncts.staticConjuncts())) {
                return new Declined("Unsupported FilterNode at " + filter.getId());
            }
            List<DynamicFilters.Descriptor> descriptors = conjuncts.dynamicConjuncts();
            Optional<String> unsupported = ScanDynamicFilters.unsupportedReason(scan, descriptors);
            if (unsupported.isPresent()) {
                return new Declined(unsupported.orElseThrow());
            }
            Optional<Expression> predicate = Optional.of(combineConjuncts(conjuncts.staticConjuncts())).filter(expression -> !expression.equals(TRUE));
            descriptors.forEach(descriptor -> consumers.put(descriptor.getId(), scan.getId()));
            return scan(scan, required, binding -> binding.filterBatchScan(scan, filter.getId(), descriptors, predicate));
        }

        private static boolean supportsExpressions(PlanNode source, Collection<Expression> expressions)
        {
            return !containsDynamicFilter(expressions) &&
                    ImmutableSet.copyOf(source.getOutputSymbols()).containsAll(SymbolsExtractor.extractUnique(expressions));
        }

        private Preparation append(PlanNode node, StreamRequirement required, BiConsumer<Binding, Pipeline> operation)
        {
            Preparation input = prepare(node, required);
            if (input instanceof Prepared prepared) {
                prepared.operations.add(operation);
            }
            return input;
        }

        private Preparation scan(PlanNode scan, StreamRequirement required, Function<Binding, Pipeline> source)
        {
            if (required == StreamRequirement.FIXED) {
                return new Declined("Fixed producer count required above scan " + scan.getId());
            }
            if (required == StreamRequirement.SINGLE) {
                return new Declined("Single stream required above scan " + scan.getId());
            }
            if (!scans.remove(scan.getId())) {
                return new Declined("Missing or duplicate split source " + scan.getId());
            }
            Prepared prepared = new Prepared(session, fragment, source);
            prepared.splitDriven = true;
            return prepared;
        }

        private static boolean containsDynamicFilter(Collection<Expression> expressions)
        {
            return expressions.stream().flatMap(IrUtils::preOrder).anyMatch(DynamicFilters::isDynamicFilter);
        }

        // A join checks its probe predicate before preparing the scan that consumes it.
        private DynamicFilters.ExtractResult conjuncts(FilterNode filter)
        {
            return predicates.computeIfAbsent(filter, node -> DynamicFilters.extractDynamicFilters(node.getPredicate()));
        }

        private Preparation exchange(ExchangeNode exchange, StreamRequirement required)
        {
            var scheme = exchange.getPartitioningScheme();
            PartitioningHandle handle = scheme.getPartitioning().getHandle();
            if (scheme.isReplicateNullsAndAny() || (exchange.getOrderingScheme().isEmpty() &&
                    !handle.equals(SINGLE_DISTRIBUTION) && !handle.equals(FIXED_HASH_DISTRIBUTION) && !handle.equals(FIXED_ARBITRARY_DISTRIBUTION))) {
                return new Declined("Unsupported local exchange at " + exchange.getId());
            }
            if (required == StreamRequirement.SINGLE && exchange.getType() != GATHER) {
                return new Declined("Single stream required above exchange " + exchange.getId());
            }
            return exchange(exchange, exchange.getType() == GATHER ? 1 : getTaskConcurrency(session));
        }

        // Each reader drives one consumer driver
        private Preparation exchange(ExchangeNode exchange, int readers)
        {
            // A local merge reserves one passthrough buffer per producer at binding time, and its
            // producers keep their order. Each producer pipeline starts its own guards.
            boolean merge = exchange.getOrderingScheme().isPresent();
            StreamRequirement width = merge ? StreamRequirement.FIXED : StreamRequirement.ANY;
            List<Prepared> producers = new ArrayList<>();
            for (PlanNode source : exchange.getSources()) {
                Preparation producer = withJoinSpill(!merge, !merge, () -> prepare(source, width));
                if (!(producer instanceof Prepared prepared)) {
                    return producer;
                }
                producers.add(prepared);
            }
            Preparation prepared = new Prepared(session, fragment, binding -> binding.exchange(exchange, readers, producers));
            return merge ? ordered(prepared) : prepared;
        }

        // With task retries, stock keeps a query's sort in one fragment and, like the partial sort
        // of a distributed sort, runs it on each stream beneath a local merge of the same order.
        private boolean feedsLocalMerge(SortNode sort)
        {
            return searchFrom(fragment.getRoot())
                    .where(node -> node instanceof ExchangeNode merge && merge.getScope() == LOCAL &&
                            merge.getOrderingScheme().equals(Optional.of(sort.getOrderingScheme())) && merge.getSources().contains(sort))
                    .matches();
        }

        private boolean supportsWrite(WriterTarget target)
        {
            return target instanceof InsertTarget || target instanceof CreateTarget || target instanceof RefreshMaterializedViewTarget || target instanceof TableExecuteTarget || target instanceof MergeTarget;
        }

        private boolean supports(Writer writer, RemoteSourceNode remote)
        {
            // The remote readers are the writers, as many as stock binds without a local exchange
            return supportsWriter(writer) &&
                    writer.partitioningScheme().isEmpty() && remote.getOutputSymbols().containsAll(writer.columns()) &&
                    isRepartitionedRemoteSource(remote) &&
                    remote.getOrderingScheme().isEmpty() && supports(remote);
        }

        // The exchange readers are the writers. Stock's local exchange routes the rows: gathered,
        // spread, partitioned on the table's layout or a merge's, or spread over writers that scale up.
        private boolean supports(Writer writer, ExchangeNode exchange)
        {
            PartitioningHandle handle = exchange.getPartitioningScheme().getPartitioning().getHandle();
            return supportsWriter(writer) &&
                    exchange.getScope() == LOCAL && exchange.getType() != REPLICATE && exchange.getOrderingScheme().isEmpty() &&
                    !exchange.getPartitioningScheme().isReplicateNullsAndAny() && exchange.getOutputSymbols().containsAll(writer.columns()) &&
                    (handle.equals(SINGLE_DISTRIBUTION) || handle.equals(FIXED_ARBITRARY_DISTRIBUTION) || handle.equals(FIXED_HASH_DISTRIBUTION) ||
                            handle.isScaleWriters() || handle.getCatalogHandle().isPresent() || handle.getConnectorHandle() instanceof MergePartitioningHandle);
        }

        // With writes neither redistributed nor scaled, stock's one writer reads the single stream
        // below it, such as a final limit's. A remote or exchange source binds only through its own arm.
        private boolean supportsSingleStream(Writer writer, PlanNode source)
        {
            return !(source instanceof RemoteSourceNode) && !(source instanceof ExchangeNode) &&
                    supportsWriter(writer) && writer.partitioningScheme().isEmpty() &&
                    source.getOutputSymbols().containsAll(writer.columns()) && writerCount(writer, source) == 1;
        }

        // The writers' row counts, fragments and statistics are the fragment's output, which the finisher gathers
        private boolean supportsWriter(Writer writer)
        {
            return fragment.getOutputPartitioningScheme().getPartitioning().getHandle().equals(SINGLE_DISTRIBUTION) &&
                    (isRootWriter(writer.node()) || isUnionLegWriter(writer)) &&
                    supportsWrite(writer.target()) &&
                    writer.statistics().map(statistics -> supportsStatistics(statistics, writer.columns())).orElse(true) &&
                    writer.rowCount().type().equals(BIGINT) && writer.fragment().type().equals(VARBINARY) &&
                    !writer.columns().isEmpty();
        }

        private boolean isRootWriter(PlanNode writer)
        {
            return fragment.getRoot() == writer && fragment.getOutputPartitioningScheme().getOutputLayout().equals(writer.getOutputSymbols());
        }

        // Pushing an unpartitioned write through UNION ALL (PushTableWriteThroughUnion) gives each leg its own writer,
        // and a local exchange at the root merges the rows of every leg's writers into the fragment's output. With
        // writes not redistributed, a leg the planner leaves in its source fragment writes there, and the union gathers
        // that fragment's writer rows, in this writer's layout.
        private boolean isUnionLegWriter(Writer writer)
        {
            if (!(writer.node() instanceof TableWriterNode) || writer.partitioningScheme().isPresent() ||
                    !(fragment.getRoot() instanceof ExchangeNode union) || union.getScope() != LOCAL || union.getType() != REPARTITION ||
                    !union.getPartitioningScheme().getPartitioning().getHandle().equals(FIXED_ARBITRARY_DISTRIBUTION) ||
                    union.getPartitioningScheme().isReplicateNullsAndAny() || union.getOrderingScheme().isPresent() ||
                    !union.getOutputSymbols().equals(fragment.getOutputPartitioningScheme().getOutputLayout())) {
                return false;
            }
            for (int i = 0; i < union.getSources().size(); i++) {
                PlanNode source = union.getSources().get(i);
                if (!(source instanceof TableWriterNode) &&
                        !(isGatheredRemoteSource(source) && union.getInputs().get(i).equals(source.getOutputSymbols()) &&
                                types(source.getOutputSymbols()).equals(types(writer.node().getOutputSymbols())))) {
                    return false;
                }
            }
            int leg = union.getSources().indexOf(writer.node());
            return leg >= 0 && union.getInputs().get(leg).equals(writer.node().getOutputSymbols());
        }

        // Statistics are plain aggregations of the inputs, global or grouped by some of them as Hive's are by
        // partition, and a writer or finisher binds them only when there are some
        private static boolean supportsStatistics(StatisticAggregations statistics, List<Symbol> inputs)
        {
            return inputs.containsAll(statistics.getGroupingSymbols()) && !statistics.getAggregations().isEmpty() &&
                    statistics.getAggregations().values().stream().allMatch(aggregation ->
                            aggregation.getResolvedFunction().functionKind() == FunctionKind.AGGREGATE &&
                                    aggregation.getMask().isEmpty() && isSimpleAggregation(aggregation) &&
                                    aggregation.getArguments().stream().map(Symbol::from).allMatch(inputs::contains));
        }

        private Preparation write(Writer writer, RemoteSourceNode remote)
        {
            int writers = writerCount(writer, remote);
            if (writers < 1) {
                return new Declined("No writer capacity at " + writer.node().getId());
            }
            return new Prepared(session, fragment, binding -> binding.write(writer, remote, writers));
        }

        // The exchange has a reader for each writer stock binds
        private Preparation write(Writer writer, ExchangeNode exchange)
        {
            int writers = writerCount(writer, exchange);
            if (writers < 1) {
                return new Declined("No writer capacity at " + writer.node().getId());
            }
            Preparation input = exchange(exchange, writers);
            if (input instanceof Prepared prepared) {
                prepared.operations.add((binding, pipeline) -> binding.write(writer, pipeline, writers));
            }
            return input;
        }

        // Stock's writer count. A merge never scales its writers or bounds them by memory (#14622),
        // and its gathering exchange has one reader, as every local gather does in stock.
        private int writerCount(Writer writer, PlanNode source)
        {
            if (writer.target() instanceof MergeTarget) {
                if (source instanceof ExchangeNode exchange && exchange.getType() == GATHER) {
                    return 1;
                }
                return writer.partitioningScheme().isPresent() ? getTaskMaxWriterCount(session) : getTaskMinWriterCount(session);
            }
            WriterScalingOptions scaling = switch (writer.target()) {
                case CreateTarget create -> create.getWriterScalingOptions();
                case InsertTarget insert -> insert.getWriterScalingOptions();
                case RefreshMaterializedViewTarget refresh -> refresh.getWriterScalingOptions();
                case TableExecuteTarget execute -> execute.getWriterScalingOptions();
                default -> throw new IllegalArgumentException("Unsupported writer target: " + writer.target());
            };
            return getWriterCount(session, scaling, writer.partitioningScheme(), source);
        }

        private boolean supports(TableFinishNode finish)
        {
            // Only the single coordinator stream can complete the write, as its last operator: under
            // the query's output, or at the root of a fragment EXPLAIN ANALYZE gathers into its own.
            // Preserve the writer's row-count, fragment and statistics channels through both gathers.
            // A table procedure's finish emits the name and value of each metric it reports instead
            // of a row count.
            return fragment.getPartitioning().equals(COORDINATOR_DISTRIBUTION) &&
                    (fragment.getRoot() == finish || (fragment.getRoot() instanceof OutputNode output && output.getSource() == finish)) &&
                    fragment.getOutputPartitioningScheme().getPartitioning().getHandle().equals(SINGLE_DISTRIBUTION) &&
                    fragment.getOutputPartitioningScheme().getOutputLayout().equals(finish.getOutputSymbols()) &&
                    supportsWrite(finish.getTarget()) &&
                    types(finish.getOutputSymbols()).equals(shouldOutputRowCount(finish) ? ImmutableList.of(BIGINT) : ImmutableList.of(VARCHAR, BIGINT)) &&
                    finish.getSource() instanceof ExchangeNode gather && gather.getType() == GATHER &&
                    gather.getPartitioningScheme().getPartitioning().getHandle().equals(SINGLE_DISTRIBUTION) &&
                    gather.getOrderingScheme().isEmpty() && gather.getSources().size() == 1 &&
                    getOnlyElement(gather.getSources()) instanceof RemoteSourceNode remote &&
                    isGatheredRemoteSource(remote) &&
                    getOnlyElement(gather.getInputs()).equals(remote.getOutputSymbols()) &&
                    gather.getOutputSymbols().equals(remote.getOutputSymbols()) &&
                    supportsFinishInput(finish, remote.getOutputSymbols());
        }

        // The writers send a row count and a fragment, then any partial statistics the finisher combines
        private static boolean supportsFinishInput(TableFinishNode finish, List<Symbol> inputs)
        {
            if (inputs.size() < 2 || !types(inputs.subList(0, 2)).equals(ImmutableList.of(BIGINT, VARBINARY))) {
                return false;
            }
            return finish.getStatisticsAggregation()
                    .map(statistics -> supportsStatistics(statistics, inputs.subList(2, inputs.size())))
                    .orElse(inputs.size() == 2);
        }

        private static boolean supports(RemoteSourceNode remote)
        {
            // Like stock, an unordered source reads a query retry's deduplicated output and a task
            // retry's spooled output alike, and only a direct gather merges sorted streams
            return remote.getOrderingScheme()
                    .map(ordering -> remote.getRetryPolicy() == NONE && remote.getExchangeType() == GATHER && remote.getOutputSymbols().containsAll(ordering.orderBy()))
                    .orElse(true);
        }

        // A join without criteria that is outer or has a filter is, in stock, a hash join on no keys:
        // every probe row meets every build row of its task, and the filter decides each pair once, as
        // with keys, even when it is nondeterministic.
        // One task holds every row of a single-task fragment. Elsewhere, an INNER or LEFT join replicates
        // its build, so each probe row must reach one task. A RIGHT or FULL join partitions both inputs
        // on no keys, which sends every row to one task, and there its outer driver emits the unmatched
        // build rows, as for a key.
        private boolean supportsZeroKeyJoin(JoinNode join)
        {
            if (!join.getCriteria().isEmpty() || join.isCrossJoin() || !join.getDynamicFilters().isEmpty() ||
                    join.getFilter().map(filter -> containsDynamicFilter(ImmutableList.of(filter))).orElse(false) || !hasDistinctChannels(join)) {
                return false;
            }
            if (fragment.getPartitioning().equals(SINGLE_DISTRIBUTION)) {
                return true;
            }
            return switch (join.getType()) {
                case INNER, LEFT -> join.getDistributionType().equals(Optional.of(REPLICATED)) && isBuildSideReplicated(join) && readsPartitionedRows(join.getLeft());
                case RIGHT, FULL -> join.getDistributionType().equals(Optional.of(PARTITIONED)) && !isBuildSideReplicated(join) && readsPartitionedRows(join.getRight()) &&
                        (join.getType() == RIGHT || readsPartitionedRows(join.getLeft()));
            };
        }

        private boolean supportsCrossJoin(JoinNode join)
        {
            if (!join.isCrossJoin() || !join.getDistributionType().equals(Optional.of(REPLICATED))) {
                return false;
            }
            // A broadcast delivers the full build to every hash or round-robin task, and at most
            // one ProjectNode preserves row count while prepare validates its expressions and
            // remote retry policy. A probe without a scan leaves the join's filters to other
            // stages.
            if (fragment.getPartitioning().equals(FIXED_HASH_DISTRIBUTION) && isGatheredBroadcast(join.getRight())) {
                return join.getDynamicFilters().isEmpty() || !searchFrom(join.getLeft()).whereIsInstanceOfAny(TableScanNode.class).matches();
            }
            if (fragment.getPartitioning().equals(FIXED_ARBITRARY_DISTRIBUTION) && isGatheredBroadcast(join.getRight())) {
                return !searchFrom(join.getLeft()).whereIsInstanceOfAny(TableScanNode.class).matches();
            }
            // A source or connector-partitioned chain probes in the scan's split drivers, which
            // wait for nothing but the builds. Each preceding join checks its own
            // build when we prepare the left input.
            if (fragment.getPartitioning().equals(SOURCE_DISTRIBUTION) || hasFixedConnectorDistribution()) {
                Set<DynamicFilterId> filters = join.getDynamicFilters().keySet();
                return isGatheredBroadcast(join.getRight()) &&
                        isCrossJoinScanProbe(join.getLeft(), filters, union(remoteFilters, difference(crossJoinFilters, filters)), hasFixedConnectorDistribution());
            }
            // A single-node fragment has one task, and NestedLoopJoin prunes a pending probe when
            // its build finishes empty, so any single-stream build without dynamic filters is safe.
            return fragment.getPartitioning().equals(SINGLE_DISTRIBUTION) && join.getDynamicFilters().isEmpty();
        }

        private static boolean isGatheredBroadcast(PlanNode node)
        {
            if (!(node instanceof ExchangeNode gather) || !isSingleLocalGather(gather)) {
                return false;
            }
            PlanNode source = getOnlyElement(gather.getSources());
            if (source instanceof ProjectNode project) {
                source = project.getSource();
            }
            return source instanceof RemoteSourceNode remote &&
                    remote.getExchangeType() == REPLICATE &&
                    remote.getOrderingScheme().isEmpty() &&
                    remote.getSourceFragmentIds().size() == 1;
        }

        // The chain ends in a scan whose filter consumes all of the join's own dynamic filters and
        // otherwise only those of joins in the chain. A join with its own filters may reach its
        // scan through static filters and broadcast links, so the scan waits for no build that
        // scans in this stage. The scan may also consume the filters of other cross joins, which
        // the consumer check in prepare leaves to joins above this one that wait for the same
        // scan, and filters from other stages, such as the build stage that collects this join's
        // filters with task retries. As in stock, the connector bounds its wait for those.
        private static boolean isCrossJoinScanProbe(PlanNode probe, Set<DynamicFilterId> filters, Set<DynamicFilterId> otherFilters, boolean connectorPartitioned)
        {
            PlanNode source = probe;
            Set<DynamicFilterId> allowed = new HashSet<>(filters);
            while (true) {
                if (source instanceof ProjectNode || source instanceof AssignUniqueId) {
                    source = getOnlyElement(source.getSources());
                }
                else if (source instanceof AggregationNode aggregation && aggregation.getStep() == Step.PARTIAL && filters.isEmpty()) {
                    source = aggregation.getSource();
                }
                else if (source instanceof FilterNode filter && DynamicFilters.extractDynamicFilters(filter.getPredicate()).dynamicConjuncts().isEmpty()) {
                    source = filter.getSource();
                }
                else if (source instanceof JoinNode join && isScanProbeJoinLink(join, connectorPartitioned && filters.isEmpty())) {
                    allowed.addAll(join.getDynamicFilters().keySet());
                    source = join.getLeft();
                }
                else if (source instanceof ExchangeNode exchange && exchange.getScope() == LOCAL && exchange.getType() != REPLICATE && filters.isEmpty()) {
                    return exchange.getSources().stream().allMatch(child -> isCrossJoinScanProbe(child, ImmutableSet.of(), otherFilters, connectorPartitioned));
                }
                else {
                    break;
                }
            }
            if (source instanceof FilterNode filter) {
                Set<DynamicFilterId> consumed = DynamicFilters.extractDynamicFilters(filter.getPredicate()).dynamicConjuncts().stream()
                        .map(DynamicFilters.Descriptor::getId)
                        .filter(id -> !otherFilters.contains(id))
                        .collect(toImmutableSet());
                if (!consumed.containsAll(filters) || !allowed.containsAll(consumed)) {
                    return false;
                }
                source = filter.getSource();
            }
            else if (!filters.isEmpty()) {
                return false;
            }
            return source instanceof TableScanNode;
        }

        // Source fragments only have replicated joins; connector-partitioned fragments also run
        // bucket-key partitioned equi-joins whose probe scans live in the same stage.
        private static boolean isScanProbeJoinLink(JoinNode join, boolean connectorPartitioned)
        {
            if (join.getDistributionType().equals(Optional.of(REPLICATED))) {
                return join.isCrossJoin() || (!join.getCriteria().isEmpty() && (join.getType() == INNER || join.getType() == LEFT));
            }
            return connectorPartitioned &&
                    join.getDistributionType().equals(Optional.of(PARTITIONED)) &&
                    !join.getCriteria().isEmpty();
        }

        // The probe scans below a semi join or replicated hash join whose pipelines run projections,
        // unique ids, static filters, partial aggregations, nested semi or replicated inner/left
        // join probes, or local round-robin unions above them. Every nested build binds as its own
        // pipeline, so every returned scan can wait for an independent remote-replicated build
        // before opening its splits.
        private static Set<PlanNodeId> nestedLocalProbes(PlanNode probe)
        {
            return switch (probe) {
                case ProjectNode project -> nestedLocalProbes(project.getSource());
                case AssignUniqueId assign -> nestedLocalProbes(assign.getSource());
                case FilterNode filter when !containsDynamicFilter(ImmutableList.of(filter.getPredicate())) -> nestedLocalProbes(filter.getSource());
                case FilterNode filter when filter.getSource() instanceof TableScanNode -> ImmutableSet.of(filter.getSource().getId());
                case AggregationNode aggregation when aggregation.getStep() == Step.PARTIAL -> nestedLocalProbes(aggregation.getSource());
                case ExchangeNode exchange when isLocalRoundRobinUnion(exchange) -> {
                    ImmutableSet.Builder<PlanNodeId> scans = ImmutableSet.builder();
                    for (PlanNode source : exchange.getSources()) {
                        Set<PlanNodeId> leg = nestedLocalProbes(source);
                        if (leg.isEmpty()) {
                            yield ImmutableSet.of();
                        }
                        scans.addAll(leg);
                    }
                    yield scans.build();
                }
                // The nested joins the walk may step through
                case SemiJoinNode nested -> nestedLocalProbes(nested.getSource());
                case JoinNode nested when (nested.getType() == INNER || nested.getType() == LEFT) &&
                        nested.getDistributionType().equals(Optional.of(REPLICATED)) &&
                        isReplicatedBuild(nested) &&
                        !searchFrom(nested.getRight()).whereIsInstanceOfAny(TableScanNode.class).matches() -> nestedLocalProbes(nested.getLeft());
                default -> ImmutableSet.of();
            };
        }

        private static boolean isLocalRoundRobinUnion(ExchangeNode exchange)
        {
            return exchange.getScope() == LOCAL &&
                    exchange.getType() == REPARTITION &&
                    exchange.getOrderingScheme().isEmpty() &&
                    !exchange.getPartitioningScheme().isReplicateNullsAndAny() &&
                    exchange.getPartitioningScheme().getPartitioning().getHandle().equals(FIXED_ARBITRARY_DISTRIBUTION) &&
                    !exchange.getSources().isEmpty();
        }

        // An independent remote-replicated build that scans nothing in this stage and can therefore
        // complete and publish its dynamic filter before any probe scan opens. Partial aggregations
        // pushed onto a replicated build keep it scan-free and remote even though stock's
        // JoinUtils.isBuildSideReplicated stops at AggregationNode.
        private static Optional<RemoteSourceNode> replicatedRemoteBuild(PlanNode build)
        {
            PlanNode source = build instanceof ProjectNode project ? project.getSource() : build;
            if (!(source instanceof ExchangeNode exchange) || exchange.getScope() != LOCAL ||
                    !exchange.getOrderingScheme().isEmpty() || exchange.getSources().size() != 1) {
                return Optional.empty();
            }
            PlanNode input = getOnlyElement(exchange.getSources());
            while (input instanceof ProjectNode || (input instanceof AggregationNode aggregation && aggregation.getStep() == Step.PARTIAL)) {
                input = getOnlyElement(input.getSources());
            }
            return input instanceof RemoteSourceNode remote && remote.getExchangeType() == REPLICATE
                    ? Optional.of(remote)
                    : Optional.empty();
        }

        private static boolean hasReplicatedRemoteSource(PlanNode build)
        {
            return replicatedRemoteBuild(build).isPresent();
        }

        private static boolean isReplicatedBuild(JoinNode join)
        {
            return isBuildSideReplicated(join) || hasReplicatedRemoteSource(join.getRight());
        }

        // Maps each filter ID produced by a replicated join to the validated probe scans below it
        // that consume it. Returns empty if consumed by a non-scan filter or a scan outside allowedProbes.
        private Optional<ImmutableSetMultimap<DynamicFilterId, PlanNodeId>> localFilterConsumers(PlanNode probe, Set<DynamicFilterId> ids, Set<PlanNodeId> allowedProbes)
        {
            ImmutableSetMultimap.Builder<DynamicFilterId, PlanNodeId> matched = ImmutableSetMultimap.builder();
            for (PlanNode node : searchFrom(probe).where(FilterNode.class::isInstance).findAll()) {
                FilterNode filter = (FilterNode) node;
                for (var descriptor : conjuncts(filter).dynamicConjuncts()) {
                    if (!ids.contains(descriptor.getId())) {
                        continue;
                    }
                    if (!(filter.getSource() instanceof TableScanNode scan) || !allowedProbes.contains(scan.getId())) {
                        return Optional.empty();
                    }
                    matched.put(descriptor.getId(), scan.getId());
                }
            }
            return Optional.of(matched.build());
        }

        // The scan of a validated source probe that consumes the join's own filters, below any
        // static filters and broadcast links
        private static Optional<PlanNodeId> crossJoinLocalProbe(PlanNode probe)
        {
            return switch (probe) {
                case ProjectNode project -> crossJoinLocalProbe(project.getSource());
                case AssignUniqueId assign -> crossJoinLocalProbe(assign.getSource());
                case FilterNode filter when !containsDynamicFilter(ImmutableList.of(filter.getPredicate())) -> crossJoinLocalProbe(filter.getSource());
                case FilterNode filter when filter.getSource() instanceof TableScanNode scan -> Optional.of(scan.getId());
                case JoinNode link -> crossJoinLocalProbe(link.getLeft());
                default -> Optional.empty();
            };
        }

        private boolean supports(JoinNode join, JoinKeys keys)
        {
            int keyCount = keys.build().size();
            if (keyCount > 1 && (!hasDistinctSymbols(keys.probe()) ||
                    join.getCriteria().stream().anyMatch(clause -> !clause.getLeft().type().equals(clause.getRight().type())))) {
                return false;
            }

            Type type = keys.probe().getFirst().type();
            if (join.getType() == LEFT) {
                // Partitioned joins bring every build row of a key to the task its probe rows
                // reach; replicated joins deliver the full build to every task (or the sole task
                // of a single-node fragment) while each probe row reaches one task. In both cases
                // the cursor pads each probe row once when no build row matches and passes the filter.
                boolean supportedDistribution = switch (join.getDistributionType().orElse(null)) {
                    case PARTITIONED -> !isBuildSideReplicated(join) && readsPartitionedRows(join.getLeft());
                    case REPLICATED -> fragment.getPartitioning().isSingleNode() ||
                            (isReplicatedBuild(join) && readsPartitionedRows(join.getLeft()));
                    case null -> false;
                };
                return supportedDistribution &&
                        join.getDynamicFilters().isEmpty() &&
                        join.getFilter().map(filter -> !containsDynamicFilter(ImmutableList.of(filter))).orElse(true) &&
                        isOuterJoinKeys(keys) && hasDistinctChannels(join);
            }
            if (join.getType() == RIGHT || join.getType() == FULL) {
                // Both sides are partitioned on the keys, so each build row reaches exactly one task,
                // and there the one builder a probe row's keys select. Every probe of the task marks
                // the build rows it matches in a pair the join filter passes, and one outer driver
                // emits the rest once every probe has closed. A probe pipeline whose scan gets no
                // splits closes once its source has no more, so the outer driver of a task without
                // probe drivers still emits each unmatched row. A FULL join also pads each probe row,
                // so its probe rows reach one task, and no filter may drop them. A RIGHT join drops
                // the probe rows nothing matches, as an INNER join does, so it takes INNER's filters.
                return join.getDistributionType().equals(Optional.of(PARTITIONED)) && !isBuildSideReplicated(join) &&
                        join.getFilter().map(filter -> !containsDynamicFilter(ImmutableList.of(filter))).orElse(true) &&
                        isOuterJoinKeys(keys) && readsPartitionedRows(join.getRight()) && hasDistinctChannels(join) &&
                        (join.getType() == FULL
                                ? join.getDynamicFilters().isEmpty() && readsPartitionedRows(join.getLeft())
                                : keyCount == 1 ? supportsSingleKeyDynamicFilters(join, keys) : hasMultiKeyDynamicFilters(join, keys));
            }
            if (join.getType() != INNER) {
                return false;
            }
            if (keyCount > 1) {
                // Multi-key INNER joins run partitioned without a replicated build, or replicated
                // with a remote replicated build. Both require supported key types, a supported
                // join filter if present, and supported dynamic filters.
                boolean supportedDistribution = switch (join.getDistributionType().orElse(null)) {
                    case PARTITIONED -> !isBuildSideReplicated(join) &&
                            (join.getFilter().isEmpty() || supportsMultiKeyJoinFilter(join));
                    case REPLICATED -> isReplicatedBuild(join) &&
                            (join.getFilter().isEmpty() || supportsMultiKeyJoinFilter(join));
                    case null -> false;
                };
                return supportedDistribution &&
                        keys.build().stream().allMatch(symbol -> HashJoin.isSupportedKeyType(symbol.type())) &&
                        hasMultiKeyDynamicFilters(join, keys);
            }
            if (!HashJoin.isSupportedKeyType(type)) {
                return false;
            }
            // A join without filters of its own takes BIGINT's routes on any key type. A replicated
            // join on any other key type takes BIGINT's replicated routes for its own filter, which
            // collect a domain of any type. One only labeled replicated stays out.
            if (!type.equals(BIGINT) && !join.getDistributionType().equals(Optional.of(PARTITIONED)) && !join.getDynamicFilters().isEmpty() &&
                    !(join.getDistributionType().equals(Optional.of(REPLICATED)) && isReplicatedBuild(join))) {
                return false;
            }
            return type.equals(keys.build().getFirst().type()) &&
                    (join.getFilter().isEmpty() || supportsJoinFilter(join)) &&
                    supportsSingleKeyDynamicFilters(join, keys);
        }

        private static boolean hasMultiKeyDynamicFilters(JoinNode join, JoinKeys keys)
        {
            Map<DynamicFilterId, Symbol> filters = join.getDynamicFilters();
            if (filters.size() <= keys.build().size() &&
                    hasDistinctSymbols(ImmutableList.copyOf(filters.values())) &&
                    keys.build().containsAll(filters.values())) {
                return true;
            }
            return join.getFilter().isPresent() &&
                    join.getDistributionType().equals(Optional.of(REPLICATED)) &&
                    isReplicatedBuild(join) &&
                    hasDistinctSymbols(ImmutableList.copyOf(filters.values())) &&
                    filters.values().stream().allMatch(symbol -> symbol.type().isOrderable());
        }

        private boolean supportsSingleKeyDynamicFilters(JoinNode join, JoinKeys keys)
        {
            Map<DynamicFilterId, Symbol> filters = join.getDynamicFilters();
            if (filters.isEmpty()) {
                return true;
            }
            if (filters.size() == 1 && getOnlyElement(filters.values()).equals(keys.build().getFirst())) {
                return true;
            }
            // The collector publishes each extra build-column domain (for example from a range join
            // filter) to the coordinator, and to a local probe scan, both of which apply the
            // consumer's comparison operator as in stock. Without that scan, nothing in this stage
            // consumes them.
            return join.getFilter().isPresent() &&
                    hasDistinctSymbols(ImmutableList.copyOf(filters.values())) &&
                    filters.values().stream().allMatch(symbol -> symbol.type().isOrderable()) &&
                    ((join.getDistributionType().equals(Optional.of(REPLICATED)) && isReplicatedBuild(join)) ||
                            (hasRepartitionedBuild(join) && (isRepartitionedRemoteProbe(join.getLeft()) || isScanFreeJoinProbe(join.getLeft()))) ||
                            colocatedProbe(join, keys) instanceof ColocatedScans);
        }

        // One to three keys of the types the hash join supports, of one type on both sides of each clause
        private static boolean isOuterJoinKeys(JoinKeys keys)
        {
            List<Type> types = types(keys.probe());
            return types.equals(types(keys.build())) && types.size() <= 3 && types.stream().allMatch(HashJoin::isSupportedKeyType);
        }

        // A LEFT join pads a probe row in the task it reaches, so each row must reach exactly one
        // task. It comes from a repartitioned remote source or a scan split, through nodes that
        // keep each output row in the task of the rows it came from. A global aggregation emits
        // a row in every task, even one that read no rows.
        private static boolean readsPartitionedRows(PlanNode node)
        {
            return switch (node) {
                case RemoteSourceNode remote -> remote.getExchangeType() == REPARTITION;
                case TableScanNode _ -> true;
                case ProjectNode project -> readsPartitionedRows(project.getSource());
                case FilterNode filter -> readsPartitionedRows(filter.getSource());
                case AssignUniqueId unique -> readsPartitionedRows(unique.getSource());
                case TopNNode topN -> readsPartitionedRows(topN.getSource());
                case WindowNode window -> readsPartitionedRows(window.getSource());
                case AggregationNode aggregation -> !aggregation.hasEmptyGroupingSet() && readsPartitionedRows(aggregation.getSource());
                case JoinNode join -> switch (join.getType()) {
                    case INNER, LEFT -> readsPartitionedRows(join.getLeft());
                    case RIGHT, FULL -> readsPartitionedRows(join.getLeft()) && readsPartitionedRows(join.getRight());
                };
                case ExchangeNode exchange -> exchange.getScope() == LOCAL && exchange.getSources().stream().allMatch(Planning::readsPartitionedRows);
                default -> false;
            };
        }

        // Each layout names a channel once, including the build and probe inputs the join filter
        // reads side by side. A local exchange under the build can rename or reorder its inputs,
        // so the keys must still come from distinct channels of the declared types.
        private static boolean hasDistinctChannels(JoinNode join)
        {
            List<Symbol> joined = ImmutableList.<Symbol>builder().addAll(join.getRight().getOutputSymbols()).addAll(join.getLeft().getOutputSymbols()).build();
            if (!hasDistinctSymbols(joined) || !hasDistinctSymbols(join.getOutputSymbols())) {
                return false;
            }
            if (join.getRight() instanceof ExchangeNode exchange) {
                for (int i = 0; i < exchange.getSources().size(); i++) {
                    List<Symbol> inputs = exchange.getInputs().get(i);
                    if (!hasDistinctSymbols(inputs) || !types(inputs).equals(types(exchange.getOutputSymbols())) ||
                            !hasDistinctSymbols(exchange.getSources().get(i).getOutputSymbols())) {
                        return false;
                    }
                }
            }
            return true;
        }

        private boolean supportsMultiKeyJoinFilter(JoinNode join)
        {
            if (!supportsJoinFilter(join)) {
                return false;
            }
            if (join.getDistributionType().equals(Optional.of(REPLICATED))) {
                return true;
            }
            if (!isScanFreeMultiKeyJoin(join)) {
                return false;
            }
            Set<Symbol> inputs = SymbolsExtractor.extractUnique(join.getFilter().orElseThrow());
            return join.getLeft().getOutputSymbols().stream().anyMatch(inputs::contains) ||
                    (join.getRight() instanceof ExchangeNode gather && isSingleLocalGather(gather));
        }

        private boolean isScanFreeMultiKeyJoin(JoinNode join)
        {
            return join.getDistributionType().equals(Optional.of(PARTITIONED)) &&
                    (isScanFreeMultiKeySide(join.getLeft()) || isScanFreeJoinProbe(join.getLeft())) &&
                    isScanFreeMultiKeySide(join.getRight());
        }

        private boolean isScanFreeMultiKeySide(PlanNode side)
        {
            if (isRepartitionedRemoteProbe(side)) {
                return true;
            }
            if (searchFrom(side).whereIsInstanceOfAny(TableScanNode.class).matches()) {
                return false;
            }
            // A scan-free multi-key side may contain REPLICATE remotes only inside the build of a
            // validated DF-free broadcast cross join (as in TPC-DS q14b stage 1), never as a bare remote.
            return hasRepartitionedMainStream(side);
        }

        private boolean hasRepartitionedMainStream(PlanNode node)
        {
            return switch (node) {
                case RemoteSourceNode remote -> remote.getExchangeType() == REPARTITION;
                case JoinNode join when supportsCrossJoin(join) && join.getDynamicFilters().isEmpty() -> hasRepartitionedMainStream(join.getLeft());
                case TableScanNode _ -> false;
                default -> !node.getSources().isEmpty() && node.getSources().stream().allMatch(this::hasRepartitionedMainStream);
            };
        }

        private static boolean isReplicatedRemoteBuildOnScanFreeProbe(JoinNode join)
        {
            return join.getDistributionType().equals(Optional.of(REPLICATED)) &&
                    (isRepartitionedRemoteProbe(join.getLeft()) || isScanFreeReplicatedProbe(join.getLeft())) &&
                    replicatedRemoteBuild(join.getRight())
                            .filter(remote -> remote.getOrderingScheme().isEmpty() && remote.getSourceFragmentIds().size() == 1)
                            .isPresent();
        }

        private static boolean isScanFreeReplicatedProbe(PlanNode node)
        {
            return switch (node) {
                case RemoteSourceNode remote -> remote.getExchangeType() == REPARTITION;
                case JoinNode nested when nested.getDistributionType().equals(Optional.of(REPLICATED)) &&
                        !searchFrom(nested.getRight()).whereIsInstanceOfAny(TableScanNode.class).matches() -> isScanFreeReplicatedProbe(nested.getLeft());
                case SemiJoinNode nested when !searchFrom(nested.getFilteringSource()).whereIsInstanceOfAny(TableScanNode.class).matches() -> isScanFreeReplicatedProbe(nested.getSource());
                case TableScanNode _ -> false;
                default -> !node.getSources().isEmpty() && node.getSources().stream().allMatch(Planning::isScanFreeReplicatedProbe);
            };
        }

        private static boolean hasDistinctSymbols(List<Symbol> symbols)
        {
            return ImmutableSet.copyOf(symbols).size() == symbols.size();
        }

        private static boolean hasRepartitionedBuild(JoinNode join)
        {
            return join.getDistributionType().equals(Optional.of(PARTITIONED)) &&
                    join.getRight() instanceof ExchangeNode exchange && exchange.getScope() == LOCAL &&
                    exchange.getOrderingScheme().isEmpty() && exchange.getSources().size() == 1 &&
                    isRepartitionedRemoteSource(getOnlyElement(exchange.getSources()));
        }

        private static boolean isSingleLocalGather(ExchangeNode exchange)
        {
            return exchange.getScope() == LOCAL && exchange.getType() == GATHER &&
                    exchange.getPartitioningScheme().getPartitioning().getHandle().equals(SINGLE_DISTRIBUTION) &&
                    exchange.getOrderingScheme().isEmpty() && exchange.getSources().size() == 1;
        }

        private static boolean isRepartitionedRemoteSource(PlanNode node)
        {
            return node instanceof RemoteSourceNode remote && remote.getExchangeType() == REPARTITION && remote.getSourceFragmentIds().size() == 1;
        }

        private static boolean isGatheredRemoteSource(PlanNode node)
        {
            return node instanceof RemoteSourceNode remote && remote.getExchangeType() == GATHER &&
                    remote.getOrderingScheme().isEmpty() && remote.getSourceFragmentIds().size() == 1;
        }

        private StreamRequirement buildStreams(JoinNode join, JoinKeys keys)
        {
            PlanNode source = join.getRight();
            Optional<ExchangeNode> grouped = groupedFinalBuild(join, keys.build());
            if (grouped.isPresent() && hasGroupedBuildDynamicFilters(join, keys.build())) {
                source = grouped.get();
            }
            else if (colocatedAggregatedBuild(join, keys).orElse(null) instanceof ColocatedAggregatedBuild(ExchangeNode exchange, _)) {
                source = exchange;
            }
            // Other nodes that keep each row and its key on its stream, such as a final ranking, also
            // leave each builder whole partitions, and each node's own arm keeps it correct per stream.
            // The exchange must be unordered and read one repartitioned remote input unchanged, and the
            // join must follow a grouped build's rules for dynamic filters and a join filter.
            else if (localStream(join.getRight(), keys.build()).orElse(null) instanceof LocalStream(ExchangeNode exchange, List<PlanNode> path) &&
                    path.stream().allMatch(Planning::isGroupedBuildLink) &&
                    exchange.getOrderingScheme().isEmpty() && readsOneInputUnchanged(exchange) &&
                    isRepartitionedRemoteSource(getOnlyElement(exchange.getSources())) &&
                    hasGroupedBuildDynamicFilters(join, keys.build()) && filtersWithinPartition(join, keys.build())) {
                source = exchange;
            }
            // Multiple builders require an exchange hashing the exact join keys in order.
            if (source instanceof ExchangeNode exchange && exchange.getType() == REPARTITION &&
                    exchange.getPartitioningScheme().getPartitioning().equals(Partitioning.create(FIXED_HASH_DISTRIBUTION, keys.build()))) {
                return StreamRequirement.FIXED;
            }
            return StreamRequirement.SINGLE;
        }

        // An INNER or RIGHT join publishes one domain of its key (or at least one for multi-key builds). A LEFT or
        // FULL join publishes none, and so may an INNER join on any number of keys: as for a LEFT join, its builders
        // then fill no collector and no probe scan waits for them.
        private static boolean hasGroupedBuildDynamicFilters(JoinNode join, List<Symbol> keys)
        {
            return (join.getType() == LEFT || join.getType() == FULL)
                    ? join.getDynamicFilters().isEmpty()
                    : keys.size() == 1
                      ? join.getDynamicFilters().size() == 1 || (join.getType() == INNER && join.getDynamicFilters().isEmpty())
                      : !join.getDynamicFilters().isEmpty() || join.getType() == INNER;
        }

        // A probe row looks up only the partition of its key, which holds every build row with
        // that key, so the filter of a single-key INNER join sees every candidate pair there.
        private static boolean filtersWithinPartition(JoinNode join, List<Symbol> keys)
        {
            return join.getFilter().isEmpty() || (join.getType() == INNER && keys.size() == 1);
        }

        // Holds a build's path to the grouped walk's bounds: partitioned scan-free INNER joins
        // (which stay on their own build partition driver, including across non-branch spill replay),
        // and deterministic filters without dynamic filters.
        private static boolean isGroupedBuildLink(PlanNode link)
        {
            return switch (link) {
                case JoinNode join -> join.getType() == INNER &&
                        join.getDistributionType().equals(Optional.of(PARTITIONED)) &&
                        !searchFrom(join.getRight()).whereIsInstanceOfAny(TableScanNode.class).matches();
                case FilterNode filter -> isDeterministic(filter.getPredicate()) && !containsDynamicFilter(ImmutableList.of(filter.getPredicate()));
                default -> true;
            };
        }

        private static boolean readsOneInputUnchanged(ExchangeNode exchange)
        {
            return exchange.getSources().size() == 1 &&
                    getOnlyElement(exchange.getInputs()).equals(exchange.getOutputSymbols()) &&
                    getOnlyElement(exchange.getSources()).getOutputSymbols().equals(exchange.getOutputSymbols());
        }

        private record GroupedBuild(AggregationNode aggregation, ExchangeNode exchange) {}

        private record ColocatedAggregatedBuild(ExchangeNode exchange, Set<PlanNodeId> probeScans) {}

        // A FINAL grouped on the join keys, or a SINGLE distinct of them, keeps each group on its
        // exchange reader, and its builder on that reader's partition. A deterministic filter
        // above it only drops groups.
        private Optional<AggregationNode> groupedBuildAggregation(JoinNode join, List<Symbol> keys, boolean allowCrossJoin)
        {
            PlanNode aggregation = join.getRight();
            while (true) {
                if (aggregation instanceof ProjectNode project && keys.stream().allMatch(project.getAssignments()::isIdentity)) {
                    aggregation = project.getSource();
                }
                else if (aggregation instanceof FilterNode filter && isDeterministic(filter.getPredicate()) && !containsDynamicFilter(ImmutableList.of(filter.getPredicate()))) {
                    aggregation = filter.getSource();
                }
                else if (allowCrossJoin && aggregation instanceof JoinNode cross && supportsCrossJoin(cross) &&
                        cross.getDynamicFilters().isEmpty() && cross.getLeftOutputSymbols().containsAll(keys)) {
                    aggregation = cross.getLeft();
                }
                else {
                    break;
                }
            }
            if (aggregation instanceof AggregationNode grouped && grouped.getGroupingSetCount() == 1 &&
                    (grouped.getStep() == Step.FINAL || (grouped.getStep() == Step.SINGLE && grouped.getAggregations().isEmpty())) &&
                    grouped.getGroupingKeys().containsAll(keys)) {
                return Optional.of(grouped);
            }
            return Optional.empty();
        }

        private Optional<GroupedBuild> groupedBuildExchange(JoinNode join, List<Symbol> keys)
        {
            return groupedBuildAggregation(join, keys, false)
                    .flatMap(Planning::singleInputGroupedExchange);
        }

        private static Optional<GroupedBuild> singleInputGroupedExchange(AggregationNode grouped)
        {
            if (localStream(grouped.getSource(), grouped.getGroupingKeys()).orElse(null) instanceof LocalStream(ExchangeNode exchange, _) &&
                    readsOneInputUnchanged(exchange)) {
                return Optional.of(new GroupedBuild(grouped, exchange));
            }
            return Optional.empty();
        }

        // Replication detection stops at the aggregation, so the exchange must read one
        // repartitioned remote input, unchanged, or a PARTIAL over repartitioned remote
        // inputs that scans nothing in this stage. In a single-node fragment it may instead
        // read only VALUES, for a join without dynamic filters, and in a fixed connector
        // fragment the PARTIAL may read its only scan for a remote probe. Multi-key INNER joins may also
        // pass through DF-free broadcast cross joins (whose replicated build preserves each
        // probe stream's keys) and a multi-input local hash exchange whose inputs are all
        // repartitioned remotes.
        private Optional<ExchangeNode> groupedFinalBuild(JoinNode join, List<Symbol> keys)
        {
            if (!filtersWithinPartition(join, keys)) {
                return Optional.empty();
            }
            boolean multiKeyInner = join.getType() == INNER && keys.size() > 1;
            Optional<AggregationNode> aggregation = groupedBuildAggregation(join, keys, multiKeyInner);
            if (aggregation.isEmpty()) {
                return Optional.empty();
            }
            AggregationNode grouped = aggregation.get();
            Optional<ExchangeNode> singleInput = singleInputGroupedExchange(grouped)
                    .map(GroupedBuild::exchange)
                    .filter(exchange -> isRepartitionedRemoteSource(getOnlyElement(exchange.getSources())) ||
                            (getOnlyElement(exchange.getSources()) instanceof AggregationNode partial && partial.getStep() == Step.PARTIAL &&
                                    partial.getGroupingSetCount() == 1 && isRepartitionedRemoteProbe(partial.getSource())) ||
                            (fragment.getPartitioning().isSingleNode() && join.getDynamicFilters().isEmpty() &&
                                    readsOnlyValues(getOnlyElement(exchange.getSources()), grouped.getGroupingKeys())) ||
                            aggregatesOnlyBucketedScan(join, getOnlyElement(exchange.getSources())));
            if (singleInput.isPresent() || !multiKeyInner) {
                return singleInput;
            }
            if (grouped.getSource() instanceof ExchangeNode exchange &&
                    exchange.getScope() == LOCAL && exchange.getType() == REPARTITION &&
                    exchange.getOrderingScheme().isEmpty() && !exchange.getPartitioningScheme().isReplicateNullsAndAny() &&
                    partitionedOn(exchange, grouped.getGroupingKeys()) &&
                    !exchange.getSources().isEmpty() &&
                    exchange.getSources().stream().allMatch(Planning::isRepartitionedRemoteSource)) {
                return Optional.of(exchange);
            }
            return Optional.empty();
        }

        // The one task of a single-node fragment holds every VALUES row, so a build reading only
        // them is whole, and its pipelines start with the task, with no splits to admit
        private static boolean readsOnlyValues(PlanNode node, List<Symbol> keys)
        {
            return switch (node) {
                case ValuesNode _ -> true;
                case AggregationNode partial when partial.getStep() == Step.PARTIAL && partial.getGroupingSetCount() == 1 -> readsOnlyValues(partial.getSource(), keys);
                case ProjectNode project when keys.stream().allMatch(project.getAssignments()::isIdentity) -> readsOnlyValues(project.getSource(), keys);
                case FilterNode filter when isGroupedBuildLink(filter) -> readsOnlyValues(filter.getSource(), keys);
                default -> false;
            };
        }

        // A task of a fixed connector fragment reads only its buckets of the scan, and the
        // probe brings the rows of the same buckets. With a remote probe no scan waits for the
        // build, and nothing in the build applies a dynamic filter, so the build finishes alone.
        private boolean aggregatesOnlyBucketedScan(JoinNode join, PlanNode input)
        {
            if (!(input instanceof AggregationNode partial) || partial.getStep() != Step.PARTIAL || partial.getGroupingSetCount() != 1) {
                return false;
            }
            PlanNode source = partial.getSource() instanceof FilterNode filter && isGroupedBuildLink(filter) ? filter.getSource() : partial.getSource();
            return source instanceof TableScanNode scan && scan.getUseConnectorNodePartitioning().orElse(false) &&
                    hasFixedConnectorDistribution() && fragment.getPartitionedSources().equals(ImmutableList.of(scan.getId())) &&
                    join.getDistributionType().equals(Optional.of(PARTITIONED)) && isRepartitionedRemoteProbe(join.getLeft());
        }

        // A colocated leaf build whose FINAL runs on task-lifecycle readers of a LOCAL HASH
        // exchange fed by PARTIAL over the build scan, with a probe the colocated rule admits.
        // Its readers are the build drivers, one per partition, so the build is not staged.
        private Optional<ColocatedAggregatedBuild> colocatedAggregatedBuild(JoinNode join, JoinKeys keys)
        {
            Map<DynamicFilterId, Symbol> filters = join.getDynamicFilters();
            if (join.getType() != INNER || join.getFilter().isPresent() ||
                    keys.build().size() != 1 || !keys.build().getFirst().type().equals(BIGINT) ||
                    !join.getDistributionType().equals(Optional.of(PARTITIONED)) || filters.size() != 1 ||
                    !hasFixedConnectorDistribution() || !fragment.isLeaf() ||
                    !(colocatedProbeScans(join.getRight(), join.getLeft(), filters.keySet()) instanceof ColocatedScans(Set<PlanNodeId> scans))) {
                return Optional.empty();
            }
            Symbol key = keys.build().getFirst();
            return groupedBuildExchange(join, ImmutableList.of(key))
                    .filter(build -> build.aggregation().getStep() == Step.FINAL &&
                            build.aggregation().getSource() == build.exchange() &&
                            build.exchange().getOrderingScheme().isEmpty() &&
                            build.exchange().getPartitioningScheme().getPartitioning().equals(Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(key))) &&
                            getOnlyElement(build.exchange().getSources()) instanceof AggregationNode partial &&
                            partial.getStep() == Step.PARTIAL && partial.getGroupingSetCount() == 1 &&
                            partial.getGroupingKeys().contains(key) &&
                            partial.getSource() instanceof TableScanNode buildScan &&
                            buildScan.getUseConnectorNodePartitioning().orElse(false))
                    .map(build -> new ColocatedAggregatedBuild(build.exchange(), scans));
        }

        // Each stream of a LOCAL exchange hashing some of the keys holds complete groups of them,
        // since every input of the exchange hashes its rows to the same readers. The nodes between
        // keep each stream's rows and the hashed symbols: projections that are identity on them,
        // filters, mark distinct, final and single aggregations grouped on them, final rankings,
        // the probe of an inner or left join, grouping sets that all hold them, unnests that
        // replicate them, and unique ids.
        private static Optional<LocalStream> localStream(PlanNode source, List<Symbol> keys)
        {
            if (keys.isEmpty()) {
                return Optional.empty();
            }
            ImmutableList.Builder<PlanNode> path = ImmutableList.builder();
            PlanNode node = source;
            while (!(node instanceof ExchangeNode exchange)) {
                path.add(node);
                switch (node) {
                    case ProjectNode project -> node = project.getSource();
                    case FilterNode filter -> node = filter.getSource();
                    case MarkDistinctNode mark -> node = mark.getSource();
                    case AggregationNode grouped when grouped.getStep() == Step.FINAL || grouped.getStep() == Step.SINGLE -> node = grouped.getSource();
                    case TopNRankingNode ranking when !ranking.isPartial() -> node = ranking.getSource();
                    case JoinNode join when join.getType() == INNER || join.getType() == LEFT -> node = join.getLeft();
                    case GroupIdNode groupId -> node = groupId.getSource();
                    case UnnestNode unnest -> node = unnest.getSource();
                    case AssignUniqueId uniqueId -> node = uniqueId.getSource();
                    default -> {
                        return Optional.empty();
                    }
                }
            }
            if (exchange.getScope() != LOCAL || exchange.getType() != REPARTITION || exchange.getPartitioningScheme().isReplicateNullsAndAny() || !partitionedOn(exchange, keys)) {
                return Optional.empty();
            }
            Set<Symbol> hashed = exchange.getPartitioningScheme().getPartitioning().getColumns();
            List<PlanNode> links = path.build();
            if (!links.stream().allMatch(link -> preservesHashedColumns(link, hashed))) {
                return Optional.empty();
            }
            return Optional.of(new LocalStream(exchange, links));
        }

        // Whether a node between a LOCAL hash exchange and its reader keeps each row on its stream
        // and the hashed symbols unchanged, so every stream above it still holds complete groups of
        // them. localStream and hasWindowPartitionStream pass different nodes, but judge each one
        // here, following StreamPropertyDerivations.
        private static boolean preservesHashedColumns(PlanNode link, Set<Symbol> hashed)
        {
            return switch (link) {
                case ProjectNode project -> hashed.stream().allMatch(project.getAssignments()::isIdentity);
                case AggregationNode grouped -> grouped.getGroupingKeys().containsAll(hashed);
                case TopNRankingNode ranking -> ranking.getSource().getOutputSymbols().containsAll(hashed) &&
                        !hashed.contains(ranking.getRankingSymbol());
                case RowNumberNode rowNumber -> rowNumber.getSource().getOutputSymbols().containsAll(hashed) &&
                        !hashed.contains(rowNumber.getRowNumberSymbol());
                case JoinNode join -> join.getLeftOutputSymbols().containsAll(hashed);
                case WindowNode window -> window.getSource().getOutputSymbols().containsAll(hashed) &&
                        window.getWindowFunctions().keySet().stream().noneMatch(hashed::contains);
                case PatternRecognitionNode recognition -> recognition.getSource().getOutputSymbols().containsAll(hashed) &&
                        recognition.getOutputSymbols().containsAll(hashed) &&
                        recognition.getCreatedSymbols().stream().noneMatch(hashed::contains);
                case SemiJoinNode semiJoin -> semiJoin.getSource().getOutputSymbols().containsAll(hashed) &&
                        !hashed.contains(semiJoin.getSemiJoinOutput());
                // Every set copies its rows to the same stream, but a set without a grouping column
                // nulls it, so like stock only the columns common to every set stay hashed. Unlike
                // stock, V2 also requires each to keep its input symbol rather than track a rename.
                case GroupIdNode groupId -> groupId.getCommonGroupingColumns().containsAll(hashed) &&
                        hashed.stream().allMatch(symbol -> symbol.equals(groupId.getGroupingColumns().get(symbol)));
                case UnnestNode unnest -> unnest.getReplicateSymbols().containsAll(hashed);
                // Each row keeps its stream and gains an id that the exchange did not hash. Unlike
                // preservesUniqueIdGroups, the id is not a grouping key here, so the groups still
                // need this exchange.
                case AssignUniqueId uniqueId -> uniqueId.getSource().getOutputSymbols().containsAll(hashed) &&
                        !hashed.contains(uniqueId.getIdColumn());
                default -> link.getOutputSymbols().containsAll(hashed);
            };
        }

        // Compiled join filters run strictly after a key match on every HashJoinCursor path
        // (including one-sided probe-only or build-only expressions that can throw on unmatched rows).
        private static boolean supportsJoinFilter(JoinNode join)
        {
            Expression filter = join.getFilter().orElseThrow();
            if (containsDynamicFilter(ImmutableList.of(filter)) || !hasDistinctChannels(join)) {
                return false;
            }
            Set<Symbol> inputs = SymbolsExtractor.extractUnique(filter);
            return join.getLeft().getOutputSymbols().stream().anyMatch(inputs::contains) ||
                    join.getRight().getOutputSymbols().stream().anyMatch(inputs::contains);
        }

        private Preparation hashJoin(JoinNode join, StreamRequirement required)
        {
            var keys = new JoinKeys(
                    join.getCriteria().stream().map(JoinNode.EquiJoinClause::getLeft).collect(toImmutableList()),
                    join.getCriteria().stream().map(JoinNode.EquiJoinClause::getRight).collect(toImmutableList()));
            if (!supports(join, keys)) {
                return new Declined("Unsupported JoinNode at " + join.getId());
            }
            return hashJoin(join, keys, required);
        }

        private Preparation hashJoin(JoinNode join, JoinKeys keys, StreamRequirement required)
        {
            boolean zeroKey = keys.probe().isEmpty();
            StreamRequirement buildStreams = zeroKey ? StreamRequirement.SINGLE : buildStreams(join, keys);
            // The outer driver adds a stream of rows beside the probe streams
            boolean outerBuild = join.getType() == RIGHT || join.getType() == FULL;
            if (outerBuild && required != StreamRequirement.ANY) {
                return new Declined("Incompatible stream requirement above %s join %s".formatted(join.getType(), join.getId()));
            }

            Symbol key = zeroKey ? null : keys.probe().getFirst();
            boolean integer = key != null && key.type().equals(INTEGER);
            Map<DynamicFilterId, Symbol> filters = join.getDynamicFilters();
            boolean collectorReplicated = isBuildSideReplicated(join);
            boolean replicatedBuild = collectorReplicated ||
                    (join.getDistributionType().equals(Optional.of(REPLICATED)) && hasReplicatedRemoteSource(join.getRight()));
            boolean replicated = ((keys.build().size() == 1 && integer) || !filters.isEmpty()) && replicatedBuild;
            if (integer && replicated && !join.getDistributionType().equals(Optional.of(REPLICATED))) {
                return new Declined("Unsupported replicated INTEGER join at " + join.getId());
            }
            Optional<AggregationNode> streamingDistinct = Optional.empty();
            Optional<JoinDynamicFilters> dynamicFilters;
            if (filters.isEmpty()) {
                dynamicFilters = Optional.empty();
            }
            else {
                ImmutableSetMultimap<DynamicFilterId, PlanNodeId> filterConsumers = null;
                Set<PlanNodeId> localProbes = ImmutableSet.of();
                if (required != StreamRequirement.PER_SPLIT && replicated && isReplicatedRemoteBuildOnScanFreeProbe(join)) {
                    // Only other stages consume the filter. Task partition zero collects the
                    // whole replicated build for them, as stock does, for any key type the hash
                    // join reads.
                    localProbes = ImmutableSet.of();
                }
                else if (required != StreamRequirement.PER_SPLIT && replicated) {
                    // An independent remote-fed build can run before the probe scans open.
                    // Match each filter individually to the probe scans that consume it,
                    // leaving unconsumed filters coordinator-only as stock LEP does.
                    Set<PlanNodeId> probes = nestedLocalProbes(join.getLeft());
                    if (probes.isEmpty() || !hasReplicatedRemoteSource(join.getRight())) {
                        return new Declined("Unsupported replicated dynamic filter at " + join.getId());
                    }
                    Optional<ImmutableSetMultimap<DynamicFilterId, PlanNodeId>> matched = localFilterConsumers(join.getLeft(), filters.keySet(), probes);
                    if (matched.isEmpty()) {
                        return new Declined("Unsupported replicated dynamic filter at " + join.getId());
                    }
                    filterConsumers = matched.get();
                }
                else if (keys.build().size() > 1) {
                    List<Type> keyTypes = types(keys.build());
                    if (isScanFreeMultiKeyJoin(join) &&
                            (buildStreams == StreamRequirement.FIXED ||
                                    (join.getRight() instanceof ExchangeNode gather && isSingleLocalGather(gather)))) {
                        localProbes = ImmutableSet.of();
                    }
                    else if (keys.build().size() == 2 && filters.size() == 2 && buildStreams == StreamRequirement.FIXED &&
                            keyTypes.stream().allMatch(key.type()::equals) &&
                            (key.type().equals(INTEGER) || key.type().equals(BIGINT)) &&
                            join.getLeft() instanceof FilterNode filter && filter.getSource() instanceof TableScanNode scan &&
                            scan.getUseConnectorNodePartitioning().orElse(false) && supportsRemoteBuild(join, key, scan) &&
                            hasDirectKeyFilters(keys, filters, filter)) {
                        localProbes = ImmutableSet.of(scan.getId());
                    }
                    else if (required == StreamRequirement.PER_SPLIT) {
                        return new Declined("Unsupported split aggregation probe at " + join.getId());
                    }
                    else {
                        switch (colocatedProbe(join, keys)) {
                            case ColocatedScans(Set<PlanNodeId> scans) -> localProbes = scans;
                            case NotColocated(String subject) -> {
                                return new Declined("Unsupported %s at %s".formatted(subject, join.getId()));
                            }
                        }
                    }
                }
                else if (required == StreamRequirement.PER_SPLIT) {
                    if (!isSplitLocalJoinProbe(join.getLeft(), keys.probe())) {
                        return new Declined("Unsupported split aggregation probe at " + join.getId());
                    }
                    switch (colocatedProbe(join, keys)) {
                        case ColocatedScans(Set<PlanNodeId> scans) -> localProbes = scans;
                        case NotColocated(String subject) -> {
                            return new Declined("Unsupported %s at %s".formatted(subject, join.getId()));
                        }
                    }
                }
                else if (isRepartitionedRemoteProbe(join.getLeft())) {
                    // A remote source, or an aggregation or a union over repartitioned remote
                    // sources, scans nothing in this stage, so only other stages consume the filter.
                    localProbes = ImmutableSet.of();
                }
                else if (isScanFreeJoinProbe(join.getLeft())) {
                    // The join below plans its own probe. With no scan in this probe, only
                    // other stages consume the filter, as for a remote probe.
                    localProbes = ImmutableSet.of();
                }
                else if (buildStreams == StreamRequirement.FIXED && join.getLeft() instanceof AggregationNode partial && partial.getSource() instanceof FilterNode filter &&
                        filter.getSource() instanceof TableScanNode scan && partial.getStep() == Step.PARTIAL &&
                        partial.getGroupingKeys().equals(keys.probe()) && isJoinKeyFilter(key, filters, filter) &&
                        supportsRemoteBuild(join, key, scan)) {
                    localProbes = ImmutableSet.of(scan.getId());
                }
                else if (buildStreams == StreamRequirement.FIXED && join.getLeft() instanceof FilterNode filter && filter.getSource() instanceof TableScanNode scan &&
                        supportsRemoteBuild(join, key, scan) && hasDirectKeyFilters(keys, filters, filter)) {
                    localProbes = ImmutableSet.of(scan.getId());
                }
                else {
                    switch (colocatedProbe(join, keys)) {
                        case ColocatedScans(Set<PlanNodeId> scans) -> {
                            localProbes = scans;
                            streamingDistinct = streamingDistinct(join, keys);
                        }
                        case NotColocated(String subject) -> {
                            return new Declined("Unsupported %s at %s".formatted(subject, join.getId()));
                        }
                    }
                }
                ImmutableSet.Builder<DynamicFilterId> localFilters = ImmutableSet.builder();
                ImmutableSet.Builder<PlanNodeId> awaitedProbes = ImmutableSet.builder();
                for (DynamicFilterId id : filters.keySet()) {
                    Set<PlanNodeId> expected = filterConsumers != null ? filterConsumers.get(id) : localProbes;
                    if (expectedConsumers.putIfAbsent(id, expected) != null) {
                        return new Declined("Duplicate dynamic filter " + id);
                    }
                    if (!expected.isEmpty()) {
                        localFilters.add(id);
                        awaitedProbes.addAll(expected);
                    }
                }
                // Stock's LocalExecutionPlanner passes !isBuildSideReplicated(join) as the collector's
                // partitioned flag, so a partial-aggregated replicated build reports like a partitioned build.
                dynamicFilters = Optional.of(new JoinDynamicFilters(filters, localFilters.build(), awaitedProbes.build(), collectorReplicated));
            }
            Optional<SortedBounds> sortedBounds = extractSortedBounds(join);
            joinBindings.put(join.getId(), new JoinBinding(buildStreams, dynamicFilters, streamingDistinct.map(AggregationNode::getId), sortedBounds.map(SortedBounds::sortSymbol)));
            // The join partitions the rows of a local exchange on its build keys itself: the exchange's
            // producers, each prepared as the exchange would prepare it, stage into shared partition
            // builders, and a finalizer driver builds each partition. A build already partitioned
            // below an aggregation keeps one build driver per partition.
            boolean staged = buildStreams == StreamRequirement.FIXED && isBuildExchange(join.getRight(), keys.build());
            List<Prepared> builds = new ArrayList<>();
            for (PlanNode source : staged ? join.getRight().getSources() : List.of(join.getRight())) {
                Preparation build = withJoinSpill(true, true, () -> prepare(source, staged ? StreamRequirement.ANY : buildStreams));
                if (!(build instanceof Prepared prepared)) {
                    return build;
                }
                builds.add(prepared);
            }
            // Only the validated colocated probe can stream distinct keys. Its projection
            // already emits the single key, so the operator preserves the layout.
            // Defense in depth: the distinct needs each split's equal keys contiguous
            Preparation probe = streamingDistinct
                    .map(distinct -> withJoinSpill(false, false, () -> append(distinct.getSource(), required, (_, input) -> input.builder.add(
                            StreamingDistinctOperator.createOperatorFactory(input.nextOperatorId++, distinct.getId(), input.layout.channel(key))))))
                    .orElseGet(() -> prepare(join.getLeft(), required));
            if (!(probe instanceof Prepared preparedProbe)) {
                return probe;
            }
            // A spilled join would scramble an ordered probe. Probes that cannot wait for each other, one
            // per split or beside an outer driver, replay on a branch driver instead. As in stock, a join
            // without criteria spills only where the planner marks it spillable, and never with an outer
            // build: its one key leaves one partition, which spilling cannot split.
            boolean branchReplay = preparedProbe.splitDriven || preparedProbe.outerJoin.isPresent();
            boolean spillAllowed = allowJoinSpill && !preparedProbe.ordered && (!branchReplay || allowBranchReplay) &&
                    (!zeroKey || (!outerBuild && join.isSpillable().orElse(false)));
            JoinSpill spill = new JoinSpill(spillAllowed, branchReplay);
            Set<PlanNodeId> localProbes = dynamicFilters.map(JoinDynamicFilters::localProbes).orElse(ImmutableSet.of());
            // Bind the probe first, in stock's pipeline order, after registering any local build waits for its scans.
            Prepared prepared = new Prepared(session, fragment, binding -> {
                SettableFuture<Void> buildReady = binding.awaitBuild(localProbes);
                return binding.hashJoin(join, keys, builds, staged, preparedProbe.bind(binding), dynamicFilters, spill, sortedBounds, buildReady);
            });
            prepared.continuing(preparedProbe);
            if (outerBuild) {
                prepared.outerJoin = Optional.of(join);
            }
            return prepared;
        }

        // Extracts deterministic top-level AND inequality bounds on one scalar orderable build
        // symbol via stock's SortExpressionExtractor. Skipping NULL/NaN build values and stopping
        // at the first failed upper bound are sound because every extracted search expression is a
        // deterministic top-level AND conjunct of the join filter (so false or NULL makes the full
        // filter non-true), and the full residual filter still runs on every surviving pair.
        private static Optional<SortedBounds> extractSortedBounds(JoinNode join)
        {
            if (join.getFilter().isEmpty()) {
                return Optional.empty();
            }
            Optional<SortExpressionContext> context = extractSortExpression(
                    ImmutableSet.copyOf(join.getRight().getOutputSymbols()),
                    join.getFilter().orElseThrow());
            if (context.isEmpty()) {
                return Optional.empty();
            }
            Reference sortReference = (Reference) context.get().getSortExpression();
            Symbol sortSymbol = Symbol.from(sortReference);
            Type sortType = sortSymbol.type();
            if (!JoinRowFormat.isScalarOrderable(sortType)) {
                return Optional.empty();
            }
            ImmutableList.Builder<ExtractedBound> bounds = ImmutableList.builder();
            for (Expression search : context.get().getSearchExpressions()) {
                Comparison comparison = matchComparison(search);
                boolean inclusive;
                if (comparison instanceof Comparison.LessThan) {
                    inclusive = false;
                }
                else if (comparison instanceof Comparison.LessThanOrEqual) {
                    inclusive = true;
                }
                else {
                    return Optional.empty();
                }
                if (comparison.right().equals(sortReference)) {
                    Expression probeExpression = comparison.left();
                    if (!isCompatibleBoundType(sortType, probeExpression.type())) {
                        return Optional.empty();
                    }
                    bounds.add(new ExtractedBound(probeExpression, false, inclusive));
                }
                else if (comparison.left().equals(sortReference)) {
                    Expression probeExpression = comparison.right();
                    if (!isCompatibleBoundType(sortType, probeExpression.type())) {
                        return Optional.empty();
                    }
                    bounds.add(new ExtractedBound(probeExpression, true, inclusive));
                }
                else {
                    return Optional.empty();
                }
            }
            List<ExtractedBound> extracted = bounds.build();
            if (extracted.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(new SortedBounds(sortSymbol, extracted));
        }

        private static boolean isCompatibleBoundType(Type sortType, Type probeType)
        {
            return probeType.equals(sortType) || (sortType instanceof VarcharType && probeType instanceof VarcharType);
        }

        private static boolean isBuildExchange(PlanNode build, List<Symbol> keys)
        {
            return build instanceof ExchangeNode exchange &&
                    exchange.getScope() == LOCAL &&
                    exchange.getType() == REPARTITION &&
                    exchange.getOrderingScheme().isEmpty() &&
                    !exchange.getPartitioningScheme().isReplicateNullsAndAny() &&
                    exchange.getPartitioningScheme().getPartitioning().equals(Partitioning.create(FIXED_HASH_DISTRIBUTION, keys));
        }

        // Whether the probe, under optional projects, is a join with no TableScanNode anywhere
        // in its subtree, so only other stages consume its dynamic filters.
        private static boolean isScanFreeJoinProbe(PlanNode probe)
        {
            PlanNode source = probe;
            while (source instanceof ProjectNode project) {
                source = project.getSource();
            }
            return source instanceof JoinNode && !searchFrom(probe).whereIsInstanceOfAny(TableScanNode.class).matches();
        }

        private static boolean isRepartitionedRemoteProbe(PlanNode probe)
        {
            List<PlanNode> remotes = searchFrom(probe).whereIsInstanceOfAny(RemoteSourceNode.class).findAll();
            return !remotes.isEmpty() && remotes.stream().allMatch(remote -> ((RemoteSourceNode) remote).getExchangeType() == REPARTITION) &&
                    !searchFrom(probe).whereIsInstanceOfAny(TableScanNode.class).matches();
        }

        private boolean supportsRemoteBuild(JoinNode join, Symbol key, TableScanNode scan)
        {
            // Every builder runs on task-lifecycle drivers, independently of the sole scan.
            return key.type().equals(BIGINT) && join.getFilter().isEmpty() &&
                    join.getDistributionType().equals(Optional.of(PARTITIONED)) &&
                    hasFixedConnectorDistribution() && fragment.getPartitionedSources().equals(ImmutableList.of(scan.getId())) &&
                    join.getRight() instanceof ExchangeNode exchange && exchange.getScope() == LOCAL && exchange.getOrderingScheme().isEmpty() &&
                    exchange.getSources().size() == 1 && getOnlyElement(exchange.getInputs()).equals(exchange.getOutputSymbols()) &&
                    getOnlyElement(exchange.getSources()) instanceof RemoteSourceNode remote && isRepartitionedRemoteSource(remote) &&
                    exchange.getOutputSymbols().equals(remote.getOutputSymbols()) && fragment.getRemoteSourceNodes().size() == 1 &&
                    !getOnlyElement(remote.getSourceFragmentIds()).equals(fragment.getId());
        }

        private boolean hasDirectKeyFilters(JoinKeys keys, Map<DynamicFilterId, Symbol> filters, FilterNode probe)
        {
            // Only a single-key probe can also consume unrelated coordinator domains.
            var conjuncts = conjuncts(probe);
            if (!conjuncts.staticConjuncts().isEmpty() || (filters.size() > 1 && conjuncts.dynamicConjuncts().size() != filters.size())) {
                return false;
            }
            Set<DynamicFilterId> ids = new HashSet<>();
            for (var descriptor : conjuncts.dynamicConjuncts()) {
                if (!ids.add(descriptor.getId()) || !(descriptor.getInput() instanceof Reference input) ||
                        !input.type().equals(BIGINT) || descriptor.getOperator() != EQUAL || descriptor.isNullAllowed()) {
                    return false;
                }
                // Each local ID names a build key, independently of the order of the markers.
                Symbol build = filters.get(descriptor.getId());
                if (build != null && !keys.probe().get(keys.build().indexOf(build)).equals(Symbol.from(input))) {
                    return false;
                }
            }
            return ids.containsAll(filters.keySet());
        }

        private boolean hasFixedConnectorDistribution()
        {
            PartitioningHandle distribution = fragment.getPartitioning();
            return distribution.getCatalogHandle().isPresent() && !distribution.isScaleWriters() && !distribution.isSingleNode();
        }

        private boolean isJoinKeyFilter(Symbol key, Map<DynamicFilterId, Symbol> filters, FilterNode probe)
        {
            return filters.size() == 1 && DynamicFilters.isDynamicFilter(probe.getPredicate()) &&
                    conjuncts(probe).dynamicConjuncts().equals(ImmutableList.of(new DynamicFilters.Descriptor(getOnlyElement(filters.keySet()), key.toSymbolReference())));
        }

        // The probe scans that consume the dynamic filters of a join in their task, or the part of
        // the join that rules them out
        private sealed interface ColocatedProbe
                permits ColocatedScans, NotColocated {}

        private record ColocatedScans(Set<PlanNodeId> scans)
                implements ColocatedProbe {}

        private record NotColocated(String subject)
                implements ColocatedProbe {}

        // In a fragment its connector partitions, a PARTITIONED join has both inputs partitioned on
        // some of its keys, and the planner places the join's filters only on columns equal to a
        // probe key. So the domain the build of a task collects covers every match of the probe rows
        // in that task, and its probe scans can wait for the build, then read with that domain. The
        // build is gathered, or staged from a local exchange hashing exactly its keys. Nothing in the
        // build applies or collects a dynamic filter, so it never waits on a probe. It reads scans
        // the connector partitions in a leaf fragment, or the one repartitioned remote source of the
        // fragment. colocatedProbeScans keeps the wait of each probe scan live.
        private ColocatedProbe colocatedProbe(JoinNode join, JoinKeys keys)
        {
            if (colocatedAggregatedBuild(join, keys).orElse(null) instanceof ColocatedAggregatedBuild(_, Set<PlanNodeId> scans)) {
                return new ColocatedScans(scans);
            }
            if (!hasFixedConnectorDistribution() || !join.getDistributionType().equals(Optional.of(PARTITIONED))) {
                // Not a colocated join at all
                return new NotColocated(keys.build().size() == 1 ? "partitioned dynamic filter" : "JoinNode");
            }
            PlanNode build = join.getRight();
            if (!(build instanceof ExchangeNode exchange && (isSingleLocalGather(exchange) || isBuildExchange(exchange, keys.build()))) ||
                    hasDynamicFilters(build) || !readsColocatedBuild(build)) {
                return new NotColocated("partitioned dynamic filter build");
            }
            return colocatedProbeScans(build, join.getLeft(), join.getDynamicFilters().keySet());
        }

        // Whether a node of the subtree applies a dynamic filter or collects one
        private static boolean hasDynamicFilters(PlanNode node)
        {
            return searchFrom(node)
                    .where(candidate -> switch (candidate) {
                        case FilterNode filter -> containsDynamicFilter(ImmutableList.of(filter.getPredicate()));
                        case JoinNode join -> !join.getDynamicFilters().isEmpty();
                        case SemiJoinNode join -> join.getDynamicFilterId().isPresent();
                        default -> false;
                    })
                    .matches();
        }

        // Scans the connector partitions in a leaf fragment, or the fragment's one remote source,
        // repartitioned from another fragment
        private boolean readsColocatedBuild(PlanNode build)
        {
            List<PlanNode> leaves = searchFrom(build).where(node -> node.getSources().isEmpty()).findAll();
            if (leaves.stream().allMatch(leaf -> leaf instanceof TableScanNode scan && scan.getUseConnectorNodePartitioning().orElse(false))) {
                return fragment.isLeaf();
            }
            return leaves.size() == 1 && getOnlyElement(leaves) instanceof RemoteSourceNode remote && isRepartitionedRemoteSource(remote) &&
                    fragment.getRemoteSourceNodes().size() == 1 && !getOnlyElement(remote.getSourceFragmentIds()).equals(fragment.getId());
        }

        // The scans under the probe of a colocated join that wait for its build and then read with its
        // domain, or the part of the probe that rules them out. The caller has shown the build's domain
        // covers every probe row of the task, registers the wait of each scan before the scan binds,
        // and expects exactly these scans to consume each of the filters. Each scan consumes every
        // filter once, and reaches the join only through nodes that keep its wait live and add none of
        // their own: projections, unique ids, static filters and aggregations, which run in the driver
        // of the stream they read, and unordered local exchanges, whose readers are task-lifecycle
        // drivers. A join or semi join on the path would add its own wait, and a remote source scans
        // nothing here. Every scan of the build, including the probe scan of a join inside it, is
        // listed before every probe scan. The task enqueues the splits of a source only once the
        // source before it has no more, and admits leaf splits in order, so a waiting probe scan never
        // holds a leaf slot its build still needs. Past its scans, the build runs on task-lifecycle
        // drivers: the readers of a local exchange or a remote source, and the finalizers of a staged
        // build.
        private ColocatedProbe colocatedProbeScans(PlanNode build, PlanNode probe, Set<DynamicFilterId> filters)
        {
            ImmutableSet.Builder<PlanNodeId> scans = ImmutableSet.builder();
            Deque<PlanNode> links = new ArrayDeque<>();
            links.push(probe);
            while (!links.isEmpty()) {
                switch (links.pop()) {
                    case ProjectNode project -> links.push(project.getSource());
                    case AssignUniqueId unique -> links.push(unique.getSource());
                    case AggregationNode aggregation -> links.push(aggregation.getSource());
                    case ExchangeNode exchange when exchange.getScope() == LOCAL && exchange.getType() != REPLICATE && exchange.getOrderingScheme().isEmpty() -> exchange.getSources().forEach(links::push);
                    case FilterNode filter when conjuncts(filter).dynamicConjuncts().isEmpty() -> links.push(filter.getSource());
                    case FilterNode filter when filter.getSource() instanceof TableScanNode scan && scan.getUseConnectorNodePartitioning().orElse(false) -> {
                        // The scan consumes each filter of the join once
                        List<DynamicFilterId> consumed = conjuncts(filter).dynamicConjuncts().stream()
                                .map(DynamicFilters.Descriptor::getId)
                                .filter(filters::contains)
                                .collect(toImmutableList());
                        if (consumed.size() != filters.size() || !consumed.containsAll(filters)) {
                            return new NotColocated("partitioned dynamic filter consumer");
                        }
                        scans.add(scan.getId());
                    }
                    case TableScanNode _ -> {
                        return new NotColocated("partitioned dynamic filter consumer");
                    }
                    default -> {
                        return new NotColocated("partitioned dynamic filter probe");
                    }
                }
            }
            List<PlanNodeId> sources = fragment.getPartitionedSources();
            int lastBuildScan = searchFrom(build).whereIsInstanceOfAny(TableScanNode.class).findAll().stream()
                    .mapToInt(scan -> sources.indexOf(scan.getId()))
                    .max()
                    .orElse(-1);
            Set<PlanNodeId> probeScans = scans.build();
            if (!probeScans.stream().allMatch(scan -> sources.indexOf(scan) > lastBuildScan)) {
                return new NotColocated("partitioned dynamic filter source order");
            }
            return new ColocatedScans(probeScans);
        }

        // A streaming distinct over a colocated probe runs in the scan's driver, as it needs the equal
        // keys of each split contiguous. The operator reads one BIGINT key, which the projection below
        // it already emits alone. Any other aggregation in the probe prepares as it would elsewhere.
        private static Optional<AggregationNode> streamingDistinct(JoinNode join, JoinKeys keys)
        {
            if (join.getLeft() instanceof AggregationNode distinct && keys.probe().size() == 1 && keys.probe().getFirst().type().equals(BIGINT) &&
                    distinct.getStep() == Step.SINGLE && distinct.producesDistinctRows() && distinct.isStreamable() &&
                    distinct.getGroupIdSymbol().isEmpty() && distinct.getGroupingKeys().equals(keys.probe()) &&
                    distinct.getSource() instanceof ProjectNode project && project.isIdentity() && project.getOutputSymbols().equals(distinct.getGroupingKeys()) &&
                    project.getSource() instanceof FilterNode filter && filter.getSource() instanceof TableScanNode) {
                return Optional.of(distinct);
            }
            return Optional.empty();
        }

        // Keeps each connector-partitioned split in its own driver and preserves the join keys from the scan.
        private static boolean isSplitLocalJoinProbe(PlanNode probe, List<Symbol> keys)
        {
            List<Symbol> current = keys;
            PlanNode node = probe;
            while (true) {
                switch (node) {
                    case ProjectNode project -> {
                        ImmutableList.Builder<Symbol> mapped = ImmutableList.builderWithExpectedSize(current.size());
                        for (Symbol key : current) {
                            if (!(project.getAssignments().get(key) instanceof Reference reference)) {
                                return false;
                            }
                            mapped.add(Symbol.from(reference));
                        }
                        current = mapped.build();
                        node = project.getSource();
                    }
                    case FilterNode filter -> node = filter.getSource();
                    case TableScanNode scan -> {
                        return scan.getUseConnectorNodePartitioning().orElse(false) &&
                                scan.getOutputSymbols().containsAll(current);
                    }
                    default -> {
                        return false;
                    }
                }
            }
        }

        private static boolean supports(UnnestNode node)
        {
            if (node.getOrdinalitySymbol().filter(symbol -> !symbol.type().equals(BIGINT)).isPresent() ||
                    !hasDistinctSymbols(node.getOutputSymbols())) {
                return false;
            }
            List<Symbol> sourceOutputs = node.getSource().getOutputSymbols();
            for (UnnestNode.Mapping mapping : node.getMappings()) {
                Symbol input = mapping.getInput();
                if (!sourceOutputs.contains(input)) {
                    return false;
                }
                List<Symbol> outputs = mapping.getOutputs();
                if (input.type() instanceof ArrayType array) {
                    Type element = array.getElementType();
                    if (element instanceof RowType row) {
                        List<RowType.Field> fields = row.getFields();
                        if (outputs.size() != fields.size()) {
                            return false;
                        }
                        for (int i = 0; i < fields.size(); i++) {
                            if (!outputs.get(i).type().equals(fields.get(i).getType())) {
                                return false;
                            }
                        }
                    }
                    else if (outputs.size() != 1 || !outputs.getFirst().type().equals(element)) {
                        return false;
                    }
                }
                else if (input.type() instanceof MapType map) {
                    if (outputs.size() != 2 ||
                            !outputs.get(0).type().equals(map.getKeyType()) ||
                            !outputs.get(1).type().equals(map.getValueType())) {
                        return false;
                    }
                }
                else {
                    return false;
                }
            }
            return true;
        }

        private static boolean supports(GroupIdNode node)
        {
            if (node.getGroupingSets().isEmpty() || !node.getGroupIdSymbol().type().equals(BIGINT) ||
                    !hasDistinctSymbols(node.getOutputSymbols())) {
                return false;
            }
            for (var set : node.getGroupingSets()) {
                if (!hasDistinctSymbols(set)) {
                    return false;
                }
                for (Symbol output : set) {
                    Symbol input = node.getGroupingColumns().get(output);
                    if (input == null || !output.type().equals(input.type())) {
                        return false;
                    }
                }
            }
            return true;
        }

        private static boolean supports(MarkDistinctNode node)
        {
            Set<Symbol> inputs = ImmutableSet.copyOf(node.getSource().getOutputSymbols());
            return !node.getDistinctSymbols().isEmpty() &&
                    node.getMarkerSymbol().type().equals(BOOLEAN) &&
                    inputs.size() == node.getSource().getOutputSymbols().size() &&
                    inputs.containsAll(node.getDistinctSymbols()) &&
                    hasDistinctSymbols(node.getOutputSymbols());
        }

        private static boolean supports(DistinctLimitNode node)
        {
            Set<Symbol> inputs = ImmutableSet.copyOf(node.getSource().getOutputSymbols());
            return node.getLimit() >= 0 &&
                    !node.getDistinctSymbols().isEmpty() &&
                    inputs.size() == node.getSource().getOutputSymbols().size() &&
                    inputs.containsAll(node.getDistinctSymbols()) &&
                    hasDistinctSymbols(node.getOutputSymbols());
        }

        private boolean supportsStreamingAggregation(AggregationNode node)
        {
            if (node.getStep() != Step.SINGLE || !node.isStreamable() ||
                    node.getGroupingKeys().isEmpty() || node.getGroupIdSymbol().isPresent() ||
                    !hasDistinctSymbols(node.getOutputSymbols()) || !(preservesUniqueIdGroups(node, false, false) || preservesRankingPartitions(node))) {
                return false;
            }
            for (var entry : node.getAggregations().entrySet()) {
                if (!supportsStreamingCall(entry.getKey(), entry.getValue())) {
                    return false;
                }
            }
            return true;
        }

        private static boolean preservesUniqueIdGroups(AggregationNode node, boolean allowCrossJoin, boolean zeroKeyJoins)
        {
            // Every row from AssignUniqueId carries a task-wide disjoint id on its driver, so all
            // rows of a group stay on one driver through filters, identity projections, and
            // INNER/LEFT join probes without crossing a local exchange or stacked AssignUniqueId
            // (non-branch spill replay keeps each driver's rows on that driver, and split-driven
            // branch replay is disabled above SINGLE aggregations). Cross joins can interleave
            // probe rows across build rows, so only hash aggregations (allowCrossJoin == true)
            // walk through them, while streaming aggregations require equi-joins (or zero-key
            // joins on the general streaming path).
            Set<Symbol> keys = ImmutableSet.copyOf(node.getGroupingKeys());
            PlanNode current = node.getSource();
            while (true) {
                switch (current) {
                    case AssignUniqueId uniqueId -> {
                        return uniqueId.getIdColumn().type().equals(BIGINT) && keys.contains(uniqueId.getIdColumn());
                    }
                    case FilterNode filter -> current = filter.getSource();
                    case ProjectNode project -> {
                        Set<Symbol> nextKeys = keys.stream()
                                .filter(project.getAssignments()::isIdentity)
                                .collect(toImmutableSet());
                        if (nextKeys.isEmpty()) {
                            return false;
                        }
                        keys = nextKeys;
                        current = project.getSource();
                    }
                    case JoinNode join when (join.getType() == INNER || join.getType() == LEFT) &&
                            ((allowCrossJoin && join.isCrossJoin()) || !join.getCriteria().isEmpty() || (zeroKeyJoins && !join.isCrossJoin())) -> {
                        Set<Symbol> leftOutputs = ImmutableSet.copyOf(join.getLeftOutputSymbols());
                        Set<Symbol> nextKeys = keys.stream()
                                .filter(leftOutputs::contains)
                                .collect(toImmutableSet());
                        if (nextKeys.isEmpty()) {
                            return false;
                        }
                        keys = nextKeys;
                        current = join.getLeft();
                    }
                    default -> {
                        return false;
                    }
                }
            }
        }

        private static boolean preservesRankingPartitions(AggregationNode node)
        {
            // A final TopNRanking emits only at finish, draining one partition at a time, and the
            // planner keeps each partition in one stream. Filters and identity projections keep that
            // order, so all rows of a key equal to the partition arrive contiguously in one driver.
            Set<Symbol> keys = ImmutableSet.copyOf(node.getGroupingKeys());
            PlanNode current = node.getSource();
            while (true) {
                switch (current) {
                    case TopNRankingNode ranking -> {
                        return !ranking.isPartial() && ImmutableSet.copyOf(ranking.getPartitionBy()).equals(keys);
                    }
                    case FilterNode filter -> current = filter.getSource();
                    case ProjectNode project when keys.stream().allMatch(project.getAssignments()::isIdentity) -> current = project.getSource();
                    default -> {
                        return false;
                    }
                }
            }
        }

        private static boolean supportsStreamingCall(Symbol output, Aggregation call)
        {
            // The streaming operator reads borrowed batches and copies only its group keys.
            // Admit only calls whose state keeps no reference to its arguments.
            if (call.getMask().isPresent() || !isSimpleAggregation(call)) {
                return false;
            }
            ResolvedFunction function = call.getResolvedFunction();
            BoundSignature signature = function.signature();
            return function.name().equals(builtinFunctionName("bool_or")) &&
                    signature.getArgumentTypes().equals(ImmutableList.of(BOOLEAN)) &&
                    signature.getReturnType().equals(BOOLEAN) &&
                    output.type().equals(BOOLEAN) &&
                    call.getArguments().stream().map(Expression::type).toList().equals(ImmutableList.of(BOOLEAN));
        }

        private boolean supports(AggregationNode node)
        {
            if (node.getGroupingSetCount() > 1) {
                return supportsGroupingSets(node);
            }
            if (node.getAggregations().isEmpty() && (!node.producesDistinctRows() || node.getStep() == Step.INTERMEDIATE)) {
                return false;
            }
            return (node.getStep() == Step.PARTIAL || node.getStep() == Step.FINAL ||
                    (node.getStep() == Step.INTERMEDIATE && !node.getGroupingKeys().isEmpty()) ||
                    (node.getStep() == Step.SINGLE && (preservesSplitGroups(node) || localStream(node.getSource(), node.getGroupingKeys()).isPresent()))) &&
                    node.getGroupingKeys().isEmpty() == node.hasEmptyGroupingSet() &&
                    node.getGroupIdSymbol().isEmpty() &&
                    (!node.isStreamable() || isBoundedStreamingDistinct(node)) &&
                    (node.getAggregations().entrySet().stream().allMatch(entry -> supports(node, entry.getKey(), entry.getValue())) ||
                            supportsMixedDistinct(node) || supportsGlobalMixedDistinct(node) ||
                            supportsMaskedPartial(node) || supportsBatchExtrema(node) || supportsBatchGroupedMixedDistinct(node));
        }

        // Decorrelation aggregates a VALUES input in one step even in a partitioned fragment,
        // and any single-node fragment can run a single-step global aggregation on one stream.
        private boolean supportsSingleGlobal(AggregationNode node)
        {
            if ((!fragment.getPartitioning().isSingleNode() && !(node.getSource() instanceof ValuesNode)) ||
                    node.getStep() != Step.SINGLE || !node.getGroupingKeys().isEmpty() ||
                    !node.hasEmptyGroupingSet() || node.getGroupingSetCount() != 1 ||
                    node.getGroupIdSymbol().isPresent() || node.isStreamable() ||
                    node.getAggregations().isEmpty() || !hasDistinctSymbols(node.getOutputSymbols())) {
                return false;
            }
            var inputs = ImmutableSet.copyOf(node.getSource().getOutputSymbols());
            if (inputs.size() != node.getSource().getOutputSymbols().size()) {
                return false;
            }
            for (var entry : node.getAggregations().entrySet()) {
                if (!supportsSingleGlobalCall(inputs, entry.getKey(), entry.getValue())) {
                    return false;
                }
            }
            return true;
        }

        private static boolean supportsSingleGlobalCall(Set<Symbol> inputs, Symbol output, Aggregation aggregation)
        {
            if (!isSimpleAggregation(aggregation)) {
                return false;
            }
            ResolvedFunction function = aggregation.getResolvedFunction();
            List<Type> arguments = function.signature().getArgumentTypes();
            if (function.functionKind() != FunctionKind.AGGREGATE ||
                    !output.type().equals(function.signature().getReturnType()) ||
                    !aggregation.getArguments().stream().map(Expression::type).toList().equals(arguments) ||
                    aggregation.getArguments().stream().map(Symbol::from).anyMatch(symbol -> !inputs.contains(symbol)) ||
                    aggregation.getMask().filter(mask -> !mask.type().equals(BOOLEAN) || !inputs.contains(mask)).isPresent()) {
                return false;
            }
            if (AGGREGATES.containsEntry(function.name(), arguments) ||
                    (function.name().equals(builtinFunctionName("count")) && arguments.size() <= 1)) {
                return true;
            }
            if (arguments.size() != 1) {
                return false;
            }
            Type input = arguments.getFirst();
            boolean extrema = function.name().equals(builtinFunctionName("min")) || function.name().equals(builtinFunctionName("max"));
            if (input instanceof DecimalType) {
                return DECIMAL_AGGREGATES.contains(function.name()) || extrema;
            }
            return (input.equals(DATE) || FIXED_WIDTH_EXTREMA.contains(input)) && extrema;
        }

        private boolean supportsGroupingSets(AggregationNode node)
        {
            List<Symbol> keys = node.getGroupingKeys();
            var calls = node.getAggregations();
            if ((node.getStep() != Step.PARTIAL && node.getStep() != Step.FINAL) || !node.getPreGroupedSymbols().isEmpty() ||
                    !node.hasEmptyGroupingSet() || !node.hasNonEmptyGroupingSet() || keys.size() < 2 ||
                    node.getGroupIdSymbol().isEmpty() || !node.getGroupIdSymbol().orElseThrow().type().equals(BIGINT) ||
                    node.getGlobalGroupingSets().stream().anyMatch(id -> id < 0 || id >= node.getGroupingSetCount()) ||
                    calls.isEmpty() || calls.size() > 7 ||
                    !hasDistinctSymbols(node.getOutputSymbols())) {
                return false;
            }
            // Decimal SUM and AVG serialize different states into the same SQL type.
            var name = calls.values().iterator().next().getResolvedFunction().name();
            for (var entry : calls.entrySet()) {
                if (!entry.getValue().getResolvedFunction().name().equals(name) ||
                        !supportsGroupingSetCall(node, entry.getKey(), entry.getValue())) {
                    return false;
                }
            }
            List<Symbol> inputs = calls.values().stream()
                    .flatMap(call -> call.getArguments().stream())
                    .map(Symbol::from)
                    .collect(toImmutableList());
            var layout = ImmutableList.<Symbol>builder().addAll(keys).addAll(inputs).build();
            if (!hasDistinctSymbols(layout)) {
                return false;
            }

            var hash = Partitioning.create(FIXED_HASH_DISTRIBUTION, keys);
            if (node.getStep() == Step.PARTIAL) {
                var output = fragment.getOutputPartitioningScheme();
                if (fragment.getRoot() != node || !output.getPartitioning().equals(hash) || output.isReplicateNullsAndAny() ||
                        !output.getOutputLayout().equals(node.getOutputSymbols()) ||
                        !(node.getSource() instanceof GroupIdNode groups) || !groups.getGroupIdSymbol().equals(node.getGroupIdSymbol().orElseThrow()) ||
                        !ImmutableSet.copyOf(groups.getAggregationArguments()).equals(ImmutableSet.copyOf(inputs)) ||
                        !ImmutableSet.copyOf(groups.getOutputSymbols()).equals(ImmutableSet.copyOf(layout)) ||
                        groups.getGroupingSets().size() != node.getGroupingSetCount()) {
                    return false;
                }
                // Only this fragment can compare each default ID with the set it expands.
                for (int id = 0; id < node.getGroupingSetCount(); id++) {
                    if (groups.getGroupingSets().get(id).isEmpty() != node.getGlobalGroupingSets().contains(id)) {
                        return false;
                    }
                }
                return true;
            }

            // The remote hash assigns each group to one task. Keep the full
            // key, including the group ID, in the local hash. Unlike the raw
            // GroupId arguments, the states must cross both exchanges in call order.
            return fragment.getPartitioning().equals(FIXED_HASH_DISTRIBUTION) &&
                    node.getSource() instanceof ExchangeNode exchange && exchange.getScope() == LOCAL && exchange.getType() == REPARTITION &&
                    exchange.getPartitioningScheme().getPartitioning().equals(hash) && exchange.getOutputSymbols().equals(layout) &&
                    exchange.getInputs().equals(ImmutableList.of(layout)) &&
                    getOnlyElement(exchange.getSources()) instanceof RemoteSourceNode remote && isRepartitionedRemoteSource(remote) &&
                    remote.getOutputSymbols().equals(layout);
        }

        private static boolean supportsGroupingSetCall(AggregationNode node, Symbol output, Aggregation call)
        {
            if (!supports(node, output, call)) {
                return false;
            }
            var function = call.getResolvedFunction();
            var arguments = function.signature().getArgumentTypes();
            Type state;
            Type result;
            if (function.name().equals(builtinFunctionName("count")) && arguments.isEmpty() && node.getAggregations().size() == 1) {
                state = BIGINT;
                result = BIGINT;
            }
            else if (function.name().equals(builtinFunctionName("avg")) && arguments.equals(ImmutableList.of(BIGINT))) {
                state = BIGINT_AVERAGE_STATE;
                result = DOUBLE;
            }
            else if (arguments.size() == 1 && arguments.getFirst() instanceof DecimalType decimal) {
                // Decimal sums keep one VARBINARY state at any precision. They accumulate into
                // primitive LongBigArray and ByteBigArray state without retaining borrowed batch buffers.
                state = VARBINARY;
                if (function.name().equals(builtinFunctionName("avg")) && decimal.isShort()) {
                    result = decimal;
                }
                else if (function.name().equals(builtinFunctionName("sum"))) {
                    result = createDecimalType(38, decimal.getScale());
                }
                else {
                    return false;
                }
            }
            else if (function.name().equals(builtinFunctionName("sum")) && arguments.equals(ImmutableList.of(BIGINT))) {
                state = BIGINT;
                result = BIGINT;
            }
            else {
                return false;
            }
            return function.signature().getReturnType().equals(result) &&
                    output.type().equals(node.getStep() == Step.PARTIAL ? state : result) &&
                    (node.getStep() == Step.PARTIAL || getOnlyElement(call.getArguments()).type().equals(state));
        }

        private static boolean supportsMaskedPartial(AggregationNode node)
        {
            if (node.getStep() != Step.PARTIAL || !node.getPreGroupedSymbols().isEmpty() || !hasDistinctSymbols(node.getOutputSymbols())) {
                return false;
            }
            var inputs = ImmutableSet.copyOf(node.getSource().getOutputSymbols());
            if (inputs.size() != node.getSource().getOutputSymbols().size() || !inputs.containsAll(node.getGroupingKeys())) {
                return false;
            }

            // FILTER has already been lowered to a boolean input. Each call binds its
            // own mask, even when several calls read the same raw argument.
            for (var entry : node.getAggregations().entrySet()) {
                var call = entry.getValue();
                var function = call.getResolvedFunction();
                if (!isSimpleAggregation(call) || function.functionKind() != FunctionKind.AGGREGATE ||
                        !entry.getKey().type().equals(MASKED_PARTIAL_STATES.get(function.signature()))) {
                    return false;
                }
                if (call.getArguments().isEmpty()) {
                    // count(*) includes rows rejected by every mask.
                    if (call.getMask().isPresent()) {
                        return false;
                    }
                    continue;
                }
                var input = Symbol.from(getOnlyElement(call.getArguments()));
                if (!input.type().equals(BIGINT) || !inputs.contains(input) ||
                        call.getMask().filter(mask -> mask.type().equals(BOOLEAN) && inputs.contains(mask)).isEmpty()) {
                    return false;
                }
            }
            return true;
        }

        private static boolean supportsBatchExtrema(AggregationNode node)
        {
            if (node.getStep() != Step.PARTIAL && node.getStep() != Step.FINAL) {
                return false;
            }
            boolean grouped = !node.getGroupingKeys().isEmpty();
            for (var entry : node.getAggregations().entrySet()) {
                Aggregation call = entry.getValue();
                if (supports(node, entry.getKey(), call)) {
                    continue;
                }
                // min and max of one value have a single state serialized as the value's type,
                // so the raw input, the state on both sides of the exchange and the result share it.
                // Fixed-width and decimal extrema store a primitive or immutable Int128
                // in InOut state without retaining borrowed batch blocks or slices.
                // Grouped varchar extrema use VarcharExtremaAccumulatorFactory, which
                // copies each retained slice out of the borrowed batch buffer.
                CatalogSchemaFunctionName name = call.getResolvedFunction().name();
                BoundSignature signature = call.getResolvedFunction().signature();
                Type type = entry.getKey().type();
                if (call.getMask().isPresent() || !isSimpleAggregation(call) ||
                        call.getResolvedFunction().functionKind() != FunctionKind.AGGREGATE ||
                        (!name.equals(builtinFunctionName("min")) && !name.equals(builtinFunctionName("max"))) ||
                        (!FIXED_WIDTH_EXTREMA.contains(type) && !(type instanceof DecimalType) && !(grouped && type instanceof VarcharType)) ||
                        !signature.getArgumentTypes().equals(ImmutableList.of(type)) || !signature.getReturnType().equals(type) ||
                        !call.getArguments().stream().map(Expression::type).toList().equals(ImmutableList.of(type))) {
                    return false;
                }
            }
            return true;
        }

        private static boolean supportsBatchGroupedMixedDistinct(AggregationNode node)
        {
            // Grouped mixed DISTINCT counts deduplicated values under one mask and takes
            // any_value of the remaining results under a second, shared mask. Fixed-width,
            // decimal and date any_value do not retain borrowed input; grouped varchar
            // any_value uses VarcharExtremaAccumulatorFactory, which copies on retain.
            boolean partial = node.getStep() == Step.PARTIAL;
            if (node.getGroupingKeys().isEmpty() || (!partial && node.getStep() != Step.FINAL) || !hasDistinctSymbols(node.getOutputSymbols())) {
                return false;
            }
            var calls = node.getAggregations();
            var anyValue = builtinFunctionName("any_value");
            var firstValue = calls.values().stream().filter(call -> call.getResolvedFunction().name().equals(anyValue)).findFirst();
            if (firstValue.isEmpty()) {
                return false;
            }
            var inputs = ImmutableSet.copyOf(node.getSource().getOutputSymbols());
            if (inputs.size() != node.getSource().getOutputSymbols().size() || !inputs.containsAll(node.getGroupingKeys())) {
                return false;
            }
            var valueMask = firstValue.orElseThrow().getMask();
            boolean hasCount = false;
            for (var entry : calls.entrySet()) {
                Aggregation call = entry.getValue();
                ResolvedFunction function = call.getResolvedFunction();
                if (!isSimpleAggregation(call) || function.functionKind() != FunctionKind.AGGREGATE ||
                        call.getArguments().size() != 1 || function.signature().getArgumentTypes().size() != 1) {
                    return false;
                }
                Symbol input = Symbol.from(getOnlyElement(call.getArguments()));
                if (!inputs.contains(input)) {
                    return false;
                }
                var mask = call.getMask();
                if (mask.isPresent() != partial || mask.stream().anyMatch(symbol -> !symbol.type().equals(BOOLEAN) || !inputs.contains(symbol))) {
                    return false;
                }
                Type rawType = function.signature().getArgumentTypes().getFirst();
                if (function.name().equals(builtinFunctionName("count"))) {
                    Type expectedInput = partial ? rawType : BIGINT;
                    if (hasCount || !entry.getKey().type().equals(BIGINT) || !function.signature().getReturnType().equals(BIGINT) ||
                            (!FIXED_WIDTH_EXTREMA.contains(rawType) && !(rawType instanceof DecimalType) && !rawType.equals(DATE) && !(rawType instanceof VarcharType)) ||
                            !input.type().equals(expectedInput) || (partial && mask.equals(valueMask))) {
                        return false;
                    }
                    hasCount = true;
                }
                else if (function.name().equals(anyValue)) {
                    Type type = entry.getKey().type();
                    if ((!FIXED_WIDTH_EXTREMA.contains(type) && !(type instanceof DecimalType) && !type.equals(DATE) && !(type instanceof VarcharType)) ||
                            !function.signature().getReturnType().equals(type) || !rawType.equals(type) ||
                            !input.type().equals(type) || !mask.equals(valueMask)) {
                        return false;
                    }
                }
                else {
                    return false;
                }
            }
            return hasCount;
        }

        private static boolean supportsGlobalMixedDistinct(AggregationNode node)
        {
            // Global mixed DISTINCT counts deduplicated values under one mask and takes
            // any_value of the remaining results under a second, shared mask. The calls
            // bind the stock accumulators with the mask channels. Count and fixed-width,
            // decimal and DATE any_value store primitive or immutable Int128 values in
            // InOut and keep no view of their input. VARCHAR any_value would.
            boolean partial = node.getStep() == Step.PARTIAL;
            if (!node.getGroupingKeys().isEmpty() || (!partial && node.getStep() != Step.FINAL) || !hasDistinctSymbols(node.getOutputSymbols())) {
                return false;
            }
            var calls = node.getAggregations();
            var anyValue = builtinFunctionName("any_value");
            var firstValue = calls.values().stream().filter(call -> call.getResolvedFunction().name().equals(anyValue)).findFirst();
            if (firstValue.isEmpty()) {
                return false;
            }
            var inputs = ImmutableSet.copyOf(node.getSource().getOutputSymbols());
            if (inputs.size() != node.getSource().getOutputSymbols().size()) {
                return false;
            }
            var valueMask = firstValue.orElseThrow().getMask();
            boolean hasCount = false;
            for (var entry : calls.entrySet()) {
                Aggregation call = entry.getValue();
                ResolvedFunction function = call.getResolvedFunction();
                if (!isSimpleAggregation(call) || function.functionKind() != FunctionKind.AGGREGATE ||
                        call.getArguments().size() != 1 || function.signature().getArgumentTypes().size() != 1) {
                    return false;
                }
                Symbol input = Symbol.from(getOnlyElement(call.getArguments()));
                if (!inputs.contains(input)) {
                    return false;
                }
                var mask = call.getMask();
                if (mask.isPresent() != partial || mask.stream().anyMatch(symbol -> !symbol.type().equals(BOOLEAN) || !inputs.contains(symbol))) {
                    return false;
                }
                Type rawType = function.signature().getArgumentTypes().getFirst();
                if (function.name().equals(builtinFunctionName("count"))) {
                    Type expectedInput = partial ? rawType : BIGINT;
                    if (hasCount || !entry.getKey().type().equals(BIGINT) || !function.signature().getReturnType().equals(BIGINT) ||
                            (!FIXED_WIDTH_EXTREMA.contains(rawType) && !(rawType instanceof DecimalType) && !rawType.equals(DATE) && !rawType.equals(VARCHAR)) ||
                            !input.type().equals(expectedInput) || (partial && mask.equals(valueMask))) {
                        return false;
                    }
                    hasCount = true;
                }
                else if (function.name().equals(anyValue)) {
                    Type type = entry.getKey().type();
                    if ((!FIXED_WIDTH_EXTREMA.contains(type) && !(type instanceof DecimalType) && !type.equals(DATE)) ||
                            !function.signature().getReturnType().equals(type) || !rawType.equals(type) ||
                            !input.type().equals(type) || !mask.equals(valueMask)) {
                        return false;
                    }
                }
                else {
                    return false;
                }
            }
            return hasCount;
        }

        private static boolean supportsMixedDistinct(AggregationNode node)
        {
            // The mixed DISTINCT rewrite counts deduplicated values under one mask.
            // All other results use a second, shared mask. Neither mask crosses the exchange.
            // Other value types, including VARCHAR, take the grouped mixed DISTINCT rule.
            boolean partial = node.getStep() == Step.PARTIAL;
            if (node.getGroupingKeys().isEmpty() || (!partial && node.getStep() != Step.FINAL)) {
                return false;
            }
            var calls = node.getAggregations();
            var anyValue = builtinFunctionName("any_value");
            var firstValue = calls.values().stream().filter(call -> call.getResolvedFunction().name().equals(anyValue)).findFirst();
            if (firstValue.isEmpty()) {
                return false;
            }
            var inputs = node.getSource().getOutputSymbols();
            var valueMask = firstValue.orElseThrow().getMask();
            boolean hasCount = false;
            for (var entry : calls.entrySet()) {
                Aggregation call = entry.getValue();
                ResolvedFunction function = call.getResolvedFunction();
                // For these calls the raw argument, serialized state and result have the same type.
                Type type = entry.getKey().type();
                if (call.isDistinct() || call.getFilter().isPresent() || call.getOrderingScheme().isPresent() ||
                        (!type.equals(BIGINT) && !type.equals(DOUBLE)) ||
                        !function.signature().getReturnType().equals(type) ||
                        !function.signature().getArgumentTypes().equals(ImmutableList.of(type)) ||
                        !(getOnlyElement(call.getArguments()) instanceof Reference input) || !input.type().equals(type) || !inputs.contains(Symbol.from(input))) {
                    return false;
                }
                var mask = call.getMask();
                if (mask.isPresent() != partial || mask.stream().anyMatch(symbol -> !symbol.type().equals(BOOLEAN) || !inputs.contains(symbol))) {
                    return false;
                }
                if (function.name().equals(builtinFunctionName("count"))) {
                    if (hasCount || !type.equals(BIGINT) || (partial && mask.equals(valueMask))) {
                        return false;
                    }
                    hasCount = true;
                }
                else if (!function.name().equals(anyValue) || !mask.equals(valueMask)) {
                    return false;
                }
            }
            return hasCount;
        }

        // Stock streams a key-only distinct over input grouped on its keys, holding only the
        // current group. Unless a ranking groups that input, V2 binds it as a hash distinct, which
        // holds every key and charges them to the operator's memory. A hash aggregation below it in the same stream must already
        // hold all its keys, so the distinct never holds more. Grouping sets on the path can null
        // some keys and multiply their combinations, so a path through them does not count.
        private static boolean isBoundedStreamingDistinct(AggregationNode node)
        {
            return node.getStep() == Step.SINGLE && node.getAggregations().isEmpty() &&
                    localStream(node.getSource(), node.getGroupingKeys()).stream()
                            .map(LocalStream::path)
                            .filter(path -> path.stream().noneMatch(GroupIdNode.class::isInstance))
                            .flatMap(List::stream)
                            .anyMatch(link -> link instanceof AggregationNode grouped && !grouped.isStreamable() && grouped.getGroupingKeys().containsAll(node.getGroupingKeys()));
        }

        private static boolean preservesSplitGroups(AggregationNode node)
        {
            // AddLocalExchanges established complete groups before fragmentation.
            // Preserve its per-split stream through the probe and optional projections.
            // The connector distribution alone does not imply one split per partition.
            if (node.getAggregations().size() != 1 || !node.getPreGroupedSymbols().isEmpty()) {
                return false;
            }
            JoinNode join;
            if (node.getSource() instanceof ProjectNode project && project.getSource() instanceof JoinNode projected) {
                if (!node.getGroupingKeys().stream().allMatch(project.getAssignments()::isIdentity)) {
                    return false;
                }
                join = projected;
            }
            else if (node.getSource() instanceof JoinNode direct) {
                join = direct;
            }
            else {
                return false;
            }
            if (join.getType() != INNER || join.getCriteria().size() != 1 || join.getDynamicFilters().isEmpty()) {
                return false;
            }
            var key = getOnlyElement(join.getCriteria()).getLeft();
            return join.getLeftOutputSymbols().contains(key) &&
                    node.getGroupingKeys().contains(key) &&
                    node.getSource().getOutputSymbols().containsAll(node.getGroupingKeys());
        }

        private static boolean isSimpleAggregation(Aggregation aggregation)
        {
            return !aggregation.isDistinct() && aggregation.getOrderingScheme().isEmpty() && aggregation.getFilter().isEmpty() &&
                    aggregation.getArguments().stream().allMatch(Reference.class::isInstance);
        }

        private static boolean supports(AggregationNode node, Symbol output, Aggregation aggregation)
        {
            if (aggregation.getMask().isPresent() || !isSimpleAggregation(aggregation)) {
                return false;
            }

            Step step = node.getStep();
            ResolvedFunction function = aggregation.getResolvedFunction();
            List<Type> arguments = function.signature().getArgumentTypes();
            if (step.isInputRaw() && !aggregation.getArguments().stream().map(Expression::type).toList().equals(arguments)) {
                return false;
            }
            // Split-local groups sum only decimals. Over a locally hashed stream, a SINGLE call takes
            // the rules below with its raw arguments. The INTEGER count and stddev read a state
            // unless PARTIAL, so they never match one.
            if (step == Step.SINGLE && localStream(node.getSource(), node.getGroupingKeys()).isEmpty()) {
                return function.name().equals(builtinFunctionName("sum")) && arguments.size() == 1 && getOnlyElement(arguments) instanceof DecimalType;
            }
            // Match the resolved raw argument even for FINAL. SUM and AVG both consume
            // VARBINARY, but their serializers and state channels are different.
            if (AGGREGATES.containsEntry(function.name(), arguments)) {
                return true;
            }
            if (step == Step.INTERMEDIATE || arguments.size() != 1) {
                return false;
            }
            Type input = arguments.getFirst();
            if (input.equals(BOOLEAN) || input.equals(INTEGER)) {
                return !node.getGroupingKeys().isEmpty() && function.name().equals(builtinFunctionName("count")) &&
                        output.type().equals(BIGINT) && (step == Step.PARTIAL || getOnlyElement(aggregation.getArguments()).type().equals(BIGINT));
            }
            if (function.name().equals(builtinFunctionName("stddev"))) {
                if (!input.equals(BIGINT) || node.getGroupingKeys().isEmpty()) {
                    return false;
                }
                if (step == Step.PARTIAL) {
                    return output.type().equals(STDDEV_STATE);
                }
                return getOnlyElement(aggregation.getArguments()).type().equals(STDDEV_STATE) && output.type().equals(DOUBLE);
            }
            // DATE extrema copy a scalar and consume one DATE state on FINAL.
            if (input.equals(DATE)) {
                return (function.name().equals(builtinFunctionName("min")) || function.name().equals(builtinFunctionName("max"))) &&
                        getOnlyElement(aggregation.getArguments()).type().equals(DATE);
            }
            return (input instanceof DecimalType && DECIMAL_AGGREGATES.contains(function.name())) ||
                    (function.name().equals(builtinFunctionName("count")) && (input.equals(BIGINT) || input.equals(VARCHAR)));
        }

        private boolean usesStreamingAggregation(AggregationNode node)
        {
            return supportsStreamingAggregation(node) ||
                    (!supportsSingleGlobal(node) && !supports(node) && supportsGeneralAggregation(node) && node.isStreamable());
        }

        private boolean supportsGeneralAggregation(AggregationNode node)
        {
            if (!hasDistinctSymbols(node.getOutputSymbols())) {
                return false;
            }
            Set<Symbol> inputs = ImmutableSet.copyOf(node.getSource().getOutputSymbols());
            if (inputs.size() != node.getSource().getOutputSymbols().size() || !inputs.containsAll(node.getGroupingKeys())) {
                return false;
            }
            if (node.getGroupIdSymbol().filter(symbol -> !symbol.type().equals(BIGINT) || !node.getGroupingKeys().contains(symbol)).isPresent()) {
                return false;
            }
            if (node.getGlobalGroupingSets().stream().anyMatch(id -> id < 0 || id >= node.getGroupingSetCount())) {
                return false;
            }
            if ((node.getGroupingSetCount() > 1 || (node.hasDefaultOutput() && !node.getGroupingKeys().isEmpty())) && node.getGroupIdSymbol().isEmpty()) {
                return false;
            }
            if (node.isStreamable() && node.getSource() instanceof ExchangeNode exchange && exchange.getOrderingScheme().isEmpty()) {
                return false;
            }
            // A SINGLE aggregation with default output must run in one task (a single-node
            // fragment or a values-only subtree from decorrelation), never in parallel tasks.
            if (node.getStep() == Step.SINGLE &&
                    (node.getGroupingKeys().isEmpty() || node.hasDefaultOutput()) &&
                    !fragment.getPartitioning().isSingleNode() &&
                    searchFrom(node.getSource()).whereIsInstanceOfAny(TableScanNode.class, RemoteSourceNode.class).matches()) {
                return false;
            }
            for (var entry : node.getAggregations().entrySet()) {
                Aggregation call = entry.getValue();
                ResolvedFunction function = call.getResolvedFunction();
                if (function.functionKind() != FunctionKind.AGGREGATE ||
                        call.getFilter().isPresent() ||
                        ((call.isDistinct() || call.getOrderingScheme().isPresent()) && node.getStep() != Step.SINGLE) ||
                        (call.getMask().isPresent() && !node.getStep().isInputRaw()) ||
                        call.getMask().filter(mask -> !mask.type().equals(BOOLEAN) || !inputs.contains(mask)).isPresent() ||
                        call.getOrderingScheme().filter(order -> !inputs.containsAll(order.orderBy())).isPresent()) {
                    return false;
                }
                List<Type> expectedRawTypes = function.signature().getArgumentTypes().stream()
                        .filter(type -> !(type instanceof FunctionType))
                        .collect(toImmutableList());
                long expectedLambdas = function.signature().getArgumentTypes().size() - expectedRawTypes.size();
                List<Type> actualRawTypes = new ArrayList<>();
                int lambdas = 0;
                for (Expression argument : call.getArguments()) {
                    if (argument instanceof Reference reference) {
                        Symbol symbol = Symbol.from(reference);
                        if (!inputs.contains(symbol)) {
                            return false;
                        }
                        actualRawTypes.add(symbol.type());
                    }
                    else if (argument instanceof Lambda) {
                        lambdas++;
                    }
                    else {
                        return false;
                    }
                }
                if (lambdas != expectedLambdas) {
                    return false;
                }
                if (node.getStep().isInputRaw()) {
                    if (!actualRawTypes.equals(expectedRawTypes)) {
                        return false;
                    }
                }
                else if (actualRawTypes.size() != 1) {
                    return false;
                }
                if (!node.getStep().isOutputPartial() && !entry.getKey().type().equals(function.signature().getReturnType())) {
                    return false;
                }
            }
            return true;
        }

        private Preparation prepareGeneralAggregation(AggregationNode aggregation, StreamRequirement required)
        {
            if (aggregation.getStep() == Step.SINGLE && (aggregation.getGroupingKeys().isEmpty() || aggregation.hasDefaultOutput())) {
                if (required != StreamRequirement.ANY && required != StreamRequirement.SINGLE) {
                    return new Declined("Incompatible stream requirement above single aggregation " + aggregation.getId());
                }
                return append(aggregation.getSource(), StreamRequirement.SINGLE, (binding, input) -> binding.generalAggregate(aggregation, input));
            }
            StreamRequirement streams = required;
            if (aggregation.getStep() == Step.FINAL) {
                if (!partitionedOn(aggregation.getSource(), aggregation.getGroupingKeys()) &&
                        localStream(aggregation.getSource(), aggregation.getGroupingKeys()).isEmpty()) {
                    streams = StreamRequirement.SINGLE;
                }
            }
            else if (aggregation.getStep() == Step.SINGLE) {
                if (partitionedOn(aggregation.getSource(), aggregation.getGroupingKeys()) ||
                        localStream(aggregation.getSource(), aggregation.getGroupingKeys()).isPresent() ||
                        preservesUniqueIdGroups(aggregation, !aggregation.isStreamable(), true) ||
                        (aggregation.isStreamable() && preservesRankingPartitions(aggregation))) {
                    streams = required;
                }
                else if (preservesSplitGroupsGeneral(aggregation)) {
                    if (required != StreamRequirement.ANY) {
                        return new Declined("Incompatible stream requirement above split aggregation " + aggregation.getId());
                    }
                    streams = StreamRequirement.PER_SPLIT;
                }
                else if (isPartitionedSplitScan(aggregation.getSource(), required)) {
                    streams = StreamRequirement.PER_SPLIT;
                }
                else {
                    streams = StreamRequirement.SINGLE;
                }
            }
            if (aggregation.isStreamable()) {
                return append(
                        aggregation.getSource(),
                        streams,
                        (binding, input) -> binding.streamingAggregate(aggregation, input, true));
            }
            return append(aggregation.getSource(), streams, (binding, input) -> binding.generalAggregate(aggregation, input));
        }

        // Same split-local proof as preservesSplitGroups (the single INNER equi-join key
        // partitions the probe splits and is a subset of the grouping keys), lifted to any
        // number of general aggregate calls, including streaming aggregations whose pre-grouped
        // order is preserved because V2 probes each split synchronously in probe arrival order
        // and reliesOnArrivalOrder (alongside PER_SPLIT) keeps join spill disabled.
        private static boolean preservesSplitGroupsGeneral(AggregationNode node)
        {
            if (node.getGroupingKeys().isEmpty()) {
                return false;
            }
            JoinNode join;
            if (node.getSource() instanceof ProjectNode project && project.getSource() instanceof JoinNode projected) {
                if (!node.getGroupingKeys().stream().allMatch(project.getAssignments()::isIdentity)) {
                    return false;
                }
                join = projected;
            }
            else if (node.getSource() instanceof JoinNode direct) {
                join = direct;
            }
            else {
                return false;
            }
            if (join.getType() != INNER || join.getCriteria().size() != 1 || join.getDynamicFilters().isEmpty()) {
                return false;
            }
            var key = getOnlyElement(join.getCriteria()).getLeft();
            return join.getLeftOutputSymbols().contains(key) &&
                    node.getGroupingKeys().contains(key) &&
                    node.getSource().getOutputSymbols().containsAll(node.getGroupingKeys());
        }

        private boolean supports(WindowNode node)
        {
            Set<Symbol> inputs = ImmutableSet.copyOf(node.getSource().getOutputSymbols());
            boolean global = node.getPartitionBy().isEmpty();
            return !node.getWindowFunctions().isEmpty() &&
                    (!global || fragment.getPartitioning().isSingleNode()) &&
                    inputs.containsAll(node.getPartitionBy()) &&
                    node.getPartitionBy().containsAll(node.getPrePartitionedInputs()) &&
                    node.getOrderingScheme().stream().allMatch(scheme -> inputs.containsAll(scheme.orderBy())) &&
                    node.getWindowFunctions().values().stream().allMatch(function -> supportsWindowFunction(function, inputs, node.getOrderingScheme().isPresent()));
        }

        private boolean supports(PatternRecognitionNode node)
        {
            Set<Symbol> inputs = ImmutableSet.copyOf(node.getSource().getOutputSymbols());
            boolean global = node.getPartitionBy().isEmpty();
            if ((global && !supportsGlobalPatternFragment(node.getSource())) ||
                    !inputs.containsAll(node.getPartitionBy()) ||
                    !node.getPartitionBy().containsAll(node.getPrePartitionedInputs()) ||
                    !node.getOrderingScheme().stream().allMatch(scheme -> inputs.containsAll(scheme.orderBy())) ||
                    !hasDistinctSymbols(node.getOutputSymbols())) {
                return false;
            }
            if (node.getCommonBaseFrame().isPresent()) {
                WindowNode.Frame baseFrame = node.getCommonBaseFrame().orElseThrow();
                if (baseFrame.getType() != ROWS || baseFrame.getStartType() != CURRENT_ROW ||
                        ((baseFrame.getEndType() == PRECEDING || baseFrame.getEndType() == FOLLOWING) && baseFrame.getEndValue().isEmpty()) ||
                        baseFrame.getEndValue().stream().anyMatch(symbol -> !inputs.contains(symbol))) {
                    return false;
                }
            }
            return node.getWindowFunctions().values().stream()
                    .allMatch(function -> supportsWindowFunctionCall(function, inputs));
        }

        // Global MATCH_RECOGNIZE over UNION ALL lands in FIXED_HASH_DISTRIBUTION fed by 0-column
        // REPARTITION exchanges (AddExchanges.java:418-423, :1301); empty tasks emit 0 rows as in
        // stock, and StreamRequirement.SINGLE enforces intra-task gathering.
        private boolean supportsGlobalPatternFragment(PlanNode source)
        {
            if (fragment.getPartitioning().isSingleNode()) {
                return true;
            }
            List<PlanNode> leaves = fragment.getPartitioning().equals(FIXED_HASH_DISTRIBUTION)
                    ? searchFrom(source).where(child -> child.getSources().isEmpty()).findAll()
                    : ImmutableList.of();
            return !leaves.isEmpty() && leaves.stream().allMatch(leaf -> leaf instanceof RemoteSourceNode remote && remote.getExchangeType() == REPARTITION);
        }

        private boolean supports(TableFunctionProcessorNode node)
        {
            PlanNode source = node.getSource().orElse(null);
            if (source == null || !hasDistinctSymbols(node.getOutputSymbols())) {
                return false;
            }
            Set<Symbol> inputs = ImmutableSet.copyOf(source.getOutputSymbols());
            if (node.getRequiredSymbols().stream().anyMatch(list -> !inputs.containsAll(list)) ||
                    node.getMarkerSymbols().stream().anyMatch(map -> !inputs.containsAll(map.keySet()) || !inputs.containsAll(map.values())) ||
                    node.getPassThroughSpecifications().stream()
                            .flatMap(spec -> spec.columns().stream())
                            .anyMatch(column -> !inputs.contains(column.symbol()))) {
                return false;
            }
            Optional<DataOrganizationSpecification> specification = node.getSpecification();
            if (specification.isEmpty()) {
                // Row semantics: each driver's input is one partition; always prune-when-empty.
                return node.isPruneWhenEmpty();
            }
            DataOrganizationSpecification organization = specification.orElseThrow();
            if (!inputs.containsAll(organization.partitionBy()) ||
                    organization.orderingScheme().stream().anyMatch(scheme -> !inputs.containsAll(scheme.orderBy()))) {
                return false;
            }
            if (!node.isPruneWhenEmpty() || organization.partitionBy().isEmpty()) {
                // KEEP WHEN EMPTY or unpartitioned set semantics must run on a single task.
                return fragment.getPartitioning().isSingleNode();
            }
            return true;
        }

        private static boolean requiresSingleStream(TableFunctionProcessorNode node)
        {
            Optional<DataOrganizationSpecification> specification = node.getSpecification();
            if (specification.isEmpty()) {
                return false;
            }
            List<Symbol> partitionBy = specification.orElseThrow().partitionBy();
            if (!node.isPruneWhenEmpty() || partitionBy.isEmpty()) {
                return true;
            }
            return !hasWindowPartitionStream(node.getSource().orElseThrow(), partitionBy);
        }

        // Window-scoped check that an upstream local FIXED_HASH exchange owns complete partitions of `keys`,
        // walking operators that stay in the reader's pipeline across which StreamPropertyDerivations
        // preserves stream partitioning. It passes more nodes than localStream, which aggregation and
        // TopNRanking planning use, and judges each one by preservesHashedColumns.
        private static boolean hasWindowPartitionStream(PlanNode source, List<Symbol> keys)
        {
            if (keys.isEmpty()) {
                return false;
            }
            ImmutableList.Builder<PlanNode> path = ImmutableList.builder();
            PlanNode node = source;
            while (!(node instanceof ExchangeNode exchange)) {
                path.add(node);
                switch (node) {
                    case ProjectNode project -> node = project.getSource();
                    case FilterNode filter -> node = filter.getSource();
                    case AggregationNode grouped when grouped.getStep() == Step.FINAL || grouped.getStep() == Step.SINGLE -> node = grouped.getSource();
                    case TopNRankingNode ranking when !ranking.isPartial() -> node = ranking.getSource();
                    case RowNumberNode rowNumber -> node = rowNumber.getSource();
                    case JoinNode join when join.getType() == INNER || join.getType() == LEFT -> node = join.getLeft();
                    case WindowNode window -> node = window.getSource();
                    case PatternRecognitionNode recognition -> node = recognition.getSource();
                    case SemiJoinNode semiJoin -> node = semiJoin.getSource();
                    case UnnestNode unnest -> node = unnest.getSource();
                    case AssignUniqueId uniqueId -> node = uniqueId.getSource();
                    default -> {
                        return false;
                    }
                }
            }
            if (exchange.getScope() != LOCAL || exchange.getType() != REPARTITION ||
                    exchange.getPartitioningScheme().isReplicateNullsAndAny() || exchange.getOrderingScheme().isPresent() ||
                    !partitionedOn(exchange, keys)) {
                return false;
            }
            Set<Symbol> hashed = exchange.getPartitioningScheme().getPartitioning().getColumns();
            if (hashed.isEmpty()) {
                return false;
            }
            return path.build().stream().allMatch(link -> preservesHashedColumns(link, hashed));
        }

        // When a fragment uses connector node partitioning and AddLocalExchanges leaves a
        // grouped operator directly over a connector-partitioned scan (passing only split-local
        // filters, projects, grouping-set expansion, and coordinator-applied system sampling),
        // stock runs the operator per split driver because StreamPropertyDerivations proved
        // singleSplitPerPartition. GroupId preserves partitioning only on common grouping columns
        // (so e.g. ROLLUP on the partition key still receives a local exchange), and system
        // sampling drops whole splits before scan scheduling. V2 creates one driver per split
        // (SqlTaskExecution.schedulePartitionedSource -> V2DriverSplitRunner), so PER_SPLIT
        // executes each split on its own stream without interleaving splits.
        private boolean isPartitionedSplitScan(PlanNode source, StreamRequirement required)
        {
            if (required != StreamRequirement.ANY || !hasFixedConnectorDistribution()) {
                return false;
            }
            PlanNode node = source;
            while (true) {
                switch (node) {
                    case ProjectNode project -> node = project.getSource();
                    case FilterNode filter -> node = filter.getSource();
                    case GroupIdNode groupId -> node = groupId.getSource();
                    case SampleNode sample when sample.getSampleType() == SampleNode.Type.SYSTEM -> node = sample.getSource();
                    case TableScanNode scan -> {
                        return scan.getUseConnectorNodePartitioning().orElse(false);
                    }
                    default -> {
                        return false;
                    }
                }
            }
        }

        private static boolean supportsWindowFunction(WindowNode.Function function, Set<Symbol> inputs, boolean ordered)
        {
            return supportsWindowFunctionCall(function, inputs) &&
                    supportsWindowFrame(function.getFrame(), inputs, ordered);
        }

        private static boolean supportsWindowFunctionCall(WindowNode.Function function, Set<Symbol> inputs)
        {
            ResolvedFunction resolved = function.getResolvedFunction();
            FunctionKind kind = resolved.functionKind();
            if (kind != FunctionKind.WINDOW && kind != FunctionKind.AGGREGATE) {
                return false;
            }
            if (kind != FunctionKind.AGGREGATE && (function.getOrderingScheme().isPresent() || function.isDistinct())) {
                return false;
            }
            if (function.getOrderingScheme().stream().anyMatch(scheme -> !inputs.containsAll(scheme.orderBy()))) {
                return false;
            }
            int lambdas = 0;
            for (Expression argument : function.getArguments()) {
                if (argument instanceof Lambda) {
                    lambdas++;
                }
                else if (!(argument instanceof Reference reference) || !inputs.contains(Symbol.from(reference))) {
                    return false;
                }
            }
            long functionTypes = resolved.signature().getArgumentTypes().stream().filter(FunctionType.class::isInstance).count();
            return lambdas == functionTypes;
        }

        private static boolean supportsWindowFrame(WindowNode.Frame frame, Set<Symbol> inputs, boolean ordered)
        {
            if (frame.getStartValue().stream().anyMatch(symbol -> !inputs.contains(symbol)) ||
                    frame.getEndValue().stream().anyMatch(symbol -> !inputs.contains(symbol)) ||
                    frame.getSortKeyCoercedForFrameStartComparison().stream().anyMatch(symbol -> !inputs.contains(symbol)) ||
                    frame.getSortKeyCoercedForFrameEndComparison().stream().anyMatch(symbol -> !inputs.contains(symbol))) {
                return false;
            }
            if ((frame.getStartType() == PRECEDING || frame.getStartType() == FOLLOWING) && frame.getStartValue().isEmpty()) {
                return false;
            }
            if ((frame.getEndType() == PRECEDING || frame.getEndType() == FOLLOWING) && frame.getEndValue().isEmpty()) {
                return false;
            }
            if (frame.getType() == RANGE) {
                if ((frame.getStartType() == PRECEDING || frame.getStartType() == FOLLOWING) &&
                        (!ordered || frame.getSortKeyCoercedForFrameStartComparison().isEmpty())) {
                    return false;
                }
                if ((frame.getEndType() == PRECEDING || frame.getEndType() == FOLLOWING) &&
                        (!ordered || frame.getSortKeyCoercedForFrameEndComparison().isEmpty())) {
                    return false;
                }
            }
            return true;
        }

        private static boolean supports(RowNumberNode rowNumber)
        {
            List<Symbol> inputs = rowNumber.getSource().getOutputSymbols();
            return rowNumber.getRowNumberSymbol().type().equals(BIGINT) &&
                    !inputs.contains(rowNumber.getRowNumberSymbol()) &&
                    inputs.containsAll(rowNumber.getPartitionBy());
        }

        private boolean supports(TopNRankingNode ranking)
        {
            List<Symbol> inputs = ranking.getSource().getOutputSymbols();
            // Stock TopNRankingOperator does not spill and rejects DENSE_RANK.
            // Partial global ranking keeps local candidates across parallel streams and tasks;
            // final global ranking must see every row in one task and one stream (enforced by SINGLE).
            return (ranking.getRankingType() == ROW_NUMBER || ranking.getRankingType() == RANK) &&
                    ranking.getRankingSymbol().type().equals(BIGINT) &&
                    (!ranking.getPartitionBy().isEmpty() || ranking.isPartial() || fragment.getPartitioning().isSingleNode()) &&
                    inputs.containsAll(ranking.getPartitionBy()) &&
                    inputs.containsAll(ranking.getOrderingScheme().orderBy());
        }

        private static boolean partitionedOn(PlanNode source, List<Symbol> keys)
        {
            if (keys.isEmpty() || !(source instanceof ExchangeNode exchange)) {
                return false;
            }
            var partitioning = exchange.getPartitioningScheme().getPartitioning();
            return partitioning.getHandle().equals(FIXED_HASH_DISTRIBUTION) && keys.containsAll(partitioning.getColumns());
        }
    }

    private static OperatorFactory limit(int operatorId, LimitNode node)
    {
        long count = node.getCount();
        return new OperatorFactory(operatorId, node.getId(), LimitOperator.class.getSimpleName(), _ -> new LimitOperator(count));
    }

    public V2LocalExecutionPlan bind(TaskContext task, Prepared prepared, OutputBuffer outputBuffer)
    {
        checkArgument(task.getSession() == prepared.session, "Task session differs from the prepared session");
        return new Binding(task).bind(prepared, outputBuffer);
    }

    // One binding per task. Only exchanges and builds start a separate pipeline.
    private final class Binding
    {
        private final TaskContext task;
        private final Session session;
        private final List<PipelinePlan> pipelines = new ArrayList<>();
        private final UncheckedCloser onFailure = UncheckedCloser.create();
        private final ListMultimap<PlanNodeId, ListenableFuture<Void>> localBuilds = ArrayListMultimap.create();
        // Shared across every AssignUniqueId operator and driver in this task so row ids stay disjoint.
        private final AtomicLong assignUniqueIdValuePool = new AtomicLong();
        // The pipeline ends in descriptions of spooled segments rather than the output layout
        private boolean spooledOutput;

        private Binding(TaskContext task)
        {
            this.task = task;
            session = task.getSession();
        }

        private V2LocalExecutionPlan bind(Prepared prepared, OutputBuffer buffer)
        {
            try {
                PlanFragment fragment = prepared.fragment;
                Pipeline input = prepared.bind(this);
                List<Symbol> output = fragment.getOutputPartitioningScheme().getOutputLayout();
                var serdeFactory = createExchangePagesSerdeFactory(plannerContext.getBlockEncodingSerde(), session);
                EndpointFactory<Sink> sink = spooledOutput
                        ? TaskOutputEndpoints.spooledSink(input.nextOperatorId, task, fragment, serdeFactory, buffer)
                        : outputs.sink(input.nextOperatorId, task, fragment, input.layout.select(output), input.layout.channels(output), serdeFactory, buffer);
                finish(input, true, sink);
                return new V2LocalExecutionPlan(pipelines, fragment.getPartitionedSources());
            }
            catch (Throwable failure) {
                // A source may have been bound before its pipeline acquired a sink.
                try (onFailure) {
                    throw failure;
                }
            }
        }

        private void finish(Pipeline input, boolean output, EndpointFactory<Sink> sink)
        {
            onFailure.register(sink);
            if (input.branches.isEmpty()) {
                pipelines.add(input.builder.build(pipelines.size(), input.inputDriver, output, input.sourceId, input.source, sink, input.drivers));
                return;
            }
            // As in stock, branch pipelines precede the main pipeline. Each branch runs the
            // main pipeline's operators from firstOperator into a shared sink view, and retains
            // its own probe-pipeline reference on every join in that suffix.
            List<EndpointFactory<Sink>> views = EndpointFactory.views(sink, 1 + input.branches.size());
            for (int i = 0; i < input.branches.size(); i++) {
                PipelineBranch branch = input.branches.get(i);
                var branchBuilder = new PipelinePlan.Builder();
                input.builder.operatorsFrom(branch.firstOperator()).forEach(branchBuilder::add);
                for (PipelineProbe probe : input.probes) {
                    if (probe.operatorIndex() >= branch.firstOperator()) {
                        branchBuilder.registerFactory(onFailure.register(probe.addPipeline().get()));
                    }
                }
                pipelines.add(branchBuilder.build(
                        pipelines.size(),
                        false,
                        output,
                        Optional.empty(),
                        branch.source(),
                        views.get(i),
                        OptionalInt.of(branch.driverCount())));
            }
            pipelines.add(input.builder.build(pipelines.size(), input.inputDriver, output, input.sourceId, input.source, views.getLast(), input.drivers));
        }

        private Pipeline values(ValuesNode values)
        {
            return new Pipeline(
                    ValuesSource.createOperatorFactory(0, values.getId(), valuesPages(values)),
                    new ChannelLayout(values.getOutputSymbols()),
                    true,
                    Optional.empty(),
                    OptionalInt.of(1));
        }

        private void sort(SortNode node, Pipeline input)
        {
            OrderingScheme ordering = node.getOrderingScheme();
            List<Type> sortTypes = types(ordering.orderBy());
            List<Integer> sortChannels = input.layout.channels(ordering.orderBy());
            List<SortOrder> sortOrders = ordering.orderingList();
            List<Type> types = input.layout.types();
            // A sort that never spills never compiles the comparator that merges its runs.
            Optional<OrderByOperator.SpillPlan> spill = spillStorage.map(storage -> new OrderByOperator.SpillPlan(
                    storage,
                    () -> orderingCompiler.compilePageWithPositionComparator(sortTypes, sortChannels, sortOrders),
                    maxSpillMergeFanIn));
            int operatorId = input.nextOperatorId++;
            // The rows sort in a flat sort buffer, or in a pages index when the session disables the buffer,
            // a sort key would compare slowly in the buffer, or the buffer code cannot be generated.
            Optional<CompiledSort> compiledSort = isFlatSortBufferEnabled(session) && usesFlatSort(sortTypes)
                    ? flatSortCodecCompiler.compile(types, sortChannels, sortOrders)
                    : Optional.empty();
            if (compiledSort.isPresent()) {
                input.builder.add(OrderByOperator.createOperatorFactory(operatorId, node.getId(), types, compiledSort.get(), spill));
            }
            else {
                input.builder.add(OrderByOperator.createOperatorFactory(
                        operatorId,
                        node.getId(),
                        types,
                        orderingCompiler.compilePagesIndexOrdering(sortTypes, sortChannels, sortOrders),
                        pagesIndexFactory,
                        spill));
            }
        }

        private void topN(TopNNode node, Pipeline input)
        {
            OrderingScheme ordering = node.getOrderingScheme();
            List<Integer> sortChannels = input.layout.channels(ordering.orderBy());
            input.builder.add(TopNOperator.createOperatorFactory(
                    input.nextOperatorId++,
                    node.getId(),
                    input.layout.types(),
                    sortChannels,
                    toIntExact(node.getCount()),
                    orderingCompiler.compilePageOrdering(types(ordering.orderBy()), sortChannels, ordering.orderingList())));
        }

        private void rowNumber(RowNumberNode node, Pipeline input)
        {
            input.builder.add(RowNumberOperator.createOperatorFactory(
                    input.nextOperatorId++,
                    node.getId(),
                    input.layout.types(),
                    input.layout.channels(node.getPartitionBy()),
                    node.getMaxRowCountPerPartition(),
                    hashStrategyCompiler));
            input.layout = new ChannelLayout(node.getOutputSymbols());
        }

        private void rank(TopNRankingNode node, Pipeline input)
        {
            OrderingScheme ordering = node.getOrderingScheme();
            List<Integer> sortChannels = input.layout.channels(ordering.orderBy());
            input.builder.add(TopNRankingOperator.createOperatorFactory(
                    input.nextOperatorId++,
                    node.getId(),
                    node.getRankingType(),
                    input.layout.types(),
                    input.layout.channels(node.getPartitionBy()),
                    sortChannels,
                    node.getMaxRankingPerPartition(),
                    node.isPartial(),
                    hashStrategyCompiler,
                    orderingCompiler.compilePageOrdering(types(ordering.orderBy()), sortChannels, ordering.orderingList()),
                    blockTypeOperators));
            if (!node.isPartial()) {
                input.layout = new ChannelLayout(node.getOutputSymbols());
            }
        }

        private void window(WindowNode node, Pipeline input)
        {
            var ordering = node.getOrderingScheme();
            var sortChannels = ordering.map(scheme -> input.layout.channels(scheme.orderBy())).orElse(ImmutableList.of());
            var sortOrders = ordering.map(OrderingScheme::orderingList).orElse(ImmutableList.of());
            var functions = node.getWindowFunctions().values().stream()
                    .map(function -> windowFunction(function, windowFrame(function.getFrame(), sortChannels, sortOrders, input.layout), input.layout))
                    .collect(toImmutableList());
            List<Integer> partitionChannels = input.layout.channels(node.getPartitionBy());
            List<Integer> preGroupedChannels = input.layout.channels(ImmutableList.copyOf(node.getPrePartitionedInputs()));
            List<Integer> unGroupedPartitions = partitionChannels.stream()
                    .filter(channel -> !preGroupedChannels.contains(channel))
                    .collect(toImmutableList());
            List<Integer> mergeChannels = WindowOperator.sortKeyChannels(unGroupedPartitions, sortChannels);
            List<SortOrder> mergeOrders = WindowOperator.sortKeyOrders(unGroupedPartitions, sortOrders);
            List<Type> mergeTypes = mergeChannels.stream().map(input.layout.types()::get).collect(toImmutableList());
            input.builder.add(WindowOperator.createOperatorFactory(
                    input.nextOperatorId++,
                    node.getId(),
                    input.layout.types(),
                    partitionChannels,
                    preGroupedChannels,
                    sortChannels,
                    sortOrders,
                    node.getPreSortedOrderPrefix(),
                    functions,
                    pagesIndexFactory,
                    // A window without ungrouped partition keys buffers one partition at a time, which spilling cannot split.
                    // A window that never spills never compiles the comparator that merges its runs.
                    spillStorage.filter(_ -> !unGroupedPartitions.isEmpty()).map(storage -> new OrderByOperator.SpillPlan(
                            storage,
                            () -> orderingCompiler.compilePageWithPositionComparator(mergeTypes, mergeChannels, mergeOrders),
                            maxSpillMergeFanIn))));
            input.layout = new ChannelLayout(node.getOutputSymbols());
        }

        private void patternRecognition(PatternRecognitionNode node, Pipeline input)
        {
            var ordering = node.getOrderingScheme();
            var sortChannels = ordering.map(scheme -> input.layout.channels(scheme.orderBy())).orElse(ImmutableList.of());
            var sortOrders = ordering.map(OrderingScheme::orderingList).orElse(ImmutableList.of());
            var functions = node.getWindowFunctions().values().stream()
                    .map(function -> windowFunction(function, null, input.layout))
                    .collect(toImmutableList());
            List<Integer> partitionChannels = input.layout.channels(node.getPartitionBy());
            List<Integer> preGroupedChannels = input.layout.channels(ImmutableList.copyOf(node.getPrePartitionedInputs()));
            List<Integer> unGroupedPartitions = partitionChannels.stream()
                    .filter(channel -> !preGroupedChannels.contains(channel))
                    .collect(toImmutableList());
            List<Integer> outputChannels = node.getRowsPerMatch() == ONE
                    ? partitionChannels
                    : input.layout.channels(node.getSource().getOutputSymbols());
            List<Type> measureTypes = node.getMeasures().values().stream()
                    .map(Measure::getType)
                    .collect(toImmutableList());
            PartitionerSupplier partitionerSupplier = LocalExecutionPlanner.createPatternRecognitionPartitionerSupplier(
                    node,
                    input.layout.channels(),
                    plannerContext,
                    pageFunctionCompiler,
                    session,
                    (resolved, implementation) -> uncheckedCacheGet(
                            windowAggregates,
                            resolved,
                            () -> new AggregationWindowFunctionSupplier(
                                    resolved.signature(),
                                    implementation,
                                    resolved.functionNullability())));
            List<Integer> mergeChannels = WindowOperator.sortKeyChannels(unGroupedPartitions, sortChannels);
            List<SortOrder> mergeOrders = WindowOperator.sortKeyOrders(unGroupedPartitions, sortOrders);
            List<Type> mergeTypes = mergeChannels.stream().map(input.layout.types()::get).collect(toImmutableList());
            input.builder.add(WindowOperator.createOperatorFactory(
                    input.nextOperatorId++,
                    node.getId(),
                    input.layout.types(),
                    outputChannels,
                    partitionChannels,
                    preGroupedChannels,
                    sortChannels,
                    sortOrders,
                    node.getPreSortedOrderPrefix(),
                    functions,
                    measureTypes,
                    partitionerSupplier,
                    pagesIndexFactory,
                    spillStorage.filter(_ -> !unGroupedPartitions.isEmpty()).map(storage -> new OrderByOperator.SpillPlan(
                            storage,
                            () -> orderingCompiler.compilePageWithPositionComparator(mergeTypes, mergeChannels, mergeOrders),
                            maxSpillMergeFanIn))));
            input.layout = new ChannelLayout(node.getOutputSymbols());
        }

        private void tableFunction(TableFunctionProcessorNode node, Pipeline input)
        {
            TableFunctionProcessorProvider provider = plannerContext.getFunctionManager().getTableFunctionProcessorProvider(node.getHandle());
            int properChannelsCount = node.getProperOutputs().size();
            long passThroughSourcesCount = node.getPassThroughSpecifications().stream()
                    .filter(PassThroughSpecification::declaredAsPassThrough)
                    .count();
            List<List<Integer>> requiredChannels = node.getRequiredSymbols().stream()
                    .map(input.layout::channels)
                    .collect(toImmutableList());
            Optional<Map<Integer, Integer>> markerChannels = node.getMarkerSymbols()
                    .map(map -> map.entrySet().stream()
                            .collect(toImmutableMap(
                                    entry -> input.layout.channel(entry.getKey()),
                                    entry -> input.layout.channel(entry.getValue()))));
            int channel = properChannelsCount;
            ImmutableList.Builder<PassThroughColumnSpecification> passThroughSpecifications = ImmutableList.builder();
            for (PassThroughSpecification specification : node.getPassThroughSpecifications()) {
                int indexChannel = specification.declaredAsPassThrough() ? channel++ : -1;
                for (PassThroughColumn column : specification.columns()) {
                    passThroughSpecifications.add(new PassThroughColumnSpecification(
                            column.isPartitioningColumn(),
                            input.layout.channel(column.symbol()),
                            indexChannel));
                }
            }
            List<Integer> partitionChannels = node.getSpecification()
                    .map(DataOrganizationSpecification::partitionBy)
                    .map(input.layout::channels)
                    .orElse(ImmutableList.of());
            List<Integer> sortChannels = ImmutableList.of();
            List<SortOrder> sortOrders = ImmutableList.of();
            Optional<OrderingScheme> ordering = node.getSpecification().flatMap(DataOrganizationSpecification::orderingScheme);
            if (ordering.isPresent()) {
                sortChannels = input.layout.channels(ordering.orElseThrow().orderBy());
                sortOrders = ordering.orElseThrow().orderingList();
            }
            input.builder.add(TableFunctionOperator.createOperatorFactory(
                    input.nextOperatorId++,
                    node.getId(),
                    provider,
                    node.getHandle().catalogHandle(),
                    node.getHandle().functionHandle(),
                    properChannelsCount,
                    toIntExact(passThroughSourcesCount),
                    requiredChannels,
                    markerChannels,
                    passThroughSpecifications.build(),
                    node.isPruneWhenEmpty(),
                    partitionChannels,
                    sortChannels,
                    sortOrders,
                    input.layout.types(),
                    10_000,
                    pagesIndexFactory));
            input.layout = new ChannelLayout(node.getOutputSymbols());
        }

        private static FrameInfo windowFrame(WindowNode.Frame frame, List<Integer> sortChannels, List<SortOrder> sortOrders, ChannelLayout input)
        {
            return new FrameInfo(
                    frame.getType(),
                    frame.getStartType(),
                    frame.getStartValue().map(input::channel),
                    frame.getSortKeyCoercedForFrameStartComparison().map(input::channel),
                    frame.getEndType(),
                    frame.getEndValue().map(input::channel),
                    frame.getSortKeyCoercedForFrameEndComparison().map(input::channel),
                    sortChannels.stream().findFirst(),
                    sortOrders.stream().findFirst().map(order -> order.isAscending() ? ASCENDING : DESCENDING),
                    frame.getExclusion());
        }

        private WindowFunctionDefinition windowFunction(WindowNode.Function function, @Nullable FrameInfo frame, ChannelLayout input)
        {
            ResolvedFunction resolved = function.getResolvedFunction();
            var manager = plannerContext.getFunctionManager();
            List<Integer> argumentChannels = new ArrayList<>();
            for (Expression argument : function.getArguments()) {
                if (!(argument instanceof Lambda)) {
                    argumentChannels.add(input.channel(Symbol.from(argument)));
                }
            }
            List<Lambda> lambdas = function.getArguments().stream()
                    .filter(Lambda.class::isInstance)
                    .map(Lambda.class::cast)
                    .collect(toImmutableList());
            List<FunctionType> functionTypes = resolved.signature().getArgumentTypes().stream()
                    .filter(FunctionType.class::isInstance)
                    .map(FunctionType.class::cast)
                    .collect(toImmutableList());

            WindowFunctionSupplier supplier;
            if (resolved.functionKind() == FunctionKind.AGGREGATE) {
                AggregationWindowFunctionSupplier targetFunction = uncheckedCacheGet(windowAggregates, resolved, () -> new AggregationWindowFunctionSupplier(
                        resolved.signature(), manager.getAggregationImplementation(resolved), resolved.functionNullability()));
                if (function.getOrderingScheme().isEmpty() && !function.isDistinct()) {
                    supplier = targetFunction;
                }
                else {
                    Function<List<Supplier<Object>>, WindowAccumulator> accumulatorSupplier = targetFunction::createWindowAccumulator;
                    if (function.getOrderingScheme().isPresent()) {
                        OrderingScheme orderingScheme = function.getOrderingScheme().orElseThrow();
                        List<Symbol> sortKeys = orderingScheme.orderBy();
                        List<SortOrder> sortOrders = orderingScheme.orderingList();
                        ImmutableList.Builder<Integer> sortKeysArguments = ImmutableList.builder();
                        for (Symbol sortKey : sortKeys) {
                            argumentChannels.add(input.channel(sortKey));
                            sortKeysArguments.add(argumentChannels.size() - 1);
                        }
                        List<Type> argumentTypes = argumentChannels.stream().map(input.types()::get).collect(toImmutableList());
                        List<Integer> sortKeyIndexes = sortKeysArguments.build();
                        Function<List<Supplier<Object>>, WindowAccumulator> orderedDelegate = accumulatorSupplier;
                        accumulatorSupplier = lambdaProviders -> new OrderedWindowAccumulator(
                                pagesIndexFactory,
                                orderedDelegate.apply(lambdaProviders),
                                argumentTypes,
                                sortKeyIndexes,
                                sortOrders);
                    }
                    if (function.isDistinct()) {
                        List<Type> argumentTypes = argumentChannels.stream().map(input.types()::get).collect(toImmutableList());
                        List<Integer> distinctChannels = ImmutableList.copyOf(argumentChannels);
                        Function<List<Supplier<Object>>, WindowAccumulator> distinctDelegate = accumulatorSupplier;
                        accumulatorSupplier = lambdaProviders -> new DistinctWindowAccumulator(
                                distinctDelegate.apply(lambdaProviders),
                                argumentTypes,
                                distinctChannels,
                                hashStrategyCompiler,
                                session,
                                pagesIndexFactory);
                    }
                    supplier = windowAggregationFunctionSupplier(resolved, targetFunction.getLambdaInterfaces(), accumulatorSupplier);
                }
            }
            else {
                supplier = manager.getWindowFunctionSupplier(resolved);
            }

            List<Supplier<Object>> lambdaProviders = LocalExecutionPlanner.makeLambdaProviders(plannerContext, session, lambdas, supplier.getLambdaInterfaces(), functionTypes);
            return frame == null
                    ? WindowFunctionDefinition.window(supplier, resolved.signature().getReturnType(), function.isIgnoreNulls(), lambdaProviders, ImmutableList.copyOf(argumentChannels))
                    : WindowFunctionDefinition.window(supplier, resolved.signature().getReturnType(), frame, function.isIgnoreNulls(), lambdaProviders, ImmutableList.copyOf(argumentChannels));
        }

        private WindowFunctionSupplier windowAggregationFunctionSupplier(
                ResolvedFunction resolvedFunction,
                List<Class<?>> lambdaInterfaces,
                Function<List<Supplier<Object>>, WindowAccumulator> accumulatorSupplier)
        {
            return new WindowFunctionSupplier()
            {
                @Override
                public WindowFunction createWindowFunction(boolean ignoreNulls, List<Supplier<Object>> lambdaProviders)
                {
                    AggregationImplementation implementation = plannerContext.getFunctionManager().getAggregationImplementation(resolvedFunction);
                    boolean hasRemoveInput = implementation.getWindowAccumulator().isPresent();
                    return new AggregateWindowFunction(
                            () -> accumulatorSupplier.apply(lambdaProviders),
                            hasRemoveInput);
                }

                @Override
                public List<Class<?>> getLambdaInterfaces()
                {
                    return lambdaInterfaces;
                }
            };
        }

        private void assignUniqueId(AssignUniqueId node, Pipeline input)
        {
            input.builder.add(AssignUniqueIdOperator.createOperatorFactory(
                    input.nextOperatorId++,
                    node.getId(),
                    assignUniqueIdValuePool));
            input.layout = new ChannelLayout(node.getOutputSymbols());
        }

        private void dynamicFilterSource(DynamicFilterSourceNode node, Pipeline input)
        {
            JoinDomainCollector collector = JoinDomainCollector.forSource(
                    task,
                    dynamicFilterConfig,
                    plannerContext.getTypeOperators(),
                    node.getDynamicFilters().entrySet().stream()
                            .collect(toImmutableMap(Map.Entry::getKey, entry -> input.layout.channel(entry.getValue()))),
                    input.layout.types());
            // Registration ends once the pipeline's last driver is created, or when the task ends
            input.builder.registerFactory(collector::noMoreShards);
            input.builder.add(DynamicFilterCollectorOperator.createOperatorFactory(input.nextOperatorId++, node.getId(), collector));
        }

        private void markDistinct(MarkDistinctNode node, Pipeline input)
        {
            List<Symbol> distinct = node.getDistinctSymbols();
            input.builder.add(MarkDistinctOperator.createOperatorFactory(
                    input.nextOperatorId++,
                    node.getId(),
                    types(distinct),
                    input.layout.channels(distinct),
                    hashStrategyCompiler));
            input.layout = new ChannelLayout(node.getOutputSymbols());
        }

        private void distinctLimit(DistinctLimitNode node, Pipeline input)
        {
            List<Symbol> distinct = node.getDistinctSymbols();
            input.builder.add(DistinctLimitOperator.createOperatorFactory(
                    input.nextOperatorId++,
                    node.getId(),
                    types(distinct),
                    input.layout.channels(distinct),
                    node.getLimit(),
                    hashStrategyCompiler));
            input.layout = new ChannelLayout(node.getOutputSymbols());
        }

        private void streamingAggregate(AggregationNode node, Pipeline input)
        {
            streamingAggregate(node, input, false);
        }

        private void streamingAggregate(AggregationNode node, Pipeline input, boolean general)
        {
            List<Symbol> keys = node.getGroupingKeys();
            // Each run of equal keys gets its own ungrouped accumulators
            List<AggregatorFactory> factories = node.getAggregations().entrySet().stream()
                    .map(entry -> general
                            ? generalAggregator(entry.getKey(), entry.getValue(), node.getStep(), input.layout, session)
                            : aggregator(entry.getValue(), node.getStep(), input.layout, false))
                    .collect(toImmutableList());
            input.builder.add(StreamingAggregationOperator.createOperatorFactory(
                    input.nextOperatorId++,
                    node.getId(),
                    types(keys),
                    input.layout.channels(keys),
                    factories,
                    blockTypeOperators,
                    general));
            input.layout = new ChannelLayout(node.getOutputSymbols());
        }

        private void groupId(GroupIdNode node, Pipeline input)
        {
            var output = new ChannelLayout(node.getOutputSymbols());
            var mappings = ImmutableList.<Map<Integer, Integer>>builder();
            for (var set : node.getGroupingSets()) {
                var channels = ImmutableMap.<Integer, Integer>builder();
                for (Symbol key : set) {
                    channels.put(output.channel(key), input.layout.channel(node.getGroupingColumns().get(key)));
                }
                for (Symbol argument : node.getAggregationArguments()) {
                    channels.put(output.channel(argument), input.layout.channel(argument));
                }
                mappings.add(channels.buildOrThrow());
            }
            input.builder.add(GroupIdOperator.createOperatorFactory(input.nextOperatorId++, node.getId(), output.types(), mappings.build()));
            input.layout = output;
        }

        private void aggregate(AggregationNode node, Pipeline input)
        {
            bindAggregate(node, input, false);
        }

        private void generalAggregate(AggregationNode node, Pipeline input)
        {
            bindAggregate(node, input, true);
        }

        private void bindAggregate(AggregationNode node, Pipeline input, boolean general)
        {
            List<Symbol> keys = node.getGroupingKeys();
            List<AggregatorFactory> factories = node.getAggregations().entrySet().stream()
                    .map(entry -> general
                            ? generalAggregator(entry.getKey(), entry.getValue(), node.getStep(), input.layout, session)
                            : aggregator(entry.getValue(), node.getStep(), input.layout, !keys.isEmpty()))
                    .collect(toImmutableList());
            if (keys.isEmpty()) {
                input.builder.add(GlobalAggregationOperator.createOperatorFactory(input.nextOperatorId++, node.getId(), factories, general));
            }
            else {
                Optional<PartialAggregationController> partialAggregationController =
                        node.getStep().isOutputPartial() && isAdaptivePartialAggregationEnabled(session)
                                ? Optional.of(new PartialAggregationController(
                                maxPartialMemory,
                                getAdaptivePartialAggregationUniqueRowsRatioThreshold(session)))
                                : Optional.empty();
                boolean decomposable = !general || node.getAggregations().values().stream()
                        .allMatch(aggregation -> plannerContext.getFunctionManager()
                                .getAggregationImplementation(aggregation.getResolvedFunction())
                                .getCombineFunction()
                                .isPresent());
                input.builder.add(HashAggregationOperator.createOperatorFactory(
                        input.nextOperatorId++,
                        node.getId(),
                        types(keys),
                        input.layout.channels(keys),
                        node.hasDefaultOutput() ? node.getGlobalGroupingSets() : ImmutableSet.of(),
                        node.getGroupIdSymbol().map(id -> OptionalInt.of(keys.indexOf(id))).orElse(OptionalInt.empty()),
                        node.getStep(),
                        factories,
                        10_000,
                        maxPartialMemory,
                        hashStrategyCompiler,
                        decomposable ? spillStorage.orElse(null) : null,
                        partialAggregationController,
                        general));
            }
            input.layout = new ChannelLayout(node.getOutputSymbols());
        }

        private List<Page> valuesPages(ValuesNode values)
        {
            if (values.getRowCount() == 0) {
                return ImmutableList.of();
            }
            if (values.getRows().isEmpty()) {
                return ImmutableList.of(new Page(values.getRowCount()));
            }
            List<Type> types = types(values.getOutputSymbols());
            PageBuilder pages = new PageBuilder(values.getRowCount(), types);
            for (Expression row : values.getRows().orElseThrow()) {
                checkState(row.type() instanceof RowType, "unexpected type of Values row: %s", row.type());
                SqlRow result = (SqlRow) plannerContext.getExpressionEvaluator().evaluate(row, session, ImmutableMap.of());
                pages.declarePosition();
                for (int i = 0; i < types.size(); i++) {
                    Type type = types.get(i);
                    writeNativeValue(type, pages.getBlockBuilder(i), readNativeValue(type, result.getRawFieldBlock(i), result.getRawIndex()));
                }
            }
            return ImmutableList.of(pages.build());
        }

        private void filter(FilterNode node, Pipeline input)
        {
            input.builder.add(FilterOperator.createOperatorFactory(
                    input.nextOperatorId++,
                    node.getId(),
                    pageFunctionCompiler,
                    columnarFilterCompiler,
                    session,
                    node.getPredicate(),
                    input.layout.channels()));
        }

        private void project(ProjectNode node, Pipeline input)
        {
            input.builder.add(ProjectOperator.createOperatorFactory(
                    input.nextOperatorId++,
                    node.getId(),
                    pageFunctionCompiler,
                    plannerContext,
                    session,
                    ImmutableList.copyOf(node.getAssignments().expressions()),
                    input.layout.channels()));
            input.layout = new ChannelLayout(node.getOutputSymbols());
        }

        private Pipeline filterBatchScan(TableScanNode scan, PlanNodeId id, List<DynamicFilters.Descriptor> descriptors, Optional<Expression> predicate)
        {
            DynamicFilter filter = ScanDynamicFilters.create(task, scan, descriptors, plannerContext);
            Pipeline input = batchScan(scan, filter);
            Optional<FilterOperator.DynamicRowFilter> rowFilter = Optional.empty();
            if (filter != DynamicFilter.EMPTY && isEnableDynamicRowFiltering(session)) {
                var pageFilter = new DynamicPageFilter(
                        plannerContext,
                        session,
                        scan.getAssignments(),
                        input.layout.channels(),
                        getDynamicRowFilterSelectivityThreshold(session),
                        isAdaptiveFilterReorderingEnabled(session));
                rowFilter = Optional.of(new FilterOperator.DynamicRowFilter(
                        () -> pageFilter.createDynamicPageFilterEvaluator(columnarFilterCompiler, filter),
                        descriptors.size()));
            }
            if (predicate.isPresent() || rowFilter.isPresent()) {
                input.builder.add(FilterOperator.createOperatorFactory(
                        input.nextOperatorId++,
                        id,
                        pageFunctionCompiler,
                        columnarFilterCompiler,
                        session,
                        predicate,
                        input.layout.channels(),
                        rowFilter));
            }
            return input;
        }

        private Pipeline batchScan(TableScanNode scan, DynamicFilter filter)
        {
            var source = TableScanBatchSource.createOperatorFactory(
                    0,
                    scan.getId(),
                    pageSourceManager,
                    scan.getTable(),
                    task.getTableCredentials(scan.getId()),
                    scan.getOutputSymbols().stream().map(scan.getAssignments()::get).collect(toImmutableList()),
                    types(scan.getOutputSymbols()),
                    filter,
                    task.aggregateUserMemoryContext(),
                    allAsList(localBuilds.get(scan.getId())));
            return new Pipeline(onFailure.register(source), new ChannelLayout(scan.getOutputSymbols()), true, Optional.of(source.planNodeId()), OptionalInt.empty());
        }

        // The scans bind after this and wait for the build, which completes the future once bound. A
        // scan below nested semi or replicated inner joins waits for every build whose filter it consumes.
        private SettableFuture<Void> awaitBuild(Set<PlanNodeId> scans)
        {
            SettableFuture<Void> ready = SettableFuture.create();
            for (PlanNodeId scan : scans) {
                localBuilds.put(scan, nonCancellationPropagating(ready));
            }
            return ready;
        }

        private Pipeline leafTableFunction(TableFunctionProcessorNode function)
        {
            TableFunctionHandle handle = function.getHandle();
            var source = LeafTableFunctionSource.createOperatorFactory(
                    0,
                    function.getId(),
                    handle.catalogHandle(),
                    plannerContext.getFunctionManager().getTableFunctionProcessorProvider(handle),
                    handle.functionHandle(),
                    task.getTableCredentials(function.getId()),
                    types(function.getOutputSymbols()));
            return new Pipeline(source, new ChannelLayout(function.getOutputSymbols()), true, Optional.of(source.planNodeId()), OptionalInt.empty());
        }

        private Pipeline write(Writer writer, RemoteSourceNode source, int writers)
        {
            Pipeline input = remote(source, writers);
            write(writer, input, writers);
            return input;
        }

        private void write(Writer writer, Pipeline input, int writers)
        {
            List<Integer> columns = input.layout.channels(writer.columns());
            if (writer.target() instanceof MergeTarget merge) {
                // As in stock, the task reports no writer count, since a merge sink closes no idle writers
                PlanNodeId id = writer.node().getId();
                input.builder.add(MergeWriterOperator.createOperatorFactory(input.nextOperatorId++, id, pageSinkManager, merge, task.getTableCredentials(id), columns, session));
                input.layout = new ChannelLayout(writer.node().getOutputSymbols());
                return;
            }
            task.setMaxWriterCount(writers);
            // The statistics read the page of columns the sink writes, and group by some of them
            List<AggregatorFactory> statistics = statistics(writer.statistics(), Step.PARTIAL, input.layout).stream()
                    .map(factory -> factory.mapInputChannels(columns::indexOf))
                    .collect(toImmutableList());
            List<Symbol> grouping = writer.statistics().map(StatisticAggregations::getGroupingSymbols).orElse(ImmutableList.of());
            PlanNodeId id = writer.node().getId();
            input.builder.add(TableWriterOperator.createOperatorFactory(
                    input.nextOperatorId++,
                    id,
                    pageSinkManager,
                    writer.target(),
                    task.getTableCredentials(id),
                    columns,
                    statistics,
                    types(grouping),
                    input.layout.channels(grouping).stream().map(columns::indexOf).collect(toImmutableList()),
                    hashStrategyCompiler,
                    session));
            input.layout = new ChannelLayout(writer.node().getOutputSymbols());
        }

        // As in stock, the processor reads the rows in its source's layout and writes the changes
        // in the node's layout
        private void mergeProcessor(MergeProcessorNode processor, Pipeline input)
        {
            List<Symbol> inputs = processor.getSource().getOutputSymbols();
            List<Symbol> outputs = processor.getOutputSymbols();
            MergeRowChangeProcessor rowChangeProcessor = createRowChangeProcessor(
                    processor.getTarget().getMergeParadigmAndTypes(),
                    inputs.indexOf(processor.getRowIdSymbol()),
                    inputs.indexOf(processor.getMergeRowSymbol()),
                    processor.getRedistributionColumnSymbols().stream().map(outputs::indexOf).collect(toImmutableList()),
                    processor.getDataColumnSymbols().stream().map(outputs::indexOf).collect(toImmutableList()));
            input.builder.add(MergeProcessorOperator.createOperatorFactory(input.nextOperatorId++, processor.getId(), rowChangeProcessor, input.layout.channels(inputs)));
            input.layout = new ChannelLayout(outputs);
        }

        private void tableFinish(TableFinishNode finish, Pipeline input)
        {
            // As in stock, the final aggregation outputs any grouping keys, then the statistics, and the
            // descriptor names each by its channel in that output
            List<Symbol> grouping = finish.getStatisticsAggregation().map(StatisticAggregations::getGroupingSymbols).orElse(ImmutableList.of());
            List<Symbol> outputs = finish.getStatisticsAggregation()
                    .map(statistics -> ImmutableList.<Symbol>builder().addAll(grouping).addAll(statistics.getAggregations().keySet()).build())
                    .orElse(ImmutableList.of());
            input.builder.add(TableFinishOperator.createOperatorFactory(
                    input.nextOperatorId++,
                    finish.getId(),
                    createTableFinisher(session, finish, plannerContext.getMetadata()),
                    statistics(finish.getStatisticsAggregation(), Step.FINAL, input.layout),
                    types(grouping),
                    input.layout.channels(grouping),
                    hashStrategyCompiler,
                    finish.getStatisticsAggregationDescriptor()
                            .map(descriptor -> descriptor.map(outputs::indexOf))
                            .orElseGet(StatisticAggregationsDescriptor::empty),
                    tableExecuteContextManager,
                    shouldOutputRowCount(finish)));
            input.layout = new ChannelLayout(finish.getOutputSymbols());
        }

        private Pipeline tableDelete(TableDeleteNode delete)
        {
            return tableMutation(delete, () -> plannerContext.getMetadata().executeDelete(session, delete.getTarget()));
        }

        private Pipeline tableUpdate(TableUpdateNode update)
        {
            return tableMutation(update, () -> plannerContext.getMetadata().executeUpdate(session, update.getTarget()));
        }

        private Pipeline tableMutation(PlanNode mutation, Operation operation)
        {
            return new Pipeline(
                    TableMutationSource.createOperatorFactory(0, mutation.getId(), operation),
                    new ChannelLayout(mutation.getOutputSymbols()),
                    true,
                    Optional.empty(),
                    OptionalInt.of(1));
        }

        private Pipeline simpleTableExecute(SimpleTableExecuteNode execute)
        {
            return new Pipeline(
                    SimpleTableExecuteSource.createOperatorFactory(0, execute.getId(), plannerContext.getMetadata(), session, execute.getExecuteHandle(), types(execute.getOutputSymbols())),
                    new ChannelLayout(execute.getOutputSymbols()),
                    true,
                    Optional.empty(),
                    OptionalInt.of(1));
        }

        private void statisticsWriter(StatisticsWriterNode writer, Pipeline input)
        {
            WriteStatisticsHandle target = (WriteStatisticsHandle) writer.getTarget();
            input.builder.add(StatisticsWriterOperator.createOperatorFactory(
                    input.nextOperatorId++,
                    writer.getId(),
                    statistics -> plannerContext.getMetadata().finishStatisticsCollection(session, target.getHandle(), statistics),
                    writer.isRowCountEnabled(),
                    writer.getDescriptor().map(input.layout::channel)));
            input.layout = new ChannelLayout(writer.getOutputSymbols());
        }

        private List<AggregatorFactory> statistics(Optional<StatisticAggregations> statistics, Step step, ChannelLayout input)
        {
            return statistics
                    .map(aggregations -> aggregations.getAggregations().entrySet().stream()
                            .map(entry -> generalAggregator(entry.getKey(), entry.getValue(), step, input, session))
                            .collect(toImmutableList()))
                    .orElse(ImmutableList.of());
        }

        private void spool(OutputNode output, Pipeline input)
        {
            input.builder.add(OutputSpoolingOperator.createOperatorFactory(
                    input.nextOperatorId++,
                    output.getId(),
                    encoders.get(session.getQueryDataEncoding().orElseThrow()),
                    output.getColumnNames(),
                    types(output.getOutputSymbols()),
                    input.layout.channels(output.getOutputSymbols()),
                    spoolingManager.orElseThrow(() -> new IllegalStateException("Spooled output requires a spooling manager"))));
            spooledOutput = true;
        }

        private void explainAnalyze(ExplainAnalyzeNode explain, Pipeline input)
        {
            ExplainAnalyzeContext analyzeContext = explainAnalyzeContext
                    .orElseThrow(() -> new IllegalStateException("ExplainAnalyze can only run on coordinator"));
            input.builder.add(ExplainAnalyzeOperator.createOperatorFactory(
                    input.nextOperatorId++,
                    explain.getId(),
                    analyzeContext.getQueryPerformanceFetcher(),
                    plannerContext.getMetadata(),
                    plannerContext.getFunctionManager(),
                    explain.isVerbose(),
                    version));
            input.layout = new ChannelLayout(explain.getOutputSymbols());
        }

        private Pipeline remote(RemoteSourceNode node, int readers)
        {
            ChannelLayout layout = new ChannelLayout(node.getOutputSymbols());
            var serdeFactory = createExchangePagesSerdeFactory(plannerContext.getBlockEncodingSerde(), session);
            if (node.getOrderingScheme().isPresent()) {
                var merge = new RemoteMergeExchange(task, node.getId(), exchangeClients, serdeFactory, layout.types(), comparator(node.getOrderingScheme().orElseThrow(), layout));
                return remote(merge.source(0), merge, layout, readers);
            }
            var exchange = new RemoteExchange(task, node.getId(), exchangeClients, serdeFactory, node.getRetryPolicy(), exchangeManagerRegistry, layout.types());
            return remote(exchange.source(0), exchange, layout, readers);
        }

        private Pipeline remote(EndpointFactory<Source> source, RemoteSplitReceiver exchange, ChannelLayout layout, int readers)
        {
            var pipeline = new Pipeline(onFailure.register(source), layout, true, Optional.of(source.planNodeId()), OptionalInt.of(readers));
            pipeline.builder.remoteSplitReceiver(exchange);
            return pipeline;
        }

        private PageWithPositionComparator comparator(OrderingScheme ordering, ChannelLayout layout)
        {
            return orderingCompiler.compilePageWithPositionComparator(types(ordering.orderBy()), layout.channels(ordering.orderBy()), ordering.orderingList());
        }

        private Pipeline exchange(ExchangeNode node, int readers, List<Prepared> inputs)
        {
            List<Pipeline> producers = inputs.stream().map(input -> input.bind(this)).collect(toImmutableList());
            // A merge has one reader and one ordered stream per producer driver.
            int buffers = node.getOrderingScheme().isPresent() ? producers.getFirst().drivers.orElseThrow() : readers;
            ChannelLayout layout = new ChannelLayout(node.getOutputSymbols());
            var scheme = node.getPartitioningScheme();
            List<Symbol> keys = scheme.getPartitioning().getArguments().stream().map(argument -> argument.getColumn()).collect(toImmutableList());
            List<Integer> channels = layout.channels(keys);
            LocalExchange exchange = new LocalExchange(
                    partitionFunctionProvider,
                    session,
                    buffers,
                    scheme.getPartitioning().getHandle(),
                    scheme.getBucketCount(),
                    channels,
                    types(keys),
                    exchangeBufferSize(buffers),
                    task.aggregateUserMemoryContext(),
                    hashCompiler,
                    getWriterScalingMinDataProcessed(session),
                    () -> task.getQueryMemoryReservation().toBytes());
            checkState(exchange.getBufferCount() == buffers, "Unexpected exchange buffer count");
            EndpointFactory<Source> source;
            if (node.getOrderingScheme().isPresent()) {
                source = LocalExchangeEndpoints.mergeSource(0, node.getId(), exchange, layout.types(), comparator(node.getOrderingScheme().orElseThrow(), layout));
            }
            else {
                source = LocalExchangeEndpoints.source(0, node.getId(), exchange);
            }
            Pipeline result = new Pipeline(onFailure.register(source), layout, false, Optional.empty(), OptionalInt.of(readers));
            for (int i = 0; i < producers.size(); i++) {
                Pipeline input = producers.get(i);
                var sink = LocalExchangeEndpoints.sink(input.nextOperatorId, node.getId(), exchange, input.layout.select(node.getInputs().get(i)));
                finish(input, false, sink);
            }
            return result;
        }

        // V2 charges exchange buffers to the query budget and cannot spill them. The final phases of
        // spilled operators keep at most half the hard cap (SortedRunMerger.finalPhaseShareBytes), so
        // each local exchange is bounded to a quarter of it, which leaves the last quarter for the pages
        // a draining merge holds and the output buffers. Each producer can pass the bound by about a
        // page. The configured size stays the upper bound, and unless it is smaller the bound is at least
        // one byte per buffer, so every buffer of a passthrough exchange gets a positive share.
        private DataSize exchangeBufferSize(int buffers)
        {
            long hardCap = task.getQueryContext().getDynamicQueryBudget().orElseThrow().hardCapBytes();
            return DataSize.ofBytes(min(maxLocalExchangeBufferSize.toBytes(), max(hardCap / 4, buffers)));
        }

        private record CompiledJoinFilter(DirectFilterFactory factory, List<Symbol> buildSymbols, List<Symbol> probeSymbols) {}

        private Pipeline hashJoin(
                JoinNode join,
                JoinKeys keys,
                List<Prepared> preparedBuilds,
                boolean staged,
                Pipeline probe,
                Optional<JoinDynamicFilters> dynamicFilters,
                JoinSpill spill,
                Optional<SortedBounds> sortedBounds,
                SettableFuture<Void> buildReady)
        {
            List<Pipeline> builds = preparedBuilds.stream().map(build -> build.bind(this)).collect(toImmutableList());
            // A staged build has one partition for each reader its exchange would have had
            ChannelLayout buildLayout = staged ? new ChannelLayout(join.getRight().getOutputSymbols()) : getOnlyElement(builds).layout;
            int partitions = staged ? getTaskConcurrency(session) : getOnlyElement(builds).drivers.orElseThrow();
            List<Type> buildTypes = buildLayout.types();
            // Hash channels follow the criteria. Domains follow each filter's own input symbol.
            List<Integer> buildChannels = buildLayout.channels(keys.build());
            Optional<JoinDomainCollector> collector = dynamicFilters.flatMap(filters -> JoinDomainCollector.create(
                    task,
                    dynamicFilterConfig,
                    plannerContext.getTypeOperators(),
                    filters.buildSymbols().entrySet().stream()
                            .collect(toImmutableMap(Map.Entry::getKey, entry -> buildLayout.channel(entry.getValue()))),
                    buildTypes,
                    filters.localFilters(),
                    filters.replicated(),
                    partitions == 1));
            Optional<CompiledJoinFilter> compiledFilter = join.getFilter().map(filter -> {
                Set<Symbol> referenced = SymbolsExtractor.extractUnique(filter);
                List<Symbol> buildSymbols = buildLayout.symbols().stream()
                        .filter(referenced::contains)
                        .collect(toImmutableList());
                List<Symbol> probeSymbols = join.getLeft().getOutputSymbols().stream()
                        .filter(referenced::contains)
                        .collect(toImmutableList());
                // Compile directly against compact build filter channels [0..B-1] (matching
                // UnchainedJoinTable.filterPages 1-to-1 with no unused slots) followed by
                // referenced probe symbols [B..B+F-1] (matching HashJoinOperator's loaded
                // probeInputPage slots 0..F-1, keeping unreferenced probe payload columns lazy).
                var inputs = new ChannelLayout(ImmutableList.<Symbol>builder()
                        .addAll(buildSymbols)
                        .addAll(probeSymbols)
                        .build());
                return new CompiledJoinFilter(
                        compileDirectJoinFilter(filter, inputs.channels(), buildSymbols.size(), getCharVarcharCoercion(session)),
                        buildSymbols,
                        probeSymbols);
            });
            // Only a query that spills at its budget spills a join, so a query that fails at its
            // budget binds no replay and keeps its pipeline widths
            SpillRuntime spillRuntime = SpillRuntime.forTask(task);
            boolean canSpill = spill.allowed() &&
                    spillStorage.isPresent() &&
                    !spillRuntime.failAtBudget() &&
                    spillRuntime.maxHeadroomTicketBytes() >= HashJoin.MIN_SPILL_WRITE_BYTES;
            Optional<SortedSearchSpec> sortedSearch = sortedBounds.map(bounds -> {
                ChannelLayout probeFilterLayout = new ChannelLayout(compiledFilter.orElseThrow().probeSymbols());
                return new SortedSearchSpec(
                        buildLayout.channel(bounds.sortSymbol()),
                        plannerContext.getTypeOperators(),
                        bounds.bounds().stream().map(bound -> compileProbeBound(bound, probeFilterLayout)).collect(toImmutableList()));
            });
            var shared = new HashJoin(
                    hashStrategyCompiler,
                    partitions,
                    buildTypes,
                    buildChannels,
                    buildLayout.channels(join.getRightOutputSymbols()),
                    collector,
                    compiledFilter.map(CompiledJoinFilter::factory).orElse(null),
                    compiledFilter.map(filter -> buildLayout.channels(filter.buildSymbols())).orElse(ImmutableList.of()),
                    join.getType() == RIGHT || join.getType() == FULL,
                    canSpill ? spillStorage : Optional.empty(),
                    join.getFilter().isEmpty() || isDeterministic(join.getFilter().get()),
                    sortedSearch);
            UncheckedCloseable noMoreProbes = onFailure.register(shared::noMoreProbes);
            if (staged) {
                // Each producer stages the exchange's input columns, in the order of its outputs
                List<List<Symbol>> inputs = ((ExchangeNode) join.getRight()).getInputs();
                List<StagingProducer> producers = new ArrayList<>();
                for (int i = 0; i < builds.size(); i++) {
                    Pipeline build = builds.get(i);
                    // The drivers of the producer's branch pipelines stage through views of its sink
                    OptionalInt drivers = build.drivers.isPresent()
                            ? OptionalInt.of(build.drivers.orElseThrow() + build.branches.stream().mapToInt(PipelineBranch::driverCount).sum())
                            : OptionalInt.empty();
                    producers.add(new StagingProducer(build.nextOperatorId, build.layout.channels(inputs.get(i)), drivers));
                }
                List<EndpointFactory<Sink>> sinks = shared.stagingFactories(join.getId(), producers, task.aggregateUserMemoryContext());
                for (int i = 0; i < builds.size(); i++) {
                    finish(builds.get(i), false, sinks.get(i));
                }
                // One task-lifecycle finalizer driver per partition builds and lends it once staging is done
                var finalizer = new Pipeline(onFailure.register(shared.finalizerSourceFactory(0, join.getId())), buildLayout, false, Optional.empty(), OptionalInt.of(partitions));
                finish(finalizer, false, shared.finalizerFactory(finalizer.nextOperatorId++, join.getId()));
            }
            else {
                Pipeline build = getOnlyElement(builds);
                checkState(build.branches.isEmpty(), "Build of join %s holds a branch", join.getId());
                finish(build, false, shared.buildFactory(build.nextOperatorId, join.getId()));
            }
            // A probe scan that waits for the build opens its reader once the tables are lent, as in stock.
            // Its wait asks for the tables when the build is ready, so only a join with such a scan asks.
            boolean gated = dynamicFilters.map(filters -> !filters.localProbes().isEmpty()).orElse(false);
            buildReady.setFuture(gated ? shared.localTablesLent() : shared.localBuildReady());
            verify(spill.branchReplay() == (probe.drivers.isEmpty() || !probe.branches.isEmpty()), "Unexpected probe drivers for join %s", join.getId());
            checkState(compiledFilter.isEmpty() || probe.layout.channels().keySet().containsAll(compiledFilter.get().probeSymbols()),
                    "Unexpected probe layout for join filter at %s",
                    join.getId());
            int operatorId = probe.nextOperatorId++;
            List<Integer> outputs = probe.layout.channels(join.getLeftOutputSymbols());
            List<Integer> filterChannels = compiledFilter
                    .map(filter -> probe.layout.channels(filter.probeSymbols()))
                    .orElse(ImmutableList.of());
            JoinType joinType = switch (join.getType()) {
                case INNER -> JoinType.INNER;
                case LEFT -> JoinType.PROBE_OUTER;
                case RIGHT -> JoinType.LOOKUP_OUTER;
                case FULL -> JoinType.FULL_OUTER;
            };
            if (canSpill && spill.branchReplay()) {
                // The replay branch runs the operators above the join, as an outer driver does
                var branchProbe = shared.branchProbeFactories(
                        operatorId, join.getId(), joinType, probe.layout.types(), probe.layout.channels(keys.probe()), filterChannels, outputs, task.aggregateUserMemoryContext());
                probe.addProbe(branchProbe.probe(), noMoreProbes, shared::addProbePipeline);
                probe.branches.add(new PipelineBranch(onFailure.register(branchProbe.replaySource()), probe.builder.operatorCount(), 1));
                probe.layout = new ChannelLayout(join.getOutputSymbols());
                return probe;
            }
            var operator = shared.probeFactory(operatorId, join.getId(), joinType, probe.layout.types(), probe.layout.channels(keys.probe()), filterChannels, outputs);
            probe.addProbe(operator, noMoreProbes, shared::addProbePipeline);
            if (join.getType() == RIGHT || join.getType() == FULL) {
                var source = onFailure.register(shared.outerFactory(operatorId, join.getId(), types(join.getLeftOutputSymbols())));
                probe.branches.add(new PipelineBranch(source, probe.builder.operatorCount(), 1));
            }
            probe.layout = new ChannelLayout(join.getOutputSymbols());
            return probe;
        }

        private ProbeBound compileProbeBound(ExtractedBound bound, ChannelLayout probeFilterLayout)
        {
            Expression expression = bound.probeExpression();
            if (expression instanceof Reference reference) {
                return ProbeBound.channel(probeFilterLayout.channel(Symbol.from(reference)), bound.upper(), bound.inclusive());
            }
            return ProbeBound.computed(
                    pageFunctionCompiler.compileProjection(expression, probeFilterLayout.channels(), getCharVarcharCoercion(session), Optional.empty()),
                    bound.upper(),
                    bound.inclusive());
        }

        private void crossJoin(JoinNode join, Pipeline probe, Pipeline build, Optional<JoinDynamicFilters> dynamicFilters)
        {
            var shared = new NestedLoopJoin(dynamicFilters.flatMap(filters -> crossJoinCollector(filters, build)));
            UncheckedCloseable noMoreProbes = onFailure.register(shared::noMoreProbes);
            List<Integer> probeBuild = finishCrossJoinBuild(join, build, shared);
            addCrossJoinProbe(join, probe, probeBuild, shared, noMoreProbes);
        }

        // A probe scan that consumes the join's own filters binds after its build dependency
        private Pipeline crossJoin(JoinNode join, Pipeline build, Prepared preparedProbe, JoinDynamicFilters dynamicFilters)
        {
            var shared = new NestedLoopJoin(crossJoinCollector(dynamicFilters, build));
            UncheckedCloseable noMoreProbes = onFailure.register(shared::noMoreProbes);
            List<Integer> probeBuild = finishCrossJoinBuild(join, build, shared);
            awaitBuild(dynamicFilters.localProbes()).setFuture(shared.localBuildReady());
            Pipeline probe = preparedProbe.bind(this);
            addCrossJoinProbe(join, probe, probeBuild, shared, noMoreProbes);
            return probe;
        }

        private List<Integer> finishCrossJoinBuild(JoinNode join, Pipeline build, NestedLoopJoin shared)
        {
            checkState(build.branches.isEmpty(), "Build of join %s holds a branch", join.getId());
            List<Integer> buildOutputs = build.layout.channels(join.getRightOutputSymbols());
            List<Integer> retainedBuild = new ArrayList<>(buildOutputs.size());
            List<Integer> probeBuild = new ArrayList<>(buildOutputs.size());
            for (int channel : buildOutputs) {
                int slot = retainedBuild.indexOf(channel);
                if (slot < 0) {
                    slot = retainedBuild.size();
                    retainedBuild.add(channel);
                }
                probeBuild.add(slot);
            }
            finish(build, false, shared.buildFactory(build.nextOperatorId, join.getId(), retainedBuild));
            return probeBuild;
        }

        // One build driver collects the replicated build's filters with the stock limits
        private Optional<JoinDomainCollector> crossJoinCollector(JoinDynamicFilters filters, Pipeline build)
        {
            checkState(filters.replicated() && build.drivers.orElse(1) == 1, "Cross join filters need one replicated build driver");
            return JoinDomainCollector.create(
                    task,
                    dynamicFilterConfig,
                    plannerContext.getTypeOperators(),
                    filters.buildSymbols().entrySet().stream()
                            .collect(toImmutableMap(Map.Entry::getKey, entry -> build.layout.channel(entry.getValue()))),
                    build.layout.types(),
                    filters.localFilters(),
                    true,
                    true);
        }

        private static void addCrossJoinProbe(JoinNode join, Pipeline probe, List<Integer> buildChannels, NestedLoopJoin shared, UncheckedCloseable noMoreProbes)
        {
            var operator = shared.probeFactory(
                    probe.nextOperatorId++,
                    join.getId(),
                    probe.layout.channels(join.getLeftOutputSymbols()),
                    buildChannels);
            probe.addProbe(operator, noMoreProbes, shared::addProbePipeline);
            probe.layout = new ChannelLayout(join.getOutputSymbols());
        }

        // The node emits its probe outputs before its build outputs
        private void spatialJoin(SpatialJoinNode join, SpatialRelationship relationship, Pipeline probe, Pipeline build)
        {
            checkState(build.branches.isEmpty() && build.drivers.orElse(1) == 1, "Build of spatial join %s needs one driver", join.getId());
            Set<Symbol> filterSymbols = relationship.filter().map(SymbolsExtractor::extractUnique).orElse(ImmutableSet.of());
            List<Symbol> buildOutputs = join.getOutputSymbols().stream().filter(join.getRight().getOutputSymbols()::contains).collect(toImmutableList());
            List<Symbol> probeOutputs = join.getOutputSymbols().stream().filter(join.getLeft().getOutputSymbols()::contains).collect(toImmutableList());
            // The index keeps the build outputs, the build columns the filter reads and a radius column
            Set<Symbol> retained = new LinkedHashSet<>(buildOutputs);
            build.layout.symbols().stream().filter(filterSymbols::contains).forEach(retained::add);
            relationship.radiusSymbol().ifPresent(retained::add);
            ChannelLayout index = new ChannelLayout(ImmutableList.copyOf(retained));
            // The index reads the probe geometry, then its partition and the probe columns the filter reads
            Set<Symbol> probeIndex = new LinkedHashSet<>();
            probeIndex.add(relationship.probeSymbol());
            join.getLeftPartitionSymbol().ifPresent(probeIndex::add);
            probe.layout.symbols().stream().filter(filterSymbols::contains).forEach(probeIndex::add);
            Optional<JoinFilterFunctionFactory> filter = relationship.filter().map(expression -> joinFilterCompiler.compileJoinFilterFunction(
                    expression,
                    new ChannelLayout(ImmutableList.<Symbol>builder().addAll(index.symbols()).addAll(probeIndex).build()).channels(),
                    index.symbols().size(),
                    getCharVarcharCoercion(session)));
            var shared = new SpatialJoin(
                    join.getType(),
                    relationship.predicate(),
                    relationship.constantRadius(),
                    join.getKdbTree().map(tree -> KdbTreeUtils.fromJson(tree).getLeaves()).orElse(ImmutableMap.of()),
                    filter,
                    index.types(),
                    index.channels(buildOutputs),
                    relationship.radiusSymbol().map(symbol -> OptionalInt.of(index.channel(symbol))).orElse(OptionalInt.empty()),
                    pagesIndexFactory);
            UncheckedCloseable noMoreProbes = onFailure.register(shared::noMoreProbes);
            finish(build, false, shared.buildFactory(
                    build.nextOperatorId,
                    join.getId(),
                    build.layout.channels(index.symbols()),
                    build.layout.channel(relationship.buildSymbol()),
                    relationship.radiusSymbol().map(symbol -> OptionalInt.of(build.layout.channel(symbol))).orElse(OptionalInt.empty()),
                    join.getRightPartitionSymbol().map(symbol -> OptionalInt.of(build.layout.channel(symbol))).orElse(OptionalInt.empty())));
            var operator = shared.probeFactory(
                    probe.nextOperatorId++,
                    join.getId(),
                    probe.layout.channels(probeOutputs),
                    types(probeOutputs),
                    probe.layout.channels(ImmutableList.copyOf(probeIndex)),
                    join.getLeftPartitionSymbol().isPresent());
            probe.addProbe(operator, noMoreProbes, shared::addProbePipeline);
            probe.layout = new ChannelLayout(join.getOutputSymbols());
        }

        private void semiJoin(SemiJoinNode join, Pipeline probe, Pipeline build, Optional<JoinDynamicFilters> dynamicFilters)
        {
            addSemiJoinProbe(join, probe, finishSemiJoinBuild(join, build, dynamicFilters));
        }

        // A probe scan that consumes the semi join's filter binds after its build dependency
        private Pipeline semiJoin(SemiJoinNode join, Pipeline build, Prepared preparedProbe, JoinDynamicFilters dynamicFilters)
        {
            SemiJoin shared = finishSemiJoinBuild(join, build, Optional.of(dynamicFilters));
            awaitBuild(dynamicFilters.localProbes()).setFuture(shared.localBuildReady());
            Pipeline probe = preparedProbe.bind(this);
            addSemiJoinProbe(join, probe, shared);
            return probe;
        }

        private SemiJoin finishSemiJoinBuild(SemiJoinNode join, Pipeline build, Optional<JoinDynamicFilters> dynamicFilters)
        {
            checkState(build.branches.isEmpty(), "Build of semi join %s holds a branch", join.getId());
            int setChannel = build.layout.channel(join.getFilteringSourceJoinSymbol());
            // Stock collects a semi join's filter with the per-driver limits, never scaled to its one build driver
            Optional<JoinDomainCollector> collector = dynamicFilters.flatMap(filters -> JoinDomainCollector.create(
                    task,
                    dynamicFilterConfig,
                    plannerContext.getTypeOperators(),
                    filters.buildSymbols().entrySet().stream()
                            .collect(toImmutableMap(Map.Entry::getKey, entry -> build.layout.channel(entry.getValue()))),
                    build.layout.types(),
                    filters.localFilters(),
                    filters.replicated(),
                    false));
            var shared = new SemiJoin(join.getFilteringSourceJoinSymbol().type(), plannerContext.getTypeOperators(), collector);
            finish(build, false, shared.buildFactory(build.nextOperatorId, join.getId(), setChannel));
            return shared;
        }

        private void addSemiJoinProbe(SemiJoinNode join, Pipeline probe, SemiJoin shared)
        {
            probe.addProbe(
                    shared.probeFactory(probe.nextOperatorId++, join.getId(), probe.layout.channel(join.getSourceJoinSymbol())),
                    onFailure.register(shared::noMoreProbes),
                    shared::addProbePipeline);
            probe.layout = new ChannelLayout(join.getOutputSymbols());
        }
    }

    // Grouped VARCHAR min, max and any_value copy each value they keep, so no grouped state holds
    // a view of input storage that a reader can reuse. The copying factory is grouped only.
    private AggregatorFactory aggregator(Aggregation aggregation, Step step, ChannelLayout input, boolean grouped)
    {
        ResolvedFunction function = aggregation.getResolvedFunction();
        var implementation = plannerContext.getFunctionManager().getAggregationImplementation(function);
        AccumulatorFactory accumulator = grouped
                ? VarcharExtremaAccumulatorFactory.forFunction(function).orElseGet(() -> stockAccumulator(function, implementation))
                : stockAccumulator(function, implementation);
        Type stateType = getOnlyElement(implementation.getAccumulatorStateDescriptors()).getSerializer().getSerializedType();
        // INTERMEDIATE and FINAL count consume a state channel even though count(*) has no raw arguments.
        List<Integer> channels = aggregation.getArguments().stream().map(Symbol::from).map(input::channel).collect(toImmutableList());
        OptionalInt maskChannel = aggregation.getMask().map(symbol -> OptionalInt.of(input.channel(symbol))).orElse(OptionalInt.empty());
        return new AggregatorFactory(accumulator, step, stateType, function.signature().getReturnType(), channels, maskChannel, true, ImmutableList.of());
    }

    private AggregatorFactory generalAggregator(Symbol output, Aggregation aggregation, Step step, ChannelLayout input, Session session)
    {
        if (!step.isInputRaw()) {
            ResolvedFunction function = aggregation.getResolvedFunction();
            List<Type> intermediateTypes = plannerContext.getFunctionManager().getAggregationImplementation(function)
                    .getAccumulatorStateDescriptors().stream()
                    .map(descriptor -> descriptor.getSerializer().getSerializedType())
                    .collect(toImmutableList());
            Type intermediateType = intermediateTypes.size() == 1 ? getOnlyElement(intermediateTypes) : RowType.anonymous(intermediateTypes);
            List<Symbol> nonLambdaArguments = aggregation.getArguments().stream()
                    .filter(argument -> !(argument instanceof Lambda))
                    .map(Symbol::from)
                    .collect(toImmutableList());
            checkArgument(input.types().get(input.channel(getOnlyElement(nonLambdaArguments))).equals(intermediateType),
                    "Intermediate input type mismatch for %s",
                    function.name());
        }
        AggregatorFactory factory = LocalExecutionPlanner.buildAggregatorFactory(
                input.channels(),
                input.types(),
                aggregation,
                step,
                plannerContext,
                session,
                hashStrategyCompiler,
                pagesIndexFactory,
                flatSortCodecCompiler,
                this::stockAccumulator);
        checkArgument(output.type().equals(factory.getOutputType()),
                "Aggregation output type mismatch for %s",
                aggregation.getResolvedFunction().name());
        return factory;
    }

    private DirectFilterFactory compileDirectJoinFilter(
            Expression filter,
            Map<Symbol, Integer> layout,
            int leftBlocksSize,
            CharVarcharCoercion charVarcharCoercion)
    {
        Expression canonicalFilter = JoinFilterFunctionCompiler.canonicalizeReferences(filter, layout);
        return uncheckedCacheGet(
                directJoinFilters,
                new DirectJoinFilterCacheKey(canonicalFilter, leftBlocksSize, charVarcharCoercion),
                () -> {
                    Class<? extends InternalJoinFilterFunction> filterClass = joinFilterCompiler.compileInternalJoinFilterFunction(
                            canonicalFilter,
                            layout,
                            leftBlocksSize,
                            charVarcharCoercion);
                    Constructor<? extends InternalJoinFilterFunction> constructor;
                    try {
                        constructor = filterClass.getConstructor(ConnectorSession.class);
                    }
                    catch (NoSuchMethodException e) {
                        throw new RuntimeException(e);
                    }
                    return session -> {
                        try {
                            return constructor.newInstance(session);
                        }
                        catch (ReflectiveOperationException e) {
                            throw new RuntimeException(e);
                        }
                    };
                });
    }

    private record DirectJoinFilterCacheKey(Expression filter, int leftBlocksSize, CharVarcharCoercion charVarcharCoercion)
    {
        private DirectJoinFilterCacheKey
        {
            requireNonNull(filter, "filter is null");
            requireNonNull(charVarcharCoercion, "charVarcharCoercion is null");
        }
    }

    private AccumulatorFactory stockAccumulator(ResolvedFunction function, AggregationImplementation implementation)
    {
        return uncheckedCacheGet(accumulators, function, () -> generateAccumulatorFactory(
                function.signature(),
                implementation,
                function.functionNullability(),
                specializeAggregationLoops));
    }

    private static List<Type> types(List<Symbol> symbols)
    {
        return symbols.stream().map(Symbol::type).collect(toImmutableList());
    }

    // Whether a join may spill, and whether its spilled rows replay on a branch driver
    private record JoinSpill(boolean allowed, boolean branchReplay) {}

    // An extra pipeline that starts from its own source and runs a suffix of the main pipeline's operators
    private record PipelineBranch(EndpointFactory<Source> source, int firstOperator, int driverCount) {}

    // A join probe at operatorIndex whose shared join retains a pipeline reference for each branch starting at or before it
    private record PipelineProbe(int operatorIndex, Supplier<UncheckedCloseable> addPipeline) {}

    private static final class Pipeline
    {
        private final PipelinePlan.Builder builder = new PipelinePlan.Builder();
        private final EndpointFactory<Source> source;
        private final boolean inputDriver;
        private final Optional<PlanNodeId> sourceId;
        private final OptionalInt drivers;
        private final List<PipelineBranch> branches = new ArrayList<>();
        private final List<PipelineProbe> probes = new ArrayList<>();
        private ChannelLayout layout;
        private int nextOperatorId = 1;

        private Pipeline(EndpointFactory<Source> source, ChannelLayout layout, boolean inputDriver, Optional<PlanNodeId> sourceId, OptionalInt drivers)
        {
            this.source = source;
            this.layout = layout;
            this.inputDriver = inputDriver;
            this.sourceId = sourceId;
            this.drivers = drivers;
        }

        private void addProbe(OperatorFactory operator, UncheckedCloseable noMoreProbes, Supplier<UncheckedCloseable> addPipeline)
        {
            probes.add(new PipelineProbe(builder.operatorCount(), addPipeline));
            builder.addProbe(operator, noMoreProbes);
        }
    }
}
