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
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ImmutableSetMultimap;
import com.google.common.collect.SetMultimap;
import com.google.inject.Inject;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.cache.NonEvictableCache;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.ExplainAnalyzeContext;
import io.trino.execution.TaskId;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.buffer.OutputBuffer;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TableFunctionHandle;
import io.trino.operator.DirectExchangeClientSupplier;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.FlatSortCodecCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.PagesIndex;
import io.trino.operator.TaskContext;
import io.trino.operator.aggregation.AccumulatorFactory;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.partial.PartialAggregationController;
import io.trino.operator.exchange.LocalExchange;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.server.protocol.spooling.QueryDataEncoders;
import io.trino.spi.NodeVersion;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.SqlRow;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.function.AggregationImplementation;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.FunctionKind;
import io.trino.spi.spool.SpoolingManager;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import io.trino.split.PageSourceManager;
import io.trino.sql.DynamicFilters;
import io.trino.sql.PlannerContext;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.gen.columnar.ColumnarFilterCompiler;
import io.trino.sql.gen.columnar.DynamicPageFilter;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrUtils;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.AdaptivePlanner;
import io.trino.sql.planner.CompilerConfig;
import io.trino.sql.planner.LocalExecutionPlanner;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.AdaptivePlanNode;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.ExplainAnalyzeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.type.BlockTypeOperators;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getAdaptivePartialAggregationUniqueRowsRatioThreshold;
import static io.trino.SystemSessionProperties.getDynamicRowFilterSelectivityThreshold;
import static io.trino.SystemSessionProperties.getTaskConcurrency;
import static io.trino.SystemSessionProperties.getWriterScalingMinDataProcessed;
import static io.trino.SystemSessionProperties.isAdaptiveFilterReorderingEnabled;
import static io.trino.SystemSessionProperties.isAdaptivePartialAggregationEnabled;
import static io.trino.SystemSessionProperties.isEnableDynamicRowFiltering;
import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.execution.buffer.PagesSerdes.createExchangePagesSerdeFactory;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.RetryPolicy.NONE;
import static io.trino.operator.aggregation.AccumulatorCompiler.generateAccumulatorFactory;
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
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static java.lang.Math.max;
import static java.lang.Math.min;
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
    private final ColumnarFilterCompiler columnarFilterCompiler;
    private final PageFunctionCompiler pageFunctionCompiler;
    private final DirectExchangeClientSupplier exchangeClients;
    private final ExchangeManagerRegistry exchangeManagerRegistry;
    private final OrderingCompiler orderingCompiler;
    private final FlatSortCodecCompiler flatSortCodecCompiler;
    private final NullSafeHashCompiler hashCompiler;
    private final PagesIndex.Factory pagesIndexFactory;
    private final Optional<SpillStorage> spillStorage;
    private final QueryDataEncoders encoders;
    private final Optional<SpoolingManager> spoolingManager;
    private final NodeVersion version;
    private final Optional<ExplainAnalyzeContext> explainAnalyzeContext;

    @Inject
    public V2LocalExecutionPlanner(
            PlannerContext plannerContext,
            PageSourceManager pageSourceManager,
            PartitionFunctionProvider partitionFunctionProvider,
            BlockTypeOperators blockTypeOperators,
            TaskManagerConfig config,
            FlatHashStrategyCompiler hashStrategyCompiler,
            CompilerConfig compilerConfig,
            ColumnarFilterCompiler columnarFilterCompiler,
            PageFunctionCompiler pageFunctionCompiler,
            DirectExchangeClientSupplier exchangeClients,
            ExchangeManagerRegistry exchangeManagerRegistry,
            OrderingCompiler orderingCompiler,
            FlatSortCodecCompiler flatSortCodecCompiler,
            NullSafeHashCompiler hashCompiler,
            PagesIndex.Factory pagesIndexFactory,
            Optional<SpillStorage> spillStorage,
            QueryDataEncoders encoders,
            Optional<SpoolingManager> spoolingManager,
            NodeVersion version,
            Optional<ExplainAnalyzeContext> explainAnalyzeContext)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.pageSourceManager = requireNonNull(pageSourceManager, "pageSourceManager is null");
        this.partitionFunctionProvider = requireNonNull(partitionFunctionProvider, "partitionFunctionProvider is null");
        this.blockTypeOperators = requireNonNull(blockTypeOperators, "blockTypeOperators is null");
        this.outputs = new TaskOutputEndpoints(partitionFunctionProvider, blockTypeOperators, config);
        this.maxLocalExchangeBufferSize = config.getMaxLocalExchangeBufferSize();
        this.maxPartialMemory = config.getMaxPartialAggregationMemoryUsage();
        this.hashStrategyCompiler = requireNonNull(hashStrategyCompiler, "hashStrategyCompiler is null");
        this.specializeAggregationLoops = compilerConfig.isSpecializeAggregationLoops();
        this.columnarFilterCompiler = requireNonNull(columnarFilterCompiler, "columnarFilterCompiler is null");
        this.pageFunctionCompiler = requireNonNull(pageFunctionCompiler, "pageFunctionCompiler is null");
        this.exchangeClients = requireNonNull(exchangeClients, "exchangeClients is null");
        this.exchangeManagerRegistry = requireNonNull(exchangeManagerRegistry, "exchangeManagerRegistry is null");
        this.orderingCompiler = requireNonNull(orderingCompiler, "orderingCompiler is null");
        this.flatSortCodecCompiler = requireNonNull(flatSortCodecCompiler, "flatSortCodecCompiler is null");
        this.hashCompiler = requireNonNull(hashCompiler, "hashCompiler is null");
        this.pagesIndexFactory = requireNonNull(pagesIndexFactory, "pagesIndexFactory is null");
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

    // A local exchange hashing a stream, and the nodes from the stream down to it
    private record LocalStream(ExchangeNode exchange, List<PlanNode> path) {}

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

        private Prepared(Session session, PlanFragment fragment, Function<Binding, Pipeline> source)
        {
            this.session = session;
            this.fragment = fragment;
            this.source = source;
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

    @VisibleForTesting
    static boolean usesFastAggregationPath(Session session, PlanFragment fragment, AggregationNode node)
    {
        var planning = new Planning(session, unwrapAdaptivePlan(fragment));
        AggregationNode current = (AggregationNode) unwrapAdaptivePlan(node);
        return planning.supportsStreamingAggregation(current) || planning.supportsSingleGlobal(current) || planning.supports(current);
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
        private final Map<FilterNode, DynamicFilters.ExtractResult> predicates = new IdentityHashMap<>();

        private Planning(Session session, PlanFragment fragment)
        {
            this.session = session;
            this.fragment = fragment;
            scans = new HashSet<>(fragment.getPartitionedSources());
        }

        private Preparation prepare(PlanNode node, StreamRequirement required)
        {
            return prepareNode(node, required);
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
                    yield new Prepared(session, fragment, binding -> binding.remote(remote, readers));
                }
                case ExchangeNode exchange when exchange.getScope() == LOCAL && exchange.getType() != REPLICATE -> exchange(exchange, required);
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
            return new Prepared(session, fragment, source);
        }

        private static boolean containsDynamicFilter(Collection<Expression> expressions)
        {
            return expressions.stream().flatMap(IrUtils::preOrder).anyMatch(DynamicFilters::isDynamicFilter);
        }

        // The scan case checks a filter's predicate before filterBatchScan splits it, so extract it once.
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
                Preparation producer = prepare(source, width);
                if (!(producer instanceof Prepared prepared)) {
                    return producer;
                }
                producers.add(prepared);
            }
            return new Prepared(session, fragment, binding -> binding.exchange(exchange, readers, producers));
        }

        private static boolean supports(RemoteSourceNode remote)
        {
            // Like stock, an unordered source reads a query retry's deduplicated output and a task
            // retry's spooled output alike, and only a direct gather merges sorted streams
            return remote.getOrderingScheme()
                    .map(ordering -> remote.getRetryPolicy() == NONE && remote.getExchangeType() == GATHER && remote.getOutputSymbols().containsAll(ordering.orderBy()))
                    .orElse(true);
        }

        private static boolean hasDistinctSymbols(List<Symbol> symbols)
        {
            return ImmutableSet.copyOf(symbols).size() == symbols.size();
        }

        private static boolean isRepartitionedRemoteSource(PlanNode node)
        {
            return node instanceof RemoteSourceNode remote && remote.getExchangeType() == REPARTITION && remote.getSourceFragmentIds().size() == 1;
        }

        // Each stream of a LOCAL exchange hashing some of the keys holds complete groups of them,
        // since every input of the exchange hashes its rows to the same readers. The nodes between
        // keep each stream's rows and the hashed symbols: projections that are identity on them,
        // filters, mark distinct, final and single aggregations grouped on them, grouping sets that
        // all hold them, unnests that replicate them, and unique ids.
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
        // them. localStream judges each one here, following StreamPropertyDerivations.
        private static boolean preservesHashedColumns(PlanNode link, Set<Symbol> hashed)
        {
            return switch (link) {
                case ProjectNode project -> hashed.stream().allMatch(project.getAssignments()::isIdentity);
                case AggregationNode grouped -> grouped.getGroupingKeys().containsAll(hashed);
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

        private boolean hasFixedConnectorDistribution()
        {
            PartitioningHandle distribution = fragment.getPartitioning();
            return distribution.getCatalogHandle().isPresent() && !distribution.isScaleWriters() && !distribution.isSingleNode();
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
                    !hasDistinctSymbols(node.getOutputSymbols()) || !preservesUniqueIdGroups(node, false, false)) {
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
                    (node.getStep() == Step.SINGLE && localStream(node.getSource(), node.getGroupingKeys()).isPresent())) &&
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
        // current group. V2 binds it as a hash distinct, which holds every key and charges them to
        // the operator's memory. A hash aggregation below it in the same stream must already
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
                        preservesUniqueIdGroups(aggregation, !aggregation.isStreamable(), true)) {
                    streams = required;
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

        private static boolean supports(RowNumberNode rowNumber)
        {
            List<Symbol> inputs = rowNumber.getSource().getOutputSymbols();
            return rowNumber.getRowNumberSymbol().type().equals(BIGINT) &&
                    !inputs.contains(rowNumber.getRowNumberSymbol()) &&
                    inputs.containsAll(rowNumber.getPartitionBy());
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
            pipelines.add(input.builder.build(pipelines.size(), input.inputDriver, output, input.sourceId, input.source, sink, input.drivers));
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

        private void assignUniqueId(AssignUniqueId node, Pipeline input)
        {
            input.builder.add(AssignUniqueIdOperator.createOperatorFactory(
                    input.nextOperatorId++,
                    node.getId(),
                    assignUniqueIdValuePool));
            input.layout = new ChannelLayout(node.getOutputSymbols());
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
                    task.aggregateUserMemoryContext());
            return new Pipeline(onFailure.register(source), new ChannelLayout(scan.getOutputSymbols()), true, Optional.of(source.planNodeId()), OptionalInt.empty());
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

    private static final class Pipeline
    {
        private final PipelinePlan.Builder builder = new PipelinePlan.Builder();
        private final EndpointFactory<Source> source;
        private final boolean inputDriver;
        private final Optional<PlanNodeId> sourceId;
        private final OptionalInt drivers;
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
    }
}
