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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Inject;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.ExplainAnalyzeContext;
import io.trino.execution.TaskId;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.buffer.OutputBuffer;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.metadata.TableFunctionHandle;
import io.trino.operator.DirectExchangeClientSupplier;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.TaskContext;
import io.trino.operator.exchange.LocalExchange;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.server.protocol.spooling.QueryDataEncoders;
import io.trino.spi.NodeVersion;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.SqlRow;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.spool.SpoolingManager;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.split.PageSourceManager;
import io.trino.sql.DynamicFilters;
import io.trino.sql.PlannerContext;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.gen.columnar.ColumnarFilterCompiler;
import io.trino.sql.gen.columnar.DynamicPageFilter;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrUtils;
import io.trino.sql.planner.AdaptivePlanner;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.AdaptivePlanNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.ExplainAnalyzeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.LimitNode;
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
import static io.trino.SystemSessionProperties.getDynamicRowFilterSelectivityThreshold;
import static io.trino.SystemSessionProperties.getTaskConcurrency;
import static io.trino.SystemSessionProperties.getWriterScalingMinDataProcessed;
import static io.trino.SystemSessionProperties.isAdaptiveFilterReorderingEnabled;
import static io.trino.SystemSessionProperties.isEnableDynamicRowFiltering;
import static io.trino.execution.buffer.PagesSerdes.createExchangePagesSerdeFactory;
import static io.trino.operator.RetryPolicy.NONE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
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
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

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
    private final TaskOutputEndpoints outputs;
    private final DataSize maxLocalExchangeBufferSize;
    private final FlatHashStrategyCompiler hashStrategyCompiler;
    private final ColumnarFilterCompiler columnarFilterCompiler;
    private final PageFunctionCompiler pageFunctionCompiler;
    private final DirectExchangeClientSupplier exchangeClients;
    private final ExchangeManagerRegistry exchangeManagerRegistry;
    private final OrderingCompiler orderingCompiler;
    private final NullSafeHashCompiler hashCompiler;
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
            ColumnarFilterCompiler columnarFilterCompiler,
            PageFunctionCompiler pageFunctionCompiler,
            DirectExchangeClientSupplier exchangeClients,
            ExchangeManagerRegistry exchangeManagerRegistry,
            OrderingCompiler orderingCompiler,
            NullSafeHashCompiler hashCompiler,
            Optional<SpillStorage> spillStorage,
            QueryDataEncoders encoders,
            Optional<SpoolingManager> spoolingManager,
            NodeVersion version,
            Optional<ExplainAnalyzeContext> explainAnalyzeContext)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.pageSourceManager = requireNonNull(pageSourceManager, "pageSourceManager is null");
        this.partitionFunctionProvider = requireNonNull(partitionFunctionProvider, "partitionFunctionProvider is null");
        this.outputs = new TaskOutputEndpoints(partitionFunctionProvider, blockTypeOperators, config);
        this.maxLocalExchangeBufferSize = config.getMaxLocalExchangeBufferSize();
        this.hashStrategyCompiler = requireNonNull(hashStrategyCompiler, "hashStrategyCompiler is null");
        this.columnarFilterCompiler = requireNonNull(columnarFilterCompiler, "columnarFilterCompiler is null");
        this.pageFunctionCompiler = requireNonNull(pageFunctionCompiler, "pageFunctionCompiler is null");
        this.exchangeClients = requireNonNull(exchangeClients, "exchangeClients is null");
        this.exchangeManagerRegistry = requireNonNull(exchangeManagerRegistry, "exchangeManagerRegistry is null");
        this.orderingCompiler = requireNonNull(orderingCompiler, "orderingCompiler is null");
        this.hashCompiler = requireNonNull(hashCompiler, "hashCompiler is null");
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

    private static final class Planning
    {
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
        // or a SINGLE stream (below a final LIMIT, for example). A node that cannot meet it, such as
        // a scan under a SINGLE requirement, declines the fragment rather than inserting an exchange,
        // turning a parallel source into a singleton, or applying a single-stream operator, such as
        // a final limit, independently to each split.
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
                case DistinctLimitNode distinctLimit when supports(distinctLimit) -> {
                    if (!distinctLimit.isPartial() && required != StreamRequirement.ANY && required != StreamRequirement.SINGLE) {
                        yield new Declined("Incompatible stream requirement above final DistinctLimitNode " + distinctLimit.getId());
                    }
                    yield append(
                            distinctLimit.getSource(),
                            distinctLimit.isPartial() ? required : StreamRequirement.SINGLE,
                            (binding, input) -> binding.distinctLimit(distinctLimit, input));
                }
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

        // Each stream of a LOCAL exchange hashing some of the keys holds complete groups of them,
        // since every input of the exchange hashes its rows to the same readers. The nodes between
        // keep each stream's rows and the hashed symbols: projections that are identity on them,
        // filters, unnests that replicate them, and unique ids.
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
                case UnnestNode unnest -> unnest.getReplicateSymbols().containsAll(hashed);
                // Each row keeps its stream and gains an id that the exchange did not hash, so the
                // groups still need this exchange.
                case AssignUniqueId uniqueId -> uniqueId.getSource().getOutputSymbols().containsAll(hashed) &&
                        !hashed.contains(uniqueId.getIdColumn());
                default -> link.getOutputSymbols().containsAll(hashed);
            };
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

        private static boolean supports(DistinctLimitNode node)
        {
            Set<Symbol> inputs = ImmutableSet.copyOf(node.getSource().getOutputSymbols());
            return node.getLimit() >= 0 &&
                    !node.getDistinctSymbols().isEmpty() &&
                    inputs.size() == node.getSource().getOutputSymbols().size() &&
                    inputs.containsAll(node.getDistinctSymbols()) &&
                    hasDistinctSymbols(node.getOutputSymbols());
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
