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
package io.trino.server;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.DynamicFilterLimits;
import io.trino.operator.JoinDomainBuilder;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.Type;
import io.trino.split.DynamicFilterWaitTier;
import io.trino.sql.DynamicFilters;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.UnionNode;

import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.cost.PlanNodeStatsEstimate.DEFAULT_DATA_SIZE_PER_COLUMN;
import static io.trino.operator.AppendOnlyVariableWidthData.POINTER_SIZE;
import static io.trino.operator.join.JoinUtils.isBuildSideReplicated;
import static io.trino.server.DynamicFilterService.getDynamicFilterSymbolsProducedInPlanNode;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

/**
 * Estimates from the plan statistics what the dynamic filters of a join save a table scan that consumes them: the
 * fraction of the probe rows each filter keeps, the work of the build, and the work of the probe. An estimator serves a
 * single analysis of a plan.
 */
final class DynamicFilterBenefitEstimator
{
    private final StatsAndCosts statsAndCosts;
    private final OutputSymbols outputSymbols;
    private final Set<DynamicFilterId> singleTaskDynamicFilters;
    private final BenefitParameters parameters;
    private final Map<PlanNode, Integer> sourceIndexes;

    /**
     * @param singleTaskDynamicFilters the dynamic filters produced in a stage that runs in a single task
     * @param sourceIndexes the index of each node of the plan among the sources of its parent
     */
    DynamicFilterBenefitEstimator(
            StatsAndCosts statsAndCosts,
            OutputSymbols outputSymbols,
            Set<DynamicFilterId> singleTaskDynamicFilters,
            BenefitParameters parameters,
            Map<PlanNode, Integer> sourceIndexes)
    {
        this.statsAndCosts = requireNonNull(statsAndCosts, "statsAndCosts is null");
        this.outputSymbols = requireNonNull(outputSymbols, "outputSymbols is null");
        this.singleTaskDynamicFilters = requireNonNull(singleTaskDynamicFilters, "singleTaskDynamicFilters is null");
        this.parameters = requireNonNull(parameters, "parameters is null");
        this.sourceIndexes = requireNonNull(sourceIndexes, "sourceIndexes is null");
    }

    /**
     * @param path the nodes from the scan up to the probe input of the producer
     */
    List<FilterEstimate> filterEstimates(
            FilterNode consumer,
            PlanNode producer,
            Map<DynamicFilterId, List<DynamicFilters.Descriptor>> filters,
            List<PlanNode> path)
    {
        boolean singleTask = singleTaskDynamicFilters.containsAll(filters.keySet());
        PlanNodeStatsEstimate buildStats = stats(statsAndCosts, buildSource(producer));
        PlanNodeStatsEstimate consumerStats = stats(statsAndCosts, consumer);

        ImmutableList.Builder<FilterEstimate> estimates = ImmutableList.builder();
        filters.forEach((filterId, descriptors) -> {
            Symbol buildSymbol = buildSymbol(producer, filterId);
            double buildDistinctValues = buildStats.getSymbolStatistics(buildSymbol).getDistinctValuesCount();
            // A range keeps an unknown fraction of rows, and an equality that matches nulls, as for IS NOT DISTINCT FROM,
            // keeps the rows with nulls, which distinct values do not count, so neither has an estimate.
            Map<Symbol, Double> probeDistinctValues = descriptors.stream()
                    .filter(descriptor -> descriptor.getOperator() == EQUAL && !descriptor.isNullAllowed())
                    .map(descriptor -> Symbol.from(descriptor.getInput()))
                    .distinct()
                    .collect(toImmutableMap(identity(), scanSymbol -> probeDistinctValues(producer, buildSymbol, scanSymbol, path, consumerStats)));
            Map<Symbol, Double> scanDistinctValues = probeDistinctValues.keySet().stream()
                    .collect(toImmutableMap(identity(), scanSymbol -> consumerStats.getSymbolStatistics(scanSymbol).getDistinctValuesCount()));
            estimates.add(new FilterEstimate(filterId, buildDistinctValues, probeDistinctValues, scanDistinctValues, distinctValuesLimit(producer, buildSymbol, buildStats, singleTask)));
        });
        return estimates.build();
    }

    /**
     * The most distinct values the build collects for a dynamic filter, from the limits of each driver and task that
     * collects it, and of the coordinator for the whole filter. Each task of a partitioned build collects its own values,
     * while a replicated build and a build in a stage with a single task collect them in one task. A join collects with
     * every driver of the task, and a semi join with a single driver.
     * <p>
     * The filters of a join share the size limit of the task, but each is judged as if it had the whole limit, since a
     * filter that gives up its list takes no space. So a scan can wait for filters that are only ranges when several large
     * keys exceed the limit together.
     */
    private double distinctValuesLimit(PlanNode producer, Symbol buildSymbol, PlanNodeStatsEstimate buildStats, boolean singleTask)
    {
        boolean replicated = isBuildSideReplicated(producer);
        DynamicFilterLimits limits = replicated ? parameters.limits() : parameters.partitionedLimits();
        int tasks = replicated || singleTask ? 1 : parameters.estimatedTasks();
        int drivers = producer instanceof SemiJoinNode ? 1 : parameters.taskConcurrency();
        double bytesPerListValue = bytesPerListValue(buildSymbol, buildStats);
        // double products, so that large settings cannot overflow into a negative limit
        double valuesPerTask = min(drivers * valuesPerDriver(limits, buildSymbol, buildStats), limits.maxSizePerOperator().toBytes() / bytesPerListValue);
        return min(tasks * valuesPerTask, parameters.maxSizePerFilter().toBytes() / bytesPerListValue);
    }

    /**
     * The most distinct values a build driver collects. {@link JoinDomainBuilder} keeps them in a hash table with a flat
     * record and a control byte per slot, whose capacity is a power of two and which is at most 15/16 full. The bytes of
     * variable width values are outside the table.
     */
    private static double valuesPerDriver(DynamicFilterLimits limits, Symbol buildSymbol, PlanNodeStatsEstimate buildStats)
    {
        Type type = buildSymbol.type();
        long maxSize = limits.maxSizePerDriver().toBytes();
        int bytesPerSlot = type.getFlatFixedSize() + Byte.BYTES + (type.isFlatVariableWidth() ? POINTER_SIZE : 0);
        long maxCapacity = Long.highestOneBit(maxSize / bytesPerSlot);
        double values = maxCapacity * 15.0 / 16;
        if (type.isFlatVariableWidth()) {
            // a smaller table leaves more space for the bytes of the values
            values = 0;
            for (long capacity = maxCapacity; capacity > 0; capacity /= 2) {
                values = max(values, min(capacity * 15.0 / 16, (maxSize - capacity * bytesPerSlot) / averageSize(buildSymbol, buildStats)));
            }
        }
        return min(limits.maxDistinctValuesPerDriver(), values);
    }

    static boolean isUnion(PlanNode node)
    {
        return node instanceof UnionNode || (node instanceof ExchangeNode exchange && exchange.getSources().size() > 1);
    }

    static PlanNode buildSource(PlanNode producer)
    {
        return switch (producer) {
            case JoinNode join -> join.getRight();
            case SemiJoinNode semiJoin -> semiJoin.getFilteringSource();
            default -> throw new IllegalArgumentException("Unexpected dynamic filter producer: " + producer);
        };
    }

    static Symbol buildSymbol(PlanNode producer, DynamicFilterId filterId)
    {
        return requireNonNull(getDynamicFilterSymbolsProducedInPlanNode(producer).get(filterId), () -> "Dynamic filter %s is not produced by %s".formatted(filterId, producer));
    }

    static PlanNodeStatsEstimate stats(StatsAndCosts statsAndCosts, PlanNode node)
    {
        return statsAndCosts.getStats().getOrDefault(node.getId(), PlanNodeStatsEstimate.unknown());
    }

    /**
     * The distinct values of the probe symbol the join compares with the build symbol for the scan symbol. They
     * come from the statistics of the scan's branch of any union or join on the path, and from the statistics of the
     * scan's filter when the join names no probe symbol, as for a dynamic filter from a join filter clause.
     *
     * @param path the nodes from the scan up to the probe input of the join
     */
    private double probeDistinctValues(
            PlanNode producer,
            Symbol buildSymbol,
            Symbol scanSymbol,
            List<PlanNode> path,
            PlanNodeStatsEstimate consumerStats)
    {
        Optional<Symbol> probeSymbol = probeSymbol(producer, buildSymbol, scanSymbol);
        if (probeSymbol.isPresent()) {
            Optional<NodeSymbol> branchSymbol = branchSymbol(probeSymbol.get(), path);
            if (branchSymbol.isEmpty()) {
                // the probe symbol does not map to the scan's branch, so its distinct values in the branch are unknown
                return Double.NaN;
            }
            double distinctValues = stats(statsAndCosts, branchSymbol.get().node()).getSymbolStatistics(branchSymbol.get().symbol()).getDistinctValuesCount();
            if (Double.isFinite(distinctValues)) {
                return distinctValues;
            }
        }
        return consumerStats.getSymbolStatistics(scanSymbol).getDistinctValuesCount();
    }

    /**
     * The probe symbol the join compares with the build symbol for the scan symbol. When the join compares the build
     * symbol with several probe symbols, as in {@code a.x = c.k AND b.y = c.k}, the filter reaches the scans of each
     * of them, so the probe symbol is the scan symbol, and empty when the scan feeds it through a projection, so the
     * caller falls back to the scan symbol.
     */
    private static Optional<Symbol> probeSymbol(PlanNode producer, Symbol buildSymbol, Symbol scanSymbol)
    {
        return switch (producer) {
            case JoinNode join -> {
                List<Symbol> probeSymbols = join.getCriteria().stream()
                        .filter(clause -> clause.getRight().equals(buildSymbol))
                        .map(JoinNode.EquiJoinClause::getLeft)
                        .collect(toImmutableList());
                if (probeSymbols.size() == 1) {
                    yield Optional.of(probeSymbols.getFirst());
                }
                yield probeSymbols.contains(scanSymbol) ? Optional.of(scanSymbol) : Optional.empty();
            }
            case SemiJoinNode semiJoin -> Optional.of(semiJoin.getSourceJoinSymbol());
            default -> Optional.empty();
        };
    }

    /**
     * The symbol of the scan's branch that the probe symbol carries, with the node whose statistics describe it.
     * Above a node that merges the scan's rows with rows or columns from elsewhere, a union or a join, the probe
     * symbol can carry values that do not come from the scan, so it maps down to the input symbol of the scan's
     * branch: through the symbol mapping of a union or exchange, through a projection that passes it through, and
     * through the equi-join criteria of a join whose other source produces it. Empty when it does not map, or when an
     * operator above such a node computes it.
     *
     * @param path the nodes from the scan up to the probe input of the join
     */
    private Optional<NodeSymbol> branchSymbol(Symbol probeSymbol, List<PlanNode> path)
    {
        // the lowest node of the path with several sources, which can merge rows or columns from elsewhere
        int lowestMerging = 1;
        while (lowestMerging < path.size() && path.get(lowestMerging).getSources().size() <= 1) {
            lowestMerging++;
        }
        // Below the lowest such node or union, the symbol of each node is an output of the node below it, and only
        // a union or a join changes the branch symbol, so the rest of the path cannot change the result.
        int lowestMapping = lowestMerging;
        for (int index = 1; index < lowestMerging; index++) {
            if (path.get(index) instanceof UnionNode) {
                lowestMapping = index;
                break;
            }
        }
        NodeSymbol branchSymbol = new NodeSymbol(path.getLast(), probeSymbol);
        Symbol symbol = probeSymbol;
        for (int index = path.size() - 1; index >= lowestMapping; index--) {
            PlanNode node = path.get(index);
            PlanNode source = path.get(index - 1);
            if (node instanceof UnionNode union) {
                List<Symbol> inputs = union.getSymbolMapping().get(symbol);
                if (inputs.isEmpty()) {
                    return Optional.empty();
                }
                symbol = inputs.get(sourceIndex(union, source));
                branchSymbol = new NodeSymbol(source, symbol);
            }
            else if (node instanceof ExchangeNode exchange) {
                int position = outputSymbols.position(exchange, symbol);
                if (position < 0) {
                    return Optional.empty();
                }
                symbol = exchange.getInputs().get(sourceIndex(exchange, source)).get(position);
                if (isUnion(exchange)) {
                    branchSymbol = new NodeSymbol(source, symbol);
                }
            }
            else if (node instanceof ProjectNode project && project.getAssignments().get(symbol) instanceof Reference reference) {
                // the projection passes the symbol through, possibly under another name
                symbol = Symbol.from(reference);
            }
            else if (!outputSymbols.contains(source, symbol)) {
                if (node instanceof JoinNode join) {
                    Optional<Symbol> sourceSymbol = equatedSymbol(join, source, symbol);
                    if (sourceSymbol.isEmpty()) {
                        return Optional.empty();
                    }
                    symbol = sourceSymbol.get();
                    branchSymbol = new NodeSymbol(source, symbol);
                }
                else if (index >= lowestMerging) {
                    // the node takes the symbol from another source, or computes it from inputs that may not come from the scan
                    return Optional.empty();
                }
                else {
                    // the node computes the symbol from the scan's rows alone
                    return Optional.of(branchSymbol);
                }
            }
        }
        return Optional.of(branchSymbol);
    }

    /**
     * The symbol of the join source that the equi-join criteria equate with the symbol from the other source. Empty
     * when they equate it with several symbols of the source, as in {@code a.x = b.y1 AND a.x = b.y2}, since the
     * distinct values of the one the scan's filter applies to are then unknown.
     */
    private static Optional<Symbol> equatedSymbol(JoinNode join, PlanNode source, Symbol symbol)
    {
        List<Symbol> sourceSymbols = equatedSymbols(join, source, symbol);
        return sourceSymbols.size() == 1 ? Optional.of(sourceSymbols.getFirst()) : Optional.empty();
    }

    /**
     * The distinct symbols of the join source that the equi-join criteria equate with the symbol from the other source.
     */
    static List<Symbol> equatedSymbols(JoinNode join, PlanNode source, Symbol symbol)
    {
        boolean fromRight = source == join.getRight();
        return join.getCriteria().stream()
                .filter(clause -> (fromRight ? clause.getLeft() : clause.getRight()).equals(symbol))
                .map(clause -> fromRight ? clause.getRight() : clause.getLeft())
                .distinct()
                .collect(toImmutableList());
    }

    /**
     * The index of the source among the sources of the node.
     */
    private int sourceIndex(PlanNode node, PlanNode source)
    {
        Integer sourceIndex = sourceIndexes.get(source);
        checkArgument(sourceIndex != null, "%s is not a source of %s", source, node);
        return sourceIndex;
    }

    /**
     * Estimates the size that one value of a collected dynamic filter takes. The tasks and the coordinator keep the filter
     * as a sorted range set, which stores a set of single values as one block of the values without nulls. The size limits
     * apply to the memory the block retains, and the block builder grows by half when it is full, so the block can retain
     * up to 1.5 times the size of its values.
     */
    private static double bytesPerListValue(Symbol buildSymbol, PlanNodeStatsEstimate buildStats)
    {
        if (buildSymbol.type() instanceof FixedWidthType fixedWidthType) {
            return 1.5 * fixedWidthType.getFixedSize();
        }
        // value bytes and offset
        return 1.5 * (averageSize(buildSymbol, buildStats) + Integer.BYTES);
    }

    private static double averageSize(Symbol buildSymbol, PlanNodeStatsEstimate buildStats)
    {
        double averageSize = buildStats.getSymbolStatistics(buildSymbol).getAverageRowSize();
        return Double.isFinite(averageSize) ? averageSize : DEFAULT_DATA_SIZE_PER_COLUMN;
    }

    /**
     * The settings of the benefit rule. The coordinator uses {@link #MIN_BENEFIT}, {@link #COST_RATIO},
     * {@link #STREAMING_MIN_PROBE_WORK_BYTES} and {@link #STREAMING_MIN_PROBE_BUILD_RATIO} for the thresholds.
     *
     * @param minBenefit the smallest estimated fraction of probe rows the filters must remove
     * @param costRatio the largest ratio of the work the wait costs to the probe work the filters save
     * @param streamingMinProbeWorkBytes the smallest estimated probe work of a streaming path, as
     *         {@link Benefit#probeWork()} counts it, for the scan to wait beyond the connector's wait
     * @param streamingMinProbeBuildRatio the smallest ratio of the estimated probe work of a streaming path to the
     *         build work for the scan to wait beyond the connector's wait when a filter on an aggregate that the
     *         statistics cannot estimate restricts the build keys
     * @param gatedMinProbeWorkBytes the smallest estimated probe work of a blocking path, as {@link Benefit#probeWork()}
     *         counts it, for the scan to wait until the coordinator judges the path again once its gates resolve
     * @param estimatedTasks the estimated number of tasks of a hash partitioned stage
     * @param taskConcurrency the number of drivers per task that collect a dynamic filter of a join
     * @param limits how much a replicated build collects
     * @param partitionedLimits how much each task of a partitioned build collects
     * @param maxSizePerFilter the largest dynamic filter the coordinator keeps
     */
    record BenefitParameters(
            double minBenefit,
            double costRatio,
            long streamingMinProbeWorkBytes,
            double streamingMinProbeBuildRatio,
            long gatedMinProbeWorkBytes,
            int estimatedTasks,
            int taskConcurrency,
            DynamicFilterLimits limits,
            DynamicFilterLimits partitionedLimits,
            DataSize maxSizePerFilter)
    {
        static final double MIN_BENEFIT = 0.5;
        static final double COST_RATIO = 0.25;
        static final long STREAMING_MIN_PROBE_WORK_BYTES = DataSize.of(100, MEGABYTE).toBytes();
        static final double STREAMING_MIN_PROBE_BUILD_RATIO = 0.05;

        BenefitParameters
        {
            checkArgument(minBenefit >= 0 && minBenefit <= 1, "minBenefit must be in [0, 1]");
            checkArgument(Double.isFinite(costRatio) && costRatio >= 0, "costRatio must be finite and non-negative");
            checkArgument(streamingMinProbeWorkBytes >= 0, "streamingMinProbeWorkBytes is negative");
            checkArgument(Double.isFinite(streamingMinProbeBuildRatio) && streamingMinProbeBuildRatio >= 0, "streamingMinProbeBuildRatio must be finite and non-negative");
            checkArgument(gatedMinProbeWorkBytes >= 0, "gatedMinProbeWorkBytes is negative");
            checkArgument(estimatedTasks > 0, "estimatedTasks must be positive");
            checkArgument(taskConcurrency > 0, "taskConcurrency must be positive");
            requireNonNull(limits, "limits is null");
            requireNonNull(partitionedLimits, "partitionedLimits is null");
            requireNonNull(maxSizePerFilter, "maxSizePerFilter is null");
        }

        /**
         * The settings with the thresholds the coordinator uses.
         */
        static BenefitParameters withDefaultThresholds(
                long gatedMinProbeWorkBytes,
                int estimatedTasks,
                int taskConcurrency,
                DynamicFilterLimits limits,
                DynamicFilterLimits partitionedLimits,
                DataSize maxSizePerFilter)
        {
            return new BenefitParameters(
                    MIN_BENEFIT,
                    COST_RATIO,
                    STREAMING_MIN_PROBE_WORK_BYTES,
                    STREAMING_MIN_PROBE_BUILD_RATIO,
                    gatedMinProbeWorkBytes,
                    estimatedTasks,
                    taskConcurrency,
                    limits,
                    partitionedLimits,
                    maxSizePerFilter);
        }
    }

    /**
     * The statistics estimate of what the dynamic filters from a join save a scan. Work is the estimated
     * size of the operator outputs, the measure the statistics give for every node, including partial
     * aggregations. It is unknown when a table scan in it has no row count. The pair is beneficial when
     * every estimate is known, the probe work is positive, and, with {@code kept} the fraction of probe rows the
     * filters keep among the rows the scan's other filters keep, as {@link #kept(Map)} estimates,
     * <ul>
     * <li>the filters remove at least {@code minBenefit} of the probe rows, {@code 1 - kept >= minBenefit},</li>
     * <li>and the wait costs little next to the probe work saved, {@code waitWork <= costRatio * (1 - kept) * probeWork},
     * with {@code waitWork = max(0, buildWork + kept * probeWork - max(buildWork, probeWork))}.</li>
     * </ul>
     * Waiting runs the filtered probe after the build instead of beside it, and the join waits for its
     * build either way. A build no smaller than the probe therefore costs only the probe work the filters keep.
     *
     * @param buildWork the work of the build input of the join
     * @param probeWork the work of the scan and the operators on the path up to the join, counting for an operator
     *         above a union only the share of its work that comes from the scan's branch; unknown when the scan has no
     *         estimate, or when an operator lies above a union whose branch share is unknown, while any other operator
     *         with no estimate adds nothing to a blocking path and, other than a partial aggregation, makes the work of
     *         a streaming path unknown
     */
    record Benefit(List<FilterEstimate> filters, double buildWork, double probeWork)
    {
        Benefit
        {
            filters = ImmutableList.copyOf(filters);
        }

        /**
         * The estimated fraction of probe rows the filters keep. The filters apply together, so the
         * fraction is at most the smallest fraction any one filter keeps. Unknown when no filter has an
         * estimate.
         */
        double kept()
        {
            return kept(ImmutableMap.of());
        }

        /**
         * The estimated fraction of probe rows the filters keep among the rows the scan's other filters keep. A
         * predicate on a scan column keeps the fraction of all rows it keeps divided by the fraction the other filters
         * on the column keep, at most all of them, while predicates on different columns are independent. The filters
         * apply together, so the fraction is at most the smallest fraction any one predicate keeps. Unknown when no
         * predicate has an estimate.
         *
         * @param otherKept the fraction of the probe rows the other filters keep, for each scan column they filter
         */
        double kept(Map<Symbol, Double> otherKept)
        {
            return filters.stream()
                    .flatMapToDouble(filter -> filter.probeDistinctValues().keySet().stream()
                            .mapToDouble(column -> {
                                double kept = filter.kept(column);
                                double columnKept = otherKept.getOrDefault(column, 1.0);
                                if (columnKept <= 0 && !Double.isNaN(kept)) {
                                    // the other filters keep no rows, so this one has none left to remove
                                    return 1;
                                }
                                return min(1, kept / columnKept);
                            }))
                    .filter(kept -> !Double.isNaN(kept))
                    .min()
                    .orElse(Double.NaN);
        }

        /**
         * @param otherKept the fraction of the probe rows the scan's other filters keep, for each scan column they filter
         */
        boolean isBeneficial(Map<Symbol, Double> otherKept, double minBenefit, double costRatio)
        {
            double kept = kept(otherKept);
            if (!Double.isFinite(kept) || !Double.isFinite(buildWork) || !Double.isFinite(probeWork) || probeWork <= 0) {
                return false;
            }
            double removed = 1 - kept;
            if (removed < minBenefit) {
                return false;
            }
            if (buildWork >= probeWork) {
                // waitWork is kept * probeWork; comparing fractions keeps a build much larger than the probe from rounding it away
                return kept <= costRatio * removed;
            }
            return max(0, buildWork - removed * probeWork) <= costRatio * removed * probeWork;
        }
    }

    /**
     * The estimate for one dynamic filter.
     *
     * @param id the dynamic filter
     * @param buildDistinctValues the distinct values of the join's build symbol
     * @param probeDistinctValues for each scan column the filter compares with an equality that does not match nulls,
     *         the distinct values of the probe symbol the join compares with the build symbol, or of the scan column when
     *         the join names no probe symbol; empty when the filter has no such equality, as for a range filter such as
     *         {@code a < b}, which keeps an unknown fraction of rows
     * @param scanDistinctValues the distinct values of each of these scan columns. A filter keeps a fraction of them, not of
     *         those of the probe symbol, which the joins in between can reduce
     * @param distinctValuesLimit the most distinct values the filter can collect before it degrades to a range
     */
    record FilterEstimate(DynamicFilterId id, double buildDistinctValues, Map<Symbol, Double> probeDistinctValues, Map<Symbol, Double> scanDistinctValues, double distinctValuesLimit)
    {
        FilterEstimate
        {
            requireNonNull(id, "id is null");
            probeDistinctValues = ImmutableMap.copyOf(probeDistinctValues);
            scanDistinctValues = ImmutableMap.copyOf(scanDistinctValues);
        }

        /**
         * The estimated fraction of probe rows the predicate of the filter on the scan column keeps, or NaN when unknown.
         */
        double kept(Symbol column)
        {
            return kept(probeDistinctValues.getOrDefault(column, Double.NaN));
        }

        /**
         * The estimated fraction of the rows of a column with the given distinct values that the predicate of the filter
         * keeps, or NaN when unknown.
         */
        double kept(double probeColumnDistinctValues)
        {
            if (Double.isNaN(buildDistinctValues) || !Double.isFinite(probeColumnDistinctValues)) {
                return Double.NaN;
            }
            if (probeColumnDistinctValues == 0) {
                // the probe column holds only nulls, which an equality that does not match nulls removes, as does the
                // range a filter over too many distinct values degrades to
                return 0;
            }
            if (buildDistinctValues > distinctValuesLimit) {
                // the collected filter degrades to a range, which keeps an unknown fraction of rows
                return 1;
            }
            return min(1, buildDistinctValues / probeColumnDistinctValues);
        }
    }

    /**
     * What the coordinator needs to judge a {@link DynamicFilterWaitTier#CONDITIONAL} path again once its gates resolve,
     * as {@link DynamicFilterWaitClassifier} describes them. The statistics of the build do not model the gates, so the
     * gates scale the build: a gate keeps the fraction of the rows of its scan that its collected values make of the
     * distinct values of its scan column, all of them when either count is unknown. The gates on a column apply together,
     * so they keep at most the smallest fraction any one of them keeps, while the gates on different columns are
     * independent, and the build rows shrink by the product {@code g} of the fractions kept on each column. So does the
     * work on the path from the scan of the gates up to the build input, while the builds of the joins on that path,
     * which the gates do not reduce, keep their work. Each build value of a filter of the path appears in
     * {@code r = max(1, buildRows / ndv)} rows and remains when any of them does, so the filter collects
     * {@code ndv * (1 - (1 - g)^r)} distinct values. The path is judged again by the rule of {@link Benefit} with these
     * estimates and the settings the classifier used. When the gates keep the whole build, the judgment from the plan
     * statistics stands.
     *
     * @param benefit the estimated benefit of the filters of the path from the plan statistics
     * @param buildRows the estimated rows of the build input of the producer
     * @param gatedWork the estimated work on the path from the scan of the gates up to the build input of the producer,
     *         the part of {@link Benefit#buildWork()} that the gates scale
     * @param otherKept the fraction of the probe rows the filters of the scan's waiting paths keep, for each scan column they filter
     * @param gates for each gate, the column of its scan and the distinct values of the column
     * @param minBenefit the smallest estimated fraction of probe rows the filters must remove
     * @param costRatio the largest ratio of the work the wait costs to the probe work the filters save
     */
    record ConditionalBenefit(
            PlanNodeId scan,
            PlanNodeId producer,
            Benefit benefit,
            double buildRows,
            double gatedWork,
            Map<Symbol, Double> otherKept,
            Map<DynamicFilterId, GateEstimate> gates,
            double minBenefit,
            double costRatio)
    {
        ConditionalBenefit
        {
            requireNonNull(scan, "scan is null");
            requireNonNull(producer, "producer is null");
            requireNonNull(benefit, "benefit is null");
            otherKept = ImmutableMap.copyOf(otherKept);
            gates = ImmutableMap.copyOf(gates);
            checkArgument(!gates.isEmpty(), "gates is empty");
        }

        /**
         * Judges the path again once every gate resolved, and returns the tier the scan waits in for the filters of the
         * path: {@link DynamicFilterWaitTier#BENEFICIAL} or {@link DynamicFilterWaitTier#CONNECTOR_BUDGET}.
         *
         * @param gateDistinctValues the number of distinct values each gate collected, as
         *         {@link io.trino.sql.DynamicFilters#distinctValues} counts them, or NaN when unknown, as for a gate that
         *         was unblocked or abandoned
         */
        DynamicFilterWaitTier decide(Map<DynamicFilterId, Double> gateDistinctValues)
        {
            double gatedFraction = gatedFraction(gateDistinctValues);
            if (gatedFraction >= 1) {
                // no gate reduces the build, so the judgment from the plan statistics stands
                return DynamicFilterWaitTier.CONNECTOR_BUDGET;
            }
            return gatedBenefit(gatedFraction).isBeneficial(otherKept, minBenefit, costRatio) ? DynamicFilterWaitTier.BENEFICIAL : DynamicFilterWaitTier.CONNECTOR_BUDGET;
        }

        /**
         * The fraction of the build that the gates keep.
         *
         * @param gateDistinctValues as for {@link #decide}
         */
        double gatedFraction(Map<DynamicFilterId, Double> gateDistinctValues)
        {
            Map<Symbol, Double> keptByColumn = new HashMap<>();
            gates.forEach((gate, estimate) -> keptByColumn.merge(
                    estimate.column(),
                    gateKept(gateDistinctValues.getOrDefault(gate, Double.NaN), estimate.probeDistinctValues()),
                    Math::min));
            return keptByColumn.values().stream()
                    .mapToDouble(Double::doubleValue)
                    .reduce(1, (first, second) -> first * second);
        }

        /**
         * The benefit of the filters of the path with the fraction of the build that the gates keep, the benefit from the
         * plan statistics when they keep all of it. The gates scale only the work on the path from their scan.
         */
        Benefit gatedBenefit(double gatedFraction)
        {
            if (gatedFraction >= 1) {
                return benefit;
            }
            return new Benefit(
                    benefit.filters().stream()
                            .map(filter -> new FilterEstimate(filter.id(), gatedDistinctValues(filter.buildDistinctValues(), gatedFraction), filter.probeDistinctValues(), filter.scanDistinctValues(), filter.distinctValuesLimit()))
                            .collect(toImmutableList()),
                    benefit.buildWork() - (1 - gatedFraction) * gatedWork,
                    benefit.probeWork());
        }

        private static double gateKept(double distinctValues, double probeDistinctValues)
        {
            if (!Double.isFinite(distinctValues) || distinctValues < 0 || !Double.isFinite(probeDistinctValues) || probeDistinctValues <= 0) {
                return 1;
            }
            return min(1, distinctValues / probeDistinctValues);
        }

        /**
         * The expected distinct values of the build that remain when the gates keep a fraction of the build rows below one.
         * Each value appears in {@code max(1, buildRows / distinctValues)} rows and remains unless the gates remove all of
         * them, so the count is exact for a build with unique values and continuous as the fraction approaches one.
         */
        private double gatedDistinctValues(double distinctValues, double gatedFraction)
        {
            if (gatedFraction <= 0 || distinctValues <= 0) {
                return 0;
            }
            double rowsPerValue = max(1, buildRows / distinctValues);
            return -distinctValues * Math.expm1(rowsPerValue * Math.log1p(-gatedFraction));
        }
    }

    /**
     * The estimate for a gate of a {@link DynamicFilterWaitTier#CONDITIONAL} path.
     *
     * @param column the column of the gate's scan that the gate filters
     * @param probeDistinctValues the distinct values of the column
     */
    record GateEstimate(Symbol column, double probeDistinctValues)
    {
        GateEstimate
        {
            requireNonNull(column, "column is null");
        }
    }

    static final class WorkEstimator
    {
        private final StatsAndCosts statsAndCosts;
        private final Map<PlanNode, Double> nodeWork = new IdentityHashMap<>();
        private final Map<PlanNode, Double> subtreeWork = new IdentityHashMap<>();

        WorkEstimator(StatsAndCosts statsAndCosts)
        {
            this.statsAndCosts = requireNonNull(statsAndCosts, "statsAndCosts is null");
        }

        public boolean isUnknown(PlanNode node)
        {
            return stats(statsAndCosts, node).isOutputRowCountUnknown();
        }

        /**
         * The fraction of the rows of the union that come from the branch: zero for an empty branch, at most one, and
         * unknown when either row count is otherwise unknown or the union has no rows.
         */
        public double branchShare(PlanNode union, PlanNode branch)
        {
            double branchRows = stats(statsAndCosts, branch).getOutputRowCount();
            if (branchRows == 0) {
                return 0;
            }
            double unionRows = stats(statsAndCosts, union).getOutputRowCount();
            if (Double.isNaN(unionRows) || unionRows <= 0) {
                return Double.NaN;
            }
            // estimates of the branch and the union need not agree
            return min(1, branchRows / unionRows);
        }

        /**
         * The estimated output size of the node, computed once for each node. A table scan with no row count makes the
         * work unknown; any other node with no row count adds nothing, as its input scans carry the work.
         */
        public double nodeWork(PlanNode node)
        {
            return nodeWork.computeIfAbsent(node, this::computeNodeWork);
        }

        private double computeNodeWork(PlanNode node)
        {
            PlanNodeStatsEstimate stats = stats(statsAndCosts, node);
            if (stats.isOutputRowCountUnknown()) {
                // the size of a node with no output symbols, such as a scan for count(*), is zero even when its row count is unknown
                return node instanceof TableScanNode ? Double.NaN : 0;
            }
            return stats.getOutputSizeInBytes(node.getOutputSymbols());
        }

        /**
         * The work of the node and every node below it, computed once for each node.
         */
        public double subtreeWork(PlanNode node)
        {
            Double work = subtreeWork.get(node);
            if (work == null) {
                work = nodeWork(node);
                for (PlanNode source : node.getSources()) {
                    work += subtreeWork(source);
                }
                subtreeWork.put(node, work);
            }
            return work;
        }
    }

    /**
     * The position of each output symbol of the plan nodes, computed once for each node, as some nodes, such as
     * projections, copy their output symbols on each call.
     */
    static final class OutputSymbols
    {
        private final Map<PlanNode, Map<Symbol, Integer>> positions = new IdentityHashMap<>();

        /**
         * The position of the first output of the node that is the symbol, or -1 when the node does not output it.
         */
        public int position(PlanNode node, Symbol symbol)
        {
            return positions(node).getOrDefault(symbol, -1);
        }

        public boolean contains(PlanNode node, Symbol symbol)
        {
            return positions(node).containsKey(symbol);
        }

        private Map<Symbol, Integer> positions(PlanNode node)
        {
            return positions.computeIfAbsent(node, _ -> {
                List<Symbol> symbols = node.getOutputSymbols();
                Map<Symbol, Integer> nodePositions = new HashMap<>();
                for (int position = 0; position < symbols.size(); position++) {
                    nodePositions.putIfAbsent(symbols.get(position), position);
                }
                return nodePositions;
            });
        }
    }

    /**
     * A node and one of its output symbols, such as the symbol that carries a build key or a probe symbol of the scan's
     * branch.
     */
    record NodeSymbol(PlanNode node, Symbol symbol)
    {
        NodeSymbol
        {
            requireNonNull(node, "node is null");
            requireNonNull(symbol, "symbol is null");
        }
    }
}
