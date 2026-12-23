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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.units.DataSize;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.StatsAndCosts;
import io.trino.spi.type.FixedWidthType;
import io.trino.split.DynamicFilterWaitTier;
import io.trino.sql.DynamicFilters;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.IndexJoinNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SpatialJoinNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.UnnestNode;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.cost.PlanNodeStatsEstimate.DEFAULT_DATA_SIZE_PER_COLUMN;
import static io.trino.operator.join.JoinUtils.isBuildSideReplicated;
import static io.trino.server.DynamicFilterService.getDynamicFilterSymbolsProducedInPlanNode;
import static io.trino.sql.DynamicFilters.extractDynamicFilters;
import static io.trino.sql.DynamicFilters.extractSourceSymbols;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

/**
 * Classifies, for each table scan that consumes a dynamic filter, the plan path from the scan up to
 * the join that produces the filter. The adaptive wait policy uses the result to decide how long the
 * scan may wait for the filter.
 * <ul>
 * <li>The path is {@link PathClass#STREAMING} when only streaming operators lie between the scan and
 * the probe input of the join: filters, projections, exchanges, partial aggregations, the probe side of
 * other joins, and a few row-at-a-time operators. The join holds the scan back until its build finishes,
 * so waiting for the filter costs only the time the filter takes to arrive. A path whose estimated probe
 * work is known and below {@link BenefitParameters#streamingMinProbeWorkBytes()} keeps only the connector's wait:
 * the filter can save little work, and a scan that starts early overlaps its startup with the build. So does a
 * path whose filters the statistics predict to remove less than {@link BenefitParameters#minBenefit()} of the
 * probe rows, unless a filter on an aggregate that the statistics cannot estimate restricts the build keys and the
 * probe work is at least {@link BenefitParameters#streamingMinProbeBuildRatio()} of the build work.</li>
 * <li>Any other operator on the path makes it {@link PathClass#BLOCKING}, including the build side of
 * another join, a final aggregation, a window, a sort and any operator this class does not know.
 * The scan could then run beside the build, and a long wait would serialize the query.</li>
 * </ul>
 * A blocking path is {@linkplain DynamicFilterWaitTier#BENEFICIAL beneficial} when the plan
 * statistics predict that the filter removes most probe rows at a wait cost that is small next to the
 * probe work it saves, as {@link Benefit} describes. A filter saves only the rows that the scan's other
 * filters on the same column keep, so the blocking paths of a scan are judged in ascending order of build
 * work, each against the filters of its waiting streaming paths and of the beneficial paths judged before it.
 */
final class DynamicFilterWaitClassifier
{
    private DynamicFilterWaitClassifier() {}

    static Classification classify(PlanNode root, StatsAndCosts statsAndCosts, Set<DynamicFilterId> singleTaskDynamicFilters, BenefitParameters parameters)
    {
        return new Classification(analyze(root, statsAndCosts, singleTaskDynamicFilters, parameters));
    }

    /**
     * Returns one {@link ScanPath} for each pair of a consuming table scan and a node producing
     * dynamic filters the scan consumes.
     *
     * @param singleTaskDynamicFilters the dynamic filters produced in a stage that runs in a single task
     */
    @VisibleForTesting
    static List<ScanPath> analyze(PlanNode root, StatsAndCosts statsAndCosts, Set<DynamicFilterId> singleTaskDynamicFilters, BenefitParameters parameters)
    {
        requireNonNull(root, "root is null");
        requireNonNull(singleTaskDynamicFilters, "singleTaskDynamicFilters is null");
        requireNonNull(parameters, "parameters is null");
        Map<DynamicFilterId, PlanNode> producers = new HashMap<>();
        Map<PlanNode, PlanNode> parents = new IdentityHashMap<>();
        List<FilterNode> consumers = new ArrayList<>();
        Deque<PlanNode> pending = new ArrayDeque<>();
        pending.push(root);
        while (!pending.isEmpty()) {
            PlanNode node = pending.pop();
            getDynamicFilterSymbolsProducedInPlanNode(node).keySet().forEach(filterId -> producers.put(filterId, node));
            if (node instanceof FilterNode filter && filter.getSource() instanceof TableScanNode) {
                consumers.add(filter);
            }
            for (PlanNode source : node.getSources()) {
                parents.put(source, node);
                pending.push(source);
            }
        }

        WorkEstimator work = new WorkEstimator(statsAndCosts);
        OutputSymbols outputSymbols = new OutputSymbols();
        BuildKeyHavingDetector havingDetector = new BuildKeyHavingDetector(statsAndCosts, outputSymbols);
        Map<ScanProducer, ScanPath> paths = new LinkedHashMap<>();
        for (FilterNode consumer : consumers) {
            Map<PlanNode, Map<DynamicFilterId, List<DynamicFilters.Descriptor>>> filtersByProducer = new LinkedHashMap<>();
            List<DynamicFilters.Descriptor> descriptors = extractDynamicFilters(consumer.getPredicate()).dynamicConjuncts();
            extractSourceSymbols(descriptors).asMap().forEach((filterId, filterDescriptors) -> {
                PlanNode producer = producers.get(filterId);
                if (producer != null) {
                    filtersByProducer.computeIfAbsent(producer, _ -> new LinkedHashMap<>()).put(filterId, ImmutableList.copyOf(filterDescriptors));
                }
            });
            List<ScanPath> scanPaths = walk(consumer, filtersByProducer, parents, statsAndCosts, work, outputSymbols, havingDetector, singleTaskDynamicFilters, parameters);
            for (ScanPath path : admitBeneficialBlockingPaths(scanPaths, parameters)) {
                ScanPath previous = paths.put(new ScanProducer(path.scan(), path.producer()), path);
                // a plan is a tree, so a scan reaches each producer by a single path
                checkState(previous == null, "Table scan %s reaches dynamic filter producer %s by several paths", path.scan(), path.producer());
            }
        }
        return ImmutableList.copyOf(paths.values());
    }

    /**
     * Returns the paths of the scan with the beneficial blocking paths promoted to
     * {@link DynamicFilterWaitTier#BENEFICIAL}. The blocking paths are judged in ascending order of build
     * work, then of the fraction of probe rows their filters keep, so the scan waits for the cheapest build that
     * removes the rows of a scan column, and waits for a more expensive build of a filter on the same column only for
     * the rows the filters before it keep, as {@link Benefit#kept(Map)} estimates. The filters of the waiting
     * streaming paths count as judged before every blocking path.
     *
     * @param scanPaths the path from the scan to each producer, in which a blocking path with a benefit has tier
     *         {@link DynamicFilterWaitTier#CONNECTOR_BUDGET}
     */
    private static List<ScanPath> admitBeneficialBlockingPaths(List<ScanPath> scanPaths, BenefitParameters parameters)
    {
        if (scanPaths.stream().noneMatch(DynamicFilterWaitClassifier::isBlockingWithBenefit)) {
            return ImmutableList.copyOf(scanPaths);
        }

        // the fraction of probe rows that the filters of the waiting paths keep, for each scan column they filter
        Map<Symbol, Double> keptByColumn = new HashMap<>();
        for (ScanPath path : scanPaths) {
            if (path.tier() == DynamicFilterWaitTier.STREAMING) {
                addKept(keptByColumn, path.benefit().orElseThrow().filters());
            }
        }

        Set<PlanNodeId> beneficial = new HashSet<>();
        scanPaths.stream()
                .filter(DynamicFilterWaitClassifier::isBlockingWithBenefit)
                .sorted(Comparator.<ScanPath>comparingDouble(path -> path.benefit().orElseThrow().buildWork())
                        .thenComparingDouble(path -> path.benefit().orElseThrow().kept())
                        .thenComparing(path -> path.producer().id()))
                .forEach(path -> {
                    Benefit benefit = path.benefit().orElseThrow();
                    if (benefit.isBeneficial(keptByColumn, parameters.minBenefit(), parameters.costRatio())) {
                        beneficial.add(path.producer());
                        addKept(keptByColumn, benefit.filters());
                    }
                });
        return scanPaths.stream()
                .map(path -> beneficial.contains(path.producer())
                        ? new ScanPath(path.scan(), path.producer(), path.dynamicFilters(), path.pathClass(), path.benefit(), DynamicFilterWaitTier.BENEFICIAL)
                        : path)
                .collect(toImmutableList());
    }

    private static void addKept(Map<Symbol, Double> keptByColumn, List<FilterEstimate> filters)
    {
        for (FilterEstimate filter : filters) {
            for (Symbol column : filter.probeDistinctValues().keySet()) {
                double kept = filter.kept(column);
                if (Double.isFinite(kept)) {
                    keptByColumn.merge(column, kept, Math::min);
                }
            }
        }
    }

    /**
     * Whether the path is a blocking path into the probe side of the join, whose benefit decides whether the scan waits.
     * A streaming path that does not wait has a small probe or filters predicted to remove few probe rows, and keeps
     * the connector's wait.
     */
    private static boolean isBlockingWithBenefit(ScanPath path)
    {
        return path.pathClass() == PathClass.BLOCKING && path.benefit().isPresent();
    }

    /**
     * Returns the path from the scan to each producer, in the order of the producers. The walk goes up from the scan
     * once, and ends the path to a producer at the producer.
     */
    private static List<ScanPath> walk(
            FilterNode consumer,
            Map<PlanNode, Map<DynamicFilterId, List<DynamicFilters.Descriptor>>> filtersByProducer,
            Map<PlanNode, PlanNode> parents,
            StatsAndCosts statsAndCosts,
            WorkEstimator work,
            OutputSymbols outputSymbols,
            BuildKeyHavingDetector havingDetector,
            Set<DynamicFilterId> singleTaskDynamicFilters,
            BenefitParameters parameters)
    {
        TableScanNode scan = (TableScanNode) consumer.getSource();
        Map<PlanNode, ScanPath> scanPaths = new IdentityHashMap<>();
        boolean streaming = true;
        double probeWork = work.nodeWork(scan);
        // the share of the work of the operators above a union that comes from the scan's branch
        double branchShare = 1;
        boolean hasUnknownOperatorStats = false;
        List<PlanNode> path = new ArrayList<>();
        path.add(scan);
        PlanNode child = scan;
        PlanNode node = parents.get(scan);
        while (node != null && scanPaths.size() < filtersByProducer.size()) {
            Map<DynamicFilterId, List<DynamicFilters.Descriptor>> filters = filtersByProducer.get(node);
            if (filters != null) {
                PathPrefix prefix = new PathPrefix(path, streaming, probeWork, hasUnknownOperatorStats);
                scanPaths.put(node, scanPath(consumer, node, filters, prefix, statsAndCosts, work, outputSymbols, havingDetector, singleTaskDynamicFilters, parameters));
            }
            streaming &= isStreamingInput(node, child);
            if (isUnion(node)) {
                // the output of a union includes the other branches, whose rows do not come from this scan
                branchShare *= work.branchShare(node, child);
            }
            else {
                probeWork += branchShare * work.nodeWork(node);
                // a partial aggregation outputs no more than its input, which the path already counts
                hasUnknownOperatorStats |= work.isUnknown(node) && !(node instanceof AggregationNode aggregation && aggregation.getStep() == PARTIAL);
            }
            path.add(node);
            child = node;
            node = parents.get(node);
        }
        ImmutableList.Builder<ScanPath> result = ImmutableList.builder();
        filtersByProducer.forEach((producer, filters) -> {
            ScanPath producerPath = scanPaths.get(producer);
            if (producerPath == null) {
                // the producer is not above the scan when it is a dynamic filter source with task retries
                producerPath = new ScanPath(scan.getId(), producer.getId(), filters.keySet(), PathClass.BLOCKING, Optional.empty(), DynamicFilterWaitTier.CONNECTOR_BUDGET);
            }
            result.add(producerPath);
        });
        return result.build();
    }

    private static ScanPath scanPath(
            FilterNode consumer,
            PlanNode producer,
            Map<DynamicFilterId, List<DynamicFilters.Descriptor>> filters,
            PathPrefix prefix,
            StatsAndCosts statsAndCosts,
            WorkEstimator work,
            OutputSymbols outputSymbols,
            BuildKeyHavingDetector havingDetector,
            Set<DynamicFilterId> singleTaskDynamicFilters,
            BenefitParameters parameters)
    {
        PlanNodeId scanId = consumer.getSource().getId();
        PlanNodeId producerId = producer.getId();
        if (!isProbeInput(producer, prefix.nodes().getLast())) {
            return new ScanPath(scanId, producerId, filters.keySet(), PathClass.BLOCKING, Optional.empty(), DynamicFilterWaitTier.CONNECTOR_BUDGET);
        }
        boolean singleTask = singleTaskDynamicFilters.containsAll(filters.keySet());
        List<FilterEstimate> filterEstimates = filterEstimates(consumer, producer, filters, prefix.nodes(), statsAndCosts, outputSymbols, singleTask, parameters);
        double buildWork = work.subtreeWork(buildSource(producer));
        if (prefix.streaming()) {
            // An operator with no estimate can output more than its inputs, so the probe work is unknown.
            // Unknown probe work skips the probe work floor; a table with no statistics also has no selectivity estimate and keeps waiting.
            double streamingProbeWork = prefix.hasUnknownOperatorStats() ? Double.NaN : prefix.probeWork();
            Benefit benefit = new Benefit(filterEstimates, buildWork, streamingProbeWork);
            DynamicFilterWaitTier tier = isStreamingWait(producer, filters.keySet(), benefit, havingDetector, parameters) ? DynamicFilterWaitTier.STREAMING : DynamicFilterWaitTier.CONNECTOR_BUDGET;
            return new ScanPath(scanId, producerId, filters.keySet(), PathClass.STREAMING, Optional.of(benefit), tier);
        }
        Benefit benefit = new Benefit(filterEstimates, buildWork, prefix.probeWork());
        // whether the path is beneficial depends on the other paths of the scan
        return new ScanPath(scanId, producerId, filters.keySet(), PathClass.BLOCKING, Optional.of(benefit), DynamicFilterWaitTier.CONNECTOR_BUDGET);
    }

    /**
     * The path from a scan up to the input of a node above it, with what the walk found on the way.
     *
     * @param nodes the scan and the nodes above it, up to the input of the node, in the list the walk goes on to extend
     * @param streaming whether only streaming operators lie between the scan and the node
     * @param probeWork the work of the scan and the operators above it, counting for an operator above a union only
     *         the share of its work that comes from the scan's branch
     * @param hasUnknownOperatorStats whether an operator on the path other than a partial aggregation has no estimate
     */
    private record PathPrefix(List<PlanNode> nodes, boolean streaming, double probeWork, boolean hasUnknownOperatorStats) {}

    /**
     * Whether the scan of a streaming path waits for its filters beyond the connector's wait. It does unless the
     * statistics predict that the filters save little work: that the probe work is below
     * {@link BenefitParameters#streamingMinProbeWorkBytes()}, or that the filters remove less than
     * {@link BenefitParameters#minBenefit()} of the probe rows, as {@link Benefit#kept()} estimates. Unless its probe
     * work is below the floor, a path whose filters have no estimate waits.
     * <p>
     * The distinct values of the build keys are only an upper bound when a filter on an aggregate restricts them, as a
     * {@code HAVING} clause on the build key does in TPC-H q18, since the statistics cannot estimate such a filter. The
     * scan then waits when the probe work is at least {@link BenefitParameters#streamingMinProbeBuildRatio()} of the
     * build work, as the filter is more likely to save work the larger the probe is next to the build.
     */
    private static boolean isStreamingWait(PlanNode producer, Set<DynamicFilterId> filters, Benefit benefit, BuildKeyHavingDetector havingDetector, BenefitParameters parameters)
    {
        double probeWork = benefit.probeWork();
        if (Double.isFinite(probeWork) && probeWork < parameters.streamingMinProbeWorkBytes()) {
            return false;
        }
        double kept = benefit.kept();
        if (Double.isNaN(kept) || 1 - kept >= parameters.minBenefit()) {
            return true;
        }
        double buildWork = benefit.buildWork();
        return Double.isFinite(probeWork) &&
                Double.isFinite(buildWork) &&
                probeWork >= parameters.streamingMinProbeBuildRatio() * buildWork &&
                havingDetector.isHavingOnBuildKey(producer, filters);
    }

    /**
     * Whether a filter on an aggregate grouped by the build key of one of the dynamic filters restricts the build rows,
     * as a {@code HAVING} clause on the build key does. Such a filter reads a symbol with no estimated distinct values,
     * so the statistics apply a fixed coefficient to it, and the distinct values of the build key are an upper bound.
     * <p>
     * The key is followed down the build side through the nodes that output only rows of the source the key comes
     * from, since a filter on that source then also restricts the build rows. An inner join restricts its rows by
     * both sources, so the key is also followed into the other source through the equi-join criteria, while an outer
     * join restricts them only by its preserved source, a full join by neither, and a semi join only by its source.
     */
    @VisibleForTesting
    static boolean isHavingOnBuildKey(PlanNode producer, Set<DynamicFilterId> filters, StatsAndCosts statsAndCosts)
    {
        return new BuildKeyHavingDetector(statsAndCosts, new OutputSymbols()).isHavingOnBuildKey(producer, filters);
    }

    /**
     * @param path the nodes from the scan up to the probe input of the producer
     */
    private static List<FilterEstimate> filterEstimates(
            FilterNode consumer,
            PlanNode producer,
            Map<DynamicFilterId, List<DynamicFilters.Descriptor>> filters,
            List<PlanNode> path,
            StatsAndCosts statsAndCosts,
            OutputSymbols outputSymbols,
            boolean singleTask,
            BenefitParameters parameters)
    {
        double distinctValuesLimit = distinctValuesLimit(producer, singleTask, parameters);
        PlanNodeStatsEstimate buildStats = WorkEstimator.stats(statsAndCosts, buildSource(producer));
        PlanNodeStatsEstimate consumerStats = WorkEstimator.stats(statsAndCosts, consumer);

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
                    .collect(toImmutableMap(identity(), scanSymbol -> probeDistinctValues(producer, buildSymbol, scanSymbol, path, statsAndCosts, outputSymbols, consumerStats)));
            double sizeLimit = (double) parameters.maxSizePerFilterBytes() / bytesPerValue(buildSymbol, buildStats);
            estimates.add(new FilterEstimate(buildDistinctValues, probeDistinctValues, min(distinctValuesLimit, sizeLimit)));
        });
        return estimates.build();
    }

    /**
     * The most distinct values the build collects for a dynamic filter, from the limit per driver that
     * collects it. Each task of a partitioned build collects its own values, while a replicated build and a
     * build in a stage with a single task collect them in one task. A join collects with every driver of the
     * task, and a semi join with a single driver.
     */
    private static double distinctValuesLimit(PlanNode producer, boolean singleTask, BenefitParameters parameters)
    {
        boolean replicated = isBuildSideReplicated(producer);
        long limitPerDriver = replicated ? parameters.maxDistinctValuesPerDriver() : parameters.partitionedMaxDistinctValuesPerDriver();
        int tasks = replicated || singleTask ? 1 : parameters.estimatedTasks();
        int drivers = producer instanceof SemiJoinNode ? 1 : parameters.taskConcurrency();
        // a double product, so that large settings cannot overflow into a negative limit
        return (double) tasks * drivers * limitPerDriver;
    }

    private static boolean isUnion(PlanNode node)
    {
        return node instanceof UnionNode || (node instanceof ExchangeNode exchange && exchange.getSources().size() > 1);
    }

    private static PlanNode buildSource(PlanNode producer)
    {
        return switch (producer) {
            case JoinNode join -> join.getRight();
            case SemiJoinNode semiJoin -> semiJoin.getFilteringSource();
            default -> throw new IllegalArgumentException("Unexpected dynamic filter producer: " + producer);
        };
    }

    private static Symbol buildSymbol(PlanNode producer, DynamicFilterId filterId)
    {
        return requireNonNull(getDynamicFilterSymbolsProducedInPlanNode(producer).get(filterId), () -> "Dynamic filter %s is not produced by %s".formatted(filterId, producer));
    }

    /**
     * The distinct values of the probe symbol the join compares with the build symbol for the scan symbol. They
     * come from the statistics of the scan's branch of any union or join on the path, and from the statistics of the
     * scan's filter when the join names no probe symbol, as for a dynamic filter from a join filter clause.
     *
     * @param path the nodes from the scan up to the probe input of the join
     */
    private static double probeDistinctValues(
            PlanNode producer,
            Symbol buildSymbol,
            Symbol scanSymbol,
            List<PlanNode> path,
            StatsAndCosts statsAndCosts,
            OutputSymbols outputSymbols,
            PlanNodeStatsEstimate consumerStats)
    {
        Optional<Symbol> probeSymbol = probeSymbol(producer, buildSymbol, scanSymbol);
        if (probeSymbol.isPresent()) {
            Optional<NodeSymbol> branchSymbol = branchSymbol(probeSymbol.get(), path, outputSymbols);
            if (branchSymbol.isEmpty()) {
                // the probe symbol does not map to the scan's branch, so its distinct values in the branch are unknown
                return Double.NaN;
            }
            double distinctValues = WorkEstimator.stats(statsAndCosts, branchSymbol.get().node()).getSymbolStatistics(branchSymbol.get().symbol()).getDistinctValuesCount();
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
    private static Optional<NodeSymbol> branchSymbol(Symbol probeSymbol, List<PlanNode> path, OutputSymbols outputSymbols)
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
    private static List<Symbol> equatedSymbols(JoinNode join, PlanNode source, Symbol symbol)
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
    private static int sourceIndex(PlanNode node, PlanNode source)
    {
        // plan nodes do not override equals, so the index is that of the source itself
        int sourceIndex = node.getSources().indexOf(source);
        checkArgument(sourceIndex >= 0, "%s is not a source of %s", source, node);
        return sourceIndex;
    }

    /**
     * Estimates the retained size of one value of a collected dynamic filter. The coordinator keeps the
     * filter as a sorted range set, which stores each value as a range with two bounds, each one a block
     * position with a null flag, and an inclusive flag per bound.
     */
    private static double bytesPerValue(Symbol buildSymbol, PlanNodeStatsEstimate buildStats)
    {
        double boundSize;
        if (buildSymbol.type() instanceof FixedWidthType fixedWidthType) {
            boundSize = fixedWidthType.getFixedSize() + Byte.BYTES;
        }
        else {
            double averageSize = buildStats.getSymbolStatistics(buildSymbol).getAverageRowSize();
            if (!Double.isFinite(averageSize)) {
                averageSize = DEFAULT_DATA_SIZE_PER_COLUMN;
            }
            // value bytes, offset and null flag
            boundSize = averageSize + Integer.BYTES + Byte.BYTES;
        }
        return 2 * boundSize + 2;
    }

    private static boolean isStreamingInput(PlanNode node, PlanNode child)
    {
        return switch (node) {
            case FilterNode _, ProjectNode _, ExchangeNode _, AssignUniqueId _, MarkDistinctNode _, UnnestNode _, SampleNode _, UnionNode _, GroupIdNode _ -> true;
            case AggregationNode aggregation -> aggregation.getStep() == PARTIAL;
            case JoinNode join -> join.getLeft() == child;
            case SemiJoinNode semiJoin -> semiJoin.getSource() == child;
            case SpatialJoinNode spatialJoin -> spatialJoin.getLeft() == child;
            case IndexJoinNode indexJoin -> indexJoin.getProbeSource() == child;
            default -> false;
        };
    }

    private static boolean isProbeInput(PlanNode producer, PlanNode child)
    {
        return switch (producer) {
            case JoinNode join -> join.getLeft() == child;
            case SemiJoinNode semiJoin -> semiJoin.getSource() == child;
            default -> false;
        };
    }

    enum PathClass
    {
        STREAMING,
        BLOCKING,
    }

    /**
     * The plan path from a consuming table scan up to a node producing dynamic filters the scan consumes.
     *
     * @param benefit the estimated benefit of the filters, present for a path into the probe side of a join, with the
     *         probe work of the path
     */
    record ScanPath(
            PlanNodeId scan,
            PlanNodeId producer,
            Set<DynamicFilterId> dynamicFilters,
            PathClass pathClass,
            Optional<Benefit> benefit,
            DynamicFilterWaitTier tier)
    {
        ScanPath
        {
            requireNonNull(scan, "scan is null");
            requireNonNull(producer, "producer is null");
            dynamicFilters = ImmutableSet.copyOf(dynamicFilters);
            requireNonNull(pathClass, "pathClass is null");
            requireNonNull(benefit, "benefit is null");
            requireNonNull(tier, "tier is null");
        }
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
     * @param estimatedTasks the estimated number of tasks of a hash partitioned stage
     * @param taskConcurrency the number of drivers per task that collect a dynamic filter of a join
     */
    record BenefitParameters(
            double minBenefit,
            double costRatio,
            long streamingMinProbeWorkBytes,
            double streamingMinProbeBuildRatio,
            int estimatedTasks,
            int taskConcurrency,
            long maxDistinctValuesPerDriver,
            long partitionedMaxDistinctValuesPerDriver,
            long maxSizePerFilterBytes)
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
            checkArgument(estimatedTasks > 0, "estimatedTasks must be positive");
            checkArgument(taskConcurrency > 0, "taskConcurrency must be positive");
            checkArgument(maxDistinctValuesPerDriver >= 0, "maxDistinctValuesPerDriver is negative");
            checkArgument(partitionedMaxDistinctValuesPerDriver >= 0, "partitionedMaxDistinctValuesPerDriver is negative");
            checkArgument(maxSizePerFilterBytes >= 0, "maxSizePerFilterBytes is negative");
        }

        /**
         * The settings with the thresholds the coordinator uses.
         */
        static BenefitParameters withDefaultThresholds(
                int estimatedTasks,
                int taskConcurrency,
                long maxDistinctValuesPerDriver,
                long partitionedMaxDistinctValuesPerDriver,
                long maxSizePerFilterBytes)
        {
            return new BenefitParameters(
                    MIN_BENEFIT,
                    COST_RATIO,
                    STREAMING_MIN_PROBE_WORK_BYTES,
                    STREAMING_MIN_PROBE_BUILD_RATIO,
                    estimatedTasks,
                    taskConcurrency,
                    maxDistinctValuesPerDriver,
                    partitionedMaxDistinctValuesPerDriver,
                    maxSizePerFilterBytes);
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
     * @param buildDistinctValues the distinct values of the join's build symbol
     * @param probeDistinctValues for each scan column the filter compares with an equality that does not match nulls,
     *         the distinct values of the probe symbol the join compares with the build symbol, or of the scan column when
     *         the join names no probe symbol; empty when the filter has no such equality, as for a range filter such as
     *         {@code a < b}, which keeps an unknown fraction of rows
     * @param distinctValuesLimit the most distinct values the filter can collect before it degrades to a range
     */
    record FilterEstimate(double buildDistinctValues, Map<Symbol, Double> probeDistinctValues, double distinctValuesLimit)
    {
        FilterEstimate
        {
            probeDistinctValues = ImmutableMap.copyOf(probeDistinctValues);
        }

        /**
         * The estimated fraction of probe rows the predicate of the filter on the scan column keeps, or NaN when unknown.
         */
        double kept(Symbol column)
        {
            double probeColumnDistinctValues = probeDistinctValues.getOrDefault(column, Double.NaN);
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

    private static final class WorkEstimator
    {
        private final StatsAndCosts statsAndCosts;
        private final Map<PlanNode, Double> nodeWork = new IdentityHashMap<>();
        private final Map<PlanNode, Double> subtreeWork = new IdentityHashMap<>();

        private WorkEstimator(StatsAndCosts statsAndCosts)
        {
            this.statsAndCosts = requireNonNull(statsAndCosts, "statsAndCosts is null");
        }

        public static PlanNodeStatsEstimate stats(StatsAndCosts statsAndCosts, PlanNode node)
        {
            return statsAndCosts.getStats().getOrDefault(node.getId(), PlanNodeStatsEstimate.unknown());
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
     * Finds the filters on an aggregate that restrict the build keys of dynamic filters, as
     * {@link DynamicFilterWaitClassifier#isHavingOnBuildKey(PlanNode, Set, StatsAndCosts)} describes, once for each build key, since the scans of a
     * plan share the joins that produce their filters.
     */
    private static final class BuildKeyHavingDetector
    {
        private final StatsAndCosts statsAndCosts;
        private final OutputSymbols outputSymbols;
        private final Map<NodeSymbol, Boolean> restrictedKeys = new HashMap<>();

        private BuildKeyHavingDetector(StatsAndCosts statsAndCosts, OutputSymbols outputSymbols)
        {
            this.statsAndCosts = requireNonNull(statsAndCosts, "statsAndCosts is null");
            this.outputSymbols = requireNonNull(outputSymbols, "outputSymbols is null");
        }

        public boolean isHavingOnBuildKey(PlanNode producer, Set<DynamicFilterId> filters)
        {
            PlanNode buildSource = buildSource(producer);
            return filters.stream()
                    .anyMatch(filterId -> isRestricted(new NodeSymbol(buildSource, buildSymbol(producer, filterId))));
        }

        private boolean isRestricted(NodeSymbol buildKey)
        {
            return restrictedKeys.computeIfAbsent(buildKey, this::findRestriction);
        }

        private boolean findRestriction(NodeSymbol buildKey)
        {
            Deque<NodeSymbol> pending = new ArrayDeque<>();
            pending.push(buildKey);
            // follow each node once for each key symbol, even when several equi-joins reach it
            Set<NodeSymbol> visited = new HashSet<>();
            while (!pending.isEmpty()) {
                NodeSymbol key = pending.pop();
                if (!visited.add(key)) {
                    continue;
                }
                switch (key.node()) {
                    case FilterNode filter -> {
                        NodeSymbol sourceKey = new NodeSymbol(filter.getSource(), key.symbol());
                        if (isGroupedBy(sourceKey) && readsUnestimatedSymbol(filter)) {
                            return true;
                        }
                        pending.push(sourceKey);
                    }
                    case JoinNode join -> {
                        List<PlanNode> sources = switch (join.getType()) {
                            case INNER -> ImmutableList.of(join.getLeft(), join.getRight());
                            case LEFT -> ImmutableList.of(join.getLeft());
                            case RIGHT -> ImmutableList.of(join.getRight());
                            case FULL -> ImmutableList.of();
                        };
                        for (PlanNode source : sources) {
                            if (outputSymbols.contains(source, key.symbol())) {
                                pending.push(new NodeSymbol(source, key.symbol()));
                            }
                            else if (join.getType() == INNER) {
                                equatedSymbols(join, source, key.symbol()).forEach(symbol -> pending.push(new NodeSymbol(source, symbol)));
                            }
                        }
                    }
                    case SemiJoinNode semiJoin -> {
                        if (outputSymbols.contains(semiJoin.getSource(), key.symbol())) {
                            pending.push(new NodeSymbol(semiJoin.getSource(), key.symbol()));
                        }
                    }
                    case AggregationNode aggregation -> {
                        if (aggregation.producesDistinctRows() && !aggregation.hasEmptyGroupingSet() && aggregation.getGroupingKeys().contains(key.symbol())) {
                            pending.push(new NodeSymbol(aggregation.getSource(), key.symbol()));
                        }
                    }
                    default -> keySource(key).ifPresent(pending::push);
                }
            }
            return false;
        }

        /**
         * Whether a predicate of the filter, other than a dynamic filter, reads a symbol whose distinct values its source
         * does not estimate.
         */
        private boolean readsUnestimatedSymbol(FilterNode filter)
        {
            PlanNodeStatsEstimate sourceStats = WorkEstimator.stats(statsAndCosts, filter.getSource());
            return extractUnique(extractDynamicFilters(filter.getPredicate()).staticConjuncts()).stream()
                    .anyMatch(symbol -> Double.isNaN(sourceStats.getSymbolStatistics(symbol).getDistinctValuesCount()));
        }

        /**
         * Whether the node is, through projections and single-source exchanges only, a final or single step aggregation
         * whose grouping keys include the symbol.
         */
        private boolean isGroupedBy(NodeSymbol key)
        {
            for (Optional<NodeSymbol> source = keySource(key); source.isPresent(); source = keySource(key)) {
                key = source.get();
            }
            return key.node() instanceof AggregationNode aggregation &&
                    (aggregation.getStep() == FINAL || aggregation.getStep() == SINGLE) &&
                    aggregation.getGroupingKeys().contains(key.symbol());
        }

        /**
         * The source symbol that carries the key through a projection that passes it through or an exchange with a
         * single source. Empty for any other node.
         */
        private Optional<NodeSymbol> keySource(NodeSymbol key)
        {
            if (key.node() instanceof ProjectNode project && project.getAssignments().get(key.symbol()) instanceof Reference reference) {
                return Optional.of(new NodeSymbol(project.getSource(), Symbol.from(reference)));
            }
            if (key.node() instanceof ExchangeNode exchange && exchange.getSources().size() == 1) {
                int position = outputSymbols.position(exchange, key.symbol());
                if (position >= 0) {
                    return Optional.of(new NodeSymbol(exchange.getSources().getFirst(), exchange.getInputs().getFirst().get(position)));
                }
            }
            return Optional.empty();
        }
    }

    /**
     * The position of each output symbol of the plan nodes, computed once for each node, as some nodes, such as
     * projections, copy their output symbols on each call.
     */
    private static final class OutputSymbols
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
     * The wait tier of each pair of a consuming table scan and a dynamic filter it consumes.
     */
    static final class Classification
    {
        static final Classification EMPTY = new Classification(ImmutableList.of());

        private final Map<ScanProducer, DynamicFilterWaitTier> tiers;
        private final Map<DynamicFilterId, PlanNodeId> producers;

        private Classification(List<ScanPath> paths)
        {
            this.tiers = paths.stream()
                    .collect(toImmutableMap(path -> new ScanProducer(path.scan(), path.producer()), ScanPath::tier));
            ImmutableMap.Builder<DynamicFilterId, PlanNodeId> producers = ImmutableMap.builder();
            for (ScanPath path : paths) {
                path.dynamicFilters().forEach(filterId -> producers.put(filterId, path.producer()));
            }
            this.producers = producers.buildKeepingLast();
        }

        /**
         * Returns the wait tier of the dynamic filter for the scan. A pair the plan walk did not see has tier
         * {@link DynamicFilterWaitTier#CONNECTOR_BUDGET}, which keeps the wait the connector requests.
         */
        DynamicFilterWaitTier tier(PlanNodeId scan, DynamicFilterId dynamicFilterId)
        {
            PlanNodeId producer = producers.get(dynamicFilterId);
            if (producer == null) {
                return DynamicFilterWaitTier.CONNECTOR_BUDGET;
            }
            return tiers.getOrDefault(new ScanProducer(scan, producer), DynamicFilterWaitTier.CONNECTOR_BUDGET);
        }
    }

    /**
     * A node and one of its output symbols, such as the symbol that carries a build key or a probe symbol of the scan's
     * branch.
     */
    private record NodeSymbol(PlanNode node, Symbol symbol)
    {
        private NodeSymbol
        {
            requireNonNull(node, "node is null");
            requireNonNull(symbol, "symbol is null");
        }
    }

    private record ScanProducer(PlanNodeId scan, PlanNodeId producer)
    {
        private ScanProducer
        {
            requireNonNull(scan, "scan is null");
            requireNonNull(producer, "producer is null");
        }
    }
}
