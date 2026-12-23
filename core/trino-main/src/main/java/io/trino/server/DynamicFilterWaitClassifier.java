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
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.StatsAndCosts;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.EquatableValueSet;
import io.trino.spi.predicate.FloatingPointValueSet;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.SortedRangeSet;
import io.trino.spi.type.FixedWidthType;
import io.trino.sql.DynamicFilters;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.DynamicFilterSourceNode;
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
import java.util.Collection;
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
import java.util.function.ToDoubleBiFunction;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.operator.join.JoinUtils.isBuildSideReplicated;
import static io.trino.sql.DynamicFilters.extractDynamicFilters;
import static io.trino.sql.DynamicFilters.extractSourceSymbols;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.type.TypeUtils.isDirectLongComparisonValidForContinuousValues;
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
 * <li>Any other operator on the path makes it {@link PathClass#BREAKER}, including the build side of
 * another join, a final aggregation, a window, a sort and any operator this class does not know.
 * The scan could then run beside the build, and a long wait would serialize the query.</li>
 * </ul>
 * A breaker path is {@linkplain DynamicFilterWaitTier#BENEFICIAL_BREAKER beneficial} when the plan
 * statistics predict that the filter removes most probe rows at a wait cost that is small next to the
 * probe work it saves, as {@link Benefit} describes. A filter saves only the rows that the scan's other
 * filters on the same column keep, so the breaker paths of a scan are judged in ascending order of build
 * work, each against the filters of its waiting streaming paths and of the beneficial paths judged before it.
 * <p>
 * The statistics of a build do not model the dynamic filters that reach it from outside, so a breaker path can look
 * useless only because a dynamic filter from elsewhere in the plan, a gate, will cut its build down. Such a path is
 * {@linkplain DynamicFilterWaitTier#CONDITIONAL_BREAKER conditional}: the coordinator judges it again once its gates
 * resolve, with the build scaled by the values they collected, as {@link ConditionalBenefit} describes. The
 * {@linkplain DynamicFilterWaitTier#BREAKER breaker tier} paths of the gates' scans to the gates' producers are
 * {@linkplain DynamicFilterWaitTier#GATING_BREAKER gating}, so that the gates cut the build down before it runs.
 */
final class DynamicFilterWaitClassifier
{
    // the size planner statistics assume for a variable width value of unknown size
    private static final double DEFAULT_VALUE_SIZE = 50;
    // the most ranges of a collected dynamic filter whose values are counted range by range
    private static final int MAX_COUNTED_RANGES = 10_000;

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
            producedDynamicFilters(node).forEach(filterId -> producers.put(filterId, node));
            if (node instanceof FilterNode filter && filter.getSource() instanceof TableScanNode) {
                consumers.add(filter);
            }
            for (PlanNode source : node.getSources()) {
                parents.put(source, node);
                pending.push(source);
            }
        }

        WorkEstimator work = new WorkEstimator(statsAndCosts);
        Map<ScanProducer, ScanPath> paths = new LinkedHashMap<>();
        Map<FilterNode, Map<PlanNode, Map<DynamicFilterId, List<DynamicFilters.Descriptor>>>> consumerFilters = new LinkedHashMap<>();
        Map<PlanNodeId, Map<Symbol, Double>> keptByScan = new HashMap<>();
        for (FilterNode consumer : consumers) {
            Map<PlanNode, Map<DynamicFilterId, List<DynamicFilters.Descriptor>>> filtersByProducer = new LinkedHashMap<>();
            List<DynamicFilters.Descriptor> descriptors = extractDynamicFilters(consumer.getPredicate()).dynamicConjuncts();
            extractSourceSymbols(descriptors).asMap().forEach((filterId, filterDescriptors) -> {
                PlanNode producer = producers.get(filterId);
                if (producer != null) {
                    filtersByProducer.computeIfAbsent(producer, _ -> new LinkedHashMap<>()).put(filterId, ImmutableList.copyOf(filterDescriptors));
                }
            });
            consumerFilters.put(consumer, filtersByProducer);
            List<ScanPath> scanPaths = new ArrayList<>();
            filtersByProducer.forEach((producer, filters) -> scanPaths.add(walk(consumer, producer, filters, parents, work, singleTaskDynamicFilters, parameters)));
            AdmittedPaths admitted = admitBeneficialBreakers(scanPaths, parameters);
            keptByScan.put(consumer.getSource().getId(), admitted.keptByColumn());
            for (ScanPath path : admitted.paths()) {
                ScanPath previous = paths.put(new ScanProducer(path.scan(), path.producer()), path);
                // a plan is a tree, so a scan reaches each producer by a single path
                checkState(previous == null, "Table scan %s reaches dynamic filter producer %s by several paths", path.scan(), path.producer());
            }
        }
        return admitGatedBreakers(paths, consumerFilters, keptByScan, parents, work, singleTaskDynamicFilters, parameters);
    }

    /**
     * Returns the paths of the scan with the beneficial breaker paths promoted to
     * {@link DynamicFilterWaitTier#BENEFICIAL_BREAKER}. The breaker paths are judged in ascending order of build
     * work, then of the fraction of probe rows their filters keep, so the scan waits for the cheapest build that
     * removes the rows of a scan column, and waits for a more expensive build of a filter on the same column only for
     * the rows the filters before it keep, as {@link Benefit#kept(Map)} estimates. The filters of the waiting
     * streaming paths count as judged before every breaker path.
     * <p>
     * Also returns the fraction of probe rows that the filters of the waiting paths keep, for each scan column they
     * filter, or none when no breaker path has a benefit.
     *
     * @param scanPaths the path from the scan to each producer, in which a breaker path with a benefit is a
     *         {@link DynamicFilterWaitTier#BREAKER}
     */
    private static AdmittedPaths admitBeneficialBreakers(List<ScanPath> scanPaths, BenefitParameters parameters)
    {
        if (scanPaths.stream().noneMatch(DynamicFilterWaitClassifier::isBreakerWithBenefit)) {
            return new AdmittedPaths(ImmutableList.copyOf(scanPaths), ImmutableMap.of());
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
                .filter(DynamicFilterWaitClassifier::isBreakerWithBenefit)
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
        List<ScanPath> paths = scanPaths.stream()
                .map(path -> beneficial.contains(path.producer())
                        ? new ScanPath(path.scan(), path.producer(), path.dynamicFilters(), path.pathClass(), path.probeWork(), path.benefit(), DynamicFilterWaitTier.BENEFICIAL_BREAKER, path.conditionalBenefit())
                        : path)
                .collect(toImmutableList());
        return new AdmittedPaths(paths, keptByColumn);
    }

    /**
     * Returns the paths with the gated breaker paths marked. A breaker path into the probe side of a join that
     * {@link #admitBeneficialBreakers} left a {@link DynamicFilterWaitTier#BREAKER} is
     * {@link DynamicFilterWaitTier#CONDITIONAL_BREAKER} when
     * <ul>
     * <li>the build input of the join has a gate, a dynamic filter that a scan in the build input consumes with equalities
     * and feeds into the build input through streaming operators other than unions, so that the filter scales the build
     * rows; whose producer lies outside the build input, as the statistics of the build include the joins inside it; whose
     * scan column has a known number of distinct values; and which may keep at most {@code 1 - minBenefit} of the
     * scan's rows, as when the statistics cannot estimate it,</li>
     * <li>every filter of the path compares the scan with equalities only and has known distinct values on both sides,
     * and the rows and work of the build are known, so the coordinator can judge it again with a smaller build,</li>
     * <li>and its probe work is at least {@link BenefitParameters#gatedMinProbeWorkBytes()}.</li>
     * </ul>
     * A {@link DynamicFilterWaitTier#BREAKER} path from the scan of a gate to the producer of the gate is
     * {@link DynamicFilterWaitTier#GATING_BREAKER}, also when it is itself conditional, since the gate waiting until it
     * resolves is what cuts the build down.
     *
     * @param keptByScan for each scan, the fraction of probe rows that the filters of its waiting paths keep, for each
     *         scan column they filter, as {@link #admitBeneficialBreakers} returns it
     */
    private static List<ScanPath> admitGatedBreakers(
            Map<ScanProducer, ScanPath> paths,
            Map<FilterNode, Map<PlanNode, Map<DynamicFilterId, List<DynamicFilters.Descriptor>>>> consumerFilters,
            Map<PlanNodeId, Map<Symbol, Double>> keptByScan,
            Map<PlanNode, PlanNode> parents,
            WorkEstimator work,
            Set<DynamicFilterId> singleTaskDynamicFilters,
            BenefitParameters parameters)
    {
        Map<ScanProducer, ConditionalBenefit> conditional = new HashMap<>();
        Set<ScanProducer> gating = new HashSet<>();
        for (Map.Entry<FilterNode, Map<PlanNode, Map<DynamicFilterId, List<DynamicFilters.Descriptor>>>> entry : consumerFilters.entrySet()) {
            FilterNode consumer = entry.getKey();
            PlanNodeId scan = consumer.getSource().getId();
            for (Map.Entry<PlanNode, Map<DynamicFilterId, List<DynamicFilters.Descriptor>>> producerFilters : entry.getValue().entrySet()) {
                PlanNode producer = producerFilters.getKey();
                ScanPath path = paths.get(new ScanProducer(scan, producer.getId()));
                if (path.tier() != DynamicFilterWaitTier.BREAKER || !isBreakerWithBenefit(path)) {
                    continue;
                }
                double buildRows = work.stats(buildSource(producer)).getOutputRowCount();
                if (!canJudgeAgain(path.benefit().get(), producerFilters.getValue(), buildRows, parameters)) {
                    continue;
                }
                List<Gate> gates = gates(producer, consumerFilters, paths, parents, work, singleTaskDynamicFilters, parameters);
                if (gates.isEmpty()) {
                    continue;
                }
                Map<DynamicFilterId, GateEstimate> gateEstimates = new HashMap<>();
                for (Gate gate : gates) {
                    gateEstimates.put(gate.dynamicFilter(), gate.estimate());
                    gating.add(gate.path());
                }
                conditional.put(new ScanProducer(scan, producer.getId()), new ConditionalBenefit(scan, producer.getId(), path.benefit().get(), buildRows, keptByScan.get(scan), gateEstimates));
            }
        }
        return paths.values().stream()
                .map(path -> {
                    ScanProducer pair = new ScanProducer(path.scan(), path.producer());
                    if (gating.contains(pair) && path.tier() == DynamicFilterWaitTier.BREAKER) {
                        return new ScanPath(path.scan(), path.producer(), path.dynamicFilters(), path.pathClass(), path.probeWork(), path.benefit(), DynamicFilterWaitTier.GATING_BREAKER, Optional.empty());
                    }
                    ConditionalBenefit conditionalBenefit = conditional.get(pair);
                    if (conditionalBenefit != null) {
                        return new ScanPath(path.scan(), path.producer(), path.dynamicFilters(), path.pathClass(), path.probeWork(), path.benefit(), DynamicFilterWaitTier.CONDITIONAL_BREAKER, Optional.of(conditionalBenefit));
                    }
                    return path;
                })
                .collect(toImmutableList());
    }

    /**
     * Whether the coordinator can judge the path again with a smaller build: every filter of the path compares the scan
     * with equalities that do not match nulls and has known distinct values of its build and probe symbols, the rows and
     * work of the build are known, and the probe work is known and at least {@link BenefitParameters#gatedMinProbeWorkBytes()}.
     */
    private static boolean canJudgeAgain(Benefit benefit, Map<DynamicFilterId, List<DynamicFilters.Descriptor>> filters, double buildRows, BenefitParameters parameters)
    {
        if (!Double.isFinite(buildRows) || !Double.isFinite(benefit.buildWork()) || !Double.isFinite(benefit.probeWork()) || benefit.probeWork() < parameters.gatedMinProbeWorkBytes()) {
            return false;
        }
        return filters.values().stream().allMatch(DynamicFilterWaitClassifier::isEquality) &&
                benefit.filters().stream().allMatch(filter -> Double.isFinite(filter.buildDistinctValues()) &&
                        !filter.probeDistinctValues().isEmpty() &&
                        filter.probeDistinctValues().values().stream().allMatch(Double::isFinite));
    }

    private static boolean isEquality(List<DynamicFilters.Descriptor> descriptors)
    {
        return descriptors.stream().allMatch(descriptor -> descriptor.getOperator() == EQUAL && !descriptor.isNullAllowed());
    }

    /**
     * The gates of the build input of the producer, as {@link #admitGatedBreakers} describes them.
     */
    private static List<Gate> gates(
            PlanNode producer,
            Map<FilterNode, Map<PlanNode, Map<DynamicFilterId, List<DynamicFilters.Descriptor>>>> consumerFilters,
            Map<ScanProducer, ScanPath> paths,
            Map<PlanNode, PlanNode> parents,
            WorkEstimator work,
            Set<DynamicFilterId> singleTaskDynamicFilters,
            BenefitParameters parameters)
    {
        PlanNode build = buildSource(producer);
        Optional<FilterNode> consumer = streamingConsumer(build);
        if (consumer.isEmpty()) {
            return ImmutableList.of();
        }
        PlanNodeId scan = consumer.get().getSource().getId();
        PlanNodeStatsEstimate consumerStats = work.stats(consumer.get());
        ImmutableList.Builder<Gate> gates = ImmutableList.builder();
        consumerFilters.get(consumer.get()).forEach((gateProducer, filters) -> {
            ScanPath gatePath = paths.get(new ScanProducer(scan, gateProducer.getId()));
            // a path that is neither streaming nor has a benefit does not reach the probe input of its producer
            if (isWithin(gateProducer, build, parents) || (gatePath.pathClass() == PathClass.BREAKER && gatePath.benefit().isEmpty())) {
                return;
            }
            PlanNodeStatsEstimate buildStats = work.stats(buildSource(gateProducer));
            filters.forEach((filterId, descriptors) -> {
                if (!isEquality(descriptors)) {
                    return;
                }
                // The gate scales the rows of the scan, so it keeps a fraction of the distinct values of the scan
                // column, not of the probe symbol of its producer, which the joins in between can cut down.
                FilterEstimate estimate = filterEstimate(
                        gateProducer,
                        filterId,
                        descriptors,
                        buildStats,
                        distinctValuesLimit(gateProducer, singleTaskDynamicFilters.contains(filterId), parameters),
                        (_, scanSymbol) -> consumerStats.getSymbolStatistics(scanSymbol).getDistinctValuesCount(),
                        parameters);
                // the gate keeps the fewest rows on the column with the most distinct values
                Optional<Map.Entry<Symbol, Double>> column = estimate.probeDistinctValues().entrySet().stream()
                        .filter(entry -> Double.isFinite(entry.getValue()) && entry.getValue() > 0)
                        .max(Map.Entry.comparingByValue());
                if (column.isEmpty() || estimate.kept(column.get().getKey()) > 1 - parameters.minBenefit()) {
                    return;
                }
                gates.add(new Gate(new ScanProducer(gatePath.scan(), gatePath.producer()), filterId, new GateEstimate(column.get().getKey(), column.get().getValue())));
            });
        });
        return gates.build();
    }

    /**
     * The filter on the scan that feeds the build input through streaming operators other than unions only, so that
     * a filter on the scan scales the rows of the build input. Each of these operators streams a single input, so
     * at most one scan feeds the build input this way.
     */
    private static Optional<FilterNode> streamingConsumer(PlanNode build)
    {
        PlanNode node = build;
        while (!(node instanceof FilterNode filter && filter.getSource() instanceof TableScanNode)) {
            if (isUnion(node)) {
                return Optional.empty();
            }
            PlanNode parent = node;
            Optional<PlanNode> next = node.getSources().stream()
                    .filter(source -> isStreamingInput(parent, source))
                    .findFirst();
            if (next.isEmpty()) {
                return Optional.empty();
            }
            node = next.get();
        }
        return Optional.of(filter);
    }

    private static boolean isWithin(PlanNode node, PlanNode subtree, Map<PlanNode, PlanNode> parents)
    {
        for (PlanNode ancestor = node; ancestor != null; ancestor = parents.get(ancestor)) {
            if (ancestor == subtree) {
                return true;
            }
        }
        return false;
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
     * Whether the path is a breaker path into the probe side of the join, whose benefit decides whether the scan waits.
     * A streaming path that does not wait has a small probe or filters predicted to remove few probe rows, and keeps
     * the connector's wait.
     */
    private static boolean isBreakerWithBenefit(ScanPath path)
    {
        return path.pathClass() == PathClass.BREAKER && path.benefit().isPresent();
    }

    private static ScanPath walk(
            FilterNode consumer,
            PlanNode producer,
            Map<DynamicFilterId, List<DynamicFilters.Descriptor>> filters,
            Map<PlanNode, PlanNode> parents,
            WorkEstimator work,
            Set<DynamicFilterId> singleTaskDynamicFilters,
            BenefitParameters parameters)
    {
        TableScanNode scan = (TableScanNode) consumer.getSource();
        boolean streaming = true;
        double probeWork = work.nodeWork(scan);
        // the share of the work of the operators above a union that comes from the scan's branch
        double branchShare = 1;
        boolean unknownOperator = false;
        List<PlanNode> path = new ArrayList<>();
        path.add(scan);
        PlanNode child = scan;
        PlanNode node = parents.get(scan);
        while (node != null && node != producer) {
            streaming &= isStreamingInput(node, child);
            if (isUnion(node)) {
                // the output of a union includes the other branches, whose rows do not come from this scan
                branchShare *= work.branchShare(node, child);
            }
            else {
                probeWork += branchShare * work.nodeWork(node);
                // a partial aggregation outputs no more than its input, which the path already counts
                unknownOperator |= work.isUnknown(node) && !(node instanceof AggregationNode aggregation && aggregation.getStep() == PARTIAL);
            }
            path.add(node);
            child = node;
            node = parents.get(node);
        }
        PlanNodeId scanId = scan.getId();
        PlanNodeId producerId = producer.getId();
        // the producer is not above the scan when it is a dynamic filter source with task retries
        if (node == null || !isProbeInput(producer, child)) {
            return new ScanPath(scanId, producerId, filters.keySet(), PathClass.BREAKER, probeWork, Optional.empty(), DynamicFilterWaitTier.BREAKER, Optional.empty());
        }
        boolean singleTask = singleTaskDynamicFilters.containsAll(filters.keySet());
        List<FilterEstimate> filterEstimates = filterEstimates(consumer, producer, filters, path, work, singleTask, parameters);
        double buildWork = work.subtreeWork(buildSource(producer));
        if (streaming) {
            // An operator with no estimate can output more than its inputs, so the probe work is unknown.
            // Unknown probe work skips the probe work floor; a table with no statistics also has no selectivity estimate and keeps waiting.
            double streamingProbeWork = unknownOperator ? Double.NaN : probeWork;
            Benefit benefit = new Benefit(filterEstimates, buildWork, streamingProbeWork);
            DynamicFilterWaitTier tier = isStreamingWait(producer, filters.keySet(), benefit, work, parameters) ? DynamicFilterWaitTier.STREAMING : DynamicFilterWaitTier.BREAKER;
            return new ScanPath(scanId, producerId, filters.keySet(), PathClass.STREAMING, streamingProbeWork, Optional.of(benefit), tier, Optional.empty());
        }
        Benefit benefit = new Benefit(filterEstimates, buildWork, probeWork);
        // whether the path is beneficial depends on the other paths of the scan
        return new ScanPath(scanId, producerId, filters.keySet(), PathClass.BREAKER, probeWork, Optional.of(benefit), DynamicFilterWaitTier.BREAKER, Optional.empty());
    }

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
    private static boolean isStreamingWait(PlanNode producer, Set<DynamicFilterId> filters, Benefit benefit, WorkEstimator work, BenefitParameters parameters)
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
                isHavingOnBuildKey(producer, filters, work);
    }

    /**
     * Whether a filter on an aggregate grouped by the build key of one of the dynamic filters restricts the build rows,
     * as a {@code HAVING} clause on the build key does. Such a filter reads a symbol with no estimated distinct values,
     * so the statistics apply a fixed coefficient to it, and the distinct values of the build key are an upper bound.
     * <p>
     * The build key is followed down the build side through the nodes that pass the rows of their source through,
     * filtering them: filters, projections that pass the key through, exchanges with a single source, and joins.
     * An inner join restricts its rows by both sources, so the key is followed into the source that produces it and,
     * through each symbol the equi-join criteria equate it with, into the other. An outer join outputs every row of its
     * preserved source, so only that source restricts them, and a full join outputs every row of both. A semi join
     * outputs every row of its source, marking the rows that match the filtering source, so only its source restricts
     * them. A distinct aggregation, such as the one the planner adds when it turns a semi join into an inner join,
     * outputs only the keys of its source rows, so a key it groups by is followed into its source. A union also
     * outputs the rows of its other branches, so the key is not followed into a branch, nor below any other node,
     * such as any other aggregation.
     * <p>
     * The filter is found when its predicate, other than any dynamic filter, reads a symbol with no estimated distinct
     * values, and it lies, through projections and single-source exchanges only, over a final or single step
     * aggregation whose grouping keys include the key.
     */
    @VisibleForTesting
    static boolean isHavingOnBuildKey(PlanNode producer, Set<DynamicFilterId> filters, StatsAndCosts statsAndCosts)
    {
        return isHavingOnBuildKey(producer, filters, new WorkEstimator(statsAndCosts));
    }

    private static boolean isHavingOnBuildKey(PlanNode producer, Set<DynamicFilterId> filters, WorkEstimator work)
    {
        Deque<NodeSymbol> pending = new ArrayDeque<>();
        for (DynamicFilterId filterId : filters) {
            pending.push(new NodeSymbol(buildSource(producer), buildSymbol(producer, filterId)));
        }
        // follow each node once for each key symbol, even when several filters or equi-joins reach it
        Set<NodeSymbol> visited = new HashSet<>();
        while (!pending.isEmpty()) {
            NodeSymbol key = pending.pop();
            if (!visited.add(key)) {
                continue;
            }
            switch (key.node()) {
                case FilterNode filter -> {
                    NodeSymbol sourceKey = new NodeSymbol(filter.getSource(), key.symbol());
                    if (readsUnestimatedSymbol(filter, work) && isGroupedBy(sourceKey)) {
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
                        if (source.getOutputSymbols().contains(key.symbol())) {
                            pending.push(new NodeSymbol(source, key.symbol()));
                        }
                        else if (join.getType() == INNER) {
                            equatedSymbols(join, source, key.symbol()).forEach(symbol -> pending.push(new NodeSymbol(source, symbol)));
                        }
                    }
                }
                case SemiJoinNode semiJoin -> {
                    if (semiJoin.getSource().getOutputSymbols().contains(key.symbol())) {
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
    private static boolean readsUnestimatedSymbol(FilterNode filter, WorkEstimator work)
    {
        PlanNodeStatsEstimate sourceStats = work.stats(filter.getSource());
        return extractUnique(extractDynamicFilters(filter.getPredicate()).staticConjuncts()).stream()
                .anyMatch(symbol -> Double.isNaN(sourceStats.getSymbolStatistics(symbol).getDistinctValuesCount()));
    }

    /**
     * Whether the node is, through projections and single-source exchanges only, a final or single step aggregation
     * whose grouping keys include the symbol.
     */
    private static boolean isGroupedBy(NodeSymbol key)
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
    private static Optional<NodeSymbol> keySource(NodeSymbol key)
    {
        if (key.node() instanceof ProjectNode project && project.getAssignments().get(key.symbol()) instanceof Reference reference) {
            return Optional.of(new NodeSymbol(project.getSource(), Symbol.from(reference)));
        }
        if (key.node() instanceof ExchangeNode exchange && exchange.getSources().size() == 1) {
            int position = exchange.getOutputSymbols().indexOf(key.symbol());
            if (position >= 0) {
                return Optional.of(new NodeSymbol(exchange.getSources().getFirst(), exchange.getInputs().getFirst().get(position)));
            }
        }
        return Optional.empty();
    }

    /**
     * @param path the nodes from the scan up to the probe input of the producer
     */
    private static List<FilterEstimate> filterEstimates(
            FilterNode consumer,
            PlanNode producer,
            Map<DynamicFilterId, List<DynamicFilters.Descriptor>> filters,
            List<PlanNode> path,
            WorkEstimator work,
            boolean singleTask,
            BenefitParameters parameters)
    {
        long distinctValuesLimit = distinctValuesLimit(producer, singleTask, parameters);
        PlanNodeStatsEstimate buildStats = work.stats(buildSource(producer));
        PlanNodeStatsEstimate consumerStats = work.stats(consumer);

        ImmutableList.Builder<FilterEstimate> estimates = ImmutableList.builder();
        filters.forEach((filterId, descriptors) -> estimates.add(filterEstimate(
                producer,
                filterId,
                descriptors,
                buildStats,
                distinctValuesLimit,
                (buildSymbol, scanSymbol) -> probeDistinctValues(producer, buildSymbol, scanSymbol, path, work, consumerStats),
                parameters)));
        return estimates.build();
    }

    /**
     * @param probeDistinctValues the distinct values of the probe side for the build symbol and a scan column
     */
    private static FilterEstimate filterEstimate(
            PlanNode producer,
            DynamicFilterId filterId,
            List<DynamicFilters.Descriptor> descriptors,
            PlanNodeStatsEstimate buildStats,
            long distinctValuesLimit,
            ToDoubleBiFunction<Symbol, Symbol> probeDistinctValues,
            BenefitParameters parameters)
    {
        Symbol buildSymbol = buildSymbol(producer, filterId);
        double buildDistinctValues = buildStats.getSymbolStatistics(buildSymbol).getDistinctValuesCount();
        // A range keeps an unknown fraction of rows, and an equality that matches nulls, as for IS NOT DISTINCT FROM,
        // keeps the rows with nulls, which distinct values do not count, so neither has an estimate.
        Map<Symbol, Double> probeColumnDistinctValues = descriptors.stream()
                .filter(descriptor -> descriptor.getOperator() == EQUAL && !descriptor.isNullAllowed())
                .map(descriptor -> Symbol.from(descriptor.getInput()))
                .distinct()
                .collect(toImmutableMap(identity(), scanSymbol -> probeDistinctValues.applyAsDouble(buildSymbol, scanSymbol)));
        double sizeLimit = (double) parameters.maxSizePerFilterBytes() / bytesPerValue(buildSymbol, buildStats);
        return new FilterEstimate(filterId, buildDistinctValues, probeColumnDistinctValues, min(distinctValuesLimit, sizeLimit));
    }

    /**
     * The most distinct values the build collects for a dynamic filter, from the limit per driver that
     * collects it. Each task of a partitioned build collects its own values, while a replicated build and a
     * build in a stage with a single task collect them in one task. A join collects with every driver of the
     * task, and a semi join with a single driver.
     */
    private static long distinctValuesLimit(PlanNode producer, boolean singleTask, BenefitParameters parameters)
    {
        boolean replicated = isBuildSideReplicated(producer);
        long limitPerDriver = replicated ? parameters.maxDistinctValuesPerDriver() : parameters.partitionedMaxDistinctValuesPerDriver();
        long tasks = replicated || singleTask ? 1 : parameters.estimatedTasks();
        long drivers = producer instanceof SemiJoinNode ? 1 : parameters.taskConcurrency();
        return tasks * drivers * limitPerDriver;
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
        return switch (producer) {
            case JoinNode join -> join.getDynamicFilters().get(filterId);
            case SemiJoinNode semiJoin -> semiJoin.getFilteringSourceJoinSymbol();
            default -> throw new IllegalArgumentException("Unexpected dynamic filter producer: " + producer);
        };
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
            WorkEstimator work,
            PlanNodeStatsEstimate consumerStats)
    {
        Optional<Symbol> probeSymbol = probeSymbol(producer, buildSymbol, scanSymbol);
        if (probeSymbol.isPresent()) {
            Optional<NodeSymbol> branchSymbol = branchSymbol(probeSymbol.get(), path);
            if (branchSymbol.isEmpty()) {
                // the probe symbol does not map to the scan's branch, so its distinct values in the branch are unknown
                return Double.NaN;
            }
            double distinctValues = work.stats(branchSymbol.get().node()).getSymbolStatistics(branchSymbol.get().symbol()).getDistinctValuesCount();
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
     * branch: through the symbol mapping of a union or exchange, and through the equi-join criteria of a join
     * whose other source produces it. Empty when it does not map, or when an operator above such a node computes it.
     *
     * @param path the nodes from the scan up to the probe input of the join
     */
    private static Optional<NodeSymbol> branchSymbol(Symbol probeSymbol, List<PlanNode> path)
    {
        NodeSymbol branchSymbol = new NodeSymbol(path.getLast(), probeSymbol);
        Symbol symbol = probeSymbol;
        for (int index = path.size() - 1; index > 0; index--) {
            PlanNode node = path.get(index);
            PlanNode source = path.get(index - 1);
            if (node instanceof UnionNode || node instanceof ExchangeNode) {
                int position = node.getOutputSymbols().indexOf(symbol);
                if (position < 0) {
                    return Optional.empty();
                }
                symbol = sourceInputs(node, source).get(position);
                if (isUnion(node)) {
                    branchSymbol = new NodeSymbol(source, symbol);
                }
            }
            else if (!source.getOutputSymbols().contains(symbol)) {
                if (node instanceof JoinNode join) {
                    Optional<Symbol> sourceSymbol = equatedSymbol(join, source, symbol);
                    if (sourceSymbol.isEmpty()) {
                        return Optional.empty();
                    }
                    symbol = sourceSymbol.get();
                    branchSymbol = new NodeSymbol(source, symbol);
                }
                else if (path.subList(1, index + 1).stream().anyMatch(merging -> merging.getSources().size() > 1)) {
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
     * The input symbols of the source of a union or exchange, in the order of its output symbols.
     */
    private static List<Symbol> sourceInputs(PlanNode node, PlanNode source)
    {
        int sourceIndex = 0;
        while (node.getSources().get(sourceIndex) != source) {
            sourceIndex++;
        }
        return switch (node) {
            case UnionNode union -> union.sourceOutputLayout(sourceIndex);
            case ExchangeNode exchange -> exchange.getInputs().get(sourceIndex);
            default -> throw new IllegalArgumentException("Unexpected union or exchange: " + node);
        };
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
                averageSize = DEFAULT_VALUE_SIZE;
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

    private static Set<DynamicFilterId> producedDynamicFilters(PlanNode node)
    {
        return switch (node) {
            case JoinNode join -> join.getDynamicFilters().keySet();
            case SemiJoinNode semiJoin -> semiJoin.getDynamicFilterId().map(ImmutableSet::of).orElse(ImmutableSet.of());
            case DynamicFilterSourceNode dynamicFilterSource -> dynamicFilterSource.getDynamicFilters().keySet();
            default -> ImmutableSet.of();
        };
    }

    enum PathClass
    {
        STREAMING,
        BREAKER,
    }

    /**
     * The plan path from a consuming table scan up to a node producing dynamic filters the scan consumes.
     *
     * @param probeWork the estimated work of the scan and the operators on the path, counting for an operator
     *         above a union only the share of its work that comes from the scan's branch; unknown when the scan has
     *         no estimate, or when an operator lies above a union whose branch share is unknown, and for a streaming
     *         path also when an operator on the path other than a partial aggregation has no estimate
     * @param benefit the estimated benefit of the filters, present for a path into the probe side of a join, with the
     *         probe work of the path
     * @param conditionalBenefit what the coordinator needs to judge the path again, present for a
     *         {@link DynamicFilterWaitTier#CONDITIONAL_BREAKER} path
     */
    record ScanPath(
            PlanNodeId scan,
            PlanNodeId producer,
            Set<DynamicFilterId> dynamicFilters,
            PathClass pathClass,
            double probeWork,
            Optional<Benefit> benefit,
            DynamicFilterWaitTier tier,
            Optional<ConditionalBenefit> conditionalBenefit)
    {
        ScanPath
        {
            requireNonNull(scan, "scan is null");
            requireNonNull(producer, "producer is null");
            dynamicFilters = ImmutableSet.copyOf(dynamicFilters);
            requireNonNull(pathClass, "pathClass is null");
            requireNonNull(benefit, "benefit is null");
            requireNonNull(tier, "tier is null");
            requireNonNull(conditionalBenefit, "conditionalBenefit is null");
            checkArgument(conditionalBenefit.isPresent() == (tier == DynamicFilterWaitTier.CONDITIONAL_BREAKER), "conditionalBenefit must be present exactly for a conditional breaker path");
        }
    }

    /**
     * The settings of the benefit rule.
     *
     * @param minBenefit the smallest estimated fraction of probe rows the filters must remove
     * @param costRatio the largest ratio of the work the wait costs to the probe work the filters save
     * @param streamingMinProbeWorkBytes the smallest estimated probe work of a streaming path, as
     *         {@link ScanPath#probeWork()} counts it, for the scan to wait beyond the connector's wait
     * @param streamingMinProbeBuildRatio the smallest ratio of the estimated probe work of a streaming path to the
     *         build work for the scan to wait beyond the connector's wait when a filter on an aggregate that the
     *         statistics cannot estimate restricts the build keys
     * @param gatedMinProbeWorkBytes the smallest estimated probe work of a breaker path, as {@link ScanPath#probeWork()}
     *         counts it, for the scan to wait until the coordinator judges the path again once its gates resolve
     * @param estimatedTasks the estimated number of tasks of a hash partitioned stage
     * @param taskConcurrency the number of drivers per task that collect a dynamic filter of a join
     */
    record BenefitParameters(
            double minBenefit,
            double costRatio,
            long streamingMinProbeWorkBytes,
            double streamingMinProbeBuildRatio,
            long gatedMinProbeWorkBytes,
            int estimatedTasks,
            int taskConcurrency,
            long maxDistinctValuesPerDriver,
            long partitionedMaxDistinctValuesPerDriver,
            long maxSizePerFilterBytes)
    {
        BenefitParameters
        {
            checkArgument(minBenefit >= 0 && minBenefit <= 1, "minBenefit must be in [0, 1]");
            checkArgument(Double.isFinite(costRatio) && costRatio >= 0, "costRatio must be finite and non-negative");
            checkArgument(streamingMinProbeWorkBytes >= 0, "streamingMinProbeWorkBytes is negative");
            checkArgument(Double.isFinite(streamingMinProbeBuildRatio) && streamingMinProbeBuildRatio >= 0, "streamingMinProbeBuildRatio must be finite and non-negative");
            checkArgument(gatedMinProbeWorkBytes >= 0, "gatedMinProbeWorkBytes is negative");
            checkArgument(estimatedTasks > 0, "estimatedTasks must be positive");
            checkArgument(taskConcurrency > 0, "taskConcurrency must be positive");
            checkArgument(maxDistinctValuesPerDriver >= 0, "maxDistinctValuesPerDriver is negative");
            checkArgument(partitionedMaxDistinctValuesPerDriver >= 0, "partitionedMaxDistinctValuesPerDriver is negative");
            checkArgument(maxSizePerFilterBytes >= 0, "maxSizePerFilterBytes is negative");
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
     *         with no estimate adds nothing to a breaker path and makes the work of a streaming path unknown, as
     *         {@link ScanPath#probeWork()} counts it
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
    record FilterEstimate(DynamicFilterId id, double buildDistinctValues, Map<Symbol, Double> probeDistinctValues, double distinctValuesLimit)
    {
        FilterEstimate
        {
            requireNonNull(id, "id is null");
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
            if (buildDistinctValues > distinctValuesLimit) {
                // the collected filter degrades to a range, which keeps an unknown fraction of rows
                return 1;
            }
            return min(1, buildDistinctValues / probeColumnDistinctValues);
        }
    }

    /**
     * What the coordinator needs to judge a {@link DynamicFilterWaitTier#CONDITIONAL_BREAKER} path again once its gates
     * resolve, as {@link #admitGatedBreakers} describes them. The statistics of the build do not model the gates, so the
     * gates scale the build: a gate keeps the fraction of the rows of its scan that its collected values make of the
     * distinct values of its scan column, all of them when either count is unknown. The gates on a column apply together,
     * so they keep at most the smallest fraction any one of them keeps, while the gates on different columns are
     * independent, and the build rows and work shrink by the product {@code g} of the fractions kept on each column.
     * Each build value of a filter of the path appears in {@code r = max(1, buildRows / ndv)} rows and remains when any
     * of them does, so the filter collects {@code ndv * (1 - (1 - g)^r)} distinct values. The path is judged again by
     * the rule of {@link Benefit} with these estimates. When the gates keep the whole build, the judgment from the plan
     * statistics stands.
     *
     * @param benefit the estimated benefit of the filters of the path from the plan statistics
     * @param buildRows the estimated rows of the build input of the producer
     * @param otherKept the fraction of the probe rows the filters of the scan's waiting paths keep, for each scan column they filter
     * @param gates for each gate, the column of its scan and the distinct values of the column
     */
    record ConditionalBenefit(
            PlanNodeId scan,
            PlanNodeId producer,
            Benefit benefit,
            double buildRows,
            Map<Symbol, Double> otherKept,
            Map<DynamicFilterId, GateEstimate> gates)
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
         * Judges the path again once every gate resolved.
         *
         * @param gateDistinctValues the number of distinct values each gate collected, as {@link #distinctValues(Domain)}
         *         counts them, or NaN when unknown, as for a gate that was unblocked or abandoned
         */
        Decision decide(Map<DynamicFilterId, Double> gateDistinctValues, double minBenefit, double costRatio)
        {
            Map<Symbol, Double> keptByColumn = new HashMap<>();
            gates.forEach((gate, estimate) -> keptByColumn.merge(
                    estimate.column(),
                    gateKept(gateDistinctValues.getOrDefault(gate, Double.NaN), estimate.probeDistinctValues()),
                    Math::min));
            double gatedFraction = keptByColumn.values().stream()
                    .mapToDouble(Double::doubleValue)
                    .reduce(1, (first, second) -> first * second);
            if (gatedFraction >= 1) {
                // no gate cuts the build down, so the judgment from the plan statistics stands
                return new Decision(1, benefit, benefit.kept(otherKept), DynamicFilterWaitTier.BREAKER);
            }
            Benefit gatedBenefit = new Benefit(
                    benefit.filters().stream()
                            .map(filter -> new FilterEstimate(filter.id(), gatedDistinctValues(filter.buildDistinctValues(), gatedFraction), filter.probeDistinctValues(), filter.distinctValuesLimit()))
                            .collect(toImmutableList()),
                    gatedFraction * benefit.buildWork(),
                    benefit.probeWork());
            DynamicFilterWaitTier tier = gatedBenefit.isBeneficial(otherKept, minBenefit, costRatio) ? DynamicFilterWaitTier.BENEFICIAL_BREAKER : DynamicFilterWaitTier.BREAKER;
            return new Decision(gatedFraction, gatedBenefit, gatedBenefit.kept(otherKept), tier);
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
     * The estimate for a gate of a {@link DynamicFilterWaitTier#CONDITIONAL_BREAKER} path.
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

    /**
     * The judgment of a {@link DynamicFilterWaitTier#CONDITIONAL_BREAKER} path once its gates resolved.
     *
     * @param gatedFraction the fraction of the build that the gates keep
     * @param gatedBenefit the benefit of the filters of the path with the build the gates keep
     * @param kept the fraction of the probe rows the filters of the path keep among the rows the scan's other filters keep
     * @param tier the tier the scan waits in for the filters of the path
     */
    record Decision(double gatedFraction, Benefit gatedBenefit, double kept, DynamicFilterWaitTier tier)
    {
        Decision
        {
            requireNonNull(gatedBenefit, "gatedBenefit is null");
            requireNonNull(tier, "tier is null");
        }
    }

    /**
     * The number of distinct values of a collected dynamic filter, counting null and NaN as values, or NaN when unknown.
     * A single value counts one and a range over a type whose values are consecutive integers counts the integers it
     * spans, while all values, an unbounded range, a range over any other type and a domain of more than
     * {@value #MAX_COUNTED_RANGES} ranges that are not all single values are unknown.
     */
    static double distinctValues(Domain domain)
    {
        if (domain.isNone()) {
            return 0;
        }
        if (domain.isAll()) {
            return Double.NaN;
        }
        double nulls = domain.isNullAllowed() ? 1 : 0;
        return switch (domain.getValues()) {
            case SortedRangeSet ranges -> {
                if (ranges.isNone() || ranges.isDiscreteSet()) {
                    yield ranges.getRangeCount() + nulls;
                }
                if (ranges.getRangeCount() > MAX_COUNTED_RANGES || !isDirectLongComparisonValidForContinuousValues(domain.getType())) {
                    yield Double.NaN;
                }
                double count = nulls;
                for (Range range : ranges.getOrderedRanges()) {
                    if (range.isLowUnbounded() || range.isHighUnbounded()) {
                        yield Double.NaN;
                    }
                    long low = (long) range.getLowBoundedValue();
                    long high = (long) range.getHighBoundedValue();
                    long difference = high - low;
                    // the difference of the longs is exact unless it overflows, for a range of more than 2^63 integers
                    double width = difference >= 0 ? difference : (double) high - (double) low;
                    count += width + 1
                            - (range.isLowInclusive() ? 0 : 1)
                            - (range.isHighInclusive() ? 0 : 1);
                }
                yield count;
            }
            case FloatingPointValueSet values when values.isNone() || values.isDiscreteSet() -> values.getOrderedValues().getRangeCount() + (values.isNaNAllowed() ? 1 : 0) + nulls;
            case EquatableValueSet values when values.inclusive() -> values.getValuesCount() + nulls;
            default -> Double.NaN;
        };
    }

    private static final class WorkEstimator
    {
        private final StatsAndCosts statsAndCosts;
        private final Map<PlanNode, Double> subtreeWork = new IdentityHashMap<>();

        private WorkEstimator(StatsAndCosts statsAndCosts)
        {
            this.statsAndCosts = requireNonNull(statsAndCosts, "statsAndCosts is null");
        }

        public PlanNodeStatsEstimate stats(PlanNode node)
        {
            return statsAndCosts.getStats().getOrDefault(node.getId(), PlanNodeStatsEstimate.unknown());
        }

        public boolean isUnknown(PlanNode node)
        {
            return stats(node).isOutputRowCountUnknown();
        }

        /**
         * The fraction of the rows of the union that come from the branch: zero for an empty branch, and unknown when
         * either row count is otherwise unknown.
         */
        public double branchShare(PlanNode union, PlanNode branch)
        {
            double branchRows = stats(branch).getOutputRowCount();
            if (branchRows == 0) {
                return 0;
            }
            return branchRows / stats(union).getOutputRowCount();
        }

        /**
         * The estimated output size of the node. A table scan with no row count makes the work unknown;
         * any other node with no row count adds nothing, as its input scans carry the work.
         */
        public double nodeWork(PlanNode node)
        {
            PlanNodeStatsEstimate stats = stats(node);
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
     * The wait tier of each pair of a consuming table scan and a dynamic filter it consumes.
     */
    static final class Classification
    {
        static final Classification EMPTY = new Classification(ImmutableList.of());

        private final Map<ScanProducer, DynamicFilterWaitTier> tiers;
        private final Map<ScanProducer, ConditionalBenefit> conditionalBenefits;
        private final Map<DynamicFilterId, PlanNodeId> producers;

        @VisibleForTesting
        Classification(List<ScanPath> paths)
        {
            this.tiers = paths.stream()
                    .collect(toImmutableMap(path -> new ScanProducer(path.scan(), path.producer()), ScanPath::tier));
            this.conditionalBenefits = paths.stream()
                    .filter(path -> path.conditionalBenefit().isPresent())
                    .collect(toImmutableMap(path -> new ScanProducer(path.scan(), path.producer()), path -> path.conditionalBenefit().orElseThrow()));
            ImmutableMap.Builder<DynamicFilterId, PlanNodeId> producers = ImmutableMap.builder();
            for (ScanPath path : paths) {
                path.dynamicFilters().forEach(filterId -> producers.put(filterId, path.producer()));
            }
            this.producers = producers.buildKeepingLast();
        }

        /**
         * Returns the wait tier of the dynamic filter for the scan. A pair the plan walk did not see is a
         * {@link DynamicFilterWaitTier#BREAKER}, which keeps the wait the connector requests.
         */
        DynamicFilterWaitTier tier(PlanNodeId scan, DynamicFilterId dynamicFilterId)
        {
            PlanNodeId producer = producers.get(dynamicFilterId);
            if (producer == null) {
                return DynamicFilterWaitTier.BREAKER;
            }
            return tiers.getOrDefault(new ScanProducer(scan, producer), DynamicFilterWaitTier.BREAKER);
        }

        Collection<ConditionalBenefit> conditionalBenefits()
        {
            return conditionalBenefits.values();
        }

        /**
         * Returns what the coordinator needs to decide the tier of the dynamic filter for the scan, present when its tier is
         * {@link DynamicFilterWaitTier#CONDITIONAL_BREAKER}.
         */
        Optional<ConditionalBenefit> conditionalBenefit(PlanNodeId scan, DynamicFilterId dynamicFilterId)
        {
            PlanNodeId producer = producers.get(dynamicFilterId);
            if (producer == null) {
                return Optional.empty();
            }
            return Optional.ofNullable(conditionalBenefits.get(new ScanProducer(scan, producer)));
        }
    }

    /**
     * A gate of a {@link DynamicFilterWaitTier#CONDITIONAL_BREAKER} path, with the path from its scan to its producer.
     */
    private record Gate(ScanProducer path, DynamicFilterId dynamicFilter, GateEstimate estimate)
    {
        private Gate
        {
            requireNonNull(path, "path is null");
            requireNonNull(dynamicFilter, "dynamicFilter is null");
            requireNonNull(estimate, "estimate is null");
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

    /**
     * @param keptByColumn the fraction of probe rows that the filters of the waiting paths keep, for each scan column
     *         they filter, empty when no breaker path has a benefit
     */
    private record AdmittedPaths(List<ScanPath> paths, Map<Symbol, Double> keptByColumn)
    {
        private AdmittedPaths
        {
            paths = ImmutableList.copyOf(paths);
            keptByColumn = ImmutableMap.copyOf(keptByColumn);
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
