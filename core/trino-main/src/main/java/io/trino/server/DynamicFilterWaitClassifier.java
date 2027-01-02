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
import com.google.common.collect.ListMultimap;
import io.trino.cost.StatsAndCosts;
import io.trino.server.DynamicFilterBenefitEstimator.Benefit;
import io.trino.server.DynamicFilterBenefitEstimator.BenefitParameters;
import io.trino.server.DynamicFilterBenefitEstimator.ConditionalBenefit;
import io.trino.server.DynamicFilterBenefitEstimator.FilterEstimate;
import io.trino.server.DynamicFilterBenefitEstimator.GateEstimate;
import io.trino.server.DynamicFilterBenefitEstimator.OutputSymbols;
import io.trino.server.DynamicFilterBenefitEstimator.WorkEstimator;
import io.trino.split.DynamicFilterWaitTier;
import io.trino.sql.DynamicFilters;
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
import java.util.OptionalDouble;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableListMultimap.toImmutableListMultimap;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.server.DynamicFilterBenefitEstimator.buildSource;
import static io.trino.server.DynamicFilterBenefitEstimator.isUnion;
import static io.trino.server.DynamicFilterBenefitEstimator.stats;
import static io.trino.server.DynamicFilterService.getDynamicFilterSymbolsProducedInPlanNode;
import static io.trino.sql.DynamicFilters.extractDynamicFilters;
import static io.trino.sql.DynamicFilters.extractSourceSymbols;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static java.lang.Double.POSITIVE_INFINITY;
import static java.util.Comparator.comparingDouble;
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
 * <p>
 * The statistics of a build do not model the dynamic filters that reach it from outside, so a blocking path can look
 * useless only because a dynamic filter from elsewhere in the plan, a gate, will reduce its build. Such a path is
 * {@linkplain DynamicFilterWaitTier#CONDITIONAL conditional}: the coordinator judges it again once its gates
 * resolve, with the build scaled by the values they collected, as {@link ConditionalBenefit} describes. The
 * {@linkplain DynamicFilterWaitTier#CONNECTOR_BUDGET connector budget} paths of the gates' scans to the gates' producers
 * are {@linkplain DynamicFilterWaitTier#GATING gating}, so that the gates reduce the build before it runs.
 */
final class DynamicFilterWaitClassifier
{
    private DynamicFilterWaitClassifier() {}

    static Classification classify(PlanNode root, StatsAndCosts statsAndCosts, Set<DynamicFilterId> singleTaskDynamicFilters, BenefitParameters parameters)
    {
        return new Classification(analyze(root, statsAndCosts, singleTaskDynamicFilters, parameters), buildScans(root), parameters.minBenefit());
    }

    /**
     * The table scans in the build input of each join and semi join that produces dynamic filters.
     */
    private static Map<PlanNodeId, Set<PlanNodeId>> buildScans(PlanNode root)
    {
        return searchFrom(root)
                .where(node -> (node instanceof JoinNode || node instanceof SemiJoinNode) && !getDynamicFilterSymbolsProducedInPlanNode(node).isEmpty())
                .findAll().stream()
                .collect(toImmutableMap(PlanNode::getId, producer -> searchFrom(buildSource(producer))
                        .whereIsInstanceOfAny(TableScanNode.class)
                        .findAll().stream()
                        .map(PlanNode::getId)
                        .collect(toImmutableSet())));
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
        Map<PlanNode, Integer> sourceIndexes = new IdentityHashMap<>();
        List<FilterNode> consumers = new ArrayList<>();
        Deque<PlanNode> pending = new ArrayDeque<>();
        pending.push(root);
        while (!pending.isEmpty()) {
            PlanNode node = pending.pop();
            getDynamicFilterSymbolsProducedInPlanNode(node).keySet().forEach(filterId -> producers.put(filterId, node));
            if (node instanceof FilterNode filter && filter.getSource() instanceof TableScanNode) {
                consumers.add(filter);
            }
            List<PlanNode> sources = node.getSources();
            for (int index = 0; index < sources.size(); index++) {
                PlanNode source = sources.get(index);
                parents.put(source, node);
                sourceIndexes.put(source, index);
                pending.push(source);
            }
        }

        WorkEstimator work = new WorkEstimator(statsAndCosts);
        OutputSymbols outputSymbols = new OutputSymbols();
        BuildKeyHavingDetector havingDetector = new BuildKeyHavingDetector(statsAndCosts, outputSymbols);
        DynamicFilterBenefitEstimator benefitEstimator = new DynamicFilterBenefitEstimator(statsAndCosts, outputSymbols, singleTaskDynamicFilters, parameters, sourceIndexes);
        Map<ScanProducer, ScanPath> paths = new LinkedHashMap<>();
        Map<FilterNode, ConsumerFilters> consumerFilters = new LinkedHashMap<>();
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
            consumerFilters.put(consumer, new ConsumerFilters(filtersByProducer));
            List<ScanPath> scanPaths = walk(consumer, filtersByProducer, parents, work, havingDetector, benefitEstimator, parameters);
            AdmittedPaths admitted = admitBeneficialBlockingPaths(scanPaths, parameters);
            keptByScan.put(consumer.getSource().getId(), admitted.keptByColumn());
            for (ScanPath path : admitted.paths()) {
                ScanPath previous = paths.put(new ScanProducer(path.scan(), path.producer()), path);
                // a plan is a tree, so a scan reaches each producer by a single path
                checkState(previous == null, "Table scan %s reaches dynamic filter producer %s by several paths", path.scan(), path.producer());
            }
        }
        return admitGatedPaths(paths, consumerFilters, keptByScan, parents, work, statsAndCosts, parameters);
    }

    /**
     * Returns the paths of the scan with the beneficial blocking paths promoted to
     * {@link DynamicFilterWaitTier#BENEFICIAL}. The blocking paths are judged in ascending order of build
     * work, then of the fraction of probe rows their filters keep, so the scan waits for the cheapest build that
     * removes the rows of a scan column, and waits for a more expensive build of a filter on the same column only for
     * the rows the filters before it keep, as {@link Benefit#kept(Map)} estimates. The filters of the waiting
     * streaming paths count as judged before every blocking path.
     * <p>
     * Also returns the fraction of probe rows that the filters of the waiting paths keep, for each scan column they
     * filter, or none when no blocking path has a benefit.
     *
     * @param scanPaths the path from the scan to each producer, in which a blocking path with a benefit has tier
     *         {@link DynamicFilterWaitTier#CONNECTOR_BUDGET}
     */
    private static AdmittedPaths admitBeneficialBlockingPaths(List<ScanPath> scanPaths, BenefitParameters parameters)
    {
        if (scanPaths.stream().noneMatch(DynamicFilterWaitClassifier::isBlockingWithBenefit)) {
            return new AdmittedPaths(scanPaths, ImmutableMap.of());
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
        List<ScanPath> paths = scanPaths.stream()
                .map(path -> beneficial.contains(path.producer()) ? path.withTier(DynamicFilterWaitTier.BENEFICIAL) : path)
                .collect(toImmutableList());
        return new AdmittedPaths(paths, keptByColumn);
    }

    /**
     * Returns the paths with the gated blocking paths marked. A blocking path into the probe side of a join that
     * {@link #admitBeneficialBlockingPaths} left a {@link DynamicFilterWaitTier#CONNECTOR_BUDGET} is
     * {@link DynamicFilterWaitTier#CONDITIONAL} when
     * <ul>
     * <li>the build input of the join has a gate, a dynamic filter that a scan in the build input consumes with
     * equalities and feeds into the build input as {@link #streamingConsumer} describes, so that the filter scales the
     * build rows; whose producer lies outside the build input, as the statistics of the build include the joins inside it;
     * whose scan column has a known number of distinct values; and which may keep at most {@code 1 - minBenefit} of the
     * scan's rows, as when the statistics cannot estimate it,</li>
     * <li>every filter of the path compares the scan with equalities only and has known distinct values on both sides,
     * and the rows and work of the build are known, so the coordinator can judge it again with a smaller build,</li>
     * <li>and its probe work is known, positive and at least {@link BenefitParameters#gatedMinProbeWorkBytes()}.</li>
     * </ul>
     * A {@link DynamicFilterWaitTier#CONNECTOR_BUDGET} path from the scan of a gate to the producer of the gate is
     * {@link DynamicFilterWaitTier#GATING}, also when it is itself conditional, since the gate waiting until it
     * resolves is what reduces the build.
     *
     * @param keptByScan for each scan, the fraction of probe rows that the filters of its waiting paths keep, for each
     *         scan column they filter, as {@link #admitBeneficialBlockingPaths} returns it
     */
    private static List<ScanPath> admitGatedPaths(
            Map<ScanProducer, ScanPath> paths,
            Map<FilterNode, ConsumerFilters> consumerFilters,
            Map<PlanNodeId, Map<Symbol, Double>> keptByScan,
            Map<PlanNode, PlanNode> parents,
            WorkEstimator work,
            StatsAndCosts statsAndCosts,
            BenefitParameters parameters)
    {
        Map<ScanProducer, ConditionalBenefit> conditional = new HashMap<>();
        Set<ScanProducer> gating = new HashSet<>();
        // the gates of each producer, which the probe scans of the producer share
        Map<PlanNode, List<Gate>> producerGates = new IdentityHashMap<>();
        for (Map.Entry<FilterNode, ConsumerFilters> entry : consumerFilters.entrySet()) {
            PlanNodeId scan = entry.getKey().getSource().getId();
            for (Map.Entry<PlanNode, Map<DynamicFilterId, List<DynamicFilters.Descriptor>>> producerFilters : entry.getValue().byProducer().entrySet()) {
                PlanNode producer = producerFilters.getKey();
                ScanProducer pair = new ScanProducer(scan, producer.getId());
                ScanPath path = paths.get(pair);
                if (path.tier() != DynamicFilterWaitTier.CONNECTOR_BUDGET || !isBlockingWithBenefit(path)) {
                    continue;
                }
                Benefit benefit = path.benefit().orElseThrow();
                double buildRows = stats(statsAndCosts, buildSource(producer)).getOutputRowCount();
                if (!canJudgeAgain(benefit, producerFilters.getValue(), buildRows, parameters)) {
                    continue;
                }
                List<Gate> gates = producerGates.computeIfAbsent(producer, _ -> gates(producer, consumerFilters, paths, parents, parameters));
                if (gates.isEmpty()) {
                    continue;
                }
                Map<DynamicFilterId, GateEstimate> gateEstimates = new HashMap<>();
                for (Gate gate : gates) {
                    gateEstimates.put(gate.dynamicFilter(), gate.estimate());
                    gating.add(gate.path());
                }
                double gatedWork = gatedWork(buildSource(producer), parents, work);
                conditional.put(pair, new ConditionalBenefit(scan, producer.getId(), benefit, buildRows, gatedWork, keptByScan.get(scan), gateEstimates, parameters.minBenefit(), parameters.costRatio()));
            }
        }
        return paths.values().stream()
                .map(path -> {
                    ScanProducer pair = new ScanProducer(path.scan(), path.producer());
                    if (gating.contains(pair) && path.tier() == DynamicFilterWaitTier.CONNECTOR_BUDGET) {
                        return path.withTier(DynamicFilterWaitTier.GATING);
                    }
                    ConditionalBenefit conditionalBenefit = conditional.get(pair);
                    if (conditionalBenefit != null) {
                        return path.withConditionalBenefit(conditionalBenefit);
                    }
                    return path;
                })
                .collect(toImmutableList());
    }

    /**
     * Whether the coordinator can judge the path again with a smaller build: every filter of the path compares the scan
     * with equalities that do not match nulls and has known distinct values of its build and probe symbols, the rows and
     * work of the build are known, and the probe work is known, positive and at least
     * {@link BenefitParameters#gatedMinProbeWorkBytes()}, as {@link Benefit} judges no path with no probe work beneficial.
     */
    private static boolean canJudgeAgain(Benefit benefit, Map<DynamicFilterId, List<DynamicFilters.Descriptor>> filters, double buildRows, BenefitParameters parameters)
    {
        double probeWork = benefit.probeWork();
        if (!Double.isFinite(buildRows) || !Double.isFinite(benefit.buildWork()) || !Double.isFinite(probeWork) || probeWork <= 0 || probeWork < parameters.gatedMinProbeWorkBytes()) {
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
     * The gates of the build input of the producer, as {@link #admitGatedPaths} describes them.
     */
    private static List<Gate> gates(
            PlanNode producer,
            Map<FilterNode, ConsumerFilters> consumerFilters,
            Map<ScanProducer, ScanPath> paths,
            Map<PlanNode, PlanNode> parents,
            BenefitParameters parameters)
    {
        PlanNode build = buildSource(producer);
        Optional<FilterNode> consumer = streamingConsumer(build);
        if (consumer.isEmpty()) {
            return ImmutableList.of();
        }
        PlanNodeId scan = consumer.orElseThrow().getSource().getId();
        ImmutableList.Builder<Gate> gates = ImmutableList.builder();
        consumerFilters.get(consumer.orElseThrow()).byProducer().forEach((gateProducer, filters) -> {
            ScanPath gatePath = paths.get(new ScanProducer(scan, gateProducer.getId()));
            // a path with no benefit does not reach the probe input of its producer
            if (isWithin(gateProducer, build, parents) || gatePath.benefit().isEmpty()) {
                return;
            }
            Map<DynamicFilterId, FilterEstimate> estimates = gatePath.benefit().orElseThrow().filters().stream()
                    .collect(toImmutableMap(FilterEstimate::id, identity()));
            filters.forEach((filterId, descriptors) -> {
                if (!isEquality(descriptors)) {
                    return;
                }
                FilterEstimate estimate = requireNonNull(estimates.get(filterId), () -> "Missing estimate for dynamic filter " + filterId);
                // the gate scales the rows of the scan, and keeps the fewest on the column with the most distinct values
                Optional<GateEstimate> column = estimate.scanDistinctValues().entrySet().stream()
                        .map(entry -> new GateEstimate(entry.getKey(), entry.getValue()))
                        .filter(gate -> Double.isFinite(gate.probeDistinctValues()) && gate.probeDistinctValues() > 0)
                        .max(comparingDouble(GateEstimate::probeDistinctValues));
                if (column.isEmpty()) {
                    return;
                }
                double kept = estimate.kept(column.orElseThrow().probeDistinctValues());
                // a gate whose selectivity the statistics cannot estimate passes, as it may reduce the build
                if (!Double.isNaN(kept) && kept > 1 - parameters.minBenefit()) {
                    return;
                }
                gates.add(new Gate(new ScanProducer(gatePath.scan(), gatePath.producer()), filterId, column.orElseThrow()));
            });
        });
        return gates.build();
    }

    /**
     * The filter on the scan that feeds the build input through streaming operators only, so that a filter on the scan
     * scales the rows of the build input. The walk stops at a union, whose other branches the filter does not reduce, at
     * a right or full join, which outputs the build rows it does not match, and at an aggregation, which outputs a row
     * for each group, however few input rows the group keeps. Each of the other operators streams a single input, so
     * at most one scan feeds the build input this way.
     */
    private static Optional<FilterNode> streamingConsumer(PlanNode build)
    {
        PlanNode node = build;
        while (!(node instanceof FilterNode filter && filter.getSource() instanceof TableScanNode)) {
            if (isUnion(node) || node instanceof AggregationNode || (node instanceof JoinNode join && (join.getType() == RIGHT || join.getType() == FULL))) {
                return Optional.empty();
            }
            PlanNode parent = node;
            Optional<PlanNode> next = node.getSources().stream()
                    .filter(source -> isStreamingInput(parent, source))
                    .findFirst();
            if (next.isEmpty()) {
                return Optional.empty();
            }
            node = next.orElseThrow();
        }
        return Optional.of(filter);
    }

    /**
     * The work on the path from the scan of the gates of the build input, as {@link #streamingConsumer} finds it, up to
     * the build input. The gates scale the rows on the path, but not the builds of the joins on it.
     */
    private static double gatedWork(PlanNode build, Map<PlanNode, PlanNode> parents, WorkEstimator work)
    {
        PlanNode node = streamingConsumer(build).orElseThrow().getSource();
        double gatedWork = work.nodeWork(node);
        while (node != build) {
            node = parents.get(node);
            gatedWork += work.nodeWork(node);
        }
        return gatedWork;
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
            WorkEstimator work,
            BuildKeyHavingDetector havingDetector,
            DynamicFilterBenefitEstimator benefitEstimator,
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
                scanPaths.put(node, scanPath(consumer, node, filters, prefix, work, havingDetector, benefitEstimator, parameters));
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
            WorkEstimator work,
            BuildKeyHavingDetector havingDetector,
            DynamicFilterBenefitEstimator benefitEstimator,
            BenefitParameters parameters)
    {
        PlanNodeId scanId = consumer.getSource().getId();
        PlanNodeId producerId = producer.getId();
        if (!isProbeInput(producer, prefix.nodes().getLast())) {
            return new ScanPath(scanId, producerId, filters.keySet(), PathClass.BLOCKING, Optional.empty(), DynamicFilterWaitTier.CONNECTOR_BUDGET);
        }
        List<FilterEstimate> filterEstimates = benefitEstimator.filterEstimates(consumer, producer, filters, prefix.nodes());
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
     * @param conditionalBenefit what the coordinator needs to judge the path again, present for a
     *         {@link DynamicFilterWaitTier#CONDITIONAL} path
     */
    record ScanPath(
            PlanNodeId scan,
            PlanNodeId producer,
            Set<DynamicFilterId> dynamicFilters,
            PathClass pathClass,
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
            checkArgument(conditionalBenefit.isPresent() == (tier == DynamicFilterWaitTier.CONDITIONAL), "conditionalBenefit must be present exactly for a conditional path");
        }

        /**
         * A path whose tier the plan decides.
         */
        ScanPath(PlanNodeId scan, PlanNodeId producer, Set<DynamicFilterId> dynamicFilters, PathClass pathClass, Optional<Benefit> benefit, DynamicFilterWaitTier tier)
        {
            this(scan, producer, dynamicFilters, pathClass, benefit, tier, Optional.empty());
        }

        /**
         * The path with a tier the plan decides.
         */
        ScanPath withTier(DynamicFilterWaitTier tier)
        {
            return new ScanPath(scan, producer, dynamicFilters, pathClass, benefit, tier);
        }

        /**
         * The path as a {@link DynamicFilterWaitTier#CONDITIONAL} path, which the coordinator judges again with the benefit.
         */
        ScanPath withConditionalBenefit(ConditionalBenefit conditionalBenefit)
        {
            return new ScanPath(scan, producer, dynamicFilters, pathClass, benefit, DynamicFilterWaitTier.CONDITIONAL, Optional.of(conditionalBenefit));
        }
    }

    /**
     * The wait tier of each pair of a consuming table scan and a dynamic filter it consumes, and whether other dynamic
     * filters cut down the build that collects a dynamic filter.
     */
    static final class Classification
    {
        static final Classification EMPTY = new Classification(ImmutableList.of(), ImmutableMap.of(), BenefitParameters.MIN_BENEFIT);

        private final Map<ScanProducer, DynamicFilterWaitTier> tiers;
        private final Map<ScanProducer, ConditionalBenefit> conditionalBenefits;
        private final Map<DynamicFilterId, PlanNodeId> producers;
        private final Map<PlanNodeId, Set<PlanNodeId>> buildScans;
        // the paths of each scan that waits longer than its connector requests
        private final ListMultimap<PlanNodeId, ScanPath> waitingPaths;
        private final double minBenefit;

        /**
         * @param buildScans the table scans in the build input of each node that produces dynamic filters
         * @param minBenefit the smallest fraction of the rows that a selective filter removes
         */
        @VisibleForTesting
        Classification(List<ScanPath> paths, Map<PlanNodeId, Set<PlanNodeId>> buildScans, double minBenefit)
        {
            this.minBenefit = minBenefit;
            this.buildScans = ImmutableMap.copyOf(buildScans);
            this.waitingPaths = paths.stream()
                    .filter(path -> path.tier() != DynamicFilterWaitTier.CONNECTOR_BUDGET)
                    .collect(toImmutableListMultimap(ScanPath::scan, identity()));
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

        /**
         * Returns what the coordinator needs to decide the tier of each {@link DynamicFilterWaitTier#CONDITIONAL} path.
         */
        Map<ScanProducer, ConditionalBenefit> conditionalBenefits()
        {
            return conditionalBenefits;
        }

        /**
         * Returns the conditional path of the dynamic filter for the scan, present when its tier is
         * {@link DynamicFilterWaitTier#CONDITIONAL}.
         */
        Optional<ScanProducer> conditionalPath(PlanNodeId scan, DynamicFilterId dynamicFilterId)
        {
            PlanNodeId producer = producers.get(dynamicFilterId);
            if (producer == null) {
                return Optional.empty();
            }
            ScanProducer path = new ScanProducer(scan, producer);
            return conditionalBenefits.containsKey(path) ? Optional.of(path) : Optional.empty();
        }

        /**
         * Whether other dynamic filters currently cut down the build that collects the dynamic filter, so that the build is
         * likely to finish soon even though its scans had to wait first. True when the build has scans that wait for
         * dynamic filters, and each of them has one that turned out selective, or that is still pending and worth the wait:
         * the scan streams into the producer, or the build of the producer is cut down in turn. A pending filter that is
         * {@link DynamicFilterWaitTier#GATING}, or {@link DynamicFilterWaitTier#CONDITIONAL} and not decided yet, does not
         * count. Scans of the build that the plan gives no filter worth waiting for are not considered, but a scan whose
         * filters were all decided not beneficial still is, and is cut down only once one of them turned out selective.
         * <p>
         * The answer changes as the filters resolve. A filter that keeps most rows, was unblocked or abandoned, or
         * collected too many values cuts nothing down.
         *
         * @param collectedDistinctValues the distinct values a dynamic filter collected, NaN when unknown, and empty while
         *         the filter is pending
         * @param decidedTier the tier the coordinator decided for a {@link DynamicFilterWaitTier#CONDITIONAL} path, and
         *         empty until it decides
         */
        boolean isBuildCutDown(
                DynamicFilterId dynamicFilterId,
                Function<DynamicFilterId, OptionalDouble> collectedDistinctValues,
                Function<ScanProducer, Optional<DynamicFilterWaitTier>> decidedTier)
        {
            return isBuildCutDown(dynamicFilterId, collectedDistinctValues, decidedTier, new HashMap<>());
        }

        /**
         * @param cutDownBuilds whether the build of each producer visited so far is cut down, as several scans can wait for
         *         the same producer
         */
        private boolean isBuildCutDown(
                DynamicFilterId dynamicFilterId,
                Function<DynamicFilterId, OptionalDouble> collectedDistinctValues,
                Function<ScanProducer, Optional<DynamicFilterWaitTier>> decidedTier,
                Map<PlanNodeId, Boolean> cutDownBuilds)
        {
            PlanNodeId producer = producers.get(dynamicFilterId);
            if (producer == null) {
                return false;
            }
            Boolean visited = cutDownBuilds.get(producer);
            if (visited != null) {
                return visited;
            }
            List<List<ScanPath>> waitingScans = buildScans.getOrDefault(producer, ImmutableSet.of()).stream()
                    .map(waitingPaths::get)
                    .filter(paths -> !paths.isEmpty())
                    .collect(toImmutableList());
            boolean cutDown = !waitingScans.isEmpty() && waitingScans.stream()
                    .allMatch(paths -> paths.stream()
                            .anyMatch(path -> cutsDown(path, collectedDistinctValues, decidedTier, cutDownBuilds)));
            cutDownBuilds.put(producer, cutDown);
            return cutDown;
        }

        /**
         * Whether a filter of the path cuts down the scan. A pending filter of a beneficial path leads on to the build of
         * its producer. The recursion ends because it only moves forward through the plan, when the probe side of each join
         * is listed first, then the join, then its build side: a waiting scan is on the probe side of its producer, so the
         * producer comes after the scan, and the scans of the producer's build come after the producer.
         */
        private boolean cutsDown(
                ScanPath path,
                Function<DynamicFilterId, OptionalDouble> collectedDistinctValues,
                Function<ScanProducer, Optional<DynamicFilterWaitTier>> decidedTier,
                Map<PlanNodeId, Boolean> cutDownBuilds)
        {
            return path.benefit().orElseThrow().filters().stream().anyMatch(filter -> {
                OptionalDouble distinctValues = collectedDistinctValues.apply(filter.id());
                if (distinctValues.isEmpty()) {
                    DynamicFilterWaitTier tier = path.tier();
                    if (tier == DynamicFilterWaitTier.CONDITIONAL) {
                        tier = decidedTier.apply(new ScanProducer(path.scan(), path.producer())).orElse(tier);
                    }
                    return tier == DynamicFilterWaitTier.STREAMING ||
                            (tier == DynamicFilterWaitTier.BENEFICIAL && isBuildCutDown(filter.id(), collectedDistinctValues, decidedTier, cutDownBuilds));
                }
                FilterEstimate collected = new FilterEstimate(filter.id(), distinctValues.orElseThrow(), filter.probeDistinctValues(), filter.scanDistinctValues(), POSITIVE_INFINITY);
                // the fraction kept is NaN when either count is unknown
                return filter.scanDistinctValues().values().stream()
                        .anyMatch(columnDistinctValues -> 1 - collected.kept(columnDistinctValues) >= minBenefit);
            });
        }
    }

    /**
     * The dynamic filters a consuming table scan consumes, grouped by the node producing them.
     */
    private record ConsumerFilters(Map<PlanNode, Map<DynamicFilterId, List<DynamicFilters.Descriptor>>> byProducer)
    {
        private ConsumerFilters
        {
            requireNonNull(byProducer, "byProducer is null");
        }
    }

    /**
     * A gate of a {@link DynamicFilterWaitTier#CONDITIONAL} path, with the path from its scan to its producer.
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
     * @param keptByColumn the fraction of probe rows that the filters of the waiting paths keep, for each scan column
     *         they filter, empty when no blocking path has a benefit
     */
    private record AdmittedPaths(List<ScanPath> paths, Map<Symbol, Double> keptByColumn)
    {
        private AdmittedPaths
        {
            paths = ImmutableList.copyOf(paths);
            keptByColumn = ImmutableMap.copyOf(keptByColumn);
        }
    }

    /**
     * A consuming table scan and a node producing dynamic filters the scan consumes.
     */
    record ScanProducer(PlanNodeId scan, PlanNodeId producer)
    {
        ScanProducer
        {
            requireNonNull(scan, "scan is null");
            requireNonNull(producer, "producer is null");
        }
    }
}
