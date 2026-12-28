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
import io.trino.cost.StatsAndCosts;
import io.trino.server.DynamicFilterBenefitEstimator.Benefit;
import io.trino.server.DynamicFilterBenefitEstimator.BenefitParameters;
import io.trino.server.DynamicFilterBenefitEstimator.FilterEstimate;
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
import java.util.Set;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.server.DynamicFilterBenefitEstimator.buildSource;
import static io.trino.server.DynamicFilterBenefitEstimator.isUnion;
import static io.trino.server.DynamicFilterService.getDynamicFilterSymbolsProducedInPlanNode;
import static io.trino.sql.DynamicFilters.extractDynamicFilters;
import static io.trino.sql.DynamicFilters.extractSourceSymbols;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static java.util.Objects.requireNonNull;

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
        for (FilterNode consumer : consumers) {
            Map<PlanNode, Map<DynamicFilterId, List<DynamicFilters.Descriptor>>> filtersByProducer = new LinkedHashMap<>();
            List<DynamicFilters.Descriptor> descriptors = extractDynamicFilters(consumer.getPredicate()).dynamicConjuncts();
            extractSourceSymbols(descriptors).asMap().forEach((filterId, filterDescriptors) -> {
                PlanNode producer = producers.get(filterId);
                if (producer != null) {
                    filtersByProducer.computeIfAbsent(producer, _ -> new LinkedHashMap<>()).put(filterId, ImmutableList.copyOf(filterDescriptors));
                }
            });
            List<ScanPath> scanPaths = walk(consumer, filtersByProducer, parents, work, havingDetector, benefitEstimator, parameters);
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

    private record ScanProducer(PlanNodeId scan, PlanNodeId producer)
    {
        private ScanProducer
        {
            requireNonNull(scan, "scan is null");
            requireNonNull(producer, "producer is null");
        }
    }
}
