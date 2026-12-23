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
import io.trino.sql.DynamicFilters;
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
import java.util.Deque;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.sql.DynamicFilters.extractDynamicFilters;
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
 * so waiting for the filter costs only the time the filter takes to arrive.</li>
 * <li>Any other operator on the path makes it {@link PathClass#BREAKER}, including the build side of
 * another join, a final aggregation, a window, a sort and any operator this class does not know.
 * The scan could then run beside the build, and a long wait would serialize the query.</li>
 * </ul>
 */
final class DynamicFilterWaitClassifier
{
    private DynamicFilterWaitClassifier() {}

    static Classification classify(PlanNode root)
    {
        return new Classification(analyze(root));
    }

    /**
     * Returns one {@link ScanPath} for each pair of a consuming table scan and a node producing
     * dynamic filters the scan consumes.
     */
    @VisibleForTesting
    static List<ScanPath> analyze(PlanNode root)
    {
        requireNonNull(root, "root is null");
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

        Map<ScanProducer, ScanPath> paths = new LinkedHashMap<>();
        for (FilterNode consumer : consumers) {
            TableScanNode scan = (TableScanNode) consumer.getSource();
            Map<PlanNode, Set<DynamicFilterId>> filtersByProducer = new LinkedHashMap<>();
            for (DynamicFilters.Descriptor descriptor : extractDynamicFilters(consumer.getPredicate()).dynamicConjuncts()) {
                PlanNode producer = producers.get(descriptor.getId());
                if (producer != null) {
                    filtersByProducer.computeIfAbsent(producer, _ -> new LinkedHashSet<>()).add(descriptor.getId());
                }
            }
            filtersByProducer.forEach((producer, filterIds) -> {
                ScanPath previous = paths.put(new ScanProducer(scan.getId(), producer.getId()), walk(scan, producer, filterIds, parents));
                // a plan is a tree, so a scan reaches each producer by a single path
                checkState(previous == null, "Table scan %s reaches dynamic filter producer %s by several paths", scan.getId(), producer.getId());
            });
        }
        return ImmutableList.copyOf(paths.values());
    }

    private static ScanPath walk(TableScanNode scan, PlanNode producer, Set<DynamicFilterId> filterIds, Map<PlanNode, PlanNode> parents)
    {
        boolean streaming = true;
        PlanNode child = scan;
        PlanNode node = parents.get(scan);
        while (node != null && node != producer) {
            streaming &= isStreamingInput(node, child);
            child = node;
            node = parents.get(node);
        }
        // the producer is not above the scan when it is a dynamic filter source with task retries
        if (node == null || !isProbeInput(producer, child)) {
            streaming = false;
        }
        return new ScanPath(scan.getId(), producer.getId(), filterIds, streaming ? PathClass.STREAMING : PathClass.BREAKER);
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
     */
    record ScanPath(PlanNodeId scan, PlanNodeId producer, Set<DynamicFilterId> dynamicFilters, PathClass pathClass)
    {
        ScanPath
        {
            requireNonNull(scan, "scan is null");
            requireNonNull(producer, "producer is null");
            dynamicFilters = ImmutableSet.copyOf(dynamicFilters);
            requireNonNull(pathClass, "pathClass is null");
        }

        DynamicFilterWaitTier tier()
        {
            return switch (pathClass) {
                case STREAMING -> DynamicFilterWaitTier.STREAMING;
                case BREAKER -> DynamicFilterWaitTier.BREAKER;
            };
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
