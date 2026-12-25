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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.airlift.units.DataSize;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.spi.connector.ColumnHandle;
import io.trino.sql.DynamicFilters;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.optimizations.PlanNodeSearcher;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SimplePlanRewriter;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Maps.filterKeys;
import static com.google.common.collect.Maps.filterValues;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static com.google.common.collect.Sets.difference;
import static com.google.common.collect.Sets.intersection;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.sql.DynamicFilters.extractDynamicFilters;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.ExpressionExtractor.extractExpressions;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_BROADCAST_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static java.lang.Double.NaN;
import static java.lang.Double.isNaN;
import static java.util.Collections.disjoint;
import static java.util.Objects.requireNonNull;

/**
 * Finds fragment subtrees that compute the same result, typically copies of an inlined
 * common table expression, and keeps a single copy whose output is read by all consumers.
 * <p>
 * Two fragment subtrees are equivalent when they are structurally identical modulo symbol names,
 * plan node ids and dynamic filter ids, are deterministic, and produce the same output partitioning. A subtree with a
 * scan that replaced a table function is equivalent to no other.
 * <p>
 * A dynamic filter that a shared subtree consumes but a join outside of it produces belongs to one consumer. The
 * kept copy has only the filters that all copies consume in the same place, and each copy loses its others. That
 * does not change the result, because the join that produces a filter drops the extra rows, but it costs time and
 * memory. So each fragment is compared with the copies kept so far, by the filters that both still have after
 * earlier fragments were shared. The two are not shared when
 * <ul>
 * <li>both lose a filter that prunes a large scan. If only one does, the other reads the same rows anyway.
 * <li>one loses a filter on a large scan, and it or a copy that it has replaced is read on the build side of a join
 * below the one that produces the filter. The extra rows would get into the hash table of that join and weaken its
 * dynamic filters.
 * </ul>
 * A scan of unknown size counts as large. A filter on a small scan counts only in the first rule, and only below the
 * build side of a join with dynamic filters, because these then prune a larger scan less. An aggregation above a copy
 * that lost a filter can hold more groups.
 */
public final class CommonFragmentDeduplicator
{
    // the default limit for output that is buffered in memory until its slowest consumer reads it
    private static final DataSize DEFAULT_MAX_IN_MEMORY_OUTPUT_SIZE = DataSize.of(256, MEGABYTE);
    // a scan is small if it is this many times smaller than the largest scan of a shared subtree
    private static final double SMALL_SCAN_RATIO = 10;

    private final Map<PlanFragmentId, SubPlan> subPlans = new HashMap<>();
    private final Map<PlanFragmentId, PlanFragmentId> parents = new HashMap<>();
    private final Map<PlanFragmentId, Set<DynamicFilterId>> producedDynamicFilters = new HashMap<>();
    // fragments that write a table
    private final Set<PlanFragmentId> tableWriters = new HashSet<>();
    // fragment -> hash of everything equivalent subtrees have in common, see fingerprint
    private final Map<PlanFragmentId, Integer> fingerprints = new HashMap<>();
    private final Map<PlanFragmentId, Double> maxScanRowsByFragment = new HashMap<>();

    // duplicate fragment -> kept fragment
    private final Map<PlanFragmentId, PlanFragmentId> replacements = new HashMap<>();
    // kept fragment -> dynamic filters produced outside of it that every copy consumes in the same place
    private final Map<PlanFragmentId, Set<DynamicFilterId>> commonDynamicFilters = new HashMap<>();
    // fragment that is shared, or below a shared one -> dynamic filters that it may still consume
    private final Map<PlanFragmentId, Set<DynamicFilterId>> allowedDynamicFilters = new HashMap<>();

    // A shared output may be buffered until its slowest consumer reads it, e.g. when the consumers are the build and probe side of one join.
    // Without a limit, an output of unknown size is shared too.
    private final Optional<DataSize> maxOutputSize;

    private CommonFragmentDeduplicator(Optional<DataSize> maxOutputSize)
    {
        this.maxOutputSize = requireNonNull(maxOutputSize, "maxOutputSize is null");
    }

    /**
     * @param maxOutputSize the configured limit for the estimated size of a shared output
     * @param outputCanSpill whether shared output spills, so that it needs no limit unless one is configured
     */
    public static SubPlan deduplicate(SubPlan root, Optional<DataSize> maxOutputSize, boolean outputCanSpill)
    {
        if (maxOutputSize.isEmpty() && !outputCanSpill) {
            maxOutputSize = Optional.of(DEFAULT_MAX_IN_MEMORY_OUTPUT_SIZE);
        }
        return new CommonFragmentDeduplicator(maxOutputSize).process(root);
    }

    private SubPlan process(SubPlan root)
    {
        index(root, Optional.empty());

        // only fragments with the same fingerprint can be equivalent, so a fragment is compared with these only
        Map<Integer, List<SubPlan>> candidates = new HashMap<>();
        Queue<SubPlan> queue = new ArrayDeque<>();
        queue.add(root);
        while (!queue.isEmpty()) {
            SubPlan current = queue.remove();
            PlanFragmentId currentId = current.getFragment().getId();
            boolean eligible = isEligible(current);
            Optional<SubPlan> equivalent = Optional.empty();
            if (eligible) {
                Set<PlanFragmentId> siblings = fragmentsInSameRemoteSource(currentId);
                for (SubPlan candidate : candidates.getOrDefault(fingerprint(currentId), ImmutableList.of())) {
                    // a remote source cannot read the same fragment twice
                    if (siblings.contains(candidate.getFragment().getId()) || !isCompatible(current, candidate)) {
                        continue;
                    }
                    Matcher matcher = new Matcher(candidate, current);
                    if (matcher.matches()) {
                        equivalent = Optional.of(candidate);
                        commonDynamicFilters.merge(
                                candidate.getFragment().getId(),
                                matcher.getCommonExternalDynamicFilters(),
                                (existing, added) -> ImmutableSet.copyOf(intersection(existing, added)));
                        break;
                    }
                }
            }
            if (equivalent.isPresent()) {
                PlanFragmentId keptId = equivalent.get().getFragment().getId();
                replacements.put(currentId, keptId);
                restrictDynamicFilters(keptId);
                continue;
            }
            if (eligible) {
                candidates.computeIfAbsent(fingerprint(currentId), _ -> new ArrayList<>()).add(current);
            }
            queue.addAll(current.getChildren());
        }

        if (replacements.isEmpty()) {
            return root;
        }

        // Each match has already restricted the fragment that it shared, and those below it. A filter that only some
        // consumers want gives wrong results, so restrict them again now that all replacements are known.
        for (PlanFragmentId sharedId : commonDynamicFilters.keySet()) {
            restrictDynamicFilters(sharedId);
        }

        // dynamic filters that are still read by a fragment, the joins do not have to collect the others
        Set<DynamicFilterId> consumedDynamicFilters = new HashSet<>();
        for (PlanFragmentId id : withFragmentsBelow(root.getFragment().getId())) {
            Set<DynamicFilterId> consumed = collectConsumedDynamicFilters(subPlans.get(id).getFragment().getRoot());
            Set<DynamicFilterId> allowed = allowedDynamicFilters.get(id);
            consumedDynamicFilters.addAll(allowed == null ? consumed : intersection(consumed, allowed));
        }

        return rebuild(root, consumedDynamicFilters, new HashMap<>());
    }

    private void index(SubPlan subPlan, Optional<PlanFragmentId> parent)
    {
        PlanFragmentId id = subPlan.getFragment().getId();
        subPlans.put(id, subPlan);
        parent.ifPresent(parentId -> parents.put(id, parentId));
        if (PlanNodeSearcher.searchFrom(subPlan.getFragment().getRoot()).whereIsInstanceOfAny(TableWriterNode.class).matches()) {
            tableWriters.add(id);
        }
        Set<DynamicFilterId> produced = new HashSet<>(collectProducedDynamicFilters(subPlan.getFragment().getRoot()));
        for (SubPlan child : subPlan.getChildren()) {
            index(child, Optional.of(id));
            produced.addAll(producedDynamicFilters.get(child.getFragment().getId()));
        }
        producedDynamicFilters.put(id, ImmutableSet.copyOf(produced));
    }

    /**
     * A hash that is equal for fragment subtrees that the {@link Matcher} may find equivalent. It covers the shape of
     * the whole subtree (node types and sizes, partitioning, remote sources in order) and ignores symbol names, ids,
     * filter nodes and expressions. Comparing fragments is expensive on plans with hundreds of fragments, e.g. expanded
     * recursive queries, where most pairs differ in the number of levels below them.
     */
    private int fingerprint(PlanFragmentId id)
    {
        Integer cached = fingerprints.get(id);
        if (cached != null) {
            return cached;
        }
        SubPlan subPlan = subPlans.get(id);
        PlanFragment fragment = subPlan.getFragment();
        PartitioningScheme output = fragment.getOutputPartitioningScheme();
        int hash = Objects.hash(
                fragment.getPartitioning(),
                fragment.getPartitionCount(),
                fragment.getOutputSkewedBucketCount(),
                fragment.getPartitionedSources().size(),
                subPlan.getChildren().size(),
                output.getPartitioning().getHandle(),
                output.getOutputLayout().size());
        hash = 31 * hash + nodeFingerprint(fragment.getRoot());
        fingerprints.put(id, hash);
        return hash;
    }

    private int nodeFingerprint(PlanNode node)
    {
        // filters are ignored, as the matcher ignores filters made only of dynamic filters from outside of a subtree
        while (node instanceof FilterNode filter) {
            node = filter.getSource();
        }
        int hash = node.getClass().getSimpleName().hashCode();
        hash = 31 * hash + switch (node) {
            case TableScanNode scan -> Objects.hash(scan.getTable().catalogHandle(), scan.getOutputSymbols().size());
            case JoinNode join -> Objects.hash(join.getType(), join.getDistributionType(), join.getCriteria().size(), join.getDynamicFilters().size());
            case SemiJoinNode semiJoin -> Objects.hash(semiJoin.getDistributionType());
            case AggregationNode aggregation -> Objects.hash(aggregation.getStep(), aggregation.getGroupingSetCount(), aggregation.getGroupingKeys().size(), aggregation.getAggregations().size());
            case ProjectNode project -> project.getAssignments().size();
            case ExchangeNode exchange -> Objects.hash(exchange.getScope(), exchange.getType());
            case WindowNode window -> window.getWindowFunctions().size();
            case ValuesNode values -> values.getRowCount();
            case RemoteSourceNode remoteSource -> {
                int sourcesHash = Objects.hash(remoteSource.getExchangeType(), remoteSource.getRetryPolicy());
                for (PlanFragmentId sourceId : remoteSource.getSourceFragmentIds()) {
                    sourcesHash = 31 * sourcesHash + fingerprint(sourceId);
                }
                yield sourcesHash;
            }
            default -> 0;
        };
        for (PlanNode source : node.getSources()) {
            hash = 31 * hash + nodeFingerprint(source);
        }
        return hash;
    }

    private double maxScanRows(PlanFragmentId id)
    {
        return maxScanRowsByFragment.computeIfAbsent(id, _ -> computeMaxScanRows(subPlans.get(id)));
    }

    private static double computeMaxScanRows(SubPlan subPlan)
    {
        double max = 0;
        for (PlanFragment fragment : subPlan.getAllFragments()) {
            for (PlanNode node : PlanNodeSearcher.searchFrom(fragment.getRoot()).whereIsInstanceOfAny(TableScanNode.class).findAll()) {
                double rows = estimatedRows(fragment, node);
                if (isNaN(rows)) {
                    return NaN;
                }
                max = Math.max(max, rows);
            }
        }
        return max;
    }

    private static double estimatedRows(PlanFragment fragment, PlanNode node)
    {
        PlanNodeStatsEstimate estimate = fragment.getStatsAndCosts().getStats().get(node.getId());
        if (estimate == null) {
            return NaN;
        }
        return estimate.getOutputRowCount();
    }

    private static Set<DynamicFilterId> collectProducedDynamicFilters(PlanNode root)
    {
        ImmutableSet.Builder<DynamicFilterId> result = ImmutableSet.builder();
        for (PlanNode node : PlanNodeSearcher.searchFrom(root).findAll()) {
            if (node instanceof JoinNode join) {
                result.addAll(join.getDynamicFilters().keySet());
            }
            else if (node instanceof SemiJoinNode semiJoin) {
                semiJoin.getDynamicFilterId().ifPresent(result::add);
            }
        }
        return result.build();
    }

    private static Set<DynamicFilterId> collectConsumedDynamicFilters(PlanNode root)
    {
        return extractExpressions(root).stream()
                .flatMap(expression -> extractDynamicFilters(expression).dynamicConjuncts().stream())
                .map(DynamicFilters.Descriptor::getId)
                .collect(toImmutableSet());
    }

    private boolean isEligible(SubPlan subPlan)
    {
        PlanFragment fragment = subPlan.getFragment();
        PlanFragmentId parentId = parents.get(fragment.getId());
        if (parentId == null) {
            return false;
        }
        PartitioningHandle outputHandle = fragment.getOutputPartitioningScheme().getPartitioning().getHandle();
        if (!outputHandle.equals(FIXED_HASH_DISTRIBUTION) && !outputHandle.equals(FIXED_BROADCAST_DISTRIBUTION) && !outputHandle.equals(SINGLE_DISTRIBUTION)) {
            return false;
        }
        if (fragment.getOutputPartitioningScheme().isReplicateNullsAndAny()) {
            return false;
        }
        PlanFragment parent = subPlans.get(parentId).getFragment();
        if (parent.getPartitioning().isCoordinatorOnly()) {
            return false;
        }
        RemoteSourceNode remoteSource = consumingRemoteSource(parent, fragment.getId());
        if (remoteSource.getOrderingScheme().isPresent()) {
            return false;
        }
        return maxOutputSize.isEmpty() || isOutputWithin(fragment, maxOutputSize.get());
    }

    /**
     * Returns false if the size is unknown.
     */
    private static boolean isOutputWithin(PlanFragment fragment, DataSize maxSize)
    {
        PlanNodeStatsEstimate estimate = fragment.getStatsAndCosts().getStats().get(fragment.getRoot().getId());
        // the estimated size of an output without columns is zero even if its row count is unknown
        if (estimate == null || estimate.isOutputRowCountUnknown()) {
            return false;
        }
        double outputSize = estimate.getOutputSizeInBytes(fragment.getRoot().getOutputSymbols());
        return !isNaN(outputSize) && outputSize <= maxSize.toBytes();
    }

    /**
     * Returns the fragments that the consumer of this fragment reads with the same remote source, after the duplicates were replaced.
     */
    private Set<PlanFragmentId> fragmentsInSameRemoteSource(PlanFragmentId id)
    {
        PlanFragment parent = subPlans.get(parents.get(id)).getFragment();
        return consumingRemoteSource(parent, id).getSourceFragmentIds().stream()
                .map(fragmentId -> replacements.getOrDefault(fragmentId, fragmentId))
                .collect(toImmutableSet());
    }

    private boolean isCompatible(SubPlan subPlan, SubPlan candidate)
    {
        PlanFragment parent = subPlans.get(parents.get(subPlan.getFragment().getId())).getFragment();
        // the consumers of copies that the candidate has already replaced agree with this one
        PlanFragment consumer = subPlans.get(parents.get(candidate.getFragment().getId())).getFragment();
        // consumers must agree on how the shared output is partitioned
        if (!consumer.getPartitioning().equals(parent.getPartitioning()) || !consumer.getPartitionCount().equals(parent.getPartitionCount())) {
            return false;
        }
        // without a partition count, the scheduler limits a fragment that writes a table by another setting than other fragments
        return parent.getPartitionCount().isPresent() || tableWriters.contains(consumer.getId()) == tableWriters.contains(parent.getId());
    }

    /**
     * Whether all consumers read the fragment on the probe side of joins, up to the joins that produce the dynamic filters it loses.
     */
    private boolean isReadOnProbeSide(PlanFragmentId id, Set<DynamicFilterId> lost)
    {
        // joins in this subtree that produce a lost filter have already dropped its extra rows
        Set<DynamicFilterId> remaining = ImmutableSet.copyOf(difference(lost, producedDynamicFilters.get(id)));
        if (remaining.isEmpty()) {
            return true;
        }
        // the consumers of the copies that this fragment has already replaced get the extra rows too
        return Stream.concat(Stream.of(id), filterValues(replacements, id::equals).keySet().stream())
                .allMatch(copy -> {
                    PlanFragmentId parentId = parents.get(copy);
                    PlanFragment parent = subPlans.get(parentId).getFragment();
                    return isOnProbeSide(parent.getRoot(), consumingRemoteSource(parent, copy).getId(), remaining) && isReadOnProbeSide(parentId, remaining);
                });
    }

    private static boolean isOnProbeSide(PlanNode node, PlanNodeId target, Set<DynamicFilterId> lost)
    {
        if (node.getId().equals(target)) {
            return true;
        }
        List<PlanNode> sources = node.getSources();
        for (PlanNode source : sources) {
            if (!PlanNodeSearcher.searchFrom(source).where(child -> child.getId().equals(target)).matches()) {
                continue;
            }
            boolean probe = switch (node) {
                case JoinNode join -> source == join.getLeft();
                case SemiJoinNode semiJoin -> source == semiJoin.getSource();
                default -> sources.size() == 1 || node instanceof ExchangeNode;
            };
            // on a build side, the extra rows are gone if the joins below it produce all of the lost filters
            return (probe || collectProducedDynamicFilters(source).containsAll(lost)) && isOnProbeSide(source, target, lost);
        }
        return false;
    }

    private static RemoteSourceNode consumingRemoteSource(PlanFragment parent, PlanFragmentId childId)
    {
        return parent.getRemoteSourceNodes().stream()
                .filter(node -> node.getSourceFragmentIds().contains(childId))
                .collect(onlyElement());
    }

    /**
     * Allows a shared fragment, and all fragments below it, only the dynamic filters that hold for all of its consumers.
     */
    private void restrictDynamicFilters(PlanFragmentId sharedId)
    {
        Set<PlanFragmentId> subtree = withFragmentsBelow(sharedId);
        ImmutableSet.Builder<DynamicFilterId> builder = ImmutableSet.builder();
        builder.addAll(commonDynamicFilters.get(sharedId));
        subtree.forEach(id -> builder.addAll(producedDynamicFilters.get(id)));
        Set<DynamicFilterId> allowedInSubtree = builder.build();
        subtree.forEach(id -> allowedDynamicFilters.merge(id, allowedInSubtree, (existing, added) -> ImmutableSet.copyOf(intersection(existing, added))));
    }

    /**
     * Returns the fragment and all fragments that it reads directly or indirectly, after the duplicates were replaced.
     * A fragment below it can be a shared copy that was kept in another subtree.
     */
    private Set<PlanFragmentId> withFragmentsBelow(PlanFragmentId root)
    {
        Set<PlanFragmentId> result = new LinkedHashSet<>();
        Queue<PlanFragmentId> queue = new ArrayDeque<>();
        queue.add(root);
        while (!queue.isEmpty()) {
            PlanFragmentId id = queue.remove();
            if (result.add(id)) {
                subPlans.get(id).getChildren().stream()
                        .map(child -> child.getFragment().getId())
                        .map(childId -> replacements.getOrDefault(childId, childId))
                        .forEach(queue::add);
            }
        }
        return result;
    }

    private SubPlan rebuild(SubPlan subPlan, Set<DynamicFilterId> consumedDynamicFilters, Map<PlanFragmentId, SubPlan> rebuilt)
    {
        PlanFragmentId id = subPlan.getFragment().getId();
        SubPlan existing = rebuilt.get(id);
        if (existing != null) {
            return existing;
        }

        Map<PlanFragmentId, SubPlan> children = new LinkedHashMap<>();
        for (SubPlan child : subPlan.getChildren()) {
            PlanFragmentId childId = replacements.getOrDefault(child.getFragment().getId(), child.getFragment().getId());
            children.computeIfAbsent(childId, _ -> rebuild(subPlans.get(childId), consumedDynamicFilters, rebuilt));
        }

        PlanFragment fragment = subPlan.getFragment();
        PlanNode root = SimplePlanRewriter.rewriteWith(new Rewriter(Optional.ofNullable(allowedDynamicFilters.get(id)), consumedDynamicFilters), fragment.getRoot());
        if (root != fragment.getRoot()) {
            fragment = new PlanFragment(
                    fragment.getId(),
                    root,
                    fragment.getSymbols(),
                    fragment.getPartitioning(),
                    fragment.getPartitionCount(),
                    fragment.getPartitionedSources(),
                    fragment.getOutputPartitioningScheme(),
                    fragment.getOutputSkewedBucketCount(),
                    fragment.getStatsAndCosts(),
                    fragment.getActiveCatalogs(),
                    fragment.getLanguageFunctions());
        }
        SubPlan result = new SubPlan(fragment, ImmutableList.copyOf(children.values()));
        rebuilt.put(id, result);
        return result;
    }

    private class Rewriter
            extends SimplePlanRewriter<Void>
    {
        private final Optional<Set<DynamicFilterId>> allowedDynamicFilters;
        private final Set<DynamicFilterId> consumedDynamicFilters;

        private Rewriter(Optional<Set<DynamicFilterId>> allowedDynamicFilters, Set<DynamicFilterId> consumedDynamicFilters)
        {
            this.allowedDynamicFilters = requireNonNull(allowedDynamicFilters, "allowedDynamicFilters is null");
            this.consumedDynamicFilters = requireNonNull(consumedDynamicFilters, "consumedDynamicFilters is null");
        }

        @Override
        public PlanNode visitRemoteSource(RemoteSourceNode node, RewriteContext<Void> context)
        {
            List<PlanFragmentId> sourceFragmentIds = node.getSourceFragmentIds().stream()
                    .map(id -> replacements.getOrDefault(id, id))
                    .collect(toImmutableList());
            if (sourceFragmentIds.equals(node.getSourceFragmentIds())) {
                return node;
            }
            return new RemoteSourceNode(node.getId(), sourceFragmentIds, node.getOutputSymbols(), node.getOrderingScheme(), node.getExchangeType(), node.getRetryPolicy());
        }

        @Override
        public PlanNode visitFilter(FilterNode node, RewriteContext<Void> context)
        {
            PlanNode source = context.rewrite(node.getSource());
            if (allowedDynamicFilters.isEmpty()) {
                return replaceSource(node, source);
            }
            List<Expression> conjuncts = extractConjuncts(node.getPredicate());
            List<Expression> retained = conjuncts.stream()
                    .filter(conjunct -> DynamicFilters.getDescriptor(conjunct)
                            .map(descriptor -> allowedDynamicFilters.get().contains(descriptor.getId()))
                            .orElse(true))
                    .collect(toImmutableList());
            if (retained.size() == conjuncts.size()) {
                return replaceSource(node, source);
            }
            if (retained.isEmpty()) {
                return source;
            }
            return new FilterNode(node.getId(), source, combineConjuncts(retained));
        }

        @Override
        public PlanNode visitJoin(JoinNode node, RewriteContext<Void> context)
        {
            JoinNode join = (JoinNode) context.defaultRewrite(node);
            if (consumedDynamicFilters.containsAll(join.getDynamicFilters().keySet())) {
                return join;
            }
            return new JoinNode(
                    join.getId(),
                    join.getType(),
                    join.getLeft(),
                    join.getRight(),
                    join.getCriteria(),
                    join.getLeftOutputSymbols(),
                    join.getRightOutputSymbols(),
                    join.isMaySkipOutputDuplicates(),
                    join.getFilter(),
                    join.getDistributionType(),
                    join.isSpillable(),
                    filterKeys(join.getDynamicFilters(), consumedDynamicFilters::contains),
                    join.getReorderJoinStatsAndCost());
        }

        @Override
        public PlanNode visitSemiJoin(SemiJoinNode node, RewriteContext<Void> context)
        {
            SemiJoinNode semiJoin = (SemiJoinNode) context.defaultRewrite(node);
            if (semiJoin.getDynamicFilterId().isEmpty() || consumedDynamicFilters.contains(semiJoin.getDynamicFilterId().get())) {
                return semiJoin;
            }
            return semiJoin.withoutDynamicFilter();
        }

        private static PlanNode replaceSource(FilterNode node, PlanNode source)
        {
            if (source == node.getSource()) {
                return node;
            }
            return new FilterNode(node.getId(), source, node.getPredicate());
        }
    }

    /**
     * Checks whether two fragment subtrees compute the same output.
     */
    private class Matcher
    {
        private final SubPlan left;
        private final SubPlan right;
        private final Set<DynamicFilterId> leftProduced;
        private final Set<DynamicFilterId> rightProduced;
        private final Map<DynamicFilterId, DynamicFilterId> producerPairs = new HashMap<>();
        private final Map<DynamicFilterId, DynamicFilterId> consumerPairs = new HashMap<>();
        private final Map<PlanNodeId, PlanNodeId> nodePairs = new HashMap<>();
        private final Set<DynamicFilterId> commonExternal = new HashSet<>();
        private final Set<DynamicFilterId> unmatchedLeftExternal = new HashSet<>();
        // dynamic filters that each copy loses on scans that are not small
        private final Set<DynamicFilterId> leftLost = new HashSet<>();
        private final Set<DynamicFilterId> rightLost = new HashSet<>();
        // whether each copy loses a filter that prunes a scan that is not small, directly or through a join with a small one
        private boolean leftLosesPruning;
        private boolean rightLosesPruning;
        private PlanFragment currentLeftFragment;
        private PlanFragment currentRightFragment;
        // whether the current nodes are on the build side of a join that produces dynamic filters
        private boolean belowFilterBuild;

        private Matcher(SubPlan left, SubPlan right)
        {
            this.left = left;
            this.right = right;
            this.leftProduced = producedDynamicFilters.get(left.getFragment().getId());
            this.rightProduced = producedDynamicFilters.get(right.getFragment().getId());
        }

        Set<DynamicFilterId> getCommonExternalDynamicFilters()
        {
            return ImmutableSet.copyOf(commonExternal);
        }

        boolean matches()
        {
            if (!matchSubPlans(left, right)) {
                return false;
            }
            // The rewriter retains filters by ID. Keeping a partially matched ID would also keep its
            // unmatched left predicates; dropping it could remove a matched filter on a large scan.
            if (!disjoint(commonExternal, unmatchedLeftExternal)) {
                return false;
            }
            if (leftLosesPruning && rightLosesPruning) {
                return false;
            }
            if (!isReadOnProbeSide(left.getFragment().getId(), leftLost) || !isReadOnProbeSide(right.getFragment().getId(), rightLost)) {
                return false;
            }
            for (Map.Entry<DynamicFilterId, DynamicFilterId> entry : consumerPairs.entrySet()) {
                if (!entry.getValue().equals(producerPairs.get(entry.getKey()))) {
                    return false;
                }
            }
            return true;
        }

        private boolean matchSubPlans(SubPlan left, SubPlan right)
        {
            PlanFragment leftFragment = left.getFragment();
            PlanFragment rightFragment = right.getFragment();
            if (!leftFragment.getPartitioning().equals(rightFragment.getPartitioning()) ||
                    !leftFragment.getPartitionCount().equals(rightFragment.getPartitionCount()) ||
                    !leftFragment.getOutputSkewedBucketCount().equals(rightFragment.getOutputSkewedBucketCount()) ||
                    left.getChildren().size() != right.getChildren().size()) {
                return false;
            }

            SymbolMapping mapping = new SymbolMapping();
            PlanFragment leftParentFragment = currentLeftFragment;
            PlanFragment rightParentFragment = currentRightFragment;
            currentLeftFragment = leftFragment;
            currentRightFragment = rightFragment;
            boolean matches = matchNodes(leftFragment.getRoot(), rightFragment.getRoot(), mapping);
            currentLeftFragment = leftParentFragment;
            currentRightFragment = rightParentFragment;
            if (!matches) {
                return false;
            }

            List<PlanNodeId> mappedSources = leftFragment.getPartitionedSources().stream()
                    .map(nodePairs::get)
                    .collect(toImmutableList());
            if (!mappedSources.equals(rightFragment.getPartitionedSources())) {
                return false;
            }

            return matchPartitioningSchemes(leftFragment.getOutputPartitioningScheme(), rightFragment.getOutputPartitioningScheme(), mapping) &&
                    !mapping.hasUnmappedSymbols();
        }

        private boolean matchPartitioningSchemes(PartitioningScheme left, PartitioningScheme right, SymbolMapping mapping)
        {
            return mapping.map(left.getOutputLayout()).equals(right.getOutputLayout()) &&
                    left.getPartitioning().translate(mapping::map).equals(right.getPartitioning()) &&
                    left.isReplicateNullsAndAny() == right.isReplicateNullsAndAny() &&
                    left.getBucketCount().equals(right.getBucketCount()) &&
                    left.getPartitionCount().equals(right.getPartitionCount()) &&
                    left.getBucketToPartition().isPresent() == right.getBucketToPartition().isPresent() &&
                    (left.getBucketToPartition().isEmpty() || Arrays.equals(left.getBucketToPartition().get(), right.getBucketToPartition().get()));
        }

        private boolean matchNodes(PlanNode left, PlanNode right, SymbolMapping mapping)
        {
            // filters on dynamic filters produced outside the subtree are removed from the kept copy,
            // unless every copy consumes the same dynamic filter in the same place
            List<FilterNode> leftFilters = new ArrayList<>();
            List<FilterNode> rightFilters = new ArrayList<>();
            left = skipExternalDynamicFilters(left, leftProduced, leftFilters);
            right = skipExternalDynamicFilters(right, rightProduced, rightFilters);
            if (left instanceof FilterNode filter) {
                leftFilters.add(filter);
            }
            if (right instanceof FilterNode filter) {
                rightFilters.add(filter);
            }
            if (!matchNodesWithoutExternalDynamicFilters(left, right, mapping)) {
                return false;
            }
            collectExternalDynamicFilters(leftFilters, rightFilters, left, mapping);
            return true;
        }

        private boolean matchNodesWithoutExternalDynamicFilters(PlanNode left, PlanNode right, SymbolMapping mapping)
        {
            if (left.getClass() != right.getClass() || left.getSources().size() != right.getSources().size()) {
                return false;
            }
            boolean parentBelowFilterBuild = belowFilterBuild;
            for (int i = 0; i < left.getSources().size(); i++) {
                belowFilterBuild = parentBelowFilterBuild || (i == 1 && producesDynamicFilters(left));
                if (!matchNodes(left.getSources().get(i), right.getSources().get(i), mapping)) {
                    return false;
                }
            }
            belowFilterBuild = parentBelowFilterBuild;
            nodePairs.put(left.getId(), right.getId());

            return switch (left) {
                case TableScanNode node -> matchTableScan(node, (TableScanNode) right, mapping);
                case FilterNode node -> matchFilter(node, (FilterNode) right, mapping);
                case ProjectNode node -> matchProject(node, (ProjectNode) right, mapping);
                case JoinNode node -> matchJoin(node, (JoinNode) right, mapping);
                case SemiJoinNode node -> matchSemiJoin(node, (SemiJoinNode) right, mapping);
                case AggregationNode node -> matchAggregation(node, (AggregationNode) right, mapping);
                case ExchangeNode node -> matchExchange(node, (ExchangeNode) right, mapping);
                case RemoteSourceNode node -> matchRemoteSource(node, (RemoteSourceNode) right, mapping);
                case WindowNode node -> matchWindow(node, (WindowNode) right, mapping);
                case TopNRankingNode node -> matchTopNRanking(node, (TopNRankingNode) right, mapping);
                case RowNumberNode node -> matchRowNumber(node, (RowNumberNode) right, mapping);
                case TopNNode node -> node.getCount() == ((TopNNode) right).getCount() &&
                        node.getStep() == ((TopNNode) right).getStep() &&
                        mapping.mapper().map(node.getOrderingScheme()).equals(((TopNNode) right).getOrderingScheme());
                case LimitNode node -> matchLimit(node, (LimitNode) right, mapping);
                case SortNode node -> node.isPartial() == ((SortNode) right).isPartial() &&
                        mapping.mapper().map(node.getOrderingScheme()).equals(((SortNode) right).getOrderingScheme());
                case MarkDistinctNode node -> mapping.map(node.getDistinctSymbols()).equals(((MarkDistinctNode) right).getDistinctSymbols()) &&
                        mapping.bind(node.getMarkerSymbol(), ((MarkDistinctNode) right).getMarkerSymbol());
                case ValuesNode node -> matchValues(node, (ValuesNode) right, mapping);
                case EnforceSingleRowNode _ -> true;
                case GroupIdNode node -> matchGroupId(node, (GroupIdNode) right, mapping);
                default -> false;
            };
        }

        private static PlanNode skipExternalDynamicFilters(PlanNode node, Set<DynamicFilterId> produced, List<FilterNode> skipped)
        {
            while (node instanceof FilterNode filter) {
                DynamicFilters.ExtractResult result = extractDynamicFilters(filter.getPredicate());
                if (!result.staticConjuncts().isEmpty() || result.dynamicConjuncts().stream().anyMatch(descriptor -> produced.contains(descriptor.getId()))) {
                    return node;
                }
                skipped.add(filter);
                node = filter.getSource();
            }
            return node;
        }

        private static boolean producesDynamicFilters(PlanNode node)
        {
            return switch (node) {
                case JoinNode join -> !join.getDynamicFilters().isEmpty();
                case SemiJoinNode semiJoin -> semiJoin.getDynamicFilterId().isPresent();
                default -> false;
            };
        }

        /**
         * Records which dynamic filters both copies consume in this place, and which ones each copy loses because the other does not consume them.
         */
        private void collectExternalDynamicFilters(List<FilterNode> leftFilters, List<FilterNode> rightFilters, PlanNode leftNode, SymbolMapping mapping)
        {
            List<DynamicFilters.Descriptor> leftUnmatched = new ArrayList<>();
            List<DynamicFilters.Descriptor> rightUnmatched = new ArrayList<>(externalDescriptors(rightFilters, rightProduced, currentRightFragment.getId()));
            for (DynamicFilters.Descriptor descriptor : externalDescriptors(leftFilters, leftProduced, currentLeftFragment.getId())) {
                Optional<DynamicFilters.Descriptor> same = rightUnmatched.stream()
                        .filter(rightDescriptor -> rightDescriptor.getId().equals(descriptor.getId()) &&
                                rightDescriptor.getOperator() == descriptor.getOperator() &&
                                rightDescriptor.isNullAllowed() == descriptor.isNullAllowed() &&
                                rightDescriptor.getInput().equals(mapping.mapper().map(descriptor.getInput())))
                        .findFirst();
                if (same.isPresent()) {
                    commonExternal.add(descriptor.getId());
                    rightUnmatched.remove(same.get());
                }
                else {
                    unmatchedLeftExternal.add(descriptor.getId());
                    leftUnmatched.add(descriptor);
                }
            }
            if (leftUnmatched.isEmpty() && rightUnmatched.isEmpty()) {
                return;
            }
            boolean small = isSmallScan(leftNode);
            if (!small || belowFilterBuild) {
                leftLosesPruning |= !leftUnmatched.isEmpty();
                rightLosesPruning |= !rightUnmatched.isEmpty();
            }
            // Nobody checks where a copy that loses a filter on a small scan is read. Otherwise a weak filter on a dimension
            // table would stop sharing, e.g. for the middle one of three copies that are joined.
            if (!small) {
                leftUnmatched.forEach(descriptor -> leftLost.add(descriptor.getId()));
                rightUnmatched.forEach(descriptor -> rightLost.add(descriptor.getId()));
            }
        }

        /**
         * Returns the dynamic filters from outside of the subtree that the fragment, or the copy that runs in its place, still consumes.
         */
        private List<DynamicFilters.Descriptor> externalDescriptors(List<FilterNode> filters, Set<DynamicFilterId> produced, PlanFragmentId fragmentId)
        {
            Set<DynamicFilterId> allowed = allowedDynamicFilters.get(replacements.getOrDefault(fragmentId, fragmentId));
            return filters.stream()
                    .flatMap(filter -> extractDynamicFilters(filter.getPredicate()).dynamicConjuncts().stream())
                    .filter(descriptor -> !produced.contains(descriptor.getId()) && (allowed == null || allowed.contains(descriptor.getId())))
                    .collect(toImmutableList());
        }

        private boolean isSmallScan(PlanNode node)
        {
            while (!(node instanceof TableScanNode)) {
                if (!(node instanceof FilterNode) && !(node instanceof ProjectNode)) {
                    return false;
                }
                node = node.getSources().getFirst();
            }
            double rows = estimatedRows(currentLeftFragment, node);
            double maxRows = maxScanRows(left.getFragment().getId());
            return !isNaN(rows) && !isNaN(maxRows) && rows * SMALL_SCAN_RATIO <= maxRows;
        }

        private boolean matchTableScan(TableScanNode left, TableScanNode right, SymbolMapping mapping)
        {
            // The connector hides what the function reads, e.g. a query that calls random(), so equal scans may return different rows
            if (left.getTable().fromTableFunction()) {
                return false;
            }
            if (!left.getTable().equals(right.getTable()) ||
                    !left.getEnforcedConstraint().equals(right.getEnforcedConstraint()) ||
                    left.isUpdateTarget() != right.isUpdateTarget() ||
                    !left.getUseConnectorNodePartitioning().equals(right.getUseConnectorNodePartitioning()) ||
                    left.getOutputSymbols().size() != right.getOutputSymbols().size()) {
                return false;
            }
            Map<ColumnHandle, Symbol> rightColumns = new HashMap<>();
            for (Symbol symbol : right.getOutputSymbols()) {
                if (rightColumns.put(right.getAssignments().get(symbol), symbol) != null) {
                    return false;
                }
            }
            for (Symbol symbol : left.getOutputSymbols()) {
                Symbol rightSymbol = rightColumns.get(left.getAssignments().get(symbol));
                if (rightSymbol == null || !mapping.bind(symbol, rightSymbol)) {
                    return false;
                }
            }
            return true;
        }

        private boolean matchFilter(FilterNode left, FilterNode right, SymbolMapping mapping)
        {
            DynamicFilters.ExtractResult leftResult = extractDynamicFilters(left.getPredicate());
            DynamicFilters.ExtractResult rightResult = extractDynamicFilters(right.getPredicate());
            if (!leftResult.staticConjuncts().stream().allMatch(DeterminismEvaluator::isDeterministic)) {
                return false;
            }
            List<Expression> leftStatic = leftResult.staticConjuncts().stream()
                    .map(mapping.mapper()::map)
                    .collect(toImmutableList());
            if (!leftStatic.equals(rightResult.staticConjuncts())) {
                return false;
            }
            List<DynamicFilters.Descriptor> leftDynamic = leftResult.dynamicConjuncts().stream()
                    .filter(descriptor -> leftProduced.contains(descriptor.getId()))
                    .collect(toImmutableList());
            List<DynamicFilters.Descriptor> rightDynamic = rightResult.dynamicConjuncts().stream()
                    .filter(descriptor -> rightProduced.contains(descriptor.getId()))
                    .collect(toImmutableList());
            if (leftDynamic.size() != rightDynamic.size()) {
                return false;
            }
            for (int i = 0; i < leftDynamic.size(); i++) {
                DynamicFilters.Descriptor leftDescriptor = leftDynamic.get(i);
                DynamicFilters.Descriptor rightDescriptor = rightDynamic.get(i);
                if (leftDescriptor.getOperator() != rightDescriptor.getOperator() ||
                        leftDescriptor.isNullAllowed() != rightDescriptor.isNullAllowed() ||
                        !mapping.mapper().map(leftDescriptor.getInput()).equals(rightDescriptor.getInput())) {
                    return false;
                }
                DynamicFilterId previous = consumerPairs.putIfAbsent(leftDescriptor.getId(), rightDescriptor.getId());
                if (previous != null && !previous.equals(rightDescriptor.getId())) {
                    return false;
                }
            }
            return true;
        }

        private boolean matchProject(ProjectNode left, ProjectNode right, SymbolMapping mapping)
        {
            Map<Symbol, Expression> leftAssignments = left.getAssignments().assignments();
            Map<Symbol, Expression> rightAssignments = right.getAssignments().assignments();
            if (leftAssignments.size() != rightAssignments.size()) {
                return false;
            }
            Set<Symbol> matched = new HashSet<>();
            for (Map.Entry<Symbol, Expression> entry : leftAssignments.entrySet()) {
                if (!isDeterministic(entry.getValue())) {
                    return false;
                }
                Expression expression = mapping.mapper().map(entry.getValue());
                Optional<Symbol> rightSymbol = rightAssignments.entrySet().stream()
                        .filter(rightEntry -> !matched.contains(rightEntry.getKey()) &&
                                rightEntry.getKey().type().equals(entry.getKey().type()) &&
                                rightEntry.getValue().equals(expression))
                        .map(Map.Entry::getKey)
                        .findFirst();
                if (rightSymbol.isEmpty() || !mapping.bind(entry.getKey(), rightSymbol.get())) {
                    return false;
                }
                matched.add(rightSymbol.get());
            }
            return true;
        }

        private boolean matchJoin(JoinNode left, JoinNode right, SymbolMapping mapping)
        {
            if (left.getType() != right.getType() ||
                    !left.getDistributionType().equals(right.getDistributionType()) ||
                    left.isMaySkipOutputDuplicates() != right.isMaySkipOutputDuplicates() ||
                    !left.isSpillable().equals(right.isSpillable())) {
                return false;
            }
            List<JoinNode.EquiJoinClause> criteria = left.getCriteria().stream()
                    .map(clause -> new JoinNode.EquiJoinClause(mapping.map(clause.getLeft()), mapping.map(clause.getRight())))
                    .collect(toImmutableList());
            if (!criteria.equals(right.getCriteria())) {
                return false;
            }
            if (left.getFilter().isPresent() != right.getFilter().isPresent()) {
                return false;
            }
            if (left.getFilter().isPresent() &&
                    (!isDeterministic(left.getFilter().get()) || !mapping.mapper().map(left.getFilter().get()).equals(right.getFilter().get()))) {
                return false;
            }
            if (!ImmutableSet.copyOf(mapping.map(left.getLeftOutputSymbols())).equals(ImmutableSet.copyOf(right.getLeftOutputSymbols())) ||
                    !ImmutableSet.copyOf(mapping.map(left.getRightOutputSymbols())).equals(ImmutableSet.copyOf(right.getRightOutputSymbols()))) {
                return false;
            }
            return matchProducedDynamicFilters(left.getDynamicFilters(), right.getDynamicFilters(), mapping);
        }

        private boolean matchSemiJoin(SemiJoinNode left, SemiJoinNode right, SymbolMapping mapping)
        {
            if (!mapping.map(left.getSourceJoinSymbol()).equals(right.getSourceJoinSymbol()) ||
                    !mapping.map(left.getFilteringSourceJoinSymbol()).equals(right.getFilteringSourceJoinSymbol()) ||
                    !left.getDistributionType().equals(right.getDistributionType()) ||
                    left.getDynamicFilterId().isPresent() != right.getDynamicFilterId().isPresent()) {
                return false;
            }
            if (left.getDynamicFilterId().isPresent() && !bindProducers(left.getDynamicFilterId().get(), right.getDynamicFilterId().get())) {
                return false;
            }
            return mapping.bind(left.getSemiJoinOutput(), right.getSemiJoinOutput());
        }

        private boolean matchProducedDynamicFilters(Map<DynamicFilterId, Symbol> left, Map<DynamicFilterId, Symbol> right, SymbolMapping mapping)
        {
            if (left.size() != right.size()) {
                return false;
            }
            for (Map.Entry<DynamicFilterId, Symbol> entry : left.entrySet()) {
                Symbol symbol = mapping.map(entry.getValue());
                List<DynamicFilterId> candidates = right.entrySet().stream()
                        .filter(rightEntry -> rightEntry.getValue().equals(symbol))
                        .map(Map.Entry::getKey)
                        .collect(toImmutableList());
                if (candidates.size() != 1 || !bindProducers(entry.getKey(), candidates.get(0))) {
                    return false;
                }
            }
            return true;
        }

        private boolean bindProducers(DynamicFilterId left, DynamicFilterId right)
        {
            DynamicFilterId previous = producerPairs.putIfAbsent(left, right);
            return previous == null || previous.equals(right);
        }

        private boolean matchAggregation(AggregationNode left, AggregationNode right, SymbolMapping mapping)
        {
            if (left.getStep() != right.getStep() ||
                    left.getGroupingSetCount() != right.getGroupingSetCount() ||
                    !left.getGlobalGroupingSets().equals(right.getGlobalGroupingSets()) ||
                    left.isInputReducingAggregation() != right.isInputReducingAggregation() ||
                    !mapping.map(left.getGroupingKeys()).equals(right.getGroupingKeys()) ||
                    !mapping.map(left.getPreGroupedSymbols()).equals(right.getPreGroupedSymbols()) ||
                    !left.getGroupIdSymbol().map(mapping::map).equals(right.getGroupIdSymbol()) ||
                    left.getAggregations().size() != right.getAggregations().size()) {
                return false;
            }
            Set<Symbol> matched = new HashSet<>();
            for (Map.Entry<Symbol, Aggregation> entry : left.getAggregations().entrySet()) {
                Aggregation aggregation = mapping.mapper().map(entry.getValue());
                if (!aggregation.getResolvedFunction().deterministic() || !aggregation.getArguments().stream().allMatch(DeterminismEvaluator::isDeterministic)) {
                    return false;
                }
                Optional<Symbol> rightSymbol = right.getAggregations().entrySet().stream()
                        .filter(rightEntry -> !matched.contains(rightEntry.getKey()) && rightEntry.getValue().equals(aggregation))
                        .map(Map.Entry::getKey)
                        .findFirst();
                if (rightSymbol.isEmpty() || !mapping.bind(entry.getKey(), rightSymbol.get())) {
                    return false;
                }
                matched.add(rightSymbol.get());
            }
            return true;
        }

        private boolean matchExchange(ExchangeNode left, ExchangeNode right, SymbolMapping mapping)
        {
            if (left.getScope() != right.getScope() || left.getType() != right.getType()) {
                return false;
            }
            for (int i = 0; i < left.getInputs().size(); i++) {
                if (!mapping.map(left.getInputs().get(i)).equals(right.getInputs().get(i))) {
                    return false;
                }
            }
            if (!mapping.bind(left.getOutputSymbols(), right.getOutputSymbols())) {
                return false;
            }
            return left.getOrderingScheme().map(mapping.mapper()::map).equals(right.getOrderingScheme()) &&
                    matchPartitioningSchemes(left.getPartitioningScheme(), right.getPartitioningScheme(), mapping);
        }

        private boolean matchRemoteSource(RemoteSourceNode left, RemoteSourceNode right, SymbolMapping mapping)
        {
            if (left.getExchangeType() != right.getExchangeType() ||
                    left.getRetryPolicy() != right.getRetryPolicy() ||
                    left.getSourceFragmentIds().size() != right.getSourceFragmentIds().size()) {
                return false;
            }
            for (int i = 0; i < left.getSourceFragmentIds().size(); i++) {
                if (!matchSubPlans(subPlans.get(left.getSourceFragmentIds().get(i)), subPlans.get(right.getSourceFragmentIds().get(i)))) {
                    return false;
                }
            }
            return mapping.bind(left.getOutputSymbols(), right.getOutputSymbols()) &&
                    left.getOrderingScheme().map(mapping.mapper()::map).equals(right.getOrderingScheme());
        }

        private boolean matchWindow(WindowNode left, WindowNode right, SymbolMapping mapping)
        {
            if (left.getWindowFunctions().size() != right.getWindowFunctions().size() ||
                    left.getPreSortedOrderPrefix() != right.getPreSortedOrderPrefix()) {
                return false;
            }
            List<Symbol> leftOutputs = ImmutableList.copyOf(left.getWindowFunctions().keySet());
            List<Symbol> rightOutputs = ImmutableList.copyOf(right.getWindowFunctions().keySet());
            if (!mapping.bind(leftOutputs, rightOutputs)) {
                return false;
            }
            WindowNode mapped = mapping.mapper().map(left, left.getSource());
            return mapped.getSpecification().equals(right.getSpecification()) &&
                    mapped.getPrePartitionedInputs().equals(right.getPrePartitionedInputs()) &&
                    mapped.getWindowFunctions().equals(right.getWindowFunctions()) &&
                    left.getWindowFunctions().values().stream()
                            .allMatch(function -> function.getResolvedFunction().deterministic() &&
                                    function.getArguments().stream().allMatch(DeterminismEvaluator::isDeterministic));
        }

        private boolean matchTopNRanking(TopNRankingNode left, TopNRankingNode right, SymbolMapping mapping)
        {
            return left.getRankingType() == right.getRankingType() &&
                    left.getMaxRankingPerPartition() == right.getMaxRankingPerPartition() &&
                    left.isPartial() == right.isPartial() &&
                    mapping.mapper().mapAndDistinct(left.getSpecification()).equals(right.getSpecification()) &&
                    mapping.bind(left.getRankingSymbol(), right.getRankingSymbol());
        }

        private boolean matchRowNumber(RowNumberNode left, RowNumberNode right, SymbolMapping mapping)
        {
            return left.isOrderSensitive() == right.isOrderSensitive() &&
                    left.getMaxRowCountPerPartition().equals(right.getMaxRowCountPerPartition()) &&
                    mapping.map(left.getPartitionBy()).equals(right.getPartitionBy()) &&
                    mapping.bind(left.getRowNumberSymbol(), right.getRowNumberSymbol());
        }

        private boolean matchLimit(LimitNode left, LimitNode right, SymbolMapping mapping)
        {
            return left.getCount() == right.getCount() &&
                    left.isPartial() == right.isPartial() &&
                    left.getTiesResolvingScheme().map(mapping.mapper()::map).equals(right.getTiesResolvingScheme()) &&
                    mapping.map(left.getPreSortedInputs()).equals(right.getPreSortedInputs());
        }

        private boolean matchValues(ValuesNode left, ValuesNode right, SymbolMapping mapping)
        {
            if (left.getRowCount() != right.getRowCount() || left.getRows().isPresent() != right.getRows().isPresent()) {
                return false;
            }
            if (left.getRows().isPresent()) {
                List<Expression> leftRows = left.getRows().get();
                if (!leftRows.stream().allMatch(DeterminismEvaluator::isDeterministic) ||
                        !leftRows.stream().map(mapping.mapper()::map).collect(toImmutableList()).equals(right.getRows().get())) {
                    return false;
                }
            }
            return mapping.bind(left.getOutputSymbols(), right.getOutputSymbols());
        }

        private boolean matchGroupId(GroupIdNode left, GroupIdNode right, SymbolMapping mapping)
        {
            if (left.getGroupingColumns().size() != right.getGroupingColumns().size() ||
                    !mapping.map(left.getAggregationArguments()).equals(right.getAggregationArguments())) {
                return false;
            }
            Set<Symbol> matched = new HashSet<>();
            for (Map.Entry<Symbol, Symbol> entry : left.getGroupingColumns().entrySet()) {
                Symbol input = mapping.map(entry.getValue());
                Optional<Symbol> rightOutput = right.getGroupingColumns().entrySet().stream()
                        .filter(rightEntry -> !matched.contains(rightEntry.getKey()) && rightEntry.getValue().equals(input))
                        .map(Map.Entry::getKey)
                        .findFirst();
                if (rightOutput.isEmpty() || !mapping.bind(entry.getKey(), rightOutput.get())) {
                    return false;
                }
                matched.add(rightOutput.get());
            }
            List<List<Symbol>> groupingSets = left.getGroupingSets().stream()
                    .map(mapping::map)
                    .collect(toImmutableList());
            return groupingSets.equals(right.getGroupingSets()) &&
                    mapping.bind(left.getGroupIdSymbol(), right.getGroupIdSymbol());
        }
    }

    /**
     * One-to-one mapping between the symbols of two equivalent fragments.
     */
    private static class SymbolMapping
    {
        private final Map<Symbol, Symbol> forward = new HashMap<>();
        private final Map<Symbol, Symbol> backward = new HashMap<>();
        private final SymbolMapper mapper = new SymbolMapper(this::map);
        private boolean unmapped;

        boolean bind(Symbol left, Symbol right)
        {
            if (!left.type().equals(right.type())) {
                return false;
            }
            Symbol existing = forward.get(left);
            if (existing != null) {
                return existing.equals(right);
            }
            if (backward.containsKey(right)) {
                return false;
            }
            forward.put(left, right);
            backward.put(right, left);
            return true;
        }

        boolean bind(List<Symbol> left, List<Symbol> right)
        {
            if (left.size() != right.size()) {
                return false;
            }
            for (int i = 0; i < left.size(); i++) {
                if (!bind(left.get(i), right.get(i))) {
                    return false;
                }
            }
            return true;
        }

        Symbol map(Symbol symbol)
        {
            Symbol mapped = forward.get(symbol);
            if (mapped == null) {
                // a symbol that is not bound to a symbol of the other fragment, e.g. a lambda argument
                unmapped = true;
                return symbol;
            }
            return mapped;
        }

        /**
         * Returns whether a symbol without a binding was mapped. The fragments are then not known to be equivalent.
         */
        boolean hasUnmappedSymbols()
        {
            return unmapped;
        }

        List<Symbol> map(List<Symbol> symbols)
        {
            return symbols.stream()
                    .map(this::map)
                    .collect(toImmutableList());
        }

        SymbolMapper mapper()
        {
            return mapper;
        }
    }
}
