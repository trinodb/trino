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
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.server.DynamicFilterService;
import io.trino.sql.planner.plan.CheckpointNode;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.DynamicFilterSourceNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.ExplainAnalyzeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MergeWriterNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.TableExecuteNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.sql.planner.plan.ValuesNode;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.sql.planner.ExpressionExtractor.extractExpressionsNonRecursive;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static java.util.Collections.disjoint;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.partitioningBy;

/**
 * Lets fragments write their output to a checkpoint where a plan has done much work that would be lost with a worker.
 * <p>
 * A stage that reads a checkpoint only starts when all of it was written. This delays the stage, and storing the rows costs IO,
 * so only three places get a checkpoint, and each only after enough work:
 * <ul>
 * <li>Where few rows are left of much work, and much work is still to come.
 * <li>Before a table is written, if there are few rows, or the policy asks for it. A writer that fails then only has to write
 * again.
 * <li>After an operation that returns other rows when it runs again, if the policy asks for it. Everything above it then sees the
 * same ones.
 * </ul>
 * The fragments between checkpoints are a region, which runs again as a whole and without the others. So nothing but checkpoints may
 * connect it with them: no fragment inside of it has readers on the outside, and no dynamic filter crosses its border. Any number
 * of regions can read its checkpoint.
 * <p>
 * Work is the number of bytes that operators process, because CPU time and IO both follow from it. There is no checkpoint if the
 * number is not known.
 */
public final class CheckpointPlacement
{
    private final CheckpointPolicy policy;
    // Each fragment is after those that it reads
    private final Map<PlanFragmentId, PlanFragment> fragments = new LinkedHashMap<>();
    private final Map<PlanFragmentId, Set<PlanFragment>> readers = new HashMap<>();
    // Fragments that return what a table writer has returned
    private final Set<PlanFragmentId> writerOutputs = new HashSet<>();
    private final Map<PlanFragmentId, Double> work = new HashMap<>();
    // The fragments that run again together with a fragment, including itself
    private final Map<PlanFragmentId, Set<PlanFragmentId>> regions = new HashMap<>();
    // The fragments that a fragment reads, directly or not, including itself
    private final Map<PlanFragmentId, Set<PlanFragmentId>> inputs = new HashMap<>();
    private final Set<PlanFragmentId> checkpoints = new HashSet<>();

    private CheckpointPlacement(CheckpointPolicy policy)
    {
        this.policy = requireNonNull(policy, "policy is null");
    }

    public static SubPlan placeCheckpoints(SubPlan plan, CheckpointPolicy policy)
    {
        return new CheckpointPlacement(policy).place(plan);
    }

    private SubPlan place(SubPlan plan)
    {
        addFragments(plan);
        double totalWork = workOf(fragments.keySet());
        // The work is NaN if it is not known, and then the comparison is false
        if (!(totalWork >= policy.minWork().toBytes())) {
            return plan;
        }

        for (PlanFragment fragment : fragments.values()) {
            List<PlanFragmentId> sources = fragment.getRemoteSourceNodes().stream()
                    .flatMap(source -> source.getSourceFragmentIds().stream())
                    .collect(toImmutableList());
            inputs.put(fragment.getId(), withFragments(fragment, sources.stream().map(inputs::get)));
            Set<PlanFragmentId> region = withFragments(fragment, sources.stream().filter(source -> !checkpoints.contains(source)).map(regions::get));
            regions.put(fragment.getId(), region);
            if (canHaveCheckpoint(fragment) && canRunAlone(fragment, region) && isWorthwhile(fragment, region, totalWork)) {
                checkpoints.add(fragment.getId());
            }
        }
        if (checkpoints.isEmpty()) {
            return plan;
        }
        return rebuild(plan, new HashMap<>());
    }

    private static Set<PlanFragmentId> withFragments(PlanFragment fragment, Stream<Set<PlanFragmentId>> others)
    {
        ImmutableSet.Builder<PlanFragmentId> result = ImmutableSet.builder();
        result.add(fragment.getId());
        others.forEach(result::addAll);
        return result.build();
    }

    private void addFragments(SubPlan plan)
    {
        PlanFragment fragment = plan.getFragment();
        if (fragments.containsKey(fragment.getId())) {
            return;
        }
        for (SubPlan source : plan.getChildren()) {
            addFragments(source);
            readers.computeIfAbsent(source.getFragment().getId(), _ -> new HashSet<>()).add(fragment);
        }
        fragments.put(fragment.getId(), fragment);

        ImmutableList.Builder<PlanNode> nodes = ImmutableList.builder();
        if (collectNodesBeforeWriter(fragment.getRoot(), nodes)) {
            writerOutputs.add(fragment.getId());
        }
        work.put(fragment.getId(), nodes.build().stream()
                .mapToDouble(node -> workOf(fragment, node))
                .sum());
    }

    /**
     * Collects the nodes that process other rows than those that a table writer has returned. There are few such rows, and no statistics of them.
     *
     * @return whether the node returns rows of a table writer
     */
    private boolean collectNodesBeforeWriter(PlanNode node, ImmutableList.Builder<PlanNode> nodes)
    {
        boolean afterWriter = node instanceof RemoteSourceNode source && !disjoint(source.getSourceFragmentIds(), writerOutputs);
        for (PlanNode source : node.getSources()) {
            afterWriter |= collectNodesBeforeWriter(source, nodes);
        }
        if (afterWriter) {
            return true;
        }
        nodes.add(node);
        return isWriter(node);
    }

    private double workOf(Collection<PlanFragmentId> fragments)
    {
        return fragments.stream()
                .mapToDouble(work::get)
                .sum();
    }

    private static double workOf(PlanFragment fragment, PlanNode node)
    {
        return switch (node) {
            case TableScanNode _, ValuesNode _, RemoteSourceNode _ -> outputSize(fragment, node);
            case JoinNode join -> sourceSize(fragment, join) + outputSize(fragment, join);
            case ExchangeNode _, FilterNode _, ProjectNode _, LimitNode _, OutputNode _, ExplainAnalyzeNode _, DynamicFilterSourceNode _ -> 0;
            default -> sourceSize(fragment, node);
        };
    }

    private static double sourceSize(PlanFragment fragment, PlanNode node)
    {
        return node.getSources().stream()
                .mapToDouble(source -> outputSize(fragment, source))
                .sum();
    }

    private static double outputSize(PlanFragment fragment, PlanNode node)
    {
        return fragment.getStatsAndCosts().getStats()
                .getOrDefault(node.getId(), PlanNodeStatsEstimate.unknown())
                .getOutputSizeInBytes(node.getOutputSymbols());
    }

    private boolean canHaveCheckpoint(PlanFragment fragment)
    {
        if (!readers.containsKey(fragment.getId())) {
            return false;
        }
        // The partitions of a connector belong to nodes
        PartitioningHandle outputPartitioning = fragment.getOutputPartitioningScheme().getPartitioning().getHandle();
        if (!(outputPartitioning.getConnectorHandle() instanceof SystemPartitioningHandle)) {
            return false;
        }
        for (PlanFragment reader : readers.get(fragment.getId())) {
            // The coordinator never runs again
            if (reader.getPartitioning().isCoordinatorOnly()) {
                return false;
            }
            for (RemoteSourceNode source : remoteSources(reader, fragment)) {
                // A checkpoint keeps no order
                if (source.getOrderingScheme().isPresent()) {
                    return false;
                }
                // A reader of a union gets all of its inputs from stages that run, or all from checkpoints
                if (source.getSourceFragmentIds().size() > 1) {
                    return false;
                }
            }
        }
        return true;
    }

    private static List<RemoteSourceNode> remoteSources(PlanFragment reader, PlanFragment fragment)
    {
        return reader.getRemoteSourceNodes().stream()
                .filter(source -> source.getSourceFragmentIds().contains(fragment.getId()))
                .collect(toImmutableList());
    }

    /**
     * Whether only the output of the fragment connects the region with the fragments above it.
     */
    private boolean canRunAlone(PlanFragment fragment, Set<PlanFragmentId> region)
    {
        for (PlanFragmentId id : region) {
            if (!id.equals(fragment.getId()) && !readers.get(id).stream().map(PlanFragment::getId).allMatch(region::contains)) {
                return false;
            }
        }
        Map<Boolean, List<PlanFragment>> fragmentsByInside = fragments.values().stream()
                .collect(partitioningBy(other -> region.contains(other.getId())));
        Set<DynamicFilterId> producedFilters = collectFilters(fragmentsByInside.get(true), DynamicFilterService::getProducedDynamicFilters);
        // A filter from above would make the region wait for one that waits for the checkpoint
        return producedFilters.containsAll(collectFilters(fragmentsByInside.get(true), DynamicFilterService::getConsumedDynamicFilters)) &&
                disjoint(producedFilters, collectFilters(fragmentsByInside.get(false), DynamicFilterService::getConsumedDynamicFilters));
    }

    private static Set<DynamicFilterId> collectFilters(List<PlanFragment> fragments, Function<PlanNode, Set<DynamicFilterId>> filters)
    {
        return fragments.stream()
                .flatMap(fragment -> filters.apply(fragment.getRoot()).stream())
                .collect(toImmutableSet());
    }

    private boolean isWorthwhile(PlanFragment fragment, Set<PlanFragmentId> region, double totalWork)
    {
        double protectedWork = workOf(region);
        double checkpointSize = outputSize(fragment, fragment.getRoot());
        // Somebody has to read the output, with or without the checkpoint
        double remainingWork = totalWork - workOf(inputs.get(fragment.getId())) - checkpointSize * readers.get(fragment.getId()).size();
        if (!(protectedWork >= policy.minWork().toBytes()) || !(remainingWork > 0)) {
            return false;
        }
        if (policy.alwaysStoresUnrepeatableRows() && region.stream().map(fragments::get).anyMatch(CheckpointPlacement::isUnrepeatable)) {
            return true;
        }
        boolean small = checkpointSize <= policy.maxWriteRatio() * protectedWork;
        if (isWritten(fragment)) {
            // The remaining work of a writer is never more than a few times the size of the checkpoint, so they are not compared
            return small || policy.alwaysStoresWriterInput();
        }
        return small && checkpointSize <= policy.maxWriteRatio() * remainingWork;
    }

    /**
     * Whether a table writer gets the rows that the fragment returns.
     */
    private boolean isWritten(PlanFragment fragment)
    {
        return readers.get(fragment.getId()).stream()
                .anyMatch(reader -> searchFrom(reader.getRoot())
                        .where(CheckpointPlacement::isWriter)
                        .findAll().stream()
                        .flatMap(writer -> writer.getSources().stream())
                        .anyMatch(source -> passesRowsOn(source, fragment.getId())));
    }

    private static boolean passesRowsOn(PlanNode node, PlanFragmentId fragment)
    {
        return switch (node) {
            case RemoteSourceNode source -> source.getSourceFragmentIds().contains(fragment);
            case ProjectNode _, FilterNode _, ExchangeNode _ -> node.getSources().stream().anyMatch(source -> passesRowsOn(source, fragment));
            default -> false;
        };
    }

    private static boolean isWriter(PlanNode node)
    {
        return node instanceof TableWriterNode || node instanceof TableExecuteNode || node instanceof MergeWriterNode;
    }

    private static boolean isUnrepeatable(PlanFragment fragment)
    {
        return searchFrom(fragment.getRoot())
                .where(node -> switch (node) {
                    case LimitNode _, DistinctLimitNode _, SampleNode _ -> true;
                    case RowNumberNode rowNumber -> rowNumber.getMaxRowCountPerPartition().isPresent();
                    default -> !extractExpressionsNonRecursive(node).stream().allMatch(DeterminismEvaluator::isDeterministic);
                })
                .matches();
    }

    private SubPlan rebuild(SubPlan plan, Map<PlanFragmentId, SubPlan> rebuilt)
    {
        PlanFragment fragment = plan.getFragment();
        SubPlan existing = rebuilt.get(fragment.getId());
        if (existing != null) {
            return existing;
        }
        if (checkpoints.contains(fragment.getId())) {
            // No other node ID is made from the ID of the fragment
            fragment = fragment.withRoot(new CheckpointNode(new PlanNodeId("checkpoint_" + fragment.getId()), fragment.getRoot()));
        }
        SubPlan result = new SubPlan(fragment, plan.getChildren().stream()
                .map(source -> rebuild(source, rebuilt))
                .collect(toImmutableList()));
        rebuilt.put(fragment.getId(), result);
        return result;
    }
}
