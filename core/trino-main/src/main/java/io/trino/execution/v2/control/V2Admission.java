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
package io.trino.execution.v2.control;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.graph.Traverser;
import com.google.common.primitives.Ints;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.execution.StageId;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.v2.V2LocalExecutionPlanner;
import io.trino.execution.v2.V2LocalExecutionPlanner.Declined;
import io.trino.node.InternalNode;
import io.trino.operator.RetryPolicy;
import io.trino.sql.planner.LocalExchangePartitionRewriter;
import io.trino.sql.planner.NodePartitionMap;
import io.trino.sql.planner.NodePartitionMap.BucketToPartition;
import io.trino.sql.planner.NodePartitioningManager;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.SubPlan;
import io.trino.sql.planner.plan.ExplainAnalyzeNode;
import io.trino.sql.planner.plan.MergeWriterNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.SimplePlanRewriter;
import io.trino.sql.planner.plan.SimpleTableExecuteNode;
import io.trino.sql.planner.plan.StatisticsWriterNode;
import io.trino.sql.planner.plan.TableDeleteNode;
import io.trino.sql.planner.plan.TableExecuteNode;
import io.trino.sql.planner.plan.TableFinishNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableUpdateNode;
import io.trino.sql.planner.plan.TableWriterNode;

import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getMaxHashPartitionCount;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BROADCAST_PARTITION_ID;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.BROADCAST;
import static io.trino.execution.v2.V2SessionProperties.isV2ExecutionEnabled;
import static io.trino.execution.v2.control.V2Admission.RejectionCategory.NODE;
import static io.trino.execution.v2.control.V2Admission.RejectionCategory.PLAN;
import static io.trino.execution.v2.control.V2Admission.RejectionCategory.SESSION;
import static io.trino.operator.output.SkewedPartitionRebalancer.getSkewedBucketCount;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_BROADCAST_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SOURCE_DISTRIBUTION;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static java.lang.Integer.parseInt;
import static java.util.Objects.requireNonNull;

/**
 * Decides, before anything is scheduled, whether the V2 control plane runs a whole query. It places
 * every task and checks that every fragment, with its final output partitioning, runs on V2 and
 * that every node it places a task on keeps a control session. It has no side effects, so a
 * declined query runs on the default scheduler as if the control plane did not exist.
 */
public final class V2Admission
{
    private static final BucketToPartition SINGLE_PARTITION = new BucketToPartition(new int[1], false);
    private static final Set<PartitioningHandle> OUTPUT_PARTITIONINGS = ImmutableSet.of(
            SINGLE_DISTRIBUTION,
            FIXED_HASH_DISTRIBUTION,
            FIXED_ARBITRARY_DISTRIBUTION,
            FIXED_BROADCAST_DISTRIBUTION);
    private static final Set<PartitioningHandle> FIXED_PARTITIONINGS = ImmutableSet.of(
            SINGLE_DISTRIBUTION,
            FIXED_HASH_DISTRIBUTION,
            FIXED_ARBITRARY_DISTRIBUTION);

    private V2Admission() {}

    public sealed interface Admission
            permits Admitted, Rejected {}

    public record Admitted(QueryPlan plan)
            implements Admission
    {
        public Admitted
        {
            requireNonNull(plan, "plan is null");
        }
    }

    public record Rejected(RejectionCategory category, String reason)
            implements Admission
    {
        public Rejected
        {
            requireNonNull(category, "category is null");
            requireNonNull(reason, "reason is null");
        }
    }

    public enum RejectionCategory
    {
        /**
         * The session does not allow the control plane, as with a retry policy.
         */
        SESSION,
        /**
         * The plan has a fragment, an exchange or an adaptive join the control plane does not run.
         */
        PLAN,
        /**
         * A node the query needs has no ready control session.
         */
        NODE,
    }

    /**
     * The stages in topological order, each consumer before the stages it reads, so the root comes first.
     */
    public record QueryPlan(StageId rootStageId, List<StagePlan> stages)
    {
        public QueryPlan
        {
            requireNonNull(rootStageId, "rootStageId is null");
            stages = ImmutableList.copyOf(stages);
        }
    }

    /**
     * @param fragment the fragment the tasks run, with its output partitioning set
     * @param taskNodes the node of each task, by partition
     * @param outputBuffers the output buffers of every task, all known up front
     * @param sources for each remote source, the stages it reads and the consumer index the source has in each
     */
    public record StagePlan(
            StageId stageId,
            PlanFragment fragment,
            List<InternalNode> taskNodes,
            List<StageId> children,
            PipelinedOutputBuffers outputBuffers,
            Map<PlanNodeId, Map<StageId, Integer>> sources,
            int consumerCount)
    {
        public StagePlan
        {
            requireNonNull(stageId, "stageId is null");
            requireNonNull(fragment, "fragment is null");
            taskNodes = ImmutableList.copyOf(taskNodes);
            children = ImmutableList.copyOf(children);
            requireNonNull(outputBuffers, "outputBuffers is null");
            sources = ImmutableMap.copyOf(sources);
        }

        /**
         * The buffer of a source stage task that a task of this stage reads through a remote source.
         */
        public OutputBufferId sourceBuffer(PlanNodeId remoteSource, StageId sourceStage, int sourceConsumerCount, int partition)
        {
            int consumer = sources.get(remoteSource).get(sourceStage);
            return new OutputBufferId(partition * sourceConsumerCount + consumer);
        }
    }

    public static Admission admit(
            Session session,
            SubPlan root,
            boolean adaptiveJoin,
            NodePartitioningManager nodePartitioningManager,
            List<InternalNode> selectableNodes,
            InternalNode currentNode,
            WorkerChannels channels,
            Duration readyWait)
    {
        if (getRetryPolicy(session) != RetryPolicy.NONE) {
            return new Rejected(SESSION, "Retry policy " + getRetryPolicy(session));
        }
        if (!isV2ExecutionEnabled(session)) {
            return new Rejected(SESSION, "V2 execution is disabled");
        }
        if (adaptiveJoin) {
            // the control plane places every task up front, but an adaptive join chooses its stages while the query runs
            return new Rejected(PLAN, "Adaptive join");
        }
        if (selectableNodes.isEmpty()) {
            return new Rejected(NODE, "No worker nodes available");
        }

        List<SubPlan> subPlans = topologicalOrder(root);
        for (SubPlan subPlan : subPlans) {
            Optional<String> reason = unsupportedFragment(subPlan.getFragment());
            if (reason.isPresent()) {
                return new Rejected(PLAN, reason.get());
            }
        }

        // the consumer index of every remote source that reads a fragment
        Map<PlanFragmentId, Map<PlanNodeId, Integer>> consumers = new LinkedHashMap<>();
        for (SubPlan subPlan : subPlans) {
            for (RemoteSourceNode remoteSource : subPlan.getFragment().getRemoteSourceNodes()) {
                for (PlanFragmentId sourceFragment : remoteSource.getSourceFragmentIds()) {
                    Map<PlanNodeId, Integer> fragmentConsumers = consumers.computeIfAbsent(sourceFragment, _ -> new LinkedHashMap<>());
                    if (fragmentConsumers.putIfAbsent(remoteSource.getId(), fragmentConsumers.size()) != null) {
                        return new Rejected(PLAN, "Duplicate remote source " + remoteSource.getId());
                    }
                    // the output buffers of V2 tasks wait for their slowest consumer, so consumers that wait for each other
                    // would never finish
                    if (fragmentConsumers.size() > 1) {
                        return new Rejected(PLAN, "Fragment " + sourceFragment + " has multiple consumers");
                    }
                }
            }
        }

        // place the tasks of every stage
        Map<PartitioningKey, NodePartitionMap> partitionMaps = new HashMap<>();
        Map<PlanFragmentId, List<InternalNode>> taskNodes = new HashMap<>();
        Map<PlanFragmentId, BucketToPartition> inputPartitioning = new HashMap<>();
        for (SubPlan subPlan : subPlans) {
            PlanFragment fragment = subPlan.getFragment();
            PartitioningHandle partitioning = fragment.getPartitioning();
            if (partitioning.equals(SOURCE_DISTRIBUTION)) {
                taskNodes.put(fragment.getId(), selectableNodes);
                inputPartitioning.put(fragment.getId(), SINGLE_PARTITION);
                continue;
            }
            int partitionCount = fragment.getPartitionCount().orElseGet(() -> getMaxHashPartitionCount(session));
            NodePartitionMap partitionMap = partitionMaps.computeIfAbsent(
                    new PartitioningKey(partitioning, partitionCount),
                    key -> nodePartitioningManager.getNodePartitioningMap(session, key.handle(), key.partitionCount()));
            List<InternalNode> nodes = partitionMap.getPartitionToNode();
            if (nodes.isEmpty()) {
                return new Rejected(NODE, "No worker nodes available");
            }
            if (fragment.getId().equals(root.getFragment().getId()) && partitioning.equals(SINGLE_DISTRIBUTION) && selectableNodes.contains(currentNode)) {
                // read the results of the query without a network hop when the coordinator runs tasks; other single
                // node stages, such as a global window, keep the node the partitioning chose
                nodes = ImmutableList.of(currentNode);
            }
            taskNodes.put(fragment.getId(), nodes);
            inputPartitioning.put(fragment.getId(), partitionMap.getBucketToPartition());
        }

        // the output partitioning of every fragment is the input partitioning of its consumers
        Map<PlanFragmentId, BucketToPartition> outputPartitioning = new HashMap<>();
        outputPartitioning.put(root.getFragment().getId(), SINGLE_PARTITION);
        for (SubPlan subPlan : subPlans) {
            BucketToPartition bucketToPartition = inputPartitioning.get(subPlan.getFragment().getId());
            for (SubPlan child : subPlan.getChildren()) {
                PlanFragment childFragment = child.getFragment();
                BucketToPartition existing = outputPartitioning.putIfAbsent(childFragment.getId(), bucketToPartition);
                if (existing != null &&
                        !childFragment.getOutputPartitioningScheme().getPartitioning().getHandle().equals(FIXED_BROADCAST_DISTRIBUTION) &&
                        !Arrays.equals(existing.bucketToPartition(), bucketToPartition.bucketToPartition())) {
                    return new Rejected(PLAN, "Consumers of fragment " + childFragment.getId() + " use different partitioning");
                }
            }
        }

        Set<InternalNode> usedNodes = new LinkedHashSet<>();
        ImmutableList.Builder<StagePlan> stages = ImmutableList.builder();
        for (SubPlan subPlan : subPlans) {
            PlanFragment fragment = subPlan.getFragment();
            BucketToPartition bucketToPartition = outputPartitioning.get(fragment.getId());
            OptionalInt skewedBucketCount = getSkewedBucketCount(session, fragment.getOutputPartitioningScheme(), bucketToPartition, nodePartitioningManager);
            PlanFragment taskFragment = fragment.withOutputPartitioning(Optional.of(bucketToPartition.bucketToPartition()), skewedBucketCount, false);
            taskFragment = taskFragment.withRoot(SimplePlanRewriter.rewriteWith(
                    new LocalExchangePartitionRewriter(handle -> nodePartitioningManager.getBucketCount(session, handle)),
                    taskFragment.getRoot()));

            if (V2LocalExecutionPlanner.prepare(session, taskFragment) instanceof Declined(String reason)) {
                return new Rejected(PLAN, "Fragment " + fragment.getId() + ": " + reason);
            }

            Map<PlanNodeId, Integer> fragmentConsumers = consumers.getOrDefault(fragment.getId(), ImmutableMap.of());
            int consumerCount = Math.max(1, fragmentConsumers.size());
            PipelinedOutputBuffers outputBuffers = outputBuffers(fragment, bucketToPartition, consumerCount, fragmentConsumers, subPlans, taskNodes);

            Map<PlanNodeId, Map<StageId, Integer>> sources = new LinkedHashMap<>();
            for (RemoteSourceNode remoteSource : fragment.getRemoteSourceNodes()) {
                Map<StageId, Integer> sourceStages = new LinkedHashMap<>();
                for (PlanFragmentId sourceFragment : remoteSource.getSourceFragmentIds()) {
                    sourceStages.put(stageId(session, sourceFragment), consumers.get(sourceFragment).get(remoteSource.getId()));
                }
                sources.put(remoteSource.getId(), sourceStages);
            }

            List<InternalNode> nodes = taskNodes.get(fragment.getId());
            usedNodes.addAll(nodes);
            stages.add(new StagePlan(
                    stageId(session, fragment.getId()),
                    taskFragment,
                    nodes,
                    subPlan.getChildren().stream()
                            .map(child -> stageId(session, child.getFragment().getId()))
                            .collect(toImmutableList()),
                    outputBuffers,
                    sources,
                    consumerCount));
        }

        // every node must keep a control session that runs V2 tasks
        if (!channels.awaitReady(usedNodes, readyWait)) {
            for (InternalNode node : usedNodes) {
                WorkerChannel channel = channels.channel(node);
                if (!channel.isReady()) {
                    // the reason of the channel names the node
                    return new Rejected(NODE, channel.unavailableReason().orElseGet(() -> "Node %s has no control session".formatted(node.getNodeIdentifier())));
                }
            }
        }
        return new Admitted(new QueryPlan(stageId(session, root.getFragment().getId()), stages.build()));
    }

    private static PipelinedOutputBuffers outputBuffers(
            PlanFragment fragment,
            BucketToPartition bucketToPartition,
            int consumerCount,
            Map<PlanNodeId, Integer> fragmentConsumers,
            List<SubPlan> subPlans,
            Map<PlanFragmentId, List<InternalNode>> taskNodes)
    {
        PartitioningHandle handle = fragment.getOutputPartitioningScheme().getPartitioning().getHandle();
        ImmutableMap.Builder<OutputBufferId, Integer> buffers = ImmutableMap.builder();
        PipelinedOutputBuffers outputBuffers;
        if (handle.equals(FIXED_BROADCAST_DISTRIBUTION)) {
            // each task of every consumer reads all pages from its own buffer
            for (SubPlan subPlan : subPlans) {
                for (RemoteSourceNode remoteSource : subPlan.getFragment().getRemoteSourceNodes()) {
                    Integer consumer = fragmentConsumers.get(remoteSource.getId());
                    if (consumer == null || !remoteSource.getSourceFragmentIds().contains(fragment.getId())) {
                        continue;
                    }
                    int tasks = taskNodes.get(subPlan.getFragment().getId()).size();
                    for (int partition = 0; partition < tasks; partition++) {
                        buffers.put(new OutputBufferId(partition * consumerCount + consumer), BROADCAST_PARTITION_ID);
                    }
                }
            }
            outputBuffers = PipelinedOutputBuffers.createInitial(BROADCAST);
        }
        else {
            int partitionCount = Ints.max(bucketToPartition.bucketToPartition()) + 1;
            for (int partition = 0; partition < partitionCount; partition++) {
                for (int consumer = 0; consumer < consumerCount; consumer++) {
                    buffers.put(new OutputBufferId(partition * consumerCount + consumer), partition);
                }
            }
            outputBuffers = PipelinedOutputBuffers.createInitial(handle);
        }
        return outputBuffers.withBuffers(buffers.buildOrThrow()).withNoMoreBufferIds();
    }

    private static Optional<String> unsupportedFragment(PlanFragment fragment)
    {
        if (searchFrom(fragment.getRoot())
                .whereIsInstanceOfAny(
                        TableWriterNode.class,
                        TableFinishNode.class,
                        MergeWriterNode.class,
                        TableExecuteNode.class,
                        SimpleTableExecuteNode.class,
                        TableDeleteNode.class,
                        TableUpdateNode.class,
                        StatisticsWriterNode.class)
                .matches()) {
            return Optional.of("Query is not read only");
        }
        if (searchFrom(fragment.getRoot()).whereIsInstanceOfAny(ExplainAnalyzeNode.class).matches()) {
            return Optional.of("EXPLAIN ANALYZE is not supported");
        }
        PartitioningHandle partitioning = fragment.getPartitioning();
        if (!partitioning.equals(SOURCE_DISTRIBUTION) && !FIXED_PARTITIONINGS.contains(partitioning)) {
            return Optional.of("Unsupported partitioning " + partitioning);
        }
        if (partitioning.equals(SOURCE_DISTRIBUTION) && fragment.getPartitionedSources().isEmpty()) {
            return Optional.of("Source distributed fragment without table scans");
        }
        if (!partitioning.equals(SOURCE_DISTRIBUTION) && !fragment.getPartitionedSources().isEmpty()) {
            return Optional.of("Bucketed table scan");
        }
        if (!fragment.getRemoteSourceNodes().isEmpty() &&
                searchFrom(fragment.getRoot()).where(node -> node instanceof TableScanNode scan && scan.getTable().catalogHandle().getType().isInternal()).matches()) {
            // the splits of system tables are pinned to nodes, such as the coordinator, that may run no task, and a stage that
            // reads other stages cannot add a task for them, as the output buffers of the stages it reads are known up front
            return Optional.of("Scan of a system table in a stage that reads other stages");
        }
        PartitioningHandle output = fragment.getOutputPartitioningScheme().getPartitioning().getHandle();
        if (!OUTPUT_PARTITIONINGS.contains(output)) {
            return Optional.of("Unsupported output partitioning " + output);
        }
        return Optional.empty();
    }

    private static List<SubPlan> topologicalOrder(SubPlan root)
    {
        List<SubPlan> subPlans = ImmutableList.copyOf(Traverser.forGraph(SubPlan::getChildren).breadthFirst(root));
        int edgeCount = subPlans.stream().mapToInt(subPlan -> subPlan.getChildren().size()).sum();
        if (edgeCount == subPlans.size() - 1) {
            return subPlans;
        }
        // Some fragments are shared by several consumers. Reverse depth first post order
        // places every consumer before the fragments it reads.
        return ImmutableList.copyOf(Traverser.forGraph(SubPlan::getChildren).depthFirstPostOrder(root)).reverse();
    }

    static StageId stageId(Session session, PlanFragmentId fragmentId)
    {
        return new StageId(session.getQueryId(), parseInt(fragmentId.toString()));
    }

    private record PartitioningKey(PartitioningHandle handle, int partitionCount) {}
}
