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
package io.trino.execution.scheduler.faulttolerant;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ListMultimap;
import io.trino.connector.CatalogHandle;
import io.trino.exchange.SpoolingExchangeInput;
import io.trino.execution.scheduler.StableHostAddressProvider;
import io.trino.metadata.Split;
import io.trino.spi.HostAddress;
import io.trino.spi.SplitWeight;
import io.trino.spi.exchange.ExchangeSourceHandle;
import io.trino.split.RemoteSplit;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static io.trino.operator.ExchangeOperator.REMOTE_CATALOG_HANDLE;
import static java.lang.Math.ceil;
import static java.lang.Math.min;
import static java.lang.Math.round;
import static java.util.Objects.requireNonNull;

class ArbitraryDistributionSplitAssigner
        implements SplitAssigner
{
    private final Optional<CatalogHandle> catalogRequirement;
    private final Set<PlanNodeId> partitionedSources;
    private final Set<PlanNodeId> replicatedSources;
    private final Set<PlanNodeId> allSources;
    private final int adaptiveGrowthPeriod;
    private final double adaptiveGrowthFactor;
    private final long minTargetPartitionSizeInBytes;
    private final long maxTargetPartitionSizeInBytes;
    private final long standardSplitSizeInBytes;
    private final int maxTaskSplitCount;
    // the number of partitions the stage is spread over before partitions are filled up to the target size; 1 disables spreading
    private final int minTaskCount;
    private final StableHostAddressProvider stableHostAddressProvider;

    private int nextPartitionId;
    private int adaptiveCounter;
    private long targetPartitionSizeInBytes;
    private long roundedTargetPartitionSizeInBytes;
    private final List<PartitionAssignment> allAssignments = new ArrayList<>();
    private final Map<NodeRequirements, List<PartitionAssignment>> openAssignments = new HashMap<>();

    private final Set<PlanNodeId> completedSources = new HashSet<>();

    private final ListMultimap<PlanNodeId, Split> replicatedSplits = ArrayListMultimap.create();
    private boolean noMoreReplicatedSplits;

    ArbitraryDistributionSplitAssigner(
            Optional<CatalogHandle> catalogRequirement,
            Set<PlanNodeId> partitionedSources,
            Set<PlanNodeId> replicatedSources,
            int adaptiveGrowthPeriod,
            double adaptiveGrowthFactor,
            long minTargetPartitionSizeInBytes,
            long maxTargetPartitionSizeInBytes,
            long standardSplitSizeInBytes,
            int maxTaskSplitCount,
            int minTaskCount,
            StableHostAddressProvider stableHostAddressProvider)
    {
        this.catalogRequirement = requireNonNull(catalogRequirement, "catalogRequirement is null");
        this.partitionedSources = ImmutableSet.copyOf(requireNonNull(partitionedSources, "partitionedSources is null"));
        this.replicatedSources = ImmutableSet.copyOf(requireNonNull(replicatedSources, "replicatedSources is null"));
        allSources = ImmutableSet.<PlanNodeId>builder()
                .addAll(partitionedSources)
                .addAll(replicatedSources)
                .build();
        this.adaptiveGrowthPeriod = adaptiveGrowthPeriod;
        this.adaptiveGrowthFactor = adaptiveGrowthFactor;
        this.minTargetPartitionSizeInBytes = minTargetPartitionSizeInBytes;
        this.maxTargetPartitionSizeInBytes = maxTargetPartitionSizeInBytes;
        this.standardSplitSizeInBytes = standardSplitSizeInBytes;
        this.maxTaskSplitCount = maxTaskSplitCount;
        checkArgument(minTaskCount > 0, "minTaskCount must be positive: %s", minTaskCount);
        this.minTaskCount = minTaskCount;
        this.stableHostAddressProvider = requireNonNull(stableHostAddressProvider, "stableHostAddressProvider is null");

        this.targetPartitionSizeInBytes = minTargetPartitionSizeInBytes;
        this.roundedTargetPartitionSizeInBytes = minTargetPartitionSizeInBytes;
    }

    @Override
    public AssignmentResult assign(PlanNodeId planNodeId, ListMultimap<Integer, Split> splits, boolean noMoreSplits)
    {
        for (Split split : splits.values()) {
            Optional<CatalogHandle> splitCatalogRequirement = Optional.of(split.getCatalogHandle())
                    .filter(catalog -> !catalog.getType().isInternal() && !catalog.equals(REMOTE_CATALOG_HANDLE));
            checkArgument(
                    catalogRequirement.isEmpty() || catalogRequirement.equals(splitCatalogRequirement),
                    "unexpected split catalog requirement: %s",
                    splitCatalogRequirement);
        }
        if (replicatedSources.contains(planNodeId)) {
            return assignReplicatedSplits(planNodeId, ImmutableList.copyOf(splits.values()), noMoreSplits);
        }
        return assignPartitionedSplits(planNodeId, ImmutableList.copyOf(splits.values()), noMoreSplits);
    }

    @Override
    public AssignmentResult finish()
    {
        checkState(!allAssignments.isEmpty(), "allAssignments is not expected to be empty");
        return AssignmentResult.builder().build();
    }

    private AssignmentResult assignReplicatedSplits(PlanNodeId planNodeId, List<Split> splits, boolean noMoreSplits)
    {
        AssignmentResult.Builder assignment = AssignmentResult.builder();
        replicatedSplits.putAll(planNodeId, splits);
        for (PartitionAssignment partitionAssignment : allAssignments) {
            assignment.updatePartition(new PartitionUpdate(
                    partitionAssignment.getPartitionId(),
                    planNodeId,
                    false,
                    singleSourcePartition(splits),
                    noMoreSplits));
        }
        if (noMoreSplits) {
            completedSources.add(planNodeId);
            if (completedSources.containsAll(replicatedSources)) {
                noMoreReplicatedSplits = true;
            }
        }
        if (noMoreReplicatedSplits) {
            for (PartitionAssignment partitionAssignment : allAssignments) {
                if (partitionAssignment.isFull()) {
                    assignment.sealPartition(partitionAssignment.getPartitionId());
                }
            }
        }
        if (completedSources.containsAll(allSources)) {
            if (allAssignments.isEmpty()) {
                // at least a single partition is expected to be created
                allAssignments.add(new PartitionAssignment(0));
                assignment.addPartition(new Partition(0, new NodeRequirements(catalogRequirement, Optional.empty(), true)));
                for (PlanNodeId replicatedSourceId : replicatedSources) {
                    assignment.updatePartition(new PartitionUpdate(
                            0,
                            replicatedSourceId,
                            false,
                            singleSourcePartition(replicatedSplits.get(replicatedSourceId)),
                            true));
                }
                for (PlanNodeId partitionedSourceId : partitionedSources) {
                    assignment.updatePartition(new PartitionUpdate(
                            0,
                            partitionedSourceId,
                            false,
                            ImmutableListMultimap.of(),
                            true));
                }
                assignment.sealPartition(0);
            }
            else {
                for (PartitionAssignment partitionAssignment : allAssignments) {
                    // set noMoreSplits for partitioned sources
                    if (!partitionAssignment.isFull()) {
                        for (PlanNodeId partitionedSourceNodeId : partitionedSources) {
                            assignment.updatePartition(new PartitionUpdate(
                                    partitionAssignment.getPartitionId(),
                                    partitionedSourceNodeId,
                                    false,
                                    singleSourcePartition(ImmutableList.of()),
                                    true));
                        }
                        // seal partition
                        assignment.sealPartition(partitionAssignment.getPartitionId());
                    }
                }
            }
            replicatedSplits.clear();
            // no more partitions will be created
            assignment.setNoMorePartitions();
        }
        return assignment.build();
    }

    private ListMultimap<Integer, Split> singleSourcePartition(List<Split> splits)
    {
        ImmutableListMultimap.Builder<Integer, Split> builder = ImmutableListMultimap.builder();
        builder.putAll(0, splits);
        return builder.build();
    }

    private AssignmentResult assignPartitionedSplits(PlanNodeId planNodeId, List<Split> splits, boolean noMoreSplits)
    {
        AssignmentResult.Builder assignment = AssignmentResult.builder();

        for (Split split : splits) {
            NodeRequirements nodeRequirements = getNodeRequirements(split);
            long splitSizeInBytes = getSplitSizeInBytes(split);
            PartitionAssignment partitionAssignment = selectPartition(assignment, nodeRequirements, splitSizeInBytes);
            assignment.updatePartition(new PartitionUpdate(
                    partitionAssignment.getPartitionId(),
                    planNodeId,
                    true,
                    singleSourcePartition(ImmutableList.of(split)),
                    false));
            partitionAssignment.assignSplit(splitSizeInBytes);
        }

        if (noMoreSplits) {
            completedSources.add(planNodeId);
        }

        if (completedSources.containsAll(allSources)) {
            if (allAssignments.isEmpty()) {
                // at least a single partition is expected to be created
                allAssignments.add(new PartitionAssignment(0));
                assignment.addPartition(new Partition(0, new NodeRequirements(catalogRequirement, Optional.empty(), true)));
                for (PlanNodeId replicatedSourceId : replicatedSources) {
                    assignment.updatePartition(new PartitionUpdate(
                            0,
                            replicatedSourceId,
                            false,
                            singleSourcePartition(replicatedSplits.get(replicatedSourceId)),
                            true));
                }
                for (PlanNodeId partitionedSourceId : partitionedSources) {
                    assignment.updatePartition(new PartitionUpdate(
                            0,
                            partitionedSourceId,
                            false,
                            ImmutableListMultimap.of(),
                            true));
                }

                assignment.sealPartition(0);
            }
            else {
                for (List<PartitionAssignment> openPartitions : openAssignments.values()) {
                    for (PartitionAssignment partitionAssignment : openPartitions) {
                        closePartition(assignment, partitionAssignment);
                    }
                }
                openAssignments.clear();
            }
            replicatedSplits.clear();
            // no more partitions will be created
            assignment.setNoMorePartitions();
        }

        return assignment.build();
    }

    private PartitionAssignment selectPartition(AssignmentResult.Builder assignment, NodeRequirements nodeRequirements, long splitSizeInBytes)
    {
        List<PartitionAssignment> openPartitions = openAssignments.computeIfAbsent(nodeRequirements, _ -> new ArrayList<>());
        boolean spreading = allAssignments.size() < minTaskCount;
        Optional<PartitionAssignment> openPartition = selectOpenPartition(openPartitions, splitSizeInBytes, roundedTargetPartitionSizeInBytes, maxTaskSplitCount, spreading, standardSplitSizeInBytes);
        if (openPartition.isPresent()) {
            return openPartition.get();
        }
        // open partitions which cannot accept the split are full
        Iterator<PartitionAssignment> iterator = openPartitions.iterator();
        while (iterator.hasNext()) {
            PartitionAssignment partitionAssignment = iterator.next();
            if (!partitionAssignment.canAccept(splitSizeInBytes, roundedTargetPartitionSizeInBytes, maxTaskSplitCount)) {
                closePartition(assignment, partitionAssignment);
                iterator.remove();
                recordFullPartition();
            }
        }
        return createPartition(assignment, nodeRequirements, openPartitions);
    }

    /**
     * Selects the open partition to assign a split to: the least loaded one which can accept the split, the first one on a tie.
     * Returns empty if the split goes to a new partition, either because no open partition can accept the split, or because
     * the stage is spreading and the least loaded open partition already holds a standard split worth of data.
     */
    @VisibleForTesting
    static Optional<PartitionAssignment> selectOpenPartition(
            List<PartitionAssignment> openPartitions,
            long splitSizeInBytes,
            long targetPartitionSizeInBytes,
            int maxTaskSplitCount,
            boolean spreading,
            long standardSplitSizeInBytes)
    {
        PartitionAssignment leastLoaded = null;
        for (PartitionAssignment partitionAssignment : openPartitions) {
            if (partitionAssignment.canAccept(splitSizeInBytes, targetPartitionSizeInBytes, maxTaskSplitCount)
                    && (leastLoaded == null || partitionAssignment.getAssignedDataSizeInBytes() < leastLoaded.getAssignedDataSizeInBytes())) {
                leastLoaded = partitionAssignment;
            }
        }
        if (leastLoaded == null || (spreading && leastLoaded.getAssignedDataSizeInBytes() >= standardSplitSizeInBytes)) {
            return Optional.empty();
        }
        return Optional.of(leastLoaded);
    }

    private PartitionAssignment createPartition(AssignmentResult.Builder assignment, NodeRequirements nodeRequirements, List<PartitionAssignment> openPartitions)
    {
        PartitionAssignment partitionAssignment = new PartitionAssignment(nextPartitionId++);
        allAssignments.add(partitionAssignment);
        openPartitions.add(partitionAssignment);
        assignment.addPartition(new Partition(
                partitionAssignment.getPartitionId(),
                nodeRequirements));

        for (PlanNodeId replicatedSourceId : replicatedSources) {
            assignment.updatePartition(new PartitionUpdate(
                    partitionAssignment.getPartitionId(),
                    replicatedSourceId,
                    false,
                    singleSourcePartition(replicatedSplits.get(replicatedSourceId)),
                    completedSources.contains(replicatedSourceId)));
        }
        return partitionAssignment;
    }

    /**
     * Sets noMoreSplits for the partitioned sources of the partition. The partition is sealed once the replicated sources are complete.
     */
    private void closePartition(AssignmentResult.Builder assignment, PartitionAssignment partitionAssignment)
    {
        partitionAssignment.setFull(true);
        for (PlanNodeId partitionedSourceNodeId : partitionedSources) {
            assignment.updatePartition(new PartitionUpdate(
                    partitionAssignment.getPartitionId(),
                    partitionedSourceNodeId,
                    false,
                    ImmutableListMultimap.of(),
                    true));
        }
        if (completedSources.containsAll(replicatedSources)) {
            assignment.sealPartition(partitionAssignment.getPartitionId());
        }
    }

    private void recordFullPartition()
    {
        adaptiveCounter++;
        if (adaptiveCounter >= adaptiveGrowthPeriod) {
            targetPartitionSizeInBytes = (long) min(maxTargetPartitionSizeInBytes, ceil(targetPartitionSizeInBytes * adaptiveGrowthFactor));
            // round to a multiple of minTargetPartitionSizeInBytes so work will be evenly distributed among drivers of a task
            roundedTargetPartitionSizeInBytes = round(targetPartitionSizeInBytes * 1.0 / minTargetPartitionSizeInBytes) * minTargetPartitionSizeInBytes;
            verify(roundedTargetPartitionSizeInBytes > 0, "roundedTargetPartitionSizeInBytes %s not positive", roundedTargetPartitionSizeInBytes);
            adaptiveCounter = 0;
        }
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("catalogRequirement", catalogRequirement)
                .add("partitionedSources", partitionedSources)
                .add("replicatedSources", replicatedSources)
                .add("allSources", allSources)
                .add("adaptiveGrowthPeriod", adaptiveGrowthPeriod)
                .add("adaptiveGrowthFactor", adaptiveGrowthFactor)
                .add("minTargetPartitionSizeInBytes", minTargetPartitionSizeInBytes)
                .add("maxTargetPartitionSizeInBytes", maxTargetPartitionSizeInBytes)
                .add("standardSplitSizeInBytes", standardSplitSizeInBytes)
                .add("maxTaskSplitCount", maxTaskSplitCount)
                .add("minTaskCount", minTaskCount)
                .add("nextPartitionId", nextPartitionId)
                .add("adaptiveCounter", adaptiveCounter)
                .add("targetPartitionSizeInBytes", targetPartitionSizeInBytes)
                .add("roundedTargetPartitionSizeInBytes", roundedTargetPartitionSizeInBytes)
                .add("allAssignments", allAssignments)
                .add("openAssignments", openAssignments)
                .add("completedSources", completedSources)
                .add("replicatedSplits.size()", replicatedSplits.size())
                .add("noMoreReplicatedSplits", noMoreReplicatedSplits)
                .toString();
    }

    /**
     * Ranks the desirability of selecting a node for the next split assignment.  Lower is better.
     */
    private long rank(HostAddress address)
    {
        // The node-to-split map can have two entries for this address: one for remotely accessible splits and one for non remotely accessible splits.
        List<PartitionAssignment> flexEntries = openAssignments.getOrDefault(new NodeRequirements(catalogRequirement, Optional.of(address), true), ImmutableList.of());
        List<PartitionAssignment> rigidEntries = openAssignments.getOrDefault(new NodeRequirements(catalogRequirement, Optional.of(address), false), ImmutableList.of());
        if (flexEntries.isEmpty() && rigidEntries.isEmpty()) {
            return -1; // Most desirable: an unassigned node.
        }
        // The more data assigned to this node, the less desirable it is.
        return assignedDataSizeInBytes(flexEntries) + assignedDataSizeInBytes(rigidEntries);
    }

    private static long assignedDataSizeInBytes(List<PartitionAssignment> partitionAssignments)
    {
        long result = 0;
        for (PartitionAssignment partitionAssignment : partitionAssignments) {
            result += partitionAssignment.getAssignedDataSizeInBytes();
        }
        return result;
    }

    private NodeRequirements getNodeRequirements(Split split)
    {
        List<HostAddress> preferredAddresses = split.getConnectorSplit().getAffinityKey()
                .map(stableHostAddressProvider::getHosts)
                .orElseGet(split::getAddresses);
        if (preferredAddresses.isEmpty()) {
            checkArgument(split.isRemotelyAccessible(), "split is not remotely accessible but the list of hosts is empty: %s", split);
            return new NodeRequirements(catalogRequirement, Optional.empty(), true);
        }
        HostAddress selectedAddress = preferredAddresses.stream()
                .min(Comparator.comparingLong(this::rank))
                .orElseThrow();
        return new NodeRequirements(catalogRequirement, Optional.of(selectedAddress), split.isRemotelyAccessible());
    }

    private long getSplitSizeInBytes(Split split)
    {
        if (split.getCatalogHandle().equals(REMOTE_CATALOG_HANDLE)) {
            RemoteSplit remoteSplit = (RemoteSplit) split.getConnectorSplit();
            SpoolingExchangeInput exchangeInput = (SpoolingExchangeInput) remoteSplit.getExchangeInput();
            long size = 0;
            for (ExchangeSourceHandle handle : exchangeInput.getExchangeSourceHandles()) {
                size += handle.getDataSizeInBytes();
            }
            return size;
        }
        return round(((split.getSplitWeight().getRawValue() * 1.0) / SplitWeight.standard().getRawValue()) * standardSplitSizeInBytes);
    }

    @VisibleForTesting
    static class PartitionAssignment
    {
        private final int partitionId;
        private long assignedDataSizeInBytes;
        private int assignedSplitCount;
        private boolean full;

        PartitionAssignment(int partitionId)
        {
            this.partitionId = partitionId;
        }

        public int getPartitionId()
        {
            return partitionId;
        }

        public void assignSplit(long sizeInBytes)
        {
            assignedDataSizeInBytes += sizeInBytes;
            assignedSplitCount++;
        }

        public long getAssignedDataSizeInBytes()
        {
            return assignedDataSizeInBytes;
        }

        public int getAssignedSplitCount()
        {
            return assignedSplitCount;
        }

        public boolean canAccept(long splitSizeInBytes, long targetPartitionSizeInBytes, int maxTaskSplitCount)
        {
            return assignedDataSizeInBytes + splitSizeInBytes <= targetPartitionSizeInBytes
                    && assignedSplitCount + 1 <= maxTaskSplitCount;
        }

        public boolean isFull()
        {
            return full;
        }

        public void setFull(boolean full)
        {
            this.full = full;
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("partitionId", partitionId)
                    .add("assignedDataSizeInBytes", assignedDataSizeInBytes)
                    .add("assignedSplitCount", assignedSplitCount)
                    .add("full", full)
                    .toString();
        }
    }
}
