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
package io.trino.sql.planner.runtimeconstraint;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableSet;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.UnaryOperator;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.CLOSED;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.DISABLED;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.PENDING;
import static java.util.Objects.requireNonNull;

/// The coordinator's end of one query's runtime constraints. Each source that the tasks of a stage register forms a group,
/// which unions the contribution of every partition of the stage, bounded by the source's budget, and publishes the union
/// as the FINAL snapshot of each of the source's constraints once the stage can schedule no more tasks and every one of its
/// partitions contributed. Every failure resolves the group's constraints DISABLED, so their consumers let every row pass:
/// a contribution that cannot be fetched, a stage whose tasks finished with a partition short, a source registered with a
/// different contract, and values that would take the query past its limit or the coordinator past the limit it shares
/// among all its queries.
///
/// Both limits count every byte the coordinator holds for the query's constraints: the contributions of sources not yet
/// registered, and each group's union. A group takes over what is held for its source's contributions when the source
/// registers, and keeps it until it has merged them all into its union. Once published, a group holds its union only in the
/// form in which the coordinator serves it to the tasks, as `publishedForm` produces it, one copy that every constraint of
/// the group shares. While it produces that form, the coordinator briefly holds both, so for that moment it can pass its
/// limits by one union. A query runs without retries, so each task contributes once and its contribution is committed as it
/// arrives, or once its source registers.
@ThreadSafe
public final class RuntimeConstraintHub
        implements AutoCloseable
{
    private static final long GENERATION = 0;

    private final long maxRetainedBytes;
    private final long maxTotalRetainedBytes;
    private final RuntimeConstraintMemoryLimit coordinatorLimit;
    private final RuntimeConstraintStats stats;
    private final UnaryOperator<RuntimeConstraintPayload> publishedForm;

    @GuardedBy("this")
    private final Map<ProducerGroupId, Group> groups = new HashMap<>();
    @GuardedBy("this")
    private final Map<ProducerBindingId, Group> bindings = new HashMap<>();
    @GuardedBy("this")
    private final Map<RuntimeConstraintId, Group> constraintGroups = new HashMap<>();
    @GuardedBy("this")
    private final Map<RuntimeConstraintId, RuntimeConstraintSnapshot> snapshots = new HashMap<>();
    @GuardedBy("this")
    private final Map<RuntimeConstraintId, List<CompletableFuture<RuntimeConstraintSnapshot>>> waiters = new HashMap<>();
    // contributions that arrived before their source was registered
    @GuardedBy("this")
    private final Map<ProducerBindingId, List<PendingContribution>> pendingContributions = new HashMap<>();
    @GuardedBy("this")
    private final Map<ProducerBindingId, Long> pendingContributionBytes = new HashMap<>();
    @GuardedBy("this")
    private final Set<ProducerBindingId> overLimitBindings = new HashSet<>();
    @GuardedBy("this")
    private final Map<PlanFragmentId, Set<Integer>> sealedStages = new HashMap<>();
    @GuardedBy("this")
    private final Set<TaskId> undeliverableTasks = new HashSet<>();
    @GuardedBy("this")
    private final Map<TaskId, Long> acceptedContributionSequences = new HashMap<>();
    // the final contribution sequence of each finished task until its contributions all arrived
    @GuardedBy("this")
    private final Map<TaskId, Long> finishedTaskFinalSequences = new HashMap<>();
    // the partitions of each stage whose task finished and whose contributions all arrived
    @GuardedBy("this")
    private final Map<PlanFragmentId, Set<Integer>> drainedPartitions = new HashMap<>();
    @GuardedBy("this")
    private long retainedBytes;
    @GuardedBy("this")
    private boolean closed;

    /// `maxRetainedBytes` is the budget of a source that declares none, `maxTotalRetainedBytes` limits everything the
    /// coordinator holds for the query's constraints, `coordinatorLimit` and `stats` are shared with the hubs of every other
    /// query, and `publishedForm` turns a union into the form the coordinator serves it from.
    public RuntimeConstraintHub(
            long maxRetainedBytes,
            long maxTotalRetainedBytes,
            RuntimeConstraintMemoryLimit coordinatorLimit,
            RuntimeConstraintStats stats,
            UnaryOperator<RuntimeConstraintPayload> publishedForm)
    {
        checkArgument(maxRetainedBytes >= 0, "maxRetainedBytes is negative");
        checkArgument(maxTotalRetainedBytes >= 0, "maxTotalRetainedBytes is negative");
        this.maxRetainedBytes = maxRetainedBytes;
        this.maxTotalRetainedBytes = maxTotalRetainedBytes;
        this.coordinatorLimit = requireNonNull(coordinatorLimit, "coordinatorLimit is null");
        this.stats = requireNonNull(stats, "stats is null");
        this.publishedForm = requireNonNull(publishedForm, "publishedForm is null");
    }

    public static ProducerGroupId dynamicGroupId(PlanNodeId sourceId, Optional<String> discriminator)
    {
        return new ProducerGroupId(dynamicSourceKey(sourceId, discriminator));
    }

    public static ProducerBindingId dynamicBindingId(PlanNodeId sourceId, Optional<String> discriminator)
    {
        return new ProducerBindingId(dynamicSourceKey(sourceId, discriminator));
    }

    private static String dynamicSourceKey(PlanNodeId sourceId, Optional<String> discriminator)
    {
        requireNonNull(sourceId, "sourceId is null");
        requireNonNull(discriminator, "discriminator is null");
        // a discriminator has no underscore, so the keys of a node's sources never collide with each other or with another node's
        return discriminator
                .map(value -> "operator:" + value + "_" + sourceId)
                .orElseGet(() -> "operator_" + sourceId);
    }

    /// Registers a source that a task of the stage reported. Every task of the stage registers the same source, and a source
    /// registered again with a different contract, or whose constraint another source produces, is disabled.
    public void registerSource(TaskId taskId, RuntimeConstraintWiringReport.Source source)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(source, "source is null");
        List<Completion> completions = new ArrayList<>();
        synchronized (this) {
            if (closed) {
                return;
            }
            PlanFragmentId fragmentId = fragmentId(taskId);
            ProducerGroupId groupId = dynamicGroupId(source.sourceId(), source.discriminator());
            ProducerBindingId bindingId = dynamicBindingId(source.sourceId(), source.discriminator());
            Group group = groups.get(groupId);
            if (group == null) {
                group = new Group(fragmentId, source, source.maxRetainedBytes().orElse(maxRetainedBytes));
                groups.put(groupId, group);
                bindings.put(bindingId, group);
                boolean conflict = false;
                for (RuntimeConstraintId constraintId : source.constraintIds()) {
                    snapshots.putIfAbsent(constraintId, RuntimeConstraintSnapshot.pending(constraintId, GENERATION));
                    Group existing = constraintGroups.putIfAbsent(constraintId, group);
                    if (existing != null) {
                        disableLocked(existing, DisableReason.CONTRACT_VIOLATION, completions);
                        conflict = true;
                    }
                }
                if (conflict) {
                    // two sources claim the constraint, so neither may publish it, nor the other constraints of either
                    disableLocked(group, DisableReason.CONTRACT_VIOLATION, completions);
                }
                group.expectedPartitions = sealedStages.get(fragmentId);
            }
            else if (!group.fragmentId.equals(fragmentId) || !group.source.equals(source)) {
                disableLocked(group, DisableReason.CONTRACT_VIOLATION, completions);
            }
            group.sourceTasks.add(taskId);

            List<PendingContribution> pending = pendingContributions.remove(bindingId);
            Long pendingBytes = pendingContributionBytes.remove(bindingId);
            if (pendingBytes != null) {
                if (group.state == GroupState.COLLECTING) {
                    // the group takes over the reservation of the contributions held for it, so the memory is never free
                    // for another query to take before the union reserves it again
                    group.retainedBytes += pendingBytes;
                }
                else {
                    releaseLocked(pendingBytes);
                }
            }
            if (overLimitBindings.remove(bindingId)) {
                disableLocked(group, DisableReason.MEMORY_LIMIT, completions);
            }
            else if (undeliverableTasks.contains(taskId)) {
                disableLocked(group, DisableReason.UNDELIVERABLE_CONTRIBUTIONS, completions);
            }
            else if (pending != null) {
                // the group keeps what it holds until every held contribution is merged, and judges the union only then,
                // so a stage whose partitions all drained before the source registered is not found short partway through
                for (PendingContribution contribution : pending) {
                    mergeLocked(group, contribution.partitionId(), contribution.payload(), group.retainedBytes, completions);
                }
            }
            evaluateLocked(group, completions);
            if (pending != null && group.state == GroupState.COLLECTING) {
                // a group still collecting settles to its union, which only releases; a published group already settled to
                // its served form, which can be larger than the union, so the held reservation covers it until then
                reserveLocked(group, group.aggregate == null ? 0 : group.aggregate.getRetainedSizeInBytes());
            }
        }
        complete(completions);
    }

    /// Accepts the contributions fetched from a task. A batch the hub cannot accept is rejected whole, before any of it is
    /// committed.
    public void acceptContributions(TaskId taskId, RuntimeConstraintContributionBatch batch)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(batch, "batch is null");
        checkArgument(batch.formatVersion() == RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION, "unsupported runtime constraint contribution version: %s", batch.formatVersion());
        for (RuntimeConstraintContribution contribution : batch.contributions()) {
            checkArgument(contribution.logicalPartitionId() == taskId.partitionId(), "contribution logical partition does not match task");
        }
        List<Completion> completions = new ArrayList<>();
        synchronized (this) {
            if (closed) {
                return;
            }
            acceptedContributionSequences.merge(taskId, batch.sequence(), Math::max);
            for (RuntimeConstraintContribution contribution : batch.contributions()) {
                Group group = bindings.get(contribution.bindingId());
                if (group != null) {
                    commitLocked(group, contribution.logicalPartitionId(), contribution.payload(), completions);
                }
                else {
                    addPendingLocked(contribution);
                }
            }
            drainFinishedTaskLocked(taskId, completions);
        }
        complete(completions);
    }

    /// The stage can schedule no more tasks, so its partitions are known.
    public void sealProducerStage(PlanFragmentId fragmentId, Set<Integer> partitions)
    {
        requireNonNull(fragmentId, "fragmentId is null");
        Set<Integer> sealedPartitions = ImmutableSet.copyOf(requireNonNull(partitions, "partitions is null"));
        List<Completion> completions = new ArrayList<>();
        synchronized (this) {
            if (closed || sealedStages.putIfAbsent(fragmentId, sealedPartitions) != null) {
                return;
            }
            for (Group group : groups.values()) {
                if (group.fragmentId.equals(fragmentId)) {
                    group.expectedPartitions = sealedPartitions;
                    evaluateLocked(group, completions);
                }
            }
        }
        complete(completions);
    }

    /// The task's contributions can no longer be fetched, so no group it produces can complete. Disables those groups,
    /// including ones whose source the task registers later.
    public void contributionsUndeliverable(TaskId taskId)
    {
        requireNonNull(taskId, "taskId is null");
        List<Completion> completions = new ArrayList<>();
        synchronized (this) {
            if (closed || !undeliverableTasks.add(taskId)) {
                return;
            }
            for (Group group : groups.values()) {
                if (group.sourceTasks.contains(taskId)) {
                    disableLocked(group, DisableReason.UNDELIVERABLE_CONTRIBUTIONS, completions);
                }
            }
        }
        complete(completions);
    }

    /// The task finished, after making the contributions up to `finalContributionSequence`. Once they all arrived, its
    /// partition can contribute nothing more, and a group still missing a partition once every partition of its stage got
    /// there can never complete, so it is disabled.
    public void taskContributionsFinished(TaskId taskId, long finalContributionSequence)
    {
        requireNonNull(taskId, "taskId is null");
        checkArgument(finalContributionSequence >= 0, "finalContributionSequence is negative");
        List<Completion> completions = new ArrayList<>();
        synchronized (this) {
            if (closed) {
                return;
            }
            finishedTaskFinalSequences.merge(taskId, finalContributionSequence, Math::max);
            drainFinishedTaskLocked(taskId, completions);
        }
        complete(completions);
    }

    /// Completes with the constraint's snapshot once it is newer than `afterVersion` or terminal. A constraint no source
    /// produces stays pending until the hub closes.
    public synchronized CompletableFuture<RuntimeConstraintSnapshot> waitForUpdate(RuntimeConstraintId constraintId, long afterVersion)
    {
        requireNonNull(constraintId, "constraintId is null");
        if (closed) {
            return CompletableFuture.completedFuture(RuntimeConstraintSnapshot.terminal(constraintId, GENERATION, afterVersion + 1, CLOSED));
        }
        RuntimeConstraintSnapshot snapshot = snapshots.computeIfAbsent(constraintId, id -> RuntimeConstraintSnapshot.pending(id, GENERATION));
        if (snapshot.version() > afterVersion || snapshot.state().isTerminal()) {
            return CompletableFuture.completedFuture(snapshot);
        }
        CompletableFuture<RuntimeConstraintSnapshot> future = new CompletableFuture<>();
        waiters.computeIfAbsent(constraintId, _ -> new ArrayList<>()).add(future);
        return future;
    }

    /// The bytes held for the query's constraints, which count toward its limit.
    @VisibleForTesting
    synchronized long getRetainedBytes()
    {
        return retainedBytes;
    }

    @Override
    public void close()
    {
        List<Completion> completions = new ArrayList<>();
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            releaseLocked(retainedBytes);
            pendingContributions.clear();
            pendingContributionBytes.clear();
            for (Group group : groups.values()) {
                group.aggregate = null;
                group.retainedBytes = 0;
            }
            for (Map.Entry<RuntimeConstraintId, RuntimeConstraintSnapshot> entry : snapshots.entrySet()) {
                RuntimeConstraintSnapshot closedSnapshot = RuntimeConstraintSnapshot.terminal(entry.getKey(), GENERATION, entry.getValue().version() + 1, CLOSED);
                entry.setValue(closedSnapshot);
                completions.add(new Completion(waiters.remove(entry.getKey()), closedSnapshot));
            }
            waiters.clear();
        }
        complete(completions);
    }

    private void addPendingLocked(RuntimeConstraintContribution contribution)
    {
        ProducerBindingId bindingId = contribution.bindingId();
        if (overLimitBindings.contains(bindingId)) {
            return;
        }
        long bytes = contribution.payload().getRetainedSizeInBytes();
        long bindingBytes = pendingContributionBytes.getOrDefault(bindingId, 0L);
        // the source's budget holds every partition's contribution, whether held apart or merged
        if (bytes > contribution.maxRetainedBytes().orElse(maxRetainedBytes) - bindingBytes || !tryReserveLocked(bytes)) {
            removePendingLocked(bindingId);
            overLimitBindings.add(bindingId);
            return;
        }
        pendingContributions.computeIfAbsent(bindingId, _ -> new ArrayList<>())
                .add(new PendingContribution(contribution.logicalPartitionId(), contribution.payload()));
        pendingContributionBytes.put(bindingId, bindingBytes + bytes);
    }

    private void removePendingLocked(ProducerBindingId bindingId)
    {
        Long bytes = pendingContributionBytes.remove(bindingId);
        if (bytes != null) {
            releaseLocked(bytes);
        }
        pendingContributions.remove(bindingId);
    }

    private void commitLocked(Group group, int partitionId, RuntimeConstraintPayload payload, List<Completion> completions)
    {
        if (mergeLocked(group, partitionId, payload, 0, completions)) {
            evaluateLocked(group, completions);
        }
    }

    /// Merges the partition's contribution into the group's union, holding at least `heldBytes` for the group, and returns
    /// whether it did. A contribution the group does not expect, or already has, is ignored.
    private boolean mergeLocked(Group group, int partitionId, RuntimeConstraintPayload payload, long heldBytes, List<Completion> completions)
    {
        if (group.state != GroupState.COLLECTING ||
                (group.expectedPartitions != null && !group.expectedPartitions.contains(partitionId)) ||
                !group.committedPartitions.add(partitionId)) {
            return false;
        }
        RuntimeConstraintPayload aggregate;
        try {
            aggregate = (group.aggregate == null ? payload : group.aggregate.union(payload)).bound(group.maxRetainedBytes);
        }
        catch (IllegalArgumentException e) {
            // partitions that do not combine are a contract violation, which fails open rather than failing the query
            disableLocked(group, DisableReason.CONTRACT_VIOLATION, completions);
            return false;
        }
        if (!reserveLocked(group, Math.max(heldBytes, aggregate.getRetainedSizeInBytes()))) {
            disableLocked(group, DisableReason.MEMORY_LIMIT, completions);
            return false;
        }
        group.aggregate = aggregate;
        return true;
    }

    private void drainFinishedTaskLocked(TaskId taskId, List<Completion> completions)
    {
        Long finalSequence = finishedTaskFinalSequences.get(taskId);
        if (finalSequence == null || acceptedContributionSequences.getOrDefault(taskId, 0L) < finalSequence) {
            return;
        }
        finishedTaskFinalSequences.remove(taskId);
        PlanFragmentId fragmentId = fragmentId(taskId);
        drainedPartitions.computeIfAbsent(fragmentId, _ -> new HashSet<>()).add(taskId.partitionId());
        for (Group group : groups.values()) {
            if (group.fragmentId.equals(fragmentId)) {
                evaluateLocked(group, completions);
            }
        }
    }

    /// Publishes the group's union once every expected partition contributed, or disables the group once every expected
    /// partition's task finished without that.
    private void evaluateLocked(Group group, List<Completion> completions)
    {
        if (group.state != GroupState.COLLECTING || group.expectedPartitions == null) {
            return;
        }
        if (!includesAll(group.committedPartitions, group.expectedPartitions)) {
            if (includesAll(drainedPartitions.getOrDefault(group.fragmentId, Set.of()), group.expectedPartitions)) {
                disableLocked(group, DisableReason.SHORT_STAGE, completions);
            }
            return;
        }
        RuntimeConstraintPayload aggregate = group.aggregate;
        if (aggregate == null || aggregate.isUnrestricted()) {
            disableLocked(group, DisableReason.UNRESTRICTED_UNION, completions);
            return;
        }
        // the published form replaces the union, and the group's constraints all share it
        RuntimeConstraintPayload published = publishedForm.apply(aggregate);
        if (!reserveLocked(group, published.getRetainedSizeInBytes())) {
            disableLocked(group, DisableReason.MEMORY_LIMIT, completions);
            return;
        }
        group.state = GroupState.FINAL;
        group.aggregate = null;
        for (RuntimeConstraintId constraintId : group.source.constraintIds()) {
            RuntimeConstraintSnapshot current = snapshots.get(constraintId);
            if (current.state() == PENDING) {
                publishLocked(RuntimeConstraintSnapshot.finalSnapshot(constraintId, GENERATION, current.version() + 1, published), completions);
            }
        }
    }

    private void disableLocked(Group group, DisableReason reason, List<Completion> completions)
    {
        // a published group keeps its served form, which its snapshots hold
        if (group.state != GroupState.COLLECTING) {
            return;
        }
        group.state = GroupState.DISABLED;
        switch (reason) {
            case MEMORY_LIMIT -> stats.getGroupsDisabledByMemoryLimit().update(1);
            case SHORT_STAGE -> stats.getGroupsDisabledByShortStage().update(1);
            case UNDELIVERABLE_CONTRIBUTIONS -> stats.getGroupsDisabledByUndeliverableContributions().update(1);
            case UNRESTRICTED_UNION -> stats.getGroupsDisabledByUnrestrictedUnion().update(1);
            case CONTRACT_VIOLATION -> stats.getGroupsDisabledByContractViolation().update(1);
        }
        group.aggregate = null;
        releaseLocked(group.retainedBytes);
        group.retainedBytes = 0;
        for (RuntimeConstraintId constraintId : group.source.constraintIds()) {
            RuntimeConstraintSnapshot current = snapshots.get(constraintId);
            if (current.state() == PENDING) {
                publishLocked(RuntimeConstraintSnapshot.terminal(constraintId, GENERATION, current.version() + 1, DISABLED), completions);
            }
        }
    }

    /// Takes the group's share of the limits to `bytes`, unless that would take the query or the coordinator past its limit.
    private boolean reserveLocked(Group group, long bytes)
    {
        if (bytes > group.retainedBytes && !tryReserveLocked(bytes - group.retainedBytes)) {
            return false;
        }
        if (bytes < group.retainedBytes) {
            releaseLocked(group.retainedBytes - bytes);
        }
        group.retainedBytes = bytes;
        return true;
    }

    private boolean tryReserveLocked(long bytes)
    {
        if (bytes > maxTotalRetainedBytes - retainedBytes || !coordinatorLimit.tryReserve(bytes)) {
            return false;
        }
        retainedBytes += bytes;
        return true;
    }

    private void releaseLocked(long bytes)
    {
        retainedBytes -= bytes;
        coordinatorLimit.free(bytes);
    }

    private void publishLocked(RuntimeConstraintSnapshot snapshot, List<Completion> completions)
    {
        snapshots.put(snapshot.constraintId(), snapshot);
        completions.add(new Completion(waiters.remove(snapshot.constraintId()), snapshot));
    }

    /// Compares the sizes first, so the check made as each partition arrives scans the partitions only once all of them
    /// may be there.
    private static boolean includesAll(Set<Integer> partitions, Set<Integer> expectedPartitions)
    {
        return partitions.size() >= expectedPartitions.size() && partitions.containsAll(expectedPartitions);
    }

    private static void complete(List<Completion> completions)
    {
        for (Completion completion : completions) {
            completion.complete();
        }
    }

    private static PlanFragmentId fragmentId(TaskId taskId)
    {
        return fragmentId(taskId.stageId());
    }

    /// The fragment a pipelined stage runs, which has the stage's id.
    public static PlanFragmentId fragmentId(StageId stageId)
    {
        return new PlanFragmentId(Integer.toString(stageId.id()));
    }

    private enum GroupState
    {
        COLLECTING,
        FINAL,
        DISABLED,
    }

    private enum DisableReason
    {
        MEMORY_LIMIT,
        SHORT_STAGE,
        UNDELIVERABLE_CONTRIBUTIONS,
        UNRESTRICTED_UNION,
        CONTRACT_VIOLATION,
    }

    private static final class Group
    {
        private final PlanFragmentId fragmentId;
        private final RuntimeConstraintWiringReport.Source source;
        private final long maxRetainedBytes;
        private final Set<TaskId> sourceTasks = new HashSet<>();
        private final Set<Integer> committedPartitions = new HashSet<>();
        private GroupState state = GroupState.COLLECTING;
        private Set<Integer> expectedPartitions;
        private RuntimeConstraintPayload aggregate;
        private long retainedBytes;

        private Group(PlanFragmentId fragmentId, RuntimeConstraintWiringReport.Source source, long maxRetainedBytes)
        {
            this.fragmentId = requireNonNull(fragmentId, "fragmentId is null");
            this.source = requireNonNull(source, "source is null");
            this.maxRetainedBytes = maxRetainedBytes;
        }
    }

    private record PendingContribution(int partitionId, RuntimeConstraintPayload payload) {}

    private record Completion(List<CompletableFuture<RuntimeConstraintSnapshot>> waiters, RuntimeConstraintSnapshot snapshot)
    {
        private void complete()
        {
            if (waiters != null) {
                for (CompletableFuture<RuntimeConstraintSnapshot> waiter : waiters) {
                    waiter.complete(snapshot);
                }
            }
        }
    }
}
