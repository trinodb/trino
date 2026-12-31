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
package io.trino.operator;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.execution.TaskId;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.sql.planner.runtimeconstraint.ProducerBindingId;
import io.trino.sql.planner.runtimeconstraint.ProducerGroupId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintBatchCollector;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintBatchCollector.Batch;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintContribution;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintContributionBatch;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintProtocol;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshot;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshotReference;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintUpdateBatch;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Predicate;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.addCallback;
import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.CLOSED;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.DISABLED;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.FINAL;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/// A task's end of runtime constraint transport. The task's producers contribute values here, which the coordinator
/// fetches and acknowledges, and the coordinator delivers the snapshots of the constraints the task's consumers registered,
/// which the task acknowledges in its status. A delivered FINAL snapshot only references its payload, which the task then
/// fetches from the coordinator. Pending contributions, payloads being fetched, and admitted snapshots are charged to the
/// task's user memory.
public final class TaskRuntimeConstraintManager
        implements AutoCloseable
{
    private static final long MAX_CONTRIBUTION_BATCH_ENCODED_BYTES = 1 << 20;
    // the coordinator fetches contributions as one JSON response of at most 16 MB, so a larger one could never be delivered;
    // a kind encoded as base64 reaches 12 MB encoded at about 9 MB retained
    private static final long MAX_CONTRIBUTION_ENCODED_BYTES = 12 << 20;
    private static final int MAX_CONTRIBUTIONS_PER_BATCH = 128;

    private final TaskId taskId;
    private final long generation;
    private final LocalMemoryContext memoryContext;
    private final Runnable notifyStatusChanged;
    private final RuntimeConstraintBatchCollector<ContributionKey, RuntimeConstraintContribution> contributions;
    // the snapshot of each constraint a consumer of this task registered
    private final Map<RuntimeConstraintId, RuntimeConstraintSnapshot> snapshots = new HashMap<>();
    private final Map<RuntimeConstraintId, List<CompletableFuture<RuntimeConstraintSnapshot>>> waiters = new HashMap<>();
    // the FINAL snapshots whose payloads the task is fetching, which their consumers still see as pending
    private final Map<RuntimeConstraintId, RuntimeConstraintSnapshotReference> pendingFetches = new HashMap<>();

    // the wiring the task reports to the coordinator
    private final Set<RuntimeConstraintWiringReport.Source> sources = new LinkedHashSet<>();
    private final Set<RuntimeConstraintWiringReport.RemoteRequest> remoteRequests = new LinkedHashSet<>();
    private final Set<RuntimeConstraintRequest> appliedOutputRequests = new LinkedHashSet<>();
    private final Set<RuntimeConstraintRequest> rejectedOutputRequests = new LinkedHashSet<>();
    private Predicate<RuntimeConstraintRequest> outputWiring;

    private long updateAcknowledgement;
    private long snapshotRetainedBytes;
    // the referenced sizes of the payloads being fetched, reserved before each fetch starts
    private long fetchReservedBytes;
    private boolean consumerStateClosed;
    private boolean consumerStateReleased;
    private boolean closed;

    public TaskRuntimeConstraintManager(
            TaskId taskId,
            long generation,
            LocalMemoryContext memoryContext,
            Runnable notifyStatusChanged)
    {
        this.taskId = requireNonNull(taskId, "taskId is null");
        checkArgument(generation >= 0, "generation is negative");
        this.generation = generation;
        this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
        this.notifyStatusChanged = requireNonNull(notifyStatusChanged, "notifyStatusChanged is null");
        this.contributions = new RuntimeConstraintBatchCollector<>(generation, ContributionKey::new);
    }

    public long getGeneration()
    {
        return generation;
    }

    public synchronized long getUpdateAcknowledgement()
    {
        return updateAcknowledgement;
    }

    public synchronized long getContributionSequence()
    {
        return contributions.getSequence();
    }

    public synchronized long getRetainedBytes()
    {
        return snapshotRetainedBytes + fetchReservedBytes + contributions.getRetainedBytes();
    }

    public synchronized Optional<RuntimeConstraintSnapshot> getSnapshot(RuntimeConstraintId constraintId)
    {
        return Optional.ofNullable(snapshots.get(requireNonNull(constraintId, "constraintId is null")));
    }

    public TaskId taskId()
    {
        return taskId;
    }

    /// Makes the task a consumer of the constraint, so it applies the coordinator's snapshots of it. Snapshots of a
    /// constraint no consumer registered are acknowledged and dropped.
    public synchronized void registerConsumer(RuntimeConstraintId id)
    {
        requireNonNull(id, "id is null");
        if (!snapshots.containsKey(id)) {
            snapshots.put(id, consumerStateClosed
                    ? RuntimeConstraintSnapshot.terminal(id, generation, 1, CLOSED)
                    : RuntimeConstraintSnapshot.pending(id, generation));
        }
    }

    /// Reports a source of the contributions the task makes, which the coordinator unions with those of the other
    /// partitions of the task's stage.
    public synchronized void registerSource(RuntimeConstraintWiringReport.Source source)
    {
        sources.add(requireNonNull(source, "source is null"));
    }

    /// Reports a request for a constraint on the rows a remote exchange of the task receives, which the coordinator sends
    /// to the tasks producing them.
    public synchronized void addRemoteRequest(RuntimeConstraintWiringReport.RemoteRequest remoteRequest)
    {
        remoteRequests.add(requireNonNull(remoteRequest, "remoteRequest is null"));
    }

    /// Makes the task's output the consumer of the requests the coordinator sends the task. It tells whether it applies a
    /// request, and must register before the task, once planned, receives any.
    public synchronized void registerOutputWiring(Predicate<RuntimeConstraintRequest> outputWiring)
    {
        checkState(this.outputWiring == null, "runtime constraint output wiring is already registered");
        requireNonNull(outputWiring, "outputWiring is null");
        // a finished task's output consumes no more requests
        if (!consumerStateClosed) {
            this.outputWiring = outputWiring;
        }
    }

    @VisibleForTesting
    synchronized boolean hasOutputWiring()
    {
        return outputWiring != null;
    }

    /// Hands the requests the coordinator sent to the task's output, which applies or rejects each one. The task rejects
    /// every request when its output consumes none.
    public void addWiringRequests(List<RuntimeConstraintRequest> requests)
    {
        requireNonNull(requests, "requests is null");
        List<RuntimeConstraintRequest> added;
        Predicate<RuntimeConstraintRequest> wiring;
        synchronized (this) {
            if (consumerStateClosed) {
                return;
            }
            added = requests.stream()
                    .filter(request -> !appliedOutputRequests.contains(request) && !rejectedOutputRequests.contains(request))
                    .distinct()
                    .collect(toImmutableList());
            wiring = outputWiring;
        }
        for (RuntimeConstraintRequest request : added) {
            // the output subscribes to the constraint, so it is called without holding the lock
            boolean applied = wiring != null && wiring.test(request);
            synchronized (this) {
                if (applied) {
                    appliedOutputRequests.add(request);
                }
                else {
                    rejectedOutputRequests.add(request);
                }
            }
        }
    }

    public synchronized RuntimeConstraintWiringReport getWiringReport()
    {
        return new RuntimeConstraintWiringReport(
                ImmutableList.copyOf(sources),
                ImmutableList.copyOf(remoteRequests),
                ImmutableList.copyOf(appliedOutputRequests),
                ImmutableList.copyOf(rejectedOutputRequests));
    }

    /// Completes with the constraint's snapshot once it is newer than `afterVersion` or terminal.
    public synchronized CompletableFuture<RuntimeConstraintSnapshot> waitForUpdate(RuntimeConstraintId constraintId, long afterVersion)
    {
        RuntimeConstraintSnapshot snapshot = requireNonNull(snapshots.get(requireNonNull(constraintId, "constraintId is null")), "constraint is not bound to task");
        if (snapshot.version() > afterVersion || snapshot.state().isTerminal()) {
            return CompletableFuture.completedFuture(snapshot);
        }
        CompletableFuture<RuntimeConstraintSnapshot> future = new CompletableFuture<>();
        waiters.computeIfAbsent(constraintId, _ -> new ArrayList<>()).add(future);
        return future;
    }

    /// Applies a batch of the coordinator's snapshots, unless the task already applied its sequence, and acknowledges it. A
    /// FINAL snapshot stays pending until `payloadLoader` fetches its payload, and one whose payload cannot be fetched, or
    /// whose memory the task cannot reserve, is disabled, so its consumers pass every row. A snapshot the task cannot
    /// reconcile with its own, because the batch has a format the task does not know, the version does not advance, or a
    /// resend differs from the snapshot being fetched, disables the constraint too, rather than failing the task. Returns
    /// whether a snapshot changed or began fetching its payload.
    public boolean applyUpdates(RuntimeConstraintUpdateBatch batch, RuntimeConstraintPayloadLoader payloadLoader)
    {
        requireNonNull(batch, "batch is null");
        requireNonNull(payloadLoader, "payloadLoader is null");
        List<CompletedWaiters> completedWaiters = new ArrayList<>();
        List<RuntimeConstraintSnapshotReference> fetches = new ArrayList<>();
        boolean changed = false;
        synchronized (this) {
            if (closed || consumerStateClosed || batch.generation() != generation || batch.sequence() <= updateAcknowledgement) {
                return false;
            }
            boolean knownFormat = batch.formatVersion() == RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION;
            for (RuntimeConstraintSnapshotReference reference : batch.snapshots()) {
                RuntimeConstraintSnapshot current = snapshots.get(reference.constraintId());
                if (current == null || reference.version() < current.version()) {
                    continue;
                }
                if (current.state().isTerminal()) {
                    // a terminal constraint never changes; a snapshot the task disabled for memory keeps the version of the
                    // FINAL one it refused, so the coordinator resending that FINAL one is not a conflict
                    continue;
                }
                RuntimeConstraintSnapshotReference fetching = pendingFetches.get(reference.constraintId());
                if (knownFormat && fetching != null && (reference.version() < fetching.version() || reference.equals(fetching))) {
                    // the coordinator resent a snapshot whose payload the task is still fetching, or an older one
                    continue;
                }
                if (!knownFormat || reference.version() == current.version() || (fetching != null && reference.version() == fetching.version())) {
                    // disabling a constraint only lets more rows pass, so a snapshot that conflicts with the task's own disables it
                    install(disable(current, reference.version()), completedWaiters);
                }
                else if (reference.state() == FINAL) {
                    releaseFetch(reference.constraintId());
                    if (tryReserveFetch(reference)) {
                        fetches.add(reference);
                    }
                    else {
                        install(disable(current, reference.version()), completedWaiters);
                    }
                }
                else {
                    releaseFetch(reference.constraintId());
                    RuntimeConstraintSnapshot terminal = RuntimeConstraintSnapshot.terminal(reference.constraintId(), reference.generation(), reference.version(), reference.state());
                    install(admitSnapshot(current, terminal), completedWaiters);
                }
                changed = true;
            }
            updateAcknowledgement = batch.sequence();
        }
        for (CompletedWaiters waiters : completedWaiters) {
            waiters.complete();
        }
        notifyStatusChanged.run();
        for (RuntimeConstraintSnapshotReference reference : fetches) {
            fetchPayload(reference, payloadLoader);
        }
        return changed;
    }

    /// Reserves the referenced size of a FINAL snapshot's payload before the task fetches it, so a task short of memory
    /// never downloads the payload. Returns whether the reservation succeeded.
    private boolean tryReserveFetch(RuntimeConstraintSnapshotReference reference)
    {
        if (!trySetMemoryBytes(snapshotRetainedBytes + fetchReservedBytes + reference.payloadSizeInBytes() + contributions.getRetainedBytes())) {
            return false;
        }
        fetchReservedBytes += reference.payloadSizeInBytes();
        pendingFetches.put(reference.constraintId(), reference);
        return true;
    }

    /// Stops waiting for the payload the task is fetching for the constraint, if any, and releases its reservation. A
    /// payload that arrives later is dropped.
    private void releaseFetch(RuntimeConstraintId constraintId)
    {
        RuntimeConstraintSnapshotReference fetching = pendingFetches.remove(constraintId);
        if (fetching != null) {
            fetchReservedBytes -= fetching.payloadSizeInBytes();
            updateMemoryReservation();
        }
    }

    /// The constraint disabled at `version`, so it lets every row pass, with any fetch of its payload abandoned.
    private RuntimeConstraintSnapshot disable(RuntimeConstraintSnapshot current, long version)
    {
        releaseFetch(current.constraintId());
        return admitSnapshot(current, RuntimeConstraintSnapshot.terminal(current.constraintId(), generation, version, DISABLED));
    }

    private void fetchPayload(RuntimeConstraintSnapshotReference reference, RuntimeConstraintPayloadLoader payloadLoader)
    {
        ListenableFuture<RuntimeConstraintPayload> payload;
        try {
            payload = payloadLoader.load(reference);
        }
        catch (RuntimeException e) {
            payload = immediateFailedFuture(e);
        }
        addCallback(payload, new FutureCallback<>()
        {
            @Override
            public void onSuccess(RuntimeConstraintPayload result)
            {
                resolveFetch(reference, Optional.ofNullable(result));
            }

            @Override
            public void onFailure(Throwable failure)
            {
                // a payload the task cannot fetch never fails the task; the constraint lets every row pass instead
                resolveFetch(reference, Optional.empty());
            }
        }, directExecutor());
    }

    /// Admits the fetched payload of a FINAL snapshot, or disables the snapshot at its version when the payload could not be
    /// fetched, unless a newer snapshot replaced it or the consumers are done.
    private void resolveFetch(RuntimeConstraintSnapshotReference reference, Optional<RuntimeConstraintPayload> payload)
    {
        List<CompletedWaiters> completedWaiters = new ArrayList<>();
        synchronized (this) {
            if (closed || consumerStateClosed || !reference.equals(pendingFetches.get(reference.constraintId()))) {
                return;
            }
            // the snapshot's memory moves from the fetch's reservation to the payload's retained size
            pendingFetches.remove(reference.constraintId());
            fetchReservedBytes -= reference.payloadSizeInBytes();
            RuntimeConstraintSnapshot candidate = payload
                    .map(value -> RuntimeConstraintSnapshot.finalSnapshot(reference.constraintId(), reference.generation(), reference.version(), value))
                    .orElseGet(() -> RuntimeConstraintSnapshot.terminal(reference.constraintId(), reference.generation(), reference.version(), DISABLED));
            install(admitSnapshot(snapshots.get(reference.constraintId()), candidate), completedWaiters);
        }
        for (CompletedWaiters waiters : completedWaiters) {
            waiters.complete();
        }
    }

    private void install(RuntimeConstraintSnapshot snapshot, List<CompletedWaiters> completedWaiters)
    {
        snapshots.put(snapshot.constraintId(), snapshot);
        List<CompletableFuture<RuntimeConstraintSnapshot>> listeners = waiters.remove(snapshot.constraintId());
        if (listeners != null) {
            completedWaiters.add(new CompletedWaiters(listeners, snapshot));
        }
    }

    /// Contributes the value of the task's partition to a producer group, replacing the previous contribution of the same
    /// binding. `maxRetainedBytes` is the budget of the contribution's source, which bounds it at the coordinator. A value
    /// too large to fetch, or whose memory the task cannot reserve, is replaced by its unrestricted value. Returns whether
    /// the contribution changed.
    public boolean addContribution(ProducerGroupId groupId, ProducerBindingId bindingId, RuntimeConstraintPayload payload, OptionalLong maxRetainedBytes)
    {
        requireNonNull(groupId, "groupId is null");
        requireNonNull(bindingId, "bindingId is null");
        requireNonNull(payload, "payload is null");
        requireNonNull(maxRetainedBytes, "maxRetainedBytes is null");
        boolean changed;
        synchronized (this) {
            if (closed) {
                // a closed manager accepts nothing more; nothing reads what it would hold
                return false;
            }
            if (payload.getEstimatedEncodedSizeInBytes() > MAX_CONTRIBUTION_ENCODED_BYTES) {
                // a contribution too large to fetch contributes nothing, so its group still completes
                payload = payload.toUnrestricted();
            }
            changed = contributions.update(contribution(groupId, bindingId, payload, maxRetainedBytes), contributionRetainedBytes(payload));
            if (changed && !tryUpdateMemoryReservation()) {
                contributions.update(contribution(groupId, bindingId, payload.toUnrestricted(), maxRetainedBytes), 0);
                checkState(tryUpdateMemoryReservation(), "failed to reserve memory for unrestricted runtime constraint contribution");
            }
        }
        if (changed) {
            notifyStatusChanged.run();
        }
        return changed;
    }

    private RuntimeConstraintContribution contribution(ProducerGroupId groupId, ProducerBindingId bindingId, RuntimeConstraintPayload payload, OptionalLong maxRetainedBytes)
    {
        return new RuntimeConstraintContribution(
                groupId,
                bindingId,
                taskId.partitionId(),
                taskId.attemptId(),
                payload,
                maxRetainedBytes);
    }

    /// Releases the contributions up to the acknowledged sequence and returns the oldest of the rest, bounded by their
    /// encoded size and count. The response sequence acknowledges the batch when the coordinator fetches next.
    public synchronized RuntimeConstraintContributionBatch acknowledgeContributionsAndGetBatch(long acknowledgedSequence)
    {
        if (closed) {
            return new RuntimeConstraintContributionBatch(
                    RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION,
                    min(acknowledgedSequence, contributions.getSequence()),
                    generation,
                    ImmutableList.of());
        }
        acknowledgeContributions(acknowledgedSequence);
        Batch<RuntimeConstraintContribution> batch = contributions.getPendingBatch(
                MAX_CONTRIBUTION_BATCH_ENCODED_BYTES,
                MAX_CONTRIBUTIONS_PER_BATCH,
                contribution -> contribution.payload().getEstimatedEncodedSizeInBytes());
        long responseSequence = batch.values().isEmpty()
                ? min(acknowledgedSequence, contributions.getSequence())
                : batch.sequence();
        return new RuntimeConstraintContributionBatch(
                RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION,
                responseSequence,
                generation,
                batch.values());
    }

    public synchronized void acknowledgeContributions(long acknowledgedSequence)
    {
        if (closed) {
            return;
        }
        contributions.acknowledge(acknowledgedSequence);
        updateMemoryReservation();
    }

    /// Closes every consumed constraint and releases the snapshots and the output wiring, completing any waiter.
    /// Contributions stay until the coordinator acknowledges them or the task is closed.
    public void taskFinished()
    {
        List<CompletedWaiters> completedWaiters = new ArrayList<>();
        synchronized (this) {
            if (consumerStateClosed) {
                return;
            }
            consumerStateClosed = true;
            outputWiring = null;
            pendingFetches.clear();
            fetchReservedBytes = 0;
            for (Map.Entry<RuntimeConstraintId, RuntimeConstraintSnapshot> entry : snapshots.entrySet()) {
                RuntimeConstraintSnapshot closedSnapshot = RuntimeConstraintSnapshot.terminal(
                        entry.getKey(),
                        generation,
                        entry.getValue().version() + 1,
                        CLOSED);
                entry.setValue(closedSnapshot);
                List<CompletableFuture<RuntimeConstraintSnapshot>> listeners = waiters.remove(entry.getKey());
                if (listeners != null) {
                    completedWaiters.add(new CompletedWaiters(listeners, closedSnapshot));
                }
            }
            snapshotRetainedBytes = 0;
            updateMemoryReservation();
        }
        for (CompletedWaiters waiters : completedWaiters) {
            waiters.complete();
        }
        synchronized (this) {
            consumerStateReleased = true;
            if (closed) {
                memoryContext.close();
            }
        }
    }

    @Override
    public void close()
    {
        taskFinished();
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            contributions.acknowledge(Long.MAX_VALUE);
            updateMemoryReservation();
            if (consumerStateReleased) {
                memoryContext.close();
            }
        }
    }

    private void updateMemoryReservation()
    {
        memoryContext.setBytes(snapshotRetainedBytes + fetchReservedBytes + contributions.getRetainedBytes());
    }

    /// Reserves the memory of a FINAL snapshot, or keeps a DISABLED one at the same version in its place when the task
    /// cannot, so the constraint fails open.
    private RuntimeConstraintSnapshot admitSnapshot(RuntimeConstraintSnapshot current, RuntimeConstraintSnapshot candidate)
    {
        long candidateRetainedBytes = snapshotRetainedBytes + candidate.retainedSizeInBytes() - current.retainedSizeInBytes();
        if (trySetMemoryBytes(candidateRetainedBytes + fetchReservedBytes + contributions.getRetainedBytes())) {
            snapshotRetainedBytes = candidateRetainedBytes;
            return candidate;
        }
        checkState(candidate.state() == FINAL, "failed to reserve memory for terminal runtime constraint snapshot");
        RuntimeConstraintSnapshot disabled = RuntimeConstraintSnapshot.terminal(
                candidate.constraintId(),
                candidate.generation(),
                candidate.version(),
                DISABLED);
        long disabledRetainedBytes = snapshotRetainedBytes - current.retainedSizeInBytes();
        checkState(trySetMemoryBytes(disabledRetainedBytes + fetchReservedBytes + contributions.getRetainedBytes()), "failed to reserve memory for disabled runtime constraint snapshot");
        snapshotRetainedBytes = disabledRetainedBytes;
        return disabled;
    }

    private boolean tryUpdateMemoryReservation()
    {
        return trySetMemoryBytes(snapshotRetainedBytes + fetchReservedBytes + contributions.getRetainedBytes());
    }

    private boolean trySetMemoryBytes(long bytes)
    {
        return memoryContext.getBytes() == bytes || memoryContext.trySetBytes(bytes);
    }

    private static long contributionRetainedBytes(RuntimeConstraintPayload payload)
    {
        // a payload that is its own unrestricted value is what the producer falls back to when memory is refused
        if (payload.isUnrestricted() || payload.equals(payload.toUnrestricted())) {
            return 0;
        }
        return payload.getRetainedSizeInBytes();
    }

    private record ContributionKey(ProducerGroupId groupId, ProducerBindingId bindingId, int logicalPartitionId, int taskAttemptId)
    {
        public ContributionKey(RuntimeConstraintContribution contribution)
        {
            this(contribution.groupId(),
                    contribution.bindingId(),
                    contribution.logicalPartitionId(),
                    contribution.taskAttemptId());
        }
    }

    private record CompletedWaiters(List<CompletableFuture<RuntimeConstraintSnapshot>> waiters, RuntimeConstraintSnapshot snapshot)
    {
        public void complete()
        {
            for (CompletableFuture<RuntimeConstraintSnapshot> waiter : waiters) {
                waiter.complete(snapshot);
            }
        }
    }
}
