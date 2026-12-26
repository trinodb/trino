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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.memory.context.MemoryReservationHandler;
import io.trino.spi.QueryId;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload.Partition;
import io.trino.sql.planner.runtimeconstraint.ProducerBindingId;
import io.trino.sql.planner.runtimeconstraint.ProducerGroupId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintContribution;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintContributionBatch;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintProtocol;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshot;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshotReference;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintUpdateBatch;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.CollectedConstraint;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.RemoteRequest;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.Source;
import io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilterBuilder;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.trino.memory.context.AggregatedMemoryContext.newRootAggregatedMemoryContext;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.CLOSED;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.DISABLED;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.FINAL;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.PENDING;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.BLOCK_BYTES;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilterBuilder.MAX_SLAB_BYTES;
import static org.assertj.core.api.Assertions.assertThat;

public class TestTaskRuntimeConstraintManager
{
    private static final long GENERATION = 7;
    private static final int PARTITION_COUNT = 4;
    private static final ProducerGroupId GROUP_ID = new ProducerGroupId("join");
    private static final ProducerBindingId BINDING_ID = new ProducerBindingId("join");
    private static final RuntimeConstraintId CONSTRAINT_ID = new RuntimeConstraintId("constraint");
    // two full filters encode larger than any response the coordinator accepts
    private static final PartitionedBloomPayload TOO_LARGE_TO_FETCH = (PartitionedBloomPayload) fullBloomFilter(0).union(fullBloomFilter(1));

    @Test
    public void testAcknowledgedContributionsAreRetainedAndReleased()
    {
        LocalMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
        AtomicInteger notifications = new AtomicInteger();
        TaskRuntimeConstraintManager manager = new TaskRuntimeConstraintManager(taskId(), GENERATION, memoryContext, notifications::incrementAndGet);
        PartitionedBloomPayload payload = bloomFilter(3, 11);

        assertThat(manager.addContribution(GROUP_ID, BINDING_ID, payload, OptionalLong.of(1024))).isTrue();
        assertThat(manager.addContribution(GROUP_ID, BINDING_ID, payload, OptionalLong.of(1024))).isFalse();
        assertThat(notifications).hasValue(1);
        assertThat(manager.getContributionSequence()).isEqualTo(1);
        assertThat(manager.getRetainedBytes()).isEqualTo(payload.getRetainedSizeInBytes());
        assertThat(memoryContext.getBytes()).isEqualTo(payload.getRetainedSizeInBytes());

        RuntimeConstraintContributionBatch batch = manager.acknowledgeContributionsAndGetBatch(0);
        assertThat(batch.sequence()).isEqualTo(1);
        assertThat(batch.generation()).isEqualTo(GENERATION);
        assertThat(batch.contributions()).singleElement().satisfies(contribution -> {
            assertThat(contribution.groupId()).isEqualTo(GROUP_ID);
            assertThat(contribution.bindingId()).isEqualTo(BINDING_ID);
            assertThat(contribution.logicalPartitionId()).isEqualTo(3);
            assertThat(contribution.taskAttemptId()).isEqualTo(2);
            assertThat(contribution.payload()).isEqualTo(payload);
            assertThat(contribution.maxRetainedBytes()).hasValue(1024);
        });
        // until the coordinator acknowledges it, every fetch returns the batch again
        assertThat(manager.acknowledgeContributionsAndGetBatch(0)).isEqualTo(batch);

        assertThat(manager.acknowledgeContributionsAndGetBatch(1)).satisfies(acknowledgement -> {
            assertThat(acknowledgement.sequence()).isEqualTo(1);
            assertThat(acknowledgement.contributions()).isEmpty();
        });
        assertThat(manager.getRetainedBytes()).isZero();
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testContributionResponsesAreBatched()
    {
        LocalMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
        TaskRuntimeConstraintManager manager = new TaskRuntimeConstraintManager(taskId(), GENERATION, memoryContext, () -> {});
        PartitionedBloomPayload payload = bloomFilter(3, 11);
        for (int index = 0; index < 129; index++) {
            assertThat(manager.addContribution(new ProducerGroupId("join_" + index), new ProducerBindingId("join_" + index), payload, OptionalLong.empty())).isTrue();
        }

        RuntimeConstraintContributionBatch first = manager.acknowledgeContributionsAndGetBatch(0);
        assertThat(first.contributions()).hasSize(128);
        assertThat(first.sequence()).isEqualTo(128);

        RuntimeConstraintContributionBatch second = manager.acknowledgeContributionsAndGetBatch(first.sequence());
        assertThat(second.contributions()).hasSize(1);
        assertThat(second.sequence()).isEqualTo(129);

        assertThat(manager.acknowledgeContributionsAndGetBatch(second.sequence())).satisfies(acknowledgement -> {
            assertThat(acknowledgement.sequence()).isEqualTo(129);
            assertThat(acknowledgement.contributions()).isEmpty();
        });
        assertThat(memoryContext.getBytes()).isZero();

        // a contribution over a batch's byte limit goes out alone, and the next one waits for the following batch
        RuntimeConstraintPayload large = fullBloomFilter(0);
        assertThat(manager.addContribution(new ProducerGroupId("large"), new ProducerBindingId("large"), large, OptionalLong.empty())).isTrue();
        assertThat(manager.addContribution(new ProducerGroupId("small"), new ProducerBindingId("small"), payload, OptionalLong.empty())).isTrue();
        RuntimeConstraintContributionBatch alone = manager.acknowledgeContributionsAndGetBatch(129);
        assertThat(alone.contributions()).extracting(RuntimeConstraintContribution::payload).containsExactly(large);
        RuntimeConstraintContributionBatch next = manager.acknowledgeContributionsAndGetBatch(alone.sequence());
        assertThat(next.contributions()).extracting(RuntimeConstraintContribution::payload).containsExactly(payload);
        manager.acknowledgeContributions(next.sequence());
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testReportsWiringAndWhichRequestsTheOutputApplies()
    {
        TaskRuntimeConstraintManager manager = new TaskRuntimeConstraintManager(taskId(), GENERATION, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"), () -> {});
        RuntimeConstraintRequest early = RuntimeConstraintRequest.bloomFilter(new PlanNodeId("early"), ImmutableList.of(0));
        RuntimeConstraintRequest applied = RuntimeConstraintRequest.bloomFilter(new PlanNodeId("applied"), ImmutableList.of(1));
        RuntimeConstraintRequest rejected = RuntimeConstraintRequest.bloomFilter(new PlanNodeId("rejected"), ImmutableList.of(2));

        // an output that consumes no constraint rejects every request
        manager.addWiringRequests(ImmutableList.of(early));

        // the output decides once per request, however often the coordinator resends it
        List<RuntimeConstraintRequest> offered = new ArrayList<>();
        manager.registerOutputWiring(request -> {
            offered.add(request);
            return request.equals(applied);
        });
        manager.addWiringRequests(ImmutableList.of(early, applied, rejected));
        manager.addWiringRequests(ImmutableList.of(applied, rejected));
        assertThat(offered).containsExactly(applied, rejected);

        Source source = new Source(new PlanNodeId("build"), ImmutableList.of(new CollectedConstraint(CONSTRAINT_ID)), Optional.empty(), OptionalLong.empty());
        RemoteRequest remoteRequest = new RemoteRequest(ImmutableList.of(new PlanFragmentId("1")), applied);
        manager.registerSource(source);
        manager.addRemoteRequest(remoteRequest);
        assertThat(manager.getWiringReport()).isEqualTo(new RuntimeConstraintWiringReport(
                ImmutableList.of(source),
                ImmutableList.of(remoteRequest),
                ImmutableList.of(applied),
                ImmutableList.of(early, rejected)));

        // a finished task releases its output, which consumes no more requests
        manager.taskFinished();
        assertThat(manager.hasOutputWiring()).isFalse();
    }

    @Test
    public void testAcknowledgementAfterCloseDoesNotTouchReleasedMemory()
    {
        LocalMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
        TaskRuntimeConstraintManager manager = new TaskRuntimeConstraintManager(taskId(), GENERATION, memoryContext, () -> {});
        assertThat(manager.addContribution(GROUP_ID, BINDING_ID, bloomFilter(3, 11), OptionalLong.empty())).isTrue();

        manager.close();

        assertThat(manager.acknowledgeContributionsAndGetBatch(1)).satisfies(acknowledgement -> {
            assertThat(acknowledgement.sequence()).isEqualTo(1);
            assertThat(acknowledgement.contributions()).isEmpty();
        });
        manager.acknowledgeContributions(1);
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testAppliesUpdatesAndCompletesWaiters()
    {
        LocalMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
        AtomicInteger notifications = new AtomicInteger();
        TaskRuntimeConstraintManager manager = consumer(memoryContext, notifications::incrementAndGet);
        CompletableFuture<RuntimeConstraintSnapshot> waiter = manager.waitForUpdate(CONSTRAINT_ID, 0);
        PartitionedBloomPayload payload = bloomFilter(0, 13);
        RuntimeConstraintSnapshot snapshot = RuntimeConstraintSnapshot.finalSnapshot(CONSTRAINT_ID, GENERATION, 1, payload);

        assertThat(applyUpdates(manager, 4, snapshot)).isTrue();
        assertThat(manager.getUpdateAcknowledgement()).isEqualTo(4);
        assertThat(manager.getSnapshot(CONSTRAINT_ID).orElseThrow().state()).isEqualTo(FINAL);
        assertThat(waiter).isCompletedWithValue(snapshot);
        assertThat(notifications).hasValue(1);
        assertThat(memoryContext.getBytes()).isEqualTo(payload.getRetainedSizeInBytes());

        // a batch the task already applied, and one of another generation, change nothing
        assertThat(applyUpdates(manager, 4, snapshot)).isFalse();
        assertThat(applyUpdates(manager, 3, snapshot)).isFalse();
        assertThat(manager.getUpdateAcknowledgement()).isEqualTo(4);
        assertThat(applyUpdates(manager, 5, GENERATION + 1, RuntimeConstraintSnapshot.finalSnapshot(CONSTRAINT_ID, GENERATION + 1, 1, payload))).isFalse();

        // a snapshot of a constraint no consumer registered is acknowledged and dropped
        RuntimeConstraintId unknown = new RuntimeConstraintId("unknown");
        assertThat(applyUpdates(manager, 6, RuntimeConstraintSnapshot.finalSnapshot(unknown, GENERATION, 1, payload))).isFalse();
        assertThat(manager.getUpdateAcknowledgement()).isEqualTo(6);
        assertThat(manager.getSnapshot(unknown)).isEmpty();

        manager.close();
        assertThat(manager.getSnapshot(CONSTRAINT_ID).orElseThrow().state()).isEqualTo(CLOSED);
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testFinalSnapshotIsPendingUntilItsPayloadIsFetched()
    {
        LocalMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
        TaskRuntimeConstraintManager manager = consumer(memoryContext, () -> {});
        RuntimeConstraintId unfetchable = new RuntimeConstraintId("unfetchable");
        manager.registerConsumer(unfetchable);
        RuntimeConstraintId conflicting = new RuntimeConstraintId("conflicting");
        manager.registerConsumer(conflicting);
        CompletableFuture<RuntimeConstraintSnapshot> waiter = manager.waitForUpdate(CONSTRAINT_ID, 0);
        SettableFuture<RuntimeConstraintPayload> fetched = SettableFuture.create();
        SettableFuture<RuntimeConstraintPayload> failed = SettableFuture.create();
        SettableFuture<RuntimeConstraintPayload> abandoned = SettableFuture.create();
        Map<RuntimeConstraintId, ListenableFuture<RuntimeConstraintPayload>> loads = ImmutableMap.of(CONSTRAINT_ID, fetched, unfetchable, failed, conflicting, abandoned);
        RuntimeConstraintSnapshotReference reference = reference(CONSTRAINT_ID, GENERATION, 1);

        assertThat(manager.applyUpdates(updates(1, GENERATION, ImmutableList.of(reference, reference(unfetchable, GENERATION, 1), reference(conflicting, GENERATION, 1))), load -> loads.get(load.constraintId()))).isTrue();
        // the task acknowledges the update at once, but its consumers wait until the payload arrives
        assertThat(manager.getUpdateAcknowledgement()).isEqualTo(1);
        assertThat(manager.getSnapshot(CONSTRAINT_ID).orElseThrow().state()).isEqualTo(PENDING);
        assertThat(waiter).isNotDone();
        // the task reserves the referenced size of each payload before it fetches it
        assertThat(memoryContext.getBytes()).isEqualTo(3 * 1024);
        // a resent snapshot does not fetch its payload again, and one that differs from the snapshot being fetched disables
        // its constraint rather than failing the task
        RuntimeConstraintSnapshotReference conflictingResend = RuntimeConstraintSnapshotReference.finalSnapshot(conflicting, GENERATION, 1, URI.create("http://coordinator/other"), 2048);
        assertThat(manager.applyUpdates(updates(2, GENERATION, ImmutableList.of(reference, conflictingResend)), load -> {
            throw new AssertionError("payload fetched twice: " + load);
        })).isTrue();
        assertThat(manager.getUpdateAcknowledgement()).isEqualTo(2);
        assertThat(manager.getSnapshot(conflicting).orElseThrow().state()).isEqualTo(DISABLED);
        assertThat(memoryContext.getBytes()).isEqualTo(2 * 1024);

        PartitionedBloomPayload payload = bloomFilter(0, 13);
        fetched.set(payload);
        assertThat(waiter).isCompletedWithValue(RuntimeConstraintSnapshot.finalSnapshot(CONSTRAINT_ID, GENERATION, 1, payload));
        assertThat(memoryContext.getBytes()).isEqualTo(payload.getRetainedSizeInBytes() + 1024);

        // a payload the task cannot fetch, as when the coordinator already released it, lets every row pass rather than
        // failing the task
        failed.setException(new IOException("payload is gone"));
        assertThat(manager.getSnapshot(unfetchable).orElseThrow().state()).isEqualTo(DISABLED);
        assertThat(memoryContext.getBytes()).isEqualTo(payload.getRetainedSizeInBytes());

        // the payload of the fetch the conflicting resend abandoned arrives late, and is dropped
        abandoned.set(bloomFilter(0, 43));
        assertThat(manager.getSnapshot(conflicting).orElseThrow().state()).isEqualTo(DISABLED);
        assertThat(memoryContext.getBytes()).isEqualTo(payload.getRetainedSizeInBytes());
    }

    @Test
    public void testIgnoresUpdatesOfTerminalConstraint()
    {
        TaskRuntimeConstraintManager manager = consumer(newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"), () -> {});
        RuntimeConstraintSnapshot finalSnapshot = RuntimeConstraintSnapshot.finalSnapshot(CONSTRAINT_ID, GENERATION, 1, bloomFilter(0, 13));
        assertThat(applyUpdates(manager, 1, finalSnapshot)).isTrue();

        // the coordinator closes its state with a newer CLOSED version
        assertThat(applyUpdates(manager, 2, RuntimeConstraintSnapshot.terminal(CONSTRAINT_ID, GENERATION, 2, CLOSED))).isFalse();
        assertThat(manager.getSnapshot(CONSTRAINT_ID)).contains(finalSnapshot);
        assertThat(manager.getUpdateAcknowledgement()).isEqualTo(2);
    }

    @Test
    public void testTaskCompletionReleasesConsumerState()
    {
        LocalMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
        TaskRuntimeConstraintManager manager = consumer(memoryContext, () -> {});
        PartitionedBloomPayload snapshotPayload = bloomFilter(0, 31);
        PartitionedBloomPayload contribution = bloomFilter(3, 31);
        assertThat(applyUpdates(manager, 1, RuntimeConstraintSnapshot.finalSnapshot(CONSTRAINT_ID, GENERATION, 1, snapshotPayload))).isTrue();
        assertThat(manager.addContribution(GROUP_ID, BINDING_ID, contribution, OptionalLong.empty())).isTrue();
        // the payload of another constraint is still being fetched when the task finishes
        RuntimeConstraintId fetching = new RuntimeConstraintId("fetching");
        manager.registerConsumer(fetching);
        SettableFuture<RuntimeConstraintPayload> fetch = SettableFuture.create();
        assertThat(manager.applyUpdates(updates(2, GENERATION, ImmutableList.of(reference(fetching, GENERATION, 1))), _ -> fetch)).isTrue();
        assertThat(memoryContext.getBytes()).isEqualTo(snapshotPayload.getRetainedSizeInBytes() + contribution.getRetainedSizeInBytes() + 1024);

        manager.taskFinished();

        // the consumers are done, but the coordinator has yet to fetch the contribution
        assertThat(manager.getSnapshot(CONSTRAINT_ID).orElseThrow().state()).isEqualTo(CLOSED);
        assertThat(memoryContext.getBytes()).isEqualTo(contribution.getRetainedSizeInBytes());
        // a payload that arrives after the task finished is dropped
        fetch.set(bloomFilter(0, 41));
        assertThat(manager.getSnapshot(fetching).orElseThrow().state()).isEqualTo(CLOSED);
        assertThat(memoryContext.getBytes()).isEqualTo(contribution.getRetainedSizeInBytes());
        assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions()).hasSize(1);

        manager.acknowledgeContributions(Long.MAX_VALUE);
        assertThat(memoryContext.getBytes()).isZero();

        manager.close();
        assertThat(manager.getRetainedBytes()).isZero();
    }

    @Test
    public void testMemoryAdmissionFailureDisablesConstraint()
    {
        PartitionedBloomPayload payload = bloomFilter(0, 37);
        TaskRuntimeConstraintManager manager = consumer(rejectingMemoryContext(0), () -> {});
        CompletableFuture<RuntimeConstraintSnapshot> waiter = manager.waitForUpdate(CONSTRAINT_ID, 0);
        RuntimeConstraintSnapshot finalSnapshot = RuntimeConstraintSnapshot.finalSnapshot(CONSTRAINT_ID, GENERATION, 1, payload);

        // a task that cannot reserve the payload's memory disables the constraint without fetching it
        assertThat(manager.applyUpdates(updates(1, GENERATION, ImmutableList.of(reference(CONSTRAINT_ID, GENERATION, 1))), load -> {
            throw new AssertionError("payload fetched without memory: " + load);
        })).isTrue();
        assertThat(waiter).isCompletedWithValue(RuntimeConstraintSnapshot.terminal(CONSTRAINT_ID, GENERATION, 1, DISABLED));
        assertThat(manager.getSnapshot(CONSTRAINT_ID).orElseThrow().state()).isEqualTo(DISABLED);
        assertThat(manager.getRetainedBytes()).isZero();

        // the coordinator did not see the acknowledgement and sends the refused snapshot again with a newer one
        RuntimeConstraintId other = new RuntimeConstraintId("other");
        manager.registerConsumer(other);
        assertThat(applyUpdates(manager, 2, finalSnapshot, RuntimeConstraintSnapshot.terminal(other, GENERATION, 1, DISABLED))).isTrue();
        assertThat(manager.getUpdateAcknowledgement()).isEqualTo(2);
        assertThat(manager.getSnapshot(CONSTRAINT_ID).orElseThrow().state()).isEqualTo(DISABLED);
        assertThat(manager.getSnapshot(other).orElseThrow().state()).isEqualTo(DISABLED);

        // a task that reserves the 1 kB the reference names fetches the payload, and disables the constraint when the payload
        // that arrives retains more than the task can hold
        LocalMemoryContext limitedMemoryContext = rejectingMemoryContext(1024);
        TaskRuntimeConstraintManager admitting = consumer(limitedMemoryContext, () -> {});
        SettableFuture<RuntimeConstraintPayload> fetch = SettableFuture.create();
        assertThat(admitting.applyUpdates(updates(1, GENERATION, ImmutableList.of(reference(CONSTRAINT_ID, GENERATION, 1))), _ -> fetch)).isTrue();
        assertThat(limitedMemoryContext.getBytes()).isEqualTo(1024);
        fetch.set(TOO_LARGE_TO_FETCH);
        assertThat(admitting.getSnapshot(CONSTRAINT_ID).orElseThrow().state()).isEqualTo(DISABLED);
        assertThat(limitedMemoryContext.getBytes()).isZero();
    }

    @Test
    public void testMemoryAdmissionFailureKeepsBloomPartitionsPassingEveryKey()
    {
        TaskRuntimeConstraintManager manager = new TaskRuntimeConstraintManager(taskId(), GENERATION, rejectingMemoryContext(0), () -> {});
        // a partition passing every key is already its own unrestricted value, and so is a filter too large to fetch once
        // it falls back to one
        PartitionedBloomPayload passAll = PartitionedBloomPayload.ofPartition(PARTITION_COUNT, ImmutableList.of(BIGINT), 3, Optional.empty());
        // a filter small enough to fetch is refused its memory and falls back to passing every key of its partition
        PartitionedBloomPayload fetchable = bloomFilter(3, 42);

        assertThat(manager.addContribution(new ProducerGroupId("join_0"), new ProducerBindingId("join_0"), passAll, OptionalLong.empty())).isTrue();
        assertThat(manager.addContribution(new ProducerGroupId("join_1"), new ProducerBindingId("join_1"), TOO_LARGE_TO_FETCH, OptionalLong.empty())).isTrue();
        assertThat(manager.addContribution(new ProducerGroupId("join_2"), new ProducerBindingId("join_2"), fetchable, OptionalLong.empty())).isTrue();

        assertThat(manager.getRetainedBytes()).isZero();
        assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions())
                .extracting(RuntimeConstraintContribution::payload)
                .containsExactly(passAll, TOO_LARGE_TO_FETCH.toUnrestricted(), passAll);
    }

    @Test
    public void testBloomFilterTooLargeToFetchPassesEveryKeyOfItsPartitions()
    {
        TaskRuntimeConstraintManager manager = new TaskRuntimeConstraintManager(taskId(), GENERATION, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"), () -> {});
        assertThat(manager.addContribution(GROUP_ID, BINDING_ID, TOO_LARGE_TO_FETCH, OptionalLong.empty())).isTrue();

        // the coordinator receives a contribution it can fetch whose partitions still pass every key, so the group completes
        // rather than waiting for it
        assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions())
                .singleElement()
                .satisfies(contribution -> assertThat(contribution.payload()).isEqualTo(new PartitionedBloomPayload(
                        PARTITION_COUNT,
                        ImmutableList.of(BIGINT),
                        ImmutableList.of(Partition.passAll(0), Partition.passAll(1)))));
    }

    private static TaskId taskId()
    {
        return new TaskId(new StageId(new QueryId("query"), 1), 3, 2);
    }

    private static TaskRuntimeConstraintManager consumer(LocalMemoryContext memoryContext, Runnable notification)
    {
        TaskRuntimeConstraintManager manager = new TaskRuntimeConstraintManager(taskId(), GENERATION, memoryContext, notification);
        manager.registerConsumer(CONSTRAINT_ID);
        return manager;
    }

    /// Applies the snapshots as the coordinator delivers them, with the payload of each FINAL one fetched at once.
    private static boolean applyUpdates(TaskRuntimeConstraintManager manager, long sequence, RuntimeConstraintSnapshot... snapshots)
    {
        return applyUpdates(manager, sequence, GENERATION, snapshots);
    }

    private static boolean applyUpdates(TaskRuntimeConstraintManager manager, long sequence, long generation, RuntimeConstraintSnapshot... snapshots)
    {
        Map<URI, RuntimeConstraintPayload> payloads = new HashMap<>();
        ImmutableList.Builder<RuntimeConstraintSnapshotReference> references = ImmutableList.builder();
        for (RuntimeConstraintSnapshot snapshot : snapshots) {
            if (snapshot.payload().isEmpty()) {
                references.add(RuntimeConstraintSnapshotReference.terminal(snapshot));
                continue;
            }
            RuntimeConstraintSnapshotReference reference = reference(snapshot.constraintId(), generation, snapshot.version());
            payloads.put(reference.payloadLocation().orElseThrow(), snapshot.payload().get());
            references.add(reference);
        }
        return manager.applyUpdates(
                updates(sequence, generation, references.build()),
                reference -> immediateFuture(payloads.get(reference.payloadLocation().orElseThrow())));
    }

    private static RuntimeConstraintUpdateBatch updates(long sequence, long generation, List<RuntimeConstraintSnapshotReference> references)
    {
        return new RuntimeConstraintUpdateBatch(RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION, sequence, generation, references);
    }

    private static RuntimeConstraintSnapshotReference reference(RuntimeConstraintId constraintId, long generation, long version)
    {
        URI location = URI.create("http://coordinator/v1/runtimeconstraint/query/%s/%s".formatted(constraintId, version));
        return RuntimeConstraintSnapshotReference.finalSnapshot(constraintId, generation, version, location, 1024);
    }

    private static PartitionedBloomPayload bloomFilter(int partition, long rawHash)
    {
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(BLOCK_BYTES);
        builder.insert(new long[] {rawHash}, 1);
        return PartitionedBloomPayload.ofPartition(PARTITION_COUNT, ImmutableList.of(BIGINT), partition, builder.build());
    }

    private static RuntimeConstraintPayload fullBloomFilter(int partition)
    {
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(MAX_SLAB_BYTES);
        long[] hashes = new long[1 << 20];
        // enough rows that the filter keeps its whole slab
        for (int chunk = 0; chunk < 4; chunk++) {
            for (int index = 0; index < hashes.length; index++) {
                hashes[index] = ((long) chunk << 32 | index) * 0x9E3779B97F4A7C15L;
            }
            builder.insert(hashes, hashes.length);
        }
        return PartitionedBloomPayload.ofPartition(PARTITION_COUNT, ImmutableList.of(BIGINT), partition, builder.build());
    }

    /// A memory context that refuses any reservation beyond `limitBytes`.
    private static LocalMemoryContext rejectingMemoryContext(long limitBytes)
    {
        AtomicLong reservedBytes = new AtomicLong();
        MemoryReservationHandler reservationHandler = new MemoryReservationHandler()
        {
            @Override
            public ListenableFuture<Void> reserveMemory(String allocationTag, long delta)
            {
                assertThat(delta).isLessThanOrEqualTo(0);
                reservedBytes.addAndGet(delta);
                return immediateVoidFuture();
            }

            @Override
            public boolean tryReserveMemory(String allocationTag, long delta)
            {
                if (reservedBytes.get() + delta > limitBytes) {
                    return false;
                }
                reservedBytes.addAndGet(delta);
                return true;
            }
        };
        return newRootAggregatedMemoryContext(reservationHandler, 0).newLocalMemoryContext("test");
    }
}
