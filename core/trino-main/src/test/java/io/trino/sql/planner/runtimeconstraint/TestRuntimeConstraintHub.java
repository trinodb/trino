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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.server.remotetask.RuntimeConstraintPayloadStore;
import io.trino.spi.QueryId;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.CollectedConstraint;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.Source;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.CLOSED;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.DISABLED;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.FINAL;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.BLOCK_BYTES;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilterBuilder.MAX_SLAB_BYTES;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestRuntimeConstraintHub
{
    private static final QueryId QUERY_ID = new QueryId("query");
    private static final PlanFragmentId FRAGMENT_ID = new PlanFragmentId("1");
    private static final PlanNodeId JOIN = new PlanNodeId("join");
    private static final PlanNodeId OTHER_JOIN = new PlanNodeId("other");

    @Test
    void testUnionsEveryPartitionOnceTheStageIsSealed()
    {
        RuntimeConstraintHub hub = hub(Long.MAX_VALUE, Long.MAX_VALUE);
        CompletableFuture<RuntimeConstraintSnapshot> update = hub.waitForUpdate(constraint(JOIN), 0);
        PartitionedBloomPayload first = filter(2, 0);
        PartitionedBloomPayload second = filter(2, 1);

        // a contribution may arrive before any task of its stage registered the source, and is held until then
        hub.acceptContributions(task(0), batch(JOIN, 0, first, OptionalLong.empty()));
        assertThat(hub.getRetainedBytes()).isEqualTo(first.getRetainedSizeInBytes());
        hub.registerSource(task(0), source(JOIN, OptionalLong.empty()));
        hub.acceptContributions(task(1), batch(JOIN, 1, second, OptionalLong.empty()));
        assertThat(update).isNotDone();

        hub.sealProducerStage(FRAGMENT_ID, ImmutableSet.of(0, 1));
        assertThat(update.join()).satisfies(snapshot -> {
            assertThat(snapshot.state()).isEqualTo(FINAL);
            assertThat(snapshot.payload()).contains(RuntimeConstraintPayloadStore.publishedForm(first.union(second)));
        });
    }

    @Test
    void testSourceRegisteredAfterTheStageIsSealed()
    {
        RuntimeConstraintHub hub = hub(Long.MAX_VALUE, Long.MAX_VALUE);
        CompletableFuture<RuntimeConstraintSnapshot> update = hub.waitForUpdate(constraint(JOIN), 0);
        PartitionedBloomPayload first = filter(2, 0);
        PartitionedBloomPayload second = filter(2, 1);

        // the stage can schedule no more tasks before any of them reported the source, which then waits for the sealed partitions
        hub.sealProducerStage(FRAGMENT_ID, ImmutableSet.of(0, 1));
        hub.registerSource(task(0), source(JOIN, OptionalLong.empty()));
        hub.acceptContributions(task(0), batch(JOIN, 0, first, OptionalLong.empty()));
        assertThat(update).isNotDone();

        hub.acceptContributions(task(1), batch(JOIN, 1, second, OptionalLong.empty()));
        assertThat(update.join()).satisfies(snapshot -> {
            assertThat(snapshot.state()).isEqualTo(FINAL);
            assertThat(snapshot.payload()).contains(RuntimeConstraintPayloadStore.publishedForm(first.union(second)));
        });

        // every partition drained before any task reported the source, which then publishes the contributions held for it,
        // and the coordinator holds only the served copy
        RuntimeConstraintMemoryLimit coordinatorLimit = new RuntimeConstraintMemoryLimit(Long.MAX_VALUE);
        hub = hub(Long.MAX_VALUE, Long.MAX_VALUE, coordinatorLimit);
        update = hub.waitForUpdate(constraint(JOIN), 0);
        hub.sealProducerStage(FRAGMENT_ID, ImmutableSet.of(0, 1));
        hub.acceptContributions(task(0), batch(JOIN, 0, first, OptionalLong.empty()));
        hub.acceptContributions(task(1), batch(JOIN, 1, second, OptionalLong.empty()));
        hub.taskContributionsFinished(task(0), 1);
        hub.taskContributionsFinished(task(1), 1);
        assertThat(update).isNotDone();
        assertThat(coordinatorLimit.getReservedBytes()).isEqualTo(first.getRetainedSizeInBytes() + second.getRetainedSizeInBytes());

        hub.registerSource(task(0), source(JOIN, OptionalLong.empty()));
        assertThat(update).isDone();
        assertThat(update.join()).satisfies(snapshot -> {
            assertThat(snapshot.state()).isEqualTo(FINAL);
            assertThat(snapshot.payload()).contains(RuntimeConstraintPayloadStore.publishedForm(first.union(second)));
        });
        assertThat(coordinatorLimit.getReservedBytes()).isEqualTo(servedBytes(first.union(second)));

        // the group holds the reservation of the contributions held for it until it publishes, so another query that takes
        // every byte the coordinator has free in between cannot take the bytes its served form needs
        PartitionedBloomPayload wideFirst = filter(2, 0, nCopies(8, BIGINT));
        PartitionedBloomPayload wideSecond = filter(2, 1, nCopies(8, BIGINT));
        long heldBytes = wideFirst.getRetainedSizeInBytes() + wideSecond.getRetainedSizeInBytes();
        RuntimeConstraintMemoryLimit fullLimit = new RuntimeConstraintMemoryLimit(heldBytes);
        hub = new RuntimeConstraintHub(Long.MAX_VALUE, Long.MAX_VALUE, fullLimit, new RuntimeConstraintStats(), union -> {
            assertThat(fullLimit.getReservedBytes()).isEqualTo(heldBytes);
            assertThat(fullLimit.tryReserve(heldBytes - fullLimit.getReservedBytes())).isTrue();
            return RuntimeConstraintPayloadStore.publishedForm(union);
        });
        update = hub.waitForUpdate(constraint(JOIN), 0);
        hub.sealProducerStage(FRAGMENT_ID, ImmutableSet.of(0, 1));
        hub.acceptContributions(task(0), batch(JOIN, 0, wideFirst, OptionalLong.empty()));
        hub.acceptContributions(task(1), batch(JOIN, 1, wideSecond, OptionalLong.empty()));
        hub.registerSource(task(0), source(JOIN, OptionalLong.empty()));
        assertThat(update.join().state()).isEqualTo(FINAL);
        assertThat(hub.getRetainedBytes()).isEqualTo(servedBytes(wideFirst.union(wideSecond)));
    }

    @Test
    void testStageFinishedShortDisablesGroup()
    {
        RuntimeConstraintStats stats = new RuntimeConstraintStats();
        RuntimeConstraintHub hub = hub(Long.MAX_VALUE, Long.MAX_VALUE, stats);
        hub.registerSource(task(0), source(JOIN, OptionalLong.empty()));
        CompletableFuture<RuntimeConstraintSnapshot> update = hub.waitForUpdate(constraint(JOIN), 0);
        hub.sealProducerStage(FRAGMENT_ID, ImmutableSet.of(0, 1));

        // partition 1 finished without contributing, and the group is disabled only once partition 0's last contribution arrived
        hub.taskContributionsFinished(task(1), 0);
        hub.taskContributionsFinished(task(0), 1);
        assertThat(update).isNotDone();

        hub.acceptContributions(task(0), batch(JOIN, 0, filter(2, 0), OptionalLong.empty()));
        assertThat(update.join().state()).isEqualTo(DISABLED);
        assertThat(hub.getRetainedBytes()).isZero();
        assertThat(stats.getGroupsDisabledByShortStage().getTotalCount()).isEqualTo(1);
    }

    @Test
    void testQueryLimitCountsOneServedCopyPerGroup()
    {
        PartitionedBloomPayload filter = filter(1, 0);
        long servedBytes = servedBytes(filter);
        // the limit holds the union while the group collects, and then only the copy the coordinator serves it from
        long groupBytes = Math.max(filter.getRetainedSizeInBytes(), servedBytes);

        // the limit holds one group, but not a second
        RuntimeConstraintHub hub = hub(Long.MAX_VALUE, groupBytes);
        CompletableFuture<RuntimeConstraintSnapshot> join = hub.waitForUpdate(constraint(JOIN), 0);
        CompletableFuture<RuntimeConstraintSnapshot> otherJoin = hub.waitForUpdate(constraint(OTHER_JOIN), 0);
        hub.registerSource(task(0), source(JOIN, OptionalLong.empty()));
        hub.registerSource(task(0), source(OTHER_JOIN, OptionalLong.empty()));
        hub.sealProducerStage(FRAGMENT_ID, ImmutableSet.of(0));
        hub.acceptContributions(task(0), batch(JOIN, 0, filter, OptionalLong.empty()));
        hub.acceptContributions(task(0), batch(OTHER_JOIN, 0, filter, OptionalLong.empty()));
        assertThat(join.join().state()).isEqualTo(FINAL);
        assertThat(otherJoin.join().state()).isEqualTo(DISABLED);
        assertThat(hub.getRetainedBytes()).isEqualTo(servedBytes);

        // the constraints of one source share the copy, so the limit holds it once
        Source twoConstraints = new Source(
                JOIN,
                ImmutableList.of(new CollectedConstraint(constraint(JOIN)), new CollectedConstraint(constraint(OTHER_JOIN))),
                Optional.empty(),
                OptionalLong.empty());
        hub = hub(Long.MAX_VALUE, groupBytes);
        join = hub.waitForUpdate(constraint(JOIN), 0);
        otherJoin = hub.waitForUpdate(constraint(OTHER_JOIN), 0);
        hub.registerSource(task(0), twoConstraints);
        hub.sealProducerStage(FRAGMENT_ID, ImmutableSet.of(0));
        hub.acceptContributions(task(0), batch(JOIN, 0, filter, OptionalLong.empty()));
        assertThat(join.join().state()).isEqualTo(FINAL);
        assertThat(otherJoin.join().state()).isEqualTo(FINAL);
        assertThat(join.join().payload().orElseThrow()).isSameAs(otherJoin.join().payload().orElseThrow());
        assertThat(hub.getRetainedBytes()).isEqualTo(servedBytes);

        // one byte short, the group resolves both constraints disabled rather than failing the query, and releases what it
        // held
        hub = hub(Long.MAX_VALUE, groupBytes - 1);
        join = hub.waitForUpdate(constraint(JOIN), 0);
        otherJoin = hub.waitForUpdate(constraint(OTHER_JOIN), 0);
        hub.registerSource(task(0), twoConstraints);
        hub.sealProducerStage(FRAGMENT_ID, ImmutableSet.of(0));
        hub.acceptContributions(task(0), batch(JOIN, 0, filter, OptionalLong.empty()));
        assertThat(join.join().state()).isEqualTo(DISABLED);
        assertThat(otherJoin.join().state()).isEqualTo(DISABLED);
        assertThat(hub.getRetainedBytes()).isZero();
    }

    @Test
    void testQueryLimitHoldsThreeFullWidthFilters()
    {
        // each join's filter is as large as the default size of a filter, two partitions of the largest slab
        DynamicFilterConfig config = new DynamicFilterConfig();
        assertThat(2L * MAX_SLAB_BYTES).isEqualTo(config.getBloomFilterMaxSize().toBytes());
        RuntimeConstraintHub hub = hub(Long.MAX_VALUE, config.getBloomFilterMaxTotalSizePerQuery().toBytes());
        List<PlanNodeId> joins = ImmutableList.of(JOIN, OTHER_JOIN, new PlanNodeId("third"));
        List<CompletableFuture<RuntimeConstraintSnapshot>> updates = new ArrayList<>();
        for (PlanNodeId join : joins) {
            updates.add(hub.waitForUpdate(constraint(join), 0));
            hub.registerSource(task(0), source(join, OptionalLong.empty()));
        }
        hub.sealProducerStage(FRAGMENT_ID, ImmutableSet.of(0, 1));
        for (PlanNodeId join : joins) {
            for (int partition = 0; partition < 2; partition++) {
                SplitBlockBloomFilter fullSlab = new SplitBlockBloomFilter(1, new long[MAX_SLAB_BYTES / Long.BYTES]);
                PartitionedBloomPayload contribution = PartitionedBloomPayload.ofPartition(2, ImmutableList.of(BIGINT), partition, Optional.of(fullSlab));
                hub.acceptContributions(task(partition), batch(join, partition, contribution, OptionalLong.empty()));
            }
        }
        assertThat(updates).allSatisfy(update -> assertThat(update.join().state()).isEqualTo(FINAL));
    }

    @Test
    void testCoordinatorLimitIsSharedByQueries()
    {
        PartitionedBloomPayload filter = filter(1, 0);
        long servedBytes = servedBytes(filter);
        RuntimeConstraintMemoryLimit coordinatorLimit = new RuntimeConstraintMemoryLimit(Math.max(filter.getRetainedSizeInBytes(), servedBytes));
        RuntimeConstraintStats stats = new RuntimeConstraintStats();

        // one query's group fits the coordinator's limit and publishes
        RuntimeConstraintHub hub = hub(Long.MAX_VALUE, Long.MAX_VALUE, coordinatorLimit, stats);
        CompletableFuture<RuntimeConstraintSnapshot> join = hub.waitForUpdate(constraint(JOIN), 0);
        hub.registerSource(task(0), source(JOIN, OptionalLong.empty()));
        hub.sealProducerStage(FRAGMENT_ID, ImmutableSet.of(0));
        hub.acceptContributions(task(0), batch(JOIN, 0, filter, OptionalLong.empty()));
        assertThat(join.join().state()).isEqualTo(FINAL);
        assertThat(coordinatorLimit.getReservedBytes()).isEqualTo(servedBytes);

        // another query's group, within its own limit, finds the coordinator's full and resolves disabled rather than failing
        RuntimeConstraintHub otherHub = hub(Long.MAX_VALUE, Long.MAX_VALUE, coordinatorLimit, stats);
        CompletableFuture<RuntimeConstraintSnapshot> otherJoin = otherHub.waitForUpdate(constraint(JOIN), 0);
        otherHub.registerSource(task(0), source(JOIN, OptionalLong.empty()));
        otherHub.sealProducerStage(FRAGMENT_ID, ImmutableSet.of(0));
        otherHub.acceptContributions(task(0), batch(JOIN, 0, filter, OptionalLong.empty()));
        assertThat(otherJoin.join().state()).isEqualTo(DISABLED);
        assertThat(otherHub.getRetainedBytes()).isZero();
        assertThat(coordinatorLimit.getReservedBytes()).isEqualTo(servedBytes);
        assertThat(stats.getGroupsDisabledByMemoryLimit().getTotalCount()).isEqualTo(1);

        // a finished query returns its share
        hub.close();
        assertThat(coordinatorLimit.getReservedBytes()).isZero();
    }

    @Test
    void testSourceBudgetReplacesDefaultBudget()
    {
        // the default budget admits nothing, and the source's own budget admits its contribution, held and then merged
        RuntimeConstraintHub hub = hub(0, Long.MAX_VALUE);
        PartitionedBloomPayload filter = filter(1, 0);
        OptionalLong budget = OptionalLong.of(filter.getRetainedSizeInBytes());
        CompletableFuture<RuntimeConstraintSnapshot> update = hub.waitForUpdate(constraint(JOIN), 0);
        hub.acceptContributions(task(0), batch(JOIN, 0, filter, budget));
        hub.registerSource(task(0), source(JOIN, budget));
        hub.sealProducerStage(FRAGMENT_ID, ImmutableSet.of(0));
        assertThat(update.join().payload()).contains(RuntimeConstraintPayloadStore.publishedForm(filter));

        // a contribution held before its source registered counts against the same budget
        hub = hub(Long.MAX_VALUE, Long.MAX_VALUE);
        update = hub.waitForUpdate(constraint(JOIN), 0);
        hub.acceptContributions(task(0), batch(JOIN, 0, filter, OptionalLong.of(filter.getRetainedSizeInBytes() - 1)));
        assertThat(hub.getRetainedBytes()).isZero();
        hub.registerSource(task(0), source(JOIN, OptionalLong.empty()));
        assertThat(update.join().state()).isEqualTo(DISABLED);
    }

    @Test
    void testUndeliverableContributionsDisableTheTasksGroups()
    {
        RuntimeConstraintStats stats = new RuntimeConstraintStats();
        RuntimeConstraintHub hub = hub(Long.MAX_VALUE, Long.MAX_VALUE, stats);
        hub.registerSource(task(0), source(JOIN, OptionalLong.empty()));
        CompletableFuture<RuntimeConstraintSnapshot> join = hub.waitForUpdate(constraint(JOIN), 0);
        CompletableFuture<RuntimeConstraintSnapshot> otherJoin = hub.waitForUpdate(constraint(OTHER_JOIN), 0);
        hub.acceptContributions(task(0), batch(OTHER_JOIN, 0, filter(1, 0), OptionalLong.empty()));

        hub.contributionsUndeliverable(task(0));
        // including a group whose source the task registers later, which releases the contribution held for it
        hub.registerSource(task(0), source(OTHER_JOIN, OptionalLong.empty()));
        assertThat(join.join().state()).isEqualTo(DISABLED);
        assertThat(otherJoin.join().state()).isEqualTo(DISABLED);
        assertThat(hub.getRetainedBytes()).isZero();
        assertThat(stats.getGroupsDisabledByUndeliverableContributions().getTotalCount()).isEqualTo(2);
    }

    @Test
    void testMalformedBatchIsRejectedWhole()
    {
        RuntimeConstraintHub hub = hub(Long.MAX_VALUE, Long.MAX_VALUE);
        hub.registerSource(task(0), source(JOIN, OptionalLong.empty()));
        hub.sealProducerStage(FRAGMENT_ID, ImmutableSet.of(0));
        CompletableFuture<RuntimeConstraintSnapshot> update = hub.waitForUpdate(constraint(JOIN), 0);

        // the second contribution names another task's partition, so the first is not committed either
        RuntimeConstraintContributionBatch valid = batch(JOIN, 0, filter(1, 0), OptionalLong.empty());
        RuntimeConstraintContributionBatch malformed = new RuntimeConstraintContributionBatch(
                RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION,
                1,
                0,
                ImmutableList.<RuntimeConstraintContribution>builder()
                        .addAll(valid.contributions())
                        .addAll(batch(OTHER_JOIN, 1, filter(2, 1), OptionalLong.empty()).contributions())
                        .build());
        assertThatThrownBy(() -> hub.acceptContributions(task(0), malformed))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("contribution logical partition does not match task");
        assertThat(hub.getRetainedBytes()).isZero();

        hub.acceptContributions(task(0), valid);
        assertThat(update).isDone();
        assertThat(update.join().state()).isEqualTo(FINAL);
    }

    @Test
    void testCloseCompletesWaiters()
    {
        RuntimeConstraintHub hub = hub(Long.MAX_VALUE, Long.MAX_VALUE);
        hub.acceptContributions(task(0), batch(JOIN, 0, filter(1, 0), OptionalLong.empty()));
        CompletableFuture<RuntimeConstraintSnapshot> update = hub.waitForUpdate(constraint(JOIN), 0);

        hub.close();
        assertThat(update.join().state()).isEqualTo(CLOSED);
        assertThat(hub.waitForUpdate(constraint(JOIN), 0).join().state()).isEqualTo(CLOSED);
        assertThat(hub.getRetainedBytes()).isZero();
    }

    private static RuntimeConstraintHub hub(long maxRetainedBytes, long maxTotalRetainedBytes)
    {
        return hub(maxRetainedBytes, maxTotalRetainedBytes, new RuntimeConstraintStats());
    }

    private static RuntimeConstraintHub hub(long maxRetainedBytes, long maxTotalRetainedBytes, RuntimeConstraintStats stats)
    {
        return hub(maxRetainedBytes, maxTotalRetainedBytes, new RuntimeConstraintMemoryLimit(Long.MAX_VALUE), stats);
    }

    private static RuntimeConstraintHub hub(long maxRetainedBytes, long maxTotalRetainedBytes, RuntimeConstraintMemoryLimit coordinatorLimit)
    {
        return hub(maxRetainedBytes, maxTotalRetainedBytes, coordinatorLimit, new RuntimeConstraintStats());
    }

    private static RuntimeConstraintHub hub(long maxRetainedBytes, long maxTotalRetainedBytes, RuntimeConstraintMemoryLimit coordinatorLimit, RuntimeConstraintStats stats)
    {
        return new RuntimeConstraintHub(maxRetainedBytes, maxTotalRetainedBytes, coordinatorLimit, stats, RuntimeConstraintPayloadStore::publishedForm);
    }

    /// The bytes of the copy the coordinator serves the filter from once it publishes it.
    private static long servedBytes(RuntimeConstraintPayload filter)
    {
        return RuntimeConstraintPayloadStore.publishedForm(filter).getRetainedSizeInBytes();
    }

    private static Source source(PlanNodeId join, OptionalLong budget)
    {
        return new Source(join, ImmutableList.of(new CollectedConstraint(constraint(join))), Optional.empty(), budget);
    }

    private static RuntimeConstraintContributionBatch batch(PlanNodeId join, int partition, PartitionedBloomPayload payload, OptionalLong budget)
    {
        return new RuntimeConstraintContributionBatch(
                RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION,
                1,
                0,
                ImmutableList.of(new RuntimeConstraintContribution(
                        RuntimeConstraintHub.dynamicGroupId(join, Optional.empty()),
                        RuntimeConstraintHub.dynamicBindingId(join, Optional.empty()),
                        partition,
                        0,
                        payload,
                        budget)));
    }

    private static RuntimeConstraintId constraint(PlanNodeId join)
    {
        return RuntimeConstraintRequest.bloomFilterConstraintId(join);
    }

    private static PartitionedBloomPayload filter(int partitionCount, int partition)
    {
        return filter(partitionCount, partition, ImmutableList.of(BIGINT));
    }

    private static PartitionedBloomPayload filter(int partitionCount, int partition, List<Type> keyTypes)
    {
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(BLOCK_BYTES);
        builder.insert(new long[] {partition * 31L + 7}, 1);
        return PartitionedBloomPayload.ofPartition(partitionCount, keyTypes, partition, builder.build());
    }

    private static TaskId task(int partition)
    {
        // a pipelined stage runs the fragment of the same id
        return new TaskId(new StageId(QUERY_ID, 1), partition, 0);
    }
}
