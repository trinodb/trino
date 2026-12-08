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
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.spi.QueryId;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.CollectedConstraint;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.planner.runtimeconstraint.DistributedCompletionPolicy.UNION_ALL_PARTITIONS;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintNullMatchMode.ORDINARY;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.CLOSED;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.FINAL;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.PENDING;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.REFINING;
import static org.assertj.core.api.Assertions.assertThat;

final class TestRuntimeConstraintRefinement
{
    private static final QueryId QUERY_ID = new QueryId("query");
    private static final PlanNodeId SOURCE_ID = new PlanNodeId("top_n");
    private static final RuntimeConstraintId CONSTRAINT_ID = new RuntimeConstraintId("bound");
    private static final ProducerGroupId GROUP_ID = RuntimeConstraintHub.dynamicGroupId(SOURCE_ID);
    private static final ProducerBindingId BINDING_ID = RuntimeConstraintHub.dynamicBindingId(SOURCE_ID);
    private static final ColumnHandle COLUMN = new TestingColumnHandle("key");

    @Test
    void testHubPublishesEachTighterBound()
    {
        RuntimeConstraintHub hub = hub();
        // nothing ever waits for a bound
        assertThat(hub.waitForInitialUnblock(CONSTRAINT_ID)).isDone();
        CompletableFuture<RuntimeConstraintSnapshot> first = hub.waitForUpdate(CONSTRAINT_ID, 0);

        hub.acceptContributions(task(0), batch(0, 1, new TestingUpperBoundPayload(100)));
        RuntimeConstraintSnapshot refined = first.join();
        assertThat(refined.state()).isEqualTo(REFINING);
        assertThat(refined.payload().orElseThrow()).isEqualTo(new TestingUpperBoundPayload(100));

        CompletableFuture<RuntimeConstraintSnapshot> second = hub.waitForUpdate(CONSTRAINT_ID, refined.version());
        assertThat(second).isNotDone();
        // another partition's bound tightens the published value
        hub.acceptContributions(task(1), batch(1, 1, new TestingUpperBoundPayload(40)));
        assertThat(second.join().payload().orElseThrow()).isEqualTo(new TestingUpperBoundPayload(40));
        // a looser bound cannot loosen it, and a newer version of the same partition still tightens it
        hub.acceptContributions(task(0), batch(0, 2, new TestingUpperBoundPayload(90)));
        assertThat(hub.get(CONSTRAINT_ID).payload().orElseThrow()).isEqualTo(new TestingUpperBoundPayload(40));
        hub.acceptContributions(task(1), batch(1, 2, new TestingUpperBoundPayload(25)));
        assertThat(hub.get(CONSTRAINT_ID).payload().orElseThrow()).isEqualTo(new TestingUpperBoundPayload(25));
        assertThat(hub.get(CONSTRAINT_ID).state()).isEqualTo(REFINING);

        // stage sealing does not complete a bound: it stays useful while its producers run
        hub.sealProducerStage(new PlanFragmentId("1"), Set.of(0, 1));
        assertThat(hub.get(CONSTRAINT_ID).state()).isEqualTo(REFINING);

        CompletableFuture<RuntimeConstraintSnapshot> closed = hub.waitForUpdate(CONSTRAINT_ID, hub.get(CONSTRAINT_ID).version());
        hub.close();
        assertThat(closed.join().state()).isEqualTo(CLOSED);
    }

    @Test
    void testGraphPropagatesEveryVersion()
    {
        AtomicLong reserved = new AtomicLong();
        try (RuntimeConstraintSubscriptions graph = new RuntimeConstraintSubscriptions(0, Long.MAX_VALUE, null, delta -> {
            reserved.addAndGet(delta);
            return true;
        }, _ -> CompletableFuture.completedFuture(null))) {
            List<CompletableFuture<RuntimeConstraintSnapshot>> versions = new ArrayList<>();
            for (int index = 0; index < 3; index++) {
                versions.add(new CompletableFuture<>());
            }
            graph.registerInput(new RuntimeConstraintSubscription.Input(CONSTRAINT_ID, CONSTRAINT_ID), afterVersion -> versions.get((int) afterVersion));
            // a non-identity transform retains a transformed payload for each version, in place of the previous one
            RuntimeConstraintSubscription comparison = RuntimeConstraintSubscription.create(CONSTRAINT_ID, CONSTRAINT_ID, "probe", RuntimeConstraintTransform.comparison(EQUAL, false));
            graph.register(comparison);

            versions.get(0).complete(RuntimeConstraintSnapshot.refining(CONSTRAINT_ID, 0, 1, new TestingUpperBoundPayload(100)));
            RuntimeConstraintSnapshot first = graph.waitForUpdate(comparison.id(), 0).join();
            assertThat(first.state()).isEqualTo(REFINING);
            assertThat(first.payload().orElseThrow().membershipProjection().scalarDomains()).containsExactly(atMost(100));
            long retainedAfterFirst = graph.retainedBytes();

            versions.get(1).complete(RuntimeConstraintSnapshot.refining(CONSTRAINT_ID, 0, 2, new TestingUpperBoundPayload(40)));
            RuntimeConstraintSnapshot second = graph.waitForUpdate(comparison.id(), first.version()).join();
            assertThat(second.payload().orElseThrow().membershipProjection().scalarDomains()).containsExactly(atMost(40));
            assertThat(graph.retainedBytes()).isEqualTo(retainedAfterFirst);

            versions.get(2).complete(RuntimeConstraintSnapshot.finalSnapshot(CONSTRAINT_ID, 0, 3, new TestingUpperBoundPayload(30)));
            RuntimeConstraintSnapshot last = graph.waitForUpdate(comparison.id(), second.version()).join();
            assertThat(last.state()).isEqualTo(FINAL);
            // a terminal node answers any later wait with its terminal snapshot
            assertThat(graph.waitForUpdate(comparison.id(), last.version())).isCompletedWithValue(last);
            assertThat(reserved.get()).isEqualTo(graph.retainedBytes());
        }
    }

    @Test
    void testDynamicFilterNarrowsWithoutWaiting()
    {
        try (RuntimeConstraintSubscriptions graph = new RuntimeConstraintSubscriptions(0, Long.MAX_VALUE, null, _ -> true, _ -> CompletableFuture.completedFuture(null))) {
            List<CompletableFuture<RuntimeConstraintSnapshot>> versions = List.of(new CompletableFuture<>(), new CompletableFuture<>(), new CompletableFuture<>());
            graph.registerInput(new RuntimeConstraintSubscription.Input(CONSTRAINT_ID, CONSTRAINT_ID), afterVersion -> versions.get((int) afterVersion));
            DynamicFilter filter = RuntimeConstraintDynamicFilter.create(graph, ImmutableList.of(new RuntimeConstraintWiringReport.Binding(CONSTRAINT_ID, COLUMN)), ImmutableList.of(COLUMN));

            versions.get(0).complete(RuntimeConstraintSnapshot.refining(CONSTRAINT_ID, 0, 1, new TestingUpperBoundPayload(100)));
            assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(Map.of(COLUMN, atMost(100))));
            assertThat(filter.isComplete()).isFalse();
            assertThat(filter.isAwaitable()).isFalse();
            assertThat(filter.isBlocked()).isDone();

            versions.get(1).complete(RuntimeConstraintSnapshot.refining(CONSTRAINT_ID, 0, 2, new TestingUpperBoundPayload(40)));
            assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(Map.of(COLUMN, atMost(40))));
            assertThat(filter.isComplete()).isFalse();

            versions.get(2).complete(RuntimeConstraintSnapshot.finalSnapshot(CONSTRAINT_ID, 0, 3, new TestingUpperBoundPayload(30)));
            assertThat(filter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(Map.of(COLUMN, atMost(30))));
            assertThat(filter.isComplete()).isTrue();
        }
    }

    @Test
    void testLaterSourceRegistrationKeepsRefining()
    {
        // with task retries, a contribution is committed when its task finishes
        RuntimeConstraintHub hub = new RuntimeConstraintHub(0, Long.MAX_VALUE, true);
        RuntimeConstraintWiringReport.Source source = new RuntimeConstraintWiringReport.Source(
                SOURCE_ID,
                ImmutableList.of(new CollectedConstraint(CONSTRAINT_ID, RuntimeConstraintKind.SCALAR_BOUND, EQUAL, false, 0)),
                ImmutableList.of(BIGINT),
                UNION_ALL_PARTITIONS);
        hub.registerSource(task(0), source);
        hub.registerConsumers(ImmutableList.of(new RuntimeConstraintWiringReport.Binding(CONSTRAINT_ID, COLUMN)));
        hub.acceptContributions(task(0), batch(0, 1, new TestingUpperBoundPayload(100)));
        hub.taskFinished(task(0), true, 1);
        assertThat(hub.get(CONSTRAINT_ID).state()).isEqualTo(REFINING);

        // registering another task's source replays the finished task, which must not freeze the bound
        hub.registerSource(task(1), source);
        assertThat(hub.get(CONSTRAINT_ID).state()).isEqualTo(REFINING);
        assertThat(hub.get(CONSTRAINT_ID).payload().orElseThrow()).isEqualTo(new TestingUpperBoundPayload(100));
    }

    @Test
    void testMembershipStaysCompletionOnly()
    {
        RuntimeConstraintHub hub = new RuntimeConstraintHub(0, Long.MAX_VALUE, false);
        RuntimeConstraintId membership = RuntimeConstraintRequest.joinConstraintId(SOURCE_ID, 0);
        hub.registerSource(task(0), new RuntimeConstraintWiringReport.Source(
                SOURCE_ID,
                ImmutableList.of(new CollectedConstraint(membership, 0)),
                ImmutableList.of(BIGINT),
                UNION_ALL_PARTITIONS));
        hub.registerConsumers(ImmutableList.of(new RuntimeConstraintWiringReport.Binding(membership, COLUMN)));
        assertThat(hub.waitForInitialUnblock(membership)).isNotDone();
        hub.acceptContributions(task(0), batch(0, 1, new RuntimeMembershipPayload(ImmutableList.of(Domain.singleValue(BIGINT, 11L)), ORDINARY)));
        assertThat(hub.get(membership).state()).isEqualTo(PENDING);
    }

    private static RuntimeConstraintHub hub()
    {
        RuntimeConstraintHub hub = new RuntimeConstraintHub(0, Long.MAX_VALUE, false);
        hub.registerSource(task(0), new RuntimeConstraintWiringReport.Source(
                SOURCE_ID,
                ImmutableList.of(new CollectedConstraint(CONSTRAINT_ID, RuntimeConstraintKind.SCALAR_BOUND, EQUAL, false, 0)),
                ImmutableList.of(BIGINT),
                UNION_ALL_PARTITIONS));
        hub.registerConsumers(ImmutableList.of(new RuntimeConstraintWiringReport.Binding(CONSTRAINT_ID, COLUMN)));
        return hub;
    }

    private static RuntimeConstraintContributionBatch batch(int partition, long version, RuntimeConstraintPayload payload)
    {
        return new RuntimeConstraintContributionBatch(
                RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION,
                version,
                0,
                ImmutableList.of(new RuntimeConstraintContribution(GROUP_ID, BINDING_ID, partition, 0, version, payload)));
    }

    private static TaskId task(int partition)
    {
        return new TaskId(new StageId(QUERY_ID, 1), partition, 0);
    }

    private static Domain atMost(long value)
    {
        return Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, value)), false);
    }

    private record TestingColumnHandle(String name)
            implements ColumnHandle {}
}
