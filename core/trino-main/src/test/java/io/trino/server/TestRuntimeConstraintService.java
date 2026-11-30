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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.execution.BaseTestSqlTaskManager.MockLocationFactory;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.server.remotetask.RuntimeConstraintPayloadStore;
import io.trino.spi.QueryId;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshot;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.RemoteRequest;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

import static io.trino.SystemSessionProperties.ENABLE_BLOOM_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.CLOSED;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

final class TestRuntimeConstraintService
{
    @Test
    void testRegistersOnlyQueriesFilteringWithBloomFiltersWithoutRetries()
    {
        RuntimeConstraintPayloadStore payloadStore = new RuntimeConstraintPayloadStore(new MockLocationFactory());
        RuntimeConstraintService service = new RuntimeConstraintService(new DynamicFilterConfig(), payloadStore);
        RuntimeConstraintSnapshot snapshot = RuntimeConstraintSnapshot.finalSnapshot(
                RuntimeConstraintRequest.bloomFilterConstraintId(new PlanNodeId("join")),
                0,
                1,
                RuntimeConstraintPayloadStore.publishedForm(PartitionedBloomPayload.ofPartition(1, ImmutableList.of(BIGINT), 0, Optional.empty())));

        // a query that does not filter with Bloom filters, or runs with task or query retries, takes no part
        for (Session session : ImmutableList.of(
                testSessionBuilder().setQueryId(new QueryId("bloom_disabled")).build(),
                session("dynamic_filtering_disabled", ENABLE_DYNAMIC_FILTERING, "false"),
                session("task_retries", RETRY_POLICY, "TASK"),
                session("query_retries", RETRY_POLICY, "QUERY"))) {
            service.registerQuery(session, ImmutableSet.of());
            assertThat(service.isQueryRegistered(session.getQueryId())).isFalse();
            assertThat(payloadStore.publish(session.getQueryId(), snapshot)).isEmpty();
        }

        Session session = session("enabled");
        service.registerQuery(session, ImmutableSet.of());
        assertThat(service.isQueryRegistered(session.getQueryId())).isTrue();
        assertThat(payloadStore.publish(session.getQueryId(), snapshot)).isPresent();

        List<RuntimeConstraintSnapshot> snapshots = new CopyOnWriteArrayList<>();
        service.registerRuntimeConstraintConsumer(new TaskId(new StageId(session.getQueryId(), 1), 0, 0), ImmutableSet.of(snapshot.constraintId()), snapshots::addAll);
        assertThat(snapshots).isEmpty();

        // the query finished, failed, or was canceled: everything it held is released, and a task still waiting for a constraint gets it closed
        service.removeQuery(session.getQueryId());
        assertThat(service.isQueryRegistered(session.getQueryId())).isFalse();
        assertThat(payloadStore.getRetainedSizeInBytes()).isZero();
        assertThat(snapshots).singleElement().satisfies(closed -> assertThat(closed.state()).isEqualTo(CLOSED));
    }

    @Test
    void testTaskOfUnknownQueryOrFragmentHasNoConstraint()
    {
        RuntimeConstraintService service = new RuntimeConstraintService(new DynamicFilterConfig(), new RuntimeConstraintPayloadStore(new MockLocationFactory()));
        RuntimeConstraintRequest request = RuntimeConstraintRequest.bloomFilter(new PlanNodeId("join"), ImmutableList.of(0));
        PlanFragmentId unknownFragment = new PlanFragmentId("99");
        RuntimeConstraintWiringReport report = new RuntimeConstraintWiringReport(
                ImmutableList.of(),
                ImmutableList.of(new RemoteRequest(ImmutableList.of(unknownFragment), request)),
                ImmutableList.of(request),
                ImmutableList.of());

        // a task of a query that was never registered, or was already removed, has nothing to exchange
        TaskId unregisteredTask = new TaskId(new StageId("unregistered", 1), 0, 0);
        List<RuntimeConstraintRequest> requests = new CopyOnWriteArrayList<>();
        List<RuntimeConstraintSnapshot> snapshots = new CopyOnWriteArrayList<>();
        service.registerTaskRuntimeConstraintWiring(unregisteredTask, new PlanFragmentId("1"), requests::addAll);
        service.addTaskRuntimeConstraintWiring(unregisteredTask, new PlanFragmentId("1"), report);
        assertThat(service.findAppliedRuntimeConstraints(unregisteredTask, new PlanFragmentId("1"))).isEmpty();
        service.registerRuntimeConstraintConsumer(unregisteredTask, ImmutableSet.of(request.constraintId()), snapshots::addAll);
        assertThat(snapshots).singleElement().satisfies(snapshot -> assertThat(snapshot.state()).isEqualTo(CLOSED));
        service.stageCannotScheduleMoreTasks(unregisteredTask.stageId(), 1);

        // a fragment whose tasks reported no sources has no constraint, and a request for its output waits for one
        Session session = session("registered");
        service.registerQuery(session, ImmutableSet.of());
        TaskId task = new TaskId(new StageId(session.getQueryId(), 1), 0, 0);
        service.addTaskRuntimeConstraintWiring(task, new PlanFragmentId("1"), report);
        assertThat(service.findAppliedRuntimeConstraints(task, unknownFragment)).isEmpty();
        service.registerTaskRuntimeConstraintWiring(new TaskId(new StageId(session.getQueryId(), 99), 0, 0), unknownFragment, requests::addAll);
        assertThat(requests).containsExactly(request);
        service.stageCannotScheduleMoreTasks(new StageId(session.getQueryId(), 98), 1);
    }

    @Test
    void testIgnoresRequestsForSharedFragments()
    {
        RuntimeConstraintService service = new RuntimeConstraintService(new DynamicFilterConfig(), new RuntimeConstraintPayloadStore(new MockLocationFactory()));
        PlanFragmentId joinFragment = new PlanFragmentId("1");
        PlanFragmentId sharedFragment = new PlanFragmentId("2");
        PlanFragmentId otherFragment = new PlanFragmentId("3");
        Session session = session("shared");
        service.registerQuery(session, ImmutableSet.of(sharedFragment));
        List<RuntimeConstraintRequest> sharedRequests = new CopyOnWriteArrayList<>();
        List<RuntimeConstraintRequest> otherRequests = new CopyOnWriteArrayList<>();
        service.registerTaskRuntimeConstraintWiring(new TaskId(new StageId(session.getQueryId(), 2), 0, 0), sharedFragment, sharedRequests::addAll);
        service.registerTaskRuntimeConstraintWiring(new TaskId(new StageId(session.getQueryId(), 3), 0, 0), otherFragment, otherRequests::addAll);

        // the join reads both fragments through one exchange
        RuntimeConstraintRequest request = RuntimeConstraintRequest.bloomFilter(new PlanNodeId("join"), ImmutableList.of(0));
        service.addTaskRuntimeConstraintWiring(
                new TaskId(new StageId(session.getQueryId(), 1), 0, 0),
                joinFragment,
                new RuntimeConstraintWiringReport(
                        ImmutableList.of(),
                        ImmutableList.of(new RemoteRequest(ImmutableList.of(sharedFragment, otherFragment), request)),
                        ImmutableList.of(),
                        ImmutableList.of()));
        // tasks that start after the request
        service.registerTaskRuntimeConstraintWiring(new TaskId(new StageId(session.getQueryId(), 2), 1, 0), sharedFragment, sharedRequests::addAll);
        service.registerTaskRuntimeConstraintWiring(new TaskId(new StageId(session.getQueryId(), 3), 1, 0), otherFragment, otherRequests::addAll);
        assertThat(sharedRequests).isEmpty();
        assertThat(otherRequests).containsExactly(request, request);
    }

    private static Session session(String queryId, String... properties)
    {
        Session.SessionBuilder builder = testSessionBuilder()
                .setQueryId(new QueryId(queryId))
                .setSystemProperty(ENABLE_BLOOM_DYNAMIC_FILTERING, "true");
        for (int index = 0; index < properties.length; index += 2) {
            builder.setSystemProperty(properties[index], properties[index + 1]);
        }
        return builder.build();
    }
}
