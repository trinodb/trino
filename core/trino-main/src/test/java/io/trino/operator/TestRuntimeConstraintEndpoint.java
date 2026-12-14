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
import com.google.common.collect.ImmutableSet;
import io.trino.execution.StageId;
import io.trino.connector.TestingColumnHandle;
import io.trino.execution.TaskId;
import io.trino.spi.QueryId;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintKind;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshot;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.CollectedConstraint;
import io.trino.sql.planner.runtimeconstraint.TestingUpperBoundPayload;
import io.trino.sql.planner.runtimeconstraint.TestingValuesPayload;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicReference;

import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.planner.runtimeconstraint.DistributedCompletionPolicy.UNION_ALL_PARTITIONS;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.FINAL;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.REFINING;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

final class TestRuntimeConstraintEndpoint
{
    private static final PlanNodeId SOURCE_ID = new PlanNodeId("native_top_n");
    private static final RuntimeConstraintId BOUND = new RuntimeConstraintId("bound");
    private static final RuntimeConstraintId REMOTE = new RuntimeConstraintId("remote");

    @Test
    void testSameTaskProducerOfItsOwnKind()
    {
        TaskRuntimeConstraintManager manager = manager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
        // an engine producer registers its own source during wiring
        context.registerSource(SOURCE_ID, ImmutableList.of(new CollectedConstraint(BOUND, RuntimeConstraintKind.SCALAR_BOUND, EQUAL, false, 0)), ImmutableList.of(BIGINT), UNION_ALL_PARTITIONS);
        RuntimeConstraintEndpoint endpoint = context.endpoint(context.enterOperator("native_scan", new RuntimeConstraintRequest(BOUND, 0)));

        assertThat(endpoint.producerLocality()).isEqualTo(RuntimeConstraintProducerLocality.SAME_TASK);
        assertThat(endpoint.isAwaitable()).isFalse();
        assertThat(endpoint.latest()).isEmpty();

        context.addContribution(SOURCE_ID, new TestingUpperBoundPayload(100));
        RuntimeConstraintSnapshot first = endpoint.waitForUpdate(0).join();
        assertThat(first.state()).isEqualTo(REFINING);
        assertThat(endpoint.payload(TestingUpperBoundPayload.class)).contains(new TestingUpperBoundPayload(100));

        context.addContribution(SOURCE_ID, new TestingUpperBoundPayload(40));
        RuntimeConstraintSnapshot second = endpoint.waitForUpdate(first.version()).join();
        assertThat(second.version()).isGreaterThan(first.version());
        assertThat(endpoint.payload(TestingUpperBoundPayload.class)).contains(new TestingUpperBoundPayload(40));
    }

    @Test
    void testScanDoesNotWaitForSameTaskSoundProducer()
    {
        // a scan may produce the input of the producer, so waiting for its first value would deadlock
        TaskRuntimeConstraintManager manager = manager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
        context.registerSource(SOURCE_ID, ImmutableList.of(new CollectedConstraint(BOUND, RuntimeConstraintKind.ORDERING_BOUND, EQUAL, false, 0)), ImmutableList.of(BIGINT), UNION_ALL_PARTITIONS);
        assertThat(scanFilter(context, "scan").isAwaitable()).isFalse();
    }

    @Test
    void testScanStopsWaitingWhenSameTaskSoundProducerRegisters()
    {
        TaskRuntimeConstraintManager manager = manager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
        DynamicFilter filter = scanFilter(context, "scan");
        assertThat(filter.isAwaitable()).isTrue();

        context.registerSource(SOURCE_ID, ImmutableList.of(new CollectedConstraint(BOUND, RuntimeConstraintKind.ORDERING_BOUND, EQUAL, false, 0)), ImmutableList.of(BIGINT), UNION_ALL_PARTITIONS);
        assertThat(filter.isAwaitable()).isFalse();
        assertThat(filter.isBlocked()).isDone();
        assertThat(filter.getCurrentPredicate().isAll()).isTrue();
    }

    private static DynamicFilter scanFilter(RuntimeConstraintWiringContext context, String scanName)
    {
        PlanNodeId scanId = new PlanNodeId(scanName);
        ColumnHandle column = new TestingColumnHandle("key");
        AtomicReference<DynamicFilter> filter = new AtomicReference<>();
        context.bindScan(scanId, column, context.enterOperator(scanName, new RuntimeConstraintRequest(BOUND, 0)));
        context.completeScan(scanId, ImmutableList.of(column), filter::set);
        return requireNonNull(filter.get(), "scan filter is not installed");
    }

    @Test
    void testProducerContributesItsOwnKindFromFinishedState()
    {
        TaskRuntimeConstraintManager manager = manager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
        PlanNodeId buildId = new PlanNodeId("native_build");
        RuntimeConstraintId membership = new RuntimeConstraintId("membership");
        // a native build registers a membership source, complete for consumers in its task
        context.registerBuildSource(buildId, ImmutableList.of(new CollectedConstraint(membership, 0)), ImmutableList.of(BIGINT), UNION_ALL_PARTITIONS);
        RuntimeConstraintEndpoint endpoint = context.endpoint(context.enterOperator("native_scan", new RuntimeConstraintRequest(membership, 0)));
        assertThat(endpoint.isAwaitable()).isTrue();

        // once its tables are complete, it contributes once, with its own exact kind
        context.addContribution(buildId, new TestingValuesPayload(ImmutableSet.of(11L, 13L)));
        RuntimeConstraintSnapshot snapshot = endpoint.waitForUpdate(0).join();
        assertThat(snapshot.state()).isEqualTo(FINAL);
        assertThat(endpoint.payload(TestingValuesPayload.class)).contains(new TestingValuesPayload(ImmutableSet.of(11L, 13L)));
        assertThat(endpoint.isAwaitable()).isFalse();
    }

    @Test
    void testConstraintFromAnotherTask()
    {
        TaskRuntimeConstraintManager manager = manager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
        RuntimeConstraintEndpoint endpoint = context.endpoint(context.enterOperator("native_scan", new RuntimeConstraintRequest(REMOTE, 0)));

        assertThat(endpoint.producerLocality()).isEqualTo(RuntimeConstraintProducerLocality.OTHER_TASK);
        assertThat(endpoint.isAwaitable()).isTrue();
        assertThat(endpoint.waitForUpdate(0)).isNotDone();
    }

    private static TaskRuntimeConstraintManager manager()
    {
        return new TaskRuntimeConstraintManager(
                new TaskId(new StageId(new QueryId("query"), 1), 0, 0),
                0,
                newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"),
                () -> {});
    }
}
