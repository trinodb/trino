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
package io.trino.operator.join;

import com.google.common.collect.ImmutableList;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.operator.DriverContext;
import io.trino.operator.Operator;
import io.trino.operator.RuntimeConstraintCollectionLimits;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.operator.RuntimeConstraintWiringContext;
import io.trino.operator.TaskContext;
import io.trino.operator.TaskRuntimeConstraintManager;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.predicate.Domain;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.DistributedCompletionPolicy;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.CollectedConstraint;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.Source;
import io.trino.sql.planner.runtimeconstraint.RuntimeMembershipPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeMembershipPayload.Lane;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.RuntimeConstraintRequest.joinConstraintId;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.planner.runtimeconstraint.DistributedCompletionPolicy.EQUIVALENT_REPLICAS;
import static io.trino.sql.planner.runtimeconstraint.DistributedCompletionPolicy.UNION_ALL_PARTITIONS;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintHub.dynamicBindingId;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintNullMatchMode.ORDINARY;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestNestedLoopRuntimeConstraintSource
{
    private static final PlanNodeId JOIN_ID = new PlanNodeId("join");
    private static final RuntimeConstraintId FIRST_ID = joinConstraintId(JOIN_ID, 0);
    private static final RuntimeConstraintId SECOND_ID = joinConstraintId(JOIN_ID, 1);
    private static final RuntimeConstraintCollectionLimits LIMITS = new RuntimeConstraintCollectionLimits(10, DataSize.ofBytes(1_024), 10, DataSize.ofBytes(1_024));

    @Test
    void testComparisonsRegisterSourceAfterWiring()
    {
        TaskRuntimeConstraintManager manager = manager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
        NestedLoopRuntimeConstraintSource source = source(ImmutableList.of(BIGINT, BIGINT), UNION_ALL_PARTITIONS);

        RuntimeConstraintRequest first = source.addComparison(0, 0, EQUAL, false, BIGINT, context);
        RuntimeConstraintRequest duplicate = source.addComparison(0, 0, EQUAL, false, BIGINT, context);
        RuntimeConstraintRequest second = source.addComparison(1, 1, LESS_THAN, false, BIGINT, context);

        assertThat(first).isEqualTo(new RuntimeConstraintRequest(FIRST_ID, 0, EQUAL, false, BIGINT));
        assertThat(duplicate).isEqualTo(first);
        assertThat(second).isEqualTo(new RuntimeConstraintRequest(SECOND_ID, 1, LESS_THAN, false, BIGINT));

        // registration waits for the deferred wiring actions
        assertThat(context.getReport().sources()).isEmpty();
        assertThatThrownBy(() -> manager.addContribution(dynamicBindingId(JOIN_ID), noRows(2)))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("producer binding is not registered");

        context.finish();

        assertThat(context.getReport().sources()).containsExactly(new Source(
                JOIN_ID,
                ImmutableList.of(
                        new CollectedConstraint(FIRST_ID, EQUAL, false, 0),
                        new CollectedConstraint(SECOND_ID, LESS_THAN, false, 1)),
                ImmutableList.of(BIGINT, BIGINT),
                UNION_ALL_PARTITIONS));
        assertThatCode(() -> manager.addContribution(dynamicBindingId(JOIN_ID), noRows(2)))
                .doesNotThrowAnyException();
    }

    @Test
    void testCollectorContributesAfterNoMoreOperators()
    {
        try (var executor = newCachedThreadPool();
                var scheduledExecutor = newScheduledThreadPool(1)) {
            TaskContext taskContext = createTaskContext(executor, scheduledExecutor, testSessionBuilder().build());
            DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
            TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
            RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);

            // without bindings there is nothing to collect
            NestedLoopRuntimeConstraintSource unbound = source(ImmutableList.of(BIGINT), UNION_ALL_PARTITIONS);
            assertThat(unbound.createCollector(driverContext, driverContext.addOperatorContext(0, JOIN_ID, "test"))).isNull();

            NestedLoopRuntimeConstraintSource source = source(ImmutableList.of(BIGINT), UNION_ALL_PARTITIONS);
            source.addComparison(0, 0, EQUAL, false, BIGINT, context);
            // collection stays local without task retry
            List<List<RuntimeConstraintRequest>> forwarded = new ArrayList<>();
            source.registerBuildInput(forwarded::add, context);
            context.finish();
            assertThat(forwarded).isEmpty();

            Operator collector = source.createCollector(driverContext, driverContext.addOperatorContext(1, JOIN_ID, "test"));
            assertThat(collector).isNotNull();
            collector.addInput(new Page(createLongsBlock(11L)));
            collector.finish();

            // the partition count is unknown until no more operators are created
            assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions()).isEmpty();

            source.noMoreOperators();

            assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions()).singleElement()
                    .satisfies(contribution -> assertThat(contribution.payload())
                            .isEqualTo(new RuntimeMembershipPayload(ImmutableList.of(new Lane(Domain.singleValue(BIGINT, 11L), false)), ORDINARY, true)));
        }
    }

    @Test
    void testTaskRetryRelocatesCollection()
    {
        Session session = testSessionBuilder()
                .setSystemProperty(RETRY_POLICY, "TASK")
                .build();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager(), true, null, null, null, session);
        assertThat(context.isTaskRetry()).isTrue();
        NestedLoopRuntimeConstraintSource source = source(ImmutableList.of(BIGINT, BIGINT), UNION_ALL_PARTITIONS);
        source.addComparison(0, 0, EQUAL, false, BIGINT, context);

        List<List<RuntimeConstraintRequest>> forwarded = new ArrayList<>();
        source.registerBuildInput(forwarded::add, context);

        assertThat(forwarded).containsExactly(
                ImmutableList.of(RuntimeConstraintRequest.collection(FIRST_ID, 0, EQUAL, false, BIGINT, false)));

        source.addComparison(1, 1, LESS_THAN, false, BIGINT, context);
        // a known comparison is not forwarded again
        source.addComparison(0, 0, EQUAL, false, BIGINT, context);

        assertThat(forwarded).containsExactly(
                ImmutableList.of(RuntimeConstraintRequest.collection(FIRST_ID, 0, EQUAL, false, BIGINT, false)),
                ImmutableList.of(RuntimeConstraintRequest.collection(SECOND_ID, 1, LESS_THAN, false, BIGINT, false)));

        try (var executor = newCachedThreadPool();
                var scheduledExecutor = newScheduledThreadPool(1)) {
            TaskContext taskContext = createTaskContext(executor, scheduledExecutor, testSessionBuilder().build());
            DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
            // the build input collects instead of the nested loop build
            assertThat(source.createCollector(driverContext, driverContext.addOperatorContext(0, JOIN_ID, "test"))).isNull();
        }
    }

    @Test
    void testPartitionedBuildAbandonedBeforeItsOperatorsAdmitsNoRows()
    {
        TaskRuntimeConstraintManager manager = manager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
        NestedLoopRuntimeConstraintSource source = source(ImmutableList.of(BIGINT), UNION_ALL_PARTITIONS);
        source.addComparison(0, 0, EQUAL, false, BIGINT, context);
        context.finish();

        // no operator was created, so the contribution goes through the wiring context
        source.abandonCollection();

        assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions()).singleElement()
                .satisfies(contribution -> assertThat(contribution.payload()).isEqualTo(noRows(1)));
    }

    @Test
    void testReplicatedBuildIsNotAbandoned()
    {
        TaskRuntimeConstraintManager manager = manager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
        NestedLoopRuntimeConstraintSource source = source(ImmutableList.of(BIGINT), EQUIVALENT_REPLICAS);
        source.addComparison(0, 0, EQUAL, false, BIGINT, context);
        context.finish();

        source.abandonCollection();

        // one replica's contribution would complete the constraint for every task
        assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions()).isEmpty();
    }

    private static RuntimeMembershipPayload noRows(int lanes)
    {
        return new RuntimeMembershipPayload(Collections.nCopies(lanes, new Lane(Domain.none(BIGINT), false)), ORDINARY, false);
    }

    private static NestedLoopRuntimeConstraintSource source(List<Type> buildTypes, DistributedCompletionPolicy policy)
    {
        return new NestedLoopRuntimeConstraintSource(JOIN_ID, buildTypes, LIMITS, new TypeOperators(), policy);
    }

    private static TaskRuntimeConstraintManager manager()
    {
        TaskId taskId = new TaskId(new StageId(new QueryId("query"), 0), 0, 0);
        return new TaskRuntimeConstraintManager(taskId, 0, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"), () -> {});
    }
}
