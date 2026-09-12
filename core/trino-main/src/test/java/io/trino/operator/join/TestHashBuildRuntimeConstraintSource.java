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
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.operator.RuntimeConstraintWiringContext;
import io.trino.operator.TaskRuntimeConstraintManager;
import io.trino.spi.QueryId;
import io.trino.spi.predicate.Domain;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.DistributedCompletionPolicy;
import io.trino.sql.planner.runtimeconstraint.RuntimeMembershipPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeMembershipPayload.Lane;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.runtimeconstraint.DistributedCompletionPolicy.EQUIVALENT_REPLICAS;
import static io.trino.sql.planner.runtimeconstraint.DistributedCompletionPolicy.UNION_ALL_PARTITIONS;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintNullMatchMode.ORDINARY;
import static org.assertj.core.api.Assertions.assertThat;

final class TestHashBuildRuntimeConstraintSource
{
    private static final PlanNodeId JOIN_ID = new PlanNodeId("join");

    @Test
    void testPartitionedBuildAbandonedBeforeItsOperatorsAdmitsNoRows()
    {
        TaskRuntimeConstraintManager manager = manager();
        JoinBridgeManager<TestingJoinBridge> bridge = new JoinBridgeManager<>(false, true, new TestingJoinBridge(), ImmutableList.of(BIGINT));
        bridge.incrementProbeFactoryCount();
        HashBuildRuntimeConstraintSource source = source(bridge, UNION_ALL_PARTITIONS);
        source.completeWiring(new RuntimeConstraintWiringContext(manager));

        // the probe finishes before any build operator is created
        bridge.probeOperatorFactoryClosed();

        assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions()).singleElement()
                .satisfies(contribution -> assertThat(contribution.payload())
                        .isEqualTo(new RuntimeMembershipPayload(ImmutableList.of(new Lane(Domain.none(BIGINT), false)), ORDINARY, false)));
    }

    @Test
    void testReplicatedBuildIsNotAbandoned()
    {
        TaskRuntimeConstraintManager manager = manager();
        JoinBridgeManager<TestingJoinBridge> bridge = new JoinBridgeManager<>(false, true, new TestingJoinBridge(), ImmutableList.of(BIGINT));
        bridge.incrementProbeFactoryCount();
        HashBuildRuntimeConstraintSource source = source(bridge, EQUIVALENT_REPLICAS);
        source.completeWiring(new RuntimeConstraintWiringContext(manager));

        bridge.probeOperatorFactoryClosed();

        // one replica's contribution would complete the constraint for every task
        assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions()).isEmpty();
    }

    private static HashBuildRuntimeConstraintSource source(JoinBridgeManager<?> bridge, DistributedCompletionPolicy policy)
    {
        return new HashBuildRuntimeConstraintSource(
                JOIN_ID,
                bridge,
                () -> ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                ImmutableList.of(0),
                Optional.empty(),
                HashBuildRuntimeConstraintSource.DEFAULT_LIMITS,
                new TypeOperators(),
                policy);
    }

    private static TaskRuntimeConstraintManager manager()
    {
        TaskId taskId = new TaskId(new StageId(new QueryId("query"), 0), 0, 0);
        return new TaskRuntimeConstraintManager(taskId, 0, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"), () -> {});
    }

    private static class TestingJoinBridge
            implements JoinBridge
    {
        @Override
        public OuterPositionIterator getOuterPositionIterator()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void destroy() {}

        @Override
        public ListenableFuture<Void> whenBuildFinishes()
        {
            return Futures.immediateVoidFuture();
        }
    }
}
