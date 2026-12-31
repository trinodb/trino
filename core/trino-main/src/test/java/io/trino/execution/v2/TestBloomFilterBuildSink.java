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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import io.airlift.units.DataSize;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.operator.BloomFilterBuildSource;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.operator.RuntimeConstraintWiringContext;
import io.trino.operator.TaskContext;
import io.trino.operator.TaskRuntimeConstraintManager;
import io.trino.spi.Page;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.OptionalInt;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThat;

class TestBloomFilterBuildSink
{
    private static final PlanNodeId JOIN_ID = new PlanNodeId("join");
    private static final DataSize FILTER_SIZE = DataSize.of(512, KILOBYTE);

    @Test
    void testBuildTakesTheMemoryOfTheFilter()
            throws Exception
    {
        try (V2DriverHarness harness = V2DriverHarness.create()) {
            // the query can hold the filter or the state of the build, but not both
            TaskContext task = harness.budgetedTask(DataSize.of(768, KILOBYTE), DataSize.of(4, MEGABYTE), MaintenanceHeadroom.NONE, new SpillSpaceTracker(DataSize.of(1, MEGABYTE)));
            TaskRuntimeConstraintManager manager = task.getRuntimeConstraintManager();
            BloomFilterBuildSource filter = new BloomFilterBuildSource(JOIN_ID, ImmutableList.of(BIGINT), ImmutableList.of(0), 1, FILTER_SIZE.toBytes(), OptionalInt.empty(), new NullSafeHashCompiler(new TypeOperators()));
            RuntimeConstraintWiringContext wiring = new RuntimeConstraintWiringContext(manager, TEST_SESSION);
            filter.completeWiring(wiring);
            wiring.bindRemoteSource(ImmutableList.of(new PlanFragmentId("2")), RuntimeConstraintRequest.bloomFilter(JOIN_ID, ImmutableList.of(0)));
            wiring.registerOutput(ImmutableList.of());

            EndpointFactory<Sink> build = V2DriverHarness.sink(1, context -> _ -> {
                assertThat(filter.reservedBytes()).isGreaterThanOrEqualTo(FILTER_SIZE.toBytes());
                try (OperatorMemory memory = OperatorMemory.create(context); OperatorMemory.Charge _ = memory.charge(FILTER_SIZE.toBytes())) {
                    assertThat(filter.reservedBytes()).isZero();
                }
                return true;
            });
            EndpointFactory<Sink> sink = getOnlyElement(BloomFilterBuildSink.createFactories(task, filter, ImmutableList.of(build), ImmutableList.of(ImmutableList.of(0))));
            EndpointFactory<Source> source = V2DriverHarness.values(ImmutableList.of(new Page(createLongSequenceBlock(0, 100))));
            harness.submit(task.addPipelineContext(0, true, true, false).addDriverContext(), source, ImmutableList.of(), sink, Optional.empty()).awaitSuccess();

            PartitionedBloomPayload payload = (PartitionedBloomPayload) getOnlyElement(manager.acknowledgeContributionsAndGetBatch(0).contributions()).payload();
            assertThat(payload.isPassAll(0)).isTrue();
        }
    }
}
