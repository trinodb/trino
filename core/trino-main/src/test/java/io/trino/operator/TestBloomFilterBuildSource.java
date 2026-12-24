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
import io.trino.spi.Page;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
class TestBloomFilterBuildSource
{
    private static final PlanNodeId JOIN_ID = new PlanNodeId("join");
    private static final List<Type> KEY_TYPES = ImmutableList.of(BIGINT, BIGINT);
    private static final int PARTITION_COUNT = 3;
    // a 1 kB slab for each of the three partitions
    private static final long MAX_SIZE = 3 * 1024;
    private static final NullSafeHashCompiler HASH_COMPILER = new NullSafeHashCompiler(new TypeOperators());

    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
    private final ScheduledExecutorService scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));

    @AfterAll
    void tearDown()
    {
        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }

    @Test
    void testContributesFilterOfEveryBuildKeyAndReleasesItsMemory()
    {
        TaskContext taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        BloomFilterBuildSource source = new BloomFilterBuildSource(JOIN_ID, KEY_TYPES, ImmutableList.of(0, 1), PARTITION_COUNT, MAX_SIZE, 2, HASH_COMPILER);
        source.completeWiring(new RuntimeConstraintWiringContext(manager));
        BloomFilterBuildSource.Collector first = source.createCollector(pipelineContext.addDriverContext());
        BloomFilterBuildSource.Collector second = source.createCollector(pipelineContext.addDriverContext());
        Page firstPage = new Page(createLongSequenceBlock(0, 100), createLongSequenceBlock(1_000, 1_100));
        Page secondPage = new Page(createLongsBlock(5L, null, 7L), createLongsBlock(9L, 10L, null));

        first.addInput(firstPage);
        second.addInput(secondPage);
        // both drivers insert into one filter, which the task holds
        assertThat(taskContext.getMemoryReservation().toBytes()).isEqualTo(manager.getRetainedBytes() + sizeOf(new long[1024 / Long.BYTES]));
        first.finish();
        assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions()).isEmpty();
        second.finish();

        PartitionedBloomPayload filter = (PartitionedBloomPayload) getOnlyElement(manager.acknowledgeContributionsAndGetBatch(0).contributions()).payload();
        int partition = taskContext.getTaskId().partitionId();
        assertThat(filter.partitionCount()).isEqualTo(PARTITION_COUNT);
        assertThat(filter.isPassAll(partition)).isFalse();
        // the probe side's partitioner hashes its keys with the generator of the system hash partitioning
        InterpretedHashGenerator partitionerHash = InterpretedHashGenerator.createPagePrefixHashGenerator(KEY_TYPES, HASH_COMPILER);
        for (int position = 0; position < firstPage.getPositionCount(); position++) {
            assertThat(filter.mightContain(partition, partitionerHash.hashPosition(position, firstPage))).isTrue();
        }
        assertThat(filter.mightContain(partition, partitionerHash.hashPosition(0, secondPage))).isTrue();
        assertThat(taskContext.getMemoryReservation().toBytes()).isEqualTo(manager.getRetainedBytes());
    }

    @Test
    void testAbandonedBuildPassesEveryKeyAndReleasesItsMemory()
    {
        TaskContext taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        BloomFilterBuildSource source = new BloomFilterBuildSource(JOIN_ID, KEY_TYPES, ImmutableList.of(0, 1), PARTITION_COUNT, MAX_SIZE, 2, HASH_COMPILER);
        source.completeWiring(new RuntimeConstraintWiringContext(manager));
        BloomFilterBuildSource.Collector collector = source.createCollector(pipelineContext.addDriverContext());
        collector.addInput(new Page(createLongSequenceBlock(0, 100), createLongSequenceBlock(1_000, 1_100)));
        assertThat(taskContext.getMemoryReservation().toBytes()).isGreaterThan(manager.getRetainedBytes());

        // the driver closes before its input finished, as when the task is cancelled
        collector.close();

        PartitionedBloomPayload filter = (PartitionedBloomPayload) getOnlyElement(manager.acknowledgeContributionsAndGetBatch(0).contributions()).payload();
        assertThat(filter.partitions()).singleElement().satisfies(partition -> {
            assertThat(partition.partition()).isEqualTo(taskContext.getTaskId().partitionId());
            assertThat(partition.isPassAll()).isTrue();
        });
        assertThat(taskContext.getMemoryReservation().toBytes()).isEqualTo(manager.getRetainedBytes());
    }
}
