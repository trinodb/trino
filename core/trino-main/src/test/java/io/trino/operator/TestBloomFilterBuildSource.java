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
import io.airlift.units.DataSize;
import io.trino.operator.TestRuntimeConstraintPipelineInitialization.OriginFactory;
import io.trino.operator.TestRuntimeConstraintPipelineInitialization.TestingOperatorFactory;
import io.trino.spi.Page;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.Source;
import io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.ArrayList;
import java.util.List;
import java.util.OptionalInt;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.operator.TestRuntimeConstraintPipelineInitialization.exchange;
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
    private static final PlanNodeId UPPER_JOIN_ID = new PlanNodeId("upper_join");
    private static final PlanFragmentId PROBE_FRAGMENT = new PlanFragmentId("2");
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
        BloomFilterBuildSource source = wiredSource(manager, OptionalInt.of(2));
        BloomFilterBuildSource.Collector first = collector(source, pipelineContext);
        BloomFilterBuildSource.Collector second = collector(source, pipelineContext);
        Page firstPage = new Page(createLongSequenceBlock(0, 100), createLongSequenceBlock(1_000, 1_100));
        Page secondPage = new Page(createLongsBlock(5L, null, 7L), createLongsBlock(9L, 10L, null));

        // an empty page reserves no slab
        first.addInput(firstPage.getRegion(0, 0));
        assertThat(taskContext.getMemoryReservation().toBytes()).isEqualTo(manager.getRetainedBytes());
        first.addInput(firstPage);
        second.addInput(secondPage);
        // both drivers insert into one filter, which the task holds, and each driver holds the hashes of its largest page
        assertThat(taskContext.getMemoryReservation().toBytes())
                .isEqualTo(manager.getRetainedBytes() + sizeOf(new long[1024 / Long.BYTES]) + sizeOf(new long[100]) + sizeOf(new long[3]));
        first.finish();
        assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions()).isEmpty();
        second.finish();

        PartitionedBloomPayload filter = (PartitionedBloomPayload) getOnlyElement(manager.acknowledgeContributionsAndGetBatch(0).contributions()).payload();
        int partition = taskContext.getTaskId().partitionId();
        assertThat(filter.partitionCount()).isEqualTo(PARTITION_COUNT);
        assertThat(filter.isPassAll(partition)).isFalse();
        // the two rows with a null key are left out
        assertThat(filter.partitions().getFirst().filter().orElseThrow().keyCount()).isEqualTo(101);
        // the probe side's partitioner hashes its keys with the generator of the system hash partitioning
        InterpretedHashGenerator partitionerHash = InterpretedHashGenerator.createPagePrefixHashGenerator(KEY_TYPES, HASH_COMPILER);
        for (int position = 0; position < firstPage.getPositionCount(); position++) {
            assertThat(filter.mightContain(partition, partitionerHash.hashPosition(position, firstPage))).isTrue();
        }
        assertThat(filter.mightContain(partition, partitionerHash.hashPosition(0, secondPage))).isTrue();
        assertThat(taskContext.getMemoryReservation().toBytes()).isEqualTo(manager.getRetainedBytes());
    }

    @Test
    void testBuildOfUnknownDriverCountContributesOnceEveryDriverFinished()
    {
        Page page = new Page(createLongSequenceBlock(0, 100), createLongSequenceBlock(1_000, 1_100));
        for (int driverCount = 0; driverCount <= 2; driverCount++) {
            for (int finishedFirst = 0; finishedFirst <= driverCount; finishedFirst++) {
                TaskContext taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);
                TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
                BloomFilterBuildSource source = wiredSource(manager, OptionalInt.empty());
                PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
                List<BloomFilterBuildSource.Collector> collectors = new ArrayList<>();
                for (int driver = 0; driver < driverCount; driver++) {
                    collectors.add(collector(source, pipelineContext));
                }
                collectors.forEach(collector -> collector.addInput(page));

                collectors.subList(0, finishedFirst).forEach(BloomFilterBuildSource.Collector::finish);
                // more drivers may follow those that finished
                assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions()).isEmpty();
                source.noMoreCollectors(driverCount);
                collectors.subList(finishedFirst, driverCount).forEach(collector -> {
                    assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions()).isEmpty();
                    collector.finish();
                });

                PartitionedBloomPayload filter = (PartitionedBloomPayload) getOnlyElement(manager.acknowledgeContributionsAndGetBatch(0).contributions()).payload();
                assertThat(filter.isPassAll(taskContext.getTaskId().partitionId())).isFalse();
                assertThat(filter.partitions().getFirst().filter().map(SplitBlockBloomFilter::keyCount).orElse(0L)).isEqualTo(driverCount * 100L);
            }
        }
    }

    @Test
    void testAbandonedBuildPassesEveryKeyAndReleasesItsMemory()
    {
        TaskContext taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        BloomFilterBuildSource source = wiredSource(manager, OptionalInt.of(2));
        BloomFilterBuildSource.Collector first = collector(source, pipelineContext);
        BloomFilterBuildSource.Collector second = collector(source, pipelineContext);
        first.addInput(new Page(createLongSequenceBlock(0, 100), createLongSequenceBlock(1_000, 1_100)));
        assertThat(taskContext.getMemoryReservation().toBytes()).isGreaterThan(manager.getRetainedBytes());

        // one driver closes before its input finished, as when the task is cancelled, while the other still runs
        first.close();
        second.addInput(new Page(createLongSequenceBlock(0, 100), createLongSequenceBlock(1_000, 1_100)));
        second.finish();

        assertContributesPassAll(taskContext, manager);
        assertThat(manager.getContributionSequence()).isEqualTo(1);
    }

    @Test
    void testBuildMissingDriversPassesEveryKey()
    {
        TaskContext taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        BloomFilterBuildSource source = wiredSource(manager, OptionalInt.of(2));
        BloomFilterBuildSource.Collector collector = collector(source, pipelineContext);
        collector.addInput(new Page(createLongSequenceBlock(0, 100), createLongSequenceBlock(1_000, 1_100)));
        collector.finish();
        assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions()).isEmpty();

        // the task stopped before it created the second of its two build drivers
        source.noMoreCollectors(1);

        assertContributesPassAll(taskContext, manager);
        assertThat(manager.getContributionSequence()).isEqualTo(1);
    }

    @Test
    void testFilterTheQueryCannotHoldPassesEveryKey()
    {
        // the query's memory cannot hold the 1 kB slab, so the build gives up the filter rather than failing the query
        TaskContext taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION, DataSize.of(1, KILOBYTE));
        TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        BloomFilterBuildSource source = wiredSource(manager, OptionalInt.of(2));
        BloomFilterBuildSource.Collector collector = collector(source, pipelineContext);

        collector.addInput(new Page(createLongSequenceBlock(0, 100), createLongSequenceBlock(1_000, 1_100)));

        assertContributesPassAll(taskContext, manager);
    }

    @Test
    void testOnlyJoinWhoseRequestLeavesTheTaskBuildsItsFilter()
    {
        TaskContext taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager, TEST_SESSION);
        BloomFilterBuildSource lower = new BloomFilterBuildSource(JOIN_ID, KEY_TYPES, ImmutableList.of(0, 1), PARTITION_COUNT, MAX_SIZE, OptionalInt.of(1), HASH_COMPILER);
        BloomFilterBuildSource upper = new BloomFilterBuildSource(UPPER_JOIN_ID, KEY_TYPES, ImmutableList.of(0, 1), PARTITION_COUNT, MAX_SIZE, OptionalInt.of(1), HASH_COMPILER);
        // two joins stacked in one stage: the lower join's probe reads a remote exchange, and the upper join's probe reads
        // the lower join's output, which stops the upper join's request
        DriverFactory probe = new DriverFactory(
                0,
                true,
                true,
                ImmutableList.of(
                        exchange(PROBE_FRAGMENT),
                        new OriginFactory(RuntimeConstraintRequest.bloomFilter(JOIN_ID, ImmutableList.of(0, 1))),
                        new OriginFactory(RuntimeConstraintRequest.bloomFilter(UPPER_JOIN_ID, ImmutableList.of(0, 1)))),
                OptionalInt.empty());
        DriverFactory lowerBuild = new DriverFactory(1, true, false, ImmutableList.of(new BuildFactory(lower)), OptionalInt.empty());
        DriverFactory upperBuild = new DriverFactory(2, true, false, ImmutableList.of(new BuildFactory(upper)), OptionalInt.empty());

        // the planner may wire the builds before the probe that decides whether their filters leave the task
        for (DriverFactory driverFactory : ImmutableList.of(lowerBuild, upperBuild, probe)) {
            driverFactory.initializeRuntimeConstraints(context);
        }
        context.registerOutput(ImmutableList.of(probe));

        assertThat(manager.getWiringReport().sources()).extracting(Source::sourceId).containsExactly(JOIN_ID);
        // the upper join's build collects no keys, holds no memory, and contributes nothing
        BloomFilterBuildSource.Collector collector = collector(upper, taskContext.addPipelineContext(2, true, false, false));
        collector.addInput(new Page(createLongSequenceBlock(0, 100), createLongSequenceBlock(1_000, 1_100)));
        collector.finish();
        assertThat(taskContext.getMemoryReservation().toBytes()).isEqualTo(manager.getRetainedBytes());
        assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions()).isEmpty();
    }

    /// A source in a task whose wiring sends the join's request out of the task.
    private static BloomFilterBuildSource wiredSource(TaskRuntimeConstraintManager manager, OptionalInt buildDriverCount)
    {
        BloomFilterBuildSource source = new BloomFilterBuildSource(JOIN_ID, KEY_TYPES, ImmutableList.of(0, 1), PARTITION_COUNT, MAX_SIZE, buildDriverCount, HASH_COMPILER);
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager, TEST_SESSION);
        source.completeWiring(context);
        context.bindRemoteSource(ImmutableList.of(PROBE_FRAGMENT), RuntimeConstraintRequest.bloomFilter(JOIN_ID, ImmutableList.of(0, 1)));
        context.registerOutput(ImmutableList.of());
        return source;
    }

    private static BloomFilterBuildSource.Collector collector(BloomFilterBuildSource source, PipelineContext pipelineContext)
    {
        return source.createCollector(pipelineContext.addDriverContext().addOperatorContext(0, JOIN_ID, "build"));
    }

    private static void assertContributesPassAll(TaskContext taskContext, TaskRuntimeConstraintManager manager)
    {
        PartitionedBloomPayload filter = (PartitionedBloomPayload) getOnlyElement(manager.acknowledgeContributionsAndGetBatch(0).contributions()).payload();
        assertThat(filter.partitions()).singleElement().satisfies(partition -> {
            assertThat(partition.partition()).isEqualTo(taskContext.getTaskId().partitionId());
            assertThat(partition.isPassAll()).isTrue();
        });
        assertThat(taskContext.getMemoryReservation().toBytes()).isEqualTo(manager.getRetainedBytes());
    }

    private static final class BuildFactory
            extends TestingOperatorFactory
    {
        private final BloomFilterBuildSource source;

        private BuildFactory(BloomFilterBuildSource source)
        {
            this.source = source;
        }

        @Override
        public void completeRuntimeConstraintWiring(RuntimeConstraintWiringContext context)
        {
            source.completeWiring(context);
        }
    }
}
