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
import java.util.Map;
import java.util.OptionalInt;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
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
import static java.lang.Math.min;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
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
    // a driver buffers up to 64 hashes for each of the 32 regions of a slab of 32 blocks or more
    private static final long INSERTER_BYTES = sizeOf(new long[32 * 64]) + sizeOf(new int[32]);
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
        BloomFilterBuildSource source = wiredSource(manager);
        BloomFilterBuildSource.Collector first = collector(source, pipelineContext);
        BloomFilterBuildSource.Collector second = collector(source, pipelineContext);
        Page firstPage = new Page(createLongSequenceBlock(0, 100), createLongSequenceBlock(1_000, 1_100));
        Page secondPage = new Page(createLongsBlock(5L, null, 7L), createLongsBlock(9L, 10L, null));

        // an empty page reserves no memory of the filter
        first.addInput(firstPage.getRegion(0, 0));
        assertThat(taskContext.getMemoryReservation().toBytes()).isEqualTo(manager.getRetainedBytes());
        first.addInput(firstPage);
        second.addInput(secondPage);
        // the first page overflows the 32 hashes the builder buffers, so both drivers insert into one slab, which the task
        // holds, and each driver holds the hashes of its largest page and its insert buffers
        assertThat(taskContext.getMemoryReservation().toBytes())
                .isEqualTo(manager.getRetainedBytes() + sizeOf(new long[1024 / Long.BYTES]) + sizeOf(new long[100]) + sizeOf(new long[3]) + 2 * INSERTER_BYTES);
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
    void testAbandonedBuildPassesEveryKeyAndReleasesItsMemory()
    {
        TaskContext taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        BloomFilterBuildSource source = wiredSource(manager);
        BloomFilterBuildSource.Collector first = collector(source, pipelineContext);
        BloomFilterBuildSource.Collector second = collector(source, pipelineContext);
        first.addInput(new Page(createLongSequenceBlock(0, 100), createLongSequenceBlock(1_000, 1_100)));
        assertThat(taskContext.getMemoryReservation().toBytes()).isGreaterThan(manager.getRetainedBytes());

        // one driver closes before its input finished, as when the task is cancelled, while the other still runs; the
        // driver's hashes and insert buffers are released with the slab
        first.close();
        assertThat(taskContext.getMemoryReservation().toBytes()).isEqualTo(manager.getRetainedBytes());
        second.addInput(new Page(createLongSequenceBlock(0, 100), createLongSequenceBlock(1_000, 1_100)));
        second.finish();

        assertContributesPassAll(taskContext, manager);
        assertThat(manager.getContributionSequence()).isEqualTo(1);
    }

    @Test
    void testBuildWithTooManyRowsReleasesItsMemoryBeforeDriversFinish()
    {
        TaskContext taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        BloomFilterBuildSource source = wiredSource(manager);
        BloomFilterBuildSource.Collector first = collector(source, pipelineContext);
        BloomFilterBuildSource.Collector second = collector(source, pipelineContext);
        // both drivers insert into the slab, and hold hashes in their region buffers
        first.addInput(new Page(createLongSequenceBlock(0, 100), createLongSequenceBlock(1_000, 1_100)));
        second.addInput(new Page(createLongSequenceBlock(100, 200), createLongSequenceBlock(1_100, 1_200)));
        assertThat(taskContext.getMemoryReservation().toBytes())
                .isEqualTo(manager.getRetainedBytes() + sizeOf(new long[1024 / Long.BYTES]) + 2 * (sizeOf(new long[100]) + INSERTER_BYTES));

        // the first driver's next page takes the build past the 2,048 rows the 1 kB slab holds at 4 bits per key, so the
        // filter is abandoned, and the slab and the first driver's hashes and insert buffers are released at once
        first.addInput(new Page(createLongSequenceBlock(200, 2_100), createLongSequenceBlock(1_200, 3_100)));
        assertThat(taskContext.getMemoryReservation().toBytes()).isEqualTo(manager.getRetainedBytes() + sizeOf(new long[100]) + INSERTER_BYTES);

        // the second driver releases its hashes and insert buffers on its next page, and the partition passes every key
        // before either driver finished
        second.addInput(new Page(createLongSequenceBlock(2_100, 2_200), createLongSequenceBlock(3_100, 3_200)));
        assertContributesPassAll(taskContext, manager);

        first.finish();
        second.finish();
        assertThat(manager.getContributionSequence()).isEqualTo(1);
    }

    @Test
    void testConcurrentDriversBuildTheFilterOfOneDriver()
            throws Exception
    {
        // a 64 kB slab, whose builder buffers the first 2,048 hashes; each driver's 20,000 rows fill its 32 region buffers
        // many times over and leave them partly full when the driver finishes
        long maxSize = PARTITION_COUNT * 65_536L;
        int drivers = 4;
        List<List<Page>> driverPages = new ArrayList<>();
        for (int driver = 0; driver < drivers; driver++) {
            // each driver shares half of its keys with the next
            driverPages.add(pages(driver * 10_000, driver * 10_000 + 20_000));
        }

        TaskContext taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        BloomFilterBuildSource source = wiredSource(manager, maxSize, drivers);
        CyclicBarrier start = new CyclicBarrier(drivers);
        List<Future<?>> builds = new ArrayList<>();
        for (List<Page> pages : driverPages) {
            BloomFilterBuildSource.Collector collector = collector(source, pipelineContext);
            builds.add(executor.submit(() -> {
                start.await(10, SECONDS);
                for (Page page : pages) {
                    collector.addInput(page);
                }
                collector.finish();
                return null;
            }));
        }
        for (Future<?> build : builds) {
            build.get(10, SECONDS);
        }

        // one driver given every page of the drivers builds the same filter
        TaskContext oneDriverTaskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        TaskRuntimeConstraintManager oneDriverManager = oneDriverTaskContext.getRuntimeConstraintManager();
        BloomFilterBuildSource oneDriverSource = wiredSource(oneDriverManager, maxSize, 1);
        BloomFilterBuildSource.Collector oneDriver = collector(oneDriverSource, oneDriverTaskContext.addPipelineContext(0, true, true, false));
        for (List<Page> pages : driverPages) {
            for (Page page : pages) {
                oneDriver.addInput(page);
            }
        }
        oneDriver.finish();

        SplitBlockBloomFilter filter = contributedFilter(manager);
        assertThat(filter.keyCount()).isEqualTo(drivers * 20_000L);
        assertThat(filter).isEqualTo(contributedFilter(oneDriverManager));
        assertThat(taskContext.getMemoryReservation().toBytes()).isEqualTo(manager.getRetainedBytes());
    }

    @Test
    void testSmallBuildHoldsNoSlab()
    {
        // a 1 MB slab, whose builder buffers the first 8,192 hashes
        TaskContext taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
        BloomFilterBuildSource source = wiredSource(manager, PARTITION_COUNT * 1024L * 1024, 1);
        BloomFilterBuildSource.Collector collector = collector(source, taskContext.addPipelineContext(0, true, true, false));
        // the 1,000 rows need a 2 kB filter; a source whose slab is 2 kB buffers only 64 hashes, so its first page allocates
        // the slab and the same rows are built through the slab
        TaskContext slabTaskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        TaskRuntimeConstraintManager slabManager = slabTaskContext.getRuntimeConstraintManager();
        BloomFilterBuildSource slabSource = wiredSource(slabManager, PARTITION_COUNT * 2048L, 1);
        BloomFilterBuildSource.Collector slabCollector = collector(slabSource, slabTaskContext.addPipelineContext(0, true, true, false));

        for (int start = 0; start < 1_000; start += 100) {
            Page page = new Page(createLongSequenceBlock(start, start + 100), createLongSequenceBlock(start + 1_000, start + 1_100));
            collector.addInput(page);
            slabCollector.addInput(page);
            // the task holds the buffer and the driver the hashes of its page, but never the slab or insert buffers
            assertThat(taskContext.getMemoryReservation().toBytes()).isEqualTo(manager.getRetainedBytes() + sizeOf(new long[8192]) + sizeOf(new long[100]));
            assertThat(slabTaskContext.getMemoryReservation().toBytes()).isEqualTo(slabManager.getRetainedBytes() + sizeOf(new long[2048 / Long.BYTES]) + sizeOf(new long[100]) + INSERTER_BYTES);
        }
        collector.finish();
        slabCollector.finish();

        // the buffered build is the filter the slab holds
        SplitBlockBloomFilter filter = contributedFilter(manager);
        assertThat(filter.keyCount()).isEqualTo(1_000);
        assertThat(filter.slabSizeInBytes()).isEqualTo(2048);
        assertThat(filter).isEqualTo(contributedFilter(slabManager));
        assertThat(taskContext.getMemoryReservation().toBytes()).isEqualTo(manager.getRetainedBytes());
    }

    @Test
    void testBuildMissingDriversPassesEveryKey()
    {
        TaskContext taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        BloomFilterBuildSource source = wiredSource(manager);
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
        // the query's memory cannot hold all the memory of the filter, so the build gives up the filter rather than failing
        // the query, and releases what it holds; every first page overflows the 32 hashes the builder of the 1 kB slab buffers
        List<Map.Entry<DataSize, Integer>> cases = ImmutableList.of(
                // holds the builder's buffer, but not the driver's hashes
                Map.entry(DataSize.of(1, KILOBYTE), 100),
                // holds the builder's buffer and the driver's hashes, but not the slab
                Map.entry(DataSize.of(1, KILOBYTE), 40),
                // holds the slab and the driver's hashes, but not its insert buffers
                Map.entry(DataSize.of(2, KILOBYTE), 100));
        for (Map.Entry<DataSize, Integer> queryMaxMemoryAndRows : cases) {
            TaskContext taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION, queryMaxMemoryAndRows.getKey());
            TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
            PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
            BloomFilterBuildSource source = wiredSource(manager);
            BloomFilterBuildSource.Collector collector = collector(source, pipelineContext);

            int rows = queryMaxMemoryAndRows.getValue();
            collector.addInput(new Page(createLongSequenceBlock(0, rows), createLongSequenceBlock(1_000, 1_000 + rows)));

            assertContributesPassAll(taskContext, manager);
        }
    }

    @Test
    void testOnlyJoinWhoseRequestLeavesTheTaskBuildsItsFilter()
    {
        TaskContext taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager, TEST_SESSION);
        BloomFilterBuildSource lower = new BloomFilterBuildSource(JOIN_ID, KEY_TYPES, ImmutableList.of(0, 1), PARTITION_COUNT, MAX_SIZE, 1, HASH_COMPILER);
        BloomFilterBuildSource upper = new BloomFilterBuildSource(UPPER_JOIN_ID, KEY_TYPES, ImmutableList.of(0, 1), PARTITION_COUNT, MAX_SIZE, 1, HASH_COMPILER);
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

        // as the planner does, wire the builds before the probe that decides whether their filters leave the task, and
        // complete the builds' wiring once every pipeline is wired
        List<DriverFactory> driverFactories = ImmutableList.of(lowerBuild, upperBuild, probe);
        for (DriverFactory driverFactory : driverFactories) {
            driverFactory.initializeRuntimeConstraints(context);
        }
        for (DriverFactory driverFactory : driverFactories) {
            driverFactory.completeRuntimeConstraintWiring(context);
        }

        assertThat(manager.getWiringReport().sources()).extracting(Source::sourceId).containsExactly(JOIN_ID);
        // the upper join's build collects no keys, holds no memory, and contributes nothing
        BloomFilterBuildSource.Collector collector = collector(upper, taskContext.addPipelineContext(2, true, false, false));
        collector.addInput(new Page(createLongSequenceBlock(0, 100), createLongSequenceBlock(1_000, 1_100)));
        collector.finish();
        assertThat(taskContext.getMemoryReservation().toBytes()).isEqualTo(manager.getRetainedBytes());
        assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions()).isEmpty();
    }

    /// A source of two build drivers, in a task whose wiring sends the join's request out of the task.
    private static BloomFilterBuildSource wiredSource(TaskRuntimeConstraintManager manager)
    {
        return wiredSource(manager, MAX_SIZE, 2);
    }

    private static BloomFilterBuildSource wiredSource(TaskRuntimeConstraintManager manager, long maxSize, int buildDriverCount)
    {
        BloomFilterBuildSource source = new BloomFilterBuildSource(JOIN_ID, KEY_TYPES, ImmutableList.of(0, 1), PARTITION_COUNT, maxSize, buildDriverCount, HASH_COMPILER);
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager, TEST_SESSION);
        context.bindRemoteSource(ImmutableList.of(PROBE_FRAGMENT), RuntimeConstraintRequest.bloomFilter(JOIN_ID, ImmutableList.of(0, 1)));
        source.completeWiring(context);
        return source;
    }

    private static BloomFilterBuildSource.Collector collector(BloomFilterBuildSource source, PipelineContext pipelineContext)
    {
        return source.createCollector(pipelineContext.addDriverContext().addOperatorContext(0, JOIN_ID, "build"));
    }

    private static SplitBlockBloomFilter contributedFilter(TaskRuntimeConstraintManager manager)
    {
        PartitionedBloomPayload filter = (PartitionedBloomPayload) getOnlyElement(manager.acknowledgeContributionsAndGetBatch(0).contributions()).payload();
        return getOnlyElement(filter.partitions()).filter().orElseThrow();
    }

    /// Pages of up to 435 rows, the page size of the q04 and q11 builds, of the keys from `from` up to `to`.
    private static List<Page> pages(int from, int to)
    {
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        for (int start = from; start < to; start += 435) {
            int end = min(start + 435, to);
            pages.add(new Page(createLongSequenceBlock(start, end), createLongSequenceBlock(start + 1_000_000, end + 1_000_000)));
        }
        return pages.build();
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
