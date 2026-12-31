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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.DataSize;
import io.trino.connector.TestingColumnHandle;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.JoinDomainCollector.Shard;
import io.trino.execution.v2.memory.SharedMemoryAccount;
import io.trino.execution.v2.scheduler.DriverScheduler;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.DriverContext;
import io.trino.operator.TaskContext;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.DynamicFilters;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
@Timeout(30)
final class TestJoinDomainCollector
{
    private static final DynamicFilterId FILTER = new DynamicFilterId("filter");
    private static final Symbol PROBE_KEY = new Symbol(BIGINT, "probe_key");
    private static final ColumnHandle PROBE_COLUMN = new TestingColumnHandle("probe_key");

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor();

    @AfterEach
    void tearDown()
    {
        executor.shutdownNow();
    }

    // lateCount: every shard finishes before registration ends, which then publishes
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPublication(boolean lateCount)
    {
        TaskContext task = task(1);
        DynamicFilter scan = scan(task);
        JoinDomainCollector collector = collector(task, new DynamicFilterConfig(), true, false, 3);
        List<ExecutionContext> builds = ImmutableList.of(build(task), build(task), build(task));

        try (Shard first = collector.shard(builds.get(0));
                Shard empty = collector.shard(builds.get(1));
                Shard last = collector.shard(builds.get(2))) {
            if (!lateCount) {
                collector.noMoreShards();
            }
            first.add(keys(3L, null, 5L));
            assertThat(builds.get(0).operatorMemory().usedBytesOpaque()).isPositive();
            first.finish();
            assertThat(builds.get(0).operatorMemory().usedBytesOpaque()).isZero();
            empty.finish();
            last.add(keys(9L));

            assertThat(coordinatorDomains(task)).isEmpty();
            assertThat(scan.isBlocked()).isNotDone();
            last.finish();
        }
        if (lateCount) {
            assertThat(coordinatorDomains(task)).isEmpty();
            collector.noMoreShards();
        }
        assertThatThrownBy(() -> collector.shard(builds.get(0))).hasMessage("Shard registration already ended");

        // The coordinator receives the build's null, and an equality scan drops it
        assertThat(coordinatorDomains(task)).isEqualTo(ImmutableMap.of(FILTER, Domain.create(ValueSet.of(BIGINT, 3L, 5L, 9L), true)));
        assertThat(scan.isComplete()).isTrue();
        assertThat(scan.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(PROBE_COLUMN, Domain.multipleValues(BIGINT, ImmutableList.of(3L, 5L, 9L)))));
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    // Teardown ends registration without waiting for drivers still being created
    @Test
    void testRegistrationAfterTaskEnds()
    {
        TaskContext task = task(1);
        JoinDomainCollector collector = JoinDomainCollector.forSource(task, new DynamicFilterConfig(), new TypeOperators(), ImmutableMap.of(FILTER, 1), ImmutableList.of(BIGINT, BIGINT));
        try (Shard _ = collector.tryShard(build(task))) {
            collector.noMoreShards();
            assertThatThrownBy(() -> collector.tryShard(build(task))).hasMessage("Shard registration already ended");

            task.failed(new RuntimeException("build failed"));
            assertThat(collector.tryShard(build(task))).isNull();
        }
    }

    @ParameterizedTest
    @CsvSource({
            // replicated, task partition, local scan, coordinator, shards
            "false, 1, false, true, 1",
            "true, 0, false, true, 1",
            "true, 1, true, false, 1",
            "true, 1, false, false, 1",
            "false, 1, true, true, 0",
    })
    void testCoordinatorSelection(boolean replicated, int partition, boolean local, boolean coordinator, int shards)
    {
        TaskContext task = task(partition);
        Set<DynamicFilterId> localFilters = local ? ImmutableSet.of(FILTER) : ImmutableSet.of();
        task.getLocalDynamicFiltersCollector().register(localFilters);
        Optional<JoinDomainCollector> collector = JoinDomainCollector.create(task, new DynamicFilterConfig(), new TypeOperators(), ImmutableMap.of(FILTER, 1), ImmutableList.of(BIGINT, BIGINT), localFilters, replicated, true);
        assertThat(collector.isPresent()).isEqualTo(local || coordinator);

        // An empty build, or one whose registration ends with no shard, matches no probe row
        collector.ifPresent(present -> {
            List<Shard> registered = IntStream.range(0, shards).mapToObj(_ -> present.shard(build(task))).toList();
            present.noMoreShards();
            for (Shard shard : registered) {
                shard.finish();
                shard.close();
            }
        });
        assertThat(coordinatorDomains(task)).isEqualTo(coordinator ? ImmutableMap.of(FILTER, Domain.none(BIGINT)) : ImmutableMap.of());
        if (local) {
            assertThat(scan(task).getCurrentPredicate()).isEqualTo(TupleDomain.none());
        }
    }

    @ParameterizedTest
    @CsvSource({
            // replicated, build partitions, range row limit, expected
            "false, 2, 0, all",
            "false, 2, 10, range",
            "false, 2, 2, all",
            "true, 2, 0, values",
            "false, 1, 0, values",
    })
    void testLimits(boolean replicated, int partitionCount, int rangeRowLimit, String expected)
    {
        // Three keys exceed the partitioned limit but fit the replicated limit and the partitioned
        // limit scaled to the task's concurrency. Consecutive keys would publish as a range.
        DynamicFilterConfig config = new DynamicFilterConfig()
                .setPartitionedMaxDistinctValuesPerDriver(2)
                .setMaxDistinctValuesPerDriver(4)
                .setPartitionedRangeRowLimitPerDriver(rangeRowLimit)
                .setRangeRowLimitPerDriver(rangeRowLimit);
        TaskContext task = task(0);
        JoinDomainCollector collector = collector(task, config, false, replicated, partitionCount);
        Domain all = Domain.all(BIGINT);
        List<ExecutionContext> builds = IntStream.range(0, partitionCount).mapToObj(_ -> build(task)).toList();
        List<Shard> shards = IntStream.range(0, partitionCount).mapToObj(partition -> collector.shard(builds.get(partition))).toList();
        collector.noMoreShards();
        shards.getFirst().add(keys(5L, 1L, 3L));
        // A partition with too many keys releases the probe without waiting for the others
        assertThat(coordinatorDomains(task)).isEqualTo(expected.equals("all") ? ImmutableMap.of(FILTER, all) : ImmutableMap.of());
        for (int partition = 1; partition < partitionCount; partition++) {
            // The other partitions then drop their values on their next page
            shards.get(partition).add(keys());
            assertThat(builds.get(partition).operatorMemory().usedBytesOpaque() == 0).isEqualTo(expected.equals("all"));
        }
        shards.forEach(Shard::finish);
        shards.forEach(Shard::close);
        Domain domain = switch (expected) {
            case "all" -> all;
            case "range" -> Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 1L, true, 5L, true)), false);
            case "values" -> Domain.multipleValues(BIGINT, ImmutableList.of(1L, 3L, 5L));
            default -> throw new IllegalArgumentException(expected);
        };
        assertThat(coordinatorDomains(task)).isEqualTo(ImmutableMap.of(FILTER, domain));
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    @ParameterizedTest
    @CsvSource({
            "true, finish",
            "true, cancel",
            "true, fail",
            "false, finish",
    })
    void testDelayedPartition(boolean replicated, String ending)
            throws Exception
    {
        TaskContext task = task(0);
        JoinDomainCollector collector = collector(task, new DynamicFilterConfig(), false, replicated, 2);
        DriverContext driver = task.addPipelineContext(1, true, true, false).addDriverContext();
        SharedMemoryAccount operator = task.getV2TaskMemory().newSharedAccount("build");
        Shard delayed = collector.shard(operator);
        try (Shard first = collector.shard(build(task))) {
            // The probe abandons the build after registration ends
            collector.noMoreShards();
            first.add(keys(1L));
            first.finish();
        }

        SettableFuture<Page> lastKey = SettableFuture.create();
        try (var scheduler = FairScheduler.newInstance(1)) {
            BlockingQueue<BlockedReason> waits = new LinkedBlockingQueue<>();
            AtomicReference<DriverScheduler> owner = new AtomicReference<>();
            ListenableFuture<Void> result = scheduler.submit(scheduler.createGroup("build"), 0, context -> {
                try (var control = new DriverScheduler(driver, context, reason -> {
                    waits.add(reason);
                    return () -> {};
                }, _ -> {});
                        Shard shard = delayed) {
                    owner.set(control);
                    shard.add(keys(2L));
                    control.await(lastKey, SOURCE);
                    shard.add(getDone(lastKey));
                    shard.finish();
                }
            });
            assertThat(waits.poll(10, SECONDS)).isEqualTo(SOURCE);

            // The waiting partition keeps its keys and leaves the only slot to the probe, which finishes
            scheduler.submit(scheduler.createGroup("probe"), 0, _ -> {
                assertThat(operator.usedBytesOpaque()).isPositive();
                collector.abandon();
            }).get(10, SECONDS);
            // A partitioned task's probe reads no more rows, but task zero publishes a replicated build for every reader
            assertThat(coordinatorDomains(task)).isEqualTo(replicated ? ImmutableMap.of() : ImmutableMap.of(FILTER, Domain.none(BIGINT)));

            switch (ending) {
                case "finish" -> {
                    lastKey.set(keys(7L));
                    result.get(10, SECONDS);
                }
                case "cancel" -> {
                    owner.get().cancel();
                    assertThatThrownBy(() -> result.get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                }
                case "fail" -> {
                    lastKey.setException(new IllegalStateException("build input failed"));
                    assertThatThrownBy(() -> result.get(10, SECONDS)).hasRootCauseMessage("build input failed");
                }
                default -> throw new IllegalArgumentException(ending);
            }
        }

        Map<DynamicFilterId, Domain> published = !replicated ? ImmutableMap.of(FILTER, Domain.none(BIGINT)) :
                ending.equals("finish") ? ImmutableMap.of(FILTER, Domain.multipleValues(BIGINT, ImmutableList.of(1L, 2L, 7L))) :
                ImmutableMap.of();
        assertThat(coordinatorDomains(task)).isEqualTo(published);
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    @Test
    void testShardBatchLazyChannelsCompletionAndContainerDetach()
    {
        DynamicFilterConfig config = new DynamicFilterConfig()
                .setPartitionedMaxDistinctValuesPerDriver(2)
                .setPartitionedRangeRowLimitPerDriver(0);
        TaskContext task = task(0);
        JoinDomainCollector collector = collector(task, config, false, false, 2);
        ExecutionContext firstContext = build(task);
        try (Shard first = collector.shard(firstContext);
                Shard second = collector.shard(build(task))) {
            collector.noMoreShards();
            // Uncollected channel 0 must stay lazy.
            Batch batch = Batch.source(2, 2, _ -> false, channel -> {
                if (channel == 0) {
                    throw new AssertionError("Unused build column loaded");
                }
                return createLongsBlock(5L, 7L);
            }).acquire(true);
            try {
                first.add(batch, () -> {
                    throw new AssertionError("Scalar batch should not detach");
                });
            }
            finally {
                batch.release();
            }
            assertThat(firstContext.operatorMemory().usedBytesOpaque()).isPositive();

            // Exceeding the limit on shard 1 completes collection; shard 0 then skips every channel and drops memory.
            second.add(keys(1L, 2L, 3L));
            Batch afterComplete = Batch.source(1, 2, _ -> false, _ -> {
                throw new AssertionError("No channel should load after collection completes");
            }).acquire(true);
            try {
                first.add(afterComplete, () -> {
                    throw new AssertionError("Completed shard should not wait for memory");
                });
            }
            finally {
                afterComplete.release();
            }
            assertThat(firstContext.operatorMemory().usedBytesOpaque()).isZero();
            first.finish();
            second.finish();
        }
        assertThat(coordinatorDomains(task)).isEqualTo(ImmutableMap.of(FILTER, Domain.all(BIGINT)));
        assertThat(task.getMemoryReservation().toBytes()).isZero();

        // Container-typed min/max fallback must reserve and detach borrowed element arrays before the reader overwrites them.
        ArrayType arrayType = new ArrayType(BIGINT);
        TaskContext containerTask = task(0);
        JoinDomainCollector containerCollector = JoinDomainCollector.create(
                        containerTask,
                        new DynamicFilterConfig().setMaxDistinctValuesPerDriver(0).setRangeRowLimitPerDriver(10),
                        new TypeOperators(),
                        ImmutableMap.of(FILTER, 0),
                        ImmutableList.of(arrayType),
                        ImmutableSet.of(),
                        true,
                        true)
                .orElseThrow();
        long[] elements = {1L, 5L};
        ExecutionContext containerContext = build(containerTask);
        try (Shard shard = containerCollector.shard(containerContext)) {
            containerCollector.noMoreShards();
            // First batch exceeds distinct limit (0), switching to min/max mode with [10]..[20].
            shard.add(new Page(ArrayBlock.fromElementBlock(2, Optional.empty(), new int[] {0, 1, 2}, createLongsBlock(10L, 20L))));
            long domainsBefore = containerContext.operatorMemory().usedBytesOpaque();
            assertThat(domainsBefore).isPositive();

            // A single row spanning the entire element array makes ArrayBlock.getSingleValueBlock's copyRegion return this.
            Batch borrowed = Batch.source(1, 1, _ -> false, _ -> ArrayBlock.fromElementBlock(1, Optional.empty(), new int[] {0, 2}, new LongArrayBlock(2, Optional.empty(), elements)))
                    .acquire(true);
            try {
                List<Long> observedDuringCopy = new ArrayList<>();
                shard.add(borrowed, () -> observedDuringCopy.add(containerContext.operatorMemory().usedBytesOpaque()));
                assertThat(observedDuringCopy).isNotEmpty();
                assertThat(observedDuringCopy.getFirst()).isGreaterThan(domainsBefore);

                long domainsAfter = containerContext.operatorMemory().usedBytesOpaque();
                assertThat(domainsAfter).isPositive().isLessThan(observedDuringCopy.getLast());

                // A throw during the memory wait must release transient copy memory without disturbing accumulator memory.
                assertThatThrownBy(() -> shard.add(borrowed, () -> {
                    assertThat(containerContext.operatorMemory().usedBytesOpaque()).isGreaterThan(domainsAfter);
                    throw new IllegalStateException("stop");
                }))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessage("stop");
                assertThat(containerContext.operatorMemory().usedBytesOpaque()).isEqualTo(domainsAfter);
            }
            finally {
                borrowed.release();
            }
            elements[0] = 15L;
            elements[1] = 5L;
            shard.finish();
        }
        Domain domain = coordinatorDomains(containerTask).get(FILTER);
        assertThat(domain.includesNullableValue(createLongsBlock(1L, 5L))).isTrue();
        assertThat(domain.includesNullableValue(createLongsBlock(12L))).isTrue();
        assertThat(domain.includesNullableValue(createLongsBlock(0L))).isFalse();
        assertThat(containerTask.getMemoryReservation().toBytes()).isZero();
    }

    @Test
    void testTaskScopedShardDeferredPublicationAndMemoryGrant()
    {
        DynamicFilterConfig config = new DynamicFilterConfig()
                .setPartitionedMaxDistinctValuesPerDriver(2)
                .setPartitionedRangeRowLimitPerDriver(0);
        TaskContext task = task(0);
        DynamicFilter scan = scan(task);
        JoinDomainCollector collector = collector(task, config, true, false, 2);

        SettableFuture<Void> initialGrant = SettableFuture.create();
        SettableFuture<Void> growthGrant = SettableFuture.create();
        LocalMemoryContext delegate = task.aggregateUserMemoryContext().newLocalMemoryContext("test-shard");
        AtomicReference<ListenableFuture<Void>> nextGrant = new AtomicReference<>(initialGrant);
        LocalMemoryContext blockedMemory = new LocalMemoryContext()
        {
            @Override
            public long getBytes()
            {
                return delegate.getBytes();
            }

            @Override
            public ListenableFuture<Void> setBytes(long bytes)
            {
                delegate.setBytes(bytes);
                return bytes > 0 ? nextGrant.get() : immediateVoidFuture();
            }

            @Override
            public ListenableFuture<Void> addBytes(long delta)
            {
                return delegate.addBytes(delta);
            }

            @Override
            public boolean trySetBytes(long bytes)
            {
                return delegate.trySetBytes(bytes);
            }

            @Override
            public void close()
            {
                delegate.close();
            }
        };

        try (Shard first = collector.shard(blockedMemory);
                Shard second = collector.shard(task.aggregateUserMemoryContext().newLocalMemoryContext("test-shard-2"))) {
            collector.noMoreShards();
            assertThat(first.takeInitialGrant()).isSameAs(initialGrant);
            assertThat(first.takeInitialGrant().isDone()).isTrue();

            nextGrant.set(growthGrant);
            assertThat(first.addPage(keys(1L, 3L))).isSameAs(growthGrant);
            assertThat(first.takeDeferredPublication()).isNull();
            assertThat(coordinatorDomains(task)).isEmpty();

            // Overflow inside addPage defers collector delivery until deliver() runs outside the lock
            assertThat(first.addPage(keys(5L)).isDone()).isTrue();
            assertThat(collector.isComplete()).isTrue();
            assertThat(coordinatorDomains(task)).isEmpty();
            assertThat(scan.isComplete()).isFalse();

            Map<DynamicFilterId, Domain> deferred = first.takeDeferredPublication();
            assertThat(deferred).isEqualTo(ImmutableMap.of(FILTER, Domain.all(BIGINT)));
            assertThat(first.takeDeferredPublication()).isNull();

            collector.deliver(deferred);
            assertThat(coordinatorDomains(task)).isEqualTo(ImmutableMap.of(FILTER, Domain.all(BIGINT)));
            assertThat(scan.isComplete()).isTrue();

            second.release();
            assertThat(task.getMemoryReservation().toBytes()).isZero();
            first.finish();
            second.finish();
        }
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    private TaskContext task(int partition)
    {
        return V2DriverHarness.v2TaskContext(
                executor,
                executor,
                TEST_SESSION,
                new TaskStateMachine(new TaskId(new StageId(new QueryId("test_query"), 0), partition, 0), executor),
                DataSize.of(256, MEGABYTE),
                DataSize.of(1, GIGABYTE));
    }

    // Planning registers the filters of the probe's scans before binding the join
    private static DynamicFilter scan(TaskContext task)
    {
        if (!task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds().contains(FILTER)) {
            task.getLocalDynamicFiltersCollector().register(ImmutableSet.of(FILTER));
        }
        return task.getLocalDynamicFiltersCollector().createDynamicFilter(
                ImmutableList.of(new DynamicFilters.Descriptor(FILTER, PROBE_KEY.toSymbolReference())),
                ImmutableMap.of(PROBE_KEY, PROBE_COLUMN),
                PLANNER_CONTEXT);
    }

    private static JoinDomainCollector collector(TaskContext task, DynamicFilterConfig config, boolean local, boolean replicated, int buildDrivers)
    {
        return JoinDomainCollector.create(
                        task,
                        config,
                        new TypeOperators(),
                        ImmutableMap.of(FILTER, 1),
                        ImmutableList.of(BIGINT, BIGINT),
                        local ? ImmutableSet.of(FILTER) : ImmutableSet.of(),
                        replicated,
                        buildDrivers == 1)
                .orElseThrow();
    }

    private static ExecutionContext build(TaskContext task)
    {
        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        return V2DriverHarness.executionContext(driver, 0, new PlanNodeId("build"), "build", V2DriverHarness.syncControl());
    }

    // Build pages carry a value before the join key
    private static Page keys(Long... keys)
    {
        return new Page(createLongsBlock(keys), createLongsBlock(keys));
    }

    private static Map<DynamicFilterId, Domain> coordinatorDomains(TaskContext task)
    {
        return task.getCurrentDynamicFilterDomains().getDynamicFilterDomains();
    }
}
