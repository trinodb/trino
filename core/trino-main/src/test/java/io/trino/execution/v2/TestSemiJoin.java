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
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceInput;
import io.airlift.slice.SliceOutput;
import io.airlift.units.DataSize;
import io.trino.ExceededMemoryLimitException;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.JoinKeySalting.ExtractedKey;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.scheduler.DriverScheduler;
import io.trino.execution.v2.scheduler.DriverScheduler.DownstreamFinishedException;
import io.trino.operator.DriverContext;
import io.trino.operator.PipelineContext;
import io.trino.operator.TaskContext;
import io.trino.operator.output.PartitioningKeySerde;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.stream.IntStream;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.execution.JoinKeySalting.ExtractionStatus.EXTRACTED;
import static io.trino.execution.JoinKeySalting.ExtractionStatus.TOO_LARGE;
import static io.trino.execution.JoinKeySalting.ExtractionStatus.UNAVAILABLE;
import static io.trino.execution.JoinKeySalting.InstallationStatus.ACCEPTED;
import static io.trino.execution.JoinKeySalting.InstallationStatus.REFUSED;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.v2.TestingBatches.withAcquired;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
@Timeout(30)
final class TestSemiJoin
{
    private static final PlanNodeId JOIN = new PlanNodeId("join");
    private static final List<Integer> KEY_ORDER = ImmutableList.of(0);
    private static final Page BUILD = new Page(createLongSequenceBlock(0, 1024), createLongSequenceBlock(0, 1024));
    private static final Page INPUT = new Page(createLongsBlock(7, 7, 7), createLongsBlock(3L, 4L, null));

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor();
    private final TaskContext task = V2DriverHarness.v2TaskContext(executor, executor, TEST_SESSION, DataSize.of(1, MEGABYTE));
    private final DriverContext builder = task.addPipelineContext(0, true, false, false).addDriverContext();
    private final PipelineContext readers = task.addPipelineContext(1, true, true, false);
    private final SemiJoin join = new SemiJoin(BIGINT, new TypeOperators());
    private final EndpointFactory<Sink> build = join.buildFactory(1, JOIN, 1);
    private final OperatorFactory probe = join.probeFactory(1, JOIN, 1);

    @AfterEach
    void tearDown()
    {
        executor.shutdownNow();
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    @Test
    void testPublicationAndReaderGap()
    {
        var first = readers.addDriverContext();
        ExecutionContext buildContext = createBuildContext(new TestingControl());
        long bytes;
        try (Sink sink = build.create(buildContext)) {
            build.close();
            sink.start();
            emitPage(sink, new Page(createLongsBlock(8, 8, 8), createLongsBlock(3L, 3L, null)));
            bytes = task.getMemoryReservation().toBytes();
            assertThat(bytes).isPositive();
            assertThat(builder.getMemoryUsage()).isZero();

            sink.finish();
            try (Operator reader = newProbe(first, new TestingControl())) {
                assertThat(probePage(reader, INPUT, page -> {
                    long resultBytes = resultSize(page);
                    assertThat(first.getMemoryUsage()).isEqualTo(resultBytes);
                    assertThat(task.getMemoryReservation().toBytes()).isEqualTo(bytes + resultBytes);
                    assertThat(BOOLEAN.getBoolean(page.getBlock(2), 0)).isTrue();
                    assertThat(page.getBlock(2).isNull(1)).isTrue();
                    assertThat(page.getBlock(2).isNull(2)).isTrue();
                    return false;
                })).isFalse();
                assertThat(first.getMemoryUsage()).isZero();
            }
        }
        assertThat(buildContext.stats().outputPositions()).isEqualTo(2);
        assertThat(buildContext.stats().outputDataSize()).isEqualTo(bytes);
        V2DriverHarness.closeLeaseAfterRelease(buildContext);
        assertThat(task.getMemoryReservation().toBytes()).isEqualTo(bytes);

        try (Operator second = newProbe(readers.addDriverContext(), new TestingControl())) {
            try (Operator third = newProbe(readers.addDriverContext(), new TestingControl())) {
                join.noMoreProbes();
                assertThatThrownBy(() -> newProbe(readers.addDriverContext(), new TestingControl())).hasMessage("Probe factory is closed");
                assertThatThrownBy(() -> probePage(third, INPUT, _ -> {
                    throw new IllegalStateException("probe failed");
                })).hasMessage("probe failed");
                assertThat(task.getMemoryReservation().toBytes()).isEqualTo(bytes);
            }
            assertThat(probePage(second, INPUT, _ -> true)).isTrue();
            assertThat(task.getMemoryReservation().toBytes()).isEqualTo(bytes);
        }
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    /**
     * Both sides read only the key of a borrowed batch. The build keeps none
     * of it after return, and the probe appends its match column to the input
     * it borrows, charging only that column.
     */
    @Test
    void testBorrowedBatchesReadOnlyKeys()
    {
        long[] buildKeys = {3, 5, 8};
        try (Sink sink = build.create(createBuildContext(new TestingControl()))) {
            build.close();
            sink.start();
            assertThat(withAcquired(borrowed(buildKeys), sink::emit)).isTrue();
            // The reader reuses its storage once the call returns
            Arrays.fill(buildKeys, -1);
            sink.finish();
        }
        V2DriverHarness.closeLeaseAfterRelease(builder.getV2Accounting().memoryLease());

        var driver = readers.addDriverContext();
        try (Operator reader = newProbe(driver, new TestingControl())) {
            join.noMoreProbes();
            var emitted = new AtomicInteger();
            assertThat(withAcquired(borrowed(new long[] {3, -1, 4}), input -> reader.process(input, result -> withAcquired(result, joined -> {
                assertThat(joined.channelCount()).isEqualTo(3);
                assertThat(BIGINT.getLong(joined.block(1), 0)).isEqualTo(3);
                Block matches = joined.block(2);
                assertThat(driver.getMemoryUsage()).isEqualTo(matches.getRetainedSizeInBytes());
                assertThat(IntStream.range(0, 3).mapToObj(position -> BOOLEAN.getBoolean(matches, position))).containsExactly(true, false, false);
                emitted.incrementAndGet();
                return true;
            })))).isTrue();
            assertThat(emitted).hasValue(1);
            assertThat(driver.getMemoryUsage()).isZero();
        }
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    @Test
    void testSaltedKeys()
            throws Exception
    {
        // The home set of keys that do not reach this task, and this task's own set. Every task gets the nulls.
        var exchange = new SaltedKeyExchange(DataSize.of(64, MEGABYTE).toBytes(), task.aggregateUserMemoryContext(), TESTING_BLOCK_ENCODING_SERDE, task.getSession());
        var home = new SemiJoin(BIGINT, new TypeOperators());
        SemiJoinSalting homeSalting = home.enableSalting(exchange);
        SemiJoinSalting salting = join.enableSalting(exchange);
        ListenableFuture<ExtractedKey> withdrawn = homeSalting.extractKey(encodedKey(3L), KEY_ORDER, 1000);
        ListenableFuture<ExtractedKey> present = homeSalting.extractKey(encodedKey(3L), KEY_ORDER, 1000);
        assertThat(present.isDone()).isFalse();
        withdrawn.cancel(true);
        publish(home.buildFactory(1, JOIN, 0), new Page(createLongsBlock(3L, 4L, null)));
        publish(build, new Page(createLongsBlock(0L, 0L, 0L), createLongsBlock(7L, 8L, null)));

        assertThat(present.get().status()).isEqualTo(EXTRACTED);
        assertThat(present.get().rows().length()).isPositive();
        assertThat(homeSalting.extractKey(encodedKey(9L), KEY_ORDER, 1000).get()).isEqualTo(ExtractedKey.extracted(EMPTY_SLICE));
        assertThat(homeSalting.extractKey(encodedKey(null), KEY_ORDER, 1000).get()).isEqualTo(ExtractedKey.extracted(EMPTY_SLICE));
        assertThat(homeSalting.extractKey(encodedKey(3L), KEY_ORDER, 1).get().status()).isEqualTo(TOO_LARGE);
        home.noMoreProbes();
        assertThat(homeSalting.extractKey(encodedKey(3L), KEY_ORDER, 1000).get().status()).isEqualTo(UNAVAILABLE);

        var driver = readers.addDriverContext();
        try (Operator reader = newProbe(driver, new TestingControl())) {
            join.noMoreProbes();
            Page input = new Page(createLongsBlock(0, 0, 0, 0), createLongsBlock(3L, 7L, 9L, null));
            Page run = new Page(createLongsBlock(0, 0), RunLengthEncodedBlock.create(createLongsBlock(3L), 2));
            assertThat(matches(reader, input)).containsExactly(null, true, null, null);
            assertThat(salting.installKey(present.get().rows())).isEqualTo(ACCEPTED);
            assertThat(salting.installKey(present.get().rows())).isEqualTo(ACCEPTED);
            assertThat(matches(reader, input)).containsExactly(true, true, null, null);
            assertThat(matches(reader, run)).containsExactly(true, true);
        }
        assertThat(salting.installKey(present.get().rows())).isEqualTo(REFUSED);
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    @Test
    void testSaltedKeyThatCannotBeCopied()
            throws Exception
    {
        SemiJoinSalting salting = join.enableSalting(new SaltedKeyExchange(DataSize.of(64, MEGABYTE).toBytes(), task.aggregateUserMemoryContext(), new FailingWriteSerde(), task.getSession()));
        ListenableFuture<ExtractedKey> extracted = salting.extractKey(encodedKey(3L), KEY_ORDER, 1000);
        publish(build, BUILD);
        // Without an answer, the caller would ask again until the task ends
        assertThat(extracted).isDone();
        assertThat(extracted.get().status()).isEqualTo(UNAVAILABLE);
        join.noMoreProbes();
    }

    // The build of a finished join runs on for its filter, but no longer adds rows to its set
    @Test
    void testSaltedKeyOfBuildThatOutlivesItsProbes()
            throws Exception
    {
        var collector = JoinDomainCollector.forSource(task, new DynamicFilterConfig(), new TypeOperators(), ImmutableMap.of(new DynamicFilterId("filter"), 0), ImmutableList.of(BIGINT));
        var home = new SemiJoin(BIGINT, new TypeOperators(), Optional.of(collector));
        SemiJoinSalting salting = home.enableSalting(new SaltedKeyExchange(DataSize.of(64, MEGABYTE).toBytes(), task.aggregateUserMemoryContext(), TESTING_BLOCK_ENCODING_SERDE, task.getSession()));
        ListenableFuture<ExtractedKey> extracted = salting.extractKey(encodedKey(3L), KEY_ORDER, 1000);
        home.noMoreProbes();
        publish(home.buildFactory(1, JOIN, 0), new Page(createLongsBlock(3L)));

        assertThat(extracted).isDone();
        assertThat(extracted.get().status()).isEqualTo(UNAVAILABLE);
    }

    private static Slice encodedKey(Long key)
    {
        return new PartitioningKeySerde(ImmutableList.of(BIGINT), TESTING_BLOCK_ENCODING_SERDE).encode(new Page(createLongsBlock(key)), 0);
    }

    private void publish(EndpointFactory<Sink> factory, Page page)
    {
        var context = V2DriverHarness.executionContext(task.addPipelineContext(2, true, false, false).addDriverContext(), 1, JOIN, "build", new TestingControl());
        try (Sink sink = factory.create(context)) {
            factory.close();
            sink.start();
            emitPage(sink, page);
            sink.finish();
        }
        V2DriverHarness.closeLeaseAfterRelease(context);
    }

    private static List<Boolean> matches(Operator reader, Page input)
    {
        List<Boolean> matches = new ArrayList<>();
        assertThat(probePage(reader, input, page -> {
            for (int position = 0; position < page.getPositionCount(); position++) {
                matches.add((Boolean) BOOLEAN.getObjectValue(page.getBlock(2), position));
            }
            return true;
        })).isTrue();
        return matches;
    }

    private static final class FailingWriteSerde
            implements BlockEncodingSerde
    {
        @Override
        public Block readBlock(SliceInput input)
        {
            return TESTING_BLOCK_ENCODING_SERDE.readBlock(input);
        }

        @Override
        public void writeBlock(SliceOutput output, Block block)
        {
            throw new IllegalStateException("Block cannot be written");
        }

        @Override
        public Type readType(SliceInput input)
        {
            return TESTING_BLOCK_ENCODING_SERDE.readType(input);
        }

        @Override
        public void writeType(SliceOutput output, Type type)
        {
            TESTING_BLOCK_ENCODING_SERDE.writeType(output, type);
        }
    }

    // A reader batch whose payload must not load
    private static Batch borrowed(long[] keys)
    {
        return Batch.source(keys.length, 2, _ -> false, channel -> {
            assertThat(channel).describedAs("payload load").isOne();
            return new LongArrayBlock(keys.length, Optional.empty(), keys);
        });
    }

    @Test
    void testCloseBeforeBinding()
    {
        build.close();
        assertAbandoned();
    }

    @Test
    void testCloseBeforeStart()
    {
        build.create(createBuildContext(new TestingControl())).close();
        V2DriverHarness.closeLeaseAfterRelease(builder.getV2Accounting().memoryLease());
        build.close();
        assertAbandoned();
    }

    @Test
    void testFailedBuild()
    {
        task.getQueryContext().initializeMemoryLimits(false, 1024);
        ExecutionContext buildContext = createBuildContext(new TestingControl());
        try (Sink sink = build.create(buildContext)) {
            sink.start();
            emitPage(sink, INPUT);
            assertThat(task.getMemoryReservation().toBytes()).isPositive();
            assertThatThrownBy(() -> emitPage(sink, BUILD)).isInstanceOf(ExceededMemoryLimitException.class);
        }
        V2DriverHarness.closeLeaseAfterRelease(buildContext);
        assertAbandoned();
    }

    @Test
    void testGrowthWaitsForMemory()
    {
        var pool = task.getQueryContext().getMemoryPool();
        var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("other");
        List<Long> waits = new ArrayList<>();
        var control = new TestingControl()
        {
            @Override
            public void await(ListenableFuture<?> future, BlockedReason reason)
            {
                if (!future.isDone()) {
                    assertThat(reason).isEqualTo(MEMORY);
                    waits.add(task.getMemoryReservation().toBytes() - pressure.getBytes());
                    pressure.setBytes(0);
                }
                super.await(future, reason);
            }
        };
        ExecutionContext buildContext = createBuildContext(control);
        try (Sink sink = build.create(buildContext)) {
            sink.start();
            emitPage(sink, buildPage(0, 959));
            long before = task.getMemoryReservation().toBytes();

            // growing to 2,048 slots waits while the set still holds its old tables
            pressure.setBytes(pool.getFreeBytes());
            emitPage(sink, buildPage(959, 1919));
            long after = task.getMemoryReservation().toBytes();
            assertThat(waits).singleElement().satisfies(bytes -> assertThat(bytes).isStrictlyBetween(after, before + after));

            // values the set already holds do not grow it
            pressure.setBytes(pool.getFreeBytes());
            emitPage(sink, buildPage(0, 1919));
            assertThat(waits).hasSize(1);

            sink.finish();
            assertThat(task.getMemoryReservation().toBytes() - pressure.getBytes()).isEqualTo(buildContext.stats().outputDataSize()).isEqualTo(after);
        }
        finally {
            V2DriverHarness.closeLeaseAfterRelease(buildContext);
            pressure.close();
        }
        join.noMoreProbes();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    private static Page buildPage(int start, int end)
    {
        Block values = createLongSequenceBlock(start, end);
        return new Page(values, values);
    }

    private void assertAbandoned()
    {
        assertThat(builder.getOperatorStats()).filteredOn(context -> context.getOperatorType().equals(build.name()))
                .allSatisfy(context -> assertThat(context.getOutputDataSize().toBytes()).isZero());
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        try (Operator reader = newProbe(readers.addDriverContext(), new TestingControl())) {
            assertThatThrownBy(() -> probePage(reader, INPUT, _ -> true)).isInstanceOf(CancellationException.class);
        }
        join.noMoreProbes();
    }

    @Test
    void testFourProbesWaitForOneBuild()
            throws Exception
    {
        var waitingForBuild = new CountDownLatch(4);
        var waitingForOutput = new CountDownLatch(4);
        var credit = SettableFuture.<Void>create();
        var resultBytes = new AtomicLong();
        var emitted = new AtomicInteger();
        var input = ValuesSource.createOperatorFactory(0, JOIN, ImmutableList.of(INPUT));
        var sink = new EndpointFactory<Sink>(2, JOIN, "Result", context -> batch -> {
            Page page = requireNonNull(batch.stablePage());
            resultBytes.set(resultSize(page));
            context.await(credit, OUTPUT);
            assertThat(BOOLEAN.getBoolean(page.getBlock(2), 0)).isTrue();
            assertThat(BOOLEAN.getBoolean(page.getBlock(2), 1)).isFalse();
            assertThat(page.getBlock(2).isNull(2)).isTrue();
            emitted.incrementAndGet();
            return true;
        });
        try (var scheduler = FairScheduler.newInstance(1)) {
            var group = scheduler.createGroup("join");
            List<DriverContext> drivers = new ArrayList<>();
            List<ListenableFuture<Void>> results = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                var reader = readers.addDriverContext();
                drivers.add(reader);
                results.add(scheduler.submit(group, i, slot -> {
                    try (var control = new DriverScheduler(reader, slot, reason -> {
                        switch (reason) {
                            case OPERATOR -> waitingForBuild.countDown();
                            case OUTPUT -> waitingForOutput.countDown();
                            default -> throw new AssertionError("Unexpected probe wait " + reason);
                        }
                        return () -> {};
                    }, _ -> {})) {
                        Driver.run(reader, control, input, ImmutableList.of(probe), sink, Optional.empty(), () -> {});
                    }
                }));
            }
            // All four readers have acquired their references, yet the only scheduler
            // slot is available to a build that starts after probe admission closes.
            assertThat(waitingForBuild.await(10, SECONDS)).isTrue();
            var peer = scheduler.createGroup("peer");
            scheduler.submit(peer, 0, _ -> assertProbeReservations(drivers, 0, 0)).get(10, SECONDS);
            input.close();
            sink.close();
            join.noMoreProbes();
            assertThat(emitted).hasValue(0);
            var values = ValuesSource.createOperatorFactory(0, JOIN, ImmutableList.of(new Page(createLongsBlock(0, 0), createLongsBlock(3, 3))));
            scheduler.submit(group, 4, slot -> {
                try (var control = new DriverScheduler(builder, slot, _ -> {
                    throw new AssertionError("Unexpected build wait");
                }, _ -> {})) {
                    Driver.run(builder, control, values, ImmutableList.of(), build, Optional.empty(), () -> {
                        values.close();
                        build.close();
                    });
                }
            }).get(10, SECONDS);
            assertThat(waitingForOutput.await(10, SECONDS)).isTrue();
            scheduler.submit(peer, 1, _ -> {
                long setBytes = builder.getOperatorStats().getLast().getOutputDataSize().toBytes();
                assertThat(setBytes).isPositive();
                assertThat(builder.getMemoryUsage()).isZero();
                assertProbeReservations(drivers, resultBytes.get(), setBytes);
                credit.set(null);
            }).get(10, SECONDS);
            for (var result : results) {
                result.get(10, SECONDS);
            }
            assertThat(emitted).hasValue(4);
            assertThat(drivers).allSatisfy(driver -> assertThat(driver.getMemoryUsage()).isZero());
            assertThat(task.getMemoryReservation().toBytes()).isZero();
            assertThat(builder.getOperatorStats().getLast().getOutputPositions()).isOne();
        }
    }

    @ParameterizedTest
    @EnumSource(value = BlockedReason.class, names = {"OPERATOR", "MEMORY", "OUTPUT"})
    void testCancelProbe(BlockedReason wait)
            throws Exception
    {
        var pool = task.getQueryContext().getMemoryPool();
        var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("other");
        var reader = readers.addDriverContext();
        var blocked = SettableFuture.<BlockedReason>create();
        var running = new AtomicReference<DriverScheduler>();
        var credit = SettableFuture.<Void>create();
        try (var scheduler = FairScheduler.newInstance(1)) {
            if (wait != OPERATOR) {
                ExecutionContext buildContext = createBuildContext(new TestingControl());
                try (Sink publisher = build.create(buildContext)) {
                    publisher.start();
                    emitPage(publisher, INPUT);
                    publisher.finish();
                }
                V2DriverHarness.closeLeaseAfterRelease(buildContext);
            }
            long setBytes = pool.getReservedBytes();
            if (wait == MEMORY) {
                // Grant the source page, leaving one byte for the probe's new storage.
                pressure.setBytes(pool.getFreeBytes() - INPUT.getRetainedSizeInBytes() - 1);
            }
            var source = ValuesSource.createOperatorFactory(0, JOIN, ImmutableList.of(INPUT));
            var sink = new EndpointFactory<Sink>(2, JOIN, "Result", context -> _ -> {
                context.await(credit, OUTPUT);
                throw new AssertionError("Unexpected output");
            });
            var result = scheduler.submit(scheduler.createGroup("reader"), 0, slot -> {
                try (var control = new DriverScheduler(reader, slot, reason -> {
                    blocked.set(reason);
                    return () -> {};
                }, _ -> {})) {
                    running.set(control);
                    Driver.run(reader, control, source, ImmutableList.of(probe), sink, Optional.empty(), join::noMoreProbes);
                }
            });

            assertThat(blocked.get(10, SECONDS)).isEqualTo(wait);
            scheduler.submit(scheduler.createGroup("peer"), 0, _ -> {
                long resultBytes = reader.getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque();
                assertThat(resultBytes > 0).isEqualTo(wait != OPERATOR);
                assertProbeReservations(ImmutableList.of(reader), resultBytes, setBytes + pressure.getBytes());
                running.get().cancel();
            }).get(10, SECONDS);
            assertThatThrownBy(() -> result.get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
            assertThat(credit.isDone()).isFalse();
            assertThat(reader.getMemoryUsage()).isZero();
            assertThat(pool.getReservedBytes()).isEqualTo(pressure.getBytes());
            assertThat(task.getMemoryReservation().toBytes()).isEqualTo(pressure.getBytes());
        }
        finally {
            build.close();
            pressure.close();
        }
    }

    private static long resultSize(Page result)
    {
        assertThat(result.getChannelCount()).isEqualTo(3);
        assertThat(result.getBlock(0)).isSameAs(INPUT.getBlock(0));
        assertThat(result.getBlock(1)).isSameAs(INPUT.getBlock(1));
        return result.getRetainedSizeInBytes() - INPUT.getBlock(0).getRetainedSizeInBytes() - INPUT.getBlock(1).getRetainedSizeInBytes();
    }

    private void assertProbeReservations(List<DriverContext> drivers, long resultBytes, long otherBytes)
    {
        long inputBytes = INPUT.getRetainedSizeInBytes();
        for (var driver : drivers) {
            assertThat(driver.isFullyBlocked()).isTrue();
            assertThat(driver.getV2Accounting().operators()).extracting(operator -> operator.operatorMemory().usedBytesOpaque())
                    .containsExactly(inputBytes, resultBytes, 0L);
            assertThat(driver.getMemoryUsage()).isEqualTo(inputBytes + resultBytes);
        }
        long total = drivers.size() * (inputBytes + resultBytes) + otherBytes;
        assertThat(task.getMemoryReservation().toBytes()).isEqualTo(total);
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isEqualTo(total);
    }

    private enum Wait
    {
        INITIAL,
        LAST_PAGE,
        CANCEL,
        NO_READERS,
    }

    @ParameterizedTest
    @EnumSource(Wait.class)
    void testMemoryGrant(Wait wait)
            throws Exception
    {
        var pool = task.getQueryContext().getMemoryPool();
        var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("other");
        var blocked = new CountDownLatch(1);
        var running = new AtomicReference<DriverScheduler>();
        var unblocks = new AtomicInteger();
        var reads = new AtomicInteger();
        var closes = new AtomicInteger();
        boolean empty = wait == Wait.INITIAL;
        var source = new EndpointFactory<Source>(0, JOIN, "BuildSource", _ -> new Source()
        {
            @Override
            public void produce(OperatorOutput output)
            {
                if (reads.getAndIncrement() == 0 && !empty) {
                    output.emitPage(BUILD);
                }
            }

            @Override
            public void close()
            {
                closes.incrementAndGet();
            }
        });
        try (var scheduler = FairScheduler.newInstance(1)) {
            pressure.setBytes(pool.getMaxBytes() - (empty ? 0 : 1024));
            var result = scheduler.submit(scheduler.createGroup("builder"), 0, slot -> {
                try (var control = new DriverScheduler(builder, slot, reason -> {
                    assertThat(reason).isEqualTo(MEMORY);
                    blocked.countDown();
                    return unblocks::incrementAndGet;
                }, _ -> {})) {
                    running.set(control);
                    Driver.run(builder, control, source, ImmutableList.of(), build, Optional.empty(), () -> {
                        source.close();
                        build.close();
                    });
                }
            });
            result.addListener(blocked::countDown, directExecutor());
            assertThat(blocked.await(10, SECONDS)).isTrue();
            scheduler.submit(scheduler.createGroup("peer"), 0, _ -> {}).get(10, SECONDS);
            assertThat(result.isDone()).isFalse();
            assertThat(pool.getFreeBytes()).isNegative();
            assertThat(reads).hasValue(empty ? 0 : 1);
            V2OperatorStats output = builder.getV2Accounting().operators().getLast();
            assertThat(output.outputDataSize()).isZero();

            // A cancelled probe must see an unpublished build and release its page.
            // Other splits must still be able to use the same build.
            if (wait != Wait.NO_READERS) {
                var reader = readers.addDriverContext();
                var control = new TestingControl()
                {
                    @Override
                    public void await(ListenableFuture<?> future, BlockedReason reason)
                    {
                        assertThat(reason).isEqualTo(OPERATOR);
                        assertThat(future.isDone()).isFalse();
                        throw new CancellationException();
                    }
                };
                try (Operator operator = newProbe(reader, control)) {
                    assertThatThrownBy(() -> probePage(operator, INPUT, _ -> true)).isInstanceOf(CancellationException.class);
                }
                assertThat(reader.getMemoryUsage()).isZero();
            }
            switch (wait) {
                case CANCEL -> {
                    running.get().cancel();
                    assertThatThrownBy(() -> result.get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                    assertThat(pool.getReservedBytes()).isEqualTo(pressure.getBytes());
                    pressure.close();
                    assertAbandoned();
                }
                case NO_READERS -> {
                    join.noMoreProbes();
                    assertThatThrownBy(() -> result.get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
                    assertThat(output.outputDataSize()).isZero();
                    assertThat(pool.getReservedBytes()).isEqualTo(pressure.getBytes());
                }
                case INITIAL, LAST_PAGE -> {
                    pressure.close();
                    result.get(10, SECONDS);
                    assertThat(output.outputPositions()).isEqualTo(empty ? 0 : 1024);
                    assertThat(pool.getReservedBytes()).isEqualTo(output.outputDataSize()).isPositive();
                    try (Operator reader = newProbe(readers.addDriverContext(), new TestingControl())) {
                        join.noMoreProbes();
                        assertThat(probePage(reader, INPUT, page -> {
                            assertThat(BOOLEAN.getBoolean(page.getBlock(2), 0)).isEqualTo(!empty);
                            assertThat(page.getBlock(2).isNull(2)).isEqualTo(!empty);
                            return true;
                        })).isTrue();
                    }
                }
            }
        }
        finally {
            pressure.close();
        }
        assertThat(unblocks).hasValue(1);
        assertThat(closes).hasValue(1);
    }

    private ExecutionContext createBuildContext(DriverControl control)
    {
        return V2DriverHarness.executionContext(builder, 1, JOIN, build.name(), control);
    }

    private Operator newProbe(DriverContext driver, DriverControl control)
    {
        ExecutionContext context = V2DriverHarness.executionContext(driver, 1, JOIN, probe.name(), control);
        Operator operator = probe.createOperator(context);
        return new Operator()
        {
            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                return operator.process(input, output);
            }

            @Override
            public void finish(OperatorOutput output)
            {
                operator.finish(output);
            }

            @Override
            public void close()
            {
                try {
                    operator.close();
                }
                finally {
                    V2DriverHarness.closeLeaseAfterRelease(context);
                }
            }
        };
    }

    private static void emitPage(Sink sink, Page page)
    {
        withAcquired(Batch.stable(page), sink::emit);
    }

    // A page producer delivers a stable batch, and the probe hands back a stable page
    private static boolean probePage(Operator reader, Page input, Predicate<Page> output)
    {
        return withAcquired(Batch.stable(input), batch -> reader.process(batch, new OperatorOutput()
        {
            @Override
            public boolean emit(Batch result)
            {
                throw new AssertionError("Stable input must yield a stable page");
            }

            @Override
            public boolean emitPage(Page page)
            {
                return output.test(page);
            }
        }));
    }

    private static class TestingControl
            implements DriverControl
    {
        @Override
        public void checkpoint() {}

        @Override
        public void stopWhen(ListenableFuture<Void> finished) {}

        @Override
        public void await(ListenableFuture<?> future, BlockedReason reason)
        {
            assertThat(future.isDone()).as("unexpected wait for %s", reason).isTrue();
            getFutureValue(future);
        }

        @Override
        public void observe(ListenableFuture<?> future)
        {
            throw new AssertionError("Unexpected asynchronous operation");
        }
    }
}
