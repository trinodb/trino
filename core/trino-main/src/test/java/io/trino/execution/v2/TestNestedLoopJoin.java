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
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.scheduler.DriverScheduler.DownstreamFinishedException;
import io.trino.operator.PipelineContext;
import io.trino.operator.TaskContext;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.JOIN_SHORT_CIRCUIT_ENABLED;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static java.util.Arrays.fill;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
@Timeout(30)
final class TestNestedLoopJoin
{
    private static final PlanNodeId ID = new PlanNodeId("join");
    private static final Page BUILD = new Page(createLongsBlock(101, 102, 103));
    private static final Page PROBE = new Page(createLongsBlock(11, 12));

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor();
    private final FairScheduler scheduler = FairScheduler.newInstance(1);
    private final TaskContext task = V2DriverHarness.v2TaskContext(directExecutor(), executor, TEST_SESSION, DataSize.of(8, MEGABYTE));
    private final PipelineContext builders = task.addPipelineContext(0, true, false, false);
    private final PipelineContext readers = task.addPipelineContext(1, true, true, false);
    private final NestedLoopJoin join = new NestedLoopJoin();
    private final EndpointFactory<Sink> build = join.buildFactory(1, ID, ImmutableList.of(0));
    private final OperatorFactory probe = join.probeFactory(1, ID, ImmutableList.of(0), ImmutableList.of(0));

    @AfterEach
    void tearDown()
    {
        scheduler.close();
        executor.shutdownNow();
        assertReservation(0);
    }

    @Test
    void testCrossProduct()
            throws Exception
    {
        var left = ImmutableList.of(
                new Page(createLongsBlock(1, 2), createLongsBlock(90, 91), createLongsBlock(10L, null)),
                new Page(createLongsBlock(3, 4, 5, 6), createLongsBlock(92, 93, 94, 95), createLongsBlock(10, 20, 30, 30)));
        var right = ImmutableList.of(
                new Page(createLongsBlock(7, 8, 9), createLongsBlock(70L, null, 70L)),
                new Page(createLongsBlock(11), createLongsBlock(80)));
        publish(ImmutableList.of(0, 1), right.getFirst(), new Page(0), right.getLast()).awaitSuccess();
        var selected = join.probeFactory(1, ID, ImmutableList.of(2, 0), ImmutableList.of(1, 0));

        record Pair(Long probeValue, long probeId, Long buildValue, long buildId) {}

        List<Pair> pairs = new ArrayList<>();
        var reader = read(selected, values(left.getFirst(), new Page(0), left.getLast()), _ -> batch -> {
            assertThat(batch.channelCount()).isEqualTo(4);
            for (int i = 0; i < batch.positionCount(); i++) {
                pairs.add(new Pair(value(batch, 0, i), BIGINT.getLong(batch.block(1), i), value(batch, 2, i), BIGINT.getLong(batch.block(3), i)));
            }
            return true;
        }, join::noMoreProbes);
        reader.awaitSuccess();

        List<Pair> expected = new ArrayList<>();
        for (Page probePage : left) {
            for (int i = 0; i < probePage.getPositionCount(); i++) {
                for (Page buildPage : right) {
                    for (int j = 0; j < buildPage.getPositionCount(); j++) {
                        expected.add(new Pair(value(probePage, 2, i), BIGINT.getLong(probePage.getBlock(0), i), value(buildPage, 1, j), BIGINT.getLong(buildPage.getBlock(0), j)));
                    }
                }
            }
        }
        assertThat(pairs).hasSize(24);
        assertEqualsIgnoreOrder(pairs, expected);
    }

    private static Long value(Page page, int channel, int position)
    {
        return page.getBlock(channel).isNull(position) ? null : BIGINT.getLong(page.getBlock(channel), position);
    }

    private static Long value(Batch batch, int channel, int position)
    {
        return batch.block(channel).isNull(position) ? null : BIGINT.getLong(batch.block(channel), position);
    }

    @Test
    void testZeroColumns()
            throws Exception
    {
        var publisher = publish(ImmutableList.of(), new Page(1), new Page(MAX_BATCH_SIZE), new Page(2));
        publisher.awaitSuccess();
        assertThat(publisher.driver().getOperatorStats().getLast().getOutputPositions()).isEqualTo(MAX_BATCH_SIZE + 3);
        assertReservation(2L * Page.INSTANCE_SIZE);
        var count = join.probeFactory(1, ID, ImmutableList.of(), ImmutableList.of());
        var positions = new AtomicLong();
        read(count, values(new Page(3), new Page(4)), context -> batch -> {
            assertThat(batch.channelCount()).isZero();
            assertThat(context.driverContext().getMemoryUsage()).isEqualTo(Page.INSTANCE_SIZE);
            positions.addAndGet(batch.positionCount());
            return true;
        }, join::noMoreProbes).awaitSuccess();
        assertThat(positions).hasValue(7L * (MAX_BATCH_SIZE + 3));
    }

    @Test
    void testZeroColumnProductBeyondPageLimit()
            throws Exception
    {
        publish(ImmutableList.of(), new Page(2)).awaitSuccess();
        var count = join.probeFactory(1, ID, ImmutableList.of(), ImmutableList.of());
        // With two build rows, the product is just past the int range and ends in a partial batch
        int probeRows = (1 << 30) + 1;
        var reader = read(count, values(new Page(probeRows)), _ -> _ -> true, join::noMoreProbes);
        // Leave a loaded CI runner more time for this many batches than awaitSuccess allows
        reader.done().get(25, SECONDS);
        reader.awaitSuccess();
        var contexts = reader.driver().getOperatorStats();
        assertThat(contexts.get(1).getOutputPositions()).isEqualTo(2L * probeRows);
        assertThat(contexts.getLast().getInputPositions()).isEqualTo(2L * probeRows);
    }

    @Test
    void testRepeatedPageBorrowsLargeSide()
            throws Exception
    {
        publish(BUILD).awaitSuccess();

        // Without build outputs, the join still repeats the smaller side
        var probeOnly = join.probeFactory(1, ID, ImmutableList.of(0), ImmutableList.of());
        List<List<Long>> rows = new ArrayList<>();
        read(probeOnly, values(PROBE), _ -> batch -> rows.add(IntStream.range(0, batch.positionCount()).mapToObj(position -> value(batch, 0, position)).toList()), () -> {}).awaitSuccess();
        assertThat(rows).containsExactly(ImmutableList.of(11L, 11L, 11L), ImmutableList.of(12L, 12L, 12L));

        var repeated = join.probeFactory(1, ID, ImmutableList.of(), ImmutableList.of(0));
        var pages = new AtomicInteger();
        read(repeated, values(new Page(2)), context -> batch -> {
            assertThat(batch.block(0)).isSameAs(BUILD.getBlock(0));
            assertThat(context.driverContext().getMemoryUsage()).isEqualTo(Page.INSTANCE_SIZE);
            pages.incrementAndGet();
            return true;
        }, join::noMoreProbes).awaitSuccess();
        assertThat(pages).hasValue(2);
    }

    @Test
    void testEmptyBuild()
            throws Exception
    {
        var waiting = read(probe, values(PROBE, PROBE), _ -> _ -> {
            throw new AssertionError("Unexpected output");
        }, () -> {});
        waiting.assertBlocked(OPERATOR);
        publish(new Page(0)).awaitSuccess();
        waiting.awaitSuccess();
        assertThat(waiting.driver().getOperatorStats().getFirst().getOutputPositions()).isEqualTo(2);

        var unread = new EndpointFactory<Source>(0, ID, "EmptyBuild", _ -> _ -> {
            throw new AssertionError("Build was already empty");
        });
        // A chained probe finishes at the empty build without waiting for an earlier, unpublished build
        var unpublished = new NestedLoopJoin();
        var chain = ImmutableList.of(
                unpublished.probeFactory(1, ID, ImmutableList.of(0), ImmutableList.of(0)),
                join.probeFactory(2, ID, ImmutableList.of(0, 1), ImmutableList.of(0)));
        var result = new EndpointFactory<Sink>(3, ID, "Result", _ -> _ -> {
            throw new AssertionError("Unexpected output");
        });
        TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), unread, chain, result, () -> {
            result.close();
            unpublished.noMoreProbes();
        }).awaitSuccess();
        read(probe, unread, _ -> _ -> true, join::noMoreProbes).awaitSuccess();
    }

    @ParameterizedTest
    @CsvSource({"true, EMPTY, 0", "false, EMPTY, 0", "true, NON_EMPTY, 6", "true, MISSING, -1"})
    void testEmptyBuildPrunesPendingProbe(boolean shortCircuit, String outcome, int expectedRows)
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(JOIN_SHORT_CIRCUIT_ENABLED, Boolean.toString(shortCircuit)).build();
        var localTask = V2DriverHarness.v2TaskContext(directExecutor(), executor, session, DataSize.of(8, MEGABYTE));
        var localJoin = new NestedLoopJoin();
        var gate = SettableFuture.<Void>create();
        var blocked = new EndpointFactory<Source>(0, ID, "Blocked", context -> out -> {
            context.await(gate, SOURCE);
            out.emitPage(PROBE);
        });
        var rows = new AtomicInteger();
        var sink = new EndpointFactory<Sink>(2, ID, "Result", _ -> batch -> {
            rows.addAndGet(batch.positionCount());
            return true;
        });
        var reader = TestingExchangeDriver.submit(scheduler, localTask.addPipelineContext(1, true, true, false).addDriverContext(), blocked, ImmutableList.of(localJoin.probeFactory(1, ID, ImmutableList.of(0), ImmutableList.of(0))), sink, () -> {
            blocked.close();
            sink.close();
            localJoin.noMoreProbes();
        });
        reader.assertBlocked(SOURCE);
        var buildSink = localJoin.buildFactory(1, ID, ImmutableList.of(0));
        if (outcome.equals("MISSING")) {
            buildSink.close();
        }
        else {
            var buildSource = values(outcome.equals("EMPTY") ? new Page(0) : BUILD);
            TestingExchangeDriver.submit(scheduler, localTask.addPipelineContext(0, true, false, false).addDriverContext(), buildSource, buildSink, () -> {
                buildSource.close();
                buildSink.close();
            }).awaitSuccess();
        }
        boolean pruned = shortCircuit && outcome.equals("EMPTY");
        if (!pruned) {
            reader.assertBlocked(SOURCE);
            gate.set(null);
        }
        if (outcome.equals("MISSING")) {
            assertFailure(reader, CancellationException.class);
        }
        else {
            reader.awaitSuccess();
            assertThat(rows).hasValue(expectedRows);
        }
        assertThat(gate.isDone()).isEqualTo(!pruned);
        assertThat(localTask.getMemoryReservation().toBytes()).isZero();
    }

    @Test
    void testEmptyProbeInterruptsBuildInput()
            throws Exception
    {
        var gate = SettableFuture.<Void>create();
        var input = new EndpointFactory<Source>(0, ID, "BuildInput", context -> _ -> {
            context.await(gate, SOURCE);
            throw new AssertionError("Unexpected read");
        });
        var builder = publish(input);
        builder.assertBlocked(SOURCE);
        try (var duplicate = join.buildFactory(1, ID, ImmutableList.of(0));
                var source = values(BUILD)) {
            var rejected = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), source, duplicate, () -> {});
            assertThatThrownBy(() -> rejected.done().get(10, SECONDS)).cause().hasMessage("Build driver already created");
        }
        read(probe, values(new Page(0)), _ -> _ -> true, () -> {}).awaitSuccess();
        builder.assertBlocked(SOURCE);
        read(probe, values(), _ -> _ -> true, join::noMoreProbes).awaitSuccess();
        assertFailure(builder, DownstreamFinishedException.class);
        assertThat(gate.isDone()).isFalse();
    }

    @Test
    void testChainedProbes()
            throws Exception
    {
        List<NestedLoopJoin> joins = new ArrayList<>();
        var operators = ImmutableList.<OperatorFactory>builder();
        long bytes = PROBE.getRetainedSizeInBytes();
        for (int i = 1; i <= 7; i++) {
            var cross = new NestedLoopJoin();
            joins.add(cross);
            var id = new PlanNodeId("cross" + i);
            var page = new Page(createLongsBlock(i));
            var source = values(page);
            var sink = cross.buildFactory(1, id, ImmutableList.of(0));
            TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), source, sink, () -> {
                source.close();
                sink.close();
            }).awaitSuccess();
            var channels = IntStream.range(0, i).boxed().collect(toImmutableList());
            operators.add(cross.probeFactory(i, id, channels, ImmutableList.of(0)));
            bytes += page.getRetainedSizeInBytes();
        }

        var credit = SettableFuture.<Void>create();
        var input = values(PROBE);
        var output = new EndpointFactory<Sink>(8, ID, "Result", context -> batch -> {
            context.await(credit, OUTPUT);
            assertThat(batch.channelCount()).isEqualTo(8);
            assertThat(batch.block(0)).isSameAs(PROBE.getBlock(0));
            for (int i = 1; i <= 7; i++) {
                assertThat(BIGINT.getLong(batch.block(i), 1)).isEqualTo(i);
            }
            return false;
        });
        var reader = TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), input, operators.build(), output, () -> {
            input.close();
            output.close();
            joins.forEach(NestedLoopJoin::noMoreProbes);
        });
        reader.assertBlocked(OUTPUT);
        assertReservation(bytes);
        credit.set(null);
        reader.awaitSuccess();
    }

    @Test
    void testBuildBindingFailure()
            throws Exception
    {
        var waiting = read(probe, values(PROBE), _ -> _ -> true, join::noMoreProbes);
        waiting.assertBlocked(OPERATOR);
        var failure = new IllegalStateException("failed after binding");
        var input = values(BUILD);
        var builder = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), input, build, () -> {
            input.close();
            build.close();
            throw failure;
        });
        assertThatThrownBy(() -> builder.done().get(10, SECONDS)).cause().isSameAs(failure);
        assertFailure(waiting, CancellationException.class);
    }

    @Test
    void testMissingBuild()
            throws Exception
    {
        var waiting = read(probe, values(PROBE), _ -> _ -> true, join::noMoreProbes);
        waiting.assertBlocked(OPERATOR);
        build.close();
        assertFailure(waiting, CancellationException.class);
        // A scan waiting for the build fails too, rather than reading as if the build were empty
        assertThat(join.localBuildReady().isCancelled()).isTrue();
    }

    @Test
    void testReaderGapsAndConcurrentProbes()
            throws Exception
    {
        var first = read(probe, values(PROBE), _ -> _ -> true, () -> {});
        first.assertBlocked(OPERATOR);
        var cancelled = read(probe, values(PROBE), _ -> _ -> true, () -> {});
        cancelled.assertBlocked(OPERATOR);
        assertReservation(2 * PROBE.getRetainedSizeInBytes());
        cancel(cancelled);
        first.assertBlocked(OPERATOR);
        // Both readers started before the publisher on the only scheduler slot.
        publish(BUILD).awaitSuccess();
        first.awaitSuccess();
        assertThat(first.driver().getOperatorStats().getLast().getInputPositions()).isEqualTo(6);
        assertReservation(BUILD.getRetainedSizeInBytes());

        var gate = SettableFuture.<Void>create();
        var second = read(probe, values(PROBE), context -> _ -> {
            context.await(gate, OUTPUT);
            return true;
        }, () -> {});
        second.assertBlocked(OUTPUT);
        var third = read(probe, values(PROBE), _ -> _ -> false, join::noMoreProbes);
        third.awaitSuccess();
        assertThat(third.driver().getOperatorStats().getLast().getInputPositions()).isEqualTo(3);
        assertReservation(BUILD.getRetainedSizeInBytes() + second.driver().getMemoryUsage());
        gate.set(null);
        second.awaitSuccess();
        assertThat(second.driver().getOperatorStats().getLast().getInputPositions()).isEqualTo(6);
    }

    @Test
    void testGrantBeforeAddingAnotherPage()
            throws Exception
    {
        var second = new Page(createLongsBlock(21, 22));
        long bytes = PROBE.getRetainedSizeInBytes();
        assertThat(second.getRetainedSizeInBytes()).isEqualTo(bytes);
        // A page source charges its active page until the next read, so it can
        // replace that page without growing. The build must wait for its first
        // reservation before retaining the second page.
        try (var pressure = MemoryPressureFixture.leaving(task, bytes + 1)) {
            var pages = new ArrayDeque<>(ImmutableList.of(PROBE, second));
            var builder = publish(new EndpointFactory<Source>(0, ID, "BuildInput", context -> TestingBatches.pageSource(context, () -> {
                Page page = pages.poll();
                if (page != null) {
                    context.localMemoryContext().setBytes(page.getRetainedSizeInBytes());
                    context.waitForMemory();
                }
                return page;
            })));
            builder.assertBlocked(MEMORY);
            var sink = builder.driver().getV2Accounting().operators().getLast();
            assertThat(sink.inputPositions()).isEqualTo(4);
            assertThat(sink.outputPositions()).isZero();
            assertThat(builder.driver().getMemoryUsage()).isEqualTo(bytes);
            assertReservation(pressure.held() + 2 * bytes);
            pressure.close();
            builder.awaitSuccess();
            assertThat(sink.outputPositions()).isEqualTo(4);
            assertReservation(2 * bytes);
            join.noMoreProbes();
        }
    }

    private enum Grant
    {
        LAST_PAGE,
        ZERO_COLUMNS,
        CANCEL_BUILD,
        CANCEL_LAST_PROBE,
    }

    @ParameterizedTest
    @EnumSource(Grant.class)
    void testFinalBuildGrant(Grant grant)
            throws Exception
    {
        var pool = task.getQueryContext().getMemoryPool();
        var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("other");
        // A region would change its block if the builder compacted the producer's page.
        var block = createLongSequenceBlock(0, 8192).getRegion(100, 4);
        boolean zeroColumns = grant == Grant.ZERO_COLUMNS;
        var input = zeroColumns ? new Page(4) : new Page(block);
        var reads = new AtomicInteger();
        var source = new EndpointFactory<Source>(0, ID, "BuildInput", context -> TestingBatches.pageSource(context, () -> {
            if (reads.getAndIncrement() == 0) {
                context.localMemoryContext().setBytes(input.getRetainedSizeInBytes());
                context.waitForMemory();
                // At EOF the source releases exactly the bytes the build retained.
                // That still leaves zero free bytes until the other allocation shrinks.
                pressure.setBytes(pool.getFreeBytes());
                return input;
            }
            return null;
        }));
        var selected = zeroColumns ? join.probeFactory(1, ID, ImmutableList.of(0), ImmutableList.of()) : probe;
        var reader = read(selected, values(PROBE), _ -> batch -> {
            if (!zeroColumns) {
                assertThat(batch.block(1)).isSameAs(block);
            }
            return true;
        }, join::noMoreProbes);
        reader.assertBlocked(OPERATOR);
        var builder = publish(source, zeroColumns ? join.buildFactory(1, ID, ImmutableList.of()) : build);
        try {
            builder.assertBlocked(MEMORY);
            reader.assertBlocked(OPERATOR);
            assertThat(reads).hasValue(2);
            assertThat(builder.driver().getMemoryUsage()).isZero();
            var output = builder.driver().getV2Accounting().operators().getLast();
            assertThat(output.outputPositions()).isZero();
            assertThat(pool.getFreeBytes()).isZero();
            assertReservation(pressure.getBytes() + PROBE.getRetainedSizeInBytes() + input.getRetainedSizeInBytes());
            switch (grant) {
                case LAST_PAGE, ZERO_COLUMNS -> {
                    pressure.close();
                    builder.awaitSuccess();
                    reader.awaitSuccess();
                    assertThat(output.outputPositions()).isEqualTo(4);
                    assertThat(output.outputDataSize()).isEqualTo(input.getRetainedSizeInBytes());
                    assertThat(reader.driver().getOperatorStats().getLast().getInputPositions()).isEqualTo(8);
                }
                case CANCEL_BUILD -> {
                    cancel(builder);
                    assertFailure(reader, CancellationException.class);
                    assertThat(join.localBuildReady().isCancelled()).isTrue();
                    assertReservation(pressure.getBytes());
                }
                case CANCEL_LAST_PROBE -> {
                    cancel(reader);
                    assertFailure(builder, DownstreamFinishedException.class);
                    assertReservation(pressure.getBytes());
                }
            }
            if (!zeroColumns) {
                assertThat(input.getBlock(0)).isSameAs(block);
            }
        }
        finally {
            pressure.close();
        }
    }

    private enum Delivery
    {
        RELEASE,
        STOP,
        CANCEL_MEMORY,
        CANCEL_OUTPUT,
        DOWNSTREAM_FINISHED,
        FAIL,
    }

    @ParameterizedTest
    @EnumSource(Delivery.class)
    void testBlockedDelivery(Delivery completion)
            throws Exception
    {
        var pool = task.getQueryContext().getMemoryPool();
        var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("other");
        var credit = SettableFuture.<Void>create();
        var stopped = SettableFuture.<Void>create();
        var delivered = new AtomicInteger();
        var finishes = new AtomicInteger();
        var closes = new AtomicInteger();
        var failure = new IllegalStateException("downstream failed");
        publish(BUILD).awaitSuccess();
        long inputBytes = PROBE.getRetainedSizeInBytes();
        long resultBytes = Page.getInstanceSizeInBytes(2)
                + RunLengthEncodedBlock.create(new LongArrayBlock(1, Optional.empty(), new long[] {11L}), 3).getRetainedSizeInBytes()
                + new LongArrayBlock(3, Optional.empty(), new long[] {101L, 102L, 103L}).getRetainedSizeInBytes();
        pressure.setBytes(pool.getFreeBytes() - inputBytes - resultBytes);
        var reader = read(probe, values(PROBE, PROBE), context -> new Sink()
        {
            @Override
            public void start()
            {
                context.control().stopWhen(stopped);
            }

            @Override
            public boolean emit(Batch batch)
            {
                return context.emitCopy(page -> {
                    for (int i = 0; i < 3; i++) {
                        assertThat(BIGINT.getLong(page.getBlock(1), i)).isEqualTo(101 + i);
                    }
                    context.await(credit, OUTPUT);
                    int row = delivered.getAndIncrement();
                    assertThat(BIGINT.getLong(page.getBlock(0), 0)).isEqualTo(11 + row % 2);
                    if (completion == Delivery.FAIL) {
                        throw failure;
                    }
                    return completion != Delivery.STOP;
                }, batch);
            }

            @Override
            public void finish()
            {
                finishes.incrementAndGet();
            }

            @Override
            public void close()
            {
                closes.incrementAndGet();
            }
        }, join::noMoreProbes);
        try {
            reader.assertBlocked(MEMORY);
            assertThat(reader.driver().getOperatorStats().getLast().getInputPositions()).isEqualTo(3);
            assertThat(pool.getFreeBytes()).isZero();
            assertReservation(pressure.getBytes() + BUILD.getRetainedSizeInBytes() + inputBytes + resultBytes);
            if (completion == Delivery.CANCEL_MEMORY) {
                cancel(reader);
                assertReservation(pressure.getBytes());
                assertThat(closes).hasValue(1);
                return;
            }
            pressure.close();
            reader.assertBlocked(OUTPUT);
            assertThat(reader.driver().getV2Accounting().operators()).extracting(context -> context.operatorMemory().primarySlotBytesOpaque() + context.operatorMemory().emitSlotBytesOpaque())
                    .containsExactly(inputBytes, 0L, resultBytes);
            assertReservation(BUILD.getRetainedSizeInBytes() + inputBytes + resultBytes);
            switch (completion) {
                case CANCEL_OUTPUT -> cancel(reader);
                case DOWNSTREAM_FINISHED -> {
                    stopped.set(null);
                    assertFailure(reader, DownstreamFinishedException.class);
                }
                case FAIL -> {
                    credit.set(null);
                    assertThatThrownBy(() -> reader.done().get(10, SECONDS)).cause().isSameAs(failure);
                }
                case RELEASE, STOP -> {
                    credit.set(null);
                    reader.awaitSuccess();
                }
                case CANCEL_MEMORY -> throw new AssertionError();
            }
            assertThat(delivered).hasValue(switch (completion) {
                case RELEASE -> 4;
                case STOP, FAIL -> 1;
                default -> 0;
            });
            assertThat(finishes).hasValue(completion == Delivery.RELEASE ? 1 : 0);
            assertThat(closes).hasValue(1);
        }
        finally {
            pressure.close();
        }
    }

    @Test
    void testAlreadyRepeatedValue()
            throws Exception
    {
        var value = createLongsBlock(42);
        var small = new Page(RunLengthEncodedBlock.create(value, 2));
        publish(small).awaitSuccess();
        read(probe, values(BUILD), _ -> batch -> {
            assertThat(batch.block(0)).isSameAs(BUILD.getBlock(0));
            assertThat(batch.block(1).getUnderlyingValueBlock()).isSameAs(value);
            assertReservation(small.getRetainedSizeInBytes() + BUILD.getRetainedSizeInBytes());
            return true;
        }, join::noMoreProbes).awaitSuccess();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testNestedValueOwnership(boolean padded)
            throws Exception
    {
        // In-flight single-row views borrow the build array without copying elements or walking parts.
        int size = 4096;
        var elements = new LongArrayBlock(size, Optional.empty(), new long[size + (padded ? 1 : 0)]);
        var array = ArrayBlock.fromElementBlock(1, Optional.empty(), new int[] {0, size}, elements);
        var small = new Page(array);
        publish(small).awaitSuccess();
        var reader = read(probe, values(PROBE), _ -> batch -> {
            assertThat(batch.block(0)).isSameAs(PROBE.getBlock(0));
            assertThat(batch.block(1).getUnderlyingValueBlock()).isSameAs(array);
            assertReservation(small.getRetainedSizeInBytes() + PROBE.getRetainedSizeInBytes());
            return true;
        }, join::noMoreProbes);
        reader.awaitSuccess();
        assertThat(reader.driver().getOperatorStats().getLast().getInputPositions()).isEqualTo(2);
    }

    @Test
    void testBuildFailure()
            throws Exception
    {
        var failure = new IllegalStateException("source failed");
        var input = new EndpointFactory<Source>(0, ID, "BuildInput", context -> output -> {
            context.localMemoryContext().setBytes(BUILD.getRetainedSizeInBytes());
            context.waitForMemory();
            if (!output.emitPage(BUILD)) {
                return;
            }
            throw failure;
        });
        var reader = read(probe, values(PROBE), _ -> _ -> true, join::noMoreProbes);
        reader.assertBlocked(OPERATOR);
        var builder = publish(input);
        assertThatThrownBy(() -> builder.done().get(10, SECONDS)).cause().isSameAs(failure);
        assertFailure(reader, CancellationException.class);
        assertThat(join.localBuildReady().isCancelled()).isTrue();
    }

    @Test
    void testBatchBuildDetachesDeduplicatedAndSkipsUnusedColumns()
            throws Exception
    {
        long[] firstValues = {101L, 102L};
        long[] secondValues = {201L, 202L};
        var firstBlock = new LongArrayBlock(2, Optional.empty(), firstValues);
        var secondBlock = new LongArrayBlock(2, Optional.empty(), secondValues);
        var source = new EndpointFactory<Source>(0, ID, "BatchBuild", _ -> output -> {
            Batch batch = Batch.source(2, 3, _ -> false, channel -> switch (channel) {
                case 0 -> firstBlock;
                case 1 -> throw new AssertionError("Unused build column must not be loaded");
                case 2 -> secondBlock;
                default -> throw new AssertionError();
            });
            try {
                // Expose [col0, unused col1, col0, ROW(col0, col2)]
                output.emitFinal(batch.project(3, new int[] {0, 1, 0, 3}, new Batch.Column[] {Batch.projectRow(0, 2)}));
            }
            finally {
                batch.release();
            }
        });

        var buildSink = join.buildFactory(1, ID, ImmutableList.of(0, 2, 3));
        TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), source, buildSink, () -> {
            source.close();
            buildSink.close();
        }).awaitSuccess();

        // Mutating borrowed reader buffers after build must not corrupt published build rows.
        fill(firstValues, -1L);
        fill(secondValues, -2L);

        // Deduplicated charge: page header + one copy of col0 + one copy of col2 + RowBlock shell (not 3x col0).
        long rowShell = instanceSize(RowBlock.class) + sizeOfObjectArray(2);
        long expected = Page.getInstanceSizeInBytes(3) + firstBlock.getRetainedSizeInBytes() + secondBlock.getRetainedSizeInBytes() + rowShell;
        assertReservation(expected);

        var selected = join.probeFactory(1, ID, ImmutableList.of(), ImmutableList.of(0, 1, 2));
        List<Long> seen = new ArrayList<>();
        read(selected, values(new Page(1)), _ -> batch -> {
            assertThat(batch.positionCount()).isEqualTo(2);
            var row = (RowBlock) batch.block(2);
            for (int i = 0; i < 2; i++) {
                seen.add(BIGINT.getLong(batch.block(0), i));
                seen.add(BIGINT.getLong(batch.block(1), i));
                seen.add(BIGINT.getLong(row.getFieldBlock(0), i));
                seen.add(BIGINT.getLong(row.getFieldBlock(1), i));
            }
            return true;
        }, join::noMoreProbes).awaitSuccess();
        assertThat(seen).containsExactly(101L, 101L, 101L, 201L, 102L, 102L, 102L, 202L);
    }

    @Test
    void testBatchProbeDetachesBorrowedRowsAndDeduplicatesRepeatedChannels()
            throws Exception
    {
        publish(BUILD).awaitSuccess();
        long[] probeValues = {11L, 12L};
        var probeBlock = new LongArrayBlock(2, Optional.empty(), probeValues);
        var source = new EndpointFactory<Source>(0, ID, "BatchProbe", _ -> output -> {
            Batch batch = Batch.source(2, 2, _ -> false, channel -> switch (channel) {
                case 0 -> probeBlock;
                case 1 -> throw new AssertionError("Unused probe column must not be loaded");
                default -> throw new AssertionError();
            });
            try {
                output.emitFinal(batch);
            }
            finally {
                batch.release();
            }
        });

        // buildCount=3 > probeCount=2: repeated probe channel [0, 0] shares one SingleRow slot
        // and detaches borrowed probe storage when retained downstream.
        var repeatedProbe = join.probeFactory(1, ID, ImmutableList.of(0, 0), ImmutableList.of(0));
        List<Page> retained = new ArrayList<>();
        long expectedBytes = Page.getInstanceSizeInBytes(3)
                + RunLengthEncodedBlock.create(new LongArrayBlock(1, Optional.empty(), new long[] {11L}), 3).getRetainedSizeInBytes()
                + new LongArrayBlock(3, Optional.empty(), new long[] {101L, 102L, 103L}).getRetainedSizeInBytes();
        read(repeatedProbe, source, _ -> batch -> {
            Batch.CopiedPage copied = batch.retainFinal(_ -> {});
            assertThat(copied.retainedBytes()).isEqualTo(expectedBytes);
            retained.add(copied.page());
            return true;
        }, join::noMoreProbes).awaitSuccess();

        fill(probeValues, -1L);
        assertThat(retained).hasSize(2);
        for (int row = 0; row < 2; row++) {
            Page page = retained.get(row);
            assertThat(page.getBlock(0)).isSameAs(page.getBlock(1));
            for (int buildRow = 0; buildRow < 3; buildRow++) {
                assertThat(BIGINT.getLong(page.getBlock(0), buildRow)).isEqualTo(11L + row);
                assertThat(BIGINT.getLong(page.getBlock(2), buildRow)).isEqualTo(101L + buildRow);
            }
        }
    }

    @Test
    void testBatchProbeNarrowsReaderOnlyOnLastBuildRow()
            throws Exception
    {
        publish(new Page(createLongsBlock(101, 102))).awaitSuccess();
        AtomicInteger readerOffset = new AtomicInteger();
        AtomicInteger readerSize = new AtomicInteger(4);
        AtomicInteger narrows = new AtomicInteger();
        var source = new EndpointFactory<Source>(0, ID, "NarrowingProbe", _ -> output -> {
            Batch batch = Batch.source(4, 1, selection -> {
                narrows.incrementAndGet();
                readerOffset.addAndGet(selection.getOffset());
                readerSize.set(selection.size());
                return true;
            }, _ -> createLongSequenceBlock(readerOffset.get(), readerOffset.get() + readerSize.get()));
            try {
                output.emitFinal(batch);
            }
            finally {
                batch.release();
            }
        });

        // probeCount=4 >= buildCount=2: downstream selects [1, 2] on the first build row
        // and [0] on the last. Only the final build row uses emitFinal, so row 0 stays intact.
        AtomicInteger calls = new AtomicInteger();
        var selector = new OperatorFactory(2, ID, "SelectRows", _ -> (batch, output) ->
                output.emitFinal(batch.select(calls.getAndIncrement() == 0
                        ? SelectedPositions.positionsRange(1, 2)
                        : SelectedPositions.positionsRange(0, 1))));
        List<Long> seen = new ArrayList<>();
        var sink = new EndpointFactory<Sink>(3, ID, "Result", _ -> batch -> {
            Block left = batch.block(0);
            Block right = batch.block(1);
            for (int i = 0; i < batch.positionCount(); i++) {
                seen.add(BIGINT.getLong(left, i));
                seen.add(BIGINT.getLong(right, i));
            }
            return true;
        });
        TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), source, ImmutableList.of(probe, selector), sink, () -> {
            source.close();
            sink.close();
            join.noMoreProbes();
        }).awaitSuccess();

        assertThat(narrows).hasValue(1);
        assertThat(seen).containsExactly(1L, 101L, 2L, 101L, 0L, 102L);
    }

    @Test
    void testBuildOnlySingleRowDeduplicatesRepeatedBuildChannel()
            throws Exception
    {
        publish(new Page(createLongsBlock(70, 80))).awaitSuccess();
        // probeCount=3 > buildCount=2, no probe outputs: repeated build channel shares one SingleRow slot.
        var buildOnly = join.probeFactory(1, ID, ImmutableList.of(), ImmutableList.of(0, 0));
        List<Long> seen = new ArrayList<>();
        long expectedBytes = Page.getInstanceSizeInBytes(2)
                + RunLengthEncodedBlock.create(new LongArrayBlock(1, Optional.empty(), new long[] {70L}), 3).getRetainedSizeInBytes();
        read(buildOnly, values(BUILD), _ -> batch -> {
            Batch.CopiedPage copied = batch.retainFinal(_ -> {});
            assertThat(copied.retainedBytes()).isEqualTo(expectedBytes);
            assertThat(copied.page().getBlock(0)).isSameAs(copied.page().getBlock(1));
            for (int i = 0; i < copied.page().getPositionCount(); i++) {
                seen.add(BIGINT.getLong(copied.page().getBlock(0), i));
            }
            return true;
        }, join::noMoreProbes).awaitSuccess();
        assertThat(seen).containsExactly(70L, 70L, 70L, 80L, 80L, 80L);
    }

    private static EndpointFactory<Source> values(Page... pages)
    {
        return ValuesSource.createOperatorFactory(0, ID, ImmutableList.copyOf(pages));
    }

    private TestingExchangeDriver publish(Page... pages)
    {
        return publish(values(pages));
    }

    private TestingExchangeDriver publish(List<Integer> retainedChannels, Page... pages)
    {
        return publish(values(pages), join.buildFactory(1, ID, retainedChannels));
    }

    private TestingExchangeDriver publish(EndpointFactory<Source> source)
    {
        return publish(source, build);
    }

    private TestingExchangeDriver publish(EndpointFactory<Source> source, EndpointFactory<Sink> build)
    {
        return TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), source, build, () -> {
            source.close();
            build.close();
        });
    }

    private TestingExchangeDriver read(OperatorFactory operator, EndpointFactory<Source> source, Function<ExecutionContext, Sink> factory, Runnable bound)
    {
        var sink = new EndpointFactory<>(2, ID, "Result", factory);
        return TestingExchangeDriver.submit(scheduler, readers.addDriverContext(), source, ImmutableList.of(operator), sink, () -> {
            source.close();
            sink.close();
            bound.run();
        });
    }

    private static void cancel(TestingExchangeDriver driver)
            throws Exception
    {
        driver.owner().get(10, SECONDS).cancel();
        assertFailure(driver, CancellationException.class);
    }

    private static void assertFailure(TestingExchangeDriver driver, Class<? extends Throwable> failure)
    {
        assertThatThrownBy(() -> driver.done().get(10, SECONDS)).hasCauseInstanceOf(failure);
        assertThat(driver.driver().isFullyBlocked()).isFalse();
        assertThat(driver.driver().getMemoryUsage()).isZero();
    }

    private void assertReservation(long bytes)
    {
        assertThat(task.getMemoryReservation().toBytes()).isEqualTo(bytes);
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isEqualTo(bytes);
    }
}
