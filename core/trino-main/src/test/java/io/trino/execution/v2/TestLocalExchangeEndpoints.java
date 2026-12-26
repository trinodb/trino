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
import io.trino.ExceededMemoryLimitException;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.scheduler.DriverScheduler.DownstreamFinishedException;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PageOrdering;
import io.trino.operator.TaskContext;
import io.trino.operator.exchange.LocalExchange;
import io.trino.operator.exchange.LocalPartitionGenerator;
import io.trino.spi.Page;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SequencePageBuilder.createSequencePage;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.v2.TestingBatches.fromPage;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.operator.InterpretedHashGenerator.createChannelsHashGenerator;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_PASSTHROUGH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Math.toIntExact;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.function.Function.identity;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
@Timeout(30)
public class TestLocalExchangeEndpoints
{
    private static final PlanNodeId ID = new PlanNodeId("exchange");
    private static final NullSafeHashCompiler HASH_COMPILER = new NullSafeHashCompiler(new TypeOperators());

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-local-exchange-%s"));
    private final FairScheduler scheduler = FairScheduler.newInstance(1);
    private final TaskContext task = v2TaskContext(directExecutor(), executor, TEST_SESSION);
    private int nextPipelineId;

    @AfterEach
    public void tearDown()
    {
        scheduler.close();
        executor.shutdownNow();
    }

    @Test
    public void testGatherReleasesSlotWhileWaitingForCredit()
            throws Exception
    {
        LocalExchange exchange = exchange(task, SINGLE_DISTRIBUTION, 4, 1);
        var input = LocalExchangeEndpoints.source(0, ID, exchange);
        var first = LocalExchangeEndpoints.sink(1, ID, exchange, identity());
        var second = LocalExchangeEndpoints.sink(1, ID, exchange, identity());
        Page accepted = page(1, 2);
        Page pending = page(3, 4);
        var writer = write(first, accepted, pending);
        writer.assertBlocked(OUTPUT);
        assertThat(writer.driver().getMemoryUsage()).isEqualTo(pending.getRetainedSizeInBytes());
        assertThat(writer.driver().getV2Accounting().operators().getFirst().operatorMemory().primarySlotBytesOpaque()).isEqualTo(pending.getRetainedSizeInBytes());
        assertThat(writer.driver().getV2Accounting().operators().getLast().operatorMemory().primarySlotBytesOpaque()).isZero();
        assertThat(task.getMemoryReservation().toBytes()).isGreaterThanOrEqualTo(accepted.getRetainedSizeInBytes() + pending.getRetainedSizeInBytes());

        // Only the reader can free credit. Both drivers share a single slot.
        var result = new RecordingSink();
        var reader = read(input, result);
        writer.awaitSuccess();
        // The first source wait may already have ended. Wait until the sink
        // has received both pages and the reader has parked again.
        assertEventually(() -> assertThat(reader.driver().getV2Accounting().operators().getLast().inputPositions()).isEqualTo(4));
        reader.assertBlocked(SOURCE);

        // A second pipeline can bind after the first factory closes.
        write(second, page(5, 6)).awaitSuccess();
        reader.awaitSuccess();
        assertThat(result.partition).hasValue(0);
        assertThat(result.rows).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    private enum Outcome
    {
        DRAIN,
        CANCEL,
        LAST_READER,
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    public void testBorrowedTopNPageChargedOnce(Outcome outcome)
            throws Exception
    {
        LocalExchange exchange = exchange(task, SINGLE_DISTRIBUTION, 1, 1);
        var input = LocalExchangeEndpoints.source(0, ID, exchange);
        var prefill = LocalExchangeEndpoints.sink(1, ID, exchange, identity());
        var output = LocalExchangeEndpoints.sink(3, ID, exchange, identity());
        write(prefill, page(42)).awaitSuccess();
        long queued = task.getMemoryReservation().toBytes();
        assertThat(queued).isPositive();

        var values = ValuesSource.createOperatorFactory(0, ID, ImmutableList.of(page(3, 1, 2)));
        var topN = TopNOperator.createOperatorFactory(
                1,
                ID,
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                2,
                PageOrdering.comparatorOnly((left, leftPosition, right, rightPosition) ->
                        Long.compare(BIGINT.getLong(left.getBlock(0), leftPosition), BIGINT.getLong(right.getBlock(0), rightPosition))));
        var retained = new AtomicLong();
        var inspect = new OperatorFactory(2, ID, "inspect", _ -> (batch, downstream) -> {
            retained.set(batch.stablePage().getRetainedSizeInBytes());
            return downstream.emit(batch);
        });
        var driver = task.addPipelineContext(nextPipelineId++, true, false, false).addDriverContext();
        var writer = TestingExchangeDriver.submit(scheduler, driver, values, ImmutableList.of(topN, inspect), output, () -> {
            values.close();
            output.close();
        });
        writer.assertBlocked(OUTPUT);
        var contexts = driver.getV2Accounting().operators();
        assertThat(retained.get()).isPositive();
        assertThat(contexts.get(1).operatorMemory().primarySlotBytesOpaque()).isEqualTo(retained.get());
        assertThat(contexts.getLast().operatorMemory().primarySlotBytesOpaque()).as("borrowed output of %s bytes", retained.get()).isZero();
        assertThat(task.getMemoryReservation().toBytes()).isEqualTo(queued + driver.getMemoryUsage());
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isEqualTo(queued + driver.getMemoryUsage());

        var result = new RecordingSink();
        switch (outcome) {
            case DRAIN -> {
                read(input, result).awaitSuccess();
                writer.awaitSuccess();
                assertThat(result.rows).containsExactly(42L, 1L, 2L);
            }
            case CANCEL -> {
                writer.owner().get(10, SECONDS).cancel();
                assertThatThrownBy(() -> writer.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                assertThat(task.getMemoryReservation().toBytes()).isEqualTo(queued);
                input.close();
            }
            case LAST_READER -> {
                read(input, _ -> false).awaitSuccess();
                assertThatThrownBy(() -> writer.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
            }
        }
        assertThat(driver.getMemoryUsage()).isZero();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    @Test
    public void testReaderKeepsDequeuedPageThroughBlockedEmit()
            throws Exception
    {
        LocalExchange upstream = exchange(task, SINGLE_DISTRIBUTION, 1, 1);
        LocalExchange downstream = exchange(task, SINGLE_DISTRIBUTION, 1, 1);
        Page page = page(3, 4);
        var input = LocalExchangeEndpoints.source(0, ID, upstream);
        var output = LocalExchangeEndpoints.sink(1, ID, downstream, identity());
        var reader = LocalExchangeEndpoints.source(0, ID, downstream);
        write(LocalExchangeEndpoints.sink(1, ID, downstream, identity()), page(1, 2)).awaitSuccess();
        long queued = task.getMemoryReservation().toBytes();
        write(LocalExchangeEndpoints.sink(1, ID, upstream, identity()), page).awaitSuccess();
        var relay = submit(task, input, output);
        relay.assertBlocked(OUTPUT);
        assertThat(relay.driver().getMemoryUsage()).isEqualTo(page.getRetainedSizeInBytes());
        assertThat(relay.driver().getV2Accounting().operators().getLast().operatorMemory().primarySlotBytesOpaque()).isZero();
        assertThat(task.getMemoryReservation().toBytes()).isEqualTo(queued + page.getRetainedSizeInBytes());
        var result = new RecordingSink();
        read(reader, result).awaitSuccess();
        relay.awaitSuccess();
        assertThat(result.rows).containsExactly(1L, 2L, 3L, 4L);
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    @Test
    public void testRepartitionUsesProjectedKeyAndOneReaderPerPartition()
            throws Exception
    {
        LocalExchange exchange = exchange(task, FIXED_HASH_DISTRIBUTION, 4, 100_000);
        var input = LocalExchangeEndpoints.source(0, ID, exchange);
        var output = LocalExchangeEndpoints.sink(1, ID, exchange, page -> page.getColumns(1, 0));
        Page values = createSequencePage(ImmutableList.of(BIGINT, BIGINT, BIGINT), 256, 0, 1000, 2000);
        var writer = write(output, values);
        writer.awaitSuccess();
        assertThat(writer.driver().getV2Accounting().operators().getLast().outputDataSize()).isEqualTo(values.getColumns(1, 0).getSizeInBytes());

        var expected = new LocalPartitionGenerator(createChannelsHashGenerator(ImmutableList.of(BIGINT), new int[] {1}, HASH_COMPILER), 4);
        var pipeline = task.addPipelineContext(nextPipelineId++, false, true, false);
        List<Long> rows = new ArrayList<>();
        for (int partition = 0; partition < 4; partition++) {
            int owner = partition;
            int before = rows.size();
            var sink = new EndpointFactory<Sink>(1, ID, "result", _ -> batch -> {
                assertThat(batch.channelCount()).isEqualTo(2);
                for (int position = 0; position < batch.positionCount(); position++) {
                    long row = BIGINT.getLong(batch.block(1), position);
                    assertThat(BIGINT.getLong(batch.block(0), position)).isEqualTo(1000 + row);
                    assertThat(expected.getPartition(values, toIntExact(row))).isEqualTo(owner);
                    rows.add(row);
                }
                return true;
            });
            TestingExchangeDriver.submit(scheduler, pipeline.addDriverContext(), input, sink, sink::close).awaitSuccess();
            assertThat(rows.size()).isGreaterThan(before);
        }
        input.close();
        assertEqualsIgnoreOrder(rows, LongStream.range(0, 256).boxed().toList());
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    @Test
    public void testHashPartitionFollowsReaderWhenSinksBindInReverse()
            throws Exception
    {
        int partitions = 4;
        LocalExchange exchange = exchange(task, FIXED_HASH_DISTRIBUTION, partitions, 100_000);
        var input = LocalExchangeEndpoints.source(0, ID, exchange);
        var hash = new LocalPartitionGenerator(createChannelsHashGenerator(ImmutableList.of(BIGINT), new int[] {0}, HASH_COMPILER), partitions);
        Page keys = createSequencePage(ImmutableList.of(BIGINT), 256, 0);
        // Keep partition 1 empty. Its sink still needs an identity before reading any rows.
        int[] positions = IntStream.range(0, keys.getPositionCount())
                .filter(position -> hash.getPartition(keys, position) != 1)
                .toArray();
        Page inputKeys = keys.copyPositions(positions, 0, positions.length);
        write(LocalExchangeEndpoints.sink(1, ID, exchange, identity()), inputKeys).awaitSuccess();

        var pipeline = task.addPipelineContext(nextPipelineId++, false, true, false);
        List<RecordingSink> sinks = new ArrayList<>();
        var output = new EndpointFactory<Sink>(2, ID, "result", _ -> {
            var sink = new RecordingSink();
            sinks.add(sink);
            return sink;
        });

        record PendingReader(SettableFuture<Void> bindSink, TestingExchangeDriver driver) {}

        List<PendingReader> readers = new ArrayList<>();
        // Park each driver between the two factory locks, holding its actual queue.
        for (int partition = 0; partition < partitions; partition++) {
            var bindSink = SettableFuture.<Void>create();
            var gate = new OperatorFactory(1, ID, "gate", context -> {
                context.await(bindSink, OPERATOR);
                return (page, downstream) -> downstream.emit(page);
            });
            var reader = TestingExchangeDriver.submit(scheduler, pipeline.addDriverContext(), input, ImmutableList.of(gate), output, () -> {});
            reader.assertBlocked(OPERATOR);
            readers.add(new PendingReader(bindSink, reader));
        }
        input.close();
        for (PendingReader reader : readers.reversed()) {
            reader.bindSink().set(null);
            reader.driver().awaitSuccess();
        }
        output.close();

        assertThat(sinks).hasSize(partitions);
        for (int partition = 0; partition < partitions; partition++) {
            RecordingSink sink = sinks.reversed().get(partition);
            assertThat(sink.partition).hasValue(partition);
            sink.assertPartitionRows(inputKeys, hash);
        }
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    @Test
    public void testConcurrentReadersRetireUnusedQueues()
            throws Exception
    {
        LocalExchange exchange = exchange(task, FIXED_HASH_DISTRIBUTION, 4, 100_000);
        // A prior claim rules out a second counter in the endpoint factory.
        exchange.getNextSource().close();
        var input = LocalExchangeEndpoints.source(0, ID, exchange);
        var output = LocalExchangeEndpoints.sink(1, ID, exchange, identity());
        var pipeline = task.addPipelineContext(nextPipelineId++, false, true, false);
        Page keys = createSequencePage(ImmutableList.of(BIGINT), 256, 0);
        var first = new RecordingSink();
        var second = new RecordingSink();
        try (var concurrent = FairScheduler.newInstance(2);
                var leftSink = new EndpointFactory<Sink>(1, ID, "left", _ -> first);
                var rightSink = new EndpointFactory<Sink>(1, ID, "right", _ -> second)) {
            concurrent.pause();
            var left = TestingExchangeDriver.submit(concurrent, pipeline.addDriverContext(), input, leftSink, leftSink::close);
            var right = TestingExchangeDriver.submit(concurrent, pipeline.addDriverContext(), input, rightSink, rightSink::close);
            concurrent.resume();
            left.assertBlocked(SOURCE);
            right.assertBlocked(SOURCE);
            input.close();
            assertThatThrownBy(exchange::getNextSource).isInstanceOf(IllegalStateException.class);
            left.owner().get(10, SECONDS).cancel();
            assertThatThrownBy(() -> left.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
            assertThat(left.driver().getMemoryUsage()).isZero();
            right.assertBlocked(SOURCE);
            write(output, keys).awaitSuccess();
            right.awaitSuccess();
        }
        assertThat(ImmutableList.of(first.partition, second.partition)).containsExactlyInAnyOrder(OptionalInt.of(1), OptionalInt.of(2));
        assertThat(first.rows).isEmpty();
        var hash = new LocalPartitionGenerator(createChannelsHashGenerator(ImmutableList.of(BIGINT), new int[] {0}, HASH_COMPILER), 4);
        assertThat(second.rows).isNotEmpty();
        second.assertPartitionRows(keys, hash);
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    @Test
    public void testRepartitionKeepsBorrowedPageIntact()
            throws Exception
    {
        LocalExchange exchange = exchange(task, FIXED_HASH_DISTRIBUTION, 2, 100_000);
        var input = LocalExchangeEndpoints.source(0, ID, exchange);
        var output = LocalExchangeEndpoints.sink(1, ID, exchange, identity());
        Page region = createSequencePage(ImmutableList.of(BIGINT), 1000, 0).getRegion(42, 1);
        var borrowed = region.getBlock(0);
        write(output, region).awaitSuccess();
        input.close();
        assertThat(region.getBlock(0)).isSameAs(borrowed);
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    @Test
    public void testWriterQueuesCopyOfBorrowedBatch()
            throws Exception
    {
        LocalExchange exchange = exchange(task, SINGLE_DISTRIBUTION, 1, 100_000);
        var input = LocalExchangeEndpoints.source(0, ID, exchange);
        var output = LocalExchangeEndpoints.sink(1, ID, exchange, identity());
        // Like RowNumber or AssignUniqueId, the producer reuses its storage once emit returns.
        var reused = new EndpointFactory<Source>(0, ID, "reused", _ -> batches -> {
            long[] buffer = {1, 2};
            assertThat(batches.emit(fromPage(new Page(new LongArrayBlock(2, Optional.empty(), buffer))))).isTrue();
            Arrays.fill(buffer, -1);
        });
        submit(task, reused, output).awaitSuccess();
        var result = new RecordingSink();
        read(input, result).awaitSuccess();
        assertThat(result.rows).containsExactly(1L, 2L);
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    @Test
    public void testOrderedMergeWithBlockedProducers()
            throws Exception
    {
        LocalExchange exchange = exchange(task, FIXED_PASSTHROUGH_DISTRIBUTION, 2, 2);
        var input = LocalExchangeEndpoints.mergeSource(0, ID, exchange, ImmutableList.of(BIGINT), (left, leftPosition, right, rightPosition) ->
                Long.compare(BIGINT.getLong(left.getBlock(0), leftPosition), BIGINT.getLong(right.getBlock(0), rightPosition)));
        var first = LocalExchangeEndpoints.sink(1, ID, exchange, identity());
        var second = LocalExchangeEndpoints.sink(1, ID, exchange, identity());
        var odds = write(first, page(1, 3), page(5, 7));
        odds.assertBlocked(OUTPUT);
        var evens = write(second, page(2, 4), page(6, 8));
        evens.assertBlocked(OUTPUT);

        var result = new RecordingSink();
        read(input, result).awaitSuccess();
        odds.awaitSuccess();
        evens.awaitSuccess();
        assertThat(result.partition).isEmpty();
        assertThat(result.rows).containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L);
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    @Test
    public void testMergeFlushesDeliveredRowsBeforeWaiting()
            throws Exception
    {
        // The first input holds more rows than one output page, so the merge delivers
        // a page before it needs the second input's next row.
        LocalExchange exchange = exchange(task, FIXED_PASSTHROUGH_DISTRIBUTION, 2, DataSize.of(8, MEGABYTE).toBytes());
        var input = LocalExchangeEndpoints.mergeSource(0, ID, exchange, ImmutableList.of(BIGINT), (left, leftPosition, right, rightPosition) ->
                Long.compare(BIGINT.getLong(left.getBlock(0), leftPosition), BIGINT.getLong(right.getBlock(0), rightPosition)));
        var first = LocalExchangeEndpoints.sink(1, ID, exchange, identity());
        var second = LocalExchangeEndpoints.sink(1, ID, exchange, identity());
        write(first, createSequencePage(ImmutableList.of(BIGINT), 200_000, 0)).awaitSuccess();
        var more = SettableFuture.<Void>create();
        var open = submit(task, new EndpointFactory<Source>(0, ID, "open", context -> {
            var pages = new ArrayDeque<>(ImmutableList.of(page(1_000_000)));
            return TestingBatches.pageSource(context, () -> {
                if (pages.isEmpty()) {
                    context.await(more, SOURCE);
                }
                return pages.poll();
            });
        }), second);
        open.assertBlocked(SOURCE);

        List<String> events = new ArrayList<>();
        var reader = read(input, new Sink()
        {
            @Override
            public boolean emit(Batch batch)
            {
                events.add("emit " + batch.positionCount());
                return true;
            }

            @Override
            public void flush()
            {
                events.add("flush");
            }
        });
        reader.assertBlocked(SOURCE);
        assertThat(events).containsExactly("emit 200000", "flush");
        more.set(null);
        open.awaitSuccess();
        reader.awaitSuccess();
        assertThat(events).startsWith("emit 200000", "flush").endsWith("emit 1");
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    @Test
    public void testReaderFlushesDeliveredRowsBeforeWaiting()
            throws Exception
    {
        LocalExchange exchange = exchange(task, SINGLE_DISTRIBUTION, 1, 100_000);
        var input = LocalExchangeEndpoints.source(0, ID, exchange);
        var output = LocalExchangeEndpoints.sink(1, ID, exchange, identity());
        var more = SettableFuture.<Void>create();
        var open = submit(task, new EndpointFactory<Source>(0, ID, "open", context -> {
            var pages = new ArrayDeque<>(ImmutableList.of(page(1, 2)));
            return TestingBatches.pageSource(context, () -> {
                if (pages.isEmpty()) {
                    context.await(more, SOURCE);
                }
                return pages.poll();
            });
        }), output);
        open.assertBlocked(SOURCE);

        List<String> events = new ArrayList<>();
        var reader = read(input, new Sink()
        {
            @Override
            public boolean emit(Batch batch)
            {
                events.add("emit " + batch.positionCount());
                return true;
            }

            @Override
            public void flush()
            {
                events.add("flush");
            }
        });
        reader.assertBlocked(SOURCE);
        assertThat(events).containsExactly("emit 2", "flush");
        // The consumer has returned, so the parked reader no longer charges the page.
        assertThat(reader.driver().getMemoryUsage()).isZero();
        more.set(null);
        open.awaitSuccess();
        reader.awaitSuccess();
        assertThat(events).filteredOn(event -> event.startsWith("emit")).containsExactly("emit 2");
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    @Test
    public void testLastReaderStopsWriterBlockedOnUnrelatedInput()
            throws Exception
    {
        LocalExchange exchange = exchange(task, SINGLE_DISTRIBUTION, 1, 1);
        var input = LocalExchangeEndpoints.source(0, ID, exchange);
        var output = LocalExchangeEndpoints.sink(1, ID, exchange, identity());
        var upstream = SettableFuture.<Void>create();
        var source = new EndpointFactory<Source>(0, ID, "upstream", context -> {
            var pages = new ArrayDeque<>(ImmutableList.of(page(42)));
            return TestingBatches.pageSource(context, () -> {
                if (pages.isEmpty()) {
                    context.await(upstream, SOURCE);
                }
                return pages.poll();
            });
        });
        var writer = submit(task, source, output);
        writer.assertBlocked(SOURCE);
        read(input, batch -> {
            assertThat(BIGINT.getLong(batch.block(0), 0)).isEqualTo(42);
            return false;
        }).awaitSuccess();
        assertThatThrownBy(() -> writer.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
        assertThat(upstream.set(null)).isTrue();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    private enum Abort
    {
        CANCEL,
        FAILURE,
        NO_READERS,
    }

    @ParameterizedTest
    @EnumSource(Abort.class)
    public void testAbortWithFullQueue(Abort abort)
            throws Exception
    {
        LocalExchange exchange = exchange(task, SINGLE_DISTRIBUTION, 1, 1);
        var input = LocalExchangeEndpoints.source(0, ID, exchange);
        var output = LocalExchangeEndpoints.sink(1, ID, exchange, identity());
        var pending = SettableFuture.<Void>create();
        var values = ValuesSource.createOperatorFactory(0, ID, ImmutableList.of(page(1), page(2)));
        var source = new EndpointFactory<Source>(0, ID, "upstream", context -> {
            context.observe(pending);
            return values.create(context);
        }, values::close);
        var writer = submit(task, source, output);
        writer.assertBlocked(OUTPUT);
        switch (abort) {
            case CANCEL -> {
                writer.owner().get(10, SECONDS).cancel();
                assertThatThrownBy(() -> writer.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
            }
            case FAILURE -> {
                var failure = new IllegalStateException("failed pending operation");
                pending.setException(failure);
                assertThatThrownBy(() -> writer.done().get(10, SECONDS)).cause().isSameAs(failure);
            }
            case NO_READERS -> {
                scheduler.submit(scheduler.createGroup("close"), 0, _ -> input.close()).get(10, SECONDS);
                assertThatThrownBy(() -> writer.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
            }
        }
        assertThat(writer.driver().getV2Accounting().operators().getLast().outputPositions()).isOne();
        assertThat(writer.driver().getMemoryUsage()).isZero();
        input.close();
        pending.set(null);
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    @Test
    public void testQueueReservationDenied()
    {
        // Enough for the borrowed page, but below the queue's first reporting step.
        TaskContext limited = v2TaskContext(directExecutor(), executor, TEST_SESSION, DataSize.ofBytes(1024), DataSize.of(1, GIGABYTE));
        LocalExchange exchange = exchange(limited, SINGLE_DISTRIBUTION, 1, 1);
        var input = LocalExchangeEndpoints.source(0, ID, exchange);
        var output = LocalExchangeEndpoints.sink(1, ID, exchange, identity());
        var writer = submit(limited, ValuesSource.createOperatorFactory(0, ID, ImmutableList.of(page(1))), output);
        assertThatThrownBy(() -> writer.done().get(10, SECONDS)).hasCauseInstanceOf(ExceededMemoryLimitException.class);
        assertThat(writer.driver().getOperatorStats().getFirst().getOutputPositions()).isOne();
        assertThat(writer.driver().getOperatorStats().getLast().getOutputPositions()).isZero();
        input.close();
        assertThat(limited.getMemoryReservation().toBytes()).isZero();
    }

    private TestingExchangeDriver write(EndpointFactory<Sink> sink, Page... pages)
    {
        return submit(task, ValuesSource.createOperatorFactory(0, ID, ImmutableList.copyOf(pages)), sink);
    }

    private TestingExchangeDriver read(EndpointFactory<Source> source, Sink sink)
    {
        return submit(task, source, new EndpointFactory<>(1, ID, "result", _ -> sink));
    }

    private TestingExchangeDriver submit(TaskContext task, EndpointFactory<Source> source, EndpointFactory<Sink> sink)
    {
        var driver = task.addPipelineContext(nextPipelineId++, true, true, false).addDriverContext();
        return TestingExchangeDriver.submit(scheduler, driver, source, sink, () -> {
            source.close();
            sink.close();
        });
    }

    private static final class RecordingSink
            implements Sink
    {
        private final List<Long> rows = new ArrayList<>();
        private OptionalInt partition;

        @Override
        public void start(OptionalInt localPartition)
        {
            partition = localPartition;
        }

        @Override
        public boolean emit(Batch batch)
        {
            for (int position = 0; position < batch.positionCount(); position++) {
                rows.add(BIGINT.getLong(batch.block(0), position));
            }
            return true;
        }

        public void assertPartitionRows(Page keys, LocalPartitionGenerator hash)
        {
            int owner = partition.orElseThrow();
            List<Long> expected = IntStream.range(0, keys.getPositionCount())
                    .filter(position -> hash.getPartition(keys, position) == owner)
                    .mapToObj(position -> BIGINT.getLong(keys.getBlock(0), position))
                    .toList();
            assertThat(rows).containsExactlyElementsOf(expected);
        }
    }

    private static Page page(long... values)
    {
        return new Page(new LongArrayBlock(values.length, Optional.empty(), values));
    }

    private static LocalExchange exchange(TaskContext task, PartitioningHandle partitioning, int concurrency, long capacity)
    {
        boolean hash = partitioning.equals(FIXED_HASH_DISTRIBUTION);
        return new LocalExchange(
                new PartitionFunctionProvider(HASH_COMPILER, _ -> {
                    throw new AssertionError("Unexpected connector partitioning");
                }),
                task.getSession(),
                concurrency,
                partitioning,
                OptionalInt.empty(),
                hash ? ImmutableList.of(0) : ImmutableList.of(),
                hash ? ImmutableList.of(BIGINT) : ImmutableList.of(),
                DataSize.ofBytes(capacity),
                task.aggregateUserMemoryContext(),
                HASH_COMPILER,
                DataSize.of(32, MEGABYTE),
                () -> task.getMemoryReservation().toBytes());
    }
}
