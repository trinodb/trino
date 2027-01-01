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
package io.trino.execution.buffer;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.PipelinedOutputBuffers.BufferType;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.MaintenanceHeadroom.Ticket;
import io.trino.execution.v2.memory.V2TaskMemory;
import io.trino.execution.v2.spill.LocalSpillStorage;
import io.trino.memory.MemoryPool;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.MemoryReservationHandler;
import io.trino.plugin.base.metrics.DurationTiming;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spiller.SpillerStats;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.RepetitionInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.Random;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.io.MoreFiles.listFiles;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.buffer.BufferState.ABORTED;
import static io.trino.execution.buffer.BufferState.FAILED;
import static io.trino.execution.buffer.BufferState.FINISHED;
import static io.trino.execution.buffer.BufferState.FLUSHING;
import static io.trino.execution.buffer.BufferTestUtils.createPage;
import static io.trino.execution.buffer.BufferTestUtils.serializePage;
import static io.trino.execution.buffer.BufferTestUtils.sizeOfPages;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.OutputBufferInfo.BUFFER_FULL_TIME_METRIC_NAME;
import static io.trino.execution.buffer.OutputBufferInfo.MEMORY_READ_BYTES_METRIC_NAME;
import static io.trino.execution.buffer.OutputBufferInfo.SPILLED_BYTES_METRIC_NAME;
import static io.trino.execution.buffer.OutputBufferInfo.SPILLED_READ_BYTES_METRIC_NAME;
import static io.trino.execution.buffer.OutputBufferInfo.SPILLED_SEGMENTS_METRIC_NAME;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.BROADCAST;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.SPILL_AT_BUDGET;
import static io.trino.execution.v2.memory.ReclaimPriority.EVACUATION;
import static io.trino.execution.v2.memory.ReclaimPriority.ROUTINE;
import static io.trino.memory.context.AggregatedMemoryContext.newRootAggregatedMemoryContext;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Math.toIntExact;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(120)
final class TestSpillableMultiConsumerOutputBuffer
{
    private static final QueryId QUERY_ID = new QueryId("test_query");
    private static final TaskId TASK_ID = new TaskId(new StageId(QUERY_ID, 0), 0, 0);
    private static final TaskId PEER_TASK_ID = new TaskId(new StageId(QUERY_ID, 1), 0, 0);
    private static final long PAGE_BYTES = sizeOfPages(1).toBytes();
    private static final OutputBufferId FIRST = new OutputBufferId(0);
    private static final OutputBufferId SECOND = new OutputBufferId(1);

    private final TestingSpillSegmentStore store = new TestingSpillSegmentStore();
    private final TestingExecutor executor = new TestingExecutor();
    private final TestingMemory memory = new TestingMemory();
    private final AtomicInteger statusChanges = new AtomicInteger();

    @Test
    void testConsumersThatKeepUpNeverSpill()
    {
        SpillableMultiConsumerOutputBuffer buffer = createBuffer(PARTITIONED, 2, 2, sizeOfPages(4));
        List<TestingConsumer> consumers = createConsumers(buffer, 4);

        for (int i = 0; i < 20; i++) {
            for (int partition = 0; partition < 2; partition++) {
                Slice page = serializePage(createPage(i));
                buffer.enqueue(partition, ImmutableList.of(page));
                assertThat(buffer.isFull().isDone()).isTrue();
                for (TestingConsumer consumer : consumers.subList(partition * 2, partition * 2 + 2)) {
                    // There is one copy of the page.
                    assertThat(consumer.readDone()).singleElement().isSameAs(page);
                    consumer.acknowledge();
                }
            }
            assertThat(memory.reserved()).isZero();
        }
        finish(buffer, consumers);

        assertThat(store.writes()).isZero();
        assertMetrics(buffer, 80, 0, 0, 0);
    }

    /// The build side of a join reads everything before the probe side starts. This is more than the buffer
    /// may hold in memory, on a real disk and with many threads.
    @ParameterizedTest
    @EnumSource(value = BufferType.class, names = {"PARTITIONED", "BROADCAST"})
    void testStalledConsumer(BufferType type, @TempDir Path spillPath)
            throws Exception
    {
        int partitions = type == PARTITIONED ? 16 : 1;
        int pagesPerPartition = 3200 / partitions;
        DataSize limit = DataSize.of(32, MEGABYTE);
        AtomicLong spillBytes = new AtomicLong();
        Slice template = serializePage(new Page(new LongArrayBlock(8192, Optional.empty(), new Random(1).longs(8192).toArray())));
        assertThat(template.length()).isGreaterThan(64 * 1024);

        try (ExecutorService threads = newCachedThreadPool(daemonThreadsNamed("test-buffer-%s"));
                ForkJoinPool pool = new ForkJoinPool(8)) {
            SpillableMultiConsumerOutputBuffer buffer = createBuffer(
                    type,
                    partitions,
                    2,
                    limit,
                    pool,
                    new OutputBufferSpill(
                            localStorage(listeningDecorator(pool), spillPath),
                            spillBytes::addAndGet,
                            Optional::empty,
                            MaintenanceHeadroom.NONE,
                            DataSize.of(16, MEGABYTE),
                            limit));
            Consumer<Integer> readAll = bufferId -> {
                TestingConsumer consumer = new TestingConsumer(buffer, new OutputBufferId(bufferId));
                int partition = bufferId / 2;
                int pages = 0;
                while (!consumer.isComplete()) {
                    for (Slice page : consumer.accept(getFutureValue(consumer.get()))) {
                        assertThat(page).isEqualTo(numberedPage(template, partition, pages));
                        pages++;
                    }
                    consumer.acknowledge();
                }
                assertThat(pages).isEqualTo(pagesPerPartition);
                buffer.destroy(consumer.bufferId());
            };

            List<Future<?>> readers = new ArrayList<>();
            for (int partition = 0; partition < partitions; partition++) {
                int bufferId = partition * 2;
                readers.add(threads.submit(() -> readAll.accept(bufferId)));
            }
            for (int i = 0; i < pagesPerPartition; i++) {
                for (int partition = 0; partition < partitions; partition++) {
                    // This ends although nobody reads the second half of the buffers.
                    getFutureValue(buffer.isFull());
                    buffer.enqueue(partition, ImmutableList.of(numberedPage(template, partition, i)));
                }
            }
            if (type == BROADCAST) {
                // Another consumer shows up after all output was produced.
                buffer.setOutputBuffers(outputBuffers(BROADCAST, 1, 2).withNoMoreBufferIds());
            }
            buffer.setNoMorePages();
            for (Future<?> reader : readers) {
                reader.get(60, SECONDS);
            }
            assertThat(buffer.getState()).isEqualTo(FLUSHING);
            // A broadcast buffer keeps all pages until it knows all consumers, so it asks the scheduler for them once.
            assertThat(statusChanges.get()).isEqualTo(type == BROADCAST ? 1 : 0);
            // the pages in memory, those being written, and those read for the consumers
            assertThat(buffer.getPeakMemoryUsage()).isLessThan(4 * limit.toBytes());

            for (int partition = 0; partition < partitions; partition++) {
                readAll.accept(partition * 2 + 1);
            }
            assertThat(buffer.getState()).isEqualTo(FINISHED);
            assertThat(pool.awaitQuiescence(60, SECONDS)).isTrue();
        }
        assertThat(memory.reserved()).isZero();
        assertThat(spillBytes.get()).isZero();
        assertThat(listFiles(spillPath)).isEmpty();
    }

    @Test
    void testProducerWaitsOnlyForWritesAndTheMemoryPool()
    {
        store.holdWrites();
        // Four pages stay in memory, a segment has two, and four may be waiting to be written.
        SpillableMultiConsumerOutputBuffer buffer = createBuffer(PARTITIONED, 1, 2, sizeOfPages(4), 2, 4);
        List<Slice> pages = serializedPages(9);

        buffer.enqueue(0, pages.subList(0, 4));
        assertThat(store.writes()).isZero();
        buffer.enqueue(0, pages.subList(4, 6));
        assertThat(store.heldWrites()).isEqualTo(1);
        assertThat(buffer.isFull().isDone()).isTrue();
        assertThat(bufferFullTime(buffer)).isZero();
        assertThat(buffer.getStatus().overutilized()).isTrue();
        buffer.enqueue(0, pages.subList(6, 8));
        assertThat(store.heldWrites()).isEqualTo(2);
        ListenableFuture<Void> full = buffer.isFull();
        assertThat(full.isDone()).isFalse();
        assertThat(buffer.getUtilization()).isEqualTo(1.0);

        // Pages are in memory until their segment is written, and all reads are immediate.
        TestingConsumer consumer = new TestingConsumer(buffer, FIRST);
        assertThat(consumer.readDone()).isEqualTo(pages.subList(0, 8));
        assertThat(memory.reserved()).isEqualTo(8 * PAGE_BYTES);
        store.releaseWrite();
        executor.run();
        assertThat(full.isDone()).isTrue();
        Duration bufferFullTime = bufferFullTime(buffer);
        assertThat(bufferFullTime).isPositive();
        assertIndexOfSpilledPages(memory.reserved() - 6 * PAGE_BYTES, 2);
        store.releaseWrite();
        executor.run();
        // The producer does not wait for the consumers, so the task needs no fewer drivers because of them.
        assertThat(buffer.getUtilization()).isZero();
        assertThat(buffer.getStatus().overutilized()).isTrue();

        // When the memory pool is exhausted, everything is spilled, because nothing else would make room.
        memory.blockOn(SettableFuture.create());
        buffer.enqueue(0, pages.subList(8, 9));
        while (store.heldWrites() > 0) {
            store.releaseWrite();
            executor.run();
        }
        assertIndexOfSpilledPages(memory.reserved(), 9);
        assertMetrics(buffer, 8, 9, 0, 5);
        assertThat(bufferFullTime(buffer)).isEqualTo(bufferFullTime);

        // Each write frees some memory, also when the segment has a single small page. The producer waits for that.
        buffer.enqueue(0, pages.subList(0, 1));
        full = buffer.isFull();
        assertThat(full.isDone()).isFalse();
        store.releaseWrite();
        executor.run();
        assertThat(full.isDone()).isTrue();

        // The index of a segment goes with it.
        buffer.acknowledge(FIRST, 10);
        assertIndexOfSpilledPages(memory.reserved(), 10);
        buffer.acknowledge(SECOND, 10);
        assertThat(memory.reserved()).isZero();

        // Pages that arrive while one is written share a segment, instead of getting one each.
        SpillableMultiConsumerOutputBuffer largeBuffer = createBuffer(PARTITIONED, 1, 2, sizeOfPages(100), 10, 100);
        int writes = store.writes();
        SettableFuture<Void> memoryAvailable = SettableFuture.create();
        memory.blockOn(memoryAvailable);
        for (Slice page : pages.subList(0, 8)) {
            largeBuffer.enqueue(0, ImmutableList.of(page));
        }
        assertThat(store.writes() - writes).isEqualTo(1);
        // Little is being written, so the producer waits only for the memory pool.
        full = largeBuffer.isFull();
        assertThat(full.isDone()).isFalse();
        memoryAvailable.set(null);
        executor.run();
        assertThat(full.isDone()).isTrue();
        assertThat(store.heldWrites()).isEqualTo(1);
        while (store.heldWrites() > 0) {
            store.releaseWrite();
            executor.run();
        }
        assertThat(store.writes() - writes).isEqualTo(2);
        // The index of a segment with several pages is smaller than the half of them that it may take at most.
        assertThat(memory.reserved()).isPositive().isLessThan(8 * PAGE_BYTES / 2);
    }

    private static void assertIndexOfSpilledPages(long bytes, int spilledPages)
    {
        assertThat(bytes).isPositive().isLessThanOrEqualTo(spilledPages * PAGE_BYTES / 2);
    }

    /// A client gives up on a request after some time, and asks again for the same pages.
    @Test
    void testRetriedReads()
    {
        store.holdReads();
        SpillableMultiConsumerOutputBuffer buffer = createBuffer(PARTITIONED, 1, 2, sizeOfPages(2));
        List<Slice> pages = serializedPages(6);
        TestingConsumer consumer = new TestingConsumer(buffer, FIRST);
        // Nobody gets the pages for a request that is gone.
        consumer.get().cancel(true);
        buffer.enqueue(0, pages.subList(0, 2));
        assertThat(consumer.readDone()).isEqualTo(pages.subList(0, 2));
        assertMetrics(buffer, 2, 0, 0, 0);
        buffer.enqueue(0, pages.subList(2, 6));
        executor.run();
        assertThat(store.segments()).isEqualTo(4);

        // The first response was lost, and its pages are spilled now.
        ListenableFuture<BufferResult> first = consumer.get();
        assertThat(first.isDone()).isFalse();
        first.cancel(true);
        ListenableFuture<BufferResult> second = consumer.get();
        assertThat(second.isDone()).isFalse();
        assertThat(store.reads()).isEqualTo(1);
        store.releaseRead();
        executor.run();
        assertThat(consumer.accept(getDone(second))).isEqualTo(pages.subList(0, 1));

        // This read ends while there is no request.
        consumer.get().cancel(true);
        store.releaseRead();
        executor.run();
        assertThat(consumer.readDone()).isEqualTo(pages.subList(0, 1));
        assertThat(store.reads()).isEqualTo(2);

        // An old request, and one for pages that never were
        consumer.acknowledge();
        BufferResult old = getDone(buffer.get(FIRST, 0, sizeOfPages(10)));
        assertThat(old.serializedPages()).isEmpty();
        assertThat(old.nextToken()).isZero();
        assertThat(old.bufferComplete()).isFalse();
        assertThatThrownBy(() -> buffer.get(FIRST, pages.size() + 1, sizeOfPages(10)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid sequence id");
    }

    /// A stream asks for further pages before the client has acknowledged the last ones.
    @Test
    void testReadAhead()
    {
        store.holdReads();
        SpillableMultiConsumerOutputBuffer buffer = createBuffer(PARTITIONED, 1, 2, sizeOfPages(2));
        List<Slice> pages = serializedPages(5);
        long maxBytes = sizeOfPages(10).toBytes();
        buffer.enqueue(0, pages.subList(0, 4));
        executor.run();
        assertThat(store.segments()).isEqualTo(2);

        // Spilled pages, one segment after the other. The first acknowledgement arrives during the second read.
        ListenableFuture<BufferResult> read = buffer.readAhead(FIRST, 1, 0, maxBytes);
        store.releaseRead();
        executor.run();
        assertResult(read, 0, pages.subList(0, 1));
        read = buffer.readAhead(FIRST, 1, 1, maxBytes);
        buffer.acknowledge(FIRST, 1);
        assertThat(read.isDone()).isFalse();
        store.releaseRead();
        executor.run();
        assertResult(read, 1, pages.subList(1, 2));
        assertResult(buffer.readAhead(FIRST, 1, 2, maxBytes), 2, pages.subList(2, 4));
        assertResult(buffer.readAhead(FIRST, 1, 3, 1), 3, pages.subList(3, 4));

        // A new stream reads again what is not acknowledged, and replaces the old one, also while that waits.
        ListenableFuture<BufferResult> waiting = buffer.readAhead(FIRST, 1, 4, maxBytes);
        ListenableFuture<BufferResult> reread = buffer.readAhead(FIRST, 2, 1, maxBytes);
        assertThat(waiting.isCancelled()).isTrue();
        assertThat(buffer.readAhead(FIRST, 1, 4, maxBytes).isCancelled()).isTrue();
        assertThat(buffer.readAhead(FIRST, 3, 0, maxBytes).isCancelled()).isTrue();
        assertThatThrownBy(() -> buffer.readAhead(FIRST, 3, 5, maxBytes))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid sequence id 5, the next page is 4");
        assertThat(reread.isDone()).isFalse();
        // The stream goes on before the pages are read, so nobody needs them.
        waiting = buffer.readAhead(FIRST, 2, 4, maxBytes);
        assertResult(reread, 1, ImmutableList.of());
        store.releaseRead();
        executor.run();
        assertThat(waiting.isDone()).isFalse();
        buffer.enqueue(0, pages.subList(4, 5));
        assertResult(waiting, 4, pages.subList(4, 5));

        // The client can get pages from an old stream while a new one still waits for them.
        waiting = buffer.readAhead(FIRST, 2, 1, maxBytes);
        assertThat(waiting.isDone()).isFalse();
        buffer.acknowledge(FIRST, 2);
        assertThat(waiting.isCancelled()).isTrue();
        store.releaseRead();
        executor.run();

        // The stream ends with the output, although the last pages are not acknowledged.
        waiting = buffer.readAhead(FIRST, 2, 5, maxBytes);
        ListenableFuture<BufferResult> destroyed = buffer.readAhead(SECOND, 1, 5, maxBytes);
        buffer.destroy(SECOND);
        assertThat(getDone(destroyed).bufferComplete()).isTrue();
        assertThat(waiting.isDone()).isFalse();
        buffer.setNoMorePages();
        assertThat(getDone(waiting).bufferComplete()).isTrue();
        assertThat(buffer.getState()).isEqualTo(FLUSHING);
        buffer.destroy(FIRST);
        assertEnded(buffer, FINISHED);
    }

    @Test
    void testManyReadsOfSpilledPagesShareMemory()
    {
        store.holdReads();
        int consumerCount = 30;
        SpillableMultiConsumerOutputBuffer buffer = createBuffer(BROADCAST, 1, consumerCount, sizeOfPages(8), 4, 100);
        List<Slice> pages = serializedPages(12);
        buffer.enqueue(pages);
        buffer.setNoMorePages();
        executor.run();
        assertMetrics(buffer, 0, 4, 0, 1);
        long residentBytes = memory.reserved();

        List<TestingConsumer> consumers = createConsumers(buffer, consumerCount);
        List<ListenableFuture<BufferResult>> reads = consumers.stream()
                .map(TestingConsumer::get)
                .collect(toImmutableList());
        // One read takes more than half of the memory for reads, so the others wait.
        assertThat(store.heldReads()).isEqualTo(1);
        // Some consumers go away, so nobody takes the pages that are read for them.
        for (int i = 0; i < consumerCount; i += 3) {
            reads.get(i).cancel(true);
        }
        while (store.heldReads() > 0) {
            assertThat(memory.reserved()).isLessThanOrEqualTo(residentBytes + 8 * PAGE_BYTES);
            store.releaseRead();
            executor.run();
        }
        for (int i = 0; i < consumerCount; i++) {
            assertThat(reads.get(i).isDone()).isTrue();
            if (i % 3 != 0) {
                assertThat(getDone(reads.get(i)).serializedPages()).isEqualTo(pages.subList(0, 4));
            }
        }

        for (TestingConsumer consumer : consumers) {
            List<Slice> result = new ArrayList<>();
            while (!consumer.isComplete()) {
                ListenableFuture<BufferResult> read = consumer.get();
                while (!read.isDone()) {
                    store.releaseRead();
                    executor.run();
                }
                result.addAll(consumer.accept(getDone(read)));
                consumer.acknowledge();
            }
            assertThat(result).isEqualTo(pages);
            buffer.destroy(consumer.bufferId());
        }
        assertEnded(buffer, FINISHED);
    }

    @Test
    void testConsumersThatLeaveReleaseTheirPages()
    {
        SpillableMultiConsumerOutputBuffer buffer = createBuffer(PARTITIONED, 2, 2, sizeOfPages(4), 2, 100);
        List<TestingConsumer> consumers = createConsumers(buffer, 4);
        List<Slice> pages = serializedPages(8);
        for (Slice page : pages) {
            // one partition after the other
            buffer.enqueue(ImmutableList.of(page));
        }
        executor.run();
        assertThat(store.segments()).isEqualTo(2);

        // The second partition still needs its pages, which are in the same segments.
        buffer.destroy(consumers.get(0).bufferId());
        buffer.destroy(consumers.get(1).bufferId());
        assertThat(store.segments()).isEqualTo(2);
        buffer.destroy(consumers.get(2).bufferId());
        TestingConsumer last = consumers.get(3);
        for (int i = 0; i < 2; i++) {
            assertThat(store.segments()).isEqualTo(2 - i);
            ListenableFuture<BufferResult> read = last.get();
            executor.run();
            assertThat(last.accept(getDone(read))).containsExactly(pages.get(2 * i + 1));
            last.acknowledge();
        }
        assertThat(store.segments()).isZero();
        assertThat(last.readDone()).containsExactly(pages.get(5), pages.get(7));
        last.acknowledge();
        assertThat(memory.reserved()).isZero();

        // Output for a partition without consumers goes nowhere.
        buffer.enqueue(0, pages);
        assertThat(memory.reserved()).isZero();
        finish(buffer, ImmutableList.of(last));
    }

    @Test
    void testFailedWriteOfPagesThatNobodyNeeds()
    {
        store.holdWrites();
        SpillableMultiConsumerOutputBuffer buffer = createBuffer(PARTITIONED, 1, 2, sizeOfPages(2));
        List<TestingConsumer> consumers = createConsumers(buffer, 2);
        List<Slice> pages = serializedPages(4);
        buffer.enqueue(0, pages.subList(0, 3));
        assertThat(store.heldWrites()).isEqualTo(1);
        for (TestingConsumer consumer : consumers) {
            assertThat(consumer.readDone()).isEqualTo(pages.subList(0, 3));
            consumer.acknowledge();
        }
        assertThat(memory.reserved()).isEqualTo(PAGE_BYTES);
        store.failWrite(new RuntimeException("disk is broken"));
        executor.run();
        assertThat(memory.reserved()).isZero();

        buffer.enqueue(0, pages.subList(3, 4));
        for (TestingConsumer consumer : consumers) {
            assertThat(consumer.readDone()).isEqualTo(pages.subList(3, 4));
            consumer.acknowledge();
        }
        finish(buffer, consumers);
    }

    /// The budget asks the buffer for memory while a peer in the same query waits for it.
    @Test
    void testBudgetReclaimsMemory()
    {
        store.holdWrites();
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_ID, new MemoryPool(DataSize.of(1, MEGABYTE)), 12 * PAGE_BYTES, 12 * PAGE_BYTES, SPILL_AT_BUDGET);
        AtomicReference<DynamicQueryBudget> queryBudget = new AtomicReference<>();
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(8 * PAGE_BYTES);
        SpillableMultiConsumerOutputBuffer buffer = createBuffer(
                PARTITIONED,
                1,
                2,
                sizeOfPages(8),
                new V2TaskMemory(TASK_ID, budget).sharedAggregatedAdapter(),
                executor,
                new OutputBufferSpill(store, _ -> {}, () -> Optional.ofNullable(queryBudget.get()), headroom, sizeOfPages(2), sizeOfPages(100)));
        List<Slice> pages = serializedPages(8);
        buffer.enqueue(0, pages);
        // There are no drivers from now on.
        buffer.setNoMorePages();
        // Another task of the query can create the budget when the buffer already has all pages.
        queryBudget.set(budget);
        assertThat(getDone(buffer.get(SECOND, 0, sizeOfPages(1))).serializedPages()).isEqualTo(pages.subList(0, 1));
        assertThat(budget.reclaimableBytes()).isEqualTo(8 * PAGE_BYTES);

        ListenableFuture<Void> peer = budget.reserveOrWait(PEER_TASK_ID, "peer", 5 * PAGE_BYTES);
        executor.run();
        assertThat(peer.isDone()).isFalse();
        assertThat(store.heldWrites()).isEqualTo(1);
        // What is being written cannot be reclaimed, but the peer still waits for it.
        assertThat(budget.reclaimableBytes()).isEqualTo(6 * PAGE_BYTES);
        // This includes what the peer waits for.
        assertThat(budget.usedBytes()).isEqualTo(13 * PAGE_BYTES);
        store.releaseWrite();
        executor.run();
        assertThat(peer.isDone()).isTrue();
        getDone(peer);
        // The index of these small pages takes half of what the write has freed.
        assertThat(budget.usedBytes()).isEqualTo(12 * PAGE_BYTES);

        budget.setBudget(0, EVACUATION);
        executor.run();
        while (store.heldWrites() > 0) {
            assertThat(budget.usedBytes()).isLessThanOrEqualTo(12 * PAGE_BYTES);
            store.releaseWrite();
            executor.run();
        }
        assertThat(budget.usedBytes()).isEqualTo(9 * PAGE_BYTES);
        assertThat(budget.reclaimableBytes()).isZero();
        assertThat(budget.hasOutstandingReclaim()).isFalse();
        assertThat(headroom.availableBytes()).isEqualTo(headroom.maxBytes());

        budget.setBudget(12 * PAGE_BYTES, ROUTINE);
        TestingConsumer consumer = new TestingConsumer(buffer, FIRST);
        ListenableFuture<BufferResult> read = consumer.get();
        executor.run();
        assertThat(consumer.accept(getDone(read))).isEqualTo(pages.subList(0, 2));
    }

    @ParameterizedTest
    @EnumSource(value = BufferState.class, names = {"FINISHED", "ABORTED", "FAILED"})
    void testEndWithIoInFlight(BufferState end)
    {
        store.holdWrites();
        store.holdReads();
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_ID, new MemoryPool(DataSize.of(1, MEGABYTE)), 100 * PAGE_BYTES, 100 * PAGE_BYTES, SPILL_AT_BUDGET);
        // One write has a ticket, and another one waits for it.
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(3 * PAGE_BYTES);
        SpillableMultiConsumerOutputBuffer buffer = createBuffer(
                PARTITIONED,
                1,
                2,
                sizeOfPages(4),
                new V2TaskMemory(TASK_ID, budget).sharedAggregatedAdapter(),
                executor,
                new OutputBufferSpill(store, _ -> {}, () -> Optional.of(budget), headroom, sizeOfPages(2), sizeOfPages(4)));
        List<Slice> pages = serializedPages(10);
        buffer.enqueue(0, pages.subList(0, 6));
        store.releaseWrite();
        executor.run();
        ListenableFuture<BufferResult> read = buffer.get(FIRST, 0, sizeOfPages(10));
        buffer.enqueue(0, pages.subList(6, 10));
        ListenableFuture<Void> full = buffer.isFull();
        assertThat(full.isDone()).isFalse();
        assertThat(store.segments()).isEqualTo(1);
        assertThat(store.heldReads()).isEqualTo(1);
        assertThat(store.heldWrites()).isEqualTo(1);
        assertThat(headroom.availableBytes()).isZero();
        // The budget knows about the writes, so peers wait for them instead of failing.
        assertThat(budget.hasOutstandingReclaim()).isTrue();

        RuntimeException failure = new RuntimeException("disk is broken");
        switch (end) {
            case FINISHED -> buffer.destroy();
            case ABORTED -> buffer.abort();
            case FAILED -> store.failRead(failure);
            default -> throw new IllegalArgumentException();
        }
        executor.run();
        assertThat(budget.usedBytes()).isZero();
        assertThat(full.isDone()).isTrue();
        // A client that sees a result believes that this was all.
        assertThat(read.isDone()).isEqualTo(end == FINISHED);
        assertThat(buffer.get(SECOND, 0, sizeOfPages(10)).isDone()).isEqualTo(end == FINISHED);
        if (end == FAILED) {
            assertThat(buffer.getFailureCause()).contains(failure);
        }
        buffer.enqueue(0, pages);
        assertThat(budget.usedBytes()).isZero();
        int storedSegments = store.storedSegments();

        while (store.heldReads() > 0) {
            store.releaseRead();
            executor.run();
        }
        store.releaseWrite();
        executor.run();
        assertThat(store.heldWrites()).isZero();
        assertThat(budget.hasOutstandingReclaim()).isFalse();
        assertThat(budget.usedBytes()).isZero();
        assertThat(headroom.availableBytes()).isEqualTo(headroom.maxBytes());
        assertThat(store.segments()).isZero();
        // The held write had not started, so it wrote nothing.
        assertThat(store.storedSegments()).isEqualTo(storedSegments);
        assertThat(buffer.getState()).isEqualTo(end);
    }

    @Test
    void testEndWithQueuedHeadroomRequest()
    {
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_ID, new MemoryPool(DataSize.of(1, MEGABYTE)), 100 * PAGE_BYTES, 100 * PAGE_BYTES, SPILL_AT_BUDGET);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(4 * PAGE_BYTES);
        Ticket otherSpill = getDone(headroom.acquire(3 * PAGE_BYTES, 3 * PAGE_BYTES, ROUTINE));
        SpillableMultiConsumerOutputBuffer buffer = createBuffer(
                PARTITIONED,
                1,
                2,
                sizeOfPages(4),
                new V2TaskMemory(TASK_ID, budget).sharedAggregatedAdapter(),
                executor,
                new OutputBufferSpill(store, _ -> {}, () -> Optional.of(budget), headroom, sizeOfPages(2), sizeOfPages(100)));
        // Two writes wait for more than what is free, and a smaller request waits behind them.
        buffer.enqueue(0, serializedPages(8));
        ListenableFuture<Ticket> live = headroom.acquire(PAGE_BYTES, PAGE_BYTES, ROUTINE);
        assertThat(live.isDone()).isFalse();
        assertThat(budget.hasOutstandingReclaim()).isTrue();

        // Nothing that the buffer leaves behind waits for the other spill.
        buffer.abort();
        executor.run();
        assertThat(live.isDone()).isTrue();
        assertThat(budget.hasOutstandingReclaim()).isFalse();
        assertThat(store.writes()).isZero();

        getDone(live).close();
        otherSpill.close();
        assertThat(headroom.availableBytes()).isEqualTo(headroom.maxBytes());
    }

    /// A task that fails or is canceled can close its memory accounting before it ends the buffer.
    @Test
    void testEndAfterTaskMemory()
    {
        store.holdWrites();
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_ID, new MemoryPool(DataSize.of(1, MEGABYTE)), 100 * PAGE_BYTES, 100 * PAGE_BYTES, SPILL_AT_BUDGET);
        V2TaskMemory taskMemory = new V2TaskMemory(TASK_ID, budget);
        SpillableMultiConsumerOutputBuffer buffer = createBuffer(
                PARTITIONED,
                1,
                2,
                sizeOfPages(4),
                taskMemory.sharedAggregatedAdapter(),
                executor,
                new OutputBufferSpill(store, _ -> {}, () -> Optional.of(budget), MaintenanceHeadroom.NONE, sizeOfPages(2), sizeOfPages(4)));
        buffer.enqueue(0, serializedPages(6));
        executor.run();
        // The buffer handles the end of the write and the request of the budget after its own end.
        store.releaseWrite();
        budget.setBudget(0, EVACUATION);
        taskMemory.close();
        buffer.destroy();
        assertThat(buffer.getState()).isEqualTo(FINISHED);
        // This handles only the end of the write.
        executor.runNext();
        // The budget waits for no answer to its request, because the buffer is no longer registered.
        assertThat(budget.hasOutstandingReclaim()).isFalse();
        executor.run();
        assertThat(store.segments()).isZero();
    }

    @Test
    void testPublishFailsWhenBufferEnds()
    {
        store.holdWrites();
        SpillableMultiConsumerOutputBuffer buffer = createBuffer(PARTITIONED, 1, 2, sizeOfPages(2));
        buffer.enqueue(0, serializedPages(1));
        buffer.setNoMorePages();
        ListenableFuture<?> published = buffer.publishSegments();
        assertThat(store.heldWrites()).isEqualTo(1);
        buffer.destroy();
        store.releaseWrite();
        executor.run();
        assertThatThrownBy(() -> getDone(published))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Output buffer is FINISHED");
        assertEnded(buffer, FINISHED);
    }

    /// Everything at once, with little memory and a real disk. Every consumer gets
    /// all pages in order, unless the buffer or the consumer ends early, nobody gets
    /// stuck, and nothing is left. A failure names the seed.
    @RepeatedTest(20)
    void testConcurrentUse(RepetitionInfo repetition, @TempDir Path spillPath)
            throws Exception
    {
        long seed = repetition.getCurrentRepetition();
        Random random = new Random(seed);
        BufferType type = seed % 3 == 0 ? BROADCAST : PARTITIONED;
        int partitions = type == PARTITIONED ? random.nextInt(4) + 1 : 1;
        int consumersPerPartition = random.nextInt(3) + 2;
        int pagesPerProducer = 1500;
        int producers = 2;
        long limit = DataSize.of(64, KILOBYTE).toBytes();
        AtomicLong spillBytes = new AtomicLong();
        DynamicQueryBudget budget = new DynamicQueryBudget(QUERY_ID, new MemoryPool(DataSize.of(64, MEGABYTE)), 4 * limit, 16 * limit, SPILL_AT_BUDGET);
        MaintenanceHeadroom headroom = random.nextBoolean() ? MaintenanceHeadroom.NONE : new MaintenanceHeadroom(limit);

        try (ForkJoinPool pool = new ForkJoinPool(8);
                ExecutorService threads = newCachedThreadPool(daemonThreadsNamed("test-buffer-%s"))) {
            SpillableMultiConsumerOutputBuffer buffer = createBuffer(
                    type,
                    partitions,
                    consumersPerPartition,
                    DataSize.ofBytes(limit),
                    new V2TaskMemory(TASK_ID, budget).sharedAggregatedAdapter(),
                    pool,
                    new OutputBufferSpill(
                            localStorage(listeningDecorator(pool), spillPath),
                            spillBytes::addAndGet,
                            () -> Optional.of(budget),
                            headroom,
                            DataSize.ofBytes(limit >> random.nextInt(4)),
                            DataSize.ofBytes(limit << random.nextInt(3))));
            if (type == BROADCAST) {
                buffer.setOutputBuffers(outputBuffers(BROADCAST, 1, 1));
            }

            // Each guards the order of the pages in one partition.
            List<AtomicInteger> pagesInPartition = IntStream.range(0, partitions)
                    .mapToObj(_ -> new AtomicInteger())
                    .collect(toImmutableList());
            AtomicInteger runningProducers = new AtomicInteger(producers);
            AtomicBoolean done = new AtomicBoolean();
            BufferState end = random.nextInt(4) == 3 ? ABORTED : FINISHED;
            // Some buffers end while everything is under way.
            int allConsumersAfterPages = pagesPerProducer / 2;
            int endAfterPages = end == ABORTED || random.nextInt(4) == 0 ? random.nextInt(pagesPerProducer) : Integer.MAX_VALUE;

            List<Future<?>> futures = new ArrayList<>();
            for (int producer = 0; producer < producers; producer++) {
                Random producerRandom = new Random(random.nextLong());
                boolean first = producer == 0;
                futures.add(threads.submit(() -> {
                    for (int i = 0; i < pagesPerProducer; i++) {
                        waitFor(buffer.isFull());
                        int partition = producerRandom.nextInt(partitions);
                        AtomicInteger pages = pagesInPartition.get(partition);
                        synchronized (pages) {
                            buffer.enqueue(partition, ImmutableList.of(randomPage(partition, pages.get())));
                            pages.incrementAndGet();
                        }
                        if (first && i == endAfterPages) {
                            if (end == ABORTED) {
                                buffer.abort();
                            }
                            else {
                                buffer.destroy();
                            }
                        }
                        if (first && i == allConsumersAfterPages) {
                            buffer.setOutputBuffers(outputBuffers(type, partitions, consumersPerPartition).withNoMoreBufferIds());
                        }
                    }
                    if (runningProducers.decrementAndGet() == 0) {
                        buffer.setNoMorePages();
                    }
                    return null;
                }));
            }

            List<Future<?>> readers = new ArrayList<>();
            for (int bufferId = 0; bufferId < partitions * consumersPerPartition; bufferId++) {
                TestingConsumer consumer = new TestingConsumer(buffer, new OutputBufferId(bufferId));
                int partition = bufferId / consumersPerPartition;
                Random consumerRandom = new Random(random.nextLong());
                boolean readsAhead = random.nextInt(3) == 0;
                int leaveAfterPages = random.nextInt(6) == 0 ? random.nextInt(pagesPerProducer) : Integer.MAX_VALUE;
                readers.add(threads.submit(() -> {
                    while (!consumer.isComplete() && consumer.token() < leaveAfterPages && !buffer.getState().isTerminal()) {
                        DataSize maxSize = DataSize.ofBytes(consumerRandom.nextInt(20_000) + 1);
                        ListenableFuture<BufferResult> read = readsAhead ? consumer.readAhead(maxSize) : consumer.get(maxSize);
                        if (consumerRandom.nextInt(4) == 0 && read.cancel(true)) {
                            continue;
                        }
                        List<Slice> pages;
                        try {
                            // A client also gives up on a request that takes too long.
                            pages = consumer.accept(read.get(20, MILLISECONDS));
                        }
                        catch (TimeoutException _) {
                            read.cancel(true);
                            continue;
                        }
                        assertThat(!pages.isEmpty() || consumer.isComplete() || buffer.getState().isTerminal()).isTrue();
                        for (int i = 0; i < pages.size(); i++) {
                            assertThat(pages.get(i)).isEqualTo(randomPage(partition, toIntExact(consumer.token()) + i));
                        }
                        if (readsAhead) {
                            consumer.advance();
                        }
                        if (consumerRandom.nextInt(8) != 0) {
                            consumer.acknowledge();
                        }
                    }
                    if (consumer.isComplete() && !buffer.getState().isTerminal()) {
                        assertThat(consumer.token()).isEqualTo(pagesInPartition.get(partition).get());
                    }
                    if (end != ABORTED) {
                        buffer.destroy(consumer.bufferId());
                    }
                    return null;
                }));
            }
            Random budgetRandom = new Random(random.nextLong());
            Future<?> budgetChanges = threads.submit(() -> {
                while (!done.get()) {
                    budget.setBudget(budgetRandom.nextInt(4) * limit, budgetRandom.nextBoolean() ? ROUTINE : EVACUATION);
                    buffer.getInfo();
                    pool.submit(() -> {}).join();
                }
                budget.setBudget(4 * limit, ROUTINE);
            });

            try {
                for (Future<?> future : Iterables.concat(futures, readers)) {
                    future.get(60, SECONDS);
                }
            }
            catch (TimeoutException | ExecutionException e) {
                buffer.abort();
                throw new AssertionError("Seed %s with %s: %s".formatted(seed, type, buffer.getInfo()), e);
            }
            finally {
                done.set(true);
            }
            budgetChanges.get(60, SECONDS);

            // The storage starts each write on a thread of its own, and the buffer finishes it in the pool
            assertEventually(() -> assertThat(budget.hasOutstandingReclaim()).isFalse());
            assertThat(pool.awaitQuiescence(60, SECONDS)).isTrue();
            assertThat(buffer.getState()).isEqualTo(end);
            if (type == BROADCAST && endAfterPages > allConsumersAfterPages) {
                // The buffer keeps all pages until it knows all consumers, and those are far more than its limit.
                assertThat(((LongCount) buffer.getInfo().metrics().orElseThrow().getMetrics().get(SPILLED_SEGMENTS_METRIC_NAME)).getTotal()).isPositive();
            }
        }
        assertThat(budget.usedBytes()).isZero();
        assertThat(budget.hasOutstandingReclaim()).isFalse();
        assertThat(headroom.availableBytes()).isEqualTo(headroom.maxBytes());
        assertThat(spillBytes.get()).isZero();
        assertThat(listFiles(spillPath)).isEmpty();
    }

    private static void waitFor(ListenableFuture<Void> future)
            throws Exception
    {
        future.get(60, SECONDS);
    }

    private SpillableMultiConsumerOutputBuffer createBuffer(BufferType type, int partitions, int consumersPerPartition, DataSize limit)
    {
        return createBuffer(type, partitions, consumersPerPartition, limit, 1, 100);
    }

    private SpillableMultiConsumerOutputBuffer createBuffer(BufferType type, int partitions, int consumersPerPartition, DataSize limit, int segmentPages, int inFlightPages)
    {
        SpillableMultiConsumerOutputBuffer buffer = createBuffer(
                type,
                partitions,
                consumersPerPartition,
                limit,
                executor,
                new OutputBufferSpill(store, _ -> {}, Optional::empty, MaintenanceHeadroom.NONE, sizeOfPages(segmentPages), sizeOfPages(inFlightPages)));
        buffer.setOutputBuffers(outputBuffers(type, partitions, consumersPerPartition).withNoMoreBufferIds());
        return buffer;
    }

    private SpillableMultiConsumerOutputBuffer createBuffer(BufferType type, int partitions, int consumersPerPartition, DataSize limit, Executor executor, OutputBufferSpill spill)
    {
        return createBuffer(type, partitions, consumersPerPartition, limit, memory.context(), executor, spill);
    }

    private SpillableMultiConsumerOutputBuffer createBuffer(
            BufferType type,
            int partitions,
            int consumersPerPartition,
            DataSize limit,
            AggregatedMemoryContext memoryContext,
            Executor executor,
            OutputBufferSpill spill)
    {
        return new SpillableMultiConsumerOutputBuffer(
                TASK_ID,
                1,
                new OutputBufferStateMachine(TASK_ID, executor),
                outputBuffers(type, partitions, consumersPerPartition).withNoMoreBufferIds(),
                limit,
                Lazy.from(() -> memoryContext.newLocalMemoryContext("test")),
                executor,
                statusChanges::incrementAndGet,
                spill);
    }

    private static PipelinedOutputBuffers outputBuffers(BufferType type, int partitions, int consumersPerPartition)
    {
        ImmutableMap.Builder<OutputBufferId, Integer> buffers = ImmutableMap.builder();
        for (int bufferId = 0; bufferId < partitions * consumersPerPartition; bufferId++) {
            buffers.put(new OutputBufferId(bufferId), bufferId / consumersPerPartition);
        }
        return PipelinedOutputBuffers.createInitial(type).withBuffers(buffers.buildOrThrow());
    }

    private static LocalSpillStorage localStorage(ListeningExecutorService executor, Path spillPath)
    {
        return new LocalSpillStorage(executor, TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, NONE, true);
    }

    private static List<TestingConsumer> createConsumers(OutputBuffer buffer, int count)
    {
        return IntStream.range(0, count)
                .mapToObj(bufferId -> new TestingConsumer(buffer, new OutputBufferId(bufferId)))
                .collect(toImmutableList());
    }

    private static List<Slice> serializedPages(int count)
    {
        return IntStream.range(0, count)
                .mapToObj(i -> serializePage(createPage(i)))
                .collect(toImmutableList());
    }

    /// The end of a page is values, so this keeps it valid.
    private static Slice numberedPage(Slice template, int partition, int sequence)
    {
        Slice page = template.copy();
        page.setInt(page.length() - Integer.BYTES, partition);
        page.setInt(page.length() - 2 * Integer.BYTES, sequence);
        return page;
    }

    /// Up to about 4 kB, depending on the partition and sequence
    private static Slice randomPage(int partition, int sequence)
    {
        Random random = new Random(partition * 1_000_003L + sequence);
        long[] values = random.longs(random.nextInt(500) + 1).toArray();
        return serializePage(new Page(new LongArrayBlock(values.length, Optional.empty(), values)));
    }

    /// The consumers have read everything, and learn that there is nothing more.
    private void finish(SpillableMultiConsumerOutputBuffer buffer, List<TestingConsumer> consumers)
    {
        buffer.setNoMorePages();
        for (TestingConsumer consumer : consumers) {
            assertThat(consumer.readDone()).isEmpty();
            assertThat(consumer.isComplete()).isTrue();
            assertThat(buffer.getState()).isEqualTo(FLUSHING);
            buffer.destroy(consumer.bufferId());
        }
        assertEnded(buffer, FINISHED);
    }

    private void assertEnded(SpillableMultiConsumerOutputBuffer buffer, BufferState state)
    {
        executor.run();
        assertThat(buffer.getState()).isEqualTo(state);
        assertThat(memory.reserved()).isZero();
        assertThat(store.segments()).isZero();
    }

    private static void assertResult(ListenableFuture<BufferResult> read, long token, List<Slice> pages)
    {
        assertThat(read.isDone()).isTrue();
        assertThat(getDone(read)).isEqualTo(new BufferResult(1, token, token + pages.size(), false, pages));
    }

    private static void assertMetrics(OutputBuffer buffer, long memoryReadPages, long spilledPages, long spilledReadPages, long spilledSegments)
    {
        assertThat(buffer.getSummarizedInfo()).isEqualTo(buffer.getInfo().summarize());
        assertThat(buffer.getInfo().metrics().orElseThrow().getMetrics())
                .containsEntry(MEMORY_READ_BYTES_METRIC_NAME, new LongCount(memoryReadPages * PAGE_BYTES))
                .containsEntry(SPILLED_BYTES_METRIC_NAME, new LongCount(spilledPages * PAGE_BYTES))
                .containsEntry(SPILLED_READ_BYTES_METRIC_NAME, new LongCount(spilledReadPages * PAGE_BYTES))
                .containsEntry(SPILLED_SEGMENTS_METRIC_NAME, new LongCount(spilledSegments));
    }

    private static Duration bufferFullTime(OutputBuffer buffer)
    {
        return ((DurationTiming) buffer.getInfo().metrics().orElseThrow().getMetrics().get(BUFFER_FULL_TIME_METRIC_NAME)).getDuration();
    }

    /// A client of the buffer, which asks for the pages after those it has acknowledged.
    private static final class TestingConsumer
    {
        private final OutputBuffer buffer;
        private final OutputBufferId bufferId;
        private long token;
        private BufferResult lastResult;

        private TestingConsumer(OutputBuffer buffer, OutputBufferId bufferId)
        {
            this.buffer = buffer;
            this.bufferId = bufferId;
        }

        OutputBufferId bufferId()
        {
            return bufferId;
        }

        long token()
        {
            return token;
        }

        ListenableFuture<BufferResult> get()
        {
            return get(DataSize.of(16, MEGABYTE));
        }

        ListenableFuture<BufferResult> get(DataSize maxSize)
        {
            return buffer.get(bufferId, token, maxSize);
        }

        ListenableFuture<BufferResult> readAhead(DataSize maxSize)
        {
            return buffer.readAhead(bufferId, 0, token, maxSize.toBytes());
        }

        List<Slice> accept(BufferResult result)
        {
            assertThat(result.token()).isEqualTo(token);
            lastResult = result;
            return result.serializedPages();
        }

        /// Read pages that the buffer has in memory.
        List<Slice> readDone()
        {
            ListenableFuture<BufferResult> read = get();
            assertThat(read.isDone()).isTrue();
            return accept(getDone(read));
        }

        /// Read on after the pages of the last result, without releasing them.
        void advance()
        {
            token = lastResult.nextToken();
        }

        /// Release the pages of the last result. The next request asks for those after them.
        void acknowledge()
        {
            advance();
            buffer.acknowledge(bufferId, token);
        }

        boolean isComplete()
        {
            return lastResult != null && lastResult.bufferComplete();
        }
    }

    /// Runs tasks only when told, so that nothing happens while the memory accounting holds its locks.
    private static final class TestingExecutor
            implements Executor
    {
        private final Queue<Runnable> tasks = new ConcurrentLinkedQueue<>();

        @Override
        public void execute(Runnable task)
        {
            tasks.add(task);
        }

        void run()
        {
            while (!tasks.isEmpty()) {
                runNext();
            }
        }

        void runNext()
        {
            tasks.remove().run();
        }
    }

    private static final class TestingMemory
            implements MemoryReservationHandler
    {
        private final AtomicLong reserved = new AtomicLong();
        private final AggregatedMemoryContext context = newRootAggregatedMemoryContext(this, 0);
        private volatile ListenableFuture<Void> blocked = immediateVoidFuture();

        AggregatedMemoryContext context()
        {
            return context;
        }

        long reserved()
        {
            return reserved.get();
        }

        void blockOn(ListenableFuture<Void> blocked)
        {
            this.blocked = blocked;
        }

        @Override
        public ListenableFuture<Void> reserveMemory(String allocationTag, long delta)
        {
            assertThat(reserved.addAndGet(delta)).isNotNegative();
            // As in QueryContext, releasing memory never blocks, also while the pool is exhausted.
            return delta < 0 ? immediateVoidFuture() : blocked;
        }

        @Override
        public boolean tryReserveMemory(String allocationTag, long delta)
        {
            throw new UnsupportedOperationException();
        }
    }
}
