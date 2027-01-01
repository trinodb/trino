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
package io.trino.execution.v2.spill;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.testing.TestingTicker;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.disk.LocalDiskSpaceManager;
import io.trino.disk.TestingDiskDevice;
import io.trino.disk.TestingReclaimableDiskCache;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.buffer.CompressionCodec;
import io.trino.execution.buffer.PageDeserializer;
import io.trino.execution.buffer.PageSerializer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.ExecutionContext;
import io.trino.execution.v2.TestingExchangeDriver;
import io.trino.execution.v2.V2DriverHarness;
import io.trino.execution.v2.spill.SpillSegmentStore.SpilledSegment;
import io.trino.memory.MemoryPool;
import io.trino.memory.QueryContext;
import io.trino.operator.DriverContext;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.TaskContext;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.block.Block;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.spiller.SpillerStats;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.LongStream;

import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.io.MoreFiles.listFiles;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createRandomBlockForType;
import static io.trino.block.BlockAssertions.createRandomDictionaryBlock;
import static io.trino.block.BlockAssertions.createRandomRleBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.CompressionCodec.ZSTD;
import static io.trino.execution.buffer.PagesSerdeFactory.SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES;
import static io.trino.execution.buffer.PagesSerdes.createSpillingPagesSerdeFactory;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.source;
import static io.trino.execution.v2.V2DriverHarness.syncControl;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.FAIL_AT_BUDGET;
import static io.trino.execution.v2.spill.AbstractTestTieredSpill.assertSegmentPages;
import static io.trino.execution.v2.spill.AbstractTestTieredSpill.fileBytes;
import static io.trino.execution.v2.spill.AbstractTestTieredSpill.readSegment;
import static io.trino.execution.v2.spill.AbstractTestTieredSpill.segmentPages;
import static io.trino.execution.v2.spill.AbstractTestTieredSpill.spillContext;
import static io.trino.execution.v2.spill.AbstractTestTieredSpill.writeSegment;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.PageAssertions.assertPagesEqual;
import static io.trino.spi.StandardErrorCode.CORRUPT_PAGE;
import static io.trino.spi.StandardErrorCode.EXCEEDED_SPILL_LIMIT;
import static io.trino.spi.StandardErrorCode.SERVER_SHUTTING_DOWN;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.util.Ciphers.createRandomAesEncryptionKey;
import static java.lang.Math.max;
import static java.util.Arrays.fill;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
final class TestLocalSpillStorage
{
    private static final QueryId QUERY_ID = new QueryId("test_query");
    private static final Type LONG_DECIMAL = DecimalType.createDecimalType(38, 10);
    private static final Type ARRAY = new ArrayType(BIGINT);
    private static final Type MAP = new MapType(VARCHAR, BIGINT, new TypeOperators());
    private static final Type ROW = RowType.anonymousRow(BIGINT, VARCHAR);
    // The last two channels are a dictionary and a run-length encoding.
    static final List<Type> TYPES = ImmutableList.of(BIGINT, VARCHAR, LONG_DECIMAL, ARRAY, MAP, ROW, VARCHAR, BIGINT);
    // Two of the smallest buffers, so serialized pages span several buffers.
    private static final long SMALL_BUFFERS = 2L * LocalSpillStorage.MIN_BUFFER_BYTES;

    @TempDir
    private Path spillPath;

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-spill-storage-%s"));
    private final SpillerStats spillerStats = new SpillerStats();
    private SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));

    @AfterEach
    void tearDown()
    {
        executor.shutdownNow();
    }

    @ParameterizedTest
    @CsvSource({"NONE, false", "LZ4, true"})
    void testRoundTrip(CompressionCodec codec, boolean encryption)
            throws Exception
    {
        LocalSpillStorage storage = storage(newDirectExecutorService(), codec, encryption);
        ExecutionContext context = context(task(QUERY_ID, DataSize.of(1, GIGABYTE)));
        List<Page> expected = new ArrayList<>();
        SpillRunHandle run;
        long maxFrameBytes = 0;
        try (SpillRunWriter writer = storage.createRun(TYPES, SMALL_BUFFERS, context)) {
            for (int positions : new int[] {1000, 10, 500}) {
                long[] keys = LongStream.range(0, positions).toArray();
                Page page = typesPage(keys);
                expected.add(withKeys(page, keys.clone()));
                long offset = writer.writtenDiskBytes();
                writer.append(page);
                maxFrameBytes = max(maxFrameBytes, writer.writtenDiskBytes() - offset);
                // The writer keeps no page, so the caller may reuse its storage.
                fill(keys, -1);
            }
            run = writer.seal();
        }
        assertThat(run.rowCount()).isEqualTo(1510);
        assertThat(run.maxFrameBytes()).isEqualTo(maxFrameBytes);
        assertThat(spillerStats.getTotalSpilledBytes()).isEqualTo(run.diskBytes());
        assertThat(spillSpace.getCurrentBytes()).isEqualTo(run.diskBytes());

        // Reading again needs the run's key, which stays until the run is deleted.
        assertPagesEqual(TYPES, readAll(storage, run, SMALL_BUFFERS, context), expected);
        assertPagesEqual(TYPES, readAll(storage, run, DataSize.of(1, GIGABYTE).toBytes(), context), expected);

        storage.deleteRun(run);
        storage.deleteRun(run);
        assertNoSpill();
    }

    @ParameterizedTest
    @CsvSource({"NONE, false", "LZ4, true"})
    void testRangeReads(CompressionCodec codec, boolean encryption)
            throws Exception
    {
        LocalSpillStorage storage = storage(newDirectExecutorService(), codec, encryption);
        ExecutionContext context = context(task(QUERY_ID, DataSize.of(1, GIGABYTE)));
        List<List<Page>> segmentPages = ImmutableList.of(
                ImmutableList.of(typesPage(LongStream.range(0, 400).toArray()), typesPage(LongStream.range(400, 650).toArray())),
                ImmutableList.of(),
                ImmutableList.of(typesPage(LongStream.range(650, 900).toArray())),
                ImmutableList.of(typesPage(LongStream.range(900, 1200).toArray()), typesPage(LongStream.range(1200, 1500).toArray())));

        long[] offsets = new long[segmentPages.size() + 1];
        SpillRunHandle run;
        try (SpillRunWriter writer = storage.createRun(TYPES, SMALL_BUFFERS, context)) {
            assertThat(writer.writtenDiskBytes()).isZero();
            for (int segment = 0; segment < segmentPages.size(); segment++) {
                offsets[segment] = writer.writtenDiskBytes();
                for (Page page : segmentPages.get(segment)) {
                    writer.append(page);
                }
            }
            offsets[segmentPages.size()] = writer.writtenDiskBytes();
            run = writer.seal();
        }
        assertThat(offsets[segmentPages.size()]).isEqualTo(run.diskBytes());
        assertThat(offsets[1]).isEqualTo(offsets[2]);

        for (int segment = 0; segment < segmentPages.size(); segment++) {
            long start = offsets[segment];
            long length = offsets[segment + 1] - start;
            assertPagesEqual(TYPES, readRange(storage, run, start, length, SMALL_BUFFERS, context), segmentPages.get(segment));
        }

        // Contiguous multi-segment range spanning an empty segment
        List<Page> firstThree = ImmutableList.<Page>builder()
                .addAll(segmentPages.get(0))
                .addAll(segmentPages.get(1))
                .addAll(segmentPages.get(2))
                .build();
        assertPagesEqual(TYPES, readRange(storage, run, offsets[0], offsets[3] - offsets[0], SMALL_BUFFERS, context), firstThree);
        assertPagesEqual(TYPES, readRange(storage, run, offsets[0], offsets[3] - offsets[0], DataSize.of(1, GIGABYTE).toBytes(), context), firstThree);

        // Empty range reader enforces closed state and reports 0 disk bytes read
        SpillRunReader emptyReader = storage.openRunRange(run, TYPES, offsets[1], 0, SMALL_BUFFERS, context);
        assertThat(emptyReader.nextPage()).isNull();
        emptyReader.close();
        assertThat(emptyReader.readDiskBytes()).isZero();
        assertThatThrownBy(emptyReader::nextPage)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Spill run reader is closed");

        // Early close on a multi-page range still accounts for disk bytes read
        long firstThreeLength = offsets[3] - offsets[0];
        SpillRunReader partialReader = storage.openRunRange(run, TYPES, offsets[0], firstThreeLength, SMALL_BUFFERS, context);
        try {
            assertThat(partialReader.nextPage()).isNotNull();
        }
        finally {
            partialReader.close();
        }
        assertThat(partialReader.readDiskBytes()).isPositive().isLessThanOrEqualTo(firstThreeLength);

        // Out-of-bounds ranges rejected, including long overflow
        assertThatThrownBy(() -> storage.openRunRange(run, TYPES, -1, 1, SMALL_BUFFERS, context))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> storage.openRunRange(run, TYPES, 0, -1, SMALL_BUFFERS, context))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> storage.openRunRange(run, TYPES, run.diskBytes(), 1, SMALL_BUFFERS, context))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> storage.openRunRange(run, TYPES, 1, Long.MAX_VALUE, SMALL_BUFFERS, context))
                .isInstanceOf(IllegalArgumentException.class);

        storage.deleteRun(run);
        assertNoSpill();
    }

    @Test
    void testCancelDuringRangeRead()
            throws Exception
    {
        AtomicBoolean holdIo = new AtomicBoolean();
        CountDownLatch readStarted = new CountDownLatch(1);
        CountDownLatch readReleased = new CountDownLatch(1);
        ExecutorService gatedIo = new ThreadPoolExecutor(1, 1, 0, SECONDS, new LinkedBlockingQueue<>(), daemonThreadsNamed("test-gated-range-io-%s"))
        {
            @Override
            public void execute(Runnable command)
            {
                if (!holdIo.get()) {
                    command.run();
                    return;
                }
                super.execute(() -> {
                    readStarted.countDown();
                    awaitUninterruptibly(readReleased);
                    command.run();
                });
            }
        };
        try (FairScheduler scheduler = FairScheduler.newInstance(1)) {
            LocalSpillStorage storage = storage(listeningDecorator(gatedIo), CompressionCodec.LZ4, true);
            TaskContext task = task(QUERY_ID, DataSize.of(1, GIGABYTE));
            ExecutionContext writeContext = context(task);
            long seg2Start;
            long seg2End;
            SpillRunHandle run;
            try (SpillRunWriter writer = storage.createRun(TYPES, SMALL_BUFFERS, writeContext)) {
                writer.append(typesPage(LongStream.range(0, 500).toArray()));
                seg2Start = writer.writtenDiskBytes();
                writer.append(typesPage(LongStream.range(500, 1200).toArray()));
                seg2End = writer.writtenDiskBytes();
                run = writer.seal();
            }

            holdIo.set(true);
            DriverContext driver = task.addPipelineContext(1, true, true, false).addDriverContext();
            SettableFuture<Thread> closing = SettableFuture.create();
            AtomicBoolean closed = new AtomicBoolean();
            TestingExchangeDriver running = TestingExchangeDriver.submit(
                    scheduler,
                    driver,
                    source(context -> _ -> {
                        SpillRunReader reader = storage.openRunRange(run, TYPES, seg2Start, seg2End - seg2Start, SMALL_BUFFERS, context);
                        try {
                            while (reader.nextPage() != null) {
                                context.checkpoint();
                            }
                        }
                        finally {
                            closing.set(Thread.currentThread());
                            reader.close();
                            closed.set(true);
                        }
                    }),
                    sink(1, _ -> _ -> true),
                    () -> {});

            assertThat(readStarted.await(10, SECONDS)).isTrue();
            running.assertBlocked(MEMORY);
            running.owner().get(10, SECONDS).cancel();
            // Closing waits for the read in flight, which still fills the buffer.
            assertWaiting(closing.get(10, SECONDS), closed);
            readReleased.countDown();
            assertThatThrownBy(() -> running.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);

            storage.deleteRun(run);
            assertNoSpill();
        }
        finally {
            readReleased.countDown();
            gatedIo.shutdownNow();
        }
    }

    @Test
    void testCancelDuringWrite()
            throws Exception
    {
        CountDownLatch writeStarted = new CountDownLatch(1);
        CountDownLatch writeReleased = new CountDownLatch(1);
        // Hold every write before it runs, so the first one is in flight when the driver is canceled.
        ExecutorService gatedIo = new ThreadPoolExecutor(1, 1, 0, SECONDS, new LinkedBlockingQueue<>(), daemonThreadsNamed("test-gated-io-%s"))
        {
            @Override
            protected void beforeExecute(Thread thread, Runnable task)
            {
                writeStarted.countDown();
                awaitUninterruptibly(writeReleased);
            }
        };
        try (FairScheduler scheduler = FairScheduler.newInstance(1)) {
            LocalSpillStorage storage = storage(listeningDecorator(gatedIo), NONE, false);
            Page page = typesPage(new long[1000]);
            DriverContext driver = task(QUERY_ID, DataSize.of(1, GIGABYTE)).addPipelineContext(0, true, true, false).addDriverContext();
            SettableFuture<Thread> closing = SettableFuture.create();
            AtomicBoolean closed = new AtomicBoolean();
            TestingExchangeDriver running = TestingExchangeDriver.submit(
                    scheduler,
                    driver,
                    source(context -> _ -> {
                        SpillRunWriter writer = storage.createRun(TYPES, SMALL_BUFFERS, context);
                        try {
                            while (true) {
                                writer.append(page);
                            }
                        }
                        finally {
                            closing.set(Thread.currentThread());
                            writer.close();
                            closed.set(true);
                        }
                    }),
                    sink(1, _ -> _ -> true),
                    () -> {});

            assertThat(writeStarted.await(10, SECONDS)).isTrue();
            // The next full buffer waits for the first write.
            running.assertBlocked(MEMORY);
            running.owner().get(10, SECONDS).cancel();

            // Closing waits for the write in flight before deleting the partial run.
            assertWaiting(closing.get(10, SECONDS), closed);
            assertThat(listFiles(spillPath)).hasSize(1);
            writeReleased.countDown();
            assertThatThrownBy(() -> running.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
            assertNoSpill();
        }
        finally {
            writeReleased.countDown();
            gatedIo.shutdownNow();
        }
    }

    @Test
    void testCloseAfterDestroyDropsQueuedIo()
            throws Exception
    {
        CountDownLatch ioHeld = new CountDownLatch(1);
        CountDownLatch ioReleased = new CountDownLatch(1);
        ExecutorService io = newSingleThreadExecutor(daemonThreadsNamed("test-dropped-io-%s"));
        try {
            LocalSpillStorage storage = storage(listeningDecorator(io), NONE, false);
            TaskContext task = task(QUERY_ID, DataSize.of(1, GIGABYTE));
            SpilledSegment segment = writeSegment(storage, task, segmentPages(1, 10_000));
            // Hold the only IO thread, so the write stays queued until the node stops.
            io.execute(() -> {
                ioHeld.countDown();
                awaitUninterruptibly(ioReleased);
            });
            assertThat(ioHeld.await(10, SECONDS)).isTrue();
            SpillRunWriter writer = storage.createRun(ImmutableList.of(BIGINT), SMALL_BUFFERS, context(task));
            // Fills one buffer but not the other.
            writer.append(new Page(new LongArrayBlock(700, Optional.empty(), new long[700])));
            // Nobody waits for the deletion of a segment, so it is not dropped.
            storage.deleteSegment(segment.handle());

            storage.destroy();
            executor.submit(writer::close).get(10, SECONDS);
            assertNoSpill();
        }
        finally {
            ioReleased.countDown();
            io.shutdownNow();
        }
    }

    @Test
    void testSpillTakesDiskSpaceBackFromCache()
            throws Exception
    {
        long diskBytes = DataSize.of(10, MEGABYTE).toBytes();
        TestingDiskDevice disk = new TestingDiskDevice(diskBytes);
        disk.track(() -> fileBytes(spillPath));
        LocalDiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> disk, new TestingTicker());
        LocalSpillStorage storage = new LocalSpillStorage(listeningDecorator(executor), TESTING_BLOCK_ENCODING_SERDE, spillerStats, diskSpaceManager, ImmutableList.of(spillPath), 0.9, NONE, false);
        // The cache has filled the disk past the threshold that spill may use.
        TestingReclaimableDiskCache cache = new TestingReclaimableDiskCache(disk, diskBytes);
        diskSpaceManager.createCacheAccount("test-cache", spillPath, diskBytes, cache);
        ExecutorService driver = newSingleThreadExecutor(daemonThreadsNamed("test-spill-driver-%s"));
        try {
            TaskContext task = task(QUERY_ID, DataSize.of(1, GIGABYTE));
            ExecutionContext context = AbstractTestTieredSpill.context(task);
            List<Type> types = ImmutableList.of(BIGINT);
            Page page = new Page(new LongArrayBlock(1000, Optional.empty(), new long[1000]));
            Future<SpillRunHandle> spilling = driver.submit(() -> {
                try (SpillRunWriter writer = storage.createRun(types, SMALL_BUFFERS, context)) {
                    writer.append(page);
                    return writer.seal();
                }
            });
            assertEventually(() -> assertThat(cache.pendingReclaims()).isEqualTo(1));
            assertThat(spilling).isNotDone();
            completeReclaimsUntilDone(cache, spilling);
            SpillRunHandle run = spilling.get(10, SECONDS);
            assertPagesEqual(types, readAll(storage, run, types, SMALL_BUFFERS, context), ImmutableList.of(page));

            List<Slice> pages = segmentPages(1, 2_000_000);
            ListenableFuture<SpilledSegment> segment = storage.writeSegment(task.getTaskId(), spillContext(task), () -> pages);
            assertEventually(() -> assertThat(cache.pendingReclaims()).isEqualTo(1));
            completeReclaimsUntilDone(cache, segment);
            assertSegmentPages(storage, segment.get(10, SECONDS), pages);

            storage.deleteTaskRuns(task.getTaskId());
            assertNoSpill();
        }
        finally {
            driver.shutdownNow();
            storage.destroy();
        }
    }

    /// The cache is asked for what it holds over the threshold, and for the spill after that.
    private static void completeReclaimsUntilDone(TestingReclaimableDiskCache cache, Future<?> spilling)
    {
        assertEventually(() -> {
            cache.completeReclaims();
            assertThat(spilling).isDone();
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testSpillLimit(boolean queryLimit)
            throws Exception
    {
        DataSize limit = DataSize.of(64, KILOBYTE);
        DataSize queryMaxSpill = DataSize.of(1, GIGABYTE);
        if (queryLimit) {
            queryMaxSpill = limit;
        }
        else {
            spillSpace = new SpillSpaceTracker(limit);
        }
        LocalSpillStorage storage = storage(newDirectExecutorService(), NONE, false);
        ExecutionContext context = context(task(QUERY_ID, queryMaxSpill));
        Page page = typesPage(new long[200]);
        try (SpillRunWriter writer = storage.createRun(TYPES, SMALL_BUFFERS, context)) {
            assertTrinoExceptionThrownBy(() -> {
                while (true) {
                    writer.append(page);
                }
            })
                    .hasErrorCode(EXCEEDED_SPILL_LIMIT)
                    .hasMessageStartingWith(queryLimit ? "Query exceeded per-query local spill limit" : "Query exceeded local spill limit");
            assertThat(listFiles(spillPath)).hasSize(1);
        }
        assertNoSpill();
    }

    @Test
    void testTaskTeardownDeletesRemainingRuns()
            throws Exception
    {
        AtomicBoolean holdIo = new AtomicBoolean();
        CountDownLatch prefetchReleased = new CountDownLatch(1);
        // IO runs inline, as the writes need, until held; then it waits on the IO thread for release.
        ExecutorService gatedIo = new ThreadPoolExecutor(1, 1, 0, SECONDS, new LinkedBlockingQueue<>(), daemonThreadsNamed("test-gated-io-%s"))
        {
            @Override
            public void execute(Runnable command)
            {
                if (!holdIo.get()) {
                    command.run();
                    return;
                }
                super.execute(() -> {
                    awaitUninterruptibly(prefetchReleased);
                    command.run();
                });
            }
        };
        try {
            LocalSpillStorage storage = storage(listeningDecorator(gatedIo), NONE, false);
            TaskContext task = task(QUERY_ID, DataSize.of(1, GIGABYTE));
            ExecutionContext context = context(task);
            QueryId otherQuery = new QueryId("other_query");
            ExecutionContext otherContext = context(task(otherQuery, DataSize.of(1, GIGABYTE)));
            Page page = typesPage(new long[100]);

            // A sealed run that was never deleted, a writer that was never closed,
            // and a reader that was never closed, with its prefetch in flight.
            SpillRunWriter sealed = storage.createRun(TYPES, SMALL_BUFFERS, context);
            sealed.append(page);
            SpillRunHandle sealedRun = sealed.seal();
            storage.createRun(TYPES, SMALL_BUFFERS, context).append(page);
            SpillRunWriter other = storage.createRun(TYPES, SMALL_BUFFERS, otherContext);
            other.append(page);
            SpillRunHandle otherRun = other.seal();
            holdIo.set(true);
            SpillRunReader reader = storage.openRun(sealedRun, TYPES, SMALL_BUFFERS, context);
            assertThat(listFiles(spillPath)).hasSize(3);

            // Release the prefetch only once teardown is under way, so teardown returning shows it waited.
            executor.schedule(prefetchReleased::countDown, 100, MILLISECONDS);
            storage.deleteTaskRuns(task.getTaskId());
            assertThat(prefetchReleased.getCount()).isZero();
            assertThatThrownBy(reader::nextPage)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("Spill run reader is closed");
            assertThat(listFiles(spillPath)).hasSize(1);
            assertThat(spillSpace.getCurrentBytes()).isEqualTo(otherRun.diskBytes());

            storage.deleteRun(otherRun);
            assertNoSpill();
        }
        finally {
            prefetchReleased.countDown();
            gatedIo.shutdownNow();
        }
    }

    @Test
    void testSegments()
            throws Exception
    {
        LocalSpillStorage storage = storage(newDirectExecutorService(), NONE, false);
        TaskContext task = task(QUERY_ID, DataSize.of(4, MEGABYTE));
        // One page is larger than a chunk of the file.
        PageSerializer serializer = createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, NONE).createSerializer(Optional.empty());
        List<Slice> pages = ImmutableList.<Slice>builder()
                .addAll(segmentPages(1, 10_000))
                .add(serializer.serialize(new Page(new LongArrayBlock(200_000, Optional.empty(), LongStream.range(0, 200_000).toArray()))))
                .addAll(segmentPages(2, 10_000))
                .build();
        SpilledSegment segment = writeSegment(storage, task, pages);
        SpilledSegment other = writeSegment(storage, task, pages);
        assertThat(listFiles(spillPath)).hasSize(2);
        assertSegmentPages(storage, segment, pages);
        // A page that is read back keeps no other page in memory.
        assertThat(readSegment(storage, segment, 0, pages.size())).allSatisfy(page -> assertThat(page.byteArray()).hasSize(page.length()));

        // Nothing is left of a write that fails, and each segment holds only its own charge.
        assertTrinoExceptionThrownBy(() -> writeSegment(storage, task, pages)).hasErrorCode(EXCEEDED_SPILL_LIMIT);
        assertThat(spillSpace.getCurrentBytes()).isEqualTo(segment.handle().diskBytes() + other.handle().diskBytes());
        storage.deleteSegment(segment.handle());
        storage.deleteSegment(segment.handle());
        assertThat(spillSpace.getCurrentBytes()).isEqualTo(other.handle().diskBytes());

        // The storage does not encrypt runs, but segments are protected anyway.
        Path file = getOnlyElement(listFiles(spillPath));
        byte[] bytes = Files.readAllBytes(file);
        bytes[bytes.length / 2]++;
        Files.write(file, bytes);
        assertTrinoExceptionThrownBy(() -> readSegment(storage, other, 0, pages.size())).hasErrorCode(CORRUPT_PAGE);

        storage.deleteTaskRuns(task.getTaskId());
        assertNoSpill();

        storage.destroy();
        assertTrinoExceptionThrownBy(() -> writeSegment(storage, task, pages)).hasErrorCode(SERVER_SHUTTING_DOWN);
    }

    @ParameterizedTest
    @CsvSource({
            "NONE, false",
            "NONE, true",
            "LZ4,  false",
            "LZ4,  true",
            "ZSTD, false",
            "ZSTD, true",
    })
    void testSlabRunsRoundTripRangeReadAndTaskCleanup(CompressionCodec codec, boolean encryption)
            throws Exception
    {
        LocalSpillStorage storage = storage(newDirectExecutorService(), codec, encryption);
        TaskContext task = task(QUERY_ID, DataSize.of(1, GIGABYTE));
        ExecutionContext context = context(task);

        int[] p0Header = {0x3254_4A56, 0, 0x5, 128, -1, 16, 0, 1, 2, 300, 0, 0};
        int[] p1Header = {0x3254_4A56, 1, 0xD, 4096, 4000, 16, 8192, 2, 1, 500_000, 64, 0};
        int[] p2Header = {0x3254_4A56, 1, 0x0, 7, 7, 24, 16, 1, 0, 0, 0, 0};

        // Partition 0: non-zero source offset + usedLength < allocatedLength, plus empty slabs.
        byte[] p0Src = patternedBytes(4096, 17);
        byte[] p0Expected = new byte[8192];
        System.arraycopy(p0Src, 123, p0Expected, 0, 3000);
        // Partition 1 (middle): full 512 KiB slab (used == allocated) + 524,224 B MAX_SLAB_BYTES partial slab.
        byte[] full512KiB = patternedBytes(512 * 1024, 31);
        byte[] full512Expected = full512KiB.clone();
        byte[] partialMaxSlab = patternedBytes(524_224, 53);
        byte[] partialMaxExpected = Arrays.copyOf(partialMaxSlab, 524_224);
        fill(partialMaxExpected, 500_000, 524_224, (byte) 0);
        byte[] p2Slab = patternedBytes(256, 71);
        byte[] p2Expected = p2Slab.clone();

        long[] offsets = new long[4];
        SpillRunHandle run;
        try (SlabRunWriter writer = SlabRunWriter.create(storage, SMALL_BUFFERS, context)) {
            assertThat(writer.writtenDiskBytes()).isZero();
            offsets[0] = writer.writtenDiskBytes();
            writer.writeHeader(p0Header);
            writer.appendSlab(p0Src, 123, 3000, 8192);
            writer.appendSlab(new byte[64], 0, 0, 64);
            writer.appendSlab(new byte[0], 0, 0, 0);
            fill(p0Src, (byte) -1);

            offsets[1] = writer.writtenDiskBytes();
            writer.writeHeader(p1Header);
            writer.appendSlab(full512KiB, full512KiB.length);
            writer.appendSlab(partialMaxSlab, 0, 500_000, 524_224);
            fill(full512KiB, (byte) -1);
            fill(partialMaxSlab, (byte) -1);

            offsets[2] = writer.writtenDiskBytes();
            writer.writeHeader(p2Header);
            writer.appendSlab(p2Slab, p2Slab.length);
            fill(p2Slab, (byte) -1);

            offsets[3] = writer.writtenDiskBytes();
            run = writer.seal();
        }
        assertThat(offsets[3]).isEqualTo(run.diskBytes());
        assertThat(spillSpace.getCurrentBytes()).isEqualTo(run.diskBytes());

        // Full run round-trip verifies allocatedLength, usedLength, trailing zero-fill, and EOF.
        try (SlabRunReader reader = SlabRunReader.open(storage, run, SMALL_BUFFERS, context)) {
            assertThat(reader.readHeader(p0Header.length)).containsExactly(p0Header);
            assertThat(reader.readSlab()).containsExactly(p0Expected);
            assertThat(reader.readSlab()).containsExactly(new byte[64]);
            assertThat(reader.readSlab()).isEmpty();
            assertThat(reader.readHeader(p1Header.length)).containsExactly(p1Header);
            assertThat(reader.readSlab()).containsExactly(full512Expected);
            assertThat(reader.readSlab()).containsExactly(partialMaxExpected);
            assertThat(reader.readHeader(p2Header.length)).containsExactly(p2Header);
            assertThat(reader.readSlab()).containsExactly(p2Expected);
            assertThat(reader.readSlab()).isNull();
        }

        // Range read of middle partition (512 KiB + 524,224 B slabs) through openRunRange under both small and large buffers.
        long p1Length = offsets[2] - offsets[1];
        for (long bufferBytes : new long[] {SMALL_BUFFERS, DataSize.of(128, KILOBYTE).toBytes()}) {
            SlabRunReader reader = SlabRunReader.openRange(storage, run, offsets[1], p1Length, bufferBytes, context);
            try {
                assertThat(reader.readHeader(p1Header.length)).containsExactly(p1Header);
                assertThat(reader.readSlab()).containsExactly(full512Expected);
                assertThat(reader.readSlab()).containsExactly(partialMaxExpected);
                assertThat(reader.readSlab()).isNull();
            }
            finally {
                reader.close();
            }
            assertThat(reader.readDiskBytes()).isEqualTo(p1Length);
        }

        // Open a reader and leave both reader and run for deleteTaskRuns cleanup.
        SlabRunReader dangling = SlabRunReader.openRange(storage, run, offsets[1], p1Length, SMALL_BUFFERS, context);
        storage.deleteTaskRuns(task.getTaskId());
        assertThatThrownBy(dangling::readHeader)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Spill run reader is closed");
        assertNoSpill();
    }

    @Test
    void testSlabReload512KiBZeroExtraScratchAndValidation()
    {
        // Full 512 KiB slab reloads without copying or allocating an extra 512 KiB scratch array in SlabRunReader,
        // and the spilling page deserializer keeps no more scratch than the storage reports for its page serde.
        byte[] slab = new byte[512 * 1024];
        // Bytes that do not compress fill every block buffer.
        new Random(97).nextBytes(slab);
        PagesSerdeFactory serdeFactory = createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, ZSTD);
        var key = Optional.of(createRandomAesEncryptionKey());
        PageSerializer serializer = serdeFactory.createSerializer(key);
        PageDeserializer deserializer = serdeFactory.createDeserializer(key);
        Page slabPage = new Page(
                1,
                new IntArrayBlock(1, Optional.empty(), new int[] {slab.length}),
                new VariableWidthBlock(1, Slices.wrappedBuffer(slab), new int[] {0, slab.length}, Optional.empty()));
        Page decoded = deserializer.deserialize(serializer.serialize(slabPage));
        long serdeBufferBytes = storage(newDirectExecutorService(), ZSTD, true).readerSerdeBufferBytes(slab.length);
        assertThat(serdeBufferBytes).isEqualTo(2 * SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES);
        // The cipher and other fixed state take a few more kilobytes.
        assertThat(deserializer.getRetainedSizeInBytes()).isBetween(serdeBufferBytes, serdeBufferBytes + DataSize.of(4, KILOBYTE).toBytes());

        byte[] decodedBacking = ((VariableWidthBlock) decoded.getBlock(1)).getRawSlice().byteArray();
        try (SlabRunReader reader = new SlabRunReader(singlePageReader(decoded))) {
            byte[] reloaded = reader.readSlab();
            assertThat(reloaded).isSameAs(decodedBacking);
            assertThat(reloaded).containsExactly(slab);
        }

        // Header/slab type mismatch and header length validation.
        Page headerPage = new Page(
                1,
                new IntArrayBlock(1, Optional.empty(), new int[] {SlabRunWriter.HEADER_MARKER}),
                new VariableWidthBlock(1, Slices.allocate(2 * Integer.BYTES), new int[] {0, 2 * Integer.BYTES}, Optional.empty()));
        try (SlabRunReader reader = new SlabRunReader(singlePageReader(headerPage))) {
            assertThatThrownBy(reader::readSlab).isInstanceOf(IllegalStateException.class);
        }
        try (SlabRunReader reader = new SlabRunReader(singlePageReader(headerPage))) {
            assertThatThrownBy(() -> reader.readHeader(3)).isInstanceOf(IllegalStateException.class);
        }
        try (SlabRunReader reader = new SlabRunReader(singlePageReader(decoded))) {
            assertThatThrownBy(reader::readHeader).isInstanceOf(IllegalStateException.class);
        }
    }

    private static SpillRunReader singlePageReader(Page page)
    {
        return new SpillRunReader()
        {
            private Page next = page;

            @Override
            public Page nextPage()
            {
                Page result = next;
                next = null;
                return result;
            }

            @Override
            public long readDiskBytes()
            {
                return 0;
            }

            @Override
            public void close() {}
        };
    }

    private static byte[] patternedBytes(int length, int seed)
    {
        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++) {
            bytes[i] = (byte) ((i * 31 + seed) ^ (i >>> 8));
        }
        return bytes;
    }

    private LocalSpillStorage storage(ListeningExecutorService io, CompressionCodec codec, boolean encryption)
    {
        return new LocalSpillStorage(io, TESTING_BLOCK_ENCODING_SERDE, spillerStats, ImmutableList.of(spillPath), 1.0, codec, encryption);
    }

    private TaskContext task(QueryId queryId, DataSize queryMaxSpill)
    {
        QueryContext queryContext = new QueryContext(
                queryId,
                DataSize.of(256, MEGABYTE),
                new MemoryPool(DataSize.of(1, GIGABYTE)),
                0L,
                new TestingGcMonitor(),
                directExecutor(),
                DriverYieldScanner.NOOP,
                executor,
                queryMaxSpill,
                spillSpace);
        return queryContext.addV2TaskContext(
                new TaskStateMachine(new TaskId(new StageId(queryId, 0), 0, 0), directExecutor()),
                ImmutableMap.of(),
                TEST_SESSION,
                () -> {},
                true,
                true,
                FAIL_AT_BUDGET);
    }

    private static ExecutionContext context(TaskContext task)
    {
        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        return V2DriverHarness.executionContext(driver, 0, new PlanNodeId("spill"), "spill", syncControl());
    }

    /// The thread waits inside the close that will set `closed`.
    private static void assertWaiting(Thread thread, AtomicBoolean closed)
    {
        assertEventually(new Duration(10, SECONDS), () -> assertThat(thread.getState()).isEqualTo(Thread.State.WAITING));
        assertThat(closed).isFalse();
    }

    private void assertNoSpill()
            throws Exception
    {
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
    }

    static List<Page> readAll(SpillStorage storage, SpillRunHandle run, long bufferBytes, ExecutionContext context)
    {
        return readAll(storage, run, TYPES, bufferBytes, context);
    }

    private static List<Page> readAll(SpillStorage storage, SpillRunHandle run, List<Type> types, long bufferBytes, ExecutionContext context)
    {
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        try (SpillRunReader reader = storage.openRun(run, types, bufferBytes, context)) {
            for (Page page = reader.nextPage(); page != null; page = reader.nextPage()) {
                pages.add(page);
            }
        }
        return pages.build();
    }

    static List<Page> readRange(SpillStorage storage, SpillRunHandle run, long offset, long length, long bufferBytes, ExecutionContext context)
    {
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        SpillRunReader reader = storage.openRunRange(run, TYPES, offset, length, bufferBytes, context);
        try {
            for (Page page = reader.nextPage(); page != null; page = reader.nextPage()) {
                pages.add(page);
            }
        }
        finally {
            reader.close();
        }
        assertThat(reader.readDiskBytes()).isEqualTo(length);
        return pages.build();
    }

    static Page typesPage(long[] keys)
    {
        int positions = keys.length;
        return new Page(
                new LongArrayBlock(positions, Optional.empty(), keys),
                createRandomBlockForType(VARCHAR, positions, 0.2f),
                createRandomBlockForType(LONG_DECIMAL, positions, 0.2f),
                createRandomBlockForType(ARRAY, positions, 0.2f),
                createRandomBlockForType(MAP, positions, 0.2f),
                createRandomBlockForType(ROW, positions, 0.2f),
                createRandomDictionaryBlock(createRandomBlockForType(VARCHAR, 10, 0.2f), positions),
                createRandomRleBlock(createRandomBlockForType(BIGINT, 2, 0.0f), positions));
    }

    private static Page withKeys(Page page, long[] keys)
    {
        Block[] blocks = new Block[page.getChannelCount()];
        blocks[0] = new LongArrayBlock(keys.length, Optional.empty(), keys);
        for (int channel = 1; channel < blocks.length; channel++) {
            blocks[channel] = page.getBlock(channel);
        }
        return new Page(keys.length, blocks);
    }
}
