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
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.testing.TestingTicker;
import io.airlift.units.DataSize;
import io.trino.disk.LocalDiskSpaceManager;
import io.trino.disk.TestingDiskDevice;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.buffer.CompressionCodec;
import io.trino.execution.buffer.PageSerializer;
import io.trino.execution.v2.DriverControl;
import io.trino.execution.v2.ExecutionContext;
import io.trino.execution.v2.V2DriverHarness;
import io.trino.execution.v2.spill.SpillRunHints.DurabilityMode;
import io.trino.execution.v2.spill.SpillSegmentStore.SpilledSegment;
import io.trino.execution.v2.spill.TestingSpillObjectStore.Operation;
import io.trino.memory.MemoryPool;
import io.trino.memory.QueryContext;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.SpillContext;
import io.trino.operator.TaskContext;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.type.Type;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.spiller.SpillerStats;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.RunnableFuture;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static com.google.common.io.MoreFiles.listFiles;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.disk.LocalDiskSpaceManager.REFRESH_INTERVAL;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.PagesSerdes.createSpillingPagesSerdeFactory;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.FAIL_AT_BUDGET;
import static io.trino.execution.v2.spill.SpillRunHints.DurabilityMode.LOCAL_FIRST;
import static io.trino.execution.v2.spill.SpillRunHints.ReadPattern.READ_ONCE;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

/// Tiered storages over an object store in memory and a small disk budget.
@Timeout(60)
abstract class AbstractTestTieredSpill
{
    static final QueryId QUERY_ID = new QueryId("test_query");
    static final List<Type> LONGS = ImmutableList.of(BIGINT);
    static final long KB = 1024;
    static final long SMALL_BUFFERS = 8 * KB;
    // Runs under this size are small. Reads from remote storage are at least this large.
    static final int SIZE_FLOOR = 64 * 1024;
    static final long DISK_BUDGET = 1000 * KB;
    static final long DISK_BYTES = GIGABYTE.inBytes();

    @TempDir
    Path spillPath;

    final TestingTicker ticker = new TestingTicker();
    final TestingSpillObjectStore store = new TestingSpillObjectStore(32 * KB);
    final TestingScheduler scheduler = new TestingScheduler();
    final TrackingExecutor remoteIo = new TrackingExecutor();
    final ExecutorService drivers = newCachedThreadPool(daemonThreadsNamed("test-driver-%s"));
    final SpillerStats spillerStats = new SpillerStats();
    final TestingDiskDevice disk = new TestingDiskDevice(DISK_BYTES);
    final LocalDiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> disk, ticker);
    final SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
    final TieredSpillConfig config = new TieredSpillConfig()
            .setMinRemoteObjectSize(DataSize.ofBytes(SIZE_FLOOR))
            .setMinReadChunkSize(DataSize.ofBytes(SIZE_FLOOR));
    private final List<TieredSpillStorage> storages = new ArrayList<>();
    private int nextTask;
    SpillDisks disks;
    NodeDiskManager diskManager;
    NodeDiskManager noDisk;

    @BeforeEach
    void setUpDisks()
    {
        disk.track(() -> fileBytes(spillPath));
        disks = new SpillDisks(diskSpaceManager, _ -> disk, ImmutableList.of(spillPath), 1.0, DataSize.ofBytes(DISK_BUDGET));
        diskManager = new NodeDiskManager(scheduler, ticker, DISK_BUDGET, disks::headroomBytes);
        noDisk = new NodeDiskManager(scheduler, ticker, 0, disks::headroomBytes);
    }

    /// Every test cleans up the way the engine does, and must leave nothing behind.
    @AfterEach
    void tearDown()
            throws Exception
    {
        try {
            remoteIo.awaitIdle();
            assertThat(listFiles(spillPath)).isEmpty();
            assertThat(spillSpace.getCurrentBytes()).isZero();
            // The last reading of the disk may count a cached block that was deleted during it, so make the next check read the disk again.
            ticker.increment(REFRESH_INTERVAL.toMillis(), MILLISECONDS);
            // Nothing is reserved, and no written bytes are left on an account.
            assertThat(disks.headroomBytes()).isEqualTo(disk.totalBytes());
            assertThat(store.objects()).isEmpty();
            assertThat(store.openOutputs()).isEmpty();
            for (TieredSpillStorage storage : storages) {
                assertThat(storage.getRemoteSpillSpace().getCurrentBytes()).isZero();
                assertThat(storage.getReadBufferBytes()).isZero();
                assertThat(storage.getWriteBufferBytes()).isZero();
                assertThat(storage.cachedObjects()).isZero();
            }
        }
        finally {
            storages.forEach(TieredSpillStorage::destroy);
            disks.close();
            drivers.shutdownNow();
            scheduler.shutdownNow();
        }
    }

    TieredSpillStorage storage()
    {
        return storage(diskManager, NONE);
    }

    TieredSpillStorage storage(NodeDiskManager diskManager, CompressionCodec codec)
    {
        return storage(diskManager, codec, newDirectExecutorService());
    }

    TieredSpillStorage storage(NodeDiskManager diskManager, CompressionCodec codec, ExecutorService localIo)
    {
        return storage(disks, diskManager, codec, localIo);
    }

    TieredSpillStorage storage(SpillDisks disks, NodeDiskManager diskManager, CompressionCodec codec, ExecutorService localIo)
    {
        TieredSpillStorage storage = new TieredSpillStorage(
                store,
                "test-cluster",
                TESTING_BLOCK_ENCODING_SERDE,
                codec,
                spillerStats,
                config,
                disks,
                diskManager,
                spillSpace,
                listeningDecorator(localIo),
                listeningDecorator(remoteIo),
                scheduler,
                ticker);
        storages.add(storage);
        return storage;
    }

    /// The bytes of all files in the directory. They may be deleted meanwhile, or the directory moved away.
    static long fileBytes(Path directory)
    {
        long bytes = 0;
        try {
            for (Path file : listFiles(directory)) {
                try {
                    bytes += Files.size(file);
                }
                catch (NoSuchFileException _) {
                    // The file takes no space anymore.
                }
            }
        }
        catch (NoSuchFileException _) {
            return 0;
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes;
    }

    /// Fail this many of the next calls to the store.
    void fail(Operation operation, int calls)
    {
        if (operation == Operation.ABORT) {
            // Only a failure makes the engine abort.
            store.fail(Operation.WRITE, calls);
        }
        store.fail(operation, calls);
    }

    /// Run one pass of the disk manager, and what it starts.
    void reclaim()
    {
        diskManager.reconcile();
        remoteIo.awaitIdle();
    }

    /// Push every run that nobody reads off local disk.
    void fillDisk()
    {
        spillSpace.reserve(DISK_BUDGET);
        reclaim();
        reclaim();
        spillSpace.free(DISK_BUDGET);
    }

    TaskContext task()
    {
        return task(DataSize.of(1, GIGABYTE));
    }

    synchronized TaskContext task(DataSize queryMaxSpill)
    {
        QueryContext queryContext = new QueryContext(
                QUERY_ID,
                DataSize.of(256, MEGABYTE),
                new MemoryPool(DataSize.of(1, GIGABYTE)),
                0L,
                new TestingGcMonitor(),
                directExecutor(),
                DriverYieldScanner.NOOP,
                scheduler,
                queryMaxSpill,
                spillSpace);
        return queryContext.addV2TaskContext(
                new TaskStateMachine(new TaskId(new StageId(QUERY_ID, 0), nextTask++, 0), directExecutor()),
                ImmutableMap.of(),
                TEST_SESSION,
                () -> {},
                true,
                true,
                FAIL_AT_BUDGET);
    }

    static ExecutionContext context(TaskContext task)
    {
        return context(task, new BlockingControl());
    }

    static ExecutionContext context(TaskContext task, DriverControl control)
    {
        return V2DriverHarness.executionContext(task.addPipelineContext(0, true, true, false).addDriverContext(), control);
    }

    /// Charges the task from any thread, as an output buffer does.
    static SpillContext spillContext(TaskContext task)
    {
        return bytes -> {
            if (bytes >= 0) {
                task.reserveSpill(bytes);
            }
            else {
                task.freeSpill(-bytes);
            }
        };
    }

    /// Serialized pages of about a kilobyte, which take at least this many bytes and depend on the seed.
    static List<Slice> segmentPages(int seed, long bytes)
    {
        PageSerializer serializer = createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, NONE).createSerializer(Optional.empty());
        ImmutableList.Builder<Slice> pages = ImmutableList.builder();
        for (int i = 0; bytes > 0; i++) {
            Slice page = serializer.serialize(page(seed, i));
            pages.add(page);
            bytes -= page.length();
        }
        return pages.build();
    }

    static SpilledSegment writeSegment(SpillSegmentStore storage, TaskContext task, List<Slice> pages)
    {
        return getFutureValue(storage.writeSegment(task.getTaskId(), spillContext(task), () -> pages));
    }

    static List<Slice> readSegment(SpillSegmentStore storage, SpilledSegment segment, int startPage, int endPage)
    {
        long offset = segment.pageOffsets().get(startPage);
        return getFutureValue(storage.readPages(segment.handle(), offset, segment.pageOffsets().get(endPage) - offset));
    }

    static void assertSegmentPages(SpillSegmentStore storage, SpilledSegment segment, List<Slice> pages)
    {
        for (int start = 0; start <= pages.size(); start += max(1, pages.size() / 5)) {
            for (int end : new int[] {start, min(start + 1, pages.size()), pages.size()}) {
                assertThat(readSegment(storage, segment, start, end)).isEqualTo(pages.subList(start, end));
            }
        }
    }

    static SpillRunHandle writeRun(SpillStorage storage, ExecutionContext context, int seed, long bytes)
    {
        return writeRun(storage, context, seed, bytes, LOCAL_FIRST);
    }

    /// Write at least this many bytes that depend on the seed.
    static SpillRunHandle writeRun(SpillStorage storage, ExecutionContext context, int seed, long bytes, DurabilityMode durability)
    {
        return writeRun(storage, context, seed, bytes, new SpillRunHints(READ_ONCE, durability));
    }

    static SpillRunHandle writeRun(SpillStorage storage, ExecutionContext context, int seed, long bytes, SpillRunHints hints)
    {
        try (SpillRunWriter writer = storage.createRun(LONGS, SMALL_BUFFERS, hints, context)) {
            for (int i = 0; writer.writtenDiskBytes() < bytes; i++) {
                writer.append(page(seed, i));
            }
            return writer.seal();
        }
    }

    static List<Page> readRun(SpillStorage storage, SpillRunHandle run, ExecutionContext context)
    {
        try (SpillRunReader reader = storage.openRun(run, LONGS, SMALL_BUFFERS, context)) {
            return readPages(reader);
        }
    }

    static List<Page> readPages(SpillRunReader reader)
    {
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        for (Page page = reader.nextPage(); page != null; page = reader.nextPage()) {
            pages.add(page);
        }
        return pages.build();
    }

    static void assertRunPages(List<Page> pages, SpillRunHandle run, int seed)
    {
        assertThat(pages.stream().mapToLong(Page::getPositionCount).sum()).isEqualTo(run.rowCount());
        for (int i = 0; i < pages.size(); i++) {
            Block block = pages.get(i).getBlock(0);
            assertThat(IntStream.range(0, block.getPositionCount()).mapToLong(position -> BIGINT.getLong(block, position)).toArray())
                    .isEqualTo(values(seed, i));
        }
    }

    /// About a kilobyte
    static Page page(int seed, int index)
    {
        long[] values = values(seed, index);
        return new Page(new LongArrayBlock(values.length, Optional.empty(), values));
    }

    private static long[] values(int seed, int index)
    {
        return new Random(seed * 1_000_003L + index).longs(128).toArray();
    }

    /// Runs passes of the disk manager in place, and keeps delayed tasks until told to run them.
    static final class TestingScheduler
            extends ScheduledThreadPoolExecutor
    {
        private final ConcurrentLinkedQueue<ScheduledFuture<?>> retries = new ConcurrentLinkedQueue<>();

        private TestingScheduler()
        {
            super(1, daemonThreadsNamed("test-scheduler-%s"));
        }

        @Override
        public void execute(Runnable command)
        {
            command.run();
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit)
        {
            ScheduledFuture<?> future = super.schedule(command, 1, DAYS);
            retries.add(future);
            return future;
        }

        /// Run the retries that wait now. One that fails again may schedule its next attempt before this returns.
        void runRetries()
        {
            for (int waiting = retries.size(); waiting > 0; waiting--) {
                ((RunnableFuture<?>) retries.remove()).run();
            }
        }
    }

    /// Runs each task on a virtual thread, and knows when all are done.
    static final class TrackingExecutor
            extends AbstractExecutorService
    {
        private int running;
        private boolean shutdown;

        @Override
        public void execute(Runnable command)
        {
            synchronized (this) {
                if (shutdown) {
                    throw new RejectedExecutionException("Executor is shut down");
                }
                running++;
            }
            Thread.ofVirtual().start(() -> {
                try {
                    command.run();
                }
                finally {
                    synchronized (this) {
                        running--;
                        notifyAll();
                    }
                }
            });
        }

        void awaitIdle()
        {
            assertThat(awaitTermination(10, SECONDS)).isTrue();
        }

        @Override
        public synchronized boolean awaitTermination(long timeout, TimeUnit unit)
        {
            long deadline = System.nanoTime() + unit.toNanos(timeout);
            try {
                while (running > 0 && deadline - System.nanoTime() > 0) {
                    TimeUnit.NANOSECONDS.timedWait(this, deadline - System.nanoTime());
                }
            }
            catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            return running == 0;
        }

        @Override
        public synchronized void shutdown()
        {
            shutdown = true;
        }

        @Override
        public List<Runnable> shutdownNow()
        {
            shutdown();
            return ImmutableList.of();
        }

        @Override
        public synchronized boolean isShutdown()
        {
            return shutdown;
        }

        @Override
        public synchronized boolean isTerminated()
        {
            return shutdown && running == 0;
        }
    }

    /// Blocks the thread that plays the driver, until it is canceled.
    static final class BlockingControl
            implements DriverControl
    {
        private final CountDownLatch blocked = new CountDownLatch(1);
        private final SettableFuture<Void> canceled = SettableFuture.create();

        /// Wait until the driver has to wait for the first time.
        void awaitBlocked()
        {
            assertThat(awaitUninterruptibly(blocked, 10, SECONDS)).isTrue();
        }

        void cancel()
        {
            canceled.set(null);
        }

        @Override
        public void checkpoint() {}

        @Override
        public void await(ListenableFuture<?> future, BlockedReason reason)
        {
            if (!future.isDone()) {
                blocked.countDown();
                SettableFuture<Void> ready = SettableFuture.create();
                future.addListener(() -> ready.set(null), directExecutor());
                canceled.addListener(() -> ready.set(null), directExecutor());
                getFutureValue(ready);
            }
            if (canceled.isDone()) {
                throw new CancellationException("Driver is canceled");
            }
            getFutureValue(future);
        }

        @Override
        public void observe(ListenableFuture<?> future)
        {
            throw new AssertionError("unexpected observation");
        }
    }
}
