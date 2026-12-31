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

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import io.airlift.testing.TestingTicker;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.disk.LocalDiskSpaceManager;
import io.trino.disk.TestingDiskDevice;
import io.trino.spi.QueryId;
import io.trino.spi.disk.DiskSpaceReservationAccount;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Queue;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;

import static com.google.common.io.MoreFiles.listFiles;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.trino.execution.v2.spill.AbstractTestTieredSpill.fileBytes;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Math.toIntExact;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
final class TestRemoteBlockCache
{
    private static final QueryId QUERY_ID = new QueryId("test_query");
    private static final String KEY = "object";
    private static final int BLOCK = 1000;
    // The last block is short.
    private static final byte[] OBJECT = new byte[9 * BLOCK + 500];

    static {
        new Random(1).nextBytes(OBJECT);
    }

    private record Get(long position, int length) {}

    @TempDir
    private Path spillPath;
    @TempDir
    private Path otherSpillPath;

    private final TestingTicker ticker = new TestingTicker();
    // Room for seven blocks.
    private final TestingDiskDevice disk = new TestingDiskDevice(7 * BLOCK);
    private final TestingDiskDevice otherDisk = new TestingDiskDevice(3 * BLOCK);
    private final LocalDiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(this::resolveDevice, ticker);
    private final SpillBufferPool buffers = new SpillBufferPool(3 * BLOCK);
    // What the cache does with files in the background.
    private final Queue<Runnable> tasks = new ConcurrentLinkedQueue<>();
    private final List<Get> gets = Collections.synchronizedList(new ArrayList<>());
    private int inputBufferFactor;
    private SpillDisks disks;
    private RemoteBlockCache cache;

    @BeforeEach
    void setUp()
    {
        disk.track(() -> fileBytes(spillPath));
        otherDisk.track(() -> fileBytes(otherSpillPath));
        openCache(100 * BLOCK, spillPath);
    }

    private void openCache(long maxBytes, Path... spillPaths)
    {
        disks = new SpillDisks(diskSpaceManager, this::resolveDevice, ImmutableList.copyOf(spillPaths), 1.0, DataSize.ofBytes(BLOCK));
        cache = new RemoteBlockCache(BLOCK, maxBytes, disks, buffers, () -> inputBufferFactor, tasks::add, ticker, new TieredSpillStats());
        cache.retainObject(KEY);
    }

    @AfterEach
    void tearDown()
            throws Exception
    {
        cache.close();
        runTasks();
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(listFiles(otherSpillPath)).isEmpty();
        assertThat(cache.claimedBytes()).isZero();
        assertThat(buffers.leasedBytes()).isZero();
        disks.close();
    }

    @Test
    void testBlocksServeLaterReads()
            throws Exception
    {
        assertRead(100, 2 * BLOCK);
        assertThat(gets).containsExactly(new Get(0, BLOCK), new Get(BLOCK, BLOCK), new Get(2 * BLOCK, BLOCK));
        gets.clear();

        // Until the files are written, the blocks are in memory.
        assertThat(buffers.leasedBytes()).isEqualTo(3 * BLOCK);
        assertRead(0, 3 * BLOCK);
        runTasks();
        assertThat(buffers.leasedBytes()).isZero();
        assertThat(listFiles(spillPath)).hasSize(3);
        assertThat(cache.claimedBytes()).isEqualTo(3 * BLOCK);
        assertRead(0, 3 * BLOCK);
        assertThat(gets).isEmpty();

        assertRead(OBJECT.length - 1, 1);
        assertThat(gets).containsExactly(new Get(9 * BLOCK, 500));
        runTasks();

        // The blocks outlive the first of two runs that refer to the object, but not the second.
        cache.retainObject(KEY);
        cache.releaseObject(KEY);
        assertThat(listFiles(spillPath)).hasSize(4);
        cache.releaseObject(KEY);
        assertThat(listFiles(spillPath)).isEmpty();
    }

    @Test
    void testReadsAroundTheCache()
            throws Exception
    {
        // Without memory for a block, a read asks for exactly what it needs.
        SpillBufferPool.Lease lease = buffers.takeAvailable(2 * BLOCK + 1, 0);
        assertRead(100, 2 * BLOCK);
        assertThat(gets).containsExactly(new Get(100, 2 * BLOCK));
        lease.close();
        gets.clear();

        // Without room on the disk, readers still use the blocks that are there.
        for (int block = 0; block < 9; block++) {
            assertRead(block * BLOCK, BLOCK);
            if (block % 3 == 2) {
                runTasks();
            }
        }
        assertThat(listFiles(spillPath)).hasSize(7);
        gets.clear();
        assertRead(6 * BLOCK + 10, 2 * BLOCK);
        assertThat(gets).containsExactly(new Get(7 * BLOCK, BLOCK + 10));
        gets.clear();

        // Spill that needs the space gets it. The least recently used blocks go first.
        assertRead(0, 1);
        reclaim(spillPath, BLOCK + 1);
        assertThat(listFiles(spillPath)).hasSize(5);
        assertRead(0, 1);
        assertRead(3 * BLOCK, 3 * BLOCK);
        assertThat(gets).isEmpty();
        lease = buffers.takeAvailable(3 * BLOCK, 0);
        assertRead(2 * BLOCK + 300, BLOCK);
        assertThat(gets).containsExactly(new Get(2 * BLOCK + 300, 700));
        lease.close();
        gets.clear();
        assertRead(BLOCK, 1);
        assertThat(gets).containsExactly(new Get(BLOCK, BLOCK));
        runTasks();
        gets.clear();

        // A file that does not hold the block anymore is given up.
        for (Path file : listFiles(spillPath)) {
            Files.write(file, new byte[10]);
        }
        assertRead(0, BLOCK);
        assertThat(gets).containsExactly(new Get(0, BLOCK));
        assertThat(listFiles(spillPath)).hasSize(5);
    }

    @Test
    void testFailedWritePausesCache()
            throws Exception
    {
        assertRead(0, BLOCK);
        runTasks();
        // The block cannot be written, which does not matter to its reader.
        Path movedPath = spillPath.resolveSibling(spillPath.getFileName() + "-moved");
        Files.move(spillPath, movedPath);
        assertRead(BLOCK, BLOCK);
        runTasks();
        assertThat(cache.claimedBytes()).isEqualTo(BLOCK);
        assertThat(buffers.leasedBytes()).isZero();
        Files.move(movedPath, spillPath);
        gets.clear();

        // For a while, no reader loads a whole block for nothing. The stored ones still serve reads.
        ticker.increment(59, SECONDS);
        assertRead(BLOCK - 10, 30);
        assertThat(gets).containsExactly(new Get(BLOCK, 20));
        ticker.increment(1, SECONDS);
        assertRead(BLOCK, 20);
        runTasks();
        assertThat(cache.claimedBytes()).isEqualTo(2 * BLOCK);
    }

    @Test
    void testBlocksShareDisks()
            throws Exception
    {
        cache.close();
        disks.close();
        openCache(8 * BLOCK, spillPath, otherSpillPath);
        // The files of the cache do not change which path spill uses next.
        assertRead(0, BLOCK);
        runTasks();
        assertThat(disks.nextPath()).isEqualTo(spillPath);

        for (int block = 0; block < 9; block++) {
            assertRead(block * BLOCK, BLOCK);
            runTasks();
        }
        // Each block went to the disk with the most room, until they reached the limit of the cache together.
        assertThat(cache.claimedBytes()).isEqualTo(8 * BLOCK);
        assertThat(fileBytes(spillPath)).isEqualTo(6 * BLOCK);
        assertThat(fileBytes(otherSpillPath)).isEqualTo(2 * BLOCK);

        // When one disk needs its space, the other one keeps its blocks.
        reclaim(otherSpillPath, 3 * BLOCK);
        assertThat(listFiles(otherSpillPath)).isEmpty();
        assertThat(fileBytes(spillPath)).isEqualTo(6 * BLOCK);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testSpillWaitsForUnfinishedFile(boolean dropped)
    {
        DiskSpaceReservationAccount spill = disks.openAccount(spillPath);
        List<CompletableFuture<Boolean>> reservations = new ArrayList<>();
        Ticker reservingTicker = new Ticker()
        {
            @Override
            public long read()
            {
                // The cache looks at the time after a write failed, and before it deletes the file.
                if (dropped) {
                    cache.releaseObject(KEY);
                }
                reservations.add(spill.reserve(7 * BLOCK));
                runTasks();
                return 0;
            }
        };
        cache.close();
        cache = new RemoteBlockCache(BLOCK, 100 * BLOCK, disks, buffers, () -> inputBufferFactor, tasks::add, reservingTicker, new TieredSpillStats());
        cache.retainObject(KEY);
        assertRead(0, BLOCK);

        // Fails the write.
        Thread.currentThread().interrupt();
        runTasks();
        assertThat(Thread.interrupted()).isTrue();
        assertThat(reservations).singleElement().satisfies(reservation -> assertThat(reservation).isCompletedWithValue(true));
        spill.close();
    }

    private enum Drop
    {
        RELEASE,
        CLOSE,
        /// Spill takes the disk.
        SPILL,
    }

    @ParameterizedTest
    @CsvSource({
            "RELEASE, true",
            "RELEASE, false",
            "CLOSE, true",
            "CLOSE, false",
            "SPILL, true",
            "SPILL, false",
    })
    void testDropDuringLoadAndStore(Drop drop, boolean duringLoad)
            throws Exception
    {
        DiskSpaceReservationAccount spill = disks.openAccount(spillPath);
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        FutureTask<byte[]> reader = start(() -> read(0, BLOCK, (position, destination) -> {
            loading.countDown();
            awaitUninterruptibly(release);
            readObject(position, destination);
        }));
        try {
            assertThat(loading.await(10, SECONDS)).isTrue();
            if (!duringLoad) {
                release.countDown();
                reader.get(10, SECONDS);
                assertThat(tasks).hasSize(1);
            }
            switch (drop) {
                case RELEASE -> cache.releaseObject(KEY);
                case CLOSE -> cache.close();
                case SPILL -> assertThat(spill.reserve(7 * BLOCK)).isCompletedWithValue(true);
            }
        }
        finally {
            release.countDown();
        }
        assertThat(reader.get(10, SECONDS)).isEqualTo(Arrays.copyOf(OBJECT, BLOCK));
        FileTime untouched = FileTime.fromMillis(0);
        Files.setLastModifiedTime(spillPath, untouched);
        runTasks();
        // The block never gets a file.
        assertThat(Files.getLastModifiedTime(spillPath)).isEqualTo(untouched);
        assertThat(buffers.leasedBytes()).isZero();
        assertThat(cache.claimedBytes()).isZero();

        // Nor when a reader comes back.
        assertRead(0, BLOCK);
        assertThat(tasks).isEmpty();
        spill.close();
    }

    @ParameterizedTest
    @EnumSource
    void testReadersShareLoad(LoadResult result)
            throws Exception
    {
        inputBufferFactor = 2;
        CountDownLatch loading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        FutureTask<byte[]> loader = start(() -> read(0, 10, (position, destination) -> {
            loading.countDown();
            awaitUninterruptibly(release);
            if (result == LoadResult.FAILED) {
                throw new IllegalStateException("load failed");
            }
            readObject(position, destination);
        }));
        FutureTask<byte[]> joined = new FutureTask<>(() -> read(10, 20, this::readObject));
        try {
            assertThat(loading.await(10, SECONDS)).isTrue();
            // The store's client needs memory for two more blocks until this one is read.
            assertThat(buffers.leasedBytes()).isEqualTo(3 * BLOCK);
            Thread thread = Thread.ofPlatform().daemon().start(joined);
            assertEventually(new Duration(10, SECONDS), () -> assertThat(thread.getState()).isEqualTo(Thread.State.WAITING));
        }
        finally {
            release.countDown();
        }
        if (result == LoadResult.FAILED) {
            assertThatThrownBy(() -> loader.get(10, SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasRootCauseMessage("load failed");
        }
        else {
            assertThat(loader.get(10, SECONDS)).isEqualTo(Arrays.copyOf(OBJECT, 10));
        }
        assertThat(joined.get(10, SECONDS)).isEqualTo(Arrays.copyOfRange(OBJECT, 10, 30));
        // Everyone is on their own after a failed load.
        if (result == LoadResult.FAILED) {
            assertThat(gets).containsExactly(new Get(10, 20));
            assertThat(buffers.leasedBytes()).isZero();
            assertThat(tasks).isEmpty();
            assertRead(0, 10);
            assertThat(gets).last().isEqualTo(new Get(0, BLOCK));
        }
        else {
            assertThat(gets).containsExactly(new Get(0, BLOCK));
            // The memory still serves later readers.
            assertThat(buffers.leasedBytes()).isEqualTo(BLOCK);
        }
    }

    private enum LoadResult
    {
        LOADED,
        FAILED,
    }

    private void assertRead(int position, int length)
    {
        assertThat(read(position, length, this::readObject)).isEqualTo(Arrays.copyOfRange(OBJECT, position, position + length));
    }

    private byte[] read(int position, int length, RemoteBlockCache.ObjectReader reader)
    {
        // The bytes around the destination must stay as they are.
        ByteBuffer destination = ByteBuffer.wrap(new byte[length + 2], 1, length);
        while (destination.hasRemaining()) {
            int before = destination.position();
            int read = cache.read(KEY, OBJECT.length, position + before - 1, destination, QUERY_ID, reader);
            assertThat(read).isPositive().isEqualTo(destination.position() - before);
        }
        assertThat(destination.array()[0]).isZero();
        assertThat(destination.array()[length + 1]).isZero();
        return Arrays.copyOfRange(destination.array(), 1, length + 1);
    }

    private void readObject(long position, ByteBuffer destination)
    {
        gets.add(new Get(position, destination.remaining()));
        destination.put(OBJECT, toIntExact(position), destination.remaining());
    }

    /// Reserve and give back space for spill that the disk has only without some of the blocks.
    private void reclaim(Path path, long bytes)
    {
        // The disk space manager looks at the disk again.
        ticker.increment(1, SECONDS);
        try (DiskSpaceReservationAccount spill = disks.openAccount(path)) {
            CompletableFuture<Boolean> reservation = spill.reserve(bytes);
            assertThat(reservation).isNotDone();
            runTasks();
            assertThat(reservation).isCompletedWithValue(true);
        }
    }

    private void runTasks()
    {
        for (Runnable task = tasks.poll(); task != null; task = tasks.poll()) {
            task.run();
        }
    }

    private TestingDiskDevice resolveDevice(Path path)
    {
        if (path.equals(otherSpillPath)) {
            return otherDisk;
        }
        return disk;
    }

    private static FutureTask<byte[]> start(Callable<byte[]> reader)
    {
        FutureTask<byte[]> task = new FutureTask<>(reader);
        Thread.ofPlatform().daemon().start(task);
        return task;
    }
}
