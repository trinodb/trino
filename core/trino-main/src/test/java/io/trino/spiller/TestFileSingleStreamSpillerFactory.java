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
package io.trino.spiller;

import com.google.common.base.Ticker;
import com.google.common.collect.AbstractIterator;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.io.Closer;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.UncheckedExecutionException;
import io.airlift.testing.TestingTicker;
import io.airlift.units.DataSize;
import io.trino.disk.LocalDiskSpaceManager;
import io.trino.disk.TestingDiskDevice;
import io.trino.spi.Page;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.disk.DiskSpaceCacheAccount;
import io.trino.spi.disk.DiskSpaceManager;
import io.trino.spi.disk.DiskSpaceReservationAccount;
import io.trino.spi.disk.ReclaimableDiskCache;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.MoreFiles.listFiles;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static com.google.common.util.concurrent.Futures.getUnchecked;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.disk.LocalDiskSpaceManager.REFRESH_INTERVAL;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spiller.FileSingleStreamSpiller.DISK_EXTENT;
import static io.trino.spiller.FileSingleStreamSpillerFactory.SPILL_FILE_PREFIX;
import static io.trino.spiller.FileSingleStreamSpillerFactory.SPILL_FILE_SUFFIX;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.nio.file.Files.setPosixFilePermissions;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
public class TestFileSingleStreamSpillerFactory
{
    private Closer closer;
    private ListeningExecutorService executor;
    private File spillPath1;
    private File spillPath2;

    @BeforeEach
    public void setUp()
            throws IOException
    {
        closer = Closer.create();
        executor = MoreExecutors.listeningDecorator(Executors.newCachedThreadPool());
        closer.register(() -> executor.shutdownNow());
        spillPath1 = Files.createTempDirectory("tmp_spill_path1").toFile();
        closer.register(() -> deleteRecursively(spillPath1.toPath(), ALLOW_INSECURE));
        spillPath2 = Files.createTempDirectory("tmp_spill_path2").toFile();
        closer.register(() -> deleteRecursively(spillPath2.toPath(), ALLOW_INSECURE));
    }

    @AfterEach
    public void tearDown()
            throws Exception
    {
        closer.close();
        closer = null;
    }

    @Test
    public void testDistributesSpillOverPaths()
            throws Exception
    {
        List<Type> types = ImmutableList.of(BIGINT);
        List<Path> spillPaths = ImmutableList.of(spillPath1.toPath(), spillPath2.toPath());
        FileSingleStreamSpillerFactory spillerFactory = spillerFactoryFactory(spillPaths);

        assertThat(listFiles(spillPath1.toPath())).isEmpty();
        assertThat(listFiles(spillPath2.toPath())).isEmpty();

        Page page = buildPage();
        List<SingleStreamSpiller> spillers = new ArrayList<>();
        for (int i = 0; i < 10; ++i) {
            SingleStreamSpiller singleStreamSpiller = spillerFactory.create(types, _ -> {}, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"));
            getUnchecked(singleStreamSpiller.spill(page));
            spillers.add(singleStreamSpiller);
        }
        assertThat(listFiles(spillPath1.toPath())).hasSize(5);
        assertThat(listFiles(spillPath2.toPath())).hasSize(5);

        spillers.forEach(SingleStreamSpiller::close);
        assertThat(listFiles(spillPath1.toPath())).isEmpty();
        assertThat(listFiles(spillPath2.toPath())).isEmpty();
    }

    @Test
    public void testDistributesSpillOverPathsBadDisk()
            throws Exception
    {
        List<Type> types = ImmutableList.of(BIGINT);
        List<Path> spillPaths = ImmutableList.of(spillPath1.toPath(), spillPath2.toPath());
        FileSingleStreamSpillerFactory spillerFactory = spillerFactoryFactory(spillPaths);

        assertThat(listFiles(spillPath1.toPath())).isEmpty();
        assertThat(listFiles(spillPath2.toPath())).isEmpty();

        // Set first spiller path to read-only after initialization to emulate a disk failing during runtime
        setPosixFilePermissions(spillPath1.toPath(), ImmutableSet.of(PosixFilePermission.OWNER_READ));

        Page page = buildPage();
        List<SingleStreamSpiller> spillers = new ArrayList<>();
        int numberOfSpills = 10;
        for (int i = 0; i < numberOfSpills; ++i) {
            SingleStreamSpiller singleStreamSpiller = spillerFactory.create(types, _ -> {}, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"));
            getUnchecked(singleStreamSpiller.spill(page));
            spillers.add(singleStreamSpiller);
        }

        // bad disk should receive no spills, with the good disk taking the remainder
        assertThat(listFiles(spillPath1.toPath())).isEmpty();
        assertThat(listFiles(spillPath2.toPath())).hasSize(numberOfSpills);

        spillers.forEach(SingleStreamSpiller::close);
        assertThat(listFiles(spillPath1.toPath())).isEmpty();
        assertThat(listFiles(spillPath2.toPath())).isEmpty();
    }

    @Test
    public void testDistributesSpillOverPathsRemovedDisk()
            throws Exception
    {
        List<Type> types = ImmutableList.of(BIGINT);
        Path removedSpillPath = spillPath1.toPath().resolve("removed");
        Path healthySpillPath = spillPath2.toPath().resolve("healthy");
        FileSingleStreamSpillerFactory spillerFactory = spillerFactoryFactory(ImmutableList.of(removedSpillPath, healthySpillPath));

        // Remove first spill path after initialization to emulate a spill directory disappearing during runtime
        deleteRecursively(removedSpillPath, ALLOW_INSECURE);

        Page page = buildPage();
        List<SingleStreamSpiller> spillers = new ArrayList<>();
        int numberOfSpills = 10;
        for (int i = 0; i < numberOfSpills; ++i) {
            SingleStreamSpiller singleStreamSpiller = spillerFactory.create(types, _ -> {}, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"));
            getUnchecked(singleStreamSpiller.spill(page));
            spillers.add(singleStreamSpiller);
        }

        // the removed path receives no spills, so the healthy path takes every one
        assertThat(listFiles(healthySpillPath)).hasSize(numberOfSpills);

        spillers.forEach(SingleStreamSpiller::close);
        assertThat(listFiles(healthySpillPath)).isEmpty();

        // spilling fails only when no spill path is usable, and reports why
        deleteRecursively(healthySpillPath, ALLOW_INSECURE);
        assertThatThrownBy(() -> spillerFactory.create(types, _ -> {}, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test")))
                .hasMessage("No free or healthy space available for spill")
                .satisfies(exception -> assertThat(exception.getSuppressed()).hasSize(2).allMatch(NoSuchFileException.class::isInstance));

        // a recreated read-only spill path has readable free space again, but is still not usable
        Files.createDirectory(removedSpillPath);
        setPosixFilePermissions(removedSpillPath, ImmutableSet.of(PosixFilePermission.OWNER_READ));
        assertThatThrownBy(() -> spillerFactory.create(types, _ -> {}, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test")))
                .hasMessage("No free or healthy space available for spill")
                .satisfies(exception -> assertThat(exception.getSuppressed()).hasSize(1).allMatch(NoSuchFileException.class::isInstance));
    }

    private Page buildPage()
    {
        BlockBuilder col1 = BIGINT.createFixedSizeBlockBuilder(1);
        BIGINT.writeLong(col1, 42);
        return new Page(col1.build());
    }

    @Test
    public void throwsIfNoDiskSpace()
    {
        List<Type> types = ImmutableList.of(BIGINT);
        List<Path> spillPaths = ImmutableList.of(spillPath1.toPath(), spillPath2.toPath());
        FileSingleStreamSpillerFactory spillerFactory = spillerFactoryFactory(spillPaths, 0.0);

        assertThatThrownBy(() -> spillerFactory.create(types, _ -> {}, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test")))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("No free or healthy space available for spill");
    }

    @Test
    public void throwIfNoSpillPaths()
    {
        List<Path> spillPaths = ImmutableList.of();
        List<Type> types = ImmutableList.of(BIGINT);
        FileSingleStreamSpillerFactory spillerFactory = spillerFactoryFactory(spillPaths);

        assertThatThrownBy(() -> spillerFactory.create(types, _ -> {}, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test")))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("No spill paths configured");
    }

    @Test
    public void testCleanupOldSpillFiles()
            throws Exception
    {
        List<Path> spillPaths = ImmutableList.of(spillPath1.toPath(), spillPath2.toPath());
        spillPath1.mkdirs();
        spillPath2.mkdirs();

        Files.createTempFile(spillPath1.toPath(), SPILL_FILE_PREFIX, SPILL_FILE_SUFFIX);
        Files.createTempFile(spillPath1.toPath(), SPILL_FILE_PREFIX, SPILL_FILE_SUFFIX);
        Files.createTempFile(spillPath1.toPath(), SPILL_FILE_PREFIX, "blah");
        Files.createTempFile(spillPath2.toPath(), SPILL_FILE_PREFIX, SPILL_FILE_SUFFIX);
        Files.createTempFile(spillPath2.toPath(), "blah", SPILL_FILE_SUFFIX);
        Files.createTempFile(spillPath2.toPath(), "blah", "blah");

        assertThat(listFiles(spillPath1.toPath())).hasSize(3);
        assertThat(listFiles(spillPath2.toPath())).hasSize(3);

        FileSingleStreamSpillerFactory spillerFactory = spillerFactoryFactory(spillPaths);
        spillerFactory.cleanupOldSpillFiles();

        assertThat(listFiles(spillPath1.toPath())).hasSize(1);
        assertThat(listFiles(spillPath2.toPath())).hasSize(2);
    }

    @Test
    public void testCacheInvalidatedOnBadDisk()
            throws Exception
    {
        List<Type> types = ImmutableList.of(BIGINT);
        List<Path> spillPaths = ImmutableList.of(spillPath1.toPath(), spillPath2.toPath());

        FileSingleStreamSpillerFactory spillerFactory = spillerFactoryFactory(spillPaths);

        assertThat(listFiles(spillPath1.toPath())).isEmpty();
        assertThat(listFiles(spillPath2.toPath())).isEmpty();

        Page page = buildPage();
        List<SingleStreamSpiller> spillers = new ArrayList<>();

        SingleStreamSpiller singleStreamSpiller = spillerFactory.create(types, _ -> {}, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"));
        getUnchecked(singleStreamSpiller.spill(page));
        spillers.add(singleStreamSpiller);

        SingleStreamSpiller singleStreamSpiller2 = spillerFactory.create(types, _ -> {}, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"));
        // Set second spiller path to read-only after initialization to emulate a disk failing during runtime
        setPosixFilePermissions(spillPath2.toPath(), ImmutableSet.of(PosixFilePermission.OWNER_READ));

        assertThatThrownBy(() -> getUnchecked(singleStreamSpiller2.spill(page)))
                .isInstanceOf(UncheckedExecutionException.class)
                .hasMessageContaining("Failed to spill pages");
        spillers.add(singleStreamSpiller2);

        assertThat(spillerFactory.getSpillPathCacheSize())
                .describedAs("cache still contains entries")
                .isEqualTo(0);

        // restore permissions to allow cleanup
        setPosixFilePermissions(spillPath2.toPath(), ImmutableSet.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE, PosixFilePermission.OWNER_EXECUTE));
        spillers.forEach(SingleStreamSpiller::close);
        assertThat(listFiles(spillPath1.toPath())).isEmpty();
        assertThat(listFiles(spillPath2.toPath())).isEmpty();
    }

    @Test
    public void testCacheFull()
            throws Exception
    {
        List<Type> types = ImmutableList.of(BIGINT);
        List<Path> spillPaths = ImmutableList.of(spillPath1.toPath(), spillPath2.toPath());

        FileSingleStreamSpillerFactory spillerFactory = spillerFactoryFactory(spillPaths);

        assertThat(listFiles(spillPath1.toPath())).isEmpty();
        assertThat(listFiles(spillPath2.toPath())).isEmpty();

        Page page = buildPage();
        List<SingleStreamSpiller> spillers = new ArrayList<>();

        SingleStreamSpiller singleStreamSpiller = spillerFactory.create(types, _ -> {}, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"));
        getUnchecked(singleStreamSpiller.spill(page));
        spillers.add(singleStreamSpiller);

        SingleStreamSpiller singleStreamSpiller2 = spillerFactory.create(types, _ -> {}, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"));
        getUnchecked(singleStreamSpiller2.spill(page));
        spillers.add(singleStreamSpiller2);

        assertThat(spillerFactory.getSpillPathCacheSize())
                .describedAs("cache contains no entries")
                .isEqualTo(2);

        spillers.forEach(SingleStreamSpiller::close);
        assertThat(listFiles(spillPath1.toPath())).isEmpty();
        assertThat(listFiles(spillPath2.toPath())).isEmpty();
    }

    @Test
    public void testSpillReclaimsCacheAndDestroyReleasesDiskSpace()
            throws Exception
    {
        long diskBytes = DataSize.of(64, MEGABYTE).toBytes();
        TestingDiskDevice device = new TestingDiskDevice(diskBytes);
        AtomicLong cachedBytes = new AtomicLong(diskBytes);
        device.track(cachedBytes::get);
        LocalDiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());
        BlockingQueue<Long> reclaimRequests = new LinkedBlockingQueue<>();
        CompletableFuture<Void> reclaim = new CompletableFuture<>();
        DiskSpaceCacheAccount cache = diskSpaceManager.createCacheAccount("cache", spillPath1.toPath(), Long.MAX_VALUE, new ReclaimableDiskCache()
        {
            @Override
            public long getUsedBytes()
            {
                return cachedBytes.get();
            }

            @Override
            public CompletableFuture<Void> reclaim(long bytes)
            {
                reclaimRequests.add(bytes);
                return reclaim;
            }
        });
        FileSingleStreamSpillerFactory spillerFactory = spillerFactoryFactory(diskSpaceManager, ImmutableList.of(spillPath1.toPath(), spillPath2.toPath()), 1.0);

        SingleStreamSpiller spiller = spillerFactory.create(ImmutableList.of(BIGINT), _ -> {}, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"));
        // the spill waits until the cache gives the space back
        ListenableFuture<DataSize> spill = spiller.spill(buildPage());
        Long reclaimRequest = reclaimRequests.poll(10, SECONDS);
        assertThat(reclaimRequest).isNotNull().isLessThan(DISK_EXTENT.toBytes());
        assertThat(spill).isNotDone();
        assertThat(cache.getAllowedBytes()).isEqualTo(diskBytes - reclaimRequest);

        cachedBytes.addAndGet(-reclaimRequest);
        reclaim.complete(null);
        spill.get(10, SECONDS);
        assertThat(reclaimRequests).isEmpty();
        // the finished spill keeps only the bytes it wrote
        assertThat(cache.getAllowedBytes()).isEqualTo(diskBytes - reclaimRequest);

        spillerFactory.destroy();
        assertThat(cache.getAllowedBytes()).isEqualTo(diskBytes);
        spiller.close();
    }

    @Test
    public void testPrefersPathWithRoomForAnExtent()
            throws Exception
    {
        ImmutableMap<Path, TestingDiskDevice> devices = ImmutableMap.of(
                spillPath1.toPath(), new TestingDiskDevice(DataSize.of(1, MEGABYTE).toBytes()),
                spillPath2.toPath(), new TestingDiskDevice(DataSize.of(64, MEGABYTE).toBytes()));
        LocalDiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(devices::get, Ticker.systemTicker());
        FileSingleStreamSpillerFactory spillerFactory = spillerFactoryFactory(diskSpaceManager, ImmutableList.of(spillPath1.toPath(), spillPath2.toPath()), 1.0);

        List<SingleStreamSpiller> spillers = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            spillers.add(spillerFactory.create(ImmutableList.of(BIGINT), _ -> {}, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test")));
        }
        assertThat(listFiles(spillPath1.toPath())).isEmpty();
        assertThat(listFiles(spillPath2.toPath())).hasSize(3);
        spillers.forEach(SingleStreamSpiller::close);
    }

    @Test
    public void testUnreadableDeviceFailsSpillAndInvalidatesHealthCache()
            throws Exception
    {
        ImmutableMap<Path, TestingDiskDevice> devices = ImmutableMap.of(
                spillPath1.toPath(), new TestingDiskDevice(DataSize.of(64, MEGABYTE).toBytes()),
                spillPath2.toPath(), new TestingDiskDevice(DataSize.of(64, MEGABYTE).toBytes()));
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(devices::get, ticker);
        FileSingleStreamSpillerFactory spillerFactory = spillerFactoryFactory(diskSpaceManager, ImmutableList.of(spillPath1.toPath(), spillPath2.toPath()), 1.0);

        List<SingleStreamSpiller> spillers = new ArrayList<>();
        SingleStreamSpiller spiller = spillerFactory.create(ImmutableList.of(BIGINT), _ -> {}, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"));
        spillers.add(spiller);
        assertThat(listFiles(spillPath1.toPath())).hasSize(1);
        assertThat(spillerFactory.getSpillPathCacheSize()).isEqualTo(1);

        devices.get(spillPath1.toPath()).setUnreadable(true);
        ticker.increment(REFRESH_INTERVAL.toMillis(), MILLISECONDS);
        assertTrinoExceptionThrownBy(() -> getFutureValue(spiller.spill(buildPage())))
                .hasErrorCode(GENERIC_INTERNAL_ERROR)
                .hasMessage("Failed to spill pages")
                .hasRootCauseMessage("Unreadable device");
        assertThat(spillerFactory.getSpillPathCacheSize()).isEqualTo(0);

        // later spillers go to the path whose device is readable
        for (int i = 0; i < 2; i++) {
            spillers.add(spillerFactory.create(ImmutableList.of(BIGINT), _ -> {}, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test")));
        }
        assertThat(listFiles(spillPath1.toPath())).hasSize(1);
        assertThat(listFiles(spillPath2.toPath())).hasSize(2);
        spillers.forEach(SingleStreamSpiller::close);
    }

    @Test
    public void testCreatesSpillerOnPathWithOnlyPooledBytes()
            throws Exception
    {
        TestingDiskDevice device = new TestingDiskDevice(DISK_EXTENT.toBytes());
        LocalDiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, new TestingTicker());
        FileSingleStreamSpillerFactory spillerFactory = spillerFactoryFactory(diskSpaceManager, ImmutableList.of(spillPath1.toPath()), 1.0);
        DiskSpaceReservationAccount probe = diskSpaceManager.createReservationAccount("probe", spillPath1.toPath(), 1.0);

        CountDownLatch pagesWritten = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        Iterator<Page> pages = new AbstractIterator<>()
        {
            private int position;

            @Override
            protected Page computeNext()
            {
                position++;
                if (position <= 2) {
                    return buildPage();
                }
                // both pages are written
                pagesWritten.countDown();
                awaitUninterruptibly(resume);
                return endOfData();
            }
        };
        SingleStreamSpiller firstSpiller = spillerFactory.create(ImmutableList.of(BIGINT), _ -> {}, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"));
        ListenableFuture<DataSize> firstSpill = firstSpiller.spill(pages);
        try {
            assertThat(pagesWritten.await(10, SECONDS)).isTrue();
            // the extent of the first spill holds the whole budget
            assertThat(probe.getAvailableBytes()).isEqualTo(0);
            SingleStreamSpiller secondSpiller = spillerFactory.create(ImmutableList.of(BIGINT), _ -> {}, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"));
            getFutureValue(secondSpiller.spill(buildPage()));
            secondSpiller.close();
        }
        finally {
            resume.countDown();
        }
        getFutureValue(firstSpill);
        firstSpiller.close();
        probe.close();
    }

    private FileSingleStreamSpillerFactory spillerFactoryFactory(List<Path> paths)
    {
        return spillerFactoryFactory(paths, 1.0);
    }

    private FileSingleStreamSpillerFactory spillerFactoryFactory(List<Path> paths, Double maxUsedSpaceThreshold)
    {
        return spillerFactoryFactory(new LocalDiskSpaceManager(), paths, maxUsedSpaceThreshold);
    }

    private FileSingleStreamSpillerFactory spillerFactoryFactory(DiskSpaceManager diskSpaceManager, List<Path> paths, Double maxUsedSpaceThreshold)
    {
        return new FileSingleStreamSpillerFactory(
                executor, // shut down by destroy() on the spiller factory or by the closer
                TESTING_BLOCK_ENCODING_SERDE,
                new SpillerStats(),
                diskSpaceManager,
                paths,
                1,
                maxUsedSpaceThreshold,
                NONE,
                false);
    }
}
