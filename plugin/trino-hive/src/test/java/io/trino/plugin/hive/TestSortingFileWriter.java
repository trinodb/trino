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
package io.trino.plugin.hive;

import com.google.common.collect.ImmutableList;
import io.airlift.testing.TestingTicker;
import io.airlift.units.DataSize;
import io.trino.disk.LocalDiskSpaceManager;
import io.trino.disk.TestingDiskDevice;
import io.trino.disk.TestingReclaimableDiskCache;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.local.LocalFileSystem;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.operator.PagesIndex;
import io.trino.operator.PagesIndexPageSorter;
import io.trino.spi.Page;
import io.trino.spi.PageSorter;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.disk.DiskSpaceCacheAccount;
import io.trino.spi.disk.DiskSpaceManager;
import io.trino.spi.disk.DiskSpaceReservationAccount;
import io.trino.spi.disk.ReclaimableDiskCache;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_WRITER_DATA_ERROR;
import static io.trino.plugin.hive.HiveTestUtils.PAGE_SORTER;
import static io.trino.spi.StandardErrorCode.GENERIC_INSUFFICIENT_RESOURCES;
import static io.trino.spi.connector.ConnectorPageSink.NOT_BLOCKED;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;

final class TestSortingFileWriter
{
    private static final Location TEMP_DIRECTORY = Location.of("memory:///temp/");
    private static final long DISK_BYTES = DataSize.of(64, MEGABYTE).toBytes();

    @TempDir
    private Path tempDirectory;

    private final TestingDiskDevice device = new TestingDiskDevice(DISK_BYTES);
    private final TestingTicker ticker = new TestingTicker();
    private final LocalDiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, ticker);
    private final TrackingDiskSpaceManager writerDiskSpaceManager = new TrackingDiskSpaceManager(diskSpaceManager);

    @Test
    void testRollbackReleasesMemoryAndDeletesTempFiles()
            throws IOException
    {
        testRollbackReleasesMemoryAndDeletesTempFiles(PAGE_SORTER);
        testRollbackReleasesMemoryAndDeletesTempFiles(new PagesIndexPageSorter(new PagesIndex.TestingFactory(false)));
    }

    private static void testRollbackReleasesMemoryAndDeletesTempFiles(PageSorter pageSorter)
            throws IOException
    {
        TrinoFileSystem fileSystem = new MemoryFileSystem();
        SortingFileWriter writer = new SortingFileWriter(
                fileSystem,
                TEMP_DIRECTORY.appendPath("sort"),
                new NoOpFileWriter(),
                DataSize.of(1, MEGABYTE),
                100,
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                ImmutableList.of(ASC_NULLS_FIRST),
                pageSorter,
                new TypeOperators(),
                ImmutableList.of(),
                Optional.empty(),
                new LocalDiskSpaceManager());
        long emptyMemoryUsage = writer.getMemoryUsage();

        for (int i = 0; i < 100; i++) {
            writer.appendRows(createPage(10_000));
        }
        assertThat(writer.getMemoryUsage()).isGreaterThan(emptyMemoryUsage);
        assertThat(listFiles(fileSystem)).isNotEmpty();

        writer.rollback();

        assertThat(writer.getMemoryUsage()).isEqualTo(emptyMemoryUsage);
        assertThat(listFiles(fileSystem)).isEmpty();
    }

    @Test
    void testTempFilesReserveDiskSpace()
    {
        device.track(this::stagingBytes);
        SortingFileWriter writer = createWriter();
        try (DiskSpaceReservationAccount probe = probeAccount()) {
            for (int i = 0; i < 20; i++) {
                writer.appendRows(createRandomPage(10_000));
            }
            long tempBytes = stagingBytes();
            assertThat(tempBytes).isGreaterThan(writer.getMemoryUsage());
            refreshDiskSpace();
            // the files are charged once, next to the reservation of the next flush
            assertThat(probe.getAvailableBytes()).isBetween(DISK_BYTES - tempBytes - writer.getMemoryUsage(), DISK_BYTES - tempBytes);
            assertThat(writerDiskSpaceManager.openAccounts()).isEqualTo(1);

            writer.commit();

            assertThat(stagingFiles()).isEmpty();
            assertThat(writerDiskSpaceManager.openAccounts()).isZero();
            refreshDiskSpace();
            assertThat(probe.getAvailableBytes()).isEqualTo(DISK_BYTES);
        }
    }

    @Test
    void testRollbackReleasesDiskSpace()
    {
        SortingFileWriter writer = createWriter();
        try (DiskSpaceReservationAccount probe = probeAccount()) {
            for (int i = 0; i < 20; i++) {
                writer.appendRows(createPage(10_000));
            }
            assertThat(stagingBytes()).isGreaterThan(0);
            assertThat(probe.getAvailableBytes()).isLessThan(DISK_BYTES);

            writer.rollback();

            assertThat(stagingFiles()).isEmpty();
            assertThat(writerDiskSpaceManager.openAccounts()).isZero();
            assertThat(probe.getAvailableBytes()).isEqualTo(DISK_BYTES);
        }
    }

    @Test
    void testFlushFailsWhenDiskBudgetIsExhausted()
    {
        SortingFileWriter writer = createWriter();
        try (DiskSpaceReservationAccount probe = probeAccount()) {
            assertThat(probe.reserve(DISK_BYTES - DataSize.of(1, KILOBYTE).toBytes())).isCompletedWithValue(true);

            assertTrinoExceptionThrownBy(() -> {
                for (int i = 0; i < 20; i++) {
                    writer.appendRows(createPage(10_000));
                }
            })
                    .hasErrorCode(GENERIC_INSUFFICIENT_RESOURCES)
                    .hasMessageContaining("Disk space budget refused");
            assertThat(stagingFiles()).isEmpty();

            writer.rollback();
        }
    }

    @Test
    void testFlushFailsWhenDeviceCannotBeRead()
    {
        SortingFileWriter writer = createWriter();
        writer.appendRows(createPage(10_000));
        device.setUnreadable(true);
        refreshDiskSpace();

        assertTrinoExceptionThrownBy(() -> {
            for (int i = 0; i < 20; i++) {
                writer.appendRows(createPage(10_000));
            }
        })
                .hasErrorCode(HIVE_WRITER_DATA_ERROR)
                .hasMessageContaining("Failed to reserve disk space for sorted write temporary files")
                .hasCauseInstanceOf(IOException.class);

        writer.rollback();
        assertThat(stagingFiles()).isEmpty();
        assertThat(writerDiskSpaceManager.openAccounts()).isZero();
    }

    @Test
    void testMergeFailsWhenDiskBudgetIsExhausted()
    {
        SortingFileWriter writer = createWriter(2);
        try (DiskSpaceReservationAccount probe = probeAccount()) {
            for (int i = 0; i < 20; i++) {
                writer.appendRows(createRandomPage(10_000));
            }
            // the last flush fits in the space left for it and the first merge does not
            writer.appendRows(createRandomPage(1));
            long flushedBytes = stagingBytes();
            long probeBytes = probe.getAvailableBytes() - writer.getMemoryUsage();
            assertThat(probe.reserve(probeBytes)).isCompletedWithValue(true);

            assertTrinoExceptionThrownBy(writer::commit)
                    .hasErrorCode(GENERIC_INSUFFICIENT_RESOURCES)
                    .hasMessageContaining("Disk space budget refused");
            assertThat(stagingBytes()).isGreaterThan(flushedBytes);
            writer.rollback();

            assertThat(stagingFiles()).isEmpty();
            probe.releaseReserved(probeBytes);
            assertThat(probe.getAvailableBytes()).isEqualTo(DISK_BYTES);
        }
    }

    @Test
    void testUnwrittenReservationDoesNotHideForeignBytes()
    {
        long foreignBytes = DISK_BYTES / 4;
        device.setForeign(foreignBytes);
        try (DiskSpaceReservationAccount probe = probeAccount()) {
            List<Long> availableBytes = new ArrayList<>();
            TrinoFileSystem fileSystem = new LocalFileSystem(Path.of("/"))
            {
                @Override
                public TrinoOutputFile newOutputFile(Location location)
                {
                    refreshDiskSpace();
                    availableBytes.add(probe.getAvailableBytes());
                    return super.newOutputFile(location);
                }
            };
            SortingFileWriter writer = createWriter(fileSystem, 100);
            // the second page flushes the first one
            writer.appendRows(createPage(10_000));
            writer.appendRows(createPage(10_000));

            assertThat(availableBytes).isNotEmpty().allMatch(bytes -> bytes < DISK_BYTES - foreignBytes);
            writer.rollback();
        }
    }

    @Test
    void testRollbackDeletesInputsOfFailedMerge()
            throws IOException
    {
        SortingFileWriter writer = createWriter(2);
        try (DiskSpaceReservationAccount probe = probeAccount()) {
            for (int i = 0; i < 20; i++) {
                writer.appendRows(createPage(10_000));
            }
            try (Stream<Path> files = Files.list(stagingDirectory())) {
                Files.delete(files.findFirst().orElseThrow());
            }

            assertTrinoExceptionThrownBy(writer::commit).hasErrorCode(HIVE_WRITER_DATA_ERROR);
            writer.rollback();

            assertThat(stagingFiles()).isEmpty();
            assertThat(probe.getAvailableBytes()).isEqualTo(DISK_BYTES);
        }
    }

    @Test
    void testBlockedWhileCacheReclaimsDiskSpace()
    {
        TestingReclaimableDiskCache cache = new TestingReclaimableDiskCache(device, DISK_BYTES);
        try (DiskSpaceCacheAccount _ = diskSpaceManager.createCacheAccount("cache", stagingDirectory(), DISK_BYTES, cache)) {
            SortingFileWriter writer = createWriter();
            writer.appendRows(createPage(10_000));
            CompletableFuture<?> blocked = writer.isBlocked();
            assertThat(blocked).isNotDone();
            assertThat(cache.pendingReclaims()).isEqualTo(1);

            cache.completeReclaims();
            assertThat(blocked).isCompleted();
            assertThat(writer.isBlocked()).isDone();
            writer.appendRows(createPage(10_000));
            assertThat(stagingBytes()).isGreaterThan(0);
            writer.rollback();
        }
    }

    @Test
    void testRollbackWhileBlockedOnDiskSpace()
    {
        TestingReclaimableDiskCache cache = new TestingReclaimableDiskCache(device, DISK_BYTES);
        try (DiskSpaceCacheAccount _ = diskSpaceManager.createCacheAccount("cache", stagingDirectory(), DISK_BYTES, cache);
                DiskSpaceReservationAccount probe = probeAccount()) {
            SortingFileWriter writer = createWriter();
            writer.appendRows(createPage(10_000));
            CompletableFuture<?> blocked = writer.isBlocked();
            assertThat(blocked).isNotDone();

            writer.rollback();
            assertThat(blocked).isCompleted();
            assertThat(writerDiskSpaceManager.openAccounts()).isZero();
            assertThat(stagingFiles()).isEmpty();

            cache.completeReclaims();
            refreshDiskSpace();
            assertThat(probe.getAvailableBytes()).isEqualTo(DISK_BYTES);
        }
    }

    @Test
    void testRefusedFlushDiskSpaceIsRequestedAgain()
    {
        SortingFileWriter writer = createWriter();
        try (DiskSpaceReservationAccount probe = probeAccount()) {
            assertThat(probe.reserve(DISK_BYTES)).isCompletedWithValue(true);
            writer.appendRows(createPage(10_000));
            assertThat(writer.isBlocked()).isDone();

            probe.releaseReserved(DISK_BYTES);
            writer.appendRows(createPage(10_000));
            assertThat(stagingFiles()).hasSize(1);
            writer.rollback();
        }
    }

    @Test
    void testPrepareCommitWaitsForFlushDiskSpace()
    {
        TestingReclaimableDiskCache cache = new TestingReclaimableDiskCache(device, DISK_BYTES);
        try (DiskSpaceCacheAccount _ = diskSpaceManager.createCacheAccount("cache", stagingDirectory(), DISK_BYTES, cache)) {
            SortingFileWriter writer = createWriterWaitingForFlushDiskSpace(cache);
            CompletableFuture<?> blocked = writer.prepareCommit();
            assertThat(blocked).isNotDone();
            assertThat(stagingFiles()).hasSize(1);

            cache.completeReclaims();
            assertThat(blocked).isCompleted();
            assertThat(writer.prepareCommit()).isSameAs(NOT_BLOCKED);
            assertThat(stagingFiles()).hasSize(2);
            assertThat(cache.pendingReclaims()).isZero();

            writer.commit();
            assertThat(stagingFiles()).isEmpty();
            assertThat(writerDiskSpaceManager.openAccounts()).isZero();
        }
    }

    @Test
    void testPrepareCommitWaitsForMergeDiskSpace()
    {
        SortingFileWriter writer = createWriter(2);
        for (int i = 0; i < 5; i++) {
            writer.appendRows(createRandomPage(10_000));
        }
        assertThat(stagingFiles()).hasSize(4);

        TestingReclaimableDiskCache cache = new TestingReclaimableDiskCache(device, DISK_BYTES);
        try (DiskSpaceCacheAccount _ = diskSpaceManager.createCacheAccount("cache", stagingDirectory(), DISK_BYTES, cache)) {
            refreshDiskSpace();
            int waits = 0;
            CompletableFuture<?> blocked = writer.prepareCommit();
            while (!blocked.isDone()) {
                assertThat(cache.pendingReclaims()).isEqualTo(1);
                cache.completeReclaims();
                // a wait can span more than one reclaim
                if (blocked.isDone()) {
                    blocked = writer.prepareCommit();
                    waits++;
                }
            }
            assertThat(blocked).isSameAs(NOT_BLOCKED);
            assertThat(waits).isPositive();
            assertThat(stagingFiles()).hasSize(2);
            assertThat(writer.getWrittenBytes()).isEqualTo(stagingBytes());

            writer.commit();
            assertThat(stagingFiles()).isEmpty();
            assertThat(writerDiskSpaceManager.openAccounts()).isZero();
        }
    }

    @Test
    void testPrepareCommitFailsWhenDiskBudgetIsExhausted()
    {
        SortingFileWriter writer = createWriter();
        try (DiskSpaceReservationAccount probe = probeAccount()) {
            writer.appendRows(createPage(10_000));
            assertThat(probe.reserve(probe.getAvailableBytes())).isCompletedWithValue(true);
            writer.appendRows(createPage(10_000));
            assertThat(stagingFiles()).hasSize(1);

            assertTrinoExceptionThrownBy(writer::prepareCommit)
                    .hasErrorCode(GENERIC_INSUFFICIENT_RESOURCES)
                    .hasMessageContaining("Disk space budget refused");
            writer.rollback();
            assertThat(stagingFiles()).isEmpty();
            assertThat(writerDiskSpaceManager.openAccounts()).isZero();
        }
    }

    @Test
    void testRollbackWhilePrepareCommitWaitsForDiskSpace()
    {
        TestingReclaimableDiskCache cache = new TestingReclaimableDiskCache(device, DISK_BYTES);
        try (DiskSpaceCacheAccount _ = diskSpaceManager.createCacheAccount("cache", stagingDirectory(), DISK_BYTES, cache)) {
            SortingFileWriter writer = createWriterWaitingForFlushDiskSpace(cache);
            CompletableFuture<?> blocked = writer.prepareCommit();
            assertThat(blocked).isNotDone();

            writer.rollback();
            assertThat(blocked).isCompleted();
            assertThat(stagingFiles()).isEmpty();
            assertThat(writerDiskSpaceManager.openAccounts()).isZero();
        }
    }

    // Returns a writer with one temporary file whose next flush waits for the cache to give up space
    private SortingFileWriter createWriterWaitingForFlushDiskSpace(TestingReclaimableDiskCache cache)
    {
        SortingFileWriter writer = createWriter();
        writer.appendRows(createPage(10_000));
        cache.completeReclaims();
        writer.appendRows(createPage(10_000));
        assertThat(stagingFiles()).hasSize(1);
        assertThat(writer.isBlocked()).isNotDone();
        return writer;
    }

    private SortingFileWriter createWriter()
    {
        return createWriter(100);
    }

    private SortingFileWriter createWriter(int maxOpenTempFiles)
    {
        return createWriter(new LocalFileSystem(Path.of("/")), maxOpenTempFiles);
    }

    private SortingFileWriter createWriter(TrinoFileSystem fileSystem, int maxOpenTempFiles)
    {
        return new SortingFileWriter(
                fileSystem,
                Location.of("local://" + stagingDirectory().resolve("sort")),
                new NoOpFileWriter(),
                DataSize.of(64, KILOBYTE),
                maxOpenTempFiles,
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                ImmutableList.of(ASC_NULLS_FIRST),
                PAGE_SORTER,
                new TypeOperators(),
                ImmutableList.of(),
                Optional.of(stagingDirectory()),
                writerDiskSpaceManager);
    }

    private DiskSpaceReservationAccount probeAccount()
    {
        return diskSpaceManager.createReservationAccount("probe", stagingDirectory(), 1.0);
    }

    private void refreshDiskSpace()
    {
        ticker.increment(LocalDiskSpaceManager.REFRESH_INTERVAL.toMillis(), MILLISECONDS);
    }

    private Path stagingDirectory()
    {
        return tempDirectory.resolve("staging");
    }

    private long stagingBytes()
    {
        try {
            long bytes = 0;
            for (Path file : stagingFiles()) {
                bytes += Files.size(file);
            }
            return bytes;
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private List<Path> stagingFiles()
    {
        if (!Files.isDirectory(stagingDirectory())) {
            return ImmutableList.of();
        }
        try (Stream<Path> files = Files.list(stagingDirectory())) {
            return files.collect(toImmutableList());
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Page createPage(int positionCount)
    {
        long[] values = new long[positionCount];
        for (int i = 0; i < positionCount; i++) {
            values[i] = positionCount - i;
        }
        return new Page(new LongArrayBlock(positionCount, Optional.empty(), values));
    }

    private static Page createRandomPage(int positionCount)
    {
        long[] values = new Random(positionCount).longs(positionCount).toArray();
        return new Page(new LongArrayBlock(positionCount, Optional.empty(), values));
    }

    private static List<Location> listFiles(TrinoFileSystem fileSystem)
            throws IOException
    {
        ImmutableList.Builder<Location> locations = ImmutableList.builder();
        FileIterator iterator = fileSystem.listFiles(TEMP_DIRECTORY);
        while (iterator.hasNext()) {
            locations.add(iterator.next().location());
        }
        return locations.build();
    }

    // Counts the reservation accounts that are open
    private static final class TrackingDiskSpaceManager
            implements DiskSpaceManager
    {
        private final DiskSpaceManager delegate;
        private int openAccounts;

        private TrackingDiskSpaceManager(DiskSpaceManager delegate)
        {
            this.delegate = delegate;
        }

        public int openAccounts()
        {
            return openAccounts;
        }

        @Override
        public DiskSpaceReservationAccount createReservationAccount(String name, Path directory, double maxUsedFraction)
        {
            DiskSpaceReservationAccount account = delegate.createReservationAccount(name, directory, maxUsedFraction);
            openAccounts++;
            return new DiskSpaceReservationAccount()
            {
                private boolean closed;

                @Override
                public CompletableFuture<Boolean> reserve(long bytes)
                {
                    return account.reserve(bytes);
                }

                @Override
                public void addWrittenBytes(long bytes)
                {
                    account.addWrittenBytes(bytes);
                }

                @Override
                public void releaseReserved(long bytes)
                {
                    account.releaseReserved(bytes);
                }

                @Override
                public void releaseWritten(long bytes)
                {
                    account.releaseWritten(bytes);
                }

                @Override
                public long getAvailableBytes()
                {
                    return account.getAvailableBytes();
                }

                @Override
                public void close()
                {
                    if (!closed) {
                        closed = true;
                        openAccounts--;
                    }
                    account.close();
                }
            };
        }

        @Override
        public DiskSpaceCacheAccount createCacheAccount(String name, Path directory, long maxBytes, ReclaimableDiskCache cache)
        {
            return delegate.createCacheAccount(name, directory, maxBytes, cache);
        }
    }

    private static class NoOpFileWriter
            implements FileWriter
    {
        @Override
        public long getWrittenBytes()
        {
            return 0;
        }

        @Override
        public long getMemoryUsage()
        {
            return 0;
        }

        @Override
        public void appendRows(Page dataPage) {}

        @Override
        public RollbackAction commit()
        {
            return () -> {};
        }

        @Override
        public void rollback() {}

        @Override
        public long getValidationCpuNanos()
        {
            return 0;
        }
    }
}
