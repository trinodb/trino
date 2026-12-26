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

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.common.io.MoreFiles;
import io.airlift.units.DataSize;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.local.LocalFileSystem;
import io.trino.plugin.base.disk.LocalDiskSpaceManager;
import io.trino.plugin.base.disk.TestingDiskDevice;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.disk.DiskSpaceReservationAccount;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_WRITER_DATA_ERROR;
import static io.trino.plugin.hive.HiveTestUtils.PAGE_SORTER;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestSortingFileWriterDiskSpace
{
    private static final long DISK_BYTES = 64 * 1024 * 1024;

    private Path tempDirectory;
    private TrinoFileSystem fileSystem;
    private TestingDiskDevice device;
    private LocalDiskSpaceManager diskSpaceManager;

    @BeforeEach
    public void setUp()
            throws IOException
    {
        tempDirectory = Files.createTempDirectory("sorting-writer");
        fileSystem = new LocalFileSystem(Path.of("/"));
        device = new TestingDiskDevice(DISK_BYTES);
        diskSpaceManager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());
    }

    @AfterEach
    public void tearDown()
            throws IOException
    {
        MoreFiles.deleteRecursively(tempDirectory, ALLOW_INSECURE);
    }

    @Test
    public void testTempFilesReserveDiskSpace()
            throws IOException
    {
        SortingFileWriter writer = createWriter();
        try (DiskSpaceReservationAccount probe = probeAccount()) {
            device.track(probe);
            for (int i = 0; i < 20; i++) {
                writer.appendRows(createPage(10_000));
            }
            long tempBytes = tempFileBytes();
            assertThat(tempBytes).isGreaterThan(0);
            assertThat(probe.reserve(DISK_BYTES - tempBytes)).isCompletedWithValue(true);
            assertThat(probe.reserve(1)).isCompletedWithValue(false);
            probe.release(DISK_BYTES - tempBytes);

            writer.commit().run();

            assertThat(tempFileBytes()).isEqualTo(0);
            assertThat(probe.reserve(DISK_BYTES)).isCompletedWithValue(true);
        }
    }

    @Test
    public void testRollbackReleasesDiskSpace()
            throws IOException
    {
        SortingFileWriter writer = createWriter();
        try (DiskSpaceReservationAccount probe = probeAccount()) {
            for (int i = 0; i < 20; i++) {
                writer.appendRows(createPage(10_000));
            }
            assertThat(tempFileBytes()).isGreaterThan(0);
            assertThat(probe.reserve(DISK_BYTES)).isCompletedWithValue(false);

            writer.rollback();

            assertThat(tempFileBytes()).isEqualTo(0);
            assertThat(probe.reserve(DISK_BYTES)).isCompletedWithValue(true);
        }
    }

    @Test
    public void testFlushFailsWhenDiskBudgetIsExhausted()
            throws IOException
    {
        SortingFileWriter writer = createWriter();
        try (DiskSpaceReservationAccount probe = probeAccount()) {
            assertThat(probe.reserve(DISK_BYTES - 1024)).isCompletedWithValue(true);

            assertThatThrownBy(() -> {
                for (int i = 0; i < 20; i++) {
                    writer.appendRows(createPage(10_000));
                }
            })
                    .isInstanceOf(TrinoException.class)
                    .hasFieldOrPropertyWithValue("errorCode", HIVE_WRITER_DATA_ERROR.toErrorCode())
                    .hasMessageContaining("Not enough disk space");
            assertThat(tempFileBytes()).isEqualTo(0);

            writer.rollback();
        }
    }

    @Test
    public void testMergeFailsWhenDiskBudgetIsExhausted()
            throws IOException
    {
        SortingFileWriter writer = createWriter(2);
        try (DiskSpaceReservationAccount probe = probeAccount()) {
            for (int i = 0; i < 20; i++) {
                writer.appendRows(createRandomPage(10_000));
            }
            // the last flush fits in the space left for it and the first merge does not
            writer.appendRows(createRandomPage(1));
            long flushedBytes = tempFileBytes();
            assertThat(probe.reserve(DISK_BYTES - flushedBytes - writer.getMemoryUsage())).isCompletedWithValue(true);

            assertThatThrownBy(writer::commit)
                    .isInstanceOf(TrinoException.class)
                    .hasMessageContaining("Not enough disk space");
            assertThat(tempFileBytes()).isGreaterThan(flushedBytes);
            writer.rollback();

            assertThat(tempFileBytes()).isEqualTo(0);
            probe.release(probe.getReservedBytes());
            assertThat(probe.reserve(DISK_BYTES)).isCompletedWithValue(true);
        }
    }

    // the writer holds the buffers of the output file
    @Test
    public void testRollbackActionDoesNotRetainWriter()
            throws InterruptedException
    {
        SortingFileWriter writer = createWriter();
        for (int i = 0; i < 20; i++) {
            writer.appendRows(createPage(10_000));
        }
        WeakReference<SortingFileWriter> writerReference = new WeakReference<>(writer);
        RollbackAction rollbackAction = writer.commit();
        writer = null;

        for (int attempt = 0; attempt < 100 && writerReference.get() != null; attempt++) {
            System.gc();
            Thread.sleep(20);
        }
        assertThat(writerReference.get()).isNull();
        Reference.reachabilityFence(rollbackAction);
    }

    @Test
    public void testUnwrittenEstimateDoesNotHideForeignBytes()
            throws IOException
    {
        long foreignBytes = DISK_BYTES / 4;
        device.setForeign(foreignBytes);
        try (DiskSpaceReservationAccount probe = probeAccount()) {
            List<Long> allowedBytes = new ArrayList<>();
            fileSystem = new LocalFileSystem(Path.of("/"))
            {
                @Override
                public TrinoOutputFile newOutputFile(Location location)
                {
                    // the refused reservation reads the file store again
                    assertThat(probe.reserve(DISK_BYTES)).isCompletedWithValue(false);
                    allowedBytes.add(probe.getAllowedBytes());
                    return super.newOutputFile(location);
                }
            };
            SortingFileWriter writer = createWriter();
            // the second page flushes the first one
            writer.appendRows(createPage(10_000));
            writer.appendRows(createPage(10_000));

            assertThat(allowedBytes).isNotEmpty().allMatch(bytes -> bytes < DISK_BYTES - foreignBytes);
            writer.rollback();
        }
    }

    @Test
    public void testRollbackDeletesInputsOfFailedMerge()
            throws IOException
    {
        SortingFileWriter writer = createWriter(2);
        try (DiskSpaceReservationAccount probe = probeAccount()) {
            for (int i = 0; i < 20; i++) {
                writer.appendRows(createPage(10_000));
            }
            try (Stream<Path> files = Files.list(tempDirectory.resolve("staging"))) {
                Files.delete(files.findFirst().orElseThrow());
            }

            assertThatThrownBy(writer::commit).isInstanceOf(TrinoException.class);
            writer.rollback();

            assertThat(tempFileBytes()).isEqualTo(0);
            assertThat(probe.reserve(DISK_BYTES)).isCompletedWithValue(true);
        }
    }

    private SortingFileWriter createWriter()
    {
        return createWriter(100);
    }

    private SortingFileWriter createWriter(int maxOpenTempFiles)
    {
        return new SortingFileWriter(
                fileSystem,
                Location.of("local://" + tempDirectory.resolve("staging/sort")),
                new NoOpFileWriter(),
                DataSize.of(64, KILOBYTE),
                maxOpenTempFiles,
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                ImmutableList.of(ASC_NULLS_FIRST),
                PAGE_SORTER,
                new TypeOperators(),
                ImmutableList.of(),
                Optional.of(tempDirectory.resolve("staging")),
                diskSpaceManager);
    }

    private DiskSpaceReservationAccount probeAccount()
    {
        return diskSpaceManager.createReservationAccount("probe", tempDirectory.resolve("staging"), 1.0);
    }

    private long tempFileBytes()
            throws IOException
    {
        Path staging = tempDirectory.resolve("staging");
        if (!Files.isDirectory(staging)) {
            return 0;
        }
        try (Stream<Path> files = Files.list(staging)) {
            long bytes = 0;
            for (Path file : files.collect(toImmutableList())) {
                bytes += Files.size(file);
            }
            return bytes;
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
