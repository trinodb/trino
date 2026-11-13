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
import com.google.common.collect.Iterators;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.execution.buffer.CompressionCodec;
import io.trino.execution.buffer.PageDeserializer;
import io.trino.execution.buffer.PageSerializer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.buffer.PagesSerdeUtil;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.plugin.base.disk.LocalDiskSpaceManager;
import io.trino.plugin.base.disk.TestingDiskDevice;
import io.trino.spi.Page;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.disk.DiskSpaceManager;
import io.trino.spi.disk.DiskSpaceReservationAccount;
import io.trino.spi.disk.ReclaimableDiskSpace;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.io.File;
import java.io.InputStream;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.MoreFiles.listFiles;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.PagesSerdes.createSpillingPagesSerdeFactory;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.PageAssertions.assertPagesEqual;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.nio.file.Files.newInputStream;
import static java.util.Collections.nCopies;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestFileSingleStreamSpiller
{
    private static final List<Type> TYPES = ImmutableList.of(BIGINT, DOUBLE, VARBINARY);

    private final ListeningExecutorService executor = listeningDecorator(newCachedThreadPool());

    @AfterAll
    public void tearDown()
            throws Exception
    {
        executor.shutdown();
    }

    @Test
    public void testSpill()
            throws Exception
    {
        assertSpill(NONE, false);
    }

    @Test
    public void testSpillCompression()
            throws Exception
    {
        assertSpill(LZ4, false);
    }

    @Test
    public void testSpillEncryption()
            throws Exception
    {
        assertSpill(NONE, true);
    }

    @Test
    public void testSpillEncryptionWithCompression()
            throws Exception
    {
        assertSpill(LZ4, true);
    }

    @Test
    public void testMultiFileSpill()
            throws Exception
    {
        // Writes four pages in a single call and verifies spilled bytes, non-empty spill files,
        // and round-robin ordering when reading the pages back.
        assertMultiFileSpill(spiller -> ImmutableList.copyOf(spiller.getSpilledPages()), false);
    }

    @Test
    public void testMultiFileSpillMultipleCalls()
            throws Exception
    {
        // Performs two spill() calls to ensure rotation resumes on the expected file.
        assertMultiFileSpill(spiller -> ImmutableList.copyOf(spiller.getSpilledPages()), true);
    }

    @Test
    public void testGetAllSpilledPagesMultiFile()
            throws Exception
    {
        // Retrieves all spilled pages asynchronously from multiple files and verifies the combined
        // result preserves the round-robin write order.
        assertMultiFileSpill(spiller -> getFutureValue(spiller.getAllSpilledPages()), false);
    }

    @Test
    public void testGetAllSpilledPagesMultiFileMultipleCalls()
            throws Exception
    {
        // Calls getAllSpilledPages() after spilling in multiple batches to confirm partially filled
        // files are preserved and the merged ordering remains correct.
        assertMultiFileSpill(spiller -> getFutureValue(spiller.getAllSpilledPages()), true);
    }

    private void assertSpill(CompressionCodec compressionCodec, boolean encryption)
            throws Exception
    {
        File spillPath = Files.createTempDirectory("tmp").toFile();
        try {
            FileSingleStreamSpillerFactory spillerFactory = new FileSingleStreamSpillerFactory(
                    executor, // executor won't be closed, because we don't call destroy() on the spiller factory
                    TESTING_BLOCK_ENCODING_SERDE,
                    new SpillerStats(),
                    new LocalDiskSpaceManager(),
                    ImmutableList.of(spillPath.toPath()),
                    1,
                    1.0,
                    compressionCodec,
                    encryption);
            LocalMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
            SingleStreamSpiller singleStreamSpiller = spillerFactory.create(TYPES, _ -> {}, memoryContext);
            assertThat(singleStreamSpiller).isInstanceOf(FileSingleStreamSpiller.class);
            FileSingleStreamSpiller spiller = (FileSingleStreamSpiller) singleStreamSpiller;

            Page page = buildPage();

            // The spillers will reserve memory in their constructors
            assertThat(memoryContext.getBytes()).isEqualTo(4096);
            spiller.spill(page).get();
            spiller.spill(Iterators.forArray(page, page, page)).get();
            assertThat(listFiles(spillPath.toPath())).hasSize(1);

            // The spillers release their memory reservations when they are closed, therefore at this point
            // they will have non-zero memory reservation.
            // assertEquals(memoryContext.getBytes(), 0);

            Iterator<Page> spilledPagesIterator = spiller.getSpilledPages();
            assertThat(memoryContext.getBytes()).isEqualTo(SpillFile.BUFFER_SIZE);
            List<Page> spilledPages = ImmutableList.copyOf(spilledPagesIterator);
            // The spillers release their memory reservations when they are closed, therefore at this point
            // they will have non-zero memory reservation.
            // assertEquals(memoryContext.getBytes(), 0);

            assertPagesEqual(TYPES, spilledPages, nCopies(4, page));

            // Repeated reads are disallowed
            assertThatThrownBy(spiller::getSpilledPages)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("Repeated reads are disallowed to prevent potential resource leaks");

            spiller.close();
            assertThat(listFiles(spillPath.toPath())).isEmpty();
            assertThat(memoryContext.getBytes()).isEqualTo(0);
        }
        finally {
            deleteRecursively(spillPath.toPath(), ALLOW_INSECURE);
        }
    }

    private void assertMultiFileSpill(Function<FileSingleStreamSpiller, List<Page>> readPages, boolean multipleCalls)
            throws Exception
    {
        // Create two temporary directories to be used for spilling
        File spillPath1 = Files.createTempDirectory("tmp1").toFile();
        File spillPath2 = Files.createTempDirectory("tmp2").toFile();
        try {
            // Set up serializer and memory tracking objects
            SpillerStats stats = new SpillerStats();
            PagesSerdeFactory serdeFactory = createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, NONE);
            LocalMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
            PageSerializer serializer = serdeFactory.createSerializer(Optional.empty());
            PageDeserializer deserializer = serdeFactory.createDeserializer(Optional.empty());

            // Rotate between the two files using round-robin distribution
            DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager();
            DiskSpaceReservationAccount account1 = diskSpaceManager.createReservationAccount("spill", spillPath1.toPath(), 1.0);
            DiskSpaceReservationAccount account2 = diskSpaceManager.createReservationAccount("spill", spillPath2.toPath(), 1.0);
            FileSingleStreamSpiller spiller = new FileSingleStreamSpiller(
                    serdeFactory,
                    Optional.empty(),
                    executor,
                    ImmutableList.of(new SpillDirectory(spillPath1.toPath(), account1), new SpillDirectory(spillPath2.toPath(), account2)),
                    stats,
                    _ -> {},
                    memoryContext,
                    () -> {});

            // Build a sequence of pages with distinct numbers
            Page p0 = buildPage(0);
            Page p1 = buildPage(1);
            Page p2 = buildPage(2);
            Page p3 = buildPage(3);

            long expectedRawBytes = p0.getSizeInBytes() + p1.getSizeInBytes() + p2.getSizeInBytes() + p3.getSizeInBytes();
            long expectedSerializedBytes =
                    serializer.serialize(p0).length() +
                            serializer.serialize(p1).length() +
                            serializer.serialize(p2).length() +
                            serializer.serialize(p3).length();

            DataSize spilled;
            if (multipleCalls) {
                DataSize d1 = spiller.spill(Iterators.forArray(p0)).get();
                DataSize d2 = spiller.spill(Iterators.forArray(p1, p2, p3)).get();
                spilled = DataSize.ofBytes(d1.toBytes() + d2.toBytes());
            }
            else {
                spilled = spiller.spill(Iterators.forArray(p0, p1, p2, p3)).get();
            }
            assertThat(spilled.toBytes()).isEqualTo(expectedRawBytes);
            assertThat(stats.getTotalSpilledBytes()).isEqualTo(expectedSerializedBytes);
            assertThat(account1.getReservedBytes()).isEqualTo(serializer.serialize(p0).length() + serializer.serialize(p2).length());
            assertThat(account2.getReservedBytes()).isEqualTo(serializer.serialize(p1).length() + serializer.serialize(p3).length());

            // Read pages using the provided function and verify order
            List<Page> pages = readPages.apply(spiller);
            assertThat(pages).hasSize(4);
            for (int i = 0; i < pages.size(); i++) {
                assertThat(BIGINT.getLong(pages.get(i).getBlock(0), 0)).isEqualTo(i);
            }

            // Validate that two non-empty spill files were created
            assertThat(listFiles(spillPath1.toPath()).size() + listFiles(spillPath2.toPath()).size()).isEqualTo(2);
            assertThat(Files.size(listFiles(spillPath1.toPath()).get(0))).isGreaterThan(0);
            assertThat(Files.size(listFiles(spillPath2.toPath()).get(0))).isGreaterThan(0);

            // Validate content distribution per spill file
            try (InputStream input1 = newInputStream(listFiles(spillPath1.toPath()).get(0))) {
                Iterator<Slice> serializedPages1 = PagesSerdeUtil.readSerializedPages(input1);
                List<Long> values = new ArrayList<>();
                while (serializedPages1.hasNext()) {
                    Page page = deserializer.deserialize(serializedPages1.next());
                    values.add(BIGINT.getLong(page.getBlock(0), 0));
                }
                assertThat(values).containsExactly(0L, 2L);
            }
            try (InputStream input2 = newInputStream(listFiles(spillPath2.toPath()).get(0))) {
                Iterator<Slice> serializedPages2 = PagesSerdeUtil.readSerializedPages(input2);
                List<Long> values = new ArrayList<>();
                while (serializedPages2.hasNext()) {
                    Page page = deserializer.deserialize(serializedPages2.next());
                    values.add(BIGINT.getLong(page.getBlock(0), 0));
                }
                assertThat(values).containsExactly(1L, 3L);
            }

            // Close spiller to release resources
            spiller.close();
            assertThat(account1.getReservedBytes()).isEqualTo(0);
            assertThat(account2.getReservedBytes()).isEqualTo(0);
        }
        finally {
            // Clean up temporary directories
            deleteRecursively(spillPath1.toPath(), ALLOW_INSECURE);
            deleteRecursively(spillPath2.toPath(), ALLOW_INSECURE);
        }
    }

    @Test
    public void testSpillFailsWhenDiskBudgetIsExhausted()
            throws Exception
    {
        File spillPath = Files.createTempDirectory("tmp").toFile();
        try {
            TestingDiskDevice device = new TestingDiskDevice(10);
            DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());
            DiskSpaceReservationAccount account = diskSpaceManager.createReservationAccount("spill", spillPath.toPath(), 1.0);
            FileSingleStreamSpiller spiller = new FileSingleStreamSpiller(
                    createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, NONE),
                    Optional.empty(),
                    executor,
                    ImmutableList.of(new SpillDirectory(spillPath.toPath(), account)),
                    new SpillerStats(),
                    _ -> {},
                    newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"),
                    () -> {});

            assertThatThrownBy(() -> getFutureValue(spiller.spill(buildPage())))
                    .hasMessageContaining("Not enough disk space to spill to");
            assertThat(account.getReservedBytes()).isEqualTo(0);

            spiller.close();
            assertThat(listFiles(spillPath.toPath())).isEmpty();
        }
        finally {
            deleteRecursively(spillPath.toPath(), ALLOW_INSECURE);
        }
    }

    @Test
    public void testSpillReservesDiskSpaceInExtents()
            throws Exception
    {
        assertThat(reservedBytesDuringSpill(DataSize.of(1024, MEGABYTE).toBytes()))
                .containsOnly(DataSize.of(16, MEGABYTE).toBytes());
    }

    @Test
    public void testSpillReservesPagesWhenExtentDoesNotFit()
            throws Exception
    {
        assertThat(reservedBytesDuringSpill(DataSize.of(1, MEGABYTE).toBytes()))
                .doesNotHaveDuplicates()
                .isSorted()
                .allMatch(bytes -> bytes < DataSize.of(1, MEGABYTE).toBytes());
    }

    // Returns the reservation seen after each spilled page
    private List<Long> reservedBytesDuringSpill(long diskBytes)
            throws Exception
    {
        File spillPath = Files.createTempDirectory("tmp").toFile();
        try {
            TestingDiskDevice device = new TestingDiskDevice(diskBytes);
            DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());
            DiskSpaceReservationAccount account = diskSpaceManager.createReservationAccount("spill", spillPath.toPath(), 1.0);
            FileSingleStreamSpiller spiller = new FileSingleStreamSpiller(
                    createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, NONE),
                    Optional.empty(),
                    executor,
                    ImmutableList.of(new SpillDirectory(spillPath.toPath(), account)),
                    new SpillerStats(),
                    _ -> {},
                    newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"),
                    () -> {});

            ImmutableList.Builder<Long> reservedBytes = ImmutableList.builder();
            Iterator<Page> pages = new AbstractIterator<>()
            {
                private int position;

                @Override
                protected Page computeNext()
                {
                    if (position > 0) {
                        reservedBytes.add(account.getReservedBytes());
                    }
                    if (position == 5) {
                        return endOfData();
                    }
                    position++;
                    return buildPage(position);
                }
            };
            getFutureValue(spiller.spill(pages));
            assertThat(account.getReservedBytes()).isEqualTo(Files.size(getOnlyElement(listFiles(spillPath.toPath()))));

            spiller.close();
            assertThat(account.getReservedBytes()).isEqualTo(0);
            return reservedBytes.build();
        }
        finally {
            deleteRecursively(spillPath.toPath(), ALLOW_INSECURE);
        }
    }

    @Test
    public void testCloseDuringSpillReleasesDiskSpace()
            throws Exception
    {
        File spillPath = Files.createTempDirectory("tmp").toFile();
        try {
            DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager();
            DiskSpaceReservationAccount account = diskSpaceManager.createReservationAccount("spill", spillPath.toPath(), 1.0);
            FileSingleStreamSpiller spiller = new FileSingleStreamSpiller(
                    createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, NONE),
                    Optional.empty(),
                    executor,
                    ImmutableList.of(new SpillDirectory(spillPath.toPath(), account)),
                    new SpillerStats(),
                    _ -> {},
                    newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"),
                    () -> {});

            CountDownLatch firstPageWritten = new CountDownLatch(1);
            CountDownLatch resume = new CountDownLatch(1);
            Iterator<Page> pages = new AbstractIterator<>()
            {
                private int position;

                @Override
                protected Page computeNext()
                {
                    position++;
                    if (position == 1) {
                        return buildPage(1);
                    }
                    if (position == 2) {
                        firstPageWritten.countDown();
                        awaitUninterruptibly(resume);
                        return buildPage(2);
                    }
                    return endOfData();
                }
            };

            ListenableFuture<DataSize> spill = spiller.spill(pages);
            assertThat(firstPageWritten.await(10, SECONDS)).isTrue();
            assertThat(account.getReservedBytes()).isGreaterThan(0);

            spiller.close();
            resume.countDown();
            Futures.catching(spill, Throwable.class, _ -> null, directExecutor()).get(10, SECONDS);
            assertEventually(() -> assertThat(account.getReservedBytes()).isEqualTo(0));
        }
        finally {
            deleteRecursively(spillPath.toPath(), ALLOW_INSECURE);
        }
    }

    @Test
    public void testCloseDeletesFilesBeforeReleasingDiskSpace()
            throws Exception
    {
        File spillPath = Files.createTempDirectory("tmp").toFile();
        try {
            long diskBytes = DataSize.of(64, MEGABYTE).toBytes();
            TestingDiskDevice device = new TestingDiskDevice(diskBytes);
            DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());
            DiskSpaceReservationAccount account = diskSpaceManager.createReservationAccount("spill", spillPath.toPath(), 1.0);
            DiskSpaceReservationAccount waiting = diskSpaceManager.createReservationAccount("waiting", spillPath.toPath(), 1.0);
            AtomicLong cachedBytes = new AtomicLong();
            device.track(cachedBytes::get);
            diskSpaceManager.createCacheAccount("cache", spillPath.toPath(), Long.MAX_VALUE, 1.0, new ReclaimableDiskSpace()
            {
                @Override
                public long getUsedBytes()
                {
                    return cachedBytes.get();
                }

                @Override
                public CompletableFuture<Void> reclaim(long bytes)
                {
                    return new CompletableFuture<>();
                }
            });
            FileSingleStreamSpiller spiller = new FileSingleStreamSpiller(
                    createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, NONE),
                    Optional.empty(),
                    executor,
                    ImmutableList.of(new SpillDirectory(spillPath.toPath(), account)),
                    new SpillerStats(),
                    _ -> {},
                    newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"),
                    () -> {});
            spiller.spill(ImmutableList.of(buildPage()).iterator()).get(10, SECONDS);
            long spilledBytes = account.getReservedBytes();
            assertThat(spilledBytes).isGreaterThan(0);
            assertThat(spillPath.list()).hasSize(1);
            cachedBytes.set(diskBytes - spilledBytes);

            // the waiting reservation is granted as soon as the spill space is released
            CompletableFuture<Integer> filesAtRelease = waiting.reserve(spilledBytes).thenApply(_ -> spillPath.list().length);
            assertThat(filesAtRelease).isNotDone();
            spiller.close();
            assertThat(filesAtRelease).isCompletedWithValue(0);
        }
        finally {
            deleteRecursively(spillPath.toPath(), ALLOW_INSECURE);
        }
    }

    private Page buildPage()
    {
        return buildPage(42);
    }

    private Page buildPage(int pageNumber)
    {
        BlockBuilder col1 = BIGINT.createFixedSizeBlockBuilder(1);
        BlockBuilder col2 = DOUBLE.createFixedSizeBlockBuilder(1);
        BlockBuilder col3 = VARBINARY.createBlockBuilder(null, 1);

        BIGINT.writeLong(col1, pageNumber);
        DOUBLE.writeDouble(col2, pageNumber + 0.5);
        VARBINARY.writeSlice(col3, Slices.allocate(16).getOutput().appendInt(pageNumber).appendLong(1).slice());

        return new Page(col1.build(), col2.build(), col3.build());
    }
}
