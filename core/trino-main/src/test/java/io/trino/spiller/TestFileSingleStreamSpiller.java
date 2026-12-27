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
import com.google.common.collect.Iterators;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.slice.SliceInput;
import io.airlift.slice.SliceOutput;
import io.airlift.slice.Slices;
import io.airlift.testing.TestingTicker;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.ExceededMemoryLimitException;
import io.trino.disk.LocalDiskSpaceManager;
import io.trino.disk.TestingDiskDevice;
import io.trino.execution.buffer.CompressionCodec;
import io.trino.execution.buffer.PageDeserializer;
import io.trino.execution.buffer.PageSerializer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.buffer.PagesSerdeUtil;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.memory.context.MemoryReservationHandler;
import io.trino.operator.SpillContext;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.disk.DiskSpaceManager;
import io.trino.spi.disk.DiskSpaceReservationAccount;
import io.trino.spi.disk.ReclaimableDiskCache;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.MoreFiles.listFiles;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.ExceededMemoryLimitException.exceededLocalUserMemoryLimit;
import static io.trino.disk.LocalDiskSpaceManager.REFRESH_INTERVAL;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.PagesSerdes.createSpillingPagesSerdeFactory;
import static io.trino.memory.context.AggregatedMemoryContext.newRootAggregatedMemoryContext;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.PageAssertions.assertPagesEqual;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.OUT_OF_SPILL_SPACE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spiller.FileSingleStreamSpiller.DISK_EXTENT;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.lang.Math.max;
import static java.nio.file.Files.newInputStream;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
final class TestFileSingleStreamSpiller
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

    @Test
    public void testCloseDuringSpill()
            throws Exception
    {
        Path spillPath = Files.createTempDirectory("tmp");
        CountDownLatch smallPagesWritten = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        PeakMemoryReservationHandler reservationHandler = new PeakMemoryReservationHandler();
        FileSingleStreamSpiller spiller = createSpiller(createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, NONE), ImmutableList.of(spillPath), reservationHandler);

        // the page iterator pauses the write after two small pages until the test resumes it
        ListenableFuture<DataSize> spill = spiller.spill(new AbstractIterator<>()
        {
            private int pageCount;

            @Override
            protected Page computeNext()
            {
                return switch (pageCount++) {
                    case 0, 1 -> buildPage();
                    case 2 -> {
                        smallPagesWritten.countDown();
                        assertThat(awaitUninterruptibly(resume, 10, SECONDS)).isTrue();
                        // a larger page grows the serializer after close
                        yield buildPage(42, 1000);
                    }
                    default -> endOfData();
                };
            }
        });
        try {
            assertThat(smallPagesWritten.await(10, SECONDS)).isTrue();
            // the serializer is counted while the write is running
            assertThat(reservationHandler.getReservedBytes()).isGreaterThan(SpillFile.BUFFER_SIZE);
            spiller.close();
            assertThat(reservationHandler.getReservedBytes()).isEqualTo(0);
            reservationHandler.resetPeak();

            // the write continues after close and fails on the deleted file, without reserving memory again
            resume.countDown();
            assertThatThrownBy(() -> spill.get(10, SECONDS)).hasRootCauseMessage("File already deleted");
            assertThat(reservationHandler.getReservedBytes()).isEqualTo(0);
            assertThat(reservationHandler.getPeakReservedBytes()).isEqualTo(0);
        }
        finally {
            resume.countDown();
            spiller.close();
            awaitCompletion(spill);
            deleteRecursively(spillPath, ALLOW_INSECURE);
        }
    }

    @Test
    public void testCloseDuringGetAllSpilledPages()
            throws Exception
    {
        Path spillPath1 = Files.createTempDirectory("tmp1");
        Path spillPath2 = Files.createTempDirectory("tmp2");
        CountDownLatch firstPagesRead = new CountDownLatch(2);
        CountDownLatch resume = new CountDownLatch(1);
        PeakMemoryReservationHandler reservationHandler = new PeakMemoryReservationHandler();
        FileSingleStreamSpiller spiller = createSpiller(
                createSpillingPagesSerdeFactory(new PausingBlockEncodingSerde(TESTING_BLOCK_ENCODING_SERDE, firstPagesRead, resume), LZ4),
                ImmutableList.of(spillPath1, spillPath2),
                reservationHandler);
        // the larger second page of each file grows its deserializer after close
        spiller.spill(Iterators.forArray(buildPage(0), buildPage(1), buildPage(2, 1000), buildPage(3, 1000))).get(10, SECONDS);

        // the read task of each file pauses before the second page of the file until the test resumes it
        ListenableFuture<List<Page>> read = spiller.getAllSpilledPages();
        try {
            assertThat(firstPagesRead.await(10, SECONDS)).isTrue();
            // the deserializers of both files are counted together
            PagesSerdeFactory serdeFactory = createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, LZ4);
            PageDeserializer deserializer = serdeFactory.createDeserializer(Optional.empty());
            deserializer.deserialize(serdeFactory.createSerializer(Optional.empty()).serialize(buildPage(0)));
            assertThat(reservationHandler.getReservedBytes()).isEqualTo(2 * (SpillFile.BUFFER_SIZE + deserializer.getRetainedSizeInBytes()));
            spiller.close();
            assertThat(reservationHandler.getReservedBytes()).isEqualTo(0);
            reservationHandler.resetPeak();

            // the reads continue after close, and may fail on the deleted files, without reserving memory again
            resume.countDown();
            awaitCompletion(read);
            assertThat(reservationHandler.getReservedBytes()).isEqualTo(0);
            assertThat(reservationHandler.getPeakReservedBytes()).isEqualTo(0);
        }
        finally {
            resume.countDown();
            spiller.close();
            awaitCompletion(read);
            deleteRecursively(spillPath1, ALLOW_INSECURE);
            deleteRecursively(spillPath2, ALLOW_INSECURE);
        }
    }

    @Test
    public void testSpillExceedingMemoryLimit()
            throws Exception
    {
        Path spillPath = Files.createTempDirectory("tmp");
        try {
            PagesSerdeFactory serdeFactory = createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, NONE);
            PeakMemoryReservationHandler reservationHandler = new PeakMemoryReservationHandler();
            FileSingleStreamSpiller spiller = createSpiller(serdeFactory, ImmutableList.of(spillPath), reservationHandler);

            // the serializer of the first page fits the limit, and the larger second page grows it past the limit
            PageSerializer serializer = serdeFactory.createSerializer(Optional.empty());
            serializer.serialize(buildPage());
            long limit = SpillFile.BUFFER_SIZE + serializer.getRetainedSizeInBytes();
            reservationHandler.setLimit(limit);

            ListenableFuture<DataSize> spill = spiller.spill(Iterators.forArray(buildPage(), buildPage(42, 1000)));
            assertThatThrownBy(() -> spill.get(10, SECONDS)).hasRootCauseInstanceOf(ExceededMemoryLimitException.class);
            assertThat(reservationHandler.getPeakReservedBytes()).isEqualTo(limit);
            // the serializer is released, leaving the file buffer
            assertThat(reservationHandler.getReservedBytes()).isEqualTo(SpillFile.BUFFER_SIZE);
            spiller.close();
        }
        finally {
            deleteRecursively(spillPath, ALLOW_INSECURE);
        }
    }

    @Test
    public void testGetAllSpilledPagesExceedingMemoryLimit()
            throws Exception
    {
        Path spillPath = Files.createTempDirectory("tmp");
        try {
            // the deserializer keeps buffers between pages only for compressed or encrypted spills
            PagesSerdeFactory serdeFactory = createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, LZ4);
            PeakMemoryReservationHandler reservationHandler = new PeakMemoryReservationHandler();
            FileSingleStreamSpiller spiller = createSpiller(serdeFactory, ImmutableList.of(spillPath), reservationHandler);
            spiller.spill(Iterators.forArray(buildPage(), buildPage(42, 1000))).get(10, SECONDS);

            // the deserializer of the first page fits the limit, and the larger second page grows it past the limit
            PageDeserializer deserializer = serdeFactory.createDeserializer(Optional.empty());
            deserializer.deserialize(serdeFactory.createSerializer(Optional.empty()).serialize(buildPage()));
            long limit = SpillFile.BUFFER_SIZE + deserializer.getRetainedSizeInBytes();
            reservationHandler.setLimit(limit);
            reservationHandler.resetPeak();

            ListenableFuture<List<Page>> read = spiller.getAllSpilledPages();
            assertThatThrownBy(() -> read.get(10, SECONDS)).hasRootCauseInstanceOf(ExceededMemoryLimitException.class);
            assertThat(reservationHandler.getPeakReservedBytes()).isEqualTo(limit);
            // the deserializer is released, leaving the file buffer
            assertThat(reservationHandler.getReservedBytes()).isEqualTo(SpillFile.BUFFER_SIZE);
            spiller.close();
        }
        finally {
            deleteRecursively(spillPath, ALLOW_INSECURE);
        }
    }

    @Test
    public void testConstructorFailureCleansUpCreatedSpillFiles()
            throws Exception
    {
        Path validSpillPath = Files.createTempDirectory("tmp");
        Path missingSpillPath = validSpillPath.resolve("nonexistent");
        try {
            PagesSerdeFactory serdeFactory = createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, NONE);
            LocalMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
            AtomicBoolean spillContextClosed = new AtomicBoolean();
            SpillContext spillContext = new SpillContext()
            {
                @Override
                public void updateBytes(long bytes) {}

                @Override
                public SpillContext newLocalSpillContext()
                {
                    return this;
                }

                @Override
                public void close()
                {
                    spillContextClosed.set(true);
                }
            };
            AtomicBoolean errorHandlerCalled = new AtomicBoolean();

            assertTrinoExceptionThrownBy(() -> new FileSingleStreamSpiller(
                    serdeFactory,
                    Optional.empty(),
                    executor,
                    ImmutableList.of(
                            new SpillDirectory(validSpillPath, DiskSpaceManager.NO_OP.createReservationAccount("spill", validSpillPath, 1)),
                            new SpillDirectory(missingSpillPath, DiskSpaceManager.NO_OP.createReservationAccount("spill", missingSpillPath, 1))),
                    new SpillerStats(),
                    spillContext,
                    memoryContext,
                    () -> errorHandlerCalled.set(true)))
                    .hasErrorCode(GENERIC_INTERNAL_ERROR)
                    .hasMessage("Failed to create spill file");

            assertThat(listFiles(validSpillPath)).isEmpty();
            assertThat(memoryContext.getBytes()).isZero();
            assertThat(spillContextClosed).isTrue();
            assertThat(errorHandlerCalled).isTrue();
        }
        finally {
            deleteRecursively(validSpillPath, ALLOW_INSECURE);
        }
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
            PeakMemoryReservationHandler reservationHandler = new PeakMemoryReservationHandler();
            LocalMemoryContext memoryContext = newRootAggregatedMemoryContext(reservationHandler, 0).newLocalMemoryContext("test");
            SingleStreamSpiller singleStreamSpiller = spillerFactory.create(TYPES, _ -> {}, memoryContext);
            assertThat(singleStreamSpiller).isInstanceOf(FileSingleStreamSpiller.class);
            FileSingleStreamSpiller spiller = (FileSingleStreamSpiller) singleStreamSpiller;

            Page page = buildPage();

            // The spillers will reserve memory in their constructors
            assertThat(memoryContext.getBytes()).isEqualTo(4096);
            spiller.spill(page).get();
            spiller.spill(Iterators.forArray(page, page, page)).get();
            assertThat(listFiles(spillPath.toPath())).hasSize(1);
            // the serializer is counted while writing, and released when the spill completes
            assertThat(reservationHandler.getPeakReservedBytes()).isGreaterThan(SpillFile.BUFFER_SIZE);
            assertThat(memoryContext.getBytes()).isEqualTo(SpillFile.BUFFER_SIZE);

            Iterator<Page> spilledPagesIterator = spiller.getSpilledPages();
            assertThat(memoryContext.getBytes()).isEqualTo(SpillFile.BUFFER_SIZE);
            List<Page> spilledPages = new ArrayList<>();
            spilledPages.add(spilledPagesIterator.next());
            // the deserializer's retained memory is counted while pages are read
            assertThat(memoryContext.getBytes()).isGreaterThan(SpillFile.BUFFER_SIZE);
            spilledPagesIterator.forEachRemaining(spilledPages::add);
            assertThat(spilledPagesIterator.hasNext()).isFalse();
            // once the stream ends, only the read buffer reserved by the constructor remains
            assertThat(memoryContext.getBytes()).isEqualTo(SpillFile.BUFFER_SIZE);

            assertPagesEqual(TYPES, spilledPages, nCopies(4, page));

            // Repeated reads are disallowed
            assertThatThrownBy(spiller::getSpilledPages)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("Repeated reads are disallowed to prevent potential resource leaks");

            spiller.close();
            assertThat(listFiles(spillPath.toPath())).isEmpty();
            assertThat(memoryContext.getBytes()).isEqualTo(0);

            // getAllSpilledPages() counts its deserializer on the spill executor
            LocalMemoryContext asyncMemoryContext = newRootAggregatedMemoryContext(reservationHandler, 0).newLocalMemoryContext("test");
            SingleStreamSpiller asyncSpiller = spillerFactory.create(TYPES, _ -> {}, asyncMemoryContext);
            asyncSpiller.spill(Iterators.forArray(page, page, page, page)).get();
            reservationHandler.resetPeak();
            assertPagesEqual(TYPES, asyncSpiller.getAllSpilledPages().get(), nCopies(4, page));
            assertThat(reservationHandler.getPeakReservedBytes()).isGreaterThan(SpillFile.BUFFER_SIZE);
            assertThat(asyncMemoryContext.getBytes()).isEqualTo(SpillFile.BUFFER_SIZE);
            asyncSpiller.close();
            assertThat(asyncMemoryContext.getBytes()).isEqualTo(0);
        }
        finally {
            deleteRecursively(spillPath.toPath(), ALLOW_INSECURE);
        }
    }

    private void assertMultiFileSpill(Function<FileSingleStreamSpiller, List<Page>> readPages, boolean multipleCalls)
            throws Exception
    {
        File spillPath1 = Files.createTempDirectory("tmp1").toFile();
        File spillPath2 = Files.createTempDirectory("tmp2").toFile();
        try {
            SpillerStats stats = new SpillerStats();
            PagesSerdeFactory serdeFactory = createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, NONE);
            PeakMemoryReservationHandler reservationHandler = new PeakMemoryReservationHandler();
            LocalMemoryContext memoryContext = newRootAggregatedMemoryContext(reservationHandler, 0).newLocalMemoryContext("test");
            PageSerializer serializer = serdeFactory.createSerializer(Optional.empty());
            PageDeserializer deserializer = serdeFactory.createDeserializer(Optional.empty());

            List<Path> spillPaths = ImmutableList.of(spillPath1.toPath(), spillPath2.toPath());
            long diskBytes = DataSize.of(1, GIGABYTE).toBytes();
            TestingDiskDevice device1 = new TestingDiskDevice(diskBytes);
            TestingDiskDevice device2 = new TestingDiskDevice(diskBytes);
            DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(
                    ImmutableMap.of(spillPath1.toPath(), device1, spillPath2.toPath(), device2)::get,
                    Ticker.systemTicker());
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
            long fileBufferBytes = spillPaths.size() * (long) SpillFile.BUFFER_SIZE;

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
            // the serializer is counted while writing, and released when the spill completes
            assertThat(reservationHandler.getPeakReservedBytes()).isGreaterThan(fileBufferBytes);
            assertThat(reservationHandler.getReservedBytes()).isEqualTo(fileBufferBytes);
            assertThat(account1.getAvailableBytes()).isEqualTo(diskBytes - fileBytes(spillPath1.toPath()));
            assertThat(account2.getAvailableBytes()).isEqualTo(diskBytes - fileBytes(spillPath2.toPath()));

            reservationHandler.resetPeak();
            List<Page> pages = readPages.apply(spiller);
            assertThat(pages).hasSize(4);
            // deserializer memory is counted while reading, and released when the read completes
            assertThat(reservationHandler.getPeakReservedBytes()).isGreaterThan(fileBufferBytes);
            assertThat(reservationHandler.getReservedBytes()).isEqualTo(fileBufferBytes);
            for (int i = 0; i < pages.size(); i++) {
                assertThat(BIGINT.getLong(pages.get(i).getBlock(0), 0)).isEqualTo(i);
            }

            assertThat(listFiles(spillPath1.toPath()).size() + listFiles(spillPath2.toPath()).size()).isEqualTo(2);
            assertThat(Files.size(listFiles(spillPath1.toPath()).get(0))).isGreaterThan(0);
            assertThat(Files.size(listFiles(spillPath2.toPath()).get(0))).isGreaterThan(0);

            assertSpillFileValues(listFiles(spillPath1.toPath()).get(0), deserializer, 0L, 2L);
            assertSpillFileValues(listFiles(spillPath2.toPath()).get(0), deserializer, 1L, 3L);

            spiller.close();
            assertThat(reservationHandler.getReservedBytes()).isEqualTo(0);
            assertThat(account1.getAvailableBytes()).isEqualTo(diskBytes);
            assertThat(account2.getAvailableBytes()).isEqualTo(diskBytes);
        }
        finally {
            deleteRecursively(spillPath1.toPath(), ALLOW_INSECURE);
            deleteRecursively(spillPath2.toPath(), ALLOW_INSECURE);
        }
    }

    @Test
    public void testSpillFailsWhenDiskBudgetIsExhausted(@TempDir Path spillPath)
            throws Exception
    {
        long pageBytes = serializedBytes(spillPath, buildPage());
        long heldBytes = pageBytes / 2;
        TestingDiskDevice device = new TestingDiskDevice(heldBytes);
        DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());
        DiskSpaceReservationAccount account = diskSpaceManager.createReservationAccount("spill", spillPath, 1.0);
        SpillDirectory directory = new SpillDirectory(spillPath, account);
        // the directory holds the whole budget, which is half a page
        assertThat(account.reserve(heldBytes)).isCompletedWithValue(true);
        directory.addUnclaimedBytes(heldBytes);
        FileSingleStreamSpiller spiller = createSpiller(ImmutableList.of(directory));

        assertTrinoExceptionThrownBy(() -> getFutureValue(spiller.spill(buildPage())))
                .hasErrorCode(OUT_OF_SPILL_SPACE)
                .hasMessage("Disk space budget refused %s for a spill page of %s in %s", succinctBytes(pageBytes - heldBytes), succinctBytes(pageBytes), spillPath);
        assertThat(directory.getAvailableBytes()).isEqualTo(heldBytes);

        spiller.close();
        assertThat(account.getAvailableBytes()).isEqualTo(heldBytes);
        assertThat(listFiles(spillPath)).isEmpty();
    }

    @Test
    public void testSpillReservesDiskSpaceInExtents(@TempDir Path spillPath)
            throws Exception
    {
        long diskBytes = DataSize.of(1, GIGABYTE).toBytes();
        TestingDiskDevice device = new TestingDiskDevice(diskBytes);
        device.track(() -> fileBytes(spillPath));
        TestingTicker ticker = new TestingTicker();
        DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, ticker);
        DiskSpaceReservationAccount account = diskSpaceManager.createReservationAccount("spill", spillPath, 1.0);
        List<Long> committedBytes = new ArrayList<>();
        FileSingleStreamSpiller spiller = createRecordingSpiller(spillPath, account, diskBytes, committedBytes);

        // the first page reserves an extent, and written bytes on disk are not counted on top of the extent
        long extentBytes = DISK_EXTENT.toBytes();
        getFutureValue(spiller.spill(fivePages()));
        assertThat(committedBytes).containsExactlyElementsOf(nCopies(5, extentBytes));

        // a finished spill keeps only the bytes it wrote
        long firstSpillBytes = fileBytes(spillPath);
        ticker.increment(REFRESH_INTERVAL.toMillis(), MILLISECONDS);
        assertThat(account.getAvailableBytes()).isEqualTo(diskBytes - firstSpillBytes);

        committedBytes.clear();
        getFutureValue(spiller.spill(fivePages()));
        assertThat(committedBytes).containsExactlyElementsOf(nCopies(5, firstSpillBytes + extentBytes));

        spiller.close();
        assertThat(account.getAvailableBytes()).isEqualTo(diskBytes);
    }

    @Test
    public void testFinishedSpillsLeaveRoomForLaterSpills(@TempDir Path spillPath)
    {
        long diskBytes = 2 * DISK_EXTENT.toBytes();
        TestingDiskDevice device = new TestingDiskDevice(diskBytes);
        DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());
        RecordingAccount account = new RecordingAccount(diskSpaceManager.createReservationAccount("spill", spillPath, 1.0));
        SpillDirectory directory = new SpillDirectory(spillPath, account);

        List<FileSingleStreamSpiller> spillers = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            FileSingleStreamSpiller spiller = createSpiller(ImmutableList.of(directory));
            getFutureValue(spiller.spill(ImmutableList.of(buildPage(1), buildPage(2)).iterator()));
            // the spill returns the part of its extent that no page claimed
            assertThat(account.getAvailableBytes()).isEqualTo(diskBytes - fileBytes(spillPath));
            spillers.add(spiller);
        }
        assertThat(account.reservedBytes()).containsExactlyElementsOf(nCopies(3, DISK_EXTENT.toBytes()));

        spillers.forEach(FileSingleStreamSpiller::close);
        assertThat(account.getAvailableBytes()).isEqualTo(diskBytes);
    }

    @Test
    public void testSpillFilesInOneDirectoryShareAnExtent(@TempDir Path spillPath)
            throws Exception
    {
        long diskBytes = DISK_EXTENT.toBytes();
        TestingDiskDevice device = new TestingDiskDevice(diskBytes);
        DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());
        RecordingAccount account = new RecordingAccount(diskSpaceManager.createReservationAccount("spill", spillPath, 1.0));
        SpillDirectory directory = new SpillDirectory(spillPath, account);
        FileSingleStreamSpiller spiller = createSpiller(ImmutableList.of(directory, directory));

        getFutureValue(spiller.spill(ImmutableList.of(buildPage(1), buildPage(2), buildPage(3), buildPage(4)).iterator()));
        assertThat(account.reservedBytes()).containsExactly(DISK_EXTENT.toBytes());
        assertThat(listFiles(spillPath))
                .hasSize(2)
                .allSatisfy(file -> assertThat(file).isNotEmptyFile());
        assertThat(account.getAvailableBytes()).isEqualTo(diskBytes - fileBytes(spillPath));

        spiller.close();
        assertThat(account.getAvailableBytes()).isEqualTo(diskBytes);
    }

    @Test
    public void testSpillFailsWhenWaitForDiskSpaceTimesOut(@TempDir Path spillPath)
            throws Exception
    {
        long diskBytes = DataSize.of(64, MEGABYTE).toBytes();
        String pageSize = succinctBytes(serializedBytes(spillPath, buildPage())).toString();
        TestingDiskDevice device = new TestingDiskDevice(diskBytes);
        // the cache fills the device
        device.track(() -> diskBytes);
        DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());
        DiskSpaceReservationAccount account = diskSpaceManager.createReservationAccount("spill", spillPath, 1.0);
        diskSpaceManager.createCacheAccount("cache", spillPath, Long.MAX_VALUE, fullCache(diskBytes, new CountDownLatch(1)));
        FileSingleStreamSpiller spiller = createSpiller(ImmutableList.of(new SpillDirectory(spillPath, account)), new Duration(100, MILLISECONDS));

        assertTrinoExceptionThrownBy(() -> getFutureValue(spiller.spill(buildPage())))
                .hasErrorCode(OUT_OF_SPILL_SPACE)
                .hasMessage("Timed out after 100.00ms waiting for %s of disk space for a spill page of %s in %s", pageSize, pageSize, spillPath);
        assertThat(account.getAvailableBytes()).isEqualTo(diskBytes);

        spiller.close();
        assertThat(listFiles(spillPath)).isEmpty();
    }

    @Test
    public void testRefusedExtentAndPageRequestShareOneDeadline(@TempDir Path spillPath)
            throws Exception
    {
        long diskBytes = DataSize.of(64, MEGABYTE).toBytes();
        String pageSize = succinctBytes(serializedBytes(spillPath, buildPage(1))).toString();
        TestingDiskDevice device = new TestingDiskDevice(diskBytes);
        // the cache fills the device
        device.track(() -> diskBytes);
        DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());
        DiskSpaceReservationAccount account = diskSpaceManager.createReservationAccount("spill", spillPath, 1.0);
        CountDownLatch extentReclaimRequested = new CountDownLatch(1);
        CompletableFuture<Void> extentReclaim = new CompletableFuture<>();
        diskSpaceManager.createCacheAccount("cache", spillPath, Long.MAX_VALUE, new ReclaimableDiskCache()
        {
            @Override
            public long getUsedBytes()
            {
                return diskBytes;
            }

            @Override
            public CompletableFuture<Void> reclaim(long bytes)
            {
                if (extentReclaimRequested.getCount() > 0) {
                    extentReclaimRequested.countDown();
                    return extentReclaim;
                }
                return new CompletableFuture<>();
            }
        });
        FileSingleStreamSpiller spiller = createSpiller(ImmutableList.of(new SpillDirectory(spillPath, account)), new Duration(2, SECONDS));

        ListenableFuture<DataSize> spill = spiller.spill(ImmutableList.of(buildPage(1), buildPage(1)).iterator());
        // the cache gives nothing back for the extent after most of the timeout
        assertThat(extentReclaimRequested.await(10, SECONDS)).isTrue();
        sleepUninterruptibly(1500, MILLISECONDS);
        long start = System.nanoTime();
        extentReclaim.complete(null);

        assertTrinoExceptionThrownBy(() -> getFutureValue(spill))
                .hasErrorCode(OUT_OF_SPILL_SPACE)
                .hasMessage("Timed out after 2.00s waiting for %s of disk space for a spill page of %s in %s", pageSize, pageSize, spillPath);
        assertThat(Duration.nanosSince(start)).isLessThan(new Duration(1500, MILLISECONDS));

        spiller.close();
        assertThat(listFiles(spillPath)).isEmpty();
    }

    @Test
    public void testSinglePageSpillReservesThePage(@TempDir Path spillPath)
            throws Exception
    {
        long diskBytes = DataSize.of(1, GIGABYTE).toBytes();
        TestingDiskDevice device = new TestingDiskDevice(diskBytes);
        DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());
        DiskSpaceReservationAccount account = diskSpaceManager.createReservationAccount("spill", spillPath, 1.0);
        List<Long> committedBytes = new ArrayList<>();
        FileSingleStreamSpiller spiller = createRecordingSpiller(spillPath, account, diskBytes, committedBytes);

        getFutureValue(spiller.spill(buildPage()));
        assertThat(committedBytes).containsExactly(fileBytes(spillPath));

        spiller.close();
        assertThat(account.getAvailableBytes()).isEqualTo(diskBytes);
    }

    @Test
    public void testSpillReservesOnlyBytesTheDirectoryDoesNotHold(@TempDir Path spillPath)
            throws Exception
    {
        long diskBytes = DataSize.of(1, MEGABYTE).toBytes();
        long pageBytes = serializedBytes(spillPath, buildPage());
        TestingDiskDevice device = new TestingDiskDevice(diskBytes);
        DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());
        DiskSpaceReservationAccount account = diskSpaceManager.createReservationAccount("spill", spillPath, 1.0);
        SpillDirectory directory = new SpillDirectory(spillPath, account);

        // the directory holds half a page and the budget has room for the other half
        long heldBytes = pageBytes / 2;
        assertThat(account.reserve(diskBytes - pageBytes + heldBytes)).isCompletedWithValue(true);
        directory.addUnclaimedBytes(heldBytes);

        FileSingleStreamSpiller spiller = createSpiller(ImmutableList.of(directory));
        getFutureValue(spiller.spill(buildPage()));
        assertThat(fileBytes(spillPath)).isEqualTo(pageBytes);
        assertThat(account.getAvailableBytes()).isEqualTo(0);

        spiller.close();
        assertThat(account.getAvailableBytes()).isEqualTo(pageBytes);
        account.close();
    }

    @Test
    public void testLastSpillWritingToDirectoryReturnsUnusedExtent(@TempDir Path spillPath)
            throws Exception
    {
        long diskBytes = 4 * DISK_EXTENT.toBytes();
        TestingDiskDevice device = new TestingDiskDevice(diskBytes);
        DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());
        DiskSpaceReservationAccount account = diskSpaceManager.createReservationAccount("spill", spillPath, 1.0);
        SpillDirectory directory = new SpillDirectory(spillPath, account);
        FileSingleStreamSpiller firstSpiller = createSpiller(ImmutableList.of(directory));
        FileSingleStreamSpiller secondSpiller = createSpiller(ImmutableList.of(directory));

        CountDownLatch secondSpillStarted = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        Iterator<Page> blockedPages = new AbstractIterator<>()
        {
            private boolean returned;

            @Override
            protected Page computeNext()
            {
                if (returned) {
                    return endOfData();
                }
                returned = true;
                secondSpillStarted.countDown();
                assertThat(awaitUninterruptibly(resume, 10, SECONDS)).isTrue();
                return buildPage();
            }
        };
        ListenableFuture<DataSize> secondSpill = secondSpiller.spill(blockedPages);
        assertThat(secondSpillStarted.await(10, SECONDS)).isTrue();

        // the unused part of the extent stays reserved while the second spill writes to the directory
        getFutureValue(firstSpiller.spill(ImmutableList.of(buildPage(1), buildPage(2)).iterator()));
        assertThat(account.getAvailableBytes()).isEqualTo(diskBytes - DISK_EXTENT.toBytes());

        resume.countDown();
        getFutureValue(secondSpill);
        assertThat(account.getAvailableBytes()).isEqualTo(diskBytes - fileBytes(spillPath));

        firstSpiller.close();
        secondSpiller.close();
        assertThat(account.getAvailableBytes()).isEqualTo(diskBytes);
    }

    @Test
    public void testSpillReservesPagesWhenExtentDoesNotFit(@TempDir Path spillPath)
            throws Exception
    {
        long diskBytes = DataSize.of(1, MEGABYTE).toBytes();
        TestingDiskDevice device = new TestingDiskDevice(diskBytes);
        DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());
        RecordingAccount account = new RecordingAccount(diskSpaceManager.createReservationAccount("spill", spillPath, 1.0));
        List<Long> committedBytes = new ArrayList<>();
        FileSingleStreamSpiller spiller = createRecordingSpiller(spillPath, account, diskBytes, committedBytes);

        getFutureValue(spiller.spill(fivePages()));
        assertThat(committedBytes)
                .hasSize(5)
                .doesNotHaveDuplicates()
                .isSorted()
                .last()
                .isEqualTo(fileBytes(spillPath));
        assertThat(account.reservedBytes())
                .hasSize(5)
                .doesNotContain(DISK_EXTENT.toBytes());

        spiller.close();
        assertThat(account.getAvailableBytes()).isEqualTo(diskBytes);
    }

    @Test
    public void testRefusedPageClaimsBytesPooledDuringWait(@TempDir Path spillPath)
            throws Exception
    {
        long diskBytes = DataSize.of(1, MEGABYTE).toBytes();
        long pageBytes = serializedBytes(spillPath, buildPage());
        TestingDiskDevice device = new TestingDiskDevice(diskBytes);
        // the cache fills the device up to the page of another spill
        device.track(() -> diskBytes - pageBytes);
        DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());
        DiskSpaceReservationAccount budget = diskSpaceManager.createReservationAccount("spill", spillPath, 1.0);
        RecordingAccount account = new RecordingAccount(budget);
        CountDownLatch reclaimRequested = new CountDownLatch(1);
        CompletableFuture<Void> reclaim = new CompletableFuture<>();
        diskSpaceManager.createCacheAccount("cache", spillPath, Long.MAX_VALUE, fullCache(new AtomicLong(diskBytes - pageBytes), reclaimRequested, reclaim));
        SpillDirectory directory = new SpillDirectory(spillPath, account);
        assertThat(budget.reserve(pageBytes)).isCompletedWithValue(true);
        FileSingleStreamSpiller spiller = createSpiller(ImmutableList.of(directory));

        ListenableFuture<DataSize> spill = spiller.spill(ImmutableList.of(buildPage()).iterator());
        assertThat(reclaimRequested.await(10, SECONDS)).isTrue();
        assertThat(account.awaitWaiter(10, SECONDS)).isTrue();
        // the other spill returns its page to the directory, and the cache gives nothing back
        directory.addUnclaimedBytes(pageBytes);
        reclaim.complete(null);

        getFutureValue(spill);
        assertThat(fileBytes(spillPath)).isEqualTo(pageBytes);
        assertThat(account.reservedBytes()).containsExactly(pageBytes);
        assertThat(account.getAvailableBytes()).isEqualTo(diskBytes - pageBytes);

        spiller.close();
        assertThat(account.getAvailableBytes()).isEqualTo(diskBytes);
    }

    @Test
    public void testCloseDuringSpillReleasesDiskSpace(@TempDir Path spillPath)
            throws Exception
    {
        assertCloseDuringSpillReleasesDiskSpace(spillPath, false);
    }

    @Test
    public void testCloseAfterCancelledSpillReleasesDiskSpace(@TempDir Path spillPath)
            throws Exception
    {
        assertCloseDuringSpillReleasesDiskSpace(spillPath, true);
    }

    private void assertCloseDuringSpillReleasesDiskSpace(Path spillPath, boolean cancelSpill)
            throws Exception
    {
        long diskBytes = DataSize.of(64, MEGABYTE).toBytes();
        TestingDiskDevice device = new TestingDiskDevice(diskBytes);
        DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());
        DiskSpaceReservationAccount account = diskSpaceManager.createReservationAccount("spill", spillPath, 1.0);
        FileSingleStreamSpiller spiller = createSpiller(spillPath, account);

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
                    return buildPage(position);
                }
                if (position == 3) {
                    // the first page reserved an extent that the second page shares
                    pagesWritten.countDown();
                    awaitUninterruptibly(resume);
                    return buildPage(3);
                }
                return endOfData();
            }
        };

        ListenableFuture<DataSize> spill = spiller.spill(pages);
        try {
            assertThat(pagesWritten.await(10, SECONDS)).isTrue();
            if (cancelSpill) {
                assertThat(spill.cancel(false)).isTrue();
            }
            spiller.close();
            assertThat(account.getAvailableBytes()).isEqualTo(diskBytes - DISK_EXTENT.toBytes());
        }
        finally {
            resume.countDown();
        }
        Futures.catching(spill, Throwable.class, _ -> null, directExecutor()).get(10, SECONDS);
        assertEventually(() -> assertThat(account.getAvailableBytes()).isEqualTo(diskBytes));
    }

    @Test
    public void testCloseEndsWaitForDiskSpace(@TempDir Path spillPath)
            throws Exception
    {
        long diskBytes = DataSize.of(64, MEGABYTE).toBytes();
        TestingDiskDevice device = new TestingDiskDevice(diskBytes);
        // the cache fills the device
        device.track(() -> diskBytes);
        DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());
        RecordingAccount account = new RecordingAccount(diskSpaceManager.createReservationAccount("spill", spillPath, 1.0));
        CountDownLatch reclaimRequested = new CountDownLatch(1);
        diskSpaceManager.createCacheAccount("cache", spillPath, Long.MAX_VALUE, fullCache(diskBytes, reclaimRequested));
        FileSingleStreamSpiller spiller = createSpiller(spillPath, account);

        ListenableFuture<DataSize> spill = spiller.spill(ImmutableList.of(buildPage()).iterator());
        assertThat(reclaimRequested.await(10, SECONDS)).isTrue();
        // the spill thread is past the closed check and waits for the reservation
        assertThat(account.awaitWaiter(10, SECONDS)).isTrue();
        spiller.close();

        assertThatThrownBy(() -> spill.get(10, SECONDS))
                .hasRootCauseMessage("Spiller closed while waiting for disk space");
        assertEventually(() -> assertThat(account.getAvailableBytes()).isEqualTo(diskBytes));
    }

    @Test
    public void testCloseDeletesFilesBeforeReleasingDiskSpace(@TempDir Path spillPath)
            throws Exception
    {
        long diskBytes = DataSize.of(64, MEGABYTE).toBytes();
        TestingDiskDevice device = new TestingDiskDevice(diskBytes);
        AtomicLong cachedBytes = new AtomicLong();
        device.track(cachedBytes::get);
        TestingTicker ticker = new TestingTicker();
        DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, ticker);
        DiskSpaceReservationAccount account = diskSpaceManager.createReservationAccount("spill", spillPath, 1.0);
        DiskSpaceReservationAccount waiting = diskSpaceManager.createReservationAccount("waiting", spillPath, 1.0);
        diskSpaceManager.createCacheAccount("cache", spillPath, Long.MAX_VALUE, fullCache(cachedBytes, new CountDownLatch(1)));
        FileSingleStreamSpiller spiller = createSpiller(spillPath, account);

        spiller.spill(ImmutableList.of(buildPage()).iterator()).get(10, SECONDS);
        assertThat(listFiles(spillPath)).hasSize(1);
        cachedBytes.set(diskBytes - DISK_EXTENT.toBytes());
        ticker.increment(REFRESH_INTERVAL.toMillis(), MILLISECONDS);

        // the waiting reservation is granted as soon as the spill space is released
        CompletableFuture<Integer> filesAtRelease = waiting.reserve(DISK_EXTENT.toBytes())
                .thenApply(_ -> spillPath.toFile().list().length);
        assertThat(filesAtRelease).isNotDone();
        spiller.close();
        assertThat(filesAtRelease).isCompletedWithValue(0);
    }

    @Test
    public void testSpillFinishingDuringCloseHoldsDiskSpaceUntilFilesDeleted(@TempDir Path spillPath)
            throws Exception
    {
        long diskBytes = DataSize.of(64, MEGABYTE).toBytes();
        TestingDiskDevice device = new TestingDiskDevice(diskBytes);
        DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());
        DiskSpaceReservationAccount account = diskSpaceManager.createReservationAccount("spill", spillPath, 1.0);

        CountDownLatch pagesWritten = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        CountDownLatch spillFinished = new CountDownLatch(1);
        AtomicLong availableBytesAfterSpill = new AtomicLong();
        AtomicLong filesAfterSpill = new AtomicLong();
        SpillContext spillContext = bytes -> {
            if (bytes < 0) {
                // close returns the spilled bytes before it deletes the files
                resume.countDown();
                assertThat(awaitUninterruptibly(spillFinished, 10, SECONDS)).isTrue();
                availableBytesAfterSpill.set(account.getAvailableBytes());
                try {
                    filesAfterSpill.set(listFiles(spillPath).size());
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        };
        FileSingleStreamSpiller spiller = createSpiller(ImmutableList.of(new SpillDirectory(spillPath, account)), new Duration(1, MINUTES), spillContext);
        Iterator<Page> pages = new AbstractIterator<>()
        {
            private int position;

            @Override
            protected Page computeNext()
            {
                position++;
                if (position <= 2) {
                    return buildPage(position);
                }
                // both pages are written
                pagesWritten.countDown();
                awaitUninterruptibly(resume);
                return endOfData();
            }
        };

        ListenableFuture<DataSize> spill = spiller.spill(pages);
        spill.addListener(spillFinished::countDown, directExecutor());
        try {
            assertThat(pagesWritten.await(10, SECONDS)).isTrue();
            spiller.close();
        }
        finally {
            resume.countDown();
        }
        assertThat(spillFinished.getCount()).isZero();
        assertThat(filesAfterSpill.get()).isEqualTo(1);
        assertThat(availableBytesAfterSpill.get()).isLessThan(diskBytes);
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(account.getAvailableBytes()).isEqualTo(diskBytes);
    }

    private FileSingleStreamSpiller createSpiller(Path spillPath, DiskSpaceReservationAccount account)
    {
        return createSpiller(ImmutableList.of(new SpillDirectory(spillPath, account)));
    }

    private FileSingleStreamSpiller createSpiller(List<SpillDirectory> spillDirectories)
    {
        return createSpiller(spillDirectories, new Duration(1, MINUTES));
    }

    private FileSingleStreamSpiller createSpiller(List<SpillDirectory> spillDirectories, Duration diskSpaceWaitTimeout)
    {
        return createSpiller(spillDirectories, diskSpaceWaitTimeout, _ -> {});
    }

    private FileSingleStreamSpiller createSpiller(List<SpillDirectory> spillDirectories, Duration diskSpaceWaitTimeout, SpillContext spillContext)
    {
        return new FileSingleStreamSpiller(
                createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, NONE),
                Optional.empty(),
                executor,
                spillDirectories,
                new SpillerStats(),
                spillContext,
                newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"),
                () -> {},
                diskSpaceWaitTimeout);
    }

    // Spiller that records the committed disk bytes after each page is spilled
    private FileSingleStreamSpiller createRecordingSpiller(Path spillPath, DiskSpaceReservationAccount account, long diskBytes, List<Long> committedBytes)
    {
        SpillContext spillContext = bytes -> {
            if (bytes > 0) {
                committedBytes.add(diskBytes - account.getAvailableBytes());
            }
        };
        return createSpiller(ImmutableList.of(new SpillDirectory(spillPath, account)), new Duration(1, MINUTES), spillContext);
    }

    // Bytes that the page takes in a spill file
    private long serializedBytes(Path spillPath, Page page)
    {
        DiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> new TestingDiskDevice(DataSize.of(1, GIGABYTE).toBytes()), Ticker.systemTicker());
        FileSingleStreamSpiller spiller = createSpiller(spillPath, diskSpaceManager.createReservationAccount("sizing", spillPath, 1.0));
        getFutureValue(spiller.spill(page));
        long bytes = fileBytes(spillPath);
        spiller.close();
        return bytes;
    }

    private Iterator<Page> fivePages()
    {
        return ImmutableList.of(buildPage(1), buildPage(2), buildPage(3), buildPage(4), buildPage(5)).iterator();
    }

    private static long fileBytes(Path directory)
    {
        try {
            long bytes = 0;
            for (Path file : listFiles(directory)) {
                bytes += Files.size(file);
            }
            return bytes;
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // Cache that never gives space back
    private static ReclaimableDiskCache fullCache(long usedBytes, CountDownLatch reclaimRequested)
    {
        return fullCache(new AtomicLong(usedBytes), reclaimRequested);
    }

    private static ReclaimableDiskCache fullCache(AtomicLong usedBytes, CountDownLatch reclaimRequested)
    {
        return fullCache(usedBytes, reclaimRequested, new CompletableFuture<>());
    }

    private static ReclaimableDiskCache fullCache(AtomicLong usedBytes, CountDownLatch reclaimRequested, CompletableFuture<Void> reclaim)
    {
        return new ReclaimableDiskCache()
        {
            @Override
            public long getUsedBytes()
            {
                return usedBytes.get();
            }

            @Override
            public CompletableFuture<Void> reclaim(long bytes)
            {
                reclaimRequested.countDown();
                return reclaim;
            }
        };
    }

    // Account that records the size of each reservation and signals when a caller waits for one
    private static final class RecordingAccount
            implements DiskSpaceReservationAccount
    {
        private final DiskSpaceReservationAccount delegate;
        private final List<Long> reservedBytes = new CopyOnWriteArrayList<>();
        private final CountDownLatch waitStarted = new CountDownLatch(1);

        private RecordingAccount(DiskSpaceReservationAccount delegate)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
        }

        public List<Long> reservedBytes()
        {
            return ImmutableList.copyOf(reservedBytes);
        }

        public boolean awaitWaiter(long timeout, TimeUnit unit)
                throws InterruptedException
        {
            return waitStarted.await(timeout, unit);
        }

        @Override
        public CompletableFuture<Boolean> reserve(long bytes)
        {
            reservedBytes.add(bytes);
            CompletableFuture<Boolean> reservation = delegate.reserve(bytes);
            CompletableFuture<Boolean> signalling = new CompletableFuture<>()
            {
                @Override
                public Boolean get(long timeout, TimeUnit unit)
                        throws InterruptedException, ExecutionException, TimeoutException
                {
                    waitStarted.countDown();
                    return super.get(timeout, unit);
                }

                @Override
                public boolean cancel(boolean mayInterruptIfRunning)
                {
                    // the cancelled reservation completes this future
                    return reservation.cancel(mayInterruptIfRunning);
                }
            };
            reservation.whenComplete((granted, failure) -> {
                if (failure != null) {
                    signalling.completeExceptionally(failure);
                }
                else {
                    signalling.complete(granted);
                }
            });
            return signalling;
        }

        @Override
        public void addWrittenBytes(long bytes)
        {
            delegate.addWrittenBytes(bytes);
        }

        @Override
        public void releaseReserved(long bytes)
        {
            delegate.releaseReserved(bytes);
        }

        @Override
        public void releaseWritten(long bytes)
        {
            delegate.releaseWritten(bytes);
        }

        @Override
        public long getAvailableBytes()
        {
            return delegate.getAvailableBytes();
        }

        @Override
        public void close()
        {
            delegate.close();
        }
    }

    private FileSingleStreamSpiller createSpiller(PagesSerdeFactory serdeFactory, List<Path> spillPaths, MemoryReservationHandler reservationHandler)
    {
        return new FileSingleStreamSpiller(
                serdeFactory,
                Optional.empty(),
                executor,
                spillPaths.stream()
                        .map(path -> new SpillDirectory(path, DiskSpaceManager.NO_OP.createReservationAccount("spill", path, 1.0)))
                        .collect(toImmutableList()),
                new SpillerStats(),
                _ -> {},
                newRootAggregatedMemoryContext(reservationHandler, 0).newLocalMemoryContext("test"),
                () -> {});
    }

    private static void awaitCompletion(Future<?> future)
            throws InterruptedException, TimeoutException
    {
        try {
            future.get(10, SECONDS);
        }
        catch (ExecutionException _) {
            // the callers assert the failures they expect
        }
    }

    private static void assertSpillFileValues(Path spillFile, PageDeserializer deserializer, Long... expectedValues)
            throws IOException
    {
        try (InputStream input = newInputStream(spillFile)) {
            List<Long> values = new ArrayList<>();
            PagesSerdeUtil.readPages(deserializer, input)
                    .forEachRemaining(page -> values.add(BIGINT.getLong(page.getBlock(0), 0)));
            assertThat(values).containsExactly(expectedValues);
        }
    }

    private Page buildPage()
    {
        return buildPage(42);
    }

    private Page buildPage(int pageNumber)
    {
        return buildPage(pageNumber, 1);
    }

    private Page buildPage(int pageNumber, int positionCount)
    {
        BlockBuilder col1 = BIGINT.createFixedSizeBlockBuilder(positionCount);
        BlockBuilder col2 = DOUBLE.createFixedSizeBlockBuilder(positionCount);
        BlockBuilder col3 = VARBINARY.createBlockBuilder(null, positionCount);

        for (int position = 0; position < positionCount; position++) {
            BIGINT.writeLong(col1, pageNumber);
            DOUBLE.writeDouble(col2, pageNumber + 0.5);
            VARBINARY.writeSlice(col3, Slices.allocate(16).getOutput().appendInt(pageNumber).appendLong(1).slice());
        }

        return new Page(col1.build(), col2.build(), col3.build());
    }

    private static class PeakMemoryReservationHandler
            implements MemoryReservationHandler
    {
        @GuardedBy("this")
        private long reservedBytes;
        @GuardedBy("this")
        private long peakReservedBytes;
        @GuardedBy("this")
        private long limit = Long.MAX_VALUE;

        @Override
        public synchronized ListenableFuture<Void> reserveMemory(String allocationTag, long delta)
        {
            if (delta > 0 && reservedBytes + delta > limit) {
                throw exceededLocalUserMemoryLimit(DataSize.ofBytes(limit), allocationTag);
            }
            reservedBytes += delta;
            peakReservedBytes = max(peakReservedBytes, reservedBytes);
            return immediateVoidFuture();
        }

        @Override
        public boolean tryReserveMemory(String allocationTag, long delta)
        {
            reserveMemory(allocationTag, delta);
            return true;
        }

        public synchronized void setLimit(long limit)
        {
            this.limit = limit;
        }

        public synchronized void resetPeak()
        {
            peakReservedBytes = reservedBytes;
        }

        public synchronized long getReservedBytes()
        {
            return reservedBytes;
        }

        public synchronized long getPeakReservedBytes()
        {
            return peakReservedBytes;
        }
    }

    // pauses each reading thread before the first block of its second page until the test resumes it
    private static class PausingBlockEncodingSerde
            implements BlockEncodingSerde
    {
        private final BlockEncodingSerde delegate;
        private final CountDownLatch firstPagesRead;
        private final CountDownLatch resume;
        private final ThreadLocal<Integer> blocksRead = ThreadLocal.withInitial(() -> 0);

        public PausingBlockEncodingSerde(BlockEncodingSerde delegate, CountDownLatch firstPagesRead, CountDownLatch resume)
        {
            this.delegate = delegate;
            this.firstPagesRead = firstPagesRead;
            this.resume = resume;
        }

        @Override
        public Block readBlock(SliceInput input)
        {
            int blocks = blocksRead.get();
            blocksRead.set(blocks + 1);
            if (blocks == TYPES.size()) {
                firstPagesRead.countDown();
                assertThat(awaitUninterruptibly(resume, 10, SECONDS)).isTrue();
            }
            return delegate.readBlock(input);
        }

        @Override
        public void writeBlock(SliceOutput output, Block block)
        {
            delegate.writeBlock(output, block);
        }

        @Override
        public long estimatedWriteSize(Block block)
        {
            return delegate.estimatedWriteSize(block);
        }

        @Override
        public Type readType(SliceInput sliceInput)
        {
            return delegate.readType(sliceInput);
        }

        @Override
        public void writeType(SliceOutput sliceOutput, Type type)
        {
            delegate.writeType(sliceOutput, type);
        }
    }
}
