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

import com.google.common.collect.AbstractIterator;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterators;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceInput;
import io.airlift.slice.SliceOutput;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.ExceededMemoryLimitException;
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
import io.trino.spi.type.Type;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.io.File;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.MoreFiles.listFiles;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.trino.ExceededMemoryLimitException.exceededLocalUserMemoryLimit;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.PagesSerdes.createSpillingPagesSerdeFactory;
import static io.trino.memory.context.AggregatedMemoryContext.newRootAggregatedMemoryContext;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.PageAssertions.assertPagesEqual;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.lang.Math.max;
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

    @Test
    public void testCloseDuringSpill()
            throws Exception
    {
        Path spillPath = Files.createTempDirectory("tmp");
        CountDownLatch firstPageWritten = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        PeakMemoryReservationHandler reservationHandler = new PeakMemoryReservationHandler();
        FileSingleStreamSpiller spiller = createSpiller(createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, NONE), ImmutableList.of(spillPath), reservationHandler);

        // the page iterator pauses the write after the first page until the test resumes it
        ListenableFuture<DataSize> spill = spiller.spill(new AbstractIterator<>()
        {
            private int pageCount;

            @Override
            protected Page computeNext()
            {
                return switch (pageCount++) {
                    case 0 -> buildPage();
                    case 1 -> {
                        firstPageWritten.countDown();
                        assertThat(awaitUninterruptibly(resume, 10, SECONDS)).isTrue();
                        // a larger page grows the serializer after close
                        yield buildPage(42, 1000);
                    }
                    default -> endOfData();
                };
            }
        });
        try {
            assertThat(firstPageWritten.await(10, SECONDS)).isTrue();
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
                    ImmutableList.of(validSpillPath, missingSpillPath),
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

            // The spillers release their memory reservations when they are closed, therefore at this point
            // they will have non-zero memory reservation.
            // assertEquals(memoryContext.getBytes(), 0);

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
        // Create two temporary directories to be used for spilling
        File spillPath1 = Files.createTempDirectory("tmp1").toFile();
        File spillPath2 = Files.createTempDirectory("tmp2").toFile();
        try {
            // Set up serializer and memory tracking objects
            SpillerStats stats = new SpillerStats();
            PagesSerdeFactory serdeFactory = createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, NONE);
            PeakMemoryReservationHandler reservationHandler = new PeakMemoryReservationHandler();
            LocalMemoryContext memoryContext = newRootAggregatedMemoryContext(reservationHandler, 0).newLocalMemoryContext("test");
            PageSerializer serializer = serdeFactory.createSerializer(Optional.empty());
            PageDeserializer deserializer = serdeFactory.createDeserializer(Optional.empty());

            // Rotate between the two files using round-robin distribution
            List<Path> spillPaths = ImmutableList.of(spillPath1.toPath(), spillPath2.toPath());
            FileSingleStreamSpiller spiller = new FileSingleStreamSpiller(
                    serdeFactory,
                    Optional.empty(),
                    executor,
                    spillPaths,
                    stats,
                    _ -> {},
                    memoryContext,
                    () -> {});
            long fileBufferBytes = spillPaths.size() * (long) SpillFile.BUFFER_SIZE;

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
            // the serializer is counted while writing, and released when the spill completes
            assertThat(reservationHandler.getPeakReservedBytes()).isGreaterThan(fileBufferBytes);
            assertThat(reservationHandler.getReservedBytes()).isEqualTo(fileBufferBytes);

            // Read pages using the provided function and verify order
            reservationHandler.resetPeak();
            List<Page> pages = readPages.apply(spiller);
            assertThat(pages).hasSize(4);
            // deserializer memory is counted while reading, and released when the read completes
            assertThat(reservationHandler.getPeakReservedBytes()).isGreaterThan(fileBufferBytes);
            assertThat(reservationHandler.getReservedBytes()).isEqualTo(fileBufferBytes);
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
            assertThat(reservationHandler.getReservedBytes()).isEqualTo(0);
        }
        finally {
            // Clean up temporary directories
            deleteRecursively(spillPath1.toPath(), ALLOW_INSECURE);
            deleteRecursively(spillPath2.toPath(), ALLOW_INSECURE);
        }
    }

    private FileSingleStreamSpiller createSpiller(PagesSerdeFactory serdeFactory, List<Path> spillPaths, MemoryReservationHandler reservationHandler)
    {
        return new FileSingleStreamSpiller(
                serdeFactory,
                Optional.empty(),
                executor,
                spillPaths,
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
