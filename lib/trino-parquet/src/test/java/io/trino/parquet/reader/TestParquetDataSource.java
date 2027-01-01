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
package io.trino.parquet.reader;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ListMultimap;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceOutput;
import io.airlift.units.DataSize;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.parquet.ChunkReader;
import io.trino.parquet.DiskRange;
import io.trino.parquet.ParquetDataSource.RangeMergeOptions;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.spi.connector.MemoryContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.slice.Slices.allocate;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.memory.context.AggregatedMemoryContext.newAggregatedMemoryContext;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.AbstractParquetDataSource.mergeDiskRanges;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Math.toIntExact;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestParquetDataSource
{
    // the engine sees memory usage rounded up to this granularity
    private static final long REPORTED_GRANULARITY_BYTES = DataSize.of(1, MEGABYTE).toBytes();

    @ParameterizedTest
    @MethodSource("testPlanReadOrderingProvider")
    public void testPlanReadOrdering(DataSize maxBufferSize)
            throws IOException
    {
        Slice testingInput = createTestingInput();
        TestingParquetDataSource dataSource = new TestingParquetDataSource(
                testingInput,
                ParquetReaderOptions.builder().withMaxBufferSize(maxBufferSize).build());

        ListMultimap<String, ChunkReader> chunkReaders = dataSource.planChunksRead(
                ImmutableListMultimap.<String, DiskRange>builder()
                        .putAll("test", new DiskRange(0, 200), new DiskRange(400, 100), new DiskRange(700, 200))
                        .build(),
                newSimpleAggregatedMemoryContext());
        assertThat(chunkReaders.get("test"))
                .map(ChunkReader::read)
                .isEqualTo(ImmutableList.of(
                        testingInput.slice(0, 200),
                        testingInput.slice(400, 100),
                        testingInput.slice(700, 200)));
    }

    public static Stream<DataSize> testPlanReadOrderingProvider()
    {
        return Stream.of(
                DataSize.ofBytes(200), // Mix of large and small ranges
                DataSize.ofBytes(100000000)); // All small ranges
    }

    @Test
    public void testMemoryAccounting()
            throws IOException
    {
        Slice testingInput = createTestingInput();
        TestingParquetDataSource dataSource = new TestingParquetDataSource(
                testingInput,
                ParquetReaderOptions.builder().withMaxBufferSize(DataSize.ofBytes(500)).build());
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        ListMultimap<String, ChunkReader> chunkReaders = dataSource.planChunksRead(ImmutableListMultimap.<String, DiskRange>builder()
                        .put("1", new DiskRange(0, 200))
                        .put("2", new DiskRange(400, 100))
                        .put("3", new DiskRange(700, 200))
                        .build(),
                memoryContext);

        ChunkReader firstReader = getOnlyElement(chunkReaders.get("1"));
        ChunkReader secondReader = getOnlyElement(chunkReaders.get("2"));
        ChunkReader thirdReader = getOnlyElement(chunkReaders.get("3"));
        assertThat(memoryContext.getBytes()).isEqualTo(0);
        firstReader.read();
        // first and second range are merged
        assertThat(memoryContext.getBytes()).isEqualTo(500);
        firstReader.free();
        // since the second reader is not freed, the memory is still retained
        assertThat(memoryContext.getBytes()).isEqualTo(500);
        thirdReader.read();
        // third reader is standalone so only retains its size
        assertThat(memoryContext.getBytes()).isEqualTo(700);
        thirdReader.free();
        // third reader is standalone, free releases the memory
        assertThat(memoryContext.getBytes()).isEqualTo(500);
        secondReader.read();
        // second reader is merged with the first, read only accesses already cached data
        assertThat(memoryContext.getBytes()).isEqualTo(500);
        secondReader.free();
        // both readers using merged reader are freed, all memory is released
        assertThat(memoryContext.getBytes()).isEqualTo(0);
    }

    @Test
    public void testFailedReadReleasesRange()
            throws IOException
    {
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        IOException readFailure = new IOException("read failed");
        TestingParquetDataSource dataSource = new TestingParquetDataSource(createTestingInput(), ParquetReaderOptions.defaultOptions())
        {
            @Override
            protected void readInternal(long position, byte[] buffer, int bufferOffset, int bufferLength)
                    throws IOException
            {
                // the range is charged before it is read
                assertThat(memoryContext.getBytes()).isEqualTo(200);
                throw readFailure;
            }
        };
        ListMultimap<String, ChunkReader> chunkReaders = dataSource.planChunksRead(ImmutableListMultimap.of("1", new DiskRange(0, 200)), memoryContext);
        ChunkReader reader = getOnlyElement(chunkReaders.get("1"));

        // a failed read rethrows its failure and releases its charge
        assertThatThrownBy(reader::read).isSameAs(readFailure);
        assertThat(memoryContext.getBytes()).isEqualTo(0);
    }

    @Test
    public void testPrefetchLimits()
            throws Exception
    {
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (BlockingParquetDataSource dataSource = new BlockingParquetDataSource(createTestingInput(), prefetchOptions(400))) {
            List<ChunkReader> readers = planSeparateReads(dataSource, memoryContext, 3);
            readers.forEach(reader -> reader.prefetch(true));
            // the third range would exceed the maximum size of the unused ranges
            assertThat(readers).extracting(ChunkReader::isReadStarted).containsExactly(true, true, false);
            assertThat(memoryContext.getBytes()).isEqualTo(400);

            // a range that was used does not count anymore, even though it is still in memory
            dataSource.unblockPrefetches();
            assertThat(readers.get(0).read()).isEqualTo(createTestingInput().slice(0, 200));
            readers.get(2).prefetch(true);
            assertThat(readers.get(2).isReadStarted()).isTrue();
            assertThat(memoryContext.getBytes()).isEqualTo(600);

            readers.forEach(ChunkReader::free);
        }
        assertThat(memoryContext.getBytes()).isEqualTo(0);

        // a range which is freed during its read makes room for another one at once, and releases its memory once the read has ended
        try (BlockingParquetDataSource dataSource = new BlockingParquetDataSource(createTestingInput(), prefetchOptions(400))) {
            List<ChunkReader> readers = planSeparateReads(dataSource, memoryContext, 4);
            readers.get(0).prefetch(true);
            readers.get(1).prefetch(true);
            dataSource.awaitStartedPrefetches(2);
            readers.get(0).free();
            readers.get(2).prefetch(true);
            assertThat(readers.get(2).isReadStarted()).isTrue();
            assertEventually(() -> {
                // there is no space for this range, but trying to prefetch it releases the memory of the freed one
                readers.get(3).prefetch(true);
                assertThat(readers.get(3).isReadStarted()).isFalse();
                assertThat(memoryContext.getBytes()).isEqualTo(400);
            });
            readers.subList(1, 4).forEach(ChunkReader::free);
        }
        assertThat(memoryContext.getBytes()).isEqualTo(0);

        // ranges which are not needed soon leave half of the maximum size to the others
        try (BlockingParquetDataSource dataSource = new BlockingParquetDataSource(createTestingInput(), prefetchOptions(400))) {
            List<ChunkReader> readers = planSeparateReads(dataSource, memoryContext, 3);
            readers.get(0).prefetch(false);
            readers.get(1).prefetch(false);
            readers.get(2).prefetch(true);
            assertThat(readers).extracting(ChunkReader::isReadStarted).containsExactly(true, false, true);
            readers.forEach(ChunkReader::free);
        }
        assertThat(memoryContext.getBytes()).isEqualTo(0);

        // a prefetch over the limit of running prefetches does not happen, and the range is read when it is needed
        try (BlockingParquetDataSource dataSource = new BlockingParquetDataSource(createTestingInput(), prefetchOptions(1000), 1)) {
            List<ChunkReader> readers = planSeparateReads(dataSource, memoryContext, 2);
            readers.forEach(reader -> reader.prefetch(true));
            assertThat(readers).extracting(ChunkReader::isReadStarted).containsExactly(true, false);
            assertThat(memoryContext.getBytes()).isEqualTo(200);
            assertThat(readers.get(1).read()).isEqualTo(createTestingInput().slice(1000, 200));
            readers.forEach(ChunkReader::free);
        }
        assertThat(memoryContext.getBytes()).isEqualTo(0);
    }

    @Test
    public void testRefusedMemoryCharge()
            throws IOException
    {
        // memory for a single range
        AtomicLong reservedBytes = new AtomicLong();
        AggregatedMemoryContext memoryContext = newAggregatedMemoryContext(bytes -> {
            if (bytes > DataSize.of(1, MEGABYTE).toBytes()) {
                throw new IllegalStateException("memory limit exceeded");
            }
            reservedBytes.set(bytes);
        });
        Slice input = allocate(toIntExact(DataSize.of(2, MEGABYTE).toBytes()));
        DataSize rangeSize = DataSize.of(1, MEGABYTE);
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxBufferSize(rangeSize)
                .withPrefetchEnabled(true)
                .build();
        try (BlockingParquetDataSource dataSource = new BlockingParquetDataSource(input, options)) {
            dataSource.unblockPrefetches();
            List<ChunkReader> readers = planTwoReads(dataSource, memoryContext);
            readers.forEach(reader -> reader.prefetch(true));
            assertThat(readers).extracting(ChunkReader::isReadStarted).containsExactly(true, false);
            assertThat(memoryContext.getBytes()).isEqualTo(rangeSize.toBytes());

            readers.get(0).read();
            readers.get(0).free();
            assertThat(reservedBytes.get()).isZero();

            // nothing else is prefetched, and the range is read when it is needed
            readers.get(1).prefetch(true);
            assertThat(readers.get(1).isReadStarted()).isFalse();
            assertThat(readers.get(1).read().length()).isEqualTo(rangeSize.toBytes());
            readers.get(1).free();
        }
        assertThat(reservedBytes.get()).isZero();

        // a running prefetch gives up its memory for a range which is needed now, and its own range is read again when it is needed
        try (BlockingParquetDataSource dataSource = new BlockingParquetDataSource(input, options)) {
            List<ChunkReader> readers = planTwoReads(dataSource, memoryContext);
            readers.get(0).prefetch(true);
            assertThat(readers.get(0).isReadStarted()).isTrue();
            assertThat(readers.get(1).read().length()).isEqualTo(rangeSize.toBytes());
            assertThat(memoryContext.getBytes()).isEqualTo(rangeSize.toBytes());
            readers.get(1).free();

            assertThat(readers.get(0).read().length()).isEqualTo(rangeSize.toBytes());
            assertThat(dataSource.getDirectReads()).containsExactly(new DiskRange(rangeSize.toBytes(), rangeSize.toBytes()), new DiskRange(0, rangeSize.toBytes()));
            readers.get(0).free();
        }
        assertThat(reservedBytes.get()).isZero();
    }

    private static List<ChunkReader> planTwoReads(BlockingParquetDataSource dataSource, AggregatedMemoryContext memoryContext)
    {
        List<ChunkReader> readers = ImmutableList.copyOf(dataSource.planChunksRead(
                ImmutableListMultimap.of("1", new DiskRange(0, dataSource.getEstimatedSize())),
                memoryContext).values());
        assertThat(readers).hasSize(2);
        return readers;
    }

    @Test
    public void testFailedPrefetch()
            throws IOException
    {
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        IOException readFailure = new IOException("read failed");
        try (BlockingParquetDataSource dataSource = new BlockingParquetDataSource(createTestingInput(), prefetchOptions(1000))) {
            List<ChunkReader> readers = planSeparateReads(dataSource, memoryContext, 2);
            readers.forEach(reader -> reader.prefetch(true));
            dataSource.failPrefetches(readFailure);

            // the failure is thrown when the range is needed
            assertThatThrownBy(readers.get(0)::read).isSameAs(readFailure);
            assertThat(memoryContext.getBytes()).isEqualTo(200);
            // the failure of a range which is not needed is ignored
            readers.forEach(ChunkReader::free);
        }
        assertThat(memoryContext.getBytes()).isEqualTo(0);
    }

    @Test
    public void testInterruptedWhileWaitingForPrefetch()
            throws IOException
    {
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        try (BlockingParquetDataSource dataSource = new BlockingParquetDataSource(createTestingInput(), prefetchOptions(1000))) {
            ChunkReader reader = planSeparateReads(dataSource, memoryContext, 1).getFirst();
            reader.prefetch(true);
            Thread.currentThread().interrupt();
            assertThatThrownBy(reader::read).isInstanceOf(InterruptedIOException.class);
            assertThat(Thread.interrupted()).isTrue();
        }
        assertThat(memoryContext.getBytes()).isEqualTo(0);
    }

    private static ParquetReaderOptions prefetchOptions(long maxPrefetchBytes)
    {
        return ParquetReaderOptions.builder()
                .withMaxBufferSize(DataSize.ofBytes(200))
                .withPrefetchEnabled(true)
                .withMaxPrefetchSize(DataSize.ofBytes(maxPrefetchBytes))
                .build();
    }

    /**
     * Plans the reads of ranges of 200 bytes at every multiple of 1000 bytes
     */
    private static List<ChunkReader> planSeparateReads(BlockingParquetDataSource dataSource, AggregatedMemoryContext memoryContext, int count)
    {
        ImmutableListMultimap.Builder<String, DiskRange> ranges = ImmutableListMultimap.builder();
        for (int i = 0; i < count; i++) {
            ranges.put("test", new DiskRange(i * 1000L, 200));
        }
        return dataSource.planChunksRead(ranges.build(), memoryContext).get("test");
    }

    @Test
    public void testMemoryGrantedBeforeRead()
            throws IOException
    {
        List<String> events = new ArrayList<>();
        AtomicBoolean refuse = new AtomicBoolean();
        RuntimeException refusal = new RuntimeException("refused");
        AtomicBoolean failRead = new AtomicBoolean();
        IOException readFailure = new IOException("read failed");
        MemoryContext engine = new MemoryContext()
        {
            @Override
            public void setBytes(long currentBytes)
            {
                events.add("report " + currentBytes);
            }

            @Override
            public void waitForMemory()
            {
                events.add("wait");
                if (refuse.get()) {
                    throw refusal;
                }
            }
        };
        TestingParquetDataSource dataSource = new TestingParquetDataSource(
                createTestingInput(),
                ParquetReaderOptions.builder().withMaxBufferSize(DataSize.ofBytes(500)).build())
        {
            @Override
            protected void readInternal(long position, byte[] buffer, int bufferOffset, int bufferLength)
                    throws IOException
            {
                events.add("read " + bufferLength);
                if (failRead.get()) {
                    throw readFailure;
                }
                super.readInternal(position, buffer, bufferOffset, bufferLength);
            }
        };
        AggregatedMemoryContext memoryContext = newAggregatedMemoryContext(engine);
        ListMultimap<String, ChunkReader> chunkReaders = dataSource.planChunksRead(ImmutableListMultimap.<String, DiskRange>builder()
                        .put("1", new DiskRange(0, 200))
                        .put("2", new DiskRange(400, 100))
                        .put("3", new DiskRange(700, 200))
                        .build(),
                memoryContext);
        ChunkReader firstReader = getOnlyElement(chunkReaders.get("1"));
        ChunkReader secondReader = getOnlyElement(chunkReaders.get("2"));
        ChunkReader thirdReader = getOnlyElement(chunkReaders.get("3"));
        assertThat(events).isEmpty();

        firstReader.read();
        // the merged first and second ranges are charged and granted before they are read
        assertThat(events).containsExactly("report " + REPORTED_GRANULARITY_BYTES, "wait", "read 500");

        events.clear();
        secondReader.read();
        // a range already read for another chunk does not wait again
        assertThat(events).isEmpty();

        refuse.set(true);
        assertThatThrownBy(thirdReader::read).isSameAs(refusal);
        // a refused range is released without being read
        assertThat(events).containsExactly("wait");
        assertThat(memoryContext.getBytes()).isEqualTo(500);

        refuse.set(false);
        failRead.set(true);
        events.clear();
        assertThatThrownBy(thirdReader::read).isSameAs(readFailure);
        // a failed read keeps its own failure and releases its charge without waiting again
        assertThat(events).containsExactly("wait", "read 200");
        assertThat(memoryContext.getBytes()).isEqualTo(500);

        events.clear();
        thirdReader.free();
        firstReader.free();
        secondReader.free();
        // the last references to the shared range release everything without waiting
        assertThat(events).containsExactly("report 0");
        assertThat(memoryContext.getBytes()).isZero();
    }

    private enum Advance
    {
        NEXT_CHUNK,
        SKIP,
        REFUSED,
    }

    @ParameterizedTest
    @EnumSource(Advance.class)
    public void testChunkReleasedBeforeNextChunkWaits(Advance advance)
            throws IOException
    {
        Slice testingInput = createTestingInput();
        List<String> events = new ArrayList<>();
        AtomicInteger reads = new AtomicInteger();
        RuntimeException refusal = new RuntimeException("refused");
        AtomicReference<AggregatedMemoryContext> memoryContext = new AtomicReference<>();
        List<AtWait> atSecondWait = new ArrayList<>();
        MemoryContext engine = new MemoryContext()
        {
            private long reported;

            @Override
            public void setBytes(long currentBytes)
            {
                events.add("report " + currentBytes);
                reported = currentBytes;
            }

            @Override
            public void waitForMemory()
            {
                events.add("wait");
                if (reads.get() == 1) {
                    // the second chunk waits before it is read, so record what is charged now
                    atSecondWait.add(new AtWait(memoryContext.get().getBytes(), reported));
                    if (advance == Advance.REFUSED) {
                        throw refusal;
                    }
                }
            }
        };
        TestingParquetDataSource dataSource = new TestingParquetDataSource(
                testingInput,
                ParquetReaderOptions.builder().withMaxBufferSize(DataSize.ofBytes(500)).build())
        {
            @Override
            protected void readInternal(long position, byte[] buffer, int bufferOffset, int bufferLength)
                    throws IOException
            {
                events.add("read " + bufferLength);
                reads.incrementAndGet();
                super.readInternal(position, buffer, bufferOffset, bufferLength);
            }
        };
        memoryContext.set(newAggregatedMemoryContext(engine));
        // a range larger than the buffer size is read as a 500 byte chunk, then a 200 byte chunk
        ChunkedInputStream input = getOnlyElement(dataSource.planRead(ImmutableListMultimap.of("column", new DiskRange(0, 700)), memoryContext.get()).values());

        input.getSlice(advance == Advance.SKIP ? 100 : 500);
        switch (advance) {
            case NEXT_CHUNK -> assertThat(input.getSlice(200)).isEqualTo(testingInput.slice(500, 200));
            case SKIP -> {
                input.skipTo(600);
                assertThat(input.getSlice(100)).isEqualTo(testingInput.slice(600, 100));
            }
            case REFUSED -> assertThatThrownBy(() -> input.getSlice(200)).isSameAs(refusal);
        }

        // the first chunk's range is released before the second chunk is charged and waits,
        // so while it waits only the second chunk is charged, rounded up for the engine
        AtWait atWait = getOnlyElement(atSecondWait);
        assertThat(atWait.bytes()).isEqualTo(200);
        assertThat(atWait.reportedBytes()).isEqualTo(REPORTED_GRANULARITY_BYTES);
        if (advance == Advance.REFUSED) {
            // a refused chunk is released without being read
            assertThat(events).containsExactly("report " + REPORTED_GRANULARITY_BYTES, "wait", "read 500", "report 0", "report " + REPORTED_GRANULARITY_BYTES, "wait", "report 0");
        }
        else {
            assertThat(events).containsExactly("report " + REPORTED_GRANULARITY_BYTES, "wait", "read 500", "report 0", "report " + REPORTED_GRANULARITY_BYTES, "wait", "read 200");
        }

        events.clear();
        input.close();
        // closing releases what is still charged, once
        if (advance == Advance.REFUSED) {
            assertThat(events).isEmpty();
        }
        else {
            assertThat(events).containsExactly("report 0");
        }
        assertThat(memoryContext.get().getBytes()).isZero();
    }

    @Test
    public void testChunkedInputStreamLazyLoading()
            throws IOException
    {
        Slice testingInput = createTestingInput();
        TestingParquetDataSource dataSource = new TestingParquetDataSource(
                testingInput,
                ParquetReaderOptions.builder()
                        .withMaxBufferSize(DataSize.ofBytes(500))
                        .withMaxMergeDistance(DataSize.ofBytes(0))
                        .build());
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        Map<String, ChunkedInputStream> inputStreams = dataSource.planRead(
                ImmutableListMultimap.<String, DiskRange>builder()
                        .put("1", new DiskRange(0, 200))
                        .put("1", new DiskRange(250, 50))
                        .put("2", new DiskRange(400, 100))
                        .put("2", new DiskRange(700, 200))
                        .build(),
                memoryContext);
        assertThat(memoryContext.getBytes()).isEqualTo(0);

        inputStreams.get("1").getSlice(200);
        assertThat(memoryContext.getBytes()).isEqualTo(200);

        inputStreams.get("2").getSlice(100);
        assertThat(memoryContext.getBytes()).isEqualTo(200 + 100);

        inputStreams.get("1").close();
        assertThat(memoryContext.getBytes()).isEqualTo(100);
    }

    @Test
    public void testMergeSmallReads()
            throws IOException
    {
        Slice testingInput = createTestingInput();
        TestingParquetDataSource dataSource = new TestingParquetDataSource(
                testingInput,
                ParquetReaderOptions.builder()
                        .withMaxBufferSize(DataSize.ofBytes(500))
                        .withMaxMergeDistance(DataSize.ofBytes(300))
                        .build());
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        Map<String, ChunkedInputStream> inputStreams = dataSource.planRead(
                ImmutableListMultimap.<String, DiskRange>builder()
                        .put("1", new DiskRange(0, 200))
                        .put("1", new DiskRange(250, 50))
                        .put("2", new DiskRange(400, 100))
                        .put("2", new DiskRange(600, 200))
                        .put("3", new DiskRange(1100, 50))
                        .put("3", new DiskRange(1500, 50))
                        .build(),
                memoryContext);
        assertThat(memoryContext.getBytes()).isEqualTo(0);

        inputStreams.get("1").getSlice(200);
        // Reads are merged only upto 500 bytes due to max-buffer-size
        assertThat(memoryContext.getBytes()).isEqualTo(500);

        inputStreams.get("2").getSlice(100);
        // no extra read needed
        assertThat(memoryContext.getBytes()).isEqualTo(500);

        inputStreams.get("1").close();
        inputStreams.get("2").close();
        assertThat(memoryContext.getBytes()).isEqualTo(0);

        inputStreams.get("3").getSlice(50);
        // no merged read due to max-merge-distance
        assertThat(memoryContext.getBytes()).isEqualTo(50);
    }

    @Test
    public void testBoundedRangeMergeOptions()
    {
        DiskRange small = new DiskRange(0, 500);
        DiskRange large = new DiskRange(0, 32 * 1024);
        DiskRange oversized = new DiskRange(0, 2 * 1024 * 1024);

        // Only small gaps can be larger than the useful bytes they add.
        assertThat(mergeBoundedRanges(small, new DiskRange(8_500, 500))).containsExactly(new DiskRange(0, 9_000));
        DiskRange distant = new DiskRange(256 * 1024, 500);
        assertThat(mergeBoundedRanges(small, distant)).containsExactly(small, distant);
        DiskRange tinyPayload = new DiskRange(500 + 20 * 1024, 500);
        assertThat(mergeBoundedRanges(small, tinyPayload)).containsExactly(small, tinyPayload);
        assertThat(mergeBoundedRanges(large, new DiskRange(56 * 1024, 32 * 1024))).containsExactly(new DiskRange(0, 88 * 1024));

        // A large contiguous prefix must not subsidize an expensive gap for a tiny tail.
        DiskRange tail = new DiskRange(232 * 1024, 500);
        assertThat(mergeBoundedRanges(new DiskRange(0, 64 * 1024), new DiskRange(64 * 1024, 64 * 1024), new DiskRange(128 * 1024, 64 * 1024), tail))
                .containsExactly(new DiskRange(0, 192 * 1024), tail);

        // Previously bridged small gaps count against the total amplification budget too.
        DiskRange first = new DiskRange(0, 1);
        DiskRange second = new DiskRange(8_193, 1);
        DiskRange third = new DiskRange(8_194 + 10 * 1024, 10 * 1024);
        assertThat(mergeBoundedRanges(first, second, third)).containsExactly(new DiskRange(0, 8_194), third);

        // A single oversized range can absorb contained ranges but cannot grow.
        DiskRange adjacent = new DiskRange(oversized.end(), 500);
        assertThat(mergeBoundedRanges(oversized, adjacent)).containsExactly(oversized, adjacent);
        assertThat(mergeBoundedRanges(oversized, new DiskRange(1024 * 1024, 100))).containsExactly(oversized);
        assertThat(mergeBoundedRanges(small, oversized)).containsExactly(oversized);
        assertThat(mergeBoundedRanges(new DiskRange(0, 4096), new DiskRange(1024, 2048), new DiskRange(3072, 4096), distant))
                .containsExactly(new DiskRange(0, 7168), distant);

        // The reader's merge distance remains an upper bound.
        DiskRange nearby = new DiskRange(4_500, 500);
        assertThat(mergeDiskRanges(
                ImmutableList.of(small, nearby),
                DataSize.of(2, KILOBYTE),
                DataSize.of(8, MEGABYTE),
                new RangeMergeOptions(DataSize.of(64, KILOBYTE), DataSize.of(1, MEGABYTE), DataSize.of(8, KILOBYTE))))
                .containsExactly(small, nearby);
        assertThatThrownBy(() -> new RangeMergeOptions(DataSize.of(1, KILOBYTE), DataSize.of(4, KILOBYTE), DataSize.of(2, KILOBYTE)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("smallGap");
    }

    private static List<DiskRange> mergeBoundedRanges(DiskRange... ranges)
    {
        return mergeDiskRanges(
                ImmutableList.copyOf(ranges),
                DataSize.of(1, MEGABYTE),
                DataSize.of(8, MEGABYTE),
                new RangeMergeOptions(DataSize.of(64, KILOBYTE), DataSize.of(1, MEGABYTE), DataSize.of(8, KILOBYTE)));
    }

    @Test
    public void testBoundedPlanReadContainedAndOverlappingRanges()
            throws IOException
    {
        Slice testingInput = createTestingInput();
        TrackingParquetDataSource dataSource = new TrackingParquetDataSource(
                testingInput,
                ParquetReaderOptions.builder()
                        .withMaxBufferSize(DataSize.ofBytes(2000))
                        .withMaxMergeDistance(DataSize.ofBytes(2000))
                        .build());
        // maxReadSize (500) < maxBufferSize (2000): ranges [0, 1000) and [500, 1500) stay separate,
        // while contained range [600, 700) must be assigned to only one read and return exact 100 bytes.
        RangeMergeOptions bounded = new RangeMergeOptions(DataSize.ofBytes(500), DataSize.ofBytes(500), DataSize.ofBytes(100));
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        Map<String, ChunkedInputStream> streams = dataSource.planRead(
                ImmutableListMultimap.<String, DiskRange>builder()
                        .put("outer1", new DiskRange(0, 1000))
                        .put("outer2", new DiskRange(500, 1000))
                        .put("inner", new DiskRange(600, 100))
                        .put("sameStart", new DiskRange(0, 100))
                        .build(),
                memoryContext,
                bounded);
        try {
            assertThat(streams.get("inner").readAllBytes()).isEqualTo(testingInput.slice(600, 100).getBytes());
            assertThat(streams.get("sameStart").readAllBytes()).isEqualTo(testingInput.slice(0, 100).getBytes());
            assertThat(streams.get("outer1").readAllBytes()).isEqualTo(testingInput.slice(0, 1000).getBytes());
            assertThat(streams.get("outer2").readAllBytes()).isEqualTo(testingInput.slice(500, 1000).getBytes());
        }
        finally {
            streams.values().forEach(ChunkedInputStream::close);
        }
        assertThat(dataSource.getRangeReads()).containsExactlyInAnyOrder(new DiskRange(0, 1000), new DiskRange(500, 1000));
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testRangeOrderAtSameOffset()
            throws IOException
    {
        Slice input = createTestingInput();
        TrackingParquetDataSource source = new TrackingParquetDataSource(input, ParquetReaderOptions.defaultOptions());
        var ranges = ImmutableListMultimap.of("key", new DiskRange(1, 2), "key", new DiskRange(1, 4));
        try (ChunkedInputStream stream = source.planRead(ranges, newSimpleAggregatedMemoryContext()).get("key")) {
            assertThat(stream.readNBytes(2)).isEqualTo(input.slice(1, 2).getBytes());
            assertThat(stream.readAllBytes()).isEqualTo(input.slice(1, 4).getBytes());
        }
        assertThat(source.getRangeReads()).containsExactly(new DiskRange(1, 4));
    }

    @Test
    public void testPruningPrefetcherLookaheadAndNonMonotonicOffsets()
            throws Exception
    {
        Slice input = allocate(4000);
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        // maxBufferSize=200, maxMergeDistance=300:
        // "s0" [0, 50) and "s2" [100, 150) merge into [0, 150) (readOffset=0),
        // "large" [50, 300) exceeds maxBufferSize -> split into [50, 250) + [250, 300) (readOffset=50),
        // "s3" [1000, 1050) and "s4" [2000, 2050) stay separate.
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxBufferSize(DataSize.ofBytes(200))
                .withMaxMergeDistance(DataSize.ofBytes(300))
                .withPrefetchEnabled(true)
                .withMaxPrefetchSize(DataSize.ofBytes(2000))
                .build();
        try (BlockingParquetDataSource dataSource = new BlockingParquetDataSource(input, options, 2)) {
            List<String> keys = ImmutableList.of("s0", "large", "s2", "s3", "s4");
            Map<String, ChunkedInputStream> streams = dataSource.planRead(
                    ImmutableListMultimap.<String, DiskRange>builder()
                            .put("s0", new DiskRange(0, 50))
                            .put("large", new DiskRange(50, 250))
                            .put("s2", new DiskRange(100, 50))
                            .put("s3", new DiskRange(1000, 50))
                            .put("s4", new DiskRange(2000, 50))
                            .build(),
                    memoryContext);
            try {
                PruningPrefetcher prefetcher = PruningPrefetcher.create(dataSource, keys, streams);
                assertThat(prefetcher).isNotNull();

                // At index 0 ("s0", readOffset=0): "large" (50) and "s3" (1000) prefetch (limiter cap=2),
                // "s2" shares readOffset=0 so it is skipped, and "s4" waits for a limiter slot.
                prefetcher.prefetchAhead(0);
                assertThat(dataSource.awaitStartedPrefetches(2))
                        .containsExactly(new DiskRange(50, 200), new DiskRange(1000, 50));
                assertThat(streams.get("s4").isFirstChunkReadStarted()).isFalse();

                // Unblock and consume "large" (index 1); now "s4" gets prefetched.
                dataSource.unblockPrefetches();
                streams.get("s0").getSlice(50);
                streams.get("s0").close();
                prefetcher.prefetchAhead(1);
                streams.get("large").getSlice(250);
                streams.get("large").close();
                prefetcher.prefetchAhead(2);
                assertThat(dataSource.awaitStartedPrefetches(1))
                        .containsExactly(new DiskRange(2000, 50));
            }
            finally {
                streams.values().forEach(ChunkedInputStream::close);
            }
        }
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testPruningPrefetcherLookaheadCapAndEviction()
            throws Exception
    {
        int totalStreams = 20;
        Slice input = allocate(totalStreams * 1000);
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        ParquetReaderOptions options = ParquetReaderOptions.builder()
                .withMaxBufferSize(DataSize.ofBytes(200))
                .withMaxMergeDistance(DataSize.ofBytes(0))
                .withPrefetchEnabled(true)
                .withMaxPrefetchSize(DataSize.ofBytes(10_000))
                .build();
        try (BlockingParquetDataSource dataSource = new BlockingParquetDataSource(input, options, totalStreams)) {
            ImmutableList.Builder<Integer> keysBuilder = ImmutableList.builder();
            ImmutableListMultimap.Builder<Integer, DiskRange> rangesBuilder = ImmutableListMultimap.builder();
            for (int i = 0; i < totalStreams; i++) {
                keysBuilder.add(i);
                rangesBuilder.put(i, new DiskRange(i * 1000L, 100));
            }
            List<Integer> keys = keysBuilder.build();
            Map<Integer, ChunkedInputStream> streams = dataSource.planRead(rangesBuilder.build(), memoryContext);
            try {
                PruningPrefetcher prefetcher = PruningPrefetcher.create(dataSource, keys, streams);
                assertThat(prefetcher).isNotNull();

                // Even with limiter capacity = 20, lookahead caps in-flight prefetches at 16 (indices 1..16)
                prefetcher.prefetchAhead(0);
                assertThat(dataSource.awaitStartedPrefetches(16)).hasSize(16);
                assertThat(streams.get(16).isFirstChunkReadStarted()).isTrue();
                assertThat(streams.get(17).isFirstChunkReadStarted()).isFalse();

                // Advancing past indices 1..3 evicts them from the lookahead window and starts indices 17..19
                dataSource.unblockPrefetches();
                for (int i = 0; i < 4; i++) {
                    streams.get(i).getSlice(100);
                    streams.get(i).close();
                }
                prefetcher.prefetchAhead(3);
                assertThat(dataSource.awaitStartedPrefetches(3))
                        .containsExactly(new DiskRange(17_000, 100), new DiskRange(18_000, 100), new DiskRange(19_000, 100));
            }
            finally {
                streams.values().forEach(ChunkedInputStream::close);
            }
        }
        assertThat(memoryContext.getBytes()).isZero();
    }

    private static Slice createTestingInput()
    {
        Slice testingInput = allocate(4000);
        SliceOutput out = testingInput.getOutput();
        IntStream.range(0, 1000).forEach(out::appendInt);
        return testingInput;
    }

    // what is charged, and what the engine was told, while the second chunk waits
    private record AtWait(long bytes, long reportedBytes) {}
}
