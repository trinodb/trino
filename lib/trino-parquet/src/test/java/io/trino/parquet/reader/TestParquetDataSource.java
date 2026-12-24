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
import com.google.common.collect.Iterables;
import com.google.common.collect.ListMultimap;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceOutput;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.parquet.ChunkReader;
import io.trino.parquet.DiskRange;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.spi.connector.MemoryContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.memory.context.AggregatedMemoryContext.newAggregatedMemoryContext;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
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

        ChunkReader firstReader = Iterables.getOnlyElement(chunkReaders.get("1"));
        ChunkReader secondReader = Iterables.getOnlyElement(chunkReaders.get("2"));
        ChunkReader thirdReader = Iterables.getOnlyElement(chunkReaders.get("3"));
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
        ChunkReader reader = Iterables.getOnlyElement(chunkReaders.get("1"));

        // a failed read rethrows its failure and releases its charge
        assertThatThrownBy(reader::read).isSameAs(readFailure);
        assertThat(memoryContext.getBytes()).isEqualTo(0);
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
        ChunkReader firstReader = Iterables.getOnlyElement(chunkReaders.get("1"));
        ChunkReader secondReader = Iterables.getOnlyElement(chunkReaders.get("2"));
        ChunkReader thirdReader = Iterables.getOnlyElement(chunkReaders.get("3"));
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
        ChunkedInputStream input = Iterables.getOnlyElement(dataSource.planRead(ImmutableListMultimap.of("column", new DiskRange(0, 700)), memoryContext.get()).values());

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
        AtWait atWait = Iterables.getOnlyElement(atSecondWait);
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

    private static Slice createTestingInput()
    {
        Slice testingInput = Slices.allocate(4000);
        SliceOutput out = testingInput.getOutput();
        IntStream.range(0, 1000).forEach(out::appendInt);
        return testingInput;
    }

    // what is charged, and what the engine was told, while the second chunk waits
    private record AtWait(long bytes, long reportedBytes) {}
}
