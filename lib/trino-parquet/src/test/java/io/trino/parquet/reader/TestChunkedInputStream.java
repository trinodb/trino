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
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.parquet.ChunkReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestChunkedInputStream
{
    @Test
    public void empty()
            throws IOException
    {
        assertThatThrownBy(() -> input(ImmutableList.of())).isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @MethodSource("chunks")
    public void testInput(List<byte[]> chunks)
            throws IOException
    {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] chunk : chunks) {
            out.write(chunk);
        }
        byte[] expectedBytes = out.toByteArray();
        byte[] buffer = new byte[expectedBytes.length + 1];

        List<Slice> slices = chunks.stream().map(Slices::wrappedBuffer).collect(toImmutableList());
        assertThat(input(slices).readAllBytes()).isEqualTo(expectedBytes);
        assertThat(input(slices).getSlice(expectedBytes.length).getBytes()).isEqualTo(expectedBytes);
        assertThat(readAll(input(slices))).isEqualTo(expectedBytes);

        assertThat(input(slices).readNBytes(expectedBytes.length)).isEqualTo(expectedBytes);

        assertThat(input(slices).read(buffer, 0, 0)).isEqualTo(0);
        assertThat(input(slices).getSlice(0)).isEqualTo(EMPTY_SLICE);

        if (expectedBytes.length > 0) {
            // read from one chunk only
            assertThat(input(slices).read(buffer, 0, 1)).isEqualTo(1);
            assertThat(buffer[0]).isEqualTo(expectedBytes[0]);
        }

        // rad more than total length
        ChunkedInputStream input = input(slices);
        int bytesRead = input.readNBytes(buffer, 0, buffer.length);
        assertThat(bytesRead).isEqualTo(expectedBytes.length > 0 ? expectedBytes.length : -1);

        // read after input is done returns -1
        assertThat(input.read()).isEqualTo(-1);
        // getSlice(0) after input is done returns empty slice
        assertThat(input.getSlice(0)).isEqualTo(EMPTY_SLICE);
        assertThatThrownBy(() -> input.getSlice(1)).isInstanceOf(IllegalArgumentException.class);

        assertThat(input.read(buffer, 0, 1)).isEqualTo(-1);

        // verify available
        ChunkedInputStream availableInput = input(slices);
        // nothing is read initially
        assertThat(availableInput.available()).isEqualTo(0);
        for (byte[] chunk : chunks) {
            availableInput.read();
            assertThat(availableInput.available()).isEqualTo(chunk.length - 1);
            availableInput.skipNBytes(chunk.length - 1);
            assertThat(availableInput.available()).isEqualTo(0);
        }
    }

    @ParameterizedTest
    @MethodSource("chunks")
    public void testClose(List<byte[]> chunks)
            throws IOException
    {
        List<Slice> slices = chunks.stream().map(Slices::wrappedBuffer).collect(toImmutableList());

        // close fresh input, not read
        List<TestingChunkReader> chunksReaders = slices.stream().map(TestingChunkReader::new).collect(toImmutableList());
        ChunkedInputStream input = new ChunkedInputStream(chunksReaders);
        input.close();
        for (TestingChunkReader chunksReader : chunksReaders) {
            assertThat(chunksReader.isFreed()).isTrue();
        }

        // close partially read input
        chunksReaders = slices.stream().map(TestingChunkReader::new).collect(toImmutableList());
        input = new ChunkedInputStream(chunksReaders);
        input.readNBytes(chunks.get(0).length);
        input.close();
        for (TestingChunkReader chunksReader : chunksReaders) {
            assertThat(chunksReader.isFreed()).isTrue();
        }

        // close fully read input
        chunksReaders = slices.stream().map(TestingChunkReader::new).collect(toImmutableList());
        input = new ChunkedInputStream(chunksReaders);
        input.readNBytes(chunks.stream().mapToInt(chunk -> chunk.length).sum());
        input.close();
        for (TestingChunkReader chunksReader : chunksReaders) {
            assertThat(chunksReader.isFreed()).isTrue();
        }
    }

    @Test
    public void testSkipTo()
            throws IOException
    {
        // chunks at positions 100, 103, 104 and 106 of the file
        List<TestingChunkReader> chunkReaders = ImmutableList.of(
                new TestingChunkReader(Slices.wrappedBuffer(new byte[] {0, 1, 2}), 100),
                new TestingChunkReader(Slices.wrappedBuffer(new byte[] {3}), 103),
                new TestingChunkReader(Slices.wrappedBuffer(new byte[] {4, 5}), 104),
                new TestingChunkReader(Slices.wrappedBuffer(new byte[] {6, 7}), 106));
        ChunkedInputStream input = new ChunkedInputStream(chunkReaders);
        assertThat(input.read()).isEqualTo(0);
        assertThat(chunkReaders.get(0).isRead()).isTrue();
        // within the current chunk
        input.skipTo(102);
        assertThat(input.read()).isEqualTo(2);
        // over a chunk which is not read
        input.skipTo(105);
        assertThat(chunkReaders.get(0).isFreed()).isTrue();
        assertThat(chunkReaders.get(1).isRead()).isFalse();
        assertThat(chunkReaders.get(1).isFreed()).isTrue();
        assertThat(input.read()).isEqualTo(5);
        assertThat(chunkReaders.get(2).isRead()).isTrue();
        // to the beginning of the next chunk
        input.skipTo(106);
        assertThat(input.read()).isEqualTo(6);
        assertThat(chunkReaders.get(3).isRead()).isTrue();
        assertThatThrownBy(() -> input.skipTo(106))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Cannot skip back from 107 to 106");
        // to the end of the input
        input.skipTo(108);
        assertThat(input.read()).isEqualTo(-1);
        input.close();
        for (TestingChunkReader chunkReader : chunkReaders) {
            assertThat(chunkReader.isFreed()).isTrue();
        }

        // before anything is read, the chunks before the position are not read
        List<TestingChunkReader> otherChunkReaders = ImmutableList.of(
                new TestingChunkReader(Slices.wrappedBuffer(new byte[] {0, 1}), 10),
                new TestingChunkReader(Slices.wrappedBuffer(new byte[] {2, 3}), 12));
        ChunkedInputStream otherInput = new ChunkedInputStream(otherChunkReaders);
        otherInput.skipTo(13);
        assertThat(otherChunkReaders.get(0).isRead()).isFalse();
        assertThat(otherInput.read()).isEqualTo(3);
        assertThat(otherChunkReaders.get(1).isRead()).isTrue();
        otherInput.close();

        ChunkedInputStream beforeChunks = new ChunkedInputStream(ImmutableList.of(new TestingChunkReader(Slices.wrappedBuffer(new byte[] {0}), 10)));
        assertThatThrownBy(() -> beforeChunks.skipTo(5))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Position 5 is outside of the chunks");
        beforeChunks.close();

        // past the end of the chunk, which is not followed by another one
        ChunkedInputStream pastChunk = new ChunkedInputStream(ImmutableList.of(new TestingChunkReader(Slices.wrappedBuffer(new byte[] {0, 1}), 10)));
        assertThatThrownBy(() -> pastChunk.skipTo(13))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Position 13 is outside of the chunk at 10 with 2 bytes");
        pastChunk.close();
    }

    @Test
    public void testNextChunkPrefetched()
            throws IOException
    {
        List<PrefetchedChunkReader> chunkReaders = IntStream.range(0, 6)
                .mapToObj(PrefetchedChunkReader::new)
                .collect(toImmutableList());
        ChunkedInputStream input = new ChunkedInputStream(chunkReaders, true);
        // the stream may be used for its first bytes only
        input.getSlice(1);
        assertThat(chunkReaders).extracting(ChunkReader::isReadStarted).containsExactly(true, false, false, false, false, false);
        // a quarter of the first chunk is used, and a refused prefetch is requested again
        chunkReaders.get(1).refusePrefetch = true;
        input.getSlice(1);
        assertThat(chunkReaders).extracting(ChunkReader::isReadStarted).containsExactly(true, false, false, false, false, false);
        chunkReaders.get(1).refusePrefetch = false;
        input.getSlice(1);
        assertThat(chunkReaders).extracting(ChunkReader::isReadStarted).containsExactly(true, true, false, false, false, false);
        // the prefetched chunk is used
        input.skipTo(8);
        assertThat(chunkReaders).extracting(ChunkReader::isReadStarted).containsExactly(true, true, true, false, false, false);
        // the prefetched chunk is not used, so the next ones are not prefetched
        input.skipTo(24);
        input.getSlice(16);
        assertThat(chunkReaders).extracting(ChunkReader::isReadStarted).containsExactly(true, true, true, true, true, false);
        input.close();

        // the first read returns a dictionary and two runs of pages
        PrefetchedChunkReader nextRead = new PrefetchedChunkReader(3);
        input = new ChunkedInputStream(ImmutableList.of(new PrefetchedChunkReader(0), new PrefetchedChunkReader(1, 0), new PrefetchedChunkReader(2, 0), nextRead), true);
        input.getSlice(8);
        input.getSlice(1);
        assertThat(nextRead.isReadStarted()).isFalse();
        input.getSlice(1);
        assertThat(nextRead.isReadStarted()).isTrue();
        input.close();
    }

    /**
     * One of consecutive chunks of 8 bytes
     */
    private static class PrefetchedChunkReader
            extends TestingChunkReader
    {
        private final long readOffset;
        private boolean refusePrefetch;
        private boolean prefetched;

        public PrefetchedChunkReader(int index)
        {
            this(index, index * 8L);
        }

        public PrefetchedChunkReader(int index, long readOffset)
        {
            super(Slices.allocate(8), index * 8L);
            this.readOffset = readOffset;
        }

        @Override
        public long getReadOffset()
        {
            return readOffset;
        }

        @Override
        public void prefetch(boolean soon)
        {
            prefetched |= !refusePrefetch;
        }

        @Override
        public boolean isReadStarted()
        {
            return prefetched || isRead();
        }
    }

    @Test
    public void testFilePositionBetweenChunksWithGap()
            throws IOException
    {
        // chunks at positions 100 and 110 of the file, with a gap between them
        ChunkedInputStream input = new ChunkedInputStream(ImmutableList.of(
                new TestingChunkReader(Slices.wrappedBuffer(new byte[] {0, 1}), 100),
                new TestingChunkReader(Slices.wrappedBuffer(new byte[] {2, 3}), 110)));
        assertThat(input.getFilePosition()).isEqualTo(100);
        input.readNBytes(2);
        // the next byte is the first one of the next chunk
        assertThat(input.getFilePosition()).isEqualTo(110);
        assertThat(input.read()).isEqualTo(2);
        assertThat(input.getFilePosition()).isEqualTo(111);
        input.close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testChunkDroppedBeforeNextChunkIsRead(boolean skip)
            throws IOException
    {
        // chunks at positions 100 and 103 of the file, the second failing to read once the first is freed
        TestingChunkReader firstChunk = new TestingChunkReader(Slices.wrappedBuffer(new byte[] {0, 1, 2}), 100);
        RuntimeException readFailure = new RuntimeException("read failed");
        TestingChunkReader secondChunk = new TestingChunkReader(Slices.wrappedBuffer(new byte[] {3, 4}), 103)
        {
            @Override
            public Slice read()
            {
                assertThat(firstChunk.isFreed()).isTrue();
                throw readFailure;
            }
        };
        ChunkedInputStream input = new ChunkedInputStream(ImmutableList.of(firstChunk, secondChunk));
        assertThat(input.read()).isEqualTo(0);
        if (skip) {
            assertThatThrownBy(() -> input.skipTo(103)).isSameAs(readFailure);
        }
        else {
            assertThatThrownBy(() -> input.readNBytes(3)).isSameAs(readFailure);
        }
        // the stream holds no input of the first chunk, which was freed before the second was read
        assertThat(input.getFilePosition()).isEqualTo(103);
        assertThat(input.available()).isEqualTo(0);
        input.close();
    }

    public static Stream<List<byte[]>> chunks()
    {
        return Stream.of(
                ImmutableList.of(new byte[] {1, 2, 3}),
                ImmutableList.of(new byte[] {1, 2, 3}, new byte[] {1, 2}),
                ImmutableList.of(new byte[] {1, 2, 3}, new byte[] {1}, new byte[] {1, 2}));
    }

    private static byte[] readAll(ChunkedInputStream input)
            throws IOException
    {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int read;
        while ((read = input.read()) != -1) {
            out.write(read);
        }
        return out.toByteArray();
    }

    private static ChunkedInputStream input(List<Slice> slices)
    {
        return new ChunkedInputStream(slices.stream().map(TestingChunkReader::new).collect(toImmutableList()));
    }
}
