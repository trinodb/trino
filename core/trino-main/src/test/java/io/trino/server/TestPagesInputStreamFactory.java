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
package io.trino.server;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.FeaturesConfig;
import io.trino.FeaturesConfig.DataIntegrityVerification;
import io.trino.block.BlockAssertions;
import io.trino.execution.buffer.PageSerializer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.buffer.SerializedPagesDecoder;
import io.trino.spi.Page;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Optional;
import java.util.Random;

import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.PagesSerdeUtil.NO_CHECKSUM;
import static io.trino.execution.buffer.PagesSerdeUtil.calculateChecksum;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.server.PagesInputStreamFactory.SERIALIZED_PAGES_MAGIC;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestPagesInputStreamFactory
{
    @Test
    public void testWritePages()
            throws IOException
    {
        List<Slice> pages = ImmutableList.of(
                Slices.utf8Slice("first page"),
                Slices.wrappedBuffer(new byte[] {1, 2, 3, 4}));

        TestingOutputStream stream = new TestingOutputStream();
        new PagesInputStreamFactory(new FeaturesConfig()).write(stream, pages);

        assertThat(stream.toByteArray()).isEqualTo(expectedWireBytes(pages, true));
        assertThat(stream.flushCount()).isZero();
        assertThat(stream.closed()).isTrue();
    }

    @Test
    public void testWriteEmptyPagesList()
            throws IOException
    {
        List<Slice> pages = ImmutableList.of();

        for (DataIntegrityVerification verification : new DataIntegrityVerification[] {DataIntegrityVerification.ABORT, DataIntegrityVerification.NONE}) {
            TestingOutputStream stream = new TestingOutputStream();
            PagesInputStreamFactory factory = new PagesInputStreamFactory(new FeaturesConfig().setExchangeDataIntegrityVerification(verification));
            factory.write(stream, pages);

            byte[] written = stream.toByteArray();
            assertThat(written).isEqualTo(expectedWireBytes(pages, verification != DataIntegrityVerification.NONE));
            assertThat(stream.flushCount()).isZero();
            assertThat(stream.closed()).isTrue();

            SerializedPagesDecoder decoder = new SerializedPagesDecoder(Long.MAX_VALUE);
            decoder.decode(ByteBuffer.wrap(written));
            assertThat(decoder.finish()).isEmpty();
            assertThat(decoder.getPagesCount()).isZero();
            assertThat(decoder.getChecksum()).isEqualTo(verification != DataIntegrityVerification.NONE ? calculateChecksum(pages) : NO_CHECKSUM);
        }
    }

    @Test
    public void testWriteSubSlicesEmptyAndManyPages()
            throws IOException
    {
        Random random = new Random(12345);
        byte[] backing = new byte[128 * 1024];
        random.nextBytes(backing);

        ImmutableList.Builder<Slice> pagesBuilder = ImmutableList.builder();
        pagesBuilder.add(Slices.EMPTY_SLICE);
        // Sub-slices with non-zero offsets and varying sizes across 16 KB boundaries
        pagesBuilder.add(Slices.wrappedBuffer(backing, 17, 256));
        pagesBuilder.add(Slices.wrappedBuffer(backing, 1021, 16 * 1024 + 37));
        pagesBuilder.add(Slices.wrappedBuffer(backing, 4099, 64 * 1024 + 13));
        Slice fullSlice = Slices.wrappedBuffer(backing);
        pagesBuilder.add(fullSlice.slice(777, 4096));
        for (int i = 0; i < 1000; i++) {
            int offset = (i * 31) % 1024;
            int length = (i % 7) * 64 + 1;
            pagesBuilder.add(Slices.wrappedBuffer(backing, offset, length));
        }
        List<Slice> pages = pagesBuilder.build();

        for (boolean checksumEnabled : new boolean[] {true, false}) {
            DataIntegrityVerification verification = checksumEnabled ? DataIntegrityVerification.ABORT : DataIntegrityVerification.NONE;
            TestingOutputStream stream = new TestingOutputStream();
            new PagesInputStreamFactory(new FeaturesConfig().setExchangeDataIntegrityVerification(verification)).write(stream, pages);

            assertThat(stream.toByteArray()).isEqualTo(expectedWireBytes(pages, checksumEnabled));
            assertThat(stream.flushCount()).isZero();
            assertThat(stream.closed()).isTrue();
        }
    }

    @Test
    public void testRoundTripWithSerializedPagesDecoder()
            throws IOException
    {
        PagesSerdeFactory serdeFactory = createTestingPagesSerdeFactory(LZ4);
        PageSerializer serializer = serdeFactory.createSerializer(Optional.empty());
        ImmutableList.Builder<Slice> pagesBuilder = ImmutableList.builder();
        for (int i = 1; i <= 50; i++) {
            pagesBuilder.add(serializer.serialize(new Page(BlockAssertions.createLongSequenceBlock(0, i * 10))));
        }
        List<Slice> pages = pagesBuilder.build();

        for (boolean checksumEnabled : new boolean[] {true, false}) {
            DataIntegrityVerification verification = checksumEnabled ? DataIntegrityVerification.ABORT : DataIntegrityVerification.NONE;
            TestingOutputStream stream = new TestingOutputStream();
            new PagesInputStreamFactory(new FeaturesConfig().setExchangeDataIntegrityVerification(verification)).write(stream, pages);

            byte[] wireBytes = stream.toByteArray();
            assertThat(wireBytes).isEqualTo(expectedWireBytes(pages, checksumEnabled));

            for (int chunkSize : new int[] {1, 7, 17, 4096, wireBytes.length}) {
                SerializedPagesDecoder decoder = new SerializedPagesDecoder(Long.MAX_VALUE);
                for (int offset = 0; offset < wireBytes.length; offset += chunkSize) {
                    int length = Math.min(chunkSize, wireBytes.length - offset);
                    decoder.decode(ByteBuffer.wrap(wireBytes, offset, length));
                }
                assertThat(decoder.finish()).isEqualTo(pages);
                assertThat(decoder.getPagesCount()).isEqualTo(pages.size());
                assertThat(decoder.getChecksum()).isEqualTo(checksumEnabled ? calculateChecksum(pages) : NO_CHECKSUM);
            }
        }
    }

    @Test
    public void testEofExceptionSwallowedAndOtherIoExceptionPropagated()
            throws IOException
    {
        List<Slice> pages = ImmutableList.of(Slices.utf8Slice("payload"));
        PagesInputStreamFactory factory = new PagesInputStreamFactory(new FeaturesConfig());

        factory.write(new OutputStream()
        {
            @Override
            public void write(int b)
                    throws IOException
            {
                throw new EOFException("client disconnected");
            }

            @Override
            public void write(byte[] b, int off, int len)
                    throws IOException
            {
                throw new EOFException("client disconnected");
            }
        }, pages);

        factory.write(new OutputStream()
        {
            @Override
            public void write(int b)
            {
                throw new UncheckedIOException(new EOFException("wrapped eof"));
            }

            @Override
            public void write(byte[] b, int off, int len)
            {
                throw new UncheckedIOException(new EOFException("wrapped eof"));
            }
        }, pages);

        assertThatThrownBy(() -> factory.write(new OutputStream()
        {
            @Override
            public void write(int b)
                    throws IOException
            {
                throw new IOException("disk error");
            }

            @Override
            public void write(byte[] b, int off, int len)
                    throws IOException
            {
                throw new IOException("disk error");
            }
        }, pages))
                .isInstanceOf(IOException.class)
                .hasMessage("disk error");
    }

    private static byte[] expectedWireBytes(List<Slice> pages, boolean checksumEnabled)
    {
        DynamicSliceOutput expected = new DynamicSliceOutput(64);
        expected.writeInt(SERIALIZED_PAGES_MAGIC);
        expected.writeLong(checksumEnabled ? calculateChecksum(pages) : NO_CHECKSUM);
        expected.writeInt(pages.size());
        pages.forEach(expected::writeBytes);
        return expected.slice().getBytes();
    }

    private static class TestingOutputStream
            extends ByteArrayOutputStream
    {
        private int flushCount;
        private boolean closed;

        @Override
        public void flush()
        {
            flushCount++;
        }

        @Override
        public void close()
        {
            closed = true;
        }

        public int flushCount()
        {
            return flushCount;
        }

        public boolean closed()
        {
            return closed;
        }
    }
}
