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
package io.trino.filesystem.cache;

import io.trino.spi.cache.Blob;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Arrays.copyOfRange;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestBlobTrinoInputStream
{
    @Test
    void testBulkReads()
            throws IOException
    {
        TestingBlob blob = new TestingBlob(100_000);
        try (var input = new BlobTrinoInputStream(blob)) {
            assertThatThrownBy(() -> input.readNBytes(-1)).isInstanceOf(IllegalArgumentException.class);
            assertThat(input.readNBytes(0)).isEmpty();
            assertThat(input.readAllBytes()).isEqualTo(blob.data);
            assertThat(input.readAllBytes()).isEmpty();
            assertThat(input.readNBytes(1)).isEmpty();
            assertThat(input.getPosition()).isEqualTo(blob.length());
            assertThat(blob.reads).containsExactly(new Read(0, 100_000));

            input.seek(123);
            assertThat(input.readNBytes(50_000)).isEqualTo(copyOfRange(blob.data, 123, 50_123));
            assertThat(input.getPosition()).isEqualTo(50_123);
            assertThat(input.readNBytes(Integer.MAX_VALUE)).isEqualTo(copyOfRange(blob.data, 50_123, 100_000));
            assertThat(blob.reads).containsExactly(new Read(0, 100_000), new Read(123, 50_000), new Read(50_123, 49_877));
        }
    }

    @Test
    void testBufferedPrefix()
            throws IOException
    {
        TestingBlob blob = new TestingBlob(100_000);
        try (var input = new BlobTrinoInputStream(blob)) {
            input.read();
            assertThat(input.readNBytes(10)).isEqualTo(copyOfRange(blob.data, 1, 11));
            assertThat(input.readAllBytes()).isEqualTo(copyOfRange(blob.data, 11, 100_000));
            assertThat(input.getPosition()).isEqualTo(blob.length());
            assertThat(blob.reads).containsExactly(new Read(0, 8192), new Read(8192, 100_000 - 8192));
        }
    }

    @Test
    void testReadFailure()
            throws IOException
    {
        TestingBlob blob = new TestingBlob(100_000);
        try (var input = new BlobTrinoInputStream(blob)) {
            input.read();
            blob.fail = true;
            assertThatThrownBy(input::readAllBytes).isInstanceOf(IOException.class).hasMessage("read failed");
            assertThat(input.getPosition()).isEqualTo(8192);
            assertThat(blob.reads).containsExactly(new Read(0, 8192), new Read(8192, 100_000 - 8192));
            blob.fail = false;
            assertThat(input.readAllBytes()).isEqualTo(copyOfRange(blob.data, 8192, 100_000));
        }
    }

    @Test
    void testSeekAfterFailedRefill()
            throws IOException
    {
        TestingBlob blob = new TestingBlob(100_000);
        try (var input = new BlobTrinoInputStream(blob)) {
            int first = input.read();
            input.seek(20_000);
            blob.fail = true;
            assertThatThrownBy(input::read).isInstanceOf(IOException.class).hasMessage("read failed");
            assertThat(input.getPosition()).isEqualTo(20_000);

            blob.fail = false;
            input.seek(0);
            assertThat(input.read()).isEqualTo(first);
        }
    }

    @Test
    void testLargeBlob()
            throws IOException
    {
        TestingBlob blob = new TestingBlob(Long.MAX_VALUE);
        blob.fail = true;
        try (var input = new BlobTrinoInputStream(blob)) {
            assertThatThrownBy(input::readAllBytes).isInstanceOf(IOException.class).hasMessage("read failed");
            assertThat(input.getPosition()).isZero();
            int limit = 8 * 1024 * 1024;
            assertThatThrownBy(() -> input.readNBytes(limit + 1)).isInstanceOf(IOException.class).hasMessage("read failed");
            assertThat(blob.reads).hasSize(2).allMatch(read -> read.length() <= limit);
            assertThatThrownBy(() -> input.readNBytes(limit)).isInstanceOf(IOException.class).hasMessage("read failed");
            assertThat(blob.reads).hasSize(3);
            assertThat(blob.reads.getLast()).isEqualTo(new Read(0, limit));
        }
    }

    @Test
    void testClosed()
            throws IOException
    {
        var input = new BlobTrinoInputStream(new TestingBlob(0));
        input.close();
        assertThatThrownBy(input::readAllBytes).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> input.readNBytes(0)).isInstanceOf(IOException.class);
    }

    private record Read(long position, int length) {}

    private static final class TestingBlob
            implements Blob
    {
        private final long length;
        private final byte[] data;
        private final List<Read> reads = new ArrayList<>();
        private boolean fail;

        private TestingBlob(long length)
        {
            this.length = length;
            data = new byte[toIntExact(min(length, 100_000))];
            new Random(1).nextBytes(data);
        }

        @Override
        public long length()
        {
            return length;
        }

        @Override
        public void read(long position, byte[] buffer, int offset, int readLength)
                throws IOException
        {
            reads.add(new Read(position, readLength));
            if (fail) {
                buffer[offset] ^= 1;
                throw new IOException("read failed");
            }
            System.arraycopy(data, toIntExact(position), buffer, offset, readLength);
        }

        @Override
        public long cachedSize()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public long loadedSize()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {}
    }
}
