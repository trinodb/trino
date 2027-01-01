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
import java.util.Random;

import static java.lang.Math.toIntExact;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestBlobTrinoInputStream
{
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

    private static final class TestingBlob
            implements Blob
    {
        private final byte[] data;
        private boolean fail;

        private TestingBlob(int length)
        {
            data = new byte[length];
            new Random(1).nextBytes(data);
        }

        @Override
        public long length()
        {
            return data.length;
        }

        @Override
        public void read(long position, byte[] buffer, int offset, int length)
                throws IOException
        {
            if (fail) {
                buffer[offset] ^= 1;
                throw new IOException("read failed");
            }
            System.arraycopy(data, toIntExact(position), buffer, offset, length);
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
