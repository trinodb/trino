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
package io.trino.spill.filesystem;

import io.trino.filesystem.TrinoOutputStream;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestFileSystemSpillObjectOutput
{
    @Test
    void testFailedWriteDoesNotCreateObject()
            throws IOException
    {
        FailingOutputStream stream = new FailingOutputStream();
        FileSystemSpillObjectOutput output = new FileSystemSpillObjectOutput(stream);

        assertThatThrownBy(() -> {
            try (output) {
                output.write(new byte[10]);
            }
        })
                .hasMessage("write failed")
                .satisfies(failure -> assertThat(failure.getSuppressed())
                        .singleElement()
                        .satisfies(suppressed -> assertThat(suppressed)
                                .hasMessage("Spill object was not created, because a write failed")
                                .hasSuppressedException(stream.abortFailure)));

        output.close();
        assertThat(stream.aborts).isEqualTo(1);
        output.abort();
        assertThat(stream.aborts).isEqualTo(2);
        assertThat(stream.closed).isFalse();
    }

    private static class FailingOutputStream
            extends TrinoOutputStream
    {
        private final IOException abortFailure = new IOException("abort failed");
        private int aborts;
        private boolean closed;

        @Override
        public void write(int b)
                throws IOException
        {
            throw new IOException("write failed");
        }

        @Override
        public void close()
        {
            closed = true;
        }

        @Override
        public void abort()
                throws IOException
        {
            aborts++;
            if (aborts == 1) {
                throw abortFailure;
            }
        }
    }
}
