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
import io.trino.spi.spill.SpillObjectOutput;

import java.io.IOException;

import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static java.lang.Math.min;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

class FileSystemSpillObjectOutput
        extends SpillObjectOutput
{
    // The Azure client keeps copies of a few writes, so their size must have a limit
    private static final int MAX_WRITE_SIZE = 64 * 1024;

    private final TrinoOutputStream output;
    private boolean writeFailed;
    private boolean closed;

    public FileSystemSpillObjectOutput(TrinoOutputStream output)
    {
        this.output = requireNonNull(output, "output is null");
    }

    @Override
    public void write(int b)
            throws IOException
    {
        write(new byte[] {(byte) b}, 0, 1);
    }

    @Override
    public void write(byte[] buffer, int offset, int length)
            throws IOException
    {
        checkFromIndexSize(offset, length, buffer.length);
        try {
            while (length > 0) {
                int size = min(length, MAX_WRITE_SIZE);
                output.write(buffer, offset, size);
                offset += size;
                length -= size;
            }
        }
        catch (Throwable e) {
            writeFailed = true;
            throw e;
        }
    }

    @Override
    public void close()
            throws IOException
    {
        if (closed) {
            return;
        }
        closed = true;
        if (writeFailed) {
            // Closing the stream would create an object without the data of the failed write. This is
            // not the failure of the write, because an exception cannot be suppressed by itself.
            throw closeAllSuppress(new IOException("Spill object was not created, because a write failed"), output::abort);
        }
        output.close();
    }

    @Override
    public void abort()
            throws IOException
    {
        closed = true;
        output.abort();
    }
}
