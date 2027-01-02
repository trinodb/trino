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
package io.trino.filesystem.local;

import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoOutputStream;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;

import static io.trino.filesystem.local.LocalUtils.handleException;
import static java.nio.file.Files.deleteIfExists;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

class LocalOutputStream
        extends TrinoOutputStream
{
    private final Location location;
    private final Path tempPath;
    private final Path path;
    private final OutputStream stream;
    private boolean closed;
    private boolean failed;

    public LocalOutputStream(Location location, Path tempPath, Path path, OutputStream stream)
    {
        this.location = requireNonNull(location, "location is null");
        this.tempPath = requireNonNull(tempPath, "tempPath is null");
        this.path = requireNonNull(path, "path is null");
        this.stream = new BufferedOutputStream(requireNonNull(stream, "stream is null"), 4 * 1024);
    }

    @Override
    public void write(int b)
            throws IOException
    {
        ensureOpen();
        try {
            stream.write(b);
        }
        catch (IOException e) {
            failed = true;
            throw handleException(location, e);
        }
    }

    @Override
    public void write(byte[] buffer, int offset, int length)
            throws IOException
    {
        checkFromIndexSize(offset, length, buffer.length);

        ensureOpen();
        try {
            stream.write(buffer, offset, length);
        }
        catch (IOException e) {
            failed = true;
            throw handleException(location, e);
        }
    }

    @Override
    public void flush()
            throws IOException
    {
        ensureOpen();
        try {
            stream.flush();
        }
        catch (IOException e) {
            failed = true;
            throw handleException(location, e);
        }
    }

    private void ensureOpen()
            throws IOException
    {
        if (closed) {
            throw new IOException("Output stream closed: " + location);
        }
        if (failed) {
            throw new IOException("Output stream failed: " + location);
        }
    }

    @Override
    public void close()
            throws IOException
    {
        if (failed) {
            // Do not publish a truncated file
            abort();
            return;
        }
        if (!closed) {
            closed = true;
            try {
                try {
                    stream.close();
                    // Do not specify atomic move, as unix overwrites when atomic is enabled
                    Files.move(tempPath, path);
                }
                catch (IOException e) {
                    try {
                        deleteIfExists(tempPath);
                    }
                    catch (IOException suppressed) {
                        e.addSuppressed(suppressed);
                    }
                    throw e;
                }
            }
            catch (IOException e) {
                throw handleException(location, e);
            }
        }
    }

    @Override
    public void abort()
            throws IOException
    {
        if (!closed) {
            closed = true;
            try {
                try {
                    stream.close();
                }
                finally {
                    deleteIfExists(tempPath);
                }
            }
            catch (IOException e) {
                throw handleException(location, e);
            }
        }
    }
}
