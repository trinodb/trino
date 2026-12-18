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
package io.trino.hdfs.nativefs;

import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoInputStream;
import io.trino.spi.classloader.ThreadContextClassLoader;
import org.apache.hadoop.fs.FSInputStream;

import java.io.IOException;

import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

final class TrinoInputStreamHadoopAdapter
        extends FSInputStream
{
    private final TrinoInputFile inputFile;
    private final TrinoInputStream delegate;
    private final ClassLoader nativeClassLoader;
    // Positioned reads use a separate input, so that they are served with a request for the exact range,
    // and do not move the position of the sequential stream
    private TrinoInput input;

    TrinoInputStreamHadoopAdapter(TrinoInputFile inputFile, TrinoInputStream delegate, ClassLoader nativeClassLoader)
    {
        this.inputFile = requireNonNull(inputFile, "inputFile is null");
        this.delegate = requireNonNull(delegate, "delegate is null");
        this.nativeClassLoader = requireNonNull(nativeClassLoader, "nativeClassLoader is null");
    }

    @Override
    public int read(long position, byte[] buffer, int offset, int length)
            throws IOException
    {
        validatePositionedReadArgs(position, buffer, offset, length);
        if (length == 0) {
            return 0;
        }
        try (ThreadContextClassLoader _ = new ThreadContextClassLoader(nativeClassLoader)) {
            long fileLength = inputFile.length();
            if (position >= fileLength) {
                return -1;
            }
            int readLength = toIntExact(min(length, fileLength - position));
            input().readFully(position, buffer, offset, readLength);
            return readLength;
        }
    }

    @Override
    public void readFully(long position, byte[] buffer, int offset, int length)
            throws IOException
    {
        validatePositionedReadArgs(position, buffer, offset, length);
        if (length == 0) {
            return;
        }
        try (ThreadContextClassLoader _ = new ThreadContextClassLoader(nativeClassLoader)) {
            input().readFully(position, buffer, offset, length);
        }
    }

    private synchronized TrinoInput input()
            throws IOException
    {
        if (input == null) {
            input = inputFile.newInput();
        }
        return input;
    }

    @Override
    public void seek(long position)
            throws IOException
    {
        try (ThreadContextClassLoader _ = new ThreadContextClassLoader(nativeClassLoader)) {
            delegate.seek(position);
        }
    }

    @Override
    public long getPos()
            throws IOException
    {
        try (ThreadContextClassLoader _ = new ThreadContextClassLoader(nativeClassLoader)) {
            return delegate.getPosition();
        }
    }

    @Override
    public boolean seekToNewSource(long targetPosition)
    {
        return false;
    }

    @Override
    public int read()
            throws IOException
    {
        try (ThreadContextClassLoader _ = new ThreadContextClassLoader(nativeClassLoader)) {
            return delegate.read();
        }
    }

    @Override
    public int read(byte[] buffer, int offset, int length)
            throws IOException
    {
        try (ThreadContextClassLoader _ = new ThreadContextClassLoader(nativeClassLoader)) {
            return delegate.read(buffer, offset, length);
        }
    }

    @Override
    public long skip(long n)
            throws IOException
    {
        try (ThreadContextClassLoader _ = new ThreadContextClassLoader(nativeClassLoader)) {
            return delegate.skip(n);
        }
    }

    @Override
    public int available()
            throws IOException
    {
        try (ThreadContextClassLoader _ = new ThreadContextClassLoader(nativeClassLoader)) {
            return delegate.available();
        }
    }

    @Override
    public void close()
            throws IOException
    {
        try (ThreadContextClassLoader _ = new ThreadContextClassLoader(nativeClassLoader);
                TrinoInputStream _ = delegate) {
            synchronized (this) {
                if (input != null) {
                    input.close();
                }
            }
        }
    }
}
