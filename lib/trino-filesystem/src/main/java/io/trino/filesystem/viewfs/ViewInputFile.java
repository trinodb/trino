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
package io.trino.filesystem.viewfs;

import io.airlift.slice.Slice;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoInputStream;
import io.trino.spi.metrics.Metrics;

import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.time.Instant;

import static java.util.Objects.requireNonNull;

final class ViewInputFile
        implements TrinoInputFile
{
    private final Location virtualLocation;
    private final TrinoInputFile delegate;

    ViewInputFile(Location virtualLocation, TrinoInputFile delegate)
    {
        this.virtualLocation = requireNonNull(virtualLocation, "virtualLocation is null");
        this.delegate = requireNonNull(delegate, "delegate is null");
    }

    static TrinoInputFile nonExistent(Location virtualLocation)
    {
        return new NonExistentInputFile(virtualLocation);
    }

    static TrinoInputFile failing(Location virtualLocation, String errorMessage)
    {
        return new FailingInputFile(virtualLocation, errorMessage);
    }

    @Override
    public TrinoInput newInput()
            throws IOException
    {
        try {
            return new ViewInput(virtualLocation, delegate.newInput());
        }
        catch (FileNotFoundException e) {
            throw fileNotFound(e);
        }
    }

    @Override
    public TrinoInputStream newStream()
            throws IOException
    {
        try {
            return new ViewInputStream(virtualLocation, delegate.newStream());
        }
        catch (FileNotFoundException e) {
            throw fileNotFound(e);
        }
    }

    @Override
    public long length()
            throws IOException
    {
        try {
            return delegate.length();
        }
        catch (FileNotFoundException e) {
            throw fileNotFound(e);
        }
    }

    @Override
    public Instant lastModified()
            throws IOException
    {
        try {
            return delegate.lastModified();
        }
        catch (FileNotFoundException e) {
            throw fileNotFound(e);
        }
    }

    @Override
    public boolean exists()
            throws IOException
    {
        return delegate.exists();
    }

    @Override
    public Location location()
    {
        return virtualLocation;
    }

    @Override
    public String toString()
    {
        return virtualLocation.toString();
    }

    private FileNotFoundException fileNotFound(FileNotFoundException cause)
    {
        FileNotFoundException exception = new FileNotFoundException("%s (%s)".formatted(virtualLocation, cause.getMessage()));
        exception.initCause(cause);
        return exception;
    }

    private static IOException wrapIoException(Location virtualLocation, IOException e)
    {
        if (e.getMessage() != null && e.getMessage().contains(virtualLocation.toString())) {
            return e;
        }
        if (e instanceof EOFException) {
            EOFException wrapped = new EOFException("%s: %s".formatted(virtualLocation, e.getMessage()));
            wrapped.initCause(e);
            return wrapped;
        }
        if (e instanceof FileNotFoundException) {
            FileNotFoundException wrapped = new FileNotFoundException("%s: %s".formatted(virtualLocation, e.getMessage()));
            wrapped.initCause(e);
            return wrapped;
        }
        if (e.getClass() == IOException.class) {
            return new IOException("%s: %s".formatted(virtualLocation, e.getMessage()), e);
        }
        return e;
    }

    private static final class NonExistentInputFile
            implements TrinoInputFile
    {
        private final Location virtualLocation;

        private NonExistentInputFile(Location virtualLocation)
        {
            this.virtualLocation = requireNonNull(virtualLocation, "virtualLocation is null");
        }

        @Override
        public TrinoInput newInput()
                throws IOException
        {
            throw new FileNotFoundException("File does not exist: " + virtualLocation);
        }

        @Override
        public TrinoInputStream newStream()
                throws IOException
        {
            throw new FileNotFoundException("File does not exist: " + virtualLocation);
        }

        @Override
        public long length()
                throws IOException
        {
            throw new FileNotFoundException("File does not exist: " + virtualLocation);
        }

        @Override
        public Instant lastModified()
                throws IOException
        {
            throw new FileNotFoundException("File does not exist: " + virtualLocation);
        }

        @Override
        public boolean exists()
        {
            return false;
        }

        @Override
        public Location location()
        {
            return virtualLocation;
        }

        @Override
        public String toString()
        {
            return virtualLocation.toString();
        }
    }

    private static final class FailingInputFile
            implements TrinoInputFile
    {
        private final Location virtualLocation;
        private final String errorMessage;

        private FailingInputFile(Location virtualLocation, String errorMessage)
        {
            this.virtualLocation = requireNonNull(virtualLocation, "virtualLocation is null");
            this.errorMessage = requireNonNull(errorMessage, "errorMessage is null");
        }

        @Override
        public TrinoInput newInput()
                throws IOException
        {
            throw new IOException(errorMessage);
        }

        @Override
        public TrinoInputStream newStream()
                throws IOException
        {
            throw new IOException(errorMessage);
        }

        @Override
        public long length()
                throws IOException
        {
            throw new IOException(errorMessage);
        }

        @Override
        public Instant lastModified()
                throws IOException
        {
            throw new IOException(errorMessage);
        }

        @Override
        public boolean exists()
                throws IOException
        {
            throw new IOException(errorMessage);
        }

        @Override
        public Location location()
        {
            return virtualLocation;
        }

        @Override
        public String toString()
        {
            return virtualLocation.toString();
        }
    }

    private static final class ViewInput
            implements TrinoInput
    {
        private final Location virtualLocation;
        private final TrinoInput delegate;

        private ViewInput(Location virtualLocation, TrinoInput delegate)
        {
            this.virtualLocation = virtualLocation;
            this.delegate = delegate;
        }

        @Override
        public void readFully(long position, byte[] buffer, int bufferOffset, int length)
                throws IOException
        {
            try {
                delegate.readFully(position, buffer, bufferOffset, length);
            }
            catch (IOException e) {
                throw wrapIoException(virtualLocation, e);
            }
        }

        @Override
        public int readTail(byte[] buffer, int bufferOffset, int maxLength)
                throws IOException
        {
            try {
                return delegate.readTail(buffer, bufferOffset, maxLength);
            }
            catch (IOException e) {
                throw wrapIoException(virtualLocation, e);
            }
        }

        @Override
        public Slice readFully(long position, int length)
                throws IOException
        {
            try {
                return delegate.readFully(position, length);
            }
            catch (IOException e) {
                throw wrapIoException(virtualLocation, e);
            }
        }

        @Override
        public Slice readTail(int length)
                throws IOException
        {
            try {
                return delegate.readTail(length);
            }
            catch (IOException e) {
                throw wrapIoException(virtualLocation, e);
            }
        }

        @Override
        public Metrics getMetrics()
        {
            return delegate.getMetrics();
        }

        @Override
        public void close()
                throws IOException
        {
            delegate.close();
        }

        @Override
        public String toString()
        {
            return virtualLocation.toString();
        }
    }

    private static final class ViewInputStream
            extends TrinoInputStream
    {
        private final Location virtualLocation;
        private final TrinoInputStream delegate;

        private ViewInputStream(Location virtualLocation, TrinoInputStream delegate)
        {
            this.virtualLocation = virtualLocation;
            this.delegate = delegate;
        }

        @Override
        public long getPosition()
                throws IOException
        {
            try {
                return delegate.getPosition();
            }
            catch (IOException e) {
                throw wrapIoException(virtualLocation, e);
            }
        }

        @Override
        public void seek(long position)
                throws IOException
        {
            try {
                delegate.seek(position);
            }
            catch (IOException e) {
                throw wrapIoException(virtualLocation, e);
            }
        }

        @Override
        public int read()
                throws IOException
        {
            try {
                return delegate.read();
            }
            catch (IOException e) {
                throw wrapIoException(virtualLocation, e);
            }
        }

        @Override
        public int read(byte[] b, int off, int len)
                throws IOException
        {
            try {
                return delegate.read(b, off, len);
            }
            catch (IOException e) {
                throw wrapIoException(virtualLocation, e);
            }
        }

        @Override
        public long skip(long n)
                throws IOException
        {
            try {
                return delegate.skip(n);
            }
            catch (IOException e) {
                throw wrapIoException(virtualLocation, e);
            }
        }

        @Override
        public int available()
                throws IOException
        {
            try {
                return delegate.available();
            }
            catch (IOException e) {
                throw wrapIoException(virtualLocation, e);
            }
        }

        @Override
        public void close()
                throws IOException
        {
            delegate.close();
        }
    }
}
