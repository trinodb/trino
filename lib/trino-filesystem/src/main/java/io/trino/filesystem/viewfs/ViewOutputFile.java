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

import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.TrinoOutputStream;
import io.trino.memory.context.AggregatedMemoryContext;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;

import static java.util.Objects.requireNonNull;

final class ViewOutputFile
        implements TrinoOutputFile
{
    private final Location virtualLocation;
    private final TrinoOutputFile delegate;

    ViewOutputFile(Location virtualLocation, TrinoOutputFile delegate)
    {
        this.virtualLocation = requireNonNull(virtualLocation, "virtualLocation is null");
        this.delegate = requireNonNull(delegate, "delegate is null");
    }

    static TrinoOutputFile failing(Location virtualLocation, String errorMessage)
    {
        return new FailingOutputFile(virtualLocation, errorMessage);
    }

    @Override
    public TrinoOutputStream create()
            throws IOException
    {
        try {
            return new ViewOutputStream(virtualLocation, delegate.create());
        }
        catch (FileAlreadyExistsException e) {
            throw fileAlreadyExists(e);
        }
    }

    @Override
    public TrinoOutputStream create(AggregatedMemoryContext memoryContext)
            throws IOException
    {
        try {
            return new ViewOutputStream(virtualLocation, delegate.create(memoryContext));
        }
        catch (FileAlreadyExistsException e) {
            throw fileAlreadyExists(e);
        }
    }

    @Override
    public void createOrOverwrite(byte[] data)
            throws IOException
    {
        delegate.createOrOverwrite(data);
    }

    @Override
    public void createExclusive(byte[] data)
            throws IOException
    {
        try {
            delegate.createExclusive(data);
        }
        catch (FileAlreadyExistsException e) {
            throw fileAlreadyExists(e);
        }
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

    private FileAlreadyExistsException fileAlreadyExists(FileAlreadyExistsException cause)
    {
        FileAlreadyExistsException exception = new FileAlreadyExistsException(virtualLocation.toString(), null, cause.getMessage());
        exception.initCause(cause);
        return exception;
    }

    private static final class ViewOutputStream
            extends TrinoOutputStream
    {
        private final Location virtualLocation;
        private final TrinoOutputStream delegate;

        private ViewOutputStream(Location virtualLocation, TrinoOutputStream delegate)
        {
            this.virtualLocation = virtualLocation;
            this.delegate = delegate;
        }

        @Override
        public void write(int b)
                throws IOException
        {
            try {
                delegate.write(b);
            }
            catch (IOException e) {
                throw wrapIoException(e);
            }
        }

        @Override
        public void write(byte[] b, int off, int len)
                throws IOException
        {
            try {
                delegate.write(b, off, len);
            }
            catch (IOException e) {
                throw wrapIoException(e);
            }
        }

        @Override
        public void flush()
                throws IOException
        {
            try {
                delegate.flush();
            }
            catch (IOException e) {
                throw wrapIoException(e);
            }
        }

        @Override
        public void close()
                throws IOException
        {
            try {
                delegate.close();
            }
            catch (IOException e) {
                throw wrapIoException(e);
            }
        }

        @Override
        public void abort()
                throws IOException
        {
            try {
                delegate.abort();
            }
            catch (IOException e) {
                throw wrapIoException(e);
            }
        }

        private IOException wrapIoException(IOException e)
        {
            if (e instanceof FileAlreadyExistsException alreadyExists) {
                FileAlreadyExistsException wrapped = new FileAlreadyExistsException(virtualLocation.toString(), null, alreadyExists.getMessage());
                wrapped.initCause(alreadyExists);
                return wrapped;
            }
            if (e.getMessage() != null && e.getMessage().contains(virtualLocation.toString())) {
                return e;
            }
            if (e.getClass() == IOException.class) {
                return new IOException("%s: %s".formatted(virtualLocation, e.getMessage()), e);
            }
            return e;
        }
    }

    private static final class FailingOutputFile
            implements TrinoOutputFile
    {
        private final Location virtualLocation;
        private final String errorMessage;

        private FailingOutputFile(Location virtualLocation, String errorMessage)
        {
            this.virtualLocation = requireNonNull(virtualLocation, "virtualLocation is null");
            this.errorMessage = requireNonNull(errorMessage, "errorMessage is null");
        }

        @Override
        public TrinoOutputStream create()
                throws IOException
        {
            throw new IOException(errorMessage);
        }

        @Override
        public TrinoOutputStream create(AggregatedMemoryContext memoryContext)
                throws IOException
        {
            throw new IOException(errorMessage);
        }

        @Override
        public void createOrOverwrite(byte[] data)
                throws IOException
        {
            throw new IOException(errorMessage);
        }

        @Override
        public void createExclusive(byte[] data)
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
}
