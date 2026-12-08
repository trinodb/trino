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
package io.trino.filesystem.oci;

import com.oracle.bmc.model.BmcException;
import com.oracle.bmc.model.Range;
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.requests.GetObjectRequest;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemException;
import io.trino.filesystem.TrinoInputStream;

import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;

import static io.trino.filesystem.oci.OciExceptions.handleOciException;
import static io.trino.filesystem.oci.OciExceptions.isNotFound;
import static java.lang.Math.clamp;
import static java.lang.Math.max;
import static java.net.HttpURLConnection.HTTP_CONFLICT;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

final class OciInputStream
        extends TrinoInputStream
{
    private static final int MAX_SKIP_BYTES = 1024 * 1024;

    private final Location location;
    private final ObjectStorage client;
    private final GetObjectRequest request;
    private final Long length;

    private boolean closed;
    private InputStream in;
    private long streamPosition;
    private long nextReadPosition;

    public OciInputStream(Location location, ObjectStorage client, GetObjectRequest request, Long length)
    {
        this.location = requireNonNull(location, "location is null");
        this.client = requireNonNull(client, "client is null");
        this.request = requireNonNull(request, "request is null");
        this.length = length;
    }

    @Override
    public int available()
            throws IOException
    {
        ensureOpen();
        if ((in != null) && (nextReadPosition == streamPosition)) {
            return in.available();
        }
        return 0;
    }

    @Override
    public long getPosition()
    {
        return nextReadPosition;
    }

    @Override
    public void seek(long position)
            throws IOException
    {
        ensureOpen();
        if (position < 0) {
            throw new IOException("Negative seek offset");
        }
        if ((length != null) && (position > length)) {
            throw new IOException("Cannot seek to %s. File size is %s: %s".formatted(position, length, location));
        }

        nextReadPosition = position;
    }

    @Override
    public int read()
            throws IOException
    {
        ensureOpen();
        seekStream(false);

        return reconnectStreamIfNecessary(() -> {
            int value = in.read();
            if (value >= 0) {
                streamPosition++;
                nextReadPosition++;
            }
            return value;
        });
    }

    @Override
    public int read(byte[] bytes, int offset, int length)
            throws IOException
    {
        checkFromIndexSize(offset, length, bytes.length);

        ensureOpen();
        seekStream(false);

        return reconnectStreamIfNecessary(() -> {
            int n = in.read(bytes, offset, length);
            if (n > 0) {
                streamPosition += n;
                nextReadPosition += n;
            }
            return n;
        });
    }

    @Override
    public long skip(long n)
            throws IOException
    {
        ensureOpen();

        long skipSize = clamp(n, 0, length != null ? length - nextReadPosition : Integer.MAX_VALUE);
        nextReadPosition += skipSize;
        return skipSize;
    }

    @Override
    public void skipNBytes(long n)
            throws IOException
    {
        ensureOpen();

        if (n <= 0) {
            return;
        }

        long position = nextReadPosition + n;
        if ((position < 0) || (length != null && position > length)) {
            throw new EOFException("Unable to skip %s bytes (position=%s, fileSize=%s): %s".formatted(n, nextReadPosition, length, location));
        }
        nextReadPosition = position;
    }

    @Override
    public void close()
    {
        if (closed) {
            return;
        }
        closed = true;

        closeStream();
    }

    private <T> T reconnectStreamIfNecessary(IOExceptionThrowingSupplier<T> supplier)
            throws IOException
    {
        try {
            return supplier.get();
        }
        catch (IOException _) {
            seekStream(true);
        }

        return supplier.get();
    }

    private interface IOExceptionThrowingSupplier<T>
    {
        T get()
                throws IOException;
    }

    private void ensureOpen()
            throws IOException
    {
        if (closed) {
            throw new IOException("Input stream closed: " + location);
        }
    }

    private void seekStream(boolean forceStreamReset)
            throws IOException
    {
        if (!forceStreamReset && (in != null) && (nextReadPosition == streamPosition)) {
            // already at specified position
            return;
        }

        if (!forceStreamReset && (in != null) && (nextReadPosition > streamPosition)) {
            // seeking forwards
            long skip = nextReadPosition - streamPosition;
            if (skip <= max(in.available(), MAX_SKIP_BYTES)) {
                // already buffered or seek is small enough
                try {
                    if (in.skip(skip) == skip) {
                        streamPosition = nextReadPosition;
                        return;
                    }
                }
                catch (IOException _) {
                    // reopen the stream below at the requested position
                }
            }
        }

        // close the stream and open at desired position
        streamPosition = nextReadPosition;
        closeStream();

        try {
            GetObjectRequest rangeRequest = request;
            // a range starting at zero is rejected for an empty object
            if (nextReadPosition != 0) {
                rangeRequest = request.toBuilder().range(new Range(nextReadPosition, null)).build();
            }
            in = client.getObject(rangeRequest).getInputStream();
            streamPosition = nextReadPosition;
        }
        catch (BmcException e) {
            if (isNotFound(e)) {
                FileNotFoundException exception = new FileNotFoundException(location.toString());
                exception.initCause(e);
                throw exception;
            }
            if (e.getStatusCode() == HTTP_CONFLICT) {
                throw new TrinoFileSystemException("OCI object is archived and must be restored before it can be read: " + location, e);
            }
            throw handleOciException(e, "Failed to open OCI file: " + location);
        }
    }

    private void closeStream()
    {
        if (in == null) {
            return;
        }

        // closing the stream drains a short remainder, so that the connection can be reused
        try {
            in.close();
        }
        catch (IOException _) {
        }
        finally {
            in = null;
        }
    }
}
