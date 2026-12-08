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
import io.trino.filesystem.TrinoInput;

import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;

import static io.trino.filesystem.oci.OciExceptions.handleOciException;
import static io.trino.filesystem.oci.OciExceptions.isNotFound;
import static io.trino.filesystem.oci.OciExceptions.isRangeNotSatisfiable;
import static java.lang.Math.max;
import static java.net.HttpURLConnection.HTTP_CONFLICT;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

final class OciInput
        implements TrinoInput
{
    private final Location location;
    private final ObjectStorage client;
    private final GetObjectRequest request;
    private final Long length;
    private boolean closed;

    public OciInput(Location location, ObjectStorage client, GetObjectRequest request, Long length)
    {
        this.location = requireNonNull(location, "location is null");
        this.client = requireNonNull(client, "client is null");
        this.request = requireNonNull(request, "request is null");
        this.length = length;
    }

    @Override
    public void readFully(long position, byte[] buffer, int offset, int length)
            throws IOException
    {
        ensureOpen();
        if (position < 0) {
            throw new IOException("Negative seek offset");
        }
        checkFromIndexSize(offset, length, buffer.length);
        if (length == 0) {
            return;
        }

        int n = read(buffer, offset, length, new Range(position, (position + length) - 1));
        if (n < length) {
            throw new EOFException("Read %s of %s requested bytes: %s".formatted(n, length, location));
        }
    }

    @Override
    public int readTail(byte[] buffer, int offset, int length)
            throws IOException
    {
        ensureOpen();
        checkFromIndexSize(offset, length, buffer.length);
        if (length == 0) {
            return 0;
        }

        if (this.length == null || this.length == 0) {
            return read(buffer, offset, length, new Range(null, (long) length));
        }
        return read(buffer, offset, length, new Range(max(0, this.length - length), this.length - 1));
    }

    @Override
    public void close()
    {
        closed = true;
    }

    private void ensureOpen()
            throws IOException
    {
        if (closed) {
            throw new IOException("Input closed: " + location);
        }
    }

    private int read(byte[] buffer, int offset, int length, Range range)
            throws IOException
    {
        GetObjectRequest rangeRequest = request.toBuilder().range(range).build();
        try (InputStream inputStream = client.getObject(rangeRequest).getInputStream()) {
            return inputStream.readNBytes(buffer, offset, length);
        }
        catch (BmcException e) {
            // a suffix range of a non-zero length is only unsatisfiable for an empty object
            if ((range.getStartByte() == null) && isRangeNotSatisfiable(e)) {
                return 0;
            }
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
}
