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
package io.trino.filesystem.azure;

import com.azure.core.http.HttpHeaderName;
import com.azure.storage.blob.BlobAsyncClient;
import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.models.BlobErrorCode;
import com.azure.storage.blob.models.BlobRange;
import com.azure.storage.blob.models.BlobStorageException;
import com.azure.storage.blob.options.BlobDownloadStreamOptions;
import io.trino.filesystem.TrinoInput;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.OptionalLong;
import java.util.function.Predicate;

import static io.trino.filesystem.azure.AzureUtils.createBlobAsyncClient;
import static io.trino.filesystem.azure.AzureUtils.handleAzureException;
import static java.lang.Math.max;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

class AzureInput
        implements TrinoInput
{
    private final AzureLocation location;
    private final BlobClient blobClient;
    private final BlobAsyncClient blobAsyncClient;
    private OptionalLong length;
    private boolean closed;

    public AzureInput(AzureLocation location, BlobClient blobClient, OptionalLong length)
    {
        this.location = requireNonNull(location, "location is null");
        this.blobClient = requireNonNull(blobClient, "blobClient is null");
        this.blobAsyncClient = createBlobAsyncClient(blobClient);
        this.length = requireNonNull(length, "length is null");
    }

    @Override
    public void readFully(long position, byte[] buffer, int bufferOffset, int bufferLength)
            throws IOException
    {
        ensureOpen();
        if (position < 0) {
            throw new IOException("Negative seek offset");
        }
        checkFromIndexSize(bufferOffset, bufferLength, buffer.length);
        if (bufferLength == 0) {
            return;
        }

        int readSize = read(position, buffer, bufferOffset, bufferLength, AzureInput::isInvalidRange);
        if (readSize != bufferLength) {
            throw new EOFException("End of file reached before reading fully: " + location);
        }
    }

    @Override
    public int readTail(byte[] buffer, int bufferOffset, int bufferLength)
            throws IOException
    {
        ensureOpen();
        checkFromIndexSize(bufferOffset, bufferLength, buffer.length);
        if (bufferLength == 0) {
            return 0;
        }

        if (length.isEmpty()) {
            try {
                length = OptionalLong.of(blobClient.getProperties().getBlobSize());
            }
            catch (RuntimeException e) {
                throw handleAzureException(e, "reading file", location);
            }
        }
        // Any other invalid range means that the known length is wrong, so the read must fail
        return read(max(length.orElseThrow() - bufferLength, 0), buffer, bufferOffset, bufferLength, AzureInput::isEmptyBlob);
    }

    private int read(long position, byte[] buffer, int bufferOffset, int bufferLength, Predicate<RuntimeException> isEndOfFile)
            throws IOException
    {
        BlobDownloadStreamOptions options = new BlobDownloadStreamOptions()
                .setRange(new BlobRange(position, (long) bufferLength));
        BufferWriter writer = new BufferWriter(buffer, bufferOffset, bufferLength);
        try (writer) {
            // The sync client does not cancel the download when the read is interrupted
            blobAsyncClient.downloadStreamWithResponse(options)
                    .flatMap(response -> response.getValue().doOnNext(writer::write).then())
                    .block();
            return writer.size();
        }
        catch (RuntimeException e) {
            // Once data has arrived, this error means that a broken download could not be resumed
            if (writer.size() == 0 && isEndOfFile.test(e)) {
                return 0;
            }
            throw handleAzureException(e, "reading file", location);
        }
    }

    // Azure rejects a range that starts at or past the end of the blob
    private static boolean isInvalidRange(RuntimeException exception)
    {
        return exception instanceof BlobStorageException storageException &&
                BlobErrorCode.INVALID_RANGE.equals(storageException.getErrorCode());
    }

    private static boolean isEmptyBlob(RuntimeException exception)
    {
        return isInvalidRange(exception) &&
                "bytes */0".equals(((BlobStorageException) exception).getResponse().getHeaders().getValue(HttpHeaderName.CONTENT_RANGE));
    }

    private void ensureOpen()
            throws IOException
    {
        if (closed) {
            throw new IOException("Output stream closed: " + location);
        }
    }

    @Override
    public void close()
    {
        closed = true;
    }

    @Override
    public String toString()
    {
        return location.toString();
    }

    /**
     * An interrupted read cancels its download, but a buffer may already be on its way. Writes
     * must be refused once the read has returned and the caller owns the array again.
     */
    private static final class BufferWriter
            implements AutoCloseable
    {
        private final byte[] buffer;
        private final int offset;
        private final int length;
        private int size;
        private boolean closed;

        private BufferWriter(byte[] buffer, int offset, int length)
        {
            this.buffer = buffer;
            this.offset = offset;
            this.length = length;
        }

        public synchronized void write(ByteBuffer source)
        {
            if (closed) {
                return;
            }
            int sourceLength = source.remaining();
            if (sourceLength > length - size) {
                throw new IllegalStateException("Received more bytes than requested");
            }
            source.get(buffer, offset + size, sourceLength);
            size += sourceLength;
        }

        public synchronized int size()
        {
            return size;
        }

        @Override
        public synchronized void close()
        {
            closed = true;
        }
    }
}
