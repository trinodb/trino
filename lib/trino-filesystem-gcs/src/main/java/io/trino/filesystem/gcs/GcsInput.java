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
package io.trino.filesystem.gcs;

import com.google.cloud.ReadChannel;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.encryption.EncryptionKey;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Optional;
import java.util.OptionalLong;

import static io.trino.filesystem.gcs.GcsUtils.blobGetOptions;
import static io.trino.filesystem.gcs.GcsUtils.getBlobOrThrow;
import static io.trino.filesystem.gcs.GcsUtils.getReadChannel;
import static io.trino.filesystem.gcs.GcsUtils.handleReadException;
import static java.lang.Math.addExact;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

final class GcsInput
        implements TrinoInput
{
    // The client can allocate a spare buffer of the chunk size for each read. The size does not affect requests,
    // but zero would skip the client's checksum check when a read asks for more than the whole object.
    private static final int MAX_CHUNK_SIZE = 16 * 1024;

    private final GcsLocation location;
    private final Storage storage;
    private final Optional<EncryptionKey> key;
    private OptionalLong length;
    private boolean closed;

    public GcsInput(GcsLocation location, Storage storage, OptionalLong length, Optional<EncryptionKey> key)
    {
        this.location = requireNonNull(location, "location is null");
        this.storage = requireNonNull(storage, "storage is null");
        this.key = requireNonNull(key, "key is null");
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

        try (ReadChannel readChannel = openReadChannel(position, bufferLength)) {
            int readSize = readNBytes(readChannel, buffer, bufferOffset, bufferLength);
            if (readSize != bufferLength) {
                throw new EOFException("End of file reached before reading fully: " + location);
            }
        }
        catch (IOException | RuntimeException e) {
            throw handleReadException(e, location);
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

        try (ReadChannel readChannel = openTailReadChannel(bufferLength)) {
            return readNBytes(readChannel, buffer, bufferOffset, bufferLength);
        }
        catch (IOException | RuntimeException e) {
            throw handleReadException(e, location);
        }
    }

    private ReadChannel openReadChannel(long position, int bufferLength)
            throws IOException
    {
        if (length.isPresent() && position < length.orElseThrow()) {
            OptionalLong limit = readLimit(position, bufferLength, length.orElseThrow());
            return getReadChannel(storage, BlobId.of(location.bucket(), location.path()), position, min(bufferLength, MAX_CHUNK_SIZE), limit, key);
        }
        Blob blob = fetchBlob();
        OptionalLong limit = readLimit(position, bufferLength, length.orElseThrow());
        return getReadChannel(blob, location, position, min(bufferLength, MAX_CHUNK_SIZE), limit, key);
    }

    private ReadChannel openTailReadChannel(int bufferLength)
            throws IOException
    {
        if (length.isPresent() && length.orElseThrow() > 0) {
            return openReadChannel(max(0, length.orElseThrow() - bufferLength), bufferLength);
        }
        Blob blob = fetchBlob();
        long offset = max(0, length.orElseThrow() - bufferLength);
        return getReadChannel(blob, location, offset, min(bufferLength, MAX_CHUNK_SIZE), readLimit(offset, bufferLength, blob.getSize()), key);
    }

    private Blob fetchBlob()
            throws IOException
    {
        Blob blob = getBlobOrThrow(storage, location, blobGetOptions(key));
        long blobSize = requireNonNull(blob.getSize(), "blob size is null");
        if (length.isEmpty()) {
            length = OptionalLong.of(blobSize);
        }
        return blob;
    }

    private void ensureOpen()
            throws IOException
    {
        if (closed) {
            throw new IOException("Input stream closed: " + location);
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

    private int readNBytes(ReadChannel readChannel, byte[] buffer, int bufferOffset, int bufferLength)
            throws IOException
    {
        ByteBuffer wrappedBuffer = ByteBuffer.wrap(buffer, bufferOffset, bufferLength);
        int readSize = 0;
        while (readSize < bufferLength) {
            int bytesRead = readChannel.read(wrappedBuffer);
            if (bytesRead == -1) {
                break;
            }
            readSize += bytesRead;
        }
        return readSize;
    }

    private static OptionalLong readLimit(long position, int length, long fileSize)
    {
        return OptionalLong.of(min(addExact(position, length), fileSize));
    }
}
