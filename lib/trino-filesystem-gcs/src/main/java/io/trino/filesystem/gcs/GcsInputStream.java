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
import io.trino.filesystem.TrinoInputStream;
import io.trino.filesystem.encryption.EncryptionKey;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Optional;
import java.util.OptionalLong;

import static io.trino.filesystem.gcs.GcsUtils.blobGetOptions;
import static io.trino.filesystem.gcs.GcsUtils.getBlobOrThrow;
import static io.trino.filesystem.gcs.GcsUtils.getReadChannel;
import static io.trino.filesystem.gcs.GcsUtils.handleGcsException;
import static io.trino.filesystem.gcs.GcsUtils.handleReadException;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

public class GcsInputStream
        extends TrinoInputStream
{
    private final GcsLocation location;
    private final Storage storage;
    private final OptionalLong predeclaredLength;
    private final Optional<EncryptionKey> key;
    private final ReadChannel readChannel;
    // Used for read(). Similar to sun.nio.ch.ChannelInputStream
    private final ByteBuffer readBuffer = ByteBuffer.allocate(1);
    private OptionalLong fileSize;
    private boolean existenceVerified;
    private long currentPosition;
    private long nextPosition;
    private boolean closed;

    public GcsInputStream(GcsLocation location, Storage storage, int readBlockSizeBytes, OptionalLong predeclaredLength, OptionalLong knownLength, Optional<EncryptionKey> key)
            throws IOException
    {
        this.location = requireNonNull(location, "location is null");
        this.storage = requireNonNull(storage, "storage is null");
        this.predeclaredLength = requireNonNull(predeclaredLength, "predeclaredLength is null");
        requireNonNull(knownLength, "knownLength is null");
        this.fileSize = predeclaredLength.isPresent() ? predeclaredLength : knownLength;
        this.key = requireNonNull(key, "key is null");
        this.readChannel = openStream(readBlockSizeBytes, predeclaredLength);
    }

    @Override
    public int available()
            throws IOException
    {
        // Not needed per contract, but complies with AbstractTestTrinoFileSystem expectations easier.
        // It's easer to just check "is open?" in available() than refactor that test.
        ensureOpen();
        return super.available();
    }

    @Override
    public long getPosition()
            throws IOException
    {
        return nextPosition;
    }

    @Override
    public void seek(long newPosition)
            throws IOException
    {
        ensureOpen();
        if (newPosition < 0) {
            throw new IOException("Negative seek offset");
        }
        if (newPosition > max(currentPosition, nextPosition)) {
            long size = fileSize();
            if (newPosition > size) {
                throw new IOException("Cannot seek to %s. File size is %s: %s".formatted(newPosition, size, location));
            }
        }
        nextPosition = newPosition;
    }

    @Override
    public int read()
            throws IOException
    {
        ensureOpen();
        repositionStream();
        try {
            // Similar to sun.nio.ch.ChannelInputStream::read but uses a byte buffer and is not synchronized
            readBuffer.position(0);
            int bytesRead = readChannel.read(readBuffer);
            existenceVerified = true;

            if (bytesRead == 1) {
                currentPosition++;
                nextPosition++;
                return readBuffer.get(0) & 0xFF;
            }
            if (bytesRead == -1 && (fileSize.isEmpty() || currentPosition > fileSize.orElseThrow())) {
                fileSize = OptionalLong.of(currentPosition);
            }
            return -1;
        }
        catch (IOException | RuntimeException e) {
            throw handleReadException(e, location);
        }
    }

    @Override
    public int read(byte[] buffer, int offset, int length)
            throws IOException
    {
        checkFromIndexSize(offset, length, buffer.length);
        ensureOpen();
        if (length == 0) {
            return 0;
        }
        repositionStream();
        ByteBuffer wrappedBuffer = ByteBuffer.wrap(buffer, offset, length);
        try {
            int readSize = readChannel.read(wrappedBuffer);
            existenceVerified = true;
            if (readSize > 0) {
                currentPosition += readSize;
                nextPosition += readSize;
            }
            else if (readSize == -1 && (fileSize.isEmpty() || currentPosition > fileSize.orElseThrow())) {
                fileSize = OptionalLong.of(currentPosition);
            }
            return readSize;
        }
        catch (IOException | RuntimeException e) {
            throw handleReadException(e, location);
        }
    }

    @Override
    public long skip(long n)
            throws IOException
    {
        ensureOpen();
        if (n <= 0) {
            return 0;
        }
        long skipSize = min(n, max(0, fileSize() - nextPosition));
        nextPosition += skipSize;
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

        long size = fileSize();
        long position = nextPosition + n;
        if ((position < 0) || (position > size)) {
            throw new EOFException("Unable to skip %s bytes (position=%s, fileSize=%s): %s".formatted(n, nextPosition, size, location));
        }
        nextPosition = position;
    }

    @Override
    public void close()
            throws IOException
    {
        if (!closed) {
            closed = true;
            try {
                readChannel.close();
            }
            catch (RuntimeException e) {
                throw handleGcsException(e, "closing file", location);
            }
        }
    }

    private void ensureOpen()
            throws IOException
    {
        if (closed) {
            throw new IOException("Input stream closed: " + location);
        }
    }

    private ReadChannel openStream(int readBlockSizeBytes, OptionalLong predeclaredLength)
            throws IOException
    {
        try {
            if (predeclaredLength.isPresent() && predeclaredLength.orElseThrow() == 0) {
                // A read from a channel limited to 0 bytes returns EOF without a GCS request, so verify existence explicitly
                getBlobOrThrow(storage, location, blobGetOptions(key));
                existenceVerified = true;
            }
            return getReadChannel(storage, BlobId.of(location.bucket(), location.path()), 0L, readBlockSizeBytes, predeclaredLength, key);
        }
        catch (IOException | RuntimeException e) {
            throw handleReadException(e, location);
        }
    }

    private long fileSize()
            throws IOException
    {
        if (fileSize.isEmpty()) {
            try {
                Blob blob = getBlobOrThrow(storage, location, blobGetOptions(key));
                existenceVerified = true;
                fileSize = OptionalLong.of(requireNonNull(blob.getSize(), "blob size is null"));
            }
            catch (IOException | RuntimeException e) {
                throw handleReadException(e, location);
            }
        }
        return fileSize.orElseThrow();
    }

    private void repositionStream()
            throws IOException
    {
        if (nextPosition == currentPosition) {
            return;
        }
        try {
            if (!existenceVerified && predeclaredLength.isPresent() && nextPosition == predeclaredLength.orElseThrow()) {
                getBlobOrThrow(storage, location, blobGetOptions(key));
                existenceVerified = true;
            }
            readChannel.seek(nextPosition);
            currentPosition = nextPosition;
        }
        catch (IOException | RuntimeException e) {
            throw handleReadException(e, location);
        }
    }
}
