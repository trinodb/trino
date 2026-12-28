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

import com.google.cloud.BaseServiceException;
import com.google.cloud.ReadChannel;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemException;
import io.trino.filesystem.encryption.EncryptionKey;

import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.Collection;
import java.util.Optional;
import java.util.OptionalLong;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

public class GcsUtils
{
    private GcsUtils() {}

    public static IOException handleReadException(Exception exception, GcsLocation location)
            throws IOException
    {
        for (Throwable cause = exception; cause != null; cause = cause.getCause()) {
            if (cause instanceof StorageException storageException) {
                if (storageException.getCode() == 404) {
                    FileNotFoundException fileNotFoundException = new FileNotFoundException("File %s not found".formatted(location));
                    fileNotFoundException.initCause(exception);
                    return fileNotFoundException;
                }
                return handleGcsException(storageException, "reading file", location);
            }
        }
        if (exception instanceof FileNotFoundException || exception instanceof EOFException || exception instanceof TrinoFileSystemException) {
            return (IOException) exception;
        }
        if (exception instanceof IOException ioException) {
            return new IOException("Error reading file: " + location, ioException);
        }
        return handleGcsException((RuntimeException) exception, "reading file", location);
    }

    public static IOException handleGcsException(RuntimeException exception, String action, GcsLocation location)
            throws IOException
    {
        if (exception instanceof BaseServiceException serviceException) {
            throw toGcsServiceException(serviceException, "GCS service error %s: %s".formatted(action, location));
        }
        throw new IOException("Error %s: %s".formatted(action, location), exception);
    }

    public static IOException handleGcsException(RuntimeException exception, String action, Collection<Location> locations)
            throws IOException
    {
        if (exception instanceof BaseServiceException serviceException) {
            throw toGcsServiceException(serviceException, "GCS service error %s: %s".formatted(action, locations));
        }
        throw new IOException("Error %s: %s".formatted(action, locations), exception);
    }

    private static IOException toGcsServiceException(BaseServiceException exception, String message)
    {
        if (exception.isRetryable()) {
            return new IOException(message, exception);
        }
        return new TrinoFileSystemException(message, exception);
    }

    public static ReadChannel getReadChannel(Blob blob, GcsLocation location, long position, int readBlockSize, OptionalLong limit, Optional<EncryptionKey> key)
            throws IOException
    {
        long fileSize = requireNonNull(blob.getSize(), "blob size is null");
        if (position != 0 && position >= fileSize) {
            throw new IOException("Cannot read at %s. File size is %s: %s".formatted(position, fileSize, location));
        }
        return getReadChannel(blob.getStorage(), blob.getBlobId(), position, readBlockSize, limit, key);
    }

    public static ReadChannel getReadChannel(Storage storage, BlobId blobId, long position, int readBlockSize, OptionalLong limit, Optional<EncryptionKey> key)
            throws IOException
    {
        // Enable shouldReturnRawInputStream: currently set by default but just to ensure the behavior is predictable
        ReadChannel readChannel = storage.reader(blobId, storageBlobSourceOptions(key));
        readChannel.setChunkSize(readBlockSize);
        readChannel.seek(position);
        if (limit.isPresent()) {
            return readChannel.limit(limit.orElseThrow());
        }
        return readChannel;
    }

    public static Storage.BlobGetOption[] blobGetOptions(Optional<EncryptionKey> key)
    {
        return key
                .map(encryption -> new Storage.BlobGetOption[] {Storage.BlobGetOption.decryptionKey(encodedKey(encryption))})
                .orElseGet(() -> new Storage.BlobGetOption[0]);
    }

    private static Storage.BlobSourceOption[] storageBlobSourceOptions(Optional<EncryptionKey> key)
    {
        return key.map(encryption -> new Storage.BlobSourceOption[] {Storage.BlobSourceOption.decryptionKey(encodedKey(encryption)), Storage.BlobSourceOption.shouldReturnRawInputStream(true)})
                .orElseGet(() -> new Storage.BlobSourceOption[] {Storage.BlobSourceOption.shouldReturnRawInputStream(true)});
    }

    public static Optional<Blob> getBlob(Storage storage, GcsLocation location, Storage.BlobGetOption... blobGetOptions)
    {
        checkArgument(!location.path().isEmpty(), "Path for location %s is empty", location);
        return Optional.ofNullable(storage.get(BlobId.of(location.bucket(), location.path()), blobGetOptions));
    }

    public static Blob getBlobOrThrow(Storage storage, GcsLocation location, Storage.BlobGetOption... blobGetOptions)
            throws IOException
    {
        return getBlob(storage, location, blobGetOptions).orElseThrow(() -> new FileNotFoundException("File %s not found".formatted(location)));
    }

    public static String encodedKey(EncryptionKey key)
    {
        return Base64.getEncoder().encodeToString(key.key());
    }

    public static String keySha256Checksum(EncryptionKey key)
    {
        try {
            MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
            byte[] hash = sha256.digest(key.key());
            return Base64.getEncoder().encodeToString(hash);
        }
        catch (NoSuchAlgorithmException e) {
            throw new RuntimeException(e);
        }
    }
}
