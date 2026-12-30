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
package io.trino.filesystem.s3;

import com.google.common.collect.ImmutableList;
import io.airlift.units.DataSize;
import io.trino.filesystem.DataStreamProvider;
import io.trino.filesystem.FileMayHaveAlreadyExistedException;
import io.trino.filesystem.LinkedBuffer;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoOutputStream;
import io.trino.filesystem.encryption.EncryptionKey;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import jakarta.annotation.Nullable;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.ObjectCannedACL;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.RequestPayer;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.StorageClass;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.nio.file.FileAlreadyExistsException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.base.Verify.verify;
import static com.google.common.util.concurrent.Uninterruptibles.getUninterruptibly;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.filesystem.s3.S3Exceptions.handleS3Exception;
import static io.trino.filesystem.s3.S3FileSystemConfig.ObjectCannedAcl.getCannedAcl;
import static io.trino.filesystem.s3.S3FileSystemConfig.S3ChecksumAlgorithm.toChecksumAlgorithm;
import static io.trino.filesystem.s3.S3FileSystemConfig.S3SseType.NONE;
import static io.trino.filesystem.s3.S3FileSystemConfig.StorageClassType.toStorageClass;
import static io.trino.filesystem.s3.S3SseCUtils.encoded;
import static io.trino.filesystem.s3.S3SseCUtils.md5Checksum;
import static io.trino.filesystem.s3.S3SseRequestConfigurator.setEncryptionSettings;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static java.lang.Math.toIntExact;
import static java.net.HttpURLConnection.HTTP_PRECON_FAILED;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;
import static software.amazon.awssdk.core.internal.util.Mimetype.MIMETYPE_OCTET_STREAM;

final class S3OutputStream
        extends TrinoOutputStream
{
    private static final int INITIAL_BUFFER_SIZE = toIntExact(DataSize.of(1, MEGABYTE).toBytes());
    private static final int MAXIMUM_BUFFER_SIZE = toIntExact(DataSize.of(8, MEGABYTE).toBytes());

    private final List<CompletedPart> completedParts = new ArrayList<>();
    private final List<InFlightUpload> inFlightUploads = new ArrayList<>();
    private final LocalMemoryContext memoryContext;
    private final Executor uploadExecutor;
    private final S3Client client;
    private final S3Location location;
    private final S3Context context;
    private final int partSize;
    private final int maxConcurrentUploads;
    private final RequestPayer requestPayer;
    private final StorageClass storageClass;
    private final ObjectCannedACL cannedAcl;
    private final ChecksumAlgorithm checksumAlgorithm;
    private final Optional<EncryptionKey> key;
    private final AtomicBoolean abortRequested = new AtomicBoolean();
    private final Object uploadIdLock = new Object();

    @Nullable // is null on last upload request or after close/abort
    private LinkedBuffer buffer;
    private long inFlightBytes;

    private int currentPartNumber;

    private boolean closed;
    private boolean failed;
    private boolean multipartUploadAbortCompleted;
    // Written under uploadIdLock by the first part task to run
    @Nullable
    private volatile String uploadId;
    @Nullable
    private Throwable createMultipartFailure;

    public S3OutputStream(AggregatedMemoryContext memoryContext, Executor uploadExecutor, S3Client client, S3Context context, S3Location location, Optional<EncryptionKey> key)
    {
        this.memoryContext = memoryContext.newLocalMemoryContext(S3OutputStream.class.getSimpleName());
        this.uploadExecutor = requireNonNull(uploadExecutor, "uploadExecutor is null");
        this.client = requireNonNull(client, "client is null");
        this.location = requireNonNull(location, "location is null");
        this.context = requireNonNull(context, "context is null");
        this.partSize = context.partSize();
        this.maxConcurrentUploads = context.maxConcurrentUploads();
        this.requestPayer = context.requestPayer();
        this.storageClass = toStorageClass(context.storageClass());
        this.cannedAcl = getCannedAcl(context.cannedAcl());
        this.checksumAlgorithm = toChecksumAlgorithm(context.checksumAlgorithm());
        this.key = requireNonNull(key, "key is null");
        this.buffer = new LinkedBuffer(INITIAL_BUFFER_SIZE, MAXIMUM_BUFFER_SIZE);
        updateMemory();
        verify(key.isEmpty() || context.s3SseContext().sseType() == NONE, "Encryption key cannot be used with SSE configuration");
    }

    @Override
    public void write(int b)
            throws IOException
    {
        ensureOpen();
        if (buffer.size() >= partSize) {
            flushBuffer(false);
        }
        buffer.write(b);
        updateMemory();
    }

    @Override
    public void write(byte[] bytes, int offset, int length)
            throws IOException
    {
        requireNonNull(bytes);
        checkFromIndexSize(offset, length, bytes.length);
        ensureOpen();

        // make sure we don't exceed the part size
        while (length > 0) {
            int capacity = partSize - buffer.size();
            if (capacity >= length) {
                buffer.write(bytes, offset, length);
                updateMemory();
                break;
            }
            if (capacity > 0) {
                buffer.write(bytes, offset, capacity);
                updateMemory();
            }
            flushBuffer(false);
            offset += capacity;
            length -= capacity;
        }
    }

    @Override
    public void flush()
            throws IOException
    {
        ensureOpen();
        if (buffer.size() >= partSize) {
            flushBuffer(false);
            return;
        }
        try {
            drainUploads(false);
        }
        catch (Throwable e) {
            failed = true;
            abortInFlightAndUploadSuppressed(e);
            throw e;
        }
    }

    @Override
    public void close()
            throws IOException
    {
        if (closed) {
            return;
        }
        closed = true;

        if (failed) {
            buffer = null;
            try {
                cancelInFlightUploads();
                abortUpload();
                return;
            }
            catch (SdkException e) {
                throw handleS3Exception(e, "Failed to abort multipart upload: " + location);
            }
            finally {
                memoryContext.close();
            }
        }

        try {
            flushBuffer(true);
            drainUploads(true);
        }
        catch (Throwable e) {
            failed = true;
            abortInFlightAndUploadSuppressed(e);
            throw e;
        }
        finally {
            buffer = null;
            memoryContext.close();
        }

        try {
            String id = uploadId;
            if (id != null) {
                finishUpload(id);
            }
        }
        catch (SdkException e) {
            failed = true;
            closeAllSuppress(e, this::abortUpload);
            // when `location` already exists, the operation will fail with `412 Precondition Failed`
            if (e instanceof S3Exception s3Exception && s3Exception.statusCode() == HTTP_PRECON_FAILED) {
                throw new FileAlreadyExistsException(location.toString());
            }
            throw handleS3Exception(e, "Failed to complete multipart upload: " + location);
        }
        catch (Throwable e) {
            failed = true;
            closeAllSuppress(e, this::abortUpload);
            throw e;
        }
    }

    @Override
    public void abort()
            throws IOException
    {
        if (closed && (!failed || multipartUploadAbortCompleted)) {
            return;
        }
        closed = true;
        buffer = null;

        // parts are not visible until the upload completes, so aborting the upload discards them
        try {
            cancelInFlightUploads();
        }
        finally {
            memoryContext.close();
        }

        try {
            abortUpload();
        }
        catch (SdkException e) {
            failed = true;
            throw handleS3Exception(e, "Failed to abort multipart upload: " + location);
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

    private void flushBuffer(boolean finished)
            throws IOException
    {
        // skip multipart upload if there would only be one part
        if (finished && currentPartNumber == 0) {
            try {
                putObject(
                        client,
                        context,
                        location,
                        key,
                        false,
                        buffer);
                buffer = null;
                updateMemory();
                return;
            }
            catch (Throwable e) {
                failed = true;
                throw e;
            }
        }

        // the multipart upload API only allows the last part to be smaller than 5MB
        if ((buffer.size() >= partSize) || (finished && (buffer.size() > 0))) {
            try {
                waitForAvailableSlot();

                int partNumber = ++currentPartNumber;
                LinkedBuffer partBuffer = buffer;
                int partAllocated = partBuffer.allocated();
                LinkedBuffer nextBuffer = finished ? null : partBuffer.startNextPart();
                InFlightUpload upload = new InFlightUpload(partBuffer);

                // InFlightUpload owns partBuffer so abort() can drop it before a queued task runs.
                uploadExecutor.execute(() -> {
                    if (abortRequested.get()) {
                        upload.claimForCancel();
                        return;
                    }
                    LinkedBuffer claimedBuffer = upload.claimForUpload();
                    if (claimedBuffer == null) {
                        return;
                    }
                    try {
                        String id = getOrCreateUploadId();
                        if (abortRequested.get()) {
                            throw new CancellationException("Upload aborted");
                        }
                        upload.future().complete(uploadPart(id, partNumber, claimedBuffer));
                    }
                    catch (Throwable t) {
                        upload.future().completeExceptionally(t);
                    }
                });

                buffer = nextBuffer;
                inFlightBytes += partAllocated;
                inFlightUploads.add(upload);
                updateMemory();
            }
            catch (Throwable t) {
                failed = true;
                abortInFlightAndUploadSuppressed(t);
                throw t;
            }
        }
    }

    private void waitForAvailableSlot()
            throws IOException
    {
        drainUploads(false);
        while (inFlightUploads.size() >= maxConcurrentUploads) {
            CompletableFuture<?>[] futures = inFlightUploads.stream()
                    .map(InFlightUpload::future)
                    .toArray(CompletableFuture[]::new);
            try {
                CompletableFuture.anyOf(futures).get();
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException();
            }
            catch (ExecutionException | CancellationException _) {
                // Handled uniformly when draining completed uploads below
            }
            drainUploads(false);
        }
    }

    private void drainUploads(boolean waitForAll)
            throws IOException
    {
        IOException failure = null;
        boolean failureIsCancellation = false;
        boolean interrupted = false;
        Iterator<InFlightUpload> iterator = inFlightUploads.iterator();
        while (iterator.hasNext()) {
            InFlightUpload upload = iterator.next();
            if (!waitForAll && !upload.future().isDone()) {
                continue;
            }
            iterator.remove();
            try {
                if (interrupted) {
                    cancelOrAwait(upload);
                    continue;
                }
                if (failure != null && upload.claimForCancel()) {
                    continue;
                }
                try {
                    completedParts.add(upload.future().get());
                }
                catch (InterruptedException e) {
                    interrupted = true;
                    abortRequested.set(true);
                    failure = combineFailure(failure, new InterruptedIOException());
                    failureIsCancellation = false;
                    cancelOrAwait(upload);
                }
                catch (ExecutionException e) {
                    abortRequested.set(true);
                    if (e.getCause() instanceof CancellationException) {
                        if (failure == null) {
                            failure = new IOException("Streaming upload cancelled: " + location, e);
                            failureIsCancellation = true;
                        }
                    }
                    else {
                        IOException uploadFailure = e.getCause() instanceof SdkException sdkException
                                ? handleS3Exception(sdkException, "Streaming upload failed: " + location)
                                : new IOException("Streaming upload failed: " + location, e.getCause());
                        if (failureIsCancellation) {
                            failure = uploadFailure;
                            failureIsCancellation = false;
                        }
                        else {
                            failure = combineFailure(failure, uploadFailure);
                        }
                    }
                }
                catch (CancellationException e) {
                    abortRequested.set(true);
                    if (failure == null) {
                        failure = new IOException("Streaming upload cancelled: " + location, e);
                        failureIsCancellation = true;
                    }
                }
            }
            finally {
                inFlightBytes -= upload.allocatedBytes();
                updateMemory();
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        if (failure != null) {
            throw failure;
        }
    }

    private void cancelInFlightUploads()
    {
        abortRequested.set(true);
        for (InFlightUpload upload : inFlightUploads) {
            cancelOrAwait(upload);
        }
        inFlightUploads.clear();
        inFlightBytes = 0;
    }

    private static void cancelOrAwait(InFlightUpload upload)
    {
        if (!upload.claimForCancel()) {
            awaitIgnoringFailure(upload.future());
        }
    }

    private static void awaitIgnoringFailure(CompletableFuture<?> future)
    {
        try {
            getUninterruptibly(future);
        }
        catch (ExecutionException | CancellationException _) {
            // Failure is discarded during abort or after an interrupt
        }
    }

    private String getOrCreateUploadId()
    {
        String id = uploadId;
        if (id != null) {
            return id;
        }
        synchronized (uploadIdLock) {
            id = uploadId;
            if (id != null) {
                return id;
            }
            if (createMultipartFailure != null) {
                throwIfUnchecked(createMultipartFailure);
                throw new RuntimeException(createMultipartFailure);
            }
            if (abortRequested.get()) {
                throw new CancellationException("Upload aborted");
            }
            try {
                id = createMultipartUpload();
                uploadId = id;
                return id;
            }
            catch (Throwable t) {
                createMultipartFailure = t;
                throw t;
            }
        }
    }

    private String createMultipartUpload()
    {
        CreateMultipartUploadRequest request = CreateMultipartUploadRequest.builder()
                .overrideConfiguration(context::applyCredentialProviderOverride)
                .acl(cannedAcl)
                .requestPayer(requestPayer)
                .bucket(location.bucket())
                .key(location.key())
                .storageClass(storageClass)
                .checksumAlgorithm(checksumAlgorithm)
                .applyMutation(builder ->
                        key.ifPresentOrElse(
                                encryption -> builder.sseCustomerKey(encoded(encryption))
                                        .sseCustomerAlgorithm(encryption.algorithm())
                                        .sseCustomerKeyMD5(md5Checksum(encryption)),
                                () -> setEncryptionSettings(builder, context.s3SseContext())))
                .build();

        return client.createMultipartUpload(request).uploadId();
    }

    private CompletedPart uploadPart(String uploadId, int partNumber, DataStreamProvider dataStreamProvider)
    {
        UploadPartRequest request = UploadPartRequest.builder()
                .overrideConfiguration(context::applyCredentialProviderOverride)
                .requestPayer(requestPayer)
                .bucket(location.bucket())
                .key(location.key())
                .contentLength((long) dataStreamProvider.size())
                .uploadId(uploadId)
                .partNumber(partNumber)
                .checksumAlgorithm(checksumAlgorithm)
                .applyMutation(builder ->
                        key.ifPresentOrElse(
                                encryption -> builder.sseCustomerKey(encoded(encryption))
                                        .sseCustomerAlgorithm(encryption.algorithm())
                                        .sseCustomerKeyMD5(md5Checksum(encryption)),
                                () -> setEncryptionSettings(builder, context.s3SseContext())))
                .build();

        UploadPartResponse response = client.uploadPart(request, RequestBody.fromContentProvider(dataStreamProvider::takeInputStream, dataStreamProvider.size(), MIMETYPE_OCTET_STREAM));

        CompletedPart.Builder partBuilder = CompletedPart.builder()
                .partNumber(partNumber)
                .eTag(response.eTag());
        // completing an upload created with a checksum algorithm requires the checksum of each part
        switch (context.checksumAlgorithm()) {
            case DEFAULT -> {}
            case CRC32 -> partBuilder.checksumCRC32(response.checksumCRC32());
            case CRC32C -> partBuilder.checksumCRC32C(response.checksumCRC32C());
            case SHA1 -> partBuilder.checksumSHA1(response.checksumSHA1());
            case SHA256 -> partBuilder.checksumSHA256(response.checksumSHA256());
        }
        return partBuilder.build();
    }

    private void finishUpload(String uploadId)
    {
        completedParts.sort(Comparator.comparingInt(CompletedPart::partNumber));
        verify(completedParts.size() == currentPartNumber, "Expected %s completed parts, got %s", currentPartNumber, completedParts.size());

        CompleteMultipartUploadRequest request = CompleteMultipartUploadRequest.builder()
                .overrideConfiguration(context::applyCredentialProviderOverride)
                .requestPayer(requestPayer)
                .bucket(location.bucket())
                .key(location.key())
                .uploadId(uploadId)
                .multipartUpload(x -> x.parts(completedParts))
                .applyMutation(builder -> key.ifPresentOrElse(
                        encryption -> builder.sseCustomerKey(encoded(encryption))
                                .sseCustomerAlgorithm(encryption.algorithm())
                                .sseCustomerKeyMD5(md5Checksum(encryption)),
                        () -> setEncryptionSettings(builder, context.s3SseContext())))
                .build();

        client.completeMultipartUpload(request);
    }

    private void abortUpload()
    {
        if (multipartUploadAbortCompleted) {
            return;
        }
        String id = uploadId;
        if (id == null) {
            return;
        }
        try {
            client.abortMultipartUpload(AbortMultipartUploadRequest.builder()
                    .overrideConfiguration(context::applyCredentialProviderOverride)
                    .requestPayer(requestPayer)
                    .bucket(location.bucket())
                    .key(location.key())
                    .uploadId(id)
                    .build());
        }
        catch (S3Exception e) {
            if (e.awsErrorDetails() == null || !"NoSuchUpload".equals(e.awsErrorDetails().errorCode())) {
                throw e;
            }
        }
        multipartUploadAbortCompleted = true;
    }

    private void abortInFlightAndUploadSuppressed(Throwable throwable)
    {
        cancelInFlightUploads();
        closeAllSuppress(throwable, this::abortUpload);
    }

    private void updateMemory()
    {
        memoryContext.setBytes((buffer == null ? 0 : buffer.allocated()) + inFlightBytes);
    }

    private static IOException combineFailure(@Nullable IOException existing, IOException next)
    {
        if (existing == null) {
            return next;
        }
        if (!TrinoFileSystem.isUnrecoverableException(existing) && TrinoFileSystem.isUnrecoverableException(next)) {
            next.addSuppressed(existing);
            return next;
        }
        existing.addSuppressed(next);
        return existing;
    }

    static void putObject(
            S3Client client,
            S3Context context,
            S3Location location,
            Optional<EncryptionKey> key,
            boolean exclusiveCreate,
            DataStreamProvider dataStreamProvider)
            throws IOException
    {
        PutObjectRequest request = PutObjectRequest.builder()
                .overrideConfiguration(context::applyCredentialProviderOverride)
                .acl(getCannedAcl(context.cannedAcl()))
                .requestPayer(context.requestPayer())
                .bucket(location.bucket())
                .key(location.key())
                .storageClass(toStorageClass(context.storageClass()))
                .checksumAlgorithm(toChecksumAlgorithm(context.checksumAlgorithm()))
                .contentLength((long) dataStreamProvider.size())
                .applyMutation(builder -> {
                    if (exclusiveCreate) {
                        builder.ifNoneMatch("*");
                    }
                    key.ifPresent(encryption -> {
                        builder.sseCustomerKey(encoded(encryption));
                        builder.sseCustomerAlgorithm(encryption.algorithm());
                        builder.sseCustomerKeyMD5(md5Checksum(encryption));
                    });
                    setEncryptionSettings(builder, context.s3SseContext());
                })
                .build();

        try {
            client.putObject(request, RequestBody.fromContentProvider(dataStreamProvider::takeInputStream, dataStreamProvider.size(), MIMETYPE_OCTET_STREAM));
        }
        catch (SdkException putObjectException) {
            // When `location` already exists, the operation will fail with `412 Precondition Failed`
            // This is possible when
            // - object already existed
            // - object was created by us in a request, but then client side retry logic retried the request
            boolean objectAlreadyExists = putObjectException instanceof S3Exception s3Exception &&
                    s3Exception.statusCode() == HTTP_PRECON_FAILED;
            if (objectAlreadyExists) {
                if (exclusiveCreate && requireNonNullElse(putObjectException.numAttempts(), 0) > 1) {
                    // The object might have been created by a previous attempt of AWS SDK's implicit retries
                    // Signal the uncertainty to the caller.
                    throw new FileMayHaveAlreadyExistedException("Put failed for bucket [%s] key [%s] but provenance could not be verified".formatted(location.bucket(), location.key()), putObjectException);
                }
                throw new FileAlreadyExistsException(location.toString());
            }
            throw handleS3Exception(putObjectException, "Put failed for bucket [%s] key [%s]".formatted(location.bucket(), location.key()));
        }
    }

    private static final class InFlightUpload
    {
        private final CompletableFuture<CompletedPart> future = new CompletableFuture<>();
        private final AtomicReference<LinkedBuffer> pendingBuffer;
        private final int allocatedBytes;

        private InFlightUpload(LinkedBuffer buffer)
        {
            this.pendingBuffer = new AtomicReference<>(requireNonNull(buffer, "buffer is null"));
            this.allocatedBytes = buffer.allocated();
        }

        @Nullable
        LinkedBuffer claimForUpload()
        {
            return pendingBuffer.getAndSet(null);
        }

        boolean claimForCancel()
        {
            if (pendingBuffer.getAndSet(null) == null) {
                return false;
            }
            future.cancel(false);
            return true;
        }

        CompletableFuture<CompletedPart> future()
        {
            return future;
        }

        int allocatedBytes()
        {
            return allocatedBytes;
        }
    }

    record ByteArrayStreamProvider(byte[] data)
            implements DataStreamProvider
    {
        @Override
        public List<ByteBuffer> takeByteBuffers()
        {
            return ImmutableList.of(ByteBuffer.wrap(data));
        }

        @Override
        public int allocated()
        {
            return data.length;
        }

        @Override
        public int size()
        {
            return data.length;
        }
    }
}
