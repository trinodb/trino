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
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.model.CommitMultipartUploadDetails;
import com.oracle.bmc.objectstorage.model.CommitMultipartUploadPartDetails;
import com.oracle.bmc.objectstorage.model.CreateMultipartUploadDetails;
import com.oracle.bmc.objectstorage.requests.AbortMultipartUploadRequest;
import com.oracle.bmc.objectstorage.requests.CommitMultipartUploadRequest;
import com.oracle.bmc.objectstorage.requests.CreateMultipartUploadRequest;
import com.oracle.bmc.objectstorage.requests.PutObjectRequest;
import com.oracle.bmc.objectstorage.requests.UploadPartRequest;
import com.oracle.bmc.objectstorage.responses.UploadPartResponse;
import io.airlift.units.DataSize;
import io.trino.filesystem.DataStreamProvider;
import io.trino.filesystem.LinkedBuffer;
import io.trino.filesystem.TrinoOutputStream;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import jakarta.annotation.Nullable;

import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.nio.file.FileAlreadyExistsException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;

import static com.oracle.bmc.retrier.RetryConfiguration.NO_RETRY_CONFIGURATION;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.filesystem.oci.OciExceptions.handleOciException;
import static io.trino.filesystem.oci.OciExceptions.isPreconditionFailed;
import static java.lang.Math.toIntExact;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.supplyAsync;

final class OciOutputStream
        extends TrinoOutputStream
{
    private static final int INITIAL_BUFFER_SIZE = toIntExact(DataSize.of(1, MEGABYTE).toBytes());
    private static final int MAXIMUM_BUFFER_SIZE = toIntExact(DataSize.of(8, MEGABYTE).toBytes());

    private final List<CommitMultipartUploadPartDetails> parts = new ArrayList<>();
    private final LocalMemoryContext memoryContext;
    private final Executor uploadExecutor;
    private final ObjectStorage client;
    private final OciLocation location;
    private final String namespace;
    private final int partSize;
    @Nullable // is null on last upload request
    private LinkedBuffer buffer;
    private int inFlightBytes;

    private int currentPartNumber;

    private boolean closed;
    private boolean failed;
    private boolean multipartUploadStarted;
    private Future<CommitMultipartUploadPartDetails> inProgressUploadFuture;

    // Mutated by background thread which does the multipart upload.
    // Read by both main thread and background thread.
    // Visibility is ensured by calling get() on inProgressUploadFuture.
    private Optional<String> uploadId = Optional.empty();

    public OciOutputStream(AggregatedMemoryContext memoryContext, Executor uploadExecutor, ObjectStorage client, OciLocation location, String namespace, int partSize)
    {
        this.memoryContext = memoryContext.newLocalMemoryContext(OciOutputStream.class.getSimpleName());
        this.uploadExecutor = requireNonNull(uploadExecutor, "uploadExecutor is null");
        this.client = requireNonNull(client, "client is null");
        this.location = requireNonNull(location, "location is null");
        this.namespace = requireNonNull(namespace, "namespace is null");
        this.partSize = partSize;
        this.buffer = new LinkedBuffer(INITIAL_BUFFER_SIZE, MAXIMUM_BUFFER_SIZE);
        updateMemory();
    }

    @Override
    public void write(int b)
            throws IOException
    {
        ensureOpen();
        buffer.write(b);
        updateMemory();
        flushBuffer(false);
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
            buffer.write(bytes, offset, capacity);
            updateMemory();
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
        flushBuffer(false);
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
            try {
                abortUpload();
                return;
            }
            catch (BmcException e) {
                throw handleOciException(e, "Failed to abort multipart upload: " + location);
            }
        }

        try {
            flushBuffer(true);
            waitForPreviousUploadFinish();
        }
        catch (IOException | RuntimeException e) {
            abortUploadSuppressed(e);
            throw e;
        }
        finally {
            memoryContext.close();
        }

        try {
            uploadId.ifPresent(this::finishUpload);
        }
        catch (BmcException e) {
            abortUploadSuppressed(e);
            throw handleOciException(e, "Failed to commit multipart upload: " + location);
        }
        catch (RuntimeException e) {
            abortUploadSuppressed(e);
            throw e;
        }
        finally {
            buffer = null;
            memoryContext.close();
        }
    }

    @Override
    public void abort()
            throws IOException
    {
        if (closed) {
            return;
        }
        closed = true;
        buffer = null;

        // parts are not visible until the upload completes, so aborting the upload discards them
        try {
            waitForPreviousUploadFinish();
        }
        catch (IOException e) {
            abortUploadSuppressed(e);
            throw e;
        }
        finally {
            memoryContext.close();
        }

        try {
            abortUpload();
        }
        catch (BmcException e) {
            throw handleOciException(e, "Failed to abort multipart upload: " + location);
        }
    }

    private void ensureOpen()
            throws IOException
    {
        if (closed) {
            throw new IOException("Output stream closed: " + location);
        }
    }

    private void flushBuffer(boolean finished)
            throws IOException
    {
        DataStreamProvider dataStreamProvider = buffer;
        // skip multipart upload if there would only be one part
        if (finished && !multipartUploadStarted) {
            try {
                putObject(client, location, namespace, false, new ResettableInputStream(dataStreamProvider), dataStreamProvider.size());
                buffer = null;
                updateMemory();
                return;
            }
            catch (Throwable e) {
                failed = true;
                throw e;
            }
        }

        if ((buffer.size() >= partSize) || (finished && (buffer.size() > 0))) {
            try {
                waitForPreviousUploadFinish();
            }
            catch (IOException e) {
                failed = true;
                abortUploadSuppressed(e);
                throw e;
            }

            multipartUploadStarted = true;
            inProgressUploadFuture = supplyAsync(() -> uploadPart(dataStreamProvider), uploadExecutor);
            inFlightBytes = buffer.allocated();
            buffer = finished ? null : buffer.startNextPart();
            updateMemory();
        }
    }

    private void waitForPreviousUploadFinish()
            throws IOException
    {
        if (inProgressUploadFuture == null) {
            return;
        }

        try {
            inProgressUploadFuture.get();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException();
        }
        catch (ExecutionException e) {
            throw new IOException("Streaming upload failed", e);
        }
        finally {
            inFlightBytes = 0;
        }
    }

    private CommitMultipartUploadPartDetails uploadPart(DataStreamProvider dataStreamProvider)
    {
        if (uploadId.isEmpty()) {
            CreateMultipartUploadRequest request = CreateMultipartUploadRequest.builder()
                    .namespaceName(namespace)
                    .bucketName(location.bucket())
                    .createMultipartUploadDetails(CreateMultipartUploadDetails.builder()
                            .object(location.key())
                            .build())
                    .build();

            uploadId = Optional.of(client.createMultipartUpload(request).getMultipartUpload().getUploadId());
        }

        currentPartNumber++;
        UploadPartRequest request = UploadPartRequest.builder()
                .namespaceName(namespace)
                .bucketName(location.bucket())
                .objectName(location.key())
                .uploadId(uploadId.get())
                .uploadPartNum(currentPartNumber)
                .contentLength((long) dataStreamProvider.size())
                .uploadPartBody(new ResettableInputStream(dataStreamProvider))
                .build();

        UploadPartResponse response = client.uploadPart(request);

        CommitMultipartUploadPartDetails partDetails = CommitMultipartUploadPartDetails.builder()
                .partNum(currentPartNumber)
                .etag(response.getETag())
                .build();
        parts.add(partDetails);
        return partDetails;
    }

    private void finishUpload(String uploadId)
    {
        CommitMultipartUploadRequest request = CommitMultipartUploadRequest.builder()
                .namespaceName(namespace)
                .bucketName(location.bucket())
                .objectName(location.key())
                .uploadId(uploadId)
                .commitMultipartUploadDetails(CommitMultipartUploadDetails.builder()
                        .partsToCommit(parts)
                        .build())
                .build();

        client.commitMultipartUpload(request);
    }

    private void abortUpload()
    {
        uploadId.map(id -> AbortMultipartUploadRequest.builder()
                        .namespaceName(namespace)
                        .bucketName(location.bucket())
                        .objectName(location.key())
                        .uploadId(id)
                        .build())
                .ifPresent(client::abortMultipartUpload);
    }

    @SuppressWarnings("ObjectEquality")
    private void abortUploadSuppressed(Throwable throwable)
    {
        try {
            abortUpload();
        }
        catch (Throwable t) {
            if (throwable != t) {
                throwable.addSuppressed(t);
            }
        }
    }

    private void updateMemory()
    {
        memoryContext.setBytes((buffer == null ? 0 : buffer.allocated()) + inFlightBytes);
    }

    static void putObject(ObjectStorage client, OciLocation location, String namespace, boolean exclusiveCreate, InputStream body, long contentLength)
            throws IOException
    {
        PutObjectRequest.Builder request = PutObjectRequest.builder()
                .namespaceName(namespace)
                .bucketName(location.bucket())
                .objectName(location.key())
                .contentLength(contentLength)
                .putObjectBody(body);
        if (exclusiveCreate) {
            // a retried request whose first attempt succeeded would fail the precondition, and the response does not tell the two apart
            request.ifNoneMatch("*")
                    .retryConfiguration(NO_RETRY_CONFIGURATION);
        }

        try {
            client.putObject(request.build());
        }
        catch (BmcException e) {
            if (isPreconditionFailed(e)) {
                throw new FileAlreadyExistsException(location.toString());
            }
            throw handleOciException(e, "Put failed for file: " + location);
        }
    }

    // the SDK copies a request body that cannot be reset into memory, so that it can retry the request
    private static final class ResettableInputStream
            extends InputStream
    {
        private final DataStreamProvider dataStreamProvider;
        private InputStream delegate;
        private long position;
        private long markPosition;

        ResettableInputStream(DataStreamProvider dataStreamProvider)
        {
            this.dataStreamProvider = requireNonNull(dataStreamProvider, "dataStreamProvider is null");
            this.delegate = dataStreamProvider.takeInputStream();
        }

        @Override
        public int read()
                throws IOException
        {
            int value = delegate.read();
            if (value >= 0) {
                position++;
            }
            return value;
        }

        @Override
        public int read(byte[] bytes, int offset, int length)
                throws IOException
        {
            int n = delegate.read(bytes, offset, length);
            if (n > 0) {
                position += n;
            }
            return n;
        }

        @Override
        public boolean markSupported()
        {
            return true;
        }

        @Override
        public synchronized void mark(int readLimit)
        {
            markPosition = position;
        }

        @Override
        public synchronized void reset()
                throws IOException
        {
            delegate = dataStreamProvider.takeInputStream();
            delegate.skipNBytes(markPosition);
            position = markPosition;
        }
    }
}
