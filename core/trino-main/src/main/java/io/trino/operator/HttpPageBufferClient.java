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
package io.trino.operator;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.common.net.MediaType;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.HttpClient.HttpResponseFuture;
import io.airlift.http.client.HttpStatus;
import io.airlift.http.client.HttpUriBuilder;
import io.airlift.http.client.Request;
import io.airlift.http.client.Response;
import io.airlift.http.client.ResponseHandler;
import io.airlift.http.client.ResponseMetadata;
import io.airlift.http.client.ResponseTooLargeException;
import io.airlift.http.client.StatusResponseHandler.StatusResponse;
import io.airlift.http.client.StreamingResponseHandler;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.FeaturesConfig.DataIntegrityVerification;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.PagesSerdeUtil;
import io.trino.execution.buffer.SerializedPagesDecoder;
import io.trino.server.remotetask.Backoff;
import io.trino.server.remotetask.NodeInstanceMismatchException;
import io.trino.server.remotetask.RetryableResponseException;
import io.trino.spi.TrinoException;
import io.trino.spi.TrinoTransportException;
import jakarta.annotation.Nullable;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Strings.isNullOrEmpty;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.http.client.HttpStatus.NO_CONTENT;
import static io.airlift.http.client.HttpStatus.OK;
import static io.airlift.http.client.HttpStatus.PRECONDITION_FAILED;
import static io.airlift.http.client.HttpStatus.SERVICE_UNAVAILABLE;
import static io.airlift.http.client.HttpStatus.familyForStatusCode;
import static io.airlift.http.client.Request.Builder.prepareDelete;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.airlift.http.client.ResponseHandlerUtils.propagate;
import static io.airlift.http.client.StatusResponseHandler.createStatusResponseHandler;
import static io.trino.TrinoMediaTypes.TRINO_PAGES_TYPE;
import static io.trino.execution.buffer.PagesSerdeUtil.NO_CHECKSUM;
import static io.trino.execution.buffer.PagesSerdeUtil.calculateChecksum;
import static io.trino.operator.HttpPageBufferClient.PagesResponse.createEmptyPagesResponse;
import static io.trino.operator.HttpPageBufferClient.PagesResponse.createPagesResponse;
import static io.trino.server.InternalHeaders.TRINO_BUFFER_COMPLETE_HEADER;
import static io.trino.server.InternalHeaders.TRINO_MAX_SIZE_HEADER;
import static io.trino.server.InternalHeaders.TRINO_NODE_INSTANCE_ID_HEADER;
import static io.trino.server.InternalHeaders.TRINO_PAGE_NEXT_TOKEN_HEADER;
import static io.trino.server.InternalHeaders.TRINO_PAGE_TOKEN_HEADER;
import static io.trino.server.InternalHeaders.TRINO_TASK_FAILED_HEADER;
import static io.trino.server.InternalHeaders.TRINO_TASK_INSTANCE_ID_HEADER;
import static io.trino.spi.HostAddress.fromUri;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.REMOTE_BUFFER_CLOSE_FAILED;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_FAILED;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_MISMATCH;
import static io.trino.util.Failures.REMOTE_TASK_MISMATCH_ERROR;
import static io.trino.util.Failures.WORKER_NODE_ERROR;
import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

@ThreadSafe
public final class HttpPageBufferClient
        implements Closeable
{
    private static final Logger log = Logger.get(HttpPageBufferClient.class);

    /**
     * For each request, the addPage method will be called zero or more times,
     * followed by either requestComplete or clientFinished (if buffer complete).  If the client is
     * closed, requestComplete or bufferFinished may never be called.
     * <p>
     * <b>NOTE:</b> Implementations of this interface are not allowed to perform
     * blocking operations.
     */
    public interface ClientCallback
    {
        boolean addPages(HttpPageBufferClient client, List<Slice> pages);

        void requestComplete(HttpPageBufferClient client);

        void clientFinished(HttpPageBufferClient client);

        void clientFailed(HttpPageBufferClient client, Throwable cause);
    }

    private final String selfAddress;
    private final HttpClient httpClient;
    private final DataIntegrityVerification dataIntegrityVerification;
    private final DataSize maxResponseSize;
    private final DataSize maxResponseContentLength;
    private final boolean acknowledgePages;
    private final TaskId remoteTaskId;
    private final URI location;
    private final ClientCallback clientCallback;
    private final ScheduledExecutorService scheduledExecutor;
    private final Backoff backoff;

    @GuardedBy("this")
    private boolean closed;
    @GuardedBy("this")
    private HttpResponseFuture<?> future;
    @GuardedBy("this")
    private Instant lastUpdate = Instant.now();
    @GuardedBy("this")
    private long token;
    @GuardedBy("this")
    private boolean scheduled;
    @GuardedBy("this")
    private boolean completed;
    @GuardedBy("this")
    private String nodeInstanceId;
    @GuardedBy("this")
    private String taskInstanceId;
    private volatile long lastRequestStartNanos;
    private volatile long lastRequestDurationMillis;
    // it is synchronized on `this` for update
    private volatile long averageRequestSizeInBytes;

    private final AtomicLong rowsReceived = new AtomicLong();
    private final AtomicInteger pagesReceived = new AtomicInteger();

    private final AtomicLong rowsRejected = new AtomicLong();
    private final AtomicInteger pagesRejected = new AtomicInteger();

    private final AtomicInteger requestsScheduled = new AtomicInteger();
    private final AtomicInteger requestsCompleted = new AtomicInteger();
    private final AtomicInteger requestsSucceeded = new AtomicInteger();
    private final AtomicInteger requestsFailed = new AtomicInteger();

    private final Executor pageBufferClientCallbackExecutor;
    private final Ticker ticker;

    public HttpPageBufferClient(
            String selfAddress,
            HttpClient httpClient,
            DataIntegrityVerification dataIntegrityVerification,
            DataSize maxResponseSize,
            DataSize maxResponseContentLength,
            Duration maxErrorDuration,
            boolean acknowledgePages,
            TaskId remoteTaskId,
            URI location,
            String nodeInstanceId,
            ClientCallback clientCallback,
            ScheduledExecutorService scheduledExecutor,
            Executor pageBufferClientCallbackExecutor)
    {
        this(selfAddress,
                httpClient,
                dataIntegrityVerification,
                maxResponseSize,
                maxResponseContentLength,
                maxErrorDuration,
                acknowledgePages,
                remoteTaskId,
                location,
                nodeInstanceId,
                clientCallback,
                scheduledExecutor,
                Ticker.systemTicker(),
                pageBufferClientCallbackExecutor);
    }

    public HttpPageBufferClient(
            String selfAddress,
            HttpClient httpClient,
            DataIntegrityVerification dataIntegrityVerification,
            DataSize maxResponseSize,
            DataSize maxResponseContentLength,
            Duration maxErrorDuration,
            boolean acknowledgePages,
            TaskId remoteTaskId,
            URI location,
            String nodeInstanceId,
            ClientCallback clientCallback,
            ScheduledExecutorService scheduledExecutor,
            Ticker ticker,
            Executor pageBufferClientCallbackExecutor)
    {
        this.selfAddress = requireNonNull(selfAddress, "selfAddress is null");
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        this.dataIntegrityVerification = requireNonNull(dataIntegrityVerification, "dataIntegrityVerification is null");
        this.maxResponseSize = requireNonNull(maxResponseSize, "maxResponseSize is null");
        this.maxResponseContentLength = requireNonNull(maxResponseContentLength, "maxResponseContentLength is null");
        this.acknowledgePages = acknowledgePages;
        this.remoteTaskId = requireNonNull(remoteTaskId, "remoteTaskId is null");
        this.location = requireNonNull(location, "location is null");
        this.nodeInstanceId = requireNonNull(nodeInstanceId, "nodeInstanceId is null");
        this.clientCallback = requireNonNull(clientCallback, "clientCallback is null");
        this.scheduledExecutor = requireNonNull(scheduledExecutor, "scheduledExecutor is null");
        this.pageBufferClientCallbackExecutor = requireNonNull(pageBufferClientCallbackExecutor, "pageBufferClientCallbackExecutor is null");
        requireNonNull(maxErrorDuration, "maxErrorDuration is null");
        requireNonNull(ticker, "ticker is null");
        this.backoff = new Backoff(maxErrorDuration, ticker);
        this.ticker = ticker;
    }

    public synchronized PageBufferClientStatus getStatus()
    {
        String state;
        if (closed) {
            state = "closed";
        }
        else if (future != null) {
            state = "running";
        }
        else if (scheduled) {
            state = "scheduled";
        }
        else if (completed) {
            state = "completed";
        }
        else {
            state = "queued";
        }
        String httpRequestState = "not scheduled";
        if (future != null) {
            httpRequestState = future.getState();
        }

        long rejectedRows = rowsRejected.get();
        int rejectedPages = pagesRejected.get();

        return new PageBufferClientStatus(
                location,
                state,
                lastUpdate,
                rowsReceived.get(),
                pagesReceived.get(),
                rejectedRows == 0 ? OptionalLong.empty() : OptionalLong.of(rejectedRows),
                rejectedPages == 0 ? OptionalInt.empty() : OptionalInt.of(rejectedPages),
                requestsScheduled.get(),
                requestsCompleted.get(),
                requestsFailed.get(),
                requestsSucceeded.get(),
                httpRequestState);
    }

    public TaskId getRemoteTaskId()
    {
        return remoteTaskId;
    }

    public long getAverageRequestSizeInBytes()
    {
        return averageRequestSizeInBytes;
    }

    public synchronized boolean isRunning()
    {
        return future != null;
    }

    @Override
    public void close()
    {
        Future<?> future;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;

            future = this.future;

            this.future = null;

            lastUpdate = Instant.now();
        }

        if (future != null && !future.isDone()) {
            future.cancel(true);
        }

        // destroy task results on the remote node; response is ignored
        destroyTaskResults();
    }

    public synchronized void scheduleRequest()
    {
        if (closed || (future != null) || scheduled) {
            return;
        }
        scheduled = true;

        // start before scheduling to include error delay
        backoff.startRequest();

        long delayNanos = backoff.getBackoffDelayNanos();
        scheduledExecutor.schedule(() -> {
            try {
                initiateRequest();
            }
            catch (Throwable t) {
                assertNotHoldsLock(HttpPageBufferClient.this);
                // should not happen, but be safe and fail the operator
                clientCallback.clientFailed(HttpPageBufferClient.this, t);
            }
        }, delayNanos, NANOSECONDS);

        lastUpdate = Instant.now();
        requestsScheduled.incrementAndGet();
    }

    public long getLastRequestDurationMillis()
    {
        return lastRequestDurationMillis;
    }

    private synchronized void initiateRequest()
    {
        scheduled = false;
        if (closed || (future != null)) {
            return;
        }

        if (completed) {
            destroyTaskResults();
        }
        else {
            sendGetResults();
        }

        lastUpdate = Instant.now();
    }

    private synchronized void sendGetResults()
    {
        URI uri = HttpUriBuilder.uriBuilderFrom(location).appendPath(String.valueOf(token)).build();
        String requestNodeInstanceId = nodeInstanceId;
        lastRequestStartNanos = ticker.read();
        HttpResponseFuture<PagesResponse> resultFuture = httpClient.executeAsync(
                prepareGet()
                        .setHeader(TRINO_MAX_SIZE_HEADER, maxResponseSize.toString())
                        .setHeader(TRINO_NODE_INSTANCE_ID_HEADER, requestNodeInstanceId)
                        .setUri(uri).build(),
                new PageResponseHandler(dataIntegrityVerification != DataIntegrityVerification.NONE, maxResponseContentLength));

        future = resultFuture;
        Futures.addCallback(resultFuture, new FutureCallback<>()
        {
            @Override
            public void onSuccess(PagesResponse result)
            {
                assertNotHoldsLock(HttpPageBufferClient.this);
                lastRequestDurationMillis = (ticker.read() - lastRequestStartNanos) / 1_000_000;
                backoff.success();

                List<Slice> pages;
                boolean pagesAccepted;
                boolean shouldAcknowledge = false;
                try {
                    if (result.isTaskFailed()) {
                        throw new TrinoException(REMOTE_TASK_FAILED, format("Remote task failed: %s", remoteTaskId));
                    }

                    synchronized (HttpPageBufferClient.this) {
                        if (taskInstanceId == null) {
                            taskInstanceId = result.getTaskInstanceId();
                        }

                        if (!isNullOrEmpty(taskInstanceId) && !result.getTaskInstanceId().equals(taskInstanceId)) {
                            throw new TrinoException(REMOTE_TASK_MISMATCH, format(
                                    "%s (%s). Expected taskInstanceId: %s, received taskInstanceId: %s",
                                    REMOTE_TASK_MISMATCH_ERROR,
                                    fromUri(uri),
                                    taskInstanceId,
                                    result.getTaskInstanceId()));
                        }

                        if (result.getToken() == token) {
                            pages = result.getPages();
                            token = result.getNextToken();
                            shouldAcknowledge = pages.size() > 0;
                        }
                        else {
                            pages = ImmutableList.of();
                        }
                    }

                    // add pages:
                    // addPages must be called regardless of whether pages is an empty list because
                    // clientCallback can keep stats of requests and responses. For example, it may
                    // keep track of how often a client returns empty response and adjust request
                    // frequency or buffer size.
                    pagesAccepted = clientCallback.addPages(HttpPageBufferClient.this, pages);
                }
                catch (TrinoException e) {
                    handleFailure(e, resultFuture);
                    return;
                }

                // update client stats
                if (!pages.isEmpty()) {
                    int pageCount = pages.size();
                    long rowCount = pages.stream().mapToLong(PagesSerdeUtil::getSerializedPagePositionCount).sum();
                    if (pagesAccepted) {
                        pagesReceived.addAndGet(pageCount);
                        rowsReceived.addAndGet(rowCount);
                    }
                    else {
                        pagesRejected.addAndGet(pageCount);
                        rowsRejected.addAndGet(rowCount);
                    }
                }
                requestsCompleted.incrementAndGet();
                long responseSize = pages.stream().mapToLong(Slice::length).sum();
                requestSucceeded(responseSize);

                long scheduledBeforeRelease;
                synchronized (HttpPageBufferClient.this) {
                    // client is complete, acknowledge it by sending it a delete in the next request
                    if (result.isClientComplete()) {
                        completed = true;
                    }
                    if (future == resultFuture) {
                        future = null;
                    }
                    scheduledBeforeRelease = requestsScheduled.get();
                    lastUpdate = Instant.now();
                }
                clientCallback.requestComplete(HttpPageBufferClient.this);

                if (shouldAcknowledge && acknowledgePages) {
                    boolean sendAcknowledge;
                    synchronized (HttpPageBufferClient.this) {
                        // Only send an explicit acknowledge if no follow-up request (next GET or DELETE)
                        // was scheduled once this request completed and the client has not been closed.
                        // When a follow-up request is already scheduled, it will acknowledge the same token
                        // on the server without needing an extra HTTP request.
                        sendAcknowledge = !closed && requestsScheduled.get() == scheduledBeforeRelease;
                    }
                    if (sendAcknowledge) {
                        sendAcknowledge(result.getNextToken(), requestNodeInstanceId);
                    }
                }
            }

            @Override
            public void onFailure(Throwable t)
            {
                log.debug("Request to %s failed %s", uri, t);
                assertNotHoldsLock(HttpPageBufferClient.this);

                lastRequestDurationMillis = (ticker.read() - lastRequestStartNanos) / 1_000_000;

                if (t instanceof ChecksumVerificationException) {
                    switch (dataIntegrityVerification) {
                        case NONE -> {
                            // In case of NONE, failure is possible in case of inconsistent cluster configuration, so we should not retry.
                        }
                        case ABORT -> {
                            // TrinoException will not be retried
                            t = new TrinoException(GENERIC_INTERNAL_ERROR, format("Checksum verification failure on %s when reading from %s: %s", selfAddress, uri, t.getMessage()), t);
                        }
                        case RETRY -> log.warn("Checksum verification failure on %s when reading from %s, may be retried: %s", selfAddress, uri, t.getMessage());
                        default -> throw new AssertionError("Unsupported option: " + dataIntegrityVerification);
                    }
                }

                if (t instanceof NodeInstanceMismatchException mismatch && canRedirectToRestartedNode(mismatch)) {
                    // the current instance of the remote node is up, so retry right away
                    backoff.success();
                    handleFailure(new RetryableResponseException(PRECONDITION_FAILED, uri), resultFuture);
                    return;
                }

                t = rewriteException(t);
                if (!(t instanceof TrinoException) && backoff.failure()) {
                    String message = format(
                            "%s (%s - %s failures, failure duration %s, total failed request time %s)",
                            WORKER_NODE_ERROR,
                            uri,
                            backoff.getFailureCount(),
                            backoff.getFailureDuration().convertTo(SECONDS),
                            backoff.getFailureRequestTimeTotal().convertTo(SECONDS));
                    t = new PageTransportTimeoutException(fromUri(uri), message, t);
                }
                handleFailure(t, resultFuture);
            }
        }, pageBufferClientCallbackExecutor);
    }

    private void sendAcknowledge(long nextToken, String requestNodeInstanceId)
    {
        // Acknowledge token without handling the response.
        // The next request will also make sure the token is acknowledged.
        // This is to fast release the pages on the buffer side when no immediate
        // follow-up request is scheduled.
        URI uri = HttpUriBuilder.uriBuilderFrom(location).appendPath(String.valueOf(nextToken)).appendPath("acknowledge").build();
        httpClient.executeAsync(prepareGet().setHeader(TRINO_NODE_INSTANCE_ID_HEADER, requestNodeInstanceId).setUri(uri).build(), new ResponseHandler<Void, RuntimeException>()
        {
            @Override
            public Void handleException(Request request, Exception exception)
            {
                log.debug(exception, "Acknowledge request failed: %s", uri);
                return null;
            }

            @Override
            public Void handle(Request request, Response response)
            {
                if (familyForStatusCode(response.getStatusCode()) != HttpStatus.Family.SUCCESSFUL) {
                    log.debug("Unexpected acknowledge response code: %s", response.getStatusCode());
                }
                return null;
            }
        });
    }

    @VisibleForTesting
    synchronized void requestSucceeded(long responseSize)
    {
        int successfulRequests = requestsSucceeded.incrementAndGet();
        // AVG_n = AVG_(n-1) * (n-1)/n + VALUE_n / n
        averageRequestSizeInBytes = (long) ((1.0 * averageRequestSizeInBytes * (successfulRequests - 1)) + responseSize) / successfulRequests;
    }

    private synchronized void destroyTaskResults()
    {
        HttpResponseFuture<StatusResponse> resultFuture = httpClient.executeAsync(prepareDelete().setHeader(TRINO_NODE_INSTANCE_ID_HEADER, nodeInstanceId).setUri(location).build(), createStatusResponseHandler());
        future = resultFuture;
        Futures.addCallback(resultFuture, new FutureCallback<>()
        {
            @Override
            public void onSuccess(@Nullable StatusResponse result)
            {
                assertNotHoldsLock(HttpPageBufferClient.this);

                if (result != null && result.getStatusCode() == SERVICE_UNAVAILABLE.code()) {
                    onFailure(new RetryableResponseException(SERVICE_UNAVAILABLE, location));
                    return;
                }

                // When the remote node has been restarted, the buffer is gone and there is nothing to close
                if (result != null && result.getStatusCode() != NO_CONTENT.code() && result.getStatusCode() != PRECONDITION_FAILED.code()) {
                    onFailure(new TrinoTransportException(
                            REMOTE_BUFFER_CLOSE_FAILED,
                            fromUri(location),
                            format("Error closing remote buffer, expected %s got %s", NO_CONTENT.code(), result.getStatusCode())));
                    return;
                }

                backoff.success();
                synchronized (HttpPageBufferClient.this) {
                    closed = true;
                    if (future == resultFuture) {
                        future = null;
                    }
                    lastUpdate = Instant.now();
                }
                requestsCompleted.incrementAndGet();
                clientCallback.clientFinished(HttpPageBufferClient.this);
            }

            @Override
            public void onFailure(Throwable t)
            {
                assertNotHoldsLock(HttpPageBufferClient.this);

                // Cancellations are caused by close() cancelling an in-flight request before sending
                // a new delete request. Other failures are either retried with backoff or propagated
                // through the client callback below, so none of them deserve a log entry here.
                log.debug("Request to delete %s failed %s", location, t);
                if (!(t instanceof TrinoException) && backoff.failure()) {
                    String message = format(
                            "Error closing remote buffer (%s - %s failures, failure duration %s, total failed request time %s)",
                            location,
                            backoff.getFailureCount(),
                            backoff.getFailureDuration().convertTo(SECONDS),
                            backoff.getFailureRequestTimeTotal().convertTo(SECONDS));
                    t = new TrinoTransportException(REMOTE_BUFFER_CLOSE_FAILED, fromUri(location), message, t);
                }
                handleFailure(t, resultFuture);
            }
        }, pageBufferClientCallbackExecutor);
    }

    @SuppressWarnings("checkstyle:IllegalToken")
    private static void assertNotHoldsLock(Object lock)
    {
        // By design, clientCallback must not be called when holding a lock on HttpPageBufferClient.this.
        // This check enforce the requirement and help reason about this invariant locally.
        assert !Thread.holdsLock(lock) : "Cannot execute this method while holding a lock";
    }

    private synchronized boolean canRedirectToRestartedNode(NodeInstanceMismatchException mismatch)
    {
        // Pages already read from the previous instance would be produced again or lost, so only a client which has read nothing is redirected.
        // The coordinator then creates the source task on the current instance, or aborts it there so that this client fails.
        if (token != 0 || mismatch.actualNodeInstanceId().isEmpty()) {
            return false;
        }
        log.debug("Node instance %s is gone before any pages were read from %s. Redirecting to node instance %s", nodeInstanceId, location, mismatch.actualNodeInstanceId().get());
        nodeInstanceId = mismatch.actualNodeInstanceId().get();
        // the task on the current instance is a different one
        taskInstanceId = null;
        return true;
    }

    private void handleFailure(Throwable t, HttpResponseFuture<?> expectedFuture)
    {
        assertNotHoldsLock(HttpPageBufferClient.this);

        requestsFailed.incrementAndGet();
        requestsCompleted.incrementAndGet();

        if (t instanceof TrinoException) {
            clientCallback.clientFailed(HttpPageBufferClient.this, t);
        }

        synchronized (HttpPageBufferClient.this) {
            if (future == expectedFuture) {
                future = null;
            }
            lastUpdate = Instant.now();
        }
        clientCallback.requestComplete(HttpPageBufferClient.this);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }

        HttpPageBufferClient that = (HttpPageBufferClient) o;

        return location.equals(that.location);
    }

    @Override
    public int hashCode()
    {
        return location.hashCode();
    }

    @Override
    public String toString()
    {
        String state;
        synchronized (this) {
            if (closed) {
                state = "CLOSED";
            }
            else if (future != null) {
                state = "RUNNING";
            }
            else {
                state = "QUEUED";
            }
        }
        return toStringHelper(this)
                .add("location", location)
                .addValue(state)
                .toString();
    }

    private static Throwable rewriteException(Throwable t)
    {
        if (Throwables.getCausalChain(t).stream()
                .anyMatch(ResponseTooLargeException.class::isInstance)) {
            PageTooLargeException pageTooLargeException = new PageTooLargeException();
            pageTooLargeException.addSuppressed(t);
            return pageTooLargeException;
        }
        return t;
    }

    public static class PageResponseHandler
            implements StreamingResponseHandler<PagesResponse, RuntimeException>
    {
        private final boolean dataIntegrityVerificationEnabled;
        private final DataSize maxResponseContentLength;

        private PageResponseHandler(boolean dataIntegrityVerificationEnabled, DataSize maxResponseContentLength)
        {
            this.dataIntegrityVerificationEnabled = dataIntegrityVerificationEnabled;
            this.maxResponseContentLength = requireNonNull(maxResponseContentLength, "maxResponseContentLength is null");
        }

        @Override
        public PagesResponse handleException(Request request, Exception exception)
        {
            throw propagate(request, exception);
        }

        @Override
        public BodyConsumer<PagesResponse, RuntimeException> handleHeaders(Request request, ResponseMetadata response)
        {
            URI uri = request.getUri();
            try {
                // no content means no content was created within the wait period, but query is still ok
                // if job is finished, complete is set in the response
                if (response.getStatusCode() == NO_CONTENT.code()) {
                    return new EmptyBodyConsumer(createEmptyPagesResponse(
                            getTaskInstanceId(response, uri),
                            getToken(response, uri),
                            getNextToken(response, uri),
                            getComplete(response, uri),
                            getTaskFailed(response, uri)));
                }

                // the remote node is not ready, e.g. still starting up, so retry with backoff
                // like other transport errors, instead of failing the client
                if (response.getStatusCode() == SERVICE_UNAVAILABLE.code()) {
                    throw new RetryableResponseException(SERVICE_UNAVAILABLE, uri);
                }

                // the request was addressed to a server instance which is no longer there, so the remote task is gone, unless it never ran there
                if (response.getStatusCode() == PRECONDITION_FAILED.code()) {
                    throw new NodeInstanceMismatchException(uri, response.getHeader(TRINO_NODE_INSTANCE_ID_HEADER));
                }

                // otherwise we must have gotten an OK response, everything else is considered fatal
                if (response.getStatusCode() != OK.code()) {
                    return new ErrorBodyConsumer(uri, response.getStatusCode());
                }

                // invalid content type can happen when an error page is returned, but is unlikely given the above 200
                Optional<String> contentType = response.getHeader(CONTENT_TYPE);
                if (contentType.isEmpty()) {
                    throw new PageTransportErrorException(fromUri(uri), format("%s header is not set: %s", CONTENT_TYPE, response));
                }
                if (!mediaTypeMatches(contentType.orElseThrow(), TRINO_PAGES_TYPE)) {
                    throw new PageTransportErrorException(fromUri(uri), format("Expected %s response from server but got %s", TRINO_PAGES_TYPE, contentType.orElseThrow()));
                }

                return new PagesBodyConsumer(
                        getTaskInstanceId(response, uri),
                        getToken(response, uri),
                        getNextToken(response, uri),
                        getComplete(response, uri),
                        getTaskFailed(response, uri));
            }
            catch (PageTransportErrorException e) {
                throw errorFetching(uri, e);
            }
        }

        private static PageTransportErrorException errorFetching(URI uri, PageTransportErrorException exception)
        {
            return new PageTransportErrorException(fromUri(uri), format("Error fetching %s: %s", uri.toASCIIString(), exception.getMessage()), exception);
        }

        private record EmptyBodyConsumer(PagesResponse pagesResponse)
                implements BodyConsumer<PagesResponse, RuntimeException>
        {
            @Override
            public void accept(ByteBuffer content)
            {
                // a no content response has no body
                content.position(content.limit());
            }

            @Override
            public PagesResponse complete()
            {
                return pagesResponse;
            }
        }

        private static class ErrorBodyConsumer
                implements BodyConsumer<PagesResponse, RuntimeException>
        {
            private static final int MAX_REPORTED_BODY_SIZE = 100 * 1024;

            private final URI uri;
            private final int statusCode;
            private final byte[] content = new byte[MAX_REPORTED_BODY_SIZE];
            private int contentSize;

            private ErrorBodyConsumer(URI uri, int statusCode)
            {
                this.uri = requireNonNull(uri, "uri is null");
                this.statusCode = statusCode;
            }

            @Override
            public void accept(ByteBuffer chunk)
            {
                // Only the start of the body is reported
                int count = Math.min(chunk.remaining(), content.length - contentSize);
                chunk.get(content, contentSize, count);
                contentSize += count;
                chunk.position(chunk.limit());
            }

            @Override
            public PagesResponse complete()
            {
                StringBuilder body = new StringBuilder();
                try (BufferedReader reader = new BufferedReader(new InputStreamReader(new ByteArrayInputStream(content, 0, contentSize), UTF_8))) {
                    // Get up to 1000 lines for debugging
                    for (int i = 0; i < 1000; i++) {
                        String line = reader.readLine();
                        // Don't output more than 100KB
                        if (line == null || body.length() + line.length() > MAX_REPORTED_BODY_SIZE) {
                            break;
                        }
                        body.append(line + "\n");
                    }
                }
                catch (RuntimeException | IOException e) {
                    // Ignored. Just return whatever message we were able to decode
                }
                throw errorFetching(uri, new PageTransportErrorException(fromUri(uri), format("Expected response code to be 200, but was %s:%n%s", statusCode, body)));
            }
        }

        private class PagesBodyConsumer
                implements BodyConsumer<PagesResponse, RuntimeException>
        {
            private final String taskInstanceId;
            private final long token;
            private final long nextToken;
            private final boolean complete;
            private final boolean remoteTaskFailed;
            private final SerializedPagesDecoder decoder = new SerializedPagesDecoder(maxResponseContentLength.toBytes());

            private PagesBodyConsumer(String taskInstanceId, long token, long nextToken, boolean complete, boolean remoteTaskFailed)
            {
                this.taskInstanceId = requireNonNull(taskInstanceId, "taskInstanceId is null");
                this.token = token;
                this.nextToken = nextToken;
                this.complete = complete;
                this.remoteTaskFailed = remoteTaskFailed;
            }

            @Override
            public void accept(ByteBuffer content)
            {
                decoder.decode(content);
            }

            @Override
            public PagesResponse complete()
            {
                List<Slice> pages = decoder.finish();
                verifyChecksum(decoder.getChecksum(), pages);
                checkState(pages.size() == decoder.getPagesCount(), "Wrong number of pages, expected %s, but read %s", decoder.getPagesCount(), pages.size());
                return createPagesResponse(taskInstanceId, token, nextToken, pages, complete, remoteTaskFailed);
            }
        }

        private void verifyChecksum(long readChecksum, List<Slice> pages)
        {
            if (dataIntegrityVerificationEnabled) {
                long calculatedChecksum = calculateChecksum(pages);
                if (readChecksum != calculatedChecksum) {
                    throw new ChecksumVerificationException(format("Data corruption, read checksum: 0x%08x, calculated checksum: 0x%08x", readChecksum, calculatedChecksum));
                }
            }
            else {
                if (readChecksum != NO_CHECKSUM) {
                    throw new ChecksumVerificationException(format("Expected checksum to be NO_CHECKSUM (0x%08x) but is 0x%08x", NO_CHECKSUM, readChecksum));
                }
            }
        }

        private static String getTaskInstanceId(ResponseMetadata response, URI uri)
        {
            return response.getHeader(TRINO_TASK_INSTANCE_ID_HEADER)
                    .orElseThrow(() -> new PageTransportErrorException(fromUri(uri), format("Expected %s header", TRINO_TASK_INSTANCE_ID_HEADER)));
        }

        private static long getToken(ResponseMetadata response, URI uri)
        {
            return Long.parseLong(response.getHeader(TRINO_PAGE_TOKEN_HEADER)
                    .orElseThrow(() -> new PageTransportErrorException(fromUri(uri), format("Expected %s header", TRINO_PAGE_TOKEN_HEADER))));
        }

        private static long getNextToken(ResponseMetadata response, URI uri)
        {
            return Long.parseLong(response.getHeader(TRINO_PAGE_NEXT_TOKEN_HEADER)
                    .orElseThrow(() -> new PageTransportErrorException(fromUri(uri), format("Expected %s header", TRINO_PAGE_NEXT_TOKEN_HEADER))));
        }

        private static boolean getComplete(ResponseMetadata response, URI uri)
        {
            return Boolean.parseBoolean(response.getHeader(TRINO_BUFFER_COMPLETE_HEADER)
                    .orElseThrow(() -> new PageTransportErrorException(fromUri(uri), format("Expected %s header", TRINO_BUFFER_COMPLETE_HEADER))));
        }

        private static boolean getTaskFailed(ResponseMetadata response, URI uri)
        {
            return Boolean.parseBoolean(response.getHeader(TRINO_TASK_FAILED_HEADER)
                    .orElseThrow(() -> new PageTransportErrorException(fromUri(uri), format("Expected %s header", TRINO_TASK_FAILED_HEADER))));
        }

        private static boolean mediaTypeMatches(String value, MediaType range)
        {
            try {
                return MediaType.parse(value).is(range);
            }
            catch (IllegalArgumentException | IllegalStateException e) {
                return false;
            }
        }
    }

    public static class PagesResponse
    {
        public static PagesResponse createPagesResponse(String taskInstanceId, long token, long nextToken, Iterable<Slice> pages, boolean complete, boolean taskFailed)
        {
            return new PagesResponse(taskInstanceId, token, nextToken, pages, complete, taskFailed);
        }

        public static PagesResponse createEmptyPagesResponse(String taskInstanceId, long token, long nextToken, boolean complete, boolean taskFailed)
        {
            return new PagesResponse(taskInstanceId, token, nextToken, ImmutableList.of(), complete, taskFailed);
        }

        private final String taskInstanceId;
        private final long token;
        private final long nextToken;
        private final List<Slice> pages;
        private final boolean clientComplete;
        private final boolean taskFailed;

        private PagesResponse(String taskInstanceId, long token, long nextToken, Iterable<Slice> pages, boolean clientComplete, boolean taskFailed)
        {
            this.taskInstanceId = taskInstanceId;
            this.token = token;
            this.nextToken = nextToken;
            this.pages = ImmutableList.copyOf(pages);
            this.clientComplete = clientComplete;
            this.taskFailed = taskFailed;
        }

        public long getToken()
        {
            return token;
        }

        public long getNextToken()
        {
            return nextToken;
        }

        public List<Slice> getPages()
        {
            return pages;
        }

        public boolean isClientComplete()
        {
            return clientComplete;
        }

        public String getTaskInstanceId()
        {
            return taskInstanceId;
        }

        public boolean isTaskFailed()
        {
            return taskFailed;
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("token", token)
                    .add("nextToken", nextToken)
                    .add("pagesSize", pages.size())
                    .add("clientComplete", clientComplete)
                    .add("taskFailed", taskFailed)
                    .toString();
        }
    }

    private static class ChecksumVerificationException
            extends RuntimeException
    {
        public ChecksumVerificationException(String message)
        {
            super(requireNonNull(message, "message is null"));
        }
    }
}
