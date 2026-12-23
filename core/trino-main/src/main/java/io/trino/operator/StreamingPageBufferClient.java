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

import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.airlift.units.Duration;
import io.trino.FeaturesConfig.DataIntegrityVerification;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.ChecksumVerificationException;
import io.trino.execution.buffer.ExchangeStreamFrameDecoder.ProtocolViolationException;
import io.trino.server.remotetask.Backoff;
import io.trino.server.remotetask.NodeInstanceMismatchException;
import io.trino.spi.TrinoException;
import io.trino.spi.TrinoTransportException;
import jakarta.annotation.Nullable;

import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Strings.isNullOrEmpty;
import static com.google.common.math.LongMath.saturatedMultiply;
import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static com.google.common.util.concurrent.MoreExecutors.newSequentialExecutor;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeClose;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeGrant;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeKeepAlive;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPagePositionCount;
import static io.trino.spi.HostAddress.fromUri;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.REMOTE_BUFFER_CLOSE_FAILED;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_FAILED;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_MISMATCH;
import static io.trino.util.Failures.REMOTE_TASK_MISMATCH_ERROR;
import static io.trino.util.Failures.WORKER_NODE_ERROR;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Streams the pages of one output buffer of a remote task, with credit from an exchange credit
 * controller. The client holds one stream at a time. Its credit follows the controller: each grant
 * from the controller goes out as a {@code GRANT} frame, an announced page is reported as ready,
 * and a received batch is charged to the controller and acknowledged in the next {@code GRANT}.
 * <p>
 * A broken stream is replaced by one that resumes from the first page not received, with backoff
 * as for a failed request, and fails the client with {@link PageTransportTimeoutException} once
 * errors last longer than the maximum error duration. The producer counts credit from the start
 * of each stream, so a new stream is granted the controller's total less the bytes received
 * before it opened, which covers any pages lost with the broken stream.
 * <p>
 * Transport events of the client are handled one at a time on the callback executor, like the
 * responses of a client that pulls pages, so a slow consumer never holds a transport thread. They
 * are never handled while holding the client's lock, since the controller dispatches grants to
 * other clients from the calling thread. The transport thread only records that the stream is
 * alive: a stream that receives nothing for the transport's idle timeout is dead, or without an
 * idle timeout, an open stream that receives nothing for three keepalive intervals, and a stream
 * the producer did not accept within the transport's open timeout. The client
 * sends a {@code KEEPALIVE} when it has sent nothing for the keepalive interval the producer chose
 * when the stream opened, which the producer answers at once, so each side hears from the other
 * however long the consumer takes. The client checks this four times per interval, so it is never
 * much late.
 * <p>
 * Once a stream completes, the output buffer is deleted with a separate request, retried like the
 * delete of a client that pulls pages, and the client finishes once the buffer is gone, because
 * the task that produced it finishes only after its buffers are destroyed. The {@code CLOSE} frame
 * of a completed stream leaves the buffer to the delete, so the task stays until then, and a
 * delete retried late cannot create it again. Closing the client cancels the delete and its
 * retries, and deletes the buffer once, ignoring the outcome, unless it is already deleted: by
 * then the task may be gone, and a request for it would create it again.
 * <p>
 * A stream that breaks the protocol, or whose events cannot be handled, fails the client, since a
 * new stream would fail the same way, as does a page larger than the client accepts, and credit
 * that cannot be charged, such as credit past the memory limit.
 */
@ThreadSafe
final class StreamingPageBufferClient
        implements PageBufferClient
{
    private static final Logger log = Logger.get(StreamingPageBufferClient.class);

    private static final long MAX_LIVENESS_CHECK_INTERVAL_NANOS = SECONDS.toNanos(1);
    private static final long MIN_LIVENESS_CHECK_INTERVAL_NANOS = MILLISECONDS.toNanos(1);

    private final String selfAddress;
    private final ExchangeTransportClient transportClient;
    private final DataIntegrityVerification dataIntegrityVerification;
    private final TaskId remoteTaskId;
    private final URI location;
    private final ExchangeCreditController.Stream creditStream;
    private final Runnable creditChanged;
    private final ClientCallback clientCallback;
    private final ScheduledExecutorService scheduledExecutor;
    // handles the transport events in order, one at a time, so a stream is replaced only between events
    private final Executor events;
    private final Backoff backoff;
    // zero when the transport has no idle timeout, or no open timeout
    private final long idleTimeoutNanos;
    private final long openTimeoutNanos;
    private final int maxPageBytes;

    @GuardedBy("this")
    private String nodeInstanceId;
    @GuardedBy("this")
    @Nullable
    private String taskInstanceId;
    // the stream the client is reading from, or null while it waits to open a new one or is done
    @GuardedBy("this")
    @Nullable
    private Connection connection;
    @GuardedBy("this")
    private boolean started;
    // the client opens no more streams once it finished or failed
    @GuardedBy("this")
    private boolean done;
    @GuardedBy("this")
    private boolean completed;
    @GuardedBy("this")
    private boolean closed;
    // the first page not received, from which a new stream resumes, and which every frame acknowledges
    @GuardedBy("this")
    private long nextSequenceId;
    // the highest sequence id a stream announced, or -1
    @GuardedBy("this")
    private long announcedSequenceId = -1;
    @GuardedBy("this")
    private long receivedBytes;
    // the largest credit total the controller granted
    @GuardedBy("this")
    private long grantedBytes;
    @GuardedBy("this")
    @Nullable
    private ScheduledFuture<?> livenessCheck;
    @GuardedBy("this")
    private long livenessCheckIntervalNanos;
    @GuardedBy("this")
    private Instant lastUpdate = Instant.now();
    // the delete of the completed stream's buffer, or its retry, which closing the client cancels
    @GuardedBy("this")
    @Nullable
    private ListenableFuture<Void> destroyRequest;
    @GuardedBy("this")
    @Nullable
    private ScheduledFuture<?> destroyRetry;

    private final AtomicLong rowsReceived = new AtomicLong();
    private final AtomicInteger pagesReceived = new AtomicInteger();
    private final AtomicLong rowsRejected = new AtomicLong();
    private final AtomicInteger pagesRejected = new AtomicInteger();
    private final AtomicInteger streamsOpened = new AtomicInteger();
    private final AtomicInteger streamsEnded = new AtomicInteger();
    private final AtomicInteger streamsFailed = new AtomicInteger();
    // reported as the requests that succeeded, one per page batch, so they outnumber the requests, which are the streams
    private final AtomicInteger batchesReceived = new AtomicInteger();

    /**
     * @param creditChanged called when the credit the controller reserved for the client changed, without holding any
     *         lock, on a thread that must not block; credit the controller granted is charged before the producer
     *         hears of it, and a charge that throws fails the client
     * @param callbackExecutor handles the transport events, and may block on the client callback
     */
    public StreamingPageBufferClient(
            String selfAddress,
            ExchangeTransportClient transportClient,
            DataIntegrityVerification dataIntegrityVerification,
            Duration maxErrorDuration,
            TaskId remoteTaskId,
            URI location,
            String nodeInstanceId,
            ExchangeCreditController creditController,
            Runnable creditChanged,
            ClientCallback clientCallback,
            ScheduledExecutorService scheduledExecutor,
            Executor callbackExecutor)
    {
        this.selfAddress = requireNonNull(selfAddress, "selfAddress is null");
        this.transportClient = requireNonNull(transportClient, "transportClient is null");
        this.dataIntegrityVerification = requireNonNull(dataIntegrityVerification, "dataIntegrityVerification is null");
        this.backoff = new Backoff(requireNonNull(maxErrorDuration, "maxErrorDuration is null"));
        this.remoteTaskId = requireNonNull(remoteTaskId, "remoteTaskId is null");
        this.location = requireNonNull(location, "location is null");
        this.nodeInstanceId = requireNonNull(nodeInstanceId, "nodeInstanceId is null");
        this.creditChanged = requireNonNull(creditChanged, "creditChanged is null");
        this.clientCallback = requireNonNull(clientCallback, "clientCallback is null");
        this.scheduledExecutor = requireNonNull(scheduledExecutor, "scheduledExecutor is null");
        this.events = newSequentialExecutor(requireNonNull(callbackExecutor, "callbackExecutor is null"));
        this.idleTimeoutNanos = toNanosSaturated(transportClient.idleTimeout());
        this.openTimeoutNanos = toNanosSaturated(transportClient.openTimeout());
        this.maxPageBytes = transportClient.maxPageBytes();
        // the controller calls the listener only after the stream starts
        this.creditStream = requireNonNull(creditController, "creditController is null").createStream(this::grant);
    }

    /**
     * Opens the first stream, and makes the client eligible for credit.
     */
    public void start()
    {
        synchronized (this) {
            checkState(!started, "client already started");
            started = true;
            if (closed) {
                return;
            }
            // the first stream is bounded by the open timeout until it opens; the keepalive interval of a stream is known
            // once it opens, and is shorter than the idle timeout
            long firstTimeoutNanos = shorterTimeoutNanos(idleTimeoutNanos, openTimeoutNanos);
            scheduleLivenessCheck(firstTimeoutNanos > 0 ? firstTimeoutNanos / 4 : MAX_LIVENESS_CHECK_INTERVAL_NANOS);
        }
        connect();
        creditStream.start();
    }

    /**
     * The merge took a page of this many bytes from the pages of this client, as its head page
     * for the source. Only for a client of a merge, whose credit controller is ordered.
     */
    public void pagesConsumed(long bytes)
    {
        creditStream.pagesConsumed(bytes);
    }

    /**
     * The merge is done with its head page for the source, and the client has no page buffered
     * to replace it. Only for a client of a merge, whose credit controller is ordered.
     */
    public void headNeeded()
    {
        creditStream.headNeeded();
    }

    /**
     * Credit the controller granted the client and that pages have not used yet.
     */
    public long getReservedBytes()
    {
        return creditStream.getReservedBytes();
    }

    @Override
    public TaskId getRemoteTaskId()
    {
        return remoteTaskId;
    }

    @Override
    public synchronized PageBufferClientStatus getStatus()
    {
        String state;
        if (closed) {
            state = "closed";
        }
        else if (connection != null) {
            state = "running";
        }
        else if (completed) {
            state = "completed";
        }
        else {
            state = "queued";
        }
        String httpRequestState = "not scheduled";
        if (connection != null) {
            httpRequestState = connection.open ? "streaming" : "opening";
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
                streamsOpened.get(),
                streamsEnded.get(),
                streamsFailed.get(),
                batchesReceived.get(),
                httpRequestState);
    }

    /**
     * Returns the streams that failed, after each of which the client opened another or failed.
     */
    public int getFailedStreams()
    {
        return streamsFailed.get();
    }

    /**
     * Returns the streams opened after the first, each resuming at the first page not received.
     */
    public int getReopenedStreams()
    {
        return max(0, streamsOpened.get() - 1);
    }

    /**
     * Closes the stream with a {@code CLOSE} frame, or cancels it when it is not open, and deletes
     * the output buffer, ignoring the outcome, as a client that pulls pages does.
     */
    @Override
    public void close()
    {
        Connection connection;
        boolean streamOpen;
        long ackSequenceId;
        ListenableFuture<Void> destroyRequest;
        ScheduledFuture<?> destroyRetry;
        String nodeInstanceId;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            cancelLivenessCheck();
            // a completed stream was already closed, and is no longer the connection
            connection = this.connection;
            this.connection = null;
            streamOpen = connection != null && connection.open && connection.stream != null;
            ackSequenceId = nextSequenceId;
            destroyRequest = this.destroyRequest;
            this.destroyRequest = null;
            destroyRetry = this.destroyRetry;
            this.destroyRetry = null;
            nodeInstanceId = this.nodeInstanceId;
            lastUpdate = Instant.now();
        }

        // the delete sent below replaces the one in flight or waiting to be retried
        if (destroyRequest != null) {
            destroyRequest.cancel(true);
        }
        if (destroyRetry != null) {
            destroyRetry.cancel(false);
        }
        try {
            if (streamOpen) {
                connection.stream.sendControl(encodeClose(ackSequenceId).toByteBuffer());
                streamsEnded.incrementAndGet();
            }
            else if (connection != null && connection.stream != null) {
                connection.stream.cancel();
            }
        }
        finally {
            try {
                var _ = destroyResults(nodeInstanceId);
            }
            finally {
                creditStream.finished();
            }
        }
    }

    private ListenableFuture<Void> destroyResults(String nodeInstanceId)
    {
        try {
            return transportClient.destroyResults(location, nodeInstanceId);
        }
        catch (RuntimeException e) {
            return immediateFailedFuture(e);
        }
    }

    /**
     * Deletes the output buffer of the completed stream, and finishes the client once it is gone.
     * A delete that fails is retried with backoff, until the client fails like one that pulls pages.
     */
    private void destroyCompletedResults()
    {
        String nodeInstanceId;
        synchronized (this) {
            // closing the client deletes the buffer itself, and nothing reports to the closed client
            if (closed) {
                return;
            }
            nodeInstanceId = this.nodeInstanceId;
        }
        ListenableFuture<Void> request = destroyResults(nodeInstanceId);
        synchronized (this) {
            destroyRequest = request;
        }
        Futures.addCallback(request, new FutureCallback<>()
        {
            @Override
            public void onSuccess(@Nullable Void result)
            {
                backoff.success();
                synchronized (StreamingPageBufferClient.this) {
                    if (closed) {
                        return;
                    }
                    // the task may be gone by the time the client closes, and a request for it would create it again
                    closed = true;
                    destroyRequest = null;
                    lastUpdate = Instant.now();
                }
                clientCallback.clientFinished(StreamingPageBufferClient.this);
            }

            @Override
            public void onFailure(Throwable failure)
            {
                destroyFailed(failure);
            }
        }, events);
    }

    private void destroyFailed(Throwable failure)
    {
        log.debug("Request to delete %s failed %s", location, failure);
        if (!(failure instanceof TrinoException) && backoff.failure()) {
            String message = "Error closing remote buffer (%s - %s failures, failure duration %s, total failed request time %s)".formatted(
                    location,
                    backoff.getFailureCount(),
                    backoff.getFailureDuration().convertTo(SECONDS),
                    backoff.getFailureRequestTimeTotal().convertTo(SECONDS));
            failure = new TrinoTransportException(REMOTE_BUFFER_CLOSE_FAILED, fromUri(location), message, failure);
        }
        synchronized (this) {
            // closing the client deletes the buffer itself, and nothing reports to the closed client
            if (closed) {
                return;
            }
            destroyRequest = null;
            if (!(failure instanceof TrinoException)) {
                // start before scheduling to include error delay
                backoff.startRequest();
                // scheduled while holding the lock, so closing the client always finds the retry to cancel
                destroyRetry = scheduledExecutor.schedule(() -> {
                    try {
                        destroyCompletedResults();
                    }
                    catch (Throwable t) {
                        // should not happen, but be safe and fail the operator
                        clientCallback.clientFailed(this, t);
                    }
                }, backoff.getBackoffDelayNanos(), NANOSECONDS);
                return;
            }
        }
        clientCallback.clientFailed(this, failure);
    }

    private void connect()
    {
        Connection connection;
        String nodeInstanceId;
        long resumeSequenceId;
        synchronized (this) {
            if (done || closed || this.connection != null) {
                return;
            }
            connection = new Connection(receivedBytes);
            this.connection = connection;
            nodeInstanceId = this.nodeInstanceId;
            resumeSequenceId = nextSequenceId;
            lastUpdate = Instant.now();
        }
        streamsOpened.incrementAndGet();

        ExchangeStream stream;
        try {
            stream = transportClient.openStream(location, nodeInstanceId, resumeSequenceId, connection);
        }
        catch (RuntimeException e) {
            events.execute(() -> streamFailed(connection, e));
            return;
        }

        boolean current;
        synchronized (this) {
            connection.stream = stream;
            current = this.connection == connection;
            if (current) {
                // send the credit granted before the stream existed
                sendGrant();
            }
        }
        if (!current) {
            // the stream failed, completed or was closed before it could be stored
            stream.cancel();
        }
    }

    private void scheduleConnect()
    {
        long delayNanos;
        synchronized (this) {
            if (done || closed) {
                return;
            }
            // start before scheduling to include error delay
            backoff.startRequest();
            delayNanos = backoff.getBackoffDelayNanos();
        }
        scheduledExecutor.schedule(() -> {
            try {
                connect();
            }
            catch (Throwable t) {
                // should not happen, but be safe and fail the operator
                clientCallback.clientFailed(this, t);
            }
        }, delayNanos, NANOSECONDS);
    }

    private void grant(long grantedBytes)
    {
        // the controller reserved the credit already, and it is charged before the producer may send pages for it
        if (!chargeCredit()) {
            return;
        }
        synchronized (this) {
            // grants may arrive out of order, and the total only grows
            if (grantedBytes <= this.grantedBytes) {
                return;
            }
            this.grantedBytes = grantedBytes;
            sendGrant();
        }
    }

    /**
     * Charges the credit the controller reserved, and returns whether the charge succeeded. A charge
     * that fails, such as one past the memory limit, fails the client on its own events, since the
     * caller may be the controller sending the grants that another stream released, which a
     * listener must neither throw to nor call back into on the same thread.
     */
    private boolean chargeCredit()
    {
        try {
            creditChanged.run();
            return true;
        }
        catch (RuntimeException e) {
            events.execute(() -> chargeFailed(e));
            return false;
        }
    }

    /**
     * The credit granted to the client could not be charged, so its producer never hears of it, and
     * the client fails rather than wait for pages that cannot come. A new stream would be charged
     * the same way.
     */
    private void chargeFailed(RuntimeException failure)
    {
        Connection connection;
        synchronized (this) {
            // nothing reports to the closed client
            if (closed) {
                return;
            }
            connection = this.connection;
        }
        TrinoException trinoFailure;
        if (failure instanceof TrinoException trinoException) {
            trinoFailure = trinoException;
        }
        else {
            trinoFailure = new TrinoException(GENERIC_INTERNAL_ERROR, "Exchange from %s failed to charge its credit: %s".formatted(location, failure.getMessage()), failure);
        }
        if (connection != null) {
            // the stream ends too, since the client can take no more of its pages
            streamFailed(connection, trinoFailure);
        }
        else {
            handleFailure(trinoFailure);
        }
    }

    /**
     * Sends the credit and acknowledgement as they are now. Frames are sent while holding the lock,
     * so a later frame always carries totals at least as large as an earlier one.
     */
    @GuardedBy("this")
    private void sendGrant()
    {
        if (connection == null || connection.stream == null) {
            return;
        }
        // the producer counts credit from the start of the stream, which pages received before it do not use
        long streamGrantedBytes = grantedBytes - connection.receivedBytesBeforeStream;
        if (streamGrantedBytes > 0) {
            send(encodeGrant(nextSequenceId, streamGrantedBytes));
        }
    }

    @GuardedBy("this")
    private void send(Slice frame)
    {
        connection.stream.sendControl(frame.toByteBuffer());
        connection.lastSendNanos = System.nanoTime();
    }

    private void checkLiveness()
    {
        try {
            Connection timedOut = null;
            long silenceLimitNanos;
            synchronized (this) {
                if (connection == null || connection.stream == null) {
                    return;
                }
                boolean open = connection.open;
                if (!open) {
                    // without an idle timeout, only the open timeout bounds the wait for the producer to accept the stream
                    silenceLimitNanos = shorterTimeoutNanos(idleTimeoutNanos, openTimeoutNanos);
                }
                else if (idleTimeoutNanos > 0) {
                    silenceLimitNanos = idleTimeoutNanos;
                }
                else {
                    // the producer of an open stream writes at least every keepalive interval
                    silenceLimitNanos = saturatedMultiply(connection.keepAliveIntervalNanos, 3);
                }
                long now = System.nanoTime();
                long silentNanos = now - connection.lastReceiveNanos;
                if (silenceLimitNanos > 0 && silentNanos >= silenceLimitNanos) {
                    timedOut = connection;
                }
                else if (open && now - connection.lastSendNanos >= connection.keepAliveIntervalNanos) {
                    // the producer ends a stream whose client sends nothing, and answers a keepalive at once
                    send(encodeKeepAlive(nextSequenceId));
                }
            }
            if (timedOut != null) {
                Connection connection = timedOut;
                TimeoutException failure = new TimeoutException("Exchange stream from %s sent nothing for %s".formatted(location, Duration.succinctNanos(silenceLimitNanos)));
                events.execute(() -> streamFailed(connection, failure));
            }
        }
        catch (Throwable t) {
            // should not happen, but be safe and fail the operator
            clientCallback.clientFailed(this, t);
        }
    }

    private static long toNanosSaturated(Duration duration)
    {
        // a cast of a double to a long saturates
        return (long) Math.ceil(duration.getValue(NANOSECONDS));
    }

    /**
     * The shorter of two timeouts, either of which is zero for none.
     */
    private static long shorterTimeoutNanos(long first, long second)
    {
        if (first == 0) {
            return second;
        }
        if (second == 0) {
            return first;
        }
        return min(first, second);
    }

    /**
     * Checks liveness at the interval, or more often if it is already checked more often.
     */
    @GuardedBy("this")
    private void scheduleLivenessCheck(long intervalNanos)
    {
        intervalNanos = max(min(intervalNanos, MAX_LIVENESS_CHECK_INTERVAL_NANOS), MIN_LIVENESS_CHECK_INTERVAL_NANOS);
        if (livenessCheck != null) {
            if (intervalNanos >= livenessCheckIntervalNanos) {
                return;
            }
            livenessCheck.cancel(false);
        }
        livenessCheckIntervalNanos = intervalNanos;
        livenessCheck = scheduledExecutor.scheduleWithFixedDelay(this::checkLiveness, intervalNanos, intervalNanos, NANOSECONDS);
    }

    @GuardedBy("this")
    private void cancelLivenessCheck()
    {
        if (livenessCheck != null) {
            livenessCheck.cancel(false);
            livenessCheck = null;
        }
    }

    private void opened(Connection connection, String taskInstanceId)
    {
        TrinoException mismatch = null;
        synchronized (this) {
            if (!isCurrent(connection)) {
                return;
            }
            // a keepalive sent late, or a stream found dead late, would let the producer end a live stream
            if (livenessCheck != null) {
                scheduleLivenessCheck(connection.keepAliveIntervalNanos / 4);
            }
            if (this.taskInstanceId == null) {
                this.taskInstanceId = taskInstanceId;
            }
            if (!isNullOrEmpty(this.taskInstanceId) && !taskInstanceId.equals(this.taskInstanceId)) {
                mismatch = new TrinoException(REMOTE_TASK_MISMATCH, "%s (%s). Expected taskInstanceId: %s, received taskInstanceId: %s".formatted(
                        REMOTE_TASK_MISMATCH_ERROR,
                        fromUri(location),
                        this.taskInstanceId,
                        taskInstanceId));
            }
        }
        if (mismatch != null) {
            streamFailed(connection, mismatch);
        }
    }

    private void pageAnnounced(Connection connection, long sequenceId, int pageBytes)
    {
        boolean progress;
        synchronized (this) {
            if (!isCurrent(connection)) {
                return;
            }
            checkState(sequenceId == nextSequenceId, "Exchange stream from %s announced page %s, but page %s is next", location, sequenceId, nextSequenceId);
            // a producer may announce a page before it reads the grant for it, so each new stream may announce the same
            // page again, which is progress only the first time; a page that fails on every stream keeps the failures
            progress = sequenceId > announcedSequenceId;
            announcedSequenceId = max(announcedSequenceId, sequenceId);
        }
        // the producer announces a page larger than the client accepts rather than send it, and a new stream would get the same page
        if (pageBytes > maxPageBytes) {
            throw new PageTooLargeException();
        }
        if (progress) {
            backoff.success();
        }
        creditStream.pageReady(pageBytes);
    }

    private void pagesReceived(Connection connection, long startSequenceId, List<Slice> pages)
    {
        synchronized (this) {
            if (!isCurrent(connection)) {
                return;
            }
            checkState(startSequenceId == nextSequenceId, "Exchange stream from %s sent page %s, but page %s is next", location, startSequenceId, nextSequenceId);
        }
        backoff.success();
        if (pages.isEmpty()) {
            return;
        }
        long bytes = 0;
        long rowCount = 0;
        for (Slice page : pages) {
            bytes += page.length();
            rowCount += getSerializedPagePositionCount(page);
        }
        // a finished stream rejects pages, which happens when the client is closed while they arrive
        if (!creditStream.pagesReceived(bytes)) {
            return;
        }
        synchronized (this) {
            nextSequenceId += pages.size();
            receivedBytes += bytes;
            // acknowledge at once, so the producer releases the pages
            sendGrant();
            lastUpdate = Instant.now();
        }
        batchesReceived.incrementAndGet();

        boolean accepted = clientCallback.addPages(this, pages);
        if (accepted) {
            pagesReceived.addAndGet(pages.size());
            rowsReceived.addAndGet(rowCount);
        }
        else {
            pagesRejected.addAndGet(pages.size());
            rowsRejected.addAndGet(rowCount);
        }
    }

    private void streamCompleted(Connection connection, long finalSequenceId)
    {
        ExchangeStream stream;
        synchronized (this) {
            if (!isCurrent(connection)) {
                return;
            }
            checkState(finalSequenceId == nextSequenceId, "Exchange stream from %s completed at page %s, but page %s is next", location, finalSequenceId, nextSequenceId);
            this.connection = null;
            done = true;
            completed = true;
            cancelLivenessCheck();
            stream = connection.stream;
            lastUpdate = Instant.now();
        }
        streamsEnded.incrementAndGet();
        backoff.success();
        try {
            if (stream != null) {
                stream.sendControl(encodeClose(finalSequenceId).toByteBuffer());
            }
        }
        finally {
            try {
                creditStream.finished();
                // the unused credit is released now, not once the buffer is deleted
                chargeCredit();
            }
            finally {
                destroyCompletedResults();
            }
        }
    }

    private void keepAliveReceived(Connection connection)
    {
        synchronized (this) {
            if (!isCurrent(connection)) {
                return;
            }
        }
        backoff.success();
    }

    private void streamFailed(Connection connection, Throwable failure)
    {
        streamFailed(connection, failure, false);
    }

    /**
     * Ends a failed stream with a {@code CLOSE} when the producer reported the failure and waits for
     * the client to end its frames, and resets it otherwise.
     */
    private void streamFailed(Connection connection, Throwable failure, boolean close)
    {
        ExchangeStream stream;
        long ackSequenceId;
        synchronized (this) {
            if (this.connection != connection) {
                return;
            }
            this.connection = null;
            stream = connection.stream;
            ackSequenceId = nextSequenceId;
            lastUpdate = Instant.now();
        }
        streamsEnded.incrementAndGet();
        streamsFailed.incrementAndGet();
        try {
            if (stream != null) {
                if (close) {
                    stream.sendControl(encodeClose(ackSequenceId).toByteBuffer());
                }
                else {
                    stream.cancel();
                }
            }
        }
        finally {
            handleFailure(failure);
        }
    }

    /**
     * Opens a new stream after the failure, or fails the client. Releasing or charging credit on
     * the way may fail too, which fails the client, so a failure is always reported.
     */
    private void handleFailure(Throwable failure)
    {
        try {
            retryOrFail(failure);
        }
        catch (RuntimeException e) {
            fail(e);
        }
    }

    private void retryOrFail(Throwable t)
    {
        log.debug("Exchange stream from %s failed %s", location, t);

        if (t instanceof ChecksumVerificationException) {
            switch (dataIntegrityVerification) {
                case NONE, ABORT -> {
                    // with NONE, the failure comes from an inconsistent cluster configuration, which a retry does not fix
                    // TrinoException will not be retried
                    t = new TrinoException(GENERIC_INTERNAL_ERROR, "Checksum verification failure on %s when reading from %s: %s".formatted(selfAddress, location, t.getMessage()), t);
                }
                case RETRY -> log.warn("Checksum verification failure on %s when reading from %s, may be retried: %s", selfAddress, location, t.getMessage());
            }
        }

        if (t instanceof ProtocolViolationException) {
            t = protocolViolation(t);
        }

        if (t instanceof NodeInstanceMismatchException mismatch && canRedirectToRestartedNode(mismatch)) {
            // the task on the current instance produces its own pages, and counts credit from its own start, so the
            // credit granted to the previous one is left out of what the new stream is granted, like received bytes
            long releasedBytes = creditStream.producerReplaced();
            synchronized (this) {
                receivedBytes += releasedBytes;
            }
            // an ordered controller grants the released credit again only once the new producer announces a page, so the
            // release is charged now; another source granted it before this call returns is charged first, so the merge
            // counts it twice for that moment
            creditChanged.run();
            // the current instance of the remote node is up, so retry right away
            backoff.success();
            scheduleConnect();
            return;
        }

        if (!(t instanceof TrinoException) && backoff.failure()) {
            String message = "%s (%s - %s failures, failure duration %s, total failed request time %s)".formatted(
                    WORKER_NODE_ERROR,
                    location,
                    backoff.getFailureCount(),
                    backoff.getFailureDuration().convertTo(SECONDS),
                    backoff.getFailureRequestTimeTotal().convertTo(SECONDS));
            t = new PageTransportTimeoutException(fromUri(location), message, t);
        }

        if (t instanceof TrinoException) {
            fail(t);
            return;
        }
        scheduleConnect();
    }

    /**
     * Fails the client with a failure a new stream would not fix. The failure is reported even if
     * releasing the client's credit fails.
     */
    private void fail(Throwable failure)
    {
        synchronized (this) {
            done = true;
            cancelLivenessCheck();
        }
        try {
            creditStream.finished();
        }
        finally {
            clientCallback.clientFailed(this, failure);
        }
    }

    private synchronized boolean canRedirectToRestartedNode(NodeInstanceMismatchException mismatch)
    {
        // Pages already read from the previous instance would be produced again or lost, so only a client which has read nothing is redirected.
        // The coordinator then creates the source task on the current instance, or aborts it there so that this client fails.
        if (nextSequenceId != 0 || mismatch.actualNodeInstanceId().isEmpty()) {
            return false;
        }
        log.debug("Node instance %s is gone before any pages were read from %s. Redirecting to node instance %s", nodeInstanceId, location, mismatch.actualNodeInstanceId().get());
        nodeInstanceId = mismatch.actualNodeInstanceId().get();
        // the task on the current instance is a different one
        taskInstanceId = null;
        return true;
    }

    /**
     * A failure the stream would hit again, which fails the client rather than open a new stream.
     */
    private TrinoException protocolViolation(Throwable failure)
    {
        if (failure instanceof TrinoException trinoException) {
            return trinoException;
        }
        return new PageTransportErrorException(fromUri(location), "Exchange stream from %s broke the protocol: %s".formatted(location, failure.getMessage()), failure);
    }

    @GuardedBy("this")
    private boolean isCurrent(Connection connection)
    {
        return this.connection == connection;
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

        StreamingPageBufferClient that = (StreamingPageBufferClient) o;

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
            else if (connection != null) {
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

    /**
     * One stream opened by the client. Its events are ignored once the client moved on from it.
     * The transport thread records that the stream is alive, and hands each event to the client.
     */
    private final class Connection
            implements ExchangeStreamListener
    {
        private final long receivedBytesBeforeStream;
        @GuardedBy("StreamingPageBufferClient.this")
        @Nullable
        private ExchangeStream stream;
        // set before the stream is open
        private volatile long keepAliveIntervalNanos;
        private volatile boolean open;
        private volatile long lastReceiveNanos = System.nanoTime();
        @GuardedBy("StreamingPageBufferClient.this")
        private long lastSendNanos = System.nanoTime();

        private Connection(long receivedBytesBeforeStream)
        {
            this.receivedBytesBeforeStream = receivedBytesBeforeStream;
        }

        @Override
        public void onOpen(String taskInstanceId, long keepAliveIntervalMillis)
        {
            keepAliveIntervalNanos = MILLISECONDS.toNanos(keepAliveIntervalMillis);
            open = true;
            received(() -> opened(this, taskInstanceId));
        }

        @Override
        public void onNotify(long sequenceId, int nextPageBytes)
        {
            received(() -> pageAnnounced(this, sequenceId, nextPageBytes));
        }

        @Override
        public void onPageBatch(long startSequenceId, List<Slice> pages)
        {
            received(() -> pagesReceived(this, startSequenceId, pages));
        }

        @Override
        public void onComplete(long finalSequenceId)
        {
            received(() -> streamCompleted(this, finalSequenceId));
        }

        @Override
        public void onStreamFailed(int errorCode, String message)
        {
            if (errorCode != REMOTE_TASK_FAILED.toErrorCode().getCode()) {
                // the producer found the client's frames broke the protocol, which a new stream would repeat
                received(() -> streamFailed(this, new PageTransportErrorException(fromUri(location), "Exchange stream from %s failed: %s".formatted(location, message))));
                return;
            }
            // the producer ends the stream once the client ends its frames, so the stream is closed rather than reset
            received(() -> streamFailed(this, new TrinoException(REMOTE_TASK_FAILED, "Remote task failed: %s".formatted(remoteTaskId)), true));
        }

        @Override
        public void onKeepAliveAck()
        {
            received(() -> keepAliveReceived(this));
        }

        @Override
        public void onError(Throwable failure)
        {
            events.execute(() -> streamFailed(this, failure));
        }

        private void received(Runnable event)
        {
            lastReceiveNanos = System.nanoTime();
            events.execute(() -> {
                try {
                    event.run();
                }
                catch (RuntimeException e) {
                    streamFailed(this, protocolViolation(e));
                }
            });
        }
    }
}
