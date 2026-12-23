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
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.http.client.AsyncBodyGenerator;
import io.airlift.http.client.HeaderName;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.HttpClient.HttpResponseFuture;
import io.airlift.http.client.Request;
import io.airlift.http.client.ResponseMetadata;
import io.airlift.http.client.StatusResponseHandler.StatusResponse;
import io.airlift.http.client.StreamingResponseHandler;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.execution.buffer.ExchangeStreamFrameDecoder;
import io.trino.operator.HttpPageBufferClient.PageResponseHandler.ErrorBodyConsumer;
import io.trino.server.remotetask.NodeInstanceMismatchException;
import io.trino.server.remotetask.RetryableResponseException;
import io.trino.spi.TrinoTransportException;
import jakarta.annotation.Nullable;

import java.io.EOFException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutorService;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.virtualThreadsNamed;
import static io.airlift.http.client.AsyncBodyGenerator.asyncBodyGenerator;
import static io.airlift.http.client.HeaderNames.ACCEPT_ENCODING;
import static io.airlift.http.client.HeaderNames.CONTENT_ENCODING;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.http.client.HttpStatus.NO_CONTENT;
import static io.airlift.http.client.HttpStatus.OK;
import static io.airlift.http.client.HttpStatus.PRECONDITION_FAILED;
import static io.airlift.http.client.HttpStatus.SERVICE_UNAVAILABLE;
import static io.airlift.http.client.HttpUriBuilder.uriBuilderFrom;
import static io.airlift.http.client.Request.Builder.prepareDelete;
import static io.airlift.http.client.Request.Builder.preparePost;
import static io.airlift.http.client.ResponseHandlerUtils.propagate;
import static io.airlift.http.client.StatusResponseHandler.createStatusResponseHandler;
import static io.trino.TrinoMediaTypes.TRINO_EXCHANGE_STREAM;
import static io.trino.TrinoMediaTypes.TRINO_EXCHANGE_STREAM_TYPE;
import static io.trino.execution.buffer.ExchangeStreamFrames.CLOSE;
import static io.trino.execution.buffer.ExchangeStreamFrames.GRANT;
import static io.trino.execution.buffer.ExchangeStreamFrames.KEEPALIVE;
import static io.trino.execution.buffer.ExchangeStreamFrames.MAX_PAGE_BYTES;
import static io.trino.execution.buffer.ExchangeStreamFrames.PROTOCOL_VERSION;
import static io.trino.execution.buffer.ExchangeStreamFrames.frameType;
import static io.trino.operator.HttpPageBufferClient.PageResponseHandler.mediaTypeMatches;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_IDLE_TIMEOUT_MILLIS_HEADER;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_KEEPALIVE_INTERVAL_MILLIS_HEADER;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_MAX_BATCH_BYTES_HEADER;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_MAX_PAGE_BYTES_HEADER;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_VERSION_HEADER;
import static io.trino.server.InternalHeaders.TRINO_NODE_INSTANCE_ID_HEADER;
import static io.trino.server.InternalHeaders.TRINO_PAGE_TOKEN_HEADER;
import static io.trino.server.InternalHeaders.TRINO_TASK_INSTANCE_ID_HEADER;
import static io.trino.spi.HostAddress.fromUri;
import static io.trino.spi.StandardErrorCode.REMOTE_BUFFER_CLOSE_FAILED;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newThreadPerTaskExecutor;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * Carries exchange streams over the exchange HTTP client, as one HTTP/2 request per stream:
 * {@code POST {location}/stream}, whose body carries the client's frames and whose response
 * carries the producer's. The request body is written asynchronously, so an idle stream holds
 * no thread and does not stall other streams on its connection, and the response is decoded as
 * it arrives on the client's response threads. A stream fails after its idle timeout without a
 * frame from the producer. The stream is never compressed, since a compressor would hold back
 * frames until it fills a block, and pages carry their own compression.
 * <p>
 * The request tells the producer the client's idle timeout and the largest page it accepts, and
 * the response tells the client the keepalive interval and the largest batch the producer chose
 * from them, since only the producer knows its own HTTP/2 stream idle timeout. Each header holds
 * an integer, of milliseconds or bytes, so neither side has to parse the other's units.
 */
@ThreadSafe
final class JettyExchangeTransportClient
        implements ExchangeTransportClient
{
    // a stream lasts as long as its exchange, and the keepalives on both sides detect a dead peer instead
    private static final Duration STREAM_REQUEST_TIMEOUT = new Duration(7, DAYS);
    // a stream carries every page of its buffer, and its body is decoded as it arrives rather than held
    private static final DataSize UNLIMITED_RESPONSE_SIZE = DataSize.ofBytes(Long.MAX_VALUE);

    private final HttpClient httpClient;
    private final boolean dataIntegrityVerificationEnabled;
    private final Duration idleTimeout;
    // the idle timeout the producer learns, rounded up so a positive one stays positive
    private final long idleTimeoutMillis;
    private final Duration openTimeout;
    private final int maxPageBytes;
    // completes the writes of request bodies, and reports the end of each stream; its tasks never block
    private final ExecutorService executor = newThreadPerTaskExecutor(virtualThreadsNamed("exchange-stream#v%s"));

    /**
     * @param idleTimeout the idle timeout of the HTTP client, or zero for none
     * @param requestTimeout the request timeout of the HTTP client, which bounds the wait for a stream to open
     * @param maxResponseBytes the largest results response the client accepts, which bounds a page
     */
    public JettyExchangeTransportClient(HttpClient httpClient, boolean dataIntegrityVerificationEnabled, Duration idleTimeout, Duration requestTimeout, int maxResponseBytes)
    {
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        this.dataIntegrityVerificationEnabled = dataIntegrityVerificationEnabled;
        this.idleTimeout = requireNonNull(idleTimeout, "idleTimeout is null");
        // a cast of a double to a long saturates
        this.idleTimeoutMillis = (long) Math.ceil(idleTimeout.getValue(MILLISECONDS));
        this.openTimeout = requireNonNull(requestTimeout, "requestTimeout is null");
        checkArgument(maxResponseBytes > 0, "maxResponseBytes is not positive");
        // a page larger than a frame can carry is only announced, so the client accepts none, and fails when one is announced
        this.maxPageBytes = min(maxResponseBytes, MAX_PAGE_BYTES);
    }

    @Override
    public Duration idleTimeout()
    {
        return idleTimeout;
    }

    @Override
    public Duration openTimeout()
    {
        return openTimeout;
    }

    @Override
    public int maxPageBytes()
    {
        return maxPageBytes;
    }

    @Override
    public ExchangeStream openStream(URI location, String nodeInstanceId, long resumeSequenceId, ExchangeStreamListener listener)
    {
        requireNonNull(location, "location is null");
        requireNonNull(nodeInstanceId, "nodeInstanceId is null");
        requireNonNull(listener, "listener is null");
        checkArgument(resumeSequenceId >= 0, "resumeSequenceId is negative");

        // each stream has its own body, since a body is sent once
        AsyncBodyGenerator body = asyncBodyGenerator(TRINO_EXCHANGE_STREAM_TYPE, executor);
        Request.Builder requestBuilder = preparePost()
                .setUri(uriBuilderFrom(location).appendPath("stream").build())
                .setHeader(CONTENT_TYPE, TRINO_EXCHANGE_STREAM)
                .setHeader(TRINO_NODE_INSTANCE_ID_HEADER, nodeInstanceId)
                .setHeader(TRINO_PAGE_TOKEN_HEADER, String.valueOf(resumeSequenceId))
                .setHeader(TRINO_EXCHANGE_STREAM_VERSION_HEADER, String.valueOf(PROTOCOL_VERSION))
                .setHeader(TRINO_EXCHANGE_STREAM_MAX_PAGE_BYTES_HEADER, String.valueOf(maxPageBytes))
                .setHeader(ACCEPT_ENCODING, "identity")
                .setBodyGenerator(body)
                .setRequestTimeout(STREAM_REQUEST_TIMEOUT)
                .setMaxResponseContentLength(UNLIMITED_RESPONSE_SIZE);
        // without an idle timeout, the client sends none, and the producer's own bounds the keepalive interval
        if (idleTimeoutMillis > 0) {
            requestBuilder.setHeader(TRINO_EXCHANGE_STREAM_IDLE_TIMEOUT_MILLIS_HEADER, String.valueOf(idleTimeoutMillis));
            requestBuilder.setIdleTimeout(idleTimeout);
        }
        Request request = requestBuilder.build();

        JettyExchangeStream stream = new JettyExchangeStream(body);
        HttpResponseFuture<Void> future = httpClient.executeAsync(request, new StreamResponseHandler(listener, dataIntegrityVerificationEnabled, maxPageBytes));
        stream.setFuture(future);
        Futures.addCallback(future, new FutureCallback<>()
        {
            @Override
            public void onSuccess(@Nullable Void result)
            {
                // the producer ended the stream, so end the body too rather than rely on the server resetting it
                body.close();
                if (!stream.isCancelled()) {
                    listener.onError(new EOFException("Exchange stream ended: " + request.getUri()));
                }
            }

            @Override
            public void onFailure(Throwable failure)
            {
                body.fail(failure);
                // a cancelled stream reports nothing
                if (!stream.isCancelled()) {
                    listener.onError(failure);
                }
            }
        }, executor);
        return stream;
    }

    @Override
    public ListenableFuture<Void> destroyResults(URI location, String nodeInstanceId)
    {
        requireNonNull(location, "location is null");
        requireNonNull(nodeInstanceId, "nodeInstanceId is null");
        HttpResponseFuture<StatusResponse> future = httpClient.executeAsync(
                prepareDelete()
                        .setHeader(TRINO_NODE_INSTANCE_ID_HEADER, nodeInstanceId)
                        .setUri(location)
                        .build(),
                createStatusResponseHandler());
        return Futures.transform(future, response -> {
            // the remote node is not ready, e.g. still starting up, so retry with backoff
            if (response.getStatusCode() == SERVICE_UNAVAILABLE.code()) {
                throw new RetryableResponseException(SERVICE_UNAVAILABLE, location);
            }
            // when the remote node has been restarted, the buffer is gone and there is nothing to destroy
            if (response.getStatusCode() != NO_CONTENT.code() && response.getStatusCode() != PRECONDITION_FAILED.code()) {
                throw new TrinoTransportException(
                        REMOTE_BUFFER_CLOSE_FAILED,
                        fromUri(location),
                        "Error closing remote buffer, expected %s got %s".formatted(NO_CONTENT.code(), response.getStatusCode()));
            }
            return null;
        }, directExecutor());
    }

    @Override
    public void close()
    {
        executor.shutdownNow();
    }

    /**
     * Writes the client's frames to the request body one at a time. While a write is in flight,
     * only the latest frame of each type waits, so the frames of a stream never pile up.
     */
    @ThreadSafe
    private static final class JettyExchangeStream
            implements ExchangeStream
    {
        private final AsyncBodyGenerator body;

        @GuardedBy("this")
        @Nullable
        private HttpResponseFuture<Void> future;
        @GuardedBy("this")
        private boolean cancelled;
        @GuardedBy("this")
        private boolean writing;
        // the CLOSE frame is written, or the stream was cancelled or failed
        @GuardedBy("this")
        private boolean ended;
        @GuardedBy("this")
        @Nullable
        private ByteBuffer pendingGrant;
        @GuardedBy("this")
        @Nullable
        private ByteBuffer pendingKeepAlive;
        @GuardedBy("this")
        @Nullable
        private ByteBuffer pendingClose;

        private JettyExchangeStream(AsyncBodyGenerator body)
        {
            this.body = requireNonNull(body, "body is null");
        }

        private void setFuture(HttpResponseFuture<Void> future)
        {
            boolean cancelled;
            synchronized (this) {
                this.future = future;
                cancelled = this.cancelled;
            }
            if (cancelled) {
                future.cancel(true);
            }
        }

        private synchronized boolean isCancelled()
        {
            return cancelled;
        }

        @Override
        public void sendControl(ByteBuffer frame)
        {
            requireNonNull(frame, "frame is null");
            synchronized (this) {
                // nothing follows a CLOSE, even one still waiting to be written
                if (ended || pendingClose != null) {
                    return;
                }
                switch (frameType(frame)) {
                    case GRANT -> pendingGrant = frame;
                    case KEEPALIVE -> pendingKeepAlive = frame;
                    case CLOSE -> {
                        // a close acknowledges everything, and the producer reads nothing after it
                        pendingGrant = null;
                        pendingKeepAlive = null;
                        pendingClose = frame;
                    }
                    default -> throw new IllegalArgumentException("Not a client frame type: " + frameType(frame));
                }
                if (writing) {
                    return;
                }
                writing = true;
            }
            writeNext();
        }

        private void writeNext()
        {
            ByteBuffer frame;
            boolean close = false;
            synchronized (this) {
                if (pendingGrant != null) {
                    frame = pendingGrant;
                    pendingGrant = null;
                }
                else if (pendingKeepAlive != null) {
                    frame = pendingKeepAlive;
                    pendingKeepAlive = null;
                }
                else if (pendingClose != null) {
                    frame = pendingClose;
                    pendingClose = null;
                    ended = true;
                    close = true;
                }
                else {
                    writing = false;
                    return;
                }
            }

            if (close) {
                // a failed write fails the request, which the response reports, so the write needs no callback
                var _ = body.write(frame);
                // ends the request after the frame
                body.close();
                return;
            }
            // a successful write only means the bytes were queued for the stream, not that the stream is alive
            Futures.addCallback(body.write(frame), new FutureCallback<>()
            {
                @Override
                public void onSuccess(@Nullable Void result)
                {
                    writeNext();
                }

                @Override
                public void onFailure(Throwable failure)
                {
                    synchronized (JettyExchangeStream.this) {
                        // a write may fail after the stream was closed or cancelled, which needs nothing more
                        if (ended) {
                            return;
                        }
                        ended = true;
                        writing = false;
                        pendingGrant = null;
                        pendingKeepAlive = null;
                        pendingClose = null;
                    }
                    // aborts the request, so the response reports the failure if it has not already
                    body.fail(failure);
                }
            }, directExecutor());
        }

        @Override
        public void cancel()
        {
            HttpResponseFuture<Void> future;
            synchronized (this) {
                cancelled = true;
                ended = true;
                pendingGrant = null;
                pendingKeepAlive = null;
                pendingClose = null;
                future = this.future;
            }
            body.fail(new CancellationException("Exchange stream cancelled"));
            if (future != null) {
                future.cancel(true);
            }
        }
    }

    @VisibleForTesting
    static class StreamResponseHandler
            implements StreamingResponseHandler<Void, RuntimeException>
    {
        private final ExchangeStreamListener listener;
        private final boolean dataIntegrityVerificationEnabled;
        private final int maxPageBytes;

        StreamResponseHandler(ExchangeStreamListener listener, boolean dataIntegrityVerificationEnabled, int maxPageBytes)
        {
            this.listener = requireNonNull(listener, "listener is null");
            this.dataIntegrityVerificationEnabled = dataIntegrityVerificationEnabled;
            this.maxPageBytes = maxPageBytes;
        }

        @Override
        public Void handleException(Request request, Exception exception)
        {
            throw propagate(request, exception);
        }

        @Override
        public BodyConsumer<Void, RuntimeException> handleHeaders(Request request, ResponseMetadata response)
        {
            URI uri = request.getUri();

            // the remote node is not ready, e.g. still starting up, so retry with backoff
            if (response.getStatusCode() == SERVICE_UNAVAILABLE.code()) {
                throw new RetryableResponseException(SERVICE_UNAVAILABLE, uri);
            }

            // the request was addressed to a server instance which is no longer there
            if (response.getStatusCode() == PRECONDITION_FAILED.code()) {
                throw new NodeInstanceMismatchException(uri, response.getHeader(TRINO_NODE_INSTANCE_ID_HEADER));
            }

            if (response.getStatusCode() != OK.code()) {
                return new ErrorBodyConsumer<>(uri, response.getStatusCode());
            }

            Optional<String> contentType = response.getHeader(CONTENT_TYPE);
            if (contentType.isEmpty() || !mediaTypeMatches(contentType.get(), TRINO_EXCHANGE_STREAM_TYPE)) {
                throw new PageTransportErrorException(fromUri(uri), "Expected %s response from server but got %s".formatted(TRINO_EXCHANGE_STREAM_TYPE, contentType.orElse("no content type")));
            }
            // the request accepts only an unencoded stream, and an encoded one, from a proxy or a misconfigured server, cannot be decoded as frames
            Optional<String> contentEncoding = response.getHeader(CONTENT_ENCODING);
            if (contentEncoding.isPresent()) {
                throw new PageTransportErrorException(fromUri(uri), "Expected an exchange stream without content encoding from server but got %s".formatted(contentEncoding.get()));
            }
            String taskInstanceId = response.getHeader(TRINO_TASK_INSTANCE_ID_HEADER)
                    .orElseThrow(() -> new PageTransportErrorException(fromUri(uri), "Expected %s header".formatted(TRINO_TASK_INSTANCE_ID_HEADER)));
            long keepAliveIntervalMillis = parseHeader(uri, response, TRINO_EXCHANGE_STREAM_KEEPALIVE_INTERVAL_MILLIS_HEADER, Long::parseLong);
            long maxBatchBytes = parseHeader(uri, response, TRINO_EXCHANGE_STREAM_MAX_BATCH_BYTES_HEADER, Long::parseLong);
            if (keepAliveIntervalMillis <= 0) {
                throw new PageTransportErrorException(fromUri(uri), "Expected a positive %s header but got %s".formatted(TRINO_EXCHANGE_STREAM_KEEPALIVE_INTERVAL_MILLIS_HEADER, keepAliveIntervalMillis));
            }
            // a batch the client cannot accept would break the stream, and every stream after it
            if (maxBatchBytes <= 0 || maxBatchBytes > maxPageBytes) {
                throw new PageTransportErrorException(fromUri(uri), "Expected a positive %s header of at most %s but got %s".formatted(TRINO_EXCHANGE_STREAM_MAX_BATCH_BYTES_HEADER, maxPageBytes, maxBatchBytes));
            }

            listener.onOpen(taskInstanceId, keepAliveIntervalMillis);
            ExchangeStreamFrameDecoder decoder = ExchangeStreamFrameDecoder.forProducerFrames(listener, dataIntegrityVerificationEnabled, maxPageBytes);
            return new BodyConsumer<>()
            {
                @Override
                public void accept(ByteBuffer content)
                {
                    decoder.decode(content);
                }

                @Override
                public Void complete()
                {
                    decoder.finish();
                    return null;
                }
            };
        }

        private static <T> T parseHeader(URI uri, ResponseMetadata response, HeaderName name, Function<String, T> parser)
        {
            String value = response.getHeader(name)
                    .orElseThrow(() -> new PageTransportErrorException(fromUri(uri), "Expected %s header".formatted(name)));
            try {
                return parser.apply(value);
            }
            catch (IllegalArgumentException e) {
                throw new PageTransportErrorException(fromUri(uri), "Expected a valid %s header but got %s".formatted(name, value), e);
            }
        }
    }
}
