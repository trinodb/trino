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
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.inject.Inject;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.Request;
import io.airlift.http.client.ResponseMetadata;
import io.airlift.http.client.ResponseTooLargeException;
import io.airlift.http.client.StreamingResponseHandler;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.execution.DynamicFilterConfig;
import io.trino.spi.type.TypeManager;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshotReference;

import java.net.URI;
import java.nio.ByteBuffer;
import java.util.Optional;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;

import static com.google.common.base.Throwables.getCausalChain;
import static com.google.common.util.concurrent.Futures.addCallback;
import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static io.airlift.http.client.HeaderNames.CONTENT_LENGTH;
import static io.airlift.http.client.HttpStatus.GONE;
import static io.airlift.http.client.HttpStatus.NOT_FOUND;
import static io.airlift.http.client.HttpStatus.OK;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.airlift.http.client.ResponseHandlerUtils.propagate;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/// Fetches the binary payloads of FINAL runtime constraint snapshots from the coordinator.
///
/// A payload is never larger than the Bloom filters of one join plus their header, so a reference to a larger one is refused
/// without a request, and a response is read only up to the size the reference names. A payload the coordinator no longer
/// holds fails at once, and other failures are retried a few times before the load fails. Each response is handled on the
/// exchange client's executor, so the payload is decoded, and the load's callers run, off the HTTP client's threads.
public class HttpRuntimeConstraintPayloadLoader
        implements RuntimeConstraintPayloadLoader
{
    // the header of a Bloom payload, which grows by 16 bytes per partition, so this covers tens of thousands of partitions
    private static final DataSize FRAMING_HEADROOM = DataSize.of(1, MEGABYTE);
    private static final int MAX_ATTEMPTS = 4;
    private static final Duration INITIAL_RETRY_DELAY = new Duration(100, MILLISECONDS);

    private final HttpClient httpClient;
    private final TypeManager typeManager;
    private final ScheduledExecutorService executor;
    private final long maxPayloadSizeInBytes;
    private final int maxAttempts;
    private final Duration initialRetryDelay;

    @Inject
    public HttpRuntimeConstraintPayloadLoader(
            @ForExchange HttpClient httpClient,
            TypeManager typeManager,
            @ForExchange ScheduledExecutorService executor,
            DynamicFilterConfig config)
    {
        this(httpClient,
                typeManager,
                executor,
                config.getBloomFilterMaxSize().toBytes() + FRAMING_HEADROOM.toBytes(),
                MAX_ATTEMPTS,
                INITIAL_RETRY_DELAY);
    }

    @VisibleForTesting
    HttpRuntimeConstraintPayloadLoader(
            HttpClient httpClient,
            TypeManager typeManager,
            ScheduledExecutorService executor,
            long maxPayloadSizeInBytes,
            int maxAttempts,
            Duration initialRetryDelay)
    {
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.executor = requireNonNull(executor, "executor is null");
        this.maxPayloadSizeInBytes = maxPayloadSizeInBytes;
        this.maxAttempts = maxAttempts;
        this.initialRetryDelay = requireNonNull(initialRetryDelay, "initialRetryDelay is null");
    }

    @Override
    public ListenableFuture<RuntimeConstraintPayload> load(RuntimeConstraintSnapshotReference reference)
    {
        URI location = reference.payloadLocation().orElseThrow(() -> new IllegalArgumentException("snapshot has no payload: " + reference));
        if (reference.payloadSizeInBytes() > maxPayloadSizeInBytes) {
            return immediateFailedFuture(new PayloadFetchException(
                    format("Runtime constraint payload of %s bytes exceeds the limit of %s bytes: %s", reference.payloadSizeInBytes(), maxPayloadSizeInBytes, location),
                    false));
        }
        SettableFuture<RuntimeConstraintPayload> payload = SettableFuture.create();
        fetch(location, toIntExact(reference.payloadSizeInBytes()), 1, payload);
        return payload;
    }

    private void fetch(URI location, int size, int attempt, SettableFuture<RuntimeConstraintPayload> payload)
    {
        if (payload.isDone()) {
            return;
        }
        Request request = prepareGet()
                .setUri(location)
                .build();
        ListenableFuture<Slice> response;
        try {
            response = httpClient.executeAsync(request, new PayloadResponseHandler(size));
        }
        catch (RuntimeException e) {
            payload.setException(e);
            return;
        }
        addCallback(response, new FutureCallback<>()
        {
            @Override
            public void onSuccess(Slice encoded)
            {
                try {
                    payload.set(PartitionedBloomPayload.decode(encoded, typeManager));
                }
                catch (RuntimeException e) {
                    payload.setException(e);
                }
            }

            @Override
            public void onFailure(Throwable failure)
            {
                if (attempt >= maxAttempts || !isRetryable(failure)) {
                    payload.setException(failure);
                    return;
                }
                long delayMillis = initialRetryDelay.toMillis() << (attempt - 1);
                try {
                    executor.schedule(() -> fetch(location, size, attempt + 1, payload), delayMillis, MILLISECONDS);
                }
                catch (RejectedExecutionException e) {
                    payload.setException(failure);
                }
            }
        }, executor);
    }

    private static boolean isRetryable(Throwable failure)
    {
        // the coordinator sends the same body again, so a response the HTTP client refuses as too large is not retried
        return getCausalChain(failure).stream()
                .noneMatch(cause -> cause instanceof ResponseTooLargeException || (cause instanceof PayloadFetchException exception && !exception.isRetryable()));
    }

    /// Reads a binary payload of the size its reference names, and rejects a response of any other size.
    private static class PayloadResponseHandler
            implements StreamingResponseHandler<Slice, RuntimeException>
    {
        private final int size;

        private PayloadResponseHandler(int size)
        {
            this.size = size;
        }

        @Override
        public Slice handleException(Request request, Exception exception)
        {
            throw propagate(request, exception);
        }

        @Override
        public BodyConsumer<Slice, RuntimeException> handleHeaders(Request request, ResponseMetadata response)
        {
            URI uri = request.getUri();
            int statusCode = response.getStatusCode();
            if (statusCode == NOT_FOUND.code() || statusCode == GONE.code()) {
                // the query finished, or the coordinator released the snapshot
                throw new PayloadFetchException("Runtime constraint payload is gone: " + uri, false);
            }
            if (statusCode != OK.code()) {
                throw new PayloadFetchException(format("Expected response code to be 200 fetching %s, but was %s", uri, statusCode), true);
            }
            Optional<String> contentLength = response.getHeader(CONTENT_LENGTH);
            if (contentLength.isPresent() && !contentLength.get().equals(Integer.toString(size))) {
                throw new PayloadFetchException(format("Runtime constraint payload %s has %s bytes, but expected %s", uri, contentLength.get(), size), false);
            }
            return new PayloadBodyConsumer(uri, size);
        }
    }

    private static class PayloadBodyConsumer
            implements StreamingResponseHandler.BodyConsumer<Slice, RuntimeException>
    {
        private final URI uri;
        private final byte[] payload;
        private int position;

        private PayloadBodyConsumer(URI uri, int size)
        {
            this.uri = requireNonNull(uri, "uri is null");
            this.payload = new byte[size];
        }

        @Override
        public void accept(ByteBuffer chunk)
        {
            int count = chunk.remaining();
            if (count > payload.length - position) {
                throw new PayloadFetchException(format("Runtime constraint payload %s is larger than %s bytes", uri, payload.length), false);
            }
            chunk.get(payload, position, count);
            position += count;
        }

        @Override
        public Slice complete()
        {
            if (position != payload.length) {
                throw new PayloadFetchException(format("Runtime constraint payload %s ended after %s of %s bytes", uri, position, payload.length), true);
            }
            return wrappedBuffer(payload);
        }
    }

    private static class PayloadFetchException
            extends RuntimeException
    {
        private final boolean retryable;

        private PayloadFetchException(String message, boolean retryable)
        {
            super(message);
            this.retryable = retryable;
        }

        public boolean isRetryable()
        {
            return retryable;
        }
    }
}
