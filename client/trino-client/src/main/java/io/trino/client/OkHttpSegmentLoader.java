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
package io.trino.client;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.io.ByteStreams;
import io.trino.client.spooling.SegmentLoader;
import io.trino.client.spooling.SpooledSegment;
import jakarta.annotation.Nullable;
import okhttp3.Call;
import okhttp3.Callback;
import okhttp3.Headers;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;

import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.net.ProtocolException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.net.HttpHeaders.ACCEPT_ENCODING;
import static com.google.common.net.HttpHeaders.CONTENT_RANGE;
import static com.google.common.net.HttpHeaders.RANGE;
import static com.google.common.net.HttpHeaders.RETRY_AFTER;
import static io.trino.client.spooling.DataAttribute.SEGMENT_SIZE;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.String.format;
import static java.net.HttpURLConnection.HTTP_BAD_REQUEST;
import static java.net.HttpURLConnection.HTTP_FORBIDDEN;
import static java.net.HttpURLConnection.HTTP_INTERNAL_ERROR;
import static java.net.HttpURLConnection.HTTP_PARTIAL;
import static java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

public class OkHttpSegmentLoader
        implements SegmentLoader
{
    private static final Logger logger = Logger.getLogger(SegmentLoader.class.getPackage().getName());

    private static final int DEFAULT_MAX_RETRIES = 5;
    private static final Duration DEFAULT_INITIAL_BACKOFF = Duration.ofMillis(100);
    private static final Duration DEFAULT_MAX_BACKOFF = Duration.ofSeconds(5);
    private static final Duration DEFAULT_MAX_RETRY_DURATION = Duration.ofSeconds(30);
    private static final int BACKOFF_SHIFT_CAP = 16;
    private static final int HTTP_TOO_MANY_REQUESTS = 429;
    private static final int HTTP_RANGE_NOT_SATISFIABLE = 416;
    private static final Pattern CONTENT_RANGE_PATTERN = Pattern.compile("bytes (\\d+)-(\\d+)/(\\d+)");

    private final Call.Factory callFactory;
    private final int maxRetries;
    private final long initialBackoffMillis;
    private final long maxBackoffMillis;
    private final long maxRetryDurationNanos;

    public OkHttpSegmentLoader()
    {
        this(new OkHttpClient());
    }

    public OkHttpSegmentLoader(Call.Factory callFactory)
    {
        this(callFactory, DEFAULT_MAX_RETRY_DURATION);
    }

    OkHttpSegmentLoader(Call.Factory callFactory, Duration maxRetryDuration)
    {
        this(callFactory, DEFAULT_MAX_RETRIES, DEFAULT_INITIAL_BACKOFF, DEFAULT_MAX_BACKOFF, maxRetryDuration);
    }

    @VisibleForTesting
    OkHttpSegmentLoader(
            Call.Factory callFactory,
            int maxRetries,
            Duration initialBackoff,
            Duration maxBackoff,
            Duration maxRetryDuration)
    {
        this.callFactory = requireNonNull(callFactory, "callFactory is null");
        requireNonNull(initialBackoff, "initialBackoff is null");
        requireNonNull(maxBackoff, "maxBackoff is null");
        requireNonNull(maxRetryDuration, "maxRetryDuration is null");
        checkArgument(maxRetries >= 0, "maxRetries must be non-negative: %s", maxRetries);
        checkArgument(!initialBackoff.isNegative(), "initialBackoff must be non-negative: %s", initialBackoff);
        checkArgument(maxBackoff.compareTo(initialBackoff) >= 0, "maxBackoff (%s) must be >= initialBackoff (%s)", maxBackoff, initialBackoff);
        checkArgument(!maxRetryDuration.isNegative(), "maxRetryDuration must be non-negative: %s", maxRetryDuration);
        this.maxRetries = maxRetries;
        this.initialBackoffMillis = initialBackoff.toMillis();
        this.maxBackoffMillis = maxBackoff.toMillis();
        this.maxRetryDurationNanos = maxRetryDuration.toNanos();
    }

    @Override
    public InputStream load(SpooledSegment segment)
            throws IOException
    {
        return load(segment, ignored -> {});
    }

    @Override
    public InputStream load(SpooledSegment segment, Consumer<Runnable> cancelHandler)
            throws IOException
    {
        requireNonNull(segment, "segment is null");
        requireNonNull(cancelHandler, "cancelHandler is null");
        RetryingSegmentInputStream stream = new RetryingSegmentInputStream(segment);
        cancelHandler.accept(stream::cancel);
        stream.connect();
        return stream;
    }

    private long backoffMillis(int retryAttempt, @Nullable String retryAfter)
    {
        long exponential = min(maxBackoffMillis, initialBackoffMillis << min(retryAttempt - 1, BACKOFF_SHIFT_CAP));
        long jittered = exponential / 2 + ThreadLocalRandom.current().nextLong(exponential / 2 + 1);
        return max(jittered, retryAfterMillis(retryAfter));
    }

    private static long retryAfterMillis(@Nullable String retryAfter)
    {
        if (retryAfter == null) {
            return 0;
        }
        try {
            return SECONDS.toMillis(Long.parseLong(retryAfter.trim()));
        }
        catch (NumberFormatException ignored) {
            // Not a number of seconds, so it must be a date
        }
        try {
            return Duration.between(ZonedDateTime.now(), ZonedDateTime.parse(retryAfter.trim(), RFC_1123_DATE_TIME)).toMillis();
        }
        catch (DateTimeParseException ignored) {
            return 0;
        }
    }

    // Returns the size of the whole segment when the range runs from the expected start to its end, or -1
    private static long contentRangeTotal(@Nullable String contentRange, long expectedStart, long expectedSize)
    {
        if (contentRange == null) {
            return -1;
        }
        Matcher matcher = CONTENT_RANGE_PATTERN.matcher(contentRange.trim());
        if (!matcher.matches()) {
            return -1;
        }
        try {
            long start = Long.parseLong(matcher.group(1));
            long end = Long.parseLong(matcher.group(2));
            long total = Long.parseLong(matcher.group(3));
            if (start != expectedStart || end < start || end != total - 1 || (expectedSize != -1 && total != expectedSize)) {
                return -1;
            }
            return total;
        }
        catch (NumberFormatException e) {
            return -1;
        }
    }

    private static boolean isRetryableStatusCode(int statusCode)
    {
        return statusCode == HTTP_TOO_MANY_REQUESTS || statusCode == HTTP_INTERNAL_ERROR || HttpStatusCodes.shouldRetry(statusCode);
    }

    private static boolean isRangeRejection(int statusCode)
    {
        return statusCode == HTTP_BAD_REQUEST || statusCode == HTTP_FORBIDDEN || statusCode == HTTP_RANGE_NOT_SATISFIABLE;
    }

    private static boolean isRetryableException(IOException exception)
    {
        for (Throwable current = exception; current != null; current = current.getCause()) {
            if (current instanceof UnknownHostException) {
                return false;
            }
            if (current instanceof SSLException) {
                // A handshake that the peer cut off is a dropped connection. Other failures,
                // such as a certificate that does not verify, would fail the same way again.
                return current instanceof SSLHandshakeException && current.getCause() instanceof EOFException;
            }
            if (current instanceof ProtocolException) {
                // OkHttp reports a truncated body with this message; other protocol errors, such as a redirect loop, would fail again
                String message = current.getMessage();
                return message != null && message.contains("unexpected end of stream");
            }
            if (current instanceof InterruptedIOException) {
                // A timeout of the socket or of OkHttp, which has no type of its own. Any other is an interrupted thread.
                if (current instanceof SocketTimeoutException) {
                    return true;
                }
                String message = current.getMessage();
                return message != null && message.contains("timeout");
            }
        }
        return true;
    }

    @Override
    public void acknowledge(SpooledSegment segment)
    {
        Request ackRequest = new Request.Builder()
                .get()
                .url(segment.getAckUri().toString())
                .headers(toHeaders(segment.getHeaders()))
                .build();

        callFactory.newCall(ackRequest).enqueue(new Callback()
        {
            @Override
            public void onFailure(Call call, IOException cause)
            {
                logger.log(Level.WARNING, "Could not acknowledge spooled segment", cause);
            }

            @Override
            public void onResponse(Call call, Response response)
            {
                response.close();
            }
        });
    }

    private static Headers toHeaders(Map<String, List<String>> headers)
    {
        Headers.Builder builder = new Headers.Builder();
        headers.forEach((key, values) -> values.forEach(value -> builder.add(key, value)));
        return builder.build();
    }

    @Override
    public void close()
    {
        if (callFactory instanceof OkHttpClient) {
            ((OkHttpClient) callFactory).dispatcher().executorService().shutdown();
        }
    }

    /**
     * Reads a segment, downloading it again from the current offset when the transfer fails.
     * Only {@link #cancel()} may run during a read; another thread may close the stream once reading has stopped.
     */
    private final class RetryingSegmentInputStream
            extends InputStream
    {
        private final SpooledSegment segment;
        private final byte[] singleByte = new byte[1];
        // Released on cancel, failure and close: no more requests are made, and the wait before a retry ends
        private final CountDownLatch done = new CountDownLatch(1);
        @Nullable
        private volatile Call activeCall;
        @Nullable
        private Response response;
        // The body of the response, kept so that it is not wrapped anew for every read
        @Nullable
        private InputStream body;
        private long bytesRead;
        // -1 until the size is known from the metadata or a Content-Range
        private long expectedSize;
        private boolean rangeSupported = true;
        // A stall runs from the first failed attempt until bytes are read again, and bounds the retries
        @Nullable
        private IOException stallFailure;
        private long stallStartNanos;
        private int stallRetries;

        public RetryingSegmentInputStream(SpooledSegment segment)
        {
            this.segment = requireNonNull(segment, "segment is null");
            this.expectedSize = segment.getMetadata().getOptional(SEGMENT_SIZE, Integer.class).orElse(-1);
        }

        public void cancel()
        {
            done.countDown();
            Call call = activeCall;
            if (call != null) {
                call.cancel();
            }
        }

        // Opens a response positioned at the current offset, unless one is open already
        public void connect()
                throws IOException
        {
            while (response == null) {
                boolean ranged = bytesRead > 0 && rangeSupported;
                Response candidate;
                try {
                    candidate = execute(ranged);
                }
                catch (IOException e) {
                    awaitRetry(e, null);
                    continue;
                }

                int code = candidate.code();
                if (ranged && code == HTTP_PARTIAL) {
                    long total = contentRangeTotal(candidate.header(CONTENT_RANGE), bytesRead, expectedSize);
                    if (total != -1) {
                        // For a segment without a declared size, this is what the rest of the download is checked against
                        expectedSize = total;
                        response = candidate;
                        body = candidate.body().byteStream();
                        return;
                    }
                }
                if (ranged && (code == HTTP_PARTIAL || isRangeRejection(code))) {
                    // Some servers reject a range on a pre-signed URL or answer with another one: download the whole segment instead
                    candidate.close();
                    rangeSupported = false;
                    if (System.nanoTime() - stallStartNanos >= maxRetryDurationNanos) {
                        // The request for the whole segment is one more attempt of the same stall
                        throw exhausted(stallFailure);
                    }
                    continue;
                }
                if (!candidate.isSuccessful() || code == HTTP_PARTIAL) {
                    candidate.close();
                    IOException failure = new IOException(format("Could not open segment for streaming, got error '%s' with code %d", candidate.message(), code));
                    if (!isRetryableStatusCode(code)) {
                        throw failed(failure);
                    }
                    awaitRetry(failure, candidate.header(RETRY_AFTER));
                    continue;
                }

                // The whole segment, of which the part that was read already is skipped
                long contentLength = candidate.body().contentLength();
                if (expectedSize != -1 && contentLength != -1 && contentLength != expectedSize) {
                    candidate.close();
                    throw failed(new IOException(format("Expected segment size %d bytes, got %d", expectedSize, contentLength)));
                }
                InputStream stream = candidate.body().byteStream();
                try {
                    ByteStreams.skipFully(stream, bytesRead);
                }
                catch (IOException e) {
                    candidate.close();
                    awaitRetry(e, null);
                    continue;
                }
                response = candidate;
                body = stream;
            }
        }

        private Response execute(boolean ranged)
                throws IOException
        {
            Request.Builder request = new Request.Builder()
                    .url(segment.getDataUri().toString())
                    .headers(toHeaders(segment.getHeaders()))
                    .addHeader(ACCEPT_ENCODING, "identity");
            if (ranged) {
                request.header(RANGE, "bytes=" + bytesRead + "-");
            }
            Call call = callFactory.newCall(request.build());
            activeCall = call;
            if (isDone()) {
                // The cancel may have run before this call was visible to it
                call.cancel();
            }
            return call.execute();
        }

        // Waits before the next attempt, or throws when the failure must not be retried
        private void awaitRetry(IOException failure, @Nullable String retryAfter)
                throws IOException
        {
            closeResponse();
            if (isDone()) {
                throw failed(new IOException("Segment download was cancelled", failure));
            }
            long now = System.nanoTime();
            if (stallFailure == null) {
                stallFailure = failure;
                stallStartNanos = now;
            }
            long delayMillis = backoffMillis(stallRetries + 1, retryAfter);
            if (!isRetryableException(failure)
                    || stallRetries >= maxRetries
                    || MILLISECONDS.toNanos(delayMillis) >= maxRetryDurationNanos - (now - stallStartNanos)) {
                throw exhausted(failure);
            }
            stallRetries++;
            logger.log(Level.FINE, () -> format("Retrying download of %s (attempt %d of %d, in %d ms): %s", segment, stallRetries, maxRetries, delayMillis, failure));
            try {
                if (done.await(delayMillis, MILLISECONDS)) {
                    throw failed(new IOException("Segment download was cancelled", failure));
                }
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                InterruptedIOException interrupted = new InterruptedIOException("Interrupted while retrying segment download");
                interrupted.initCause(e);
                throw failed(interrupted);
            }
        }

        // The failure to throw when a stall is not retried any further
        private IOException exhausted(IOException failure)
        {
            if (stallRetries == 0) {
                return failed(failure);
            }
            return failed(new IOException(format("Segment download failed after %d retries: %s", stallRetries, failure.getMessage()), failure));
        }

        // Prepares a failure to be thrown, keeping the failure that started the stall
        private IOException failed(IOException failure)
        {
            done.countDown();
            closeResponse();
            if (stallFailure != null && stallFailure != failure && stallFailure != failure.getCause()) {
                failure.addSuppressed(stallFailure);
            }
            return failure;
        }

        private boolean isDone()
        {
            return done.getCount() == 0;
        }

        @Override
        public int read()
                throws IOException
        {
            int read = read(singleByte, 0, 1);
            if (read == -1) {
                return -1;
            }
            return singleByte[0] & 0xFF;
        }

        @Override
        public int read(byte[] buffer, int offset, int length)
                throws IOException
        {
            if (isDone()) {
                throw new IOException("Segment stream is closed");
            }
            if (length == 0) {
                return 0;
            }

            while (true) {
                connect();
                int read;
                try {
                    read = body.read(buffer, offset, length);
                }
                catch (IOException e) {
                    awaitRetry(e, null);
                    continue;
                }
                if (read == -1) {
                    if (bytesRead < expectedSize) {
                        awaitRetry(new EOFException(format("Expected segment size %d bytes, got %d", expectedSize, bytesRead)), null);
                        continue;
                    }
                    return -1;
                }
                bytesRead += read;
                if (expectedSize != -1 && bytesRead > expectedSize) {
                    throw failed(new IOException(format("Expected segment size %d bytes, got more", expectedSize)));
                }
                stallFailure = null;
                stallRetries = 0;
                return read;
            }
        }

        private void closeResponse()
        {
            Response response = this.response;
            this.response = null;
            this.body = null;
            if (response != null) {
                response.close();
            }
        }

        @Override
        public void close()
        {
            done.countDown();
            closeResponse();
        }
    }
}
