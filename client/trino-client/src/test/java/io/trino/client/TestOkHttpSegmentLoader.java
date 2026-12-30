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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.client.spooling.DataAttributes;
import io.trino.client.spooling.SpooledSegment;
import mockwebserver3.Dispatcher;
import mockwebserver3.MockResponse;
import mockwebserver3.MockWebServer;
import mockwebserver3.RecordedRequest;
import mockwebserver3.SocketEffect;
import mockwebserver3.junit5.StartStop;
import okhttp3.Call;
import okhttp3.ConnectionPool;
import okhttp3.OkHttpClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLPeerUnverifiedException;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.net.ConnectException;
import java.net.ProtocolException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.net.HttpHeaders.CONTENT_LENGTH;
import static com.google.common.net.HttpHeaders.CONTENT_RANGE;
import static com.google.common.net.HttpHeaders.LOCATION;
import static com.google.common.net.HttpHeaders.RANGE;
import static com.google.common.net.HttpHeaders.RETRY_AFTER;
import static io.trino.client.spooling.DataAttribute.ROWS_COUNT;
import static io.trino.client.spooling.DataAttribute.ROW_OFFSET;
import static io.trino.client.spooling.DataAttribute.SEGMENT_SIZE;
import static java.lang.Thread.State.TIMED_WAITING;
import static java.net.HttpURLConnection.HTTP_BAD_GATEWAY;
import static java.net.HttpURLConnection.HTTP_BAD_REQUEST;
import static java.net.HttpURLConnection.HTTP_FORBIDDEN;
import static java.net.HttpURLConnection.HTTP_GATEWAY_TIMEOUT;
import static java.net.HttpURLConnection.HTTP_GONE;
import static java.net.HttpURLConnection.HTTP_INTERNAL_ERROR;
import static java.net.HttpURLConnection.HTTP_MOVED_TEMP;
import static java.net.HttpURLConnection.HTTP_NOT_FOUND;
import static java.net.HttpURLConnection.HTTP_OK;
import static java.net.HttpURLConnection.HTTP_PARTIAL;
import static java.net.HttpURLConnection.HTTP_UNAUTHORIZED;
import static java.net.HttpURLConnection.HTTP_UNAVAILABLE;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
@Timeout(value = 30, unit = SECONDS)
class TestOkHttpSegmentLoader
{
    private static final int HTTP_TOO_MANY_REQUESTS = 429;
    private static final int HTTP_RANGE_NOT_SATISFIABLE = 416;
    private static final String BODY = asciiPayload(32 * 1024);
    private static final byte[] PAYLOAD = BODY.getBytes(US_ASCII);
    private static final int CUT = 8 * 1024;

    @StartStop
    private final MockWebServer server = new MockWebServer();

    private ConnectionPool pool;
    private OkHttpClient client;

    @BeforeEach
    void setUp()
    {
        pool = new ConnectionPool(8, 5, MINUTES);
        client = new OkHttpClient.Builder().connectionPool(pool).build();
    }

    @AfterEach
    void tearDown()
    {
        try {
            // No connection is still in use. OkHttp also releases one when a body ends or fails,
            // so this does not show that every response was closed.
            assertThat(pool.connectionCount()).isEqualTo(pool.idleConnectionCount());
        }
        finally {
            pool.evictAll();
        }
    }

    @Test
    void testRetriesTransientHttpStatusCodes()
            throws Exception
    {
        server.enqueue(status(HTTP_TOO_MANY_REQUESTS));
        server.enqueue(status(HTTP_INTERNAL_ERROR));
        server.enqueue(status(HTTP_BAD_GATEWAY));
        server.enqueue(status(HTTP_UNAVAILABLE));
        server.enqueue(status(HTTP_GATEWAY_TIMEOUT));
        server.enqueue(whole());

        try (OkHttpSegmentLoader loader = newLoader(5, Duration.ofSeconds(10))) {
            assertThat(read(loader)).isEqualTo(PAYLOAD);
            assertThat(server.getRequestCount()).isEqualTo(6);
        }
    }

    @Test
    void testStopsRetryingAtMaxRetries()
    {
        server.enqueue(status(HTTP_UNAVAILABLE));
        server.enqueue(status(HTTP_UNAVAILABLE));
        server.enqueue(status(HTTP_UNAVAILABLE));
        server.enqueue(whole());

        try (OkHttpSegmentLoader loader = newLoader(2, Duration.ofSeconds(10))) {
            assertThatThrownBy(() -> read(loader))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("after 2 retries")
                    .hasMessageContaining("503");
            assertThat(server.getRequestCount()).isEqualTo(3);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {HTTP_BAD_REQUEST, HTTP_UNAUTHORIZED, HTTP_FORBIDDEN, HTTP_NOT_FOUND, HTTP_GONE})
    void testDoesNotRetryNonRetryableStatusCodes(int code)
    {
        server.enqueue(status(code));
        server.enqueue(whole());

        try (OkHttpSegmentLoader loader = newLoader(5, Duration.ofSeconds(10))) {
            assertThatThrownBy(() -> read(loader))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("with code " + code);
            assertThat(server.getRequestCount()).isEqualTo(1);
        }
    }

    @Test
    void testDoesNotRetryRedirectLoop()
    {
        server.setDispatcher(new Dispatcher()
        {
            @Override
            public MockResponse dispatch(RecordedRequest request)
            {
                return new MockResponse.Builder()
                        .code(HTTP_MOVED_TEMP)
                        .setHeader(LOCATION, server.url("/loop").toString())
                        .build();
            }
        });

        try (OkHttpSegmentLoader loader = newLoader(2, Duration.ofSeconds(10))) {
            assertThatThrownBy(() -> read(loader))
                    .isInstanceOf(IOException.class);
            // OkHttp follows up to 20 redirects per call, so more than 21 requests mean the call was retried
            assertThat(server.getRequestCount()).isEqualTo(21);
        }
    }

    @Test
    void testWaitsForRetryAfter()
            throws Exception
    {
        server.enqueue(new MockResponse.Builder().code(HTTP_TOO_MANY_REQUESTS).setHeader(RETRY_AFTER, "1").build());
        server.enqueue(whole());

        // The backoff alone is at most 10 ms
        try (OkHttpSegmentLoader loader = newLoader(2, Duration.ofSeconds(10))) {
            long start = System.nanoTime();
            assertThat(read(loader)).isEqualTo(PAYLOAD);
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThanOrEqualTo(Duration.ofSeconds(1));
            assertThat(server.getRequestCount()).isEqualTo(2);
        }
    }

    @Test
    void testStopsRetryingWhenRetryAfterExceedsRetryDuration()
    {
        // Both a number of seconds and a date are honoured in full, and neither fits the time left to retry
        server.enqueue(new MockResponse.Builder().code(HTTP_UNAVAILABLE).setHeader(RETRY_AFTER, "60").build());
        server.enqueue(new MockResponse.Builder()
                .code(HTTP_UNAVAILABLE)
                .setHeader(RETRY_AFTER, RFC_1123_DATE_TIME.format(ZonedDateTime.now().plusMinutes(1)))
                .build());

        try (OkHttpSegmentLoader loader = newLoader(5, Duration.ofSeconds(10))) {
            assertThatThrownBy(() -> read(loader)).hasMessageContaining("with code 503");
            assertThat(server.getRequestCount()).isEqualTo(1);
            assertThatThrownBy(() -> read(loader)).hasMessageContaining("with code 503");
            assertThat(server.getRequestCount()).isEqualTo(2);
        }
    }

    @Test
    void testStopsRetryingWhenNextBackoffExceedsRetryDuration()
    {
        server.enqueue(status(HTTP_UNAVAILABLE));
        server.enqueue(whole());

        try (OkHttpSegmentLoader loader = new OkHttpSegmentLoader(client, 10, Duration.ofMillis(40), Duration.ofMillis(40), Duration.ofMillis(20))) {
            assertThatThrownBy(() -> read(loader)).hasMessageContaining("with code 503");
            assertThat(server.getRequestCount()).isEqualTo(1);
        }
    }

    @Test
    void testRetryDurationStartsAtFirstFailure()
            throws Exception
    {
        Duration maxRetryDuration = Duration.ofMillis(200);
        server.enqueue(dropped());
        server.enqueue(remainder(PAYLOAD.length / 2));

        try (OkHttpSegmentLoader loader = newLoader(1, maxRetryDuration);
                InputStream stream = loader.load(segment(PAYLOAD.length))) {
            // A reader may pause for longer than the retry duration before the transfer fails
            assertThat(stream.read()).isEqualTo(PAYLOAD[0]);
            Thread.sleep(maxRetryDuration.multipliedBy(2).toMillis());
            assertThat(stream.readAllBytes()).isEqualTo(BODY.substring(1).getBytes(US_ASCII));
        }
        assertThat(server.getRequestCount()).isEqualTo(2);
    }

    @Test
    void testRetryCountStartsAtFirstFailure()
            throws Exception
    {
        // Each response ends early, and a single retry is allowed
        server.enqueue(cut(0, CUT));
        server.enqueue(cut(CUT, 2 * CUT));
        server.enqueue(remainder(2 * CUT));

        try (OkHttpSegmentLoader loader = newLoader(1, Duration.ofSeconds(10))) {
            assertThat(read(loader)).isEqualTo(PAYLOAD);
        }
        assertThat(server.takeRequest().getHeaders().get(RANGE)).isNull();
        assertThat(server.takeRequest().getHeaders().get(RANGE)).isEqualTo("bytes=" + CUT + "-");
        assertThat(server.takeRequest().getHeaders().get(RANGE)).isEqualTo("bytes=" + 2 * CUT + "-");
    }

    @Test
    void testResumesDroppedConnection()
            throws Exception
    {
        server.enqueue(dropped());
        server.enqueue(remainder(PAYLOAD.length / 2));

        try (OkHttpSegmentLoader loader = newLoader(3, Duration.ofSeconds(10))) {
            assertThat(read(loader)).isEqualTo(PAYLOAD);
        }
        assertThat(server.takeRequest().getHeaders().get(RANGE)).isNull();
        assertThat(server.takeRequest().getHeaders().get(RANGE)).isEqualTo("bytes=" + PAYLOAD.length / 2 + "-");
    }

    @ParameterizedTest
    @ValueSource(ints = {HTTP_BAD_REQUEST, HTTP_FORBIDDEN, HTTP_RANGE_NOT_SATISFIABLE})
    void testDownloadsWholeSegmentWhenRangeRejected(int code)
            throws Exception
    {
        server.enqueue(cut(0, CUT));
        server.enqueue(status(code));
        server.enqueue(whole());
        assertDownloadsWholeSegmentAfterRange();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            // Another start, another end, another total
            "bytes 0-32767/32768",
            "bytes 8192-32766/32768",
            "bytes 8192-32768/32769",
    })
    void testDownloadsWholeSegmentWhenAnotherRangeReturned(String contentRange)
            throws Exception
    {
        server.enqueue(cut(0, CUT));
        server.enqueue(new MockResponse.Builder()
                .code(HTTP_PARTIAL)
                .setHeader(CONTENT_RANGE, contentRange)
                .body(BODY)
                .build());
        server.enqueue(whole());
        assertDownloadsWholeSegmentAfterRange();
    }

    private void assertDownloadsWholeSegmentAfterRange()
            throws Exception
    {
        try (OkHttpSegmentLoader loader = newLoader(1, Duration.ofSeconds(10))) {
            assertThat(read(loader)).isEqualTo(PAYLOAD);
        }
        // The request without a range follows at once, and is not counted as a retry
        assertThat(server.takeRequest().getHeaders().get(RANGE)).isNull();
        assertThat(server.takeRequest().getHeaders().get(RANGE)).isEqualTo("bytes=" + CUT + "-");
        assertThat(server.takeRequest().getHeaders().get(RANGE)).isNull();
    }

    @Test
    void testSkipsToOffsetWhenRangeIgnored()
            throws Exception
    {
        server.enqueue(cut(0, CUT));
        server.enqueue(whole());

        try (OkHttpSegmentLoader loader = newLoader(1, Duration.ofSeconds(10))) {
            assertThat(read(loader)).isEqualTo(PAYLOAD);
        }
        assertThat(server.getRequestCount()).isEqualTo(2);
    }

    @Test
    void testFailsWhenWholeSegmentHasAnotherLength()
            throws Exception
    {
        // The range is ignored, and what comes back is not this segment
        server.enqueue(cut(0, CUT));
        server.enqueue(new MockResponse.Builder().code(HTTP_OK).body(BODY + "more").build());

        try (OkHttpSegmentLoader loader = newLoader(3, Duration.ofSeconds(10));
                InputStream stream = loader.load(segment(PAYLOAD.length))) {
            assertThat(stream.readNBytes(CUT)).isEqualTo(BODY.substring(0, CUT).getBytes(US_ASCII));
            assertThatThrownBy(stream::read)
                    .isInstanceOf(IOException.class)
                    .hasMessage("Expected segment size %s bytes, got %s", PAYLOAD.length, PAYLOAD.length + 4);
        }
        assertThat(server.getRequestCount()).isEqualTo(2);
    }

    @Test
    void testFailsOnPartialContentWithoutRange()
    {
        server.enqueue(new MockResponse.Builder()
                .code(HTTP_PARTIAL)
                .setHeader(CONTENT_RANGE, "bytes 0-" + (PAYLOAD.length - 1) + "/" + PAYLOAD.length)
                .body(BODY)
                .build());

        try (OkHttpSegmentLoader loader = newLoader(3, Duration.ofSeconds(10))) {
            assertThatThrownBy(() -> read(loader))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("with code 206");
            assertThat(server.getRequestCount()).isEqualTo(1);
        }
    }

    @Test
    void testFailsWhenSegmentExceedsDeclaredSize()
            throws Exception
    {
        server.enqueue(whole());
        // Without a length the excess shows only when it is read
        server.enqueue(new MockResponse.Builder().code(HTTP_OK).chunkedBody(BODY, 1024).build());

        try (OkHttpSegmentLoader loader = newLoader(3, Duration.ofSeconds(10))) {
            assertThatThrownBy(() -> loader.load(segment(PAYLOAD.length - 1)))
                    .isInstanceOf(IOException.class)
                    .hasMessage("Expected segment size %s bytes, got %s", PAYLOAD.length - 1, PAYLOAD.length);
            try (InputStream stream = loader.load(segment(PAYLOAD.length - 1))) {
                assertThatThrownBy(stream::readAllBytes)
                        .isInstanceOf(IOException.class)
                        .hasMessage("Expected segment size %s bytes, got more", PAYLOAD.length - 1);
            }
            assertThat(server.getRequestCount()).isEqualTo(2);
        }
    }

    @Test
    void testDoesNotRetryFailedResume()
            throws Exception
    {
        server.enqueue(cut(0, CUT));
        server.enqueue(status(HTTP_NOT_FOUND));
        server.enqueue(whole());

        try (OkHttpSegmentLoader loader = newLoader(3, Duration.ofSeconds(10));
                InputStream stream = loader.load(segment(PAYLOAD.length))) {
            assertThatThrownBy(stream::readAllBytes)
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("with code 404")
                    .satisfies(failure -> assertThat(failure.getSuppressed())
                            .singleElement()
                            .satisfies(first -> assertThat(first).hasMessage("Expected segment size %s bytes, got %s", PAYLOAD.length, CUT)));
            assertThatThrownBy(stream::read)
                    .isInstanceOf(IOException.class)
                    .hasMessage("Segment stream is closed");
        }
        assertThat(server.getRequestCount()).isEqualTo(2);
    }

    @Test
    void testCancelAbortsCall()
            throws Exception
    {
        // The second half of the body never arrives
        server.enqueue(new MockResponse.Builder().code(HTTP_OK).body(BODY).onResponseBody(SocketEffect.Stall.INSTANCE).build());

        List<Call> calls = new CopyOnWriteArrayList<>();
        Call.Factory callFactory = request -> {
            Call call = client.newCall(request);
            calls.add(call);
            return call;
        };
        AtomicReference<Runnable> cancel = new AtomicReference<>();
        try (OkHttpSegmentLoader loader = new OkHttpSegmentLoader(callFactory);
                InputStream stream = loader.load(segment(PAYLOAD.length), cancel::set)) {
            assertThat(stream.read()).isEqualTo(PAYLOAD[0]);
            cancel.get().run();
            // Cancelling the call is what wakes a reader blocked on the body
            assertThat(calls).singleElement().matches(Call::isCanceled);
            assertThatThrownBy(stream::read)
                    .isInstanceOf(IOException.class)
                    .hasMessage("Segment stream is closed");
        }
        assertThat(server.getRequestCount()).isEqualTo(1);
    }

    @Test
    void testCancelBeforeConnect()
    {
        server.enqueue(whole());

        try (OkHttpSegmentLoader loader = newLoader(3, Duration.ofSeconds(10))) {
            // The action is handed over before the request is made, and may be run at once
            assertThatThrownBy(() -> loader.load(segment(PAYLOAD.length), Runnable::run))
                    .isInstanceOf(IOException.class)
                    .hasMessage("Segment download was cancelled");
        }
        assertThat(server.getRequestCount()).isZero();
    }

    @Test
    void testCancelEndsWaitBeforeRetry()
            throws Exception
    {
        server.enqueue(status(HTTP_UNAVAILABLE));

        AtomicReference<Runnable> cancel = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Duration backoff = Duration.ofMinutes(1);
        try (OkHttpSegmentLoader loader = new OkHttpSegmentLoader(client, 3, backoff, backoff, Duration.ofMinutes(10))) {
            Thread thread = new Thread(() -> {
                try (InputStream ignored = loader.load(segment(PAYLOAD.length), cancel::set)) {
                    // Failure is expected
                }
                catch (Throwable e) {
                    failure.set(e);
                }
            });
            thread.start();
            // Once the request is answered, the wait before the retry is the only timed wait left for the loading thread
            server.takeRequest();
            while (thread.getState() != TIMED_WAITING) {
                assertThat(thread.isAlive()).isTrue();
                Thread.onSpinWait();
            }
            cancel.get().run();
            thread.join(SECONDS.toMillis(5));
            assertThat(thread.isAlive()).isFalse();
            assertThat(failure.get())
                    .isInstanceOf(IOException.class)
                    .hasMessage("Segment download was cancelled");
        }
        assertThat(server.getRequestCount()).isEqualTo(1);
    }

    @Test
    void testStopsRetryingWhenRetryDurationElapsed()
    {
        server.setDispatcher(new Dispatcher()
        {
            @Override
            public MockResponse dispatch(RecordedRequest request)
            {
                return status(HTTP_UNAVAILABLE);
            }
        });

        // Each wait is far shorter than the retry duration, which only the time that has passed can use up
        Duration backoff = Duration.ofMillis(20);
        try (OkHttpSegmentLoader loader = new OkHttpSegmentLoader(client, 1000, backoff, backoff, Duration.ofMillis(200))) {
            assertThatThrownBy(() -> read(loader)).hasMessageContaining("with code 503");
        }
        assertThat(server.getRequestCount()).isBetween(2, 40);
    }

    @Test
    void testRangeFallbackKeepsToRetryDuration()
            throws Exception
    {
        server.enqueue(cut(0, CUT));
        // The range is rejected only after the time to retry has passed
        server.enqueue(new MockResponse.Builder().code(HTTP_RANGE_NOT_SATISFIABLE).headersDelay(500, MILLISECONDS).build());
        server.enqueue(whole());

        try (OkHttpSegmentLoader loader = newLoader(3, Duration.ofMillis(100));
                InputStream stream = loader.load(segment(PAYLOAD.length))) {
            assertThatThrownBy(stream::readAllBytes)
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("Expected segment size %s bytes, got %s", PAYLOAD.length, CUT);
        }
        assertThat(server.getRequestCount()).isEqualTo(2);
    }

    @Test
    void testRetriesWhenSkippingFails()
            throws Exception
    {
        // The range is ignored, and the whole segment that comes instead breaks off before the offset to resume at
        server.enqueue(cut(0, 3 * CUT));
        server.enqueue(dropped());
        server.enqueue(whole());

        try (OkHttpSegmentLoader loader = newLoader(3, Duration.ofSeconds(10))) {
            assertThat(read(loader)).isEqualTo(PAYLOAD);
        }
        assertThat(server.getRequestCount()).isEqualTo(3);
    }

    @Test
    void testResumesSegmentWithoutDeclaredSize()
            throws Exception
    {
        SpooledSegment segment = new SpooledSegment(server.url("/data").uri(), server.url("/ack").uri(), DataAttributes.empty(), ImmutableMap.of());
        assertThat(segment.toString()).contains("size=null");

        // The size is learned from the first range, so a range that ends early is resumed as well
        int half = PAYLOAD.length / 2;
        server.enqueue(dropped());
        server.enqueue(cut(half, half + CUT));
        server.enqueue(remainder(half + CUT));

        try (OkHttpSegmentLoader loader = newLoader(1, Duration.ofSeconds(10));
                InputStream stream = loader.load(segment)) {
            assertThat(stream.readAllBytes()).isEqualTo(PAYLOAD);
        }
        assertThat(server.getRequestCount()).isEqualTo(3);
    }

    @Test
    void testDownloadsWholeSegmentWhenRangeEndsBeforeItStarts()
            throws Exception
    {
        SpooledSegment segment = new SpooledSegment(server.url("/data").uri(), server.url("/ack").uri(), DataAttributes.empty(), ImmutableMap.of());

        // Taken at its word, this range would make the half read so far the whole segment
        int half = PAYLOAD.length / 2;
        server.enqueue(dropped());
        server.enqueue(new MockResponse.Builder().code(HTTP_PARTIAL).setHeader(CONTENT_RANGE, "bytes " + half + "-" + (half - 1) + "/" + half).build());
        server.enqueue(whole());

        try (OkHttpSegmentLoader loader = newLoader(1, Duration.ofSeconds(10));
                InputStream stream = loader.load(segment)) {
            assertThat(stream.readAllBytes()).isEqualTo(PAYLOAD);
        }
        assertThat(server.getRequestCount()).isEqualTo(3);
    }

    @Test
    void testRetriesFailuresThatMayPass()
            throws Exception
    {
        SSLHandshakeException droppedHandshake = new SSLHandshakeException("Remote host terminated the handshake");
        droppedHandshake.initCause(new EOFException("SSL peer shut down incorrectly"));
        List<IOException> failures = ImmutableList.of(
                new SocketTimeoutException("timeout"),
                new InterruptedIOException("timeout"),
                new ConnectException("Connection refused"),
                new ProtocolException("unexpected end of stream"),
                droppedHandshake);
        for (IOException failure : failures) {
            server.enqueue(whole());
            AtomicInteger attempts = new AtomicInteger();
            try (OkHttpSegmentLoader loader = newLoader(failingFirst(failure, attempts), 1, Duration.ofSeconds(10))) {
                assertThat(read(loader)).as(failure.toString()).isEqualTo(PAYLOAD);
            }
            assertThat(attempts).as(failure.toString()).hasValue(2);
        }
    }

    @Test
    void testDoesNotRetryFailuresThatWouldRepeat()
    {
        List<IOException> failures = ImmutableList.of(
                new UnknownHostException("storage.invalid"),
                // A thread that was interrupted, unlike a timeout
                new InterruptedIOException("interrupted"),
                new ProtocolException("Too many follow-up requests: 21"),
                new SSLHandshakeException("PKIX path building failed"),
                new SSLPeerUnverifiedException("Hostname storage.invalid not verified"));
        for (IOException failure : failures) {
            AtomicInteger attempts = new AtomicInteger();
            try (OkHttpSegmentLoader loader = newLoader(failingFirst(failure, attempts), 3, Duration.ofSeconds(10))) {
                assertThatThrownBy(() -> read(loader)).as(failure.toString()).isSameAs(failure);
            }
            assertThat(attempts).as(failure.toString()).hasValue(1);
        }
        assertThat(server.getRequestCount()).isZero();
    }

    // Fails the first request before it is sent, as a connection that cannot be set up does
    private OkHttpClient failingFirst(IOException failure, AtomicInteger attempts)
    {
        return client.newBuilder()
                .addInterceptor(chain -> {
                    if (attempts.incrementAndGet() == 1) {
                        throw failure;
                    }
                    return chain.proceed(chain.request());
                })
                .build();
    }

    private OkHttpSegmentLoader newLoader(int maxRetries, Duration maxRetryDuration)
    {
        return newLoader(client, maxRetries, maxRetryDuration);
    }

    private static OkHttpSegmentLoader newLoader(OkHttpClient client, int maxRetries, Duration maxRetryDuration)
    {
        return new OkHttpSegmentLoader(client, maxRetries, Duration.ofMillis(1), Duration.ofMillis(10), maxRetryDuration);
    }

    private byte[] read(OkHttpSegmentLoader loader)
            throws IOException
    {
        try (InputStream stream = loader.load(segment(PAYLOAD.length))) {
            return stream.readAllBytes();
        }
    }

    private SpooledSegment segment(int segmentSize)
    {
        return new SpooledSegment(
                server.url("/data").uri(),
                server.url("/ack").uri(),
                DataAttributes.builder()
                        .set(SEGMENT_SIZE, segmentSize)
                        .set(ROWS_COUNT, 2L)
                        .set(ROW_OFFSET, 0L)
                        .build(),
                ImmutableMap.of());
    }

    private static MockResponse status(int code)
    {
        return new MockResponse.Builder().code(code).body("failed").build();
    }

    private static MockResponse whole()
    {
        return new MockResponse.Builder().code(HTTP_OK).body(BODY).build();
    }

    // The whole segment is promised, and the connection is closed halfway through
    private static MockResponse dropped()
    {
        return new MockResponse.Builder().code(HTTP_OK).body(BODY).onResponseBody(new SocketEffect.CloseSocket()).build();
    }

    // Ends before the segment does, without a length to tell
    private static MockResponse cut(int start, int end)
    {
        MockResponse.Builder response = new MockResponse.Builder().chunkedBody(BODY.substring(start, end), 1024);
        if (start == 0) {
            return response.code(HTTP_OK).build();
        }
        return response.code(HTTP_PARTIAL)
                .setHeader(CONTENT_RANGE, "bytes " + start + "-" + (PAYLOAD.length - 1) + "/" + PAYLOAD.length)
                .build();
    }

    private static MockResponse remainder(int start)
    {
        return new MockResponse.Builder()
                .code(HTTP_PARTIAL)
                .setHeader(CONTENT_RANGE, "bytes " + start + "-" + (PAYLOAD.length - 1) + "/" + PAYLOAD.length)
                .setHeader(CONTENT_LENGTH, PAYLOAD.length - start)
                .body(BODY.substring(start))
                .build();
    }

    private static String asciiPayload(int length)
    {
        StringBuilder builder = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            builder.append((char) ('a' + (i % 26)));
        }
        return builder.toString();
    }
}
