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
package io.trino.client.spooling;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.client.ClientTypeSignature;
import io.trino.client.CloseableIterator;
import io.trino.client.Column;
import io.trino.client.OkHttpSegmentLoader;
import io.trino.client.QueryDataDecoder;
import io.trino.client.spooling.encoding.JsonQueryDataDecoder;
import mockwebserver3.Dispatcher;
import mockwebserver3.MockResponse;
import mockwebserver3.MockWebServer;
import mockwebserver3.RecordedRequest;
import mockwebserver3.SocketEffect;
import okhttp3.ConnectionPool;
import okhttp3.OkHttpClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.client.spooling.DataAttribute.ROWS_COUNT;
import static io.trino.client.spooling.DataAttribute.ROW_OFFSET;
import static io.trino.client.spooling.DataAttribute.SEGMENT_SIZE;
import static java.lang.Thread.State.TIMED_WAITING;
import static java.lang.Thread.State.WAITING;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@Timeout(value = 30, unit = SECONDS)
@Execution(SAME_THREAD) // Prefetching shares an executor and a memory budget across the JVM
class TestSegmentsIterator
{
    private static final QueryDataDecoder DECODER = new JsonQueryDataDecoder.Factory().create(
            ImmutableList.of(new Column("id", "integer", new ClientTypeSignature("integer"))),
            DataAttributes.empty(),
            false);
    private static final int SIZE = row(0).length;
    // More than any test reserves, so that only the number of concurrent prefetches limits them
    private static final long AMPLE_MEMORY = 1000L * SIZE;

    @Test
    void testCloseAbortsReaderOnAnotherThread()
            throws Exception
    {
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch aborted = new CountDownLatch(1);
        AtomicReference<Thread> closedBy = new AtomicReference<>();
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> {
            cancelHandler.accept(aborted::countDown);
            return new InputStream()
            {
                @Override
                public int read()
                        throws IOException
                {
                    reading.countDown();
                    await(aborted);
                    throw new IOException("aborted");
                }

                @Override
                public void close()
                {
                    closedBy.compareAndSet(null, Thread.currentThread());
                }
            };
        });
        SegmentsIterator iterator = withoutPrefetching(loader, ImmutableList.of(segment(0), segment(1)));

        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread reader = new Thread(() -> {
            try {
                iterator.next();
            }
            catch (Throwable t) {
                failure.set(t);
            }
        });
        reader.start();
        await(reading);

        iterator.close();
        reader.join(SECONDS.toMillis(10));
        assertThat(reader.isAlive()).isFalse();
        assertThat(failure.get()).hasRootCauseMessage("aborted");
        // The stream is never closed under the thread that reads it
        assertThat(closedBy.get()).isSameAs(reader);
        assertThat(loader.acknowledged).containsExactly(0, 1);
    }

    @Test
    void testCloseWhileReadingResponse()
            throws Exception
    {
        int rows = 1000;
        String body = IntStream.range(0, rows)
                .mapToObj(row -> "[" + row + "]")
                .collect(joining(",", "[", "]"));
        // Half of the body is sent, and the rest never follows
        long rowsSent = body.substring(0, body.length() / 2).chars().filter(character -> character == ']').count();

        List<String> acknowledged = new CopyOnWriteArrayList<>();
        ConnectionPool pool = new ConnectionPool();
        try (MockWebServer server = new MockWebServer();
                // The read must not time out by itself before the test does: only the close may end it
                OkHttpSegmentLoader loader = new OkHttpSegmentLoader(new OkHttpClient.Builder().connectionPool(pool).readTimeout(1, MINUTES).build())) {
            server.setDispatcher(new Dispatcher()
            {
                @Override
                public MockResponse dispatch(RecordedRequest request)
                {
                    if (request.getTarget().startsWith("/ack/")) {
                        acknowledged.add(request.getTarget());
                        return new MockResponse.Builder().build();
                    }
                    return new MockResponse.Builder().body(body).onResponseBody(SocketEffect.Stall.INSTANCE).build();
                }
            });
            server.start();
            SegmentsIterator iterator = withoutPrefetching(loader, ImmutableList.of(
                    segment(server.url("/").uri(), 0, rows, body.length()),
                    segment(server.url("/").uri(), 1, rows, body.length())));

            AtomicInteger rowsRead = new AtomicInteger();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread reader = new Thread(() -> {
                try {
                    while (iterator.hasNext()) {
                        iterator.next();
                        rowsRead.incrementAndGet();
                    }
                }
                catch (Throwable t) {
                    failure.set(t);
                }
            });
            reader.start();
            // Once the reader has used up what was sent, it waits for the response. The last row is decoded only with the one after it.
            while (rowsRead.get() < rowsSent - 1) {
                assertThat(reader.isAlive()).isTrue();
                Thread.onSpinWait();
            }

            iterator.close();
            reader.join(SECONDS.toMillis(10));
            assertThat(reader.isAlive()).isFalse();
            // The read is aborted, unless the close came just before the reader asked for the next row
            assertThat(failure.get()).isInstanceOfAny(UncheckedIOException.class, IllegalStateException.class);
            // Acknowledgements are sent in the background
            while (acknowledged.size() < 2 || pool.connectionCount() != pool.idleConnectionCount()) {
                Thread.onSpinWait();
            }
            assertThat(acknowledged).containsExactlyInAnyOrder("/ack/0", "/ack/1");
        }
        finally {
            pool.evictAll();
        }
    }

    @Test
    void testCloseWhileMovingToNextSegment()
            throws Exception
    {
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> rowStream(segment));
        AtomicReference<SegmentsIterator> iterator = new AtomicReference<>();
        AtomicReference<Thread> closer = new AtomicReference<>();
        // The inline segment is closed when the reader moves on from it, which is when the iterator gets closed as well
        QueryDataDecoder decoder = new QueryDataDecoder()
        {
            @Override
            public CloseableIterator<List<Object>> decode(InputStream input, DataAttributes segmentAttributes)
                    throws IOException
            {
                return DECODER.decode(input, segmentAttributes);
            }

            @Override
            public CloseableIterator<List<Object>> decode(byte[] input, DataAttributes segmentAttributes)
                    throws IOException
            {
                CloseableIterator<List<Object>> rows = DECODER.decode(input, segmentAttributes);
                return new CloseableIterator<>()
                {
                    @Override
                    public boolean hasNext()
                    {
                        return rows.hasNext();
                    }

                    @Override
                    public List<Object> next()
                    {
                        return rows.next();
                    }

                    @Override
                    public void close()
                            throws IOException
                    {
                        rows.close();
                        Thread thread = new Thread(() -> {
                            try {
                                iterator.get().close();
                            }
                            catch (IOException e) {
                                throw new UncheckedIOException(e);
                            }
                        });
                        closer.set(thread);
                        thread.start();
                        // The reader goes on only once the close waits for it
                        while (thread.getState() != WAITING) {
                            assertThat(thread.isAlive()).isTrue();
                            Thread.onSpinWait();
                        }
                    }
                };
            }

            @Override
            public String encoding()
            {
                return DECODER.encoding();
            }
        };
        Segment inline = Segment.inlined(row(0), DataAttributes.builder().set(ROW_OFFSET, 0L).set(ROWS_COUNT, 1L).build());
        iterator.set(new SegmentsIterator(loader, decoder, ImmutableList.of(inline, segment(1)), new SegmentPrefetcher(loader, 0, 0, new AtomicLong())));
        assertThat(iterator.get().next()).containsExactly(0);

        assertThatThrownBy(() -> iterator.get().hasNext())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Iterator is already closed");
        closer.get().join(SECONDS.toMillis(10));
        assertThat(closer.get().isAlive()).isFalse();
        // The segment that the reader was moving to is released without ever being loaded
        assertThat(loader.loaded).isEmpty();
        assertThat(loader.acknowledged).containsExactly(1);
    }

    @Test
    void testDoesNotLoadAfterClose()
            throws Exception
    {
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> rowStream(segment));
        SegmentsIterator iterator = withoutPrefetching(loader, ImmutableList.of(segment(0), segment(1)));
        assertThat(iterator.next()).containsExactly(0);

        iterator.close();
        assertThatThrownBy(iterator::hasNext)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Iterator is already closed");
        assertThat(loader.loaded).containsExactly(0);
        assertThat(loader.acknowledged).containsExactly(0, 1);

        iterator.close();
        assertThat(loader.acknowledged).containsExactly(0, 1);
    }

    @Test
    void testCloseContinuesWhenAcknowledgementFails()
    {
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> rowStream(segment))
        {
            @Override
            public void acknowledge(SpooledSegment segment)
            {
                super.acknowledge(segment);
                if (segmentId(segment) < 2) {
                    throw new IllegalStateException("acknowledgement failed");
                }
            }
        };
        SegmentsIterator iterator = withoutPrefetching(loader, ImmutableList.of(segment(0), segment(1), segment(2)));

        assertThatThrownBy(iterator::close)
                .isInstanceOf(IOException.class)
                .hasMessage("Could not close all segments")
                .satisfies(failure -> assertThat(failure.getSuppressed()).hasSize(2));
        assertThat(loader.acknowledged).containsExactly(0, 1, 2);
    }

    @Test
    void testPrefetchesInParallelAndKeepsOrder()
            throws Exception
    {
        // Each of the four segments after the first is held back until all four are being downloaded:
        // the one that is read next, and the three that may be prefetched behind it
        CountDownLatch started = new CountDownLatch(4);
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger maxInFlight = new AtomicInteger();
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> {
            maxInFlight.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
            try {
                int id = segmentId(segment);
                if (id >= 1 && id <= 4) {
                    started.countDown();
                    await(started);
                }
                return rowStream(segment);
            }
            finally {
                inFlight.decrementAndGet();
            }
        });
        AtomicLong reservedBytes = new AtomicLong();

        try (SegmentsIterator iterator = prefetching(loader, segments(6), 3, AMPLE_MEMORY, reservedBytes)) {
            // Nothing is downloaded before the first row is asked for
            assertThat(loader.loaded).isEmpty();
            assertThat(iterator.next()).containsExactly(0);
            // Reserved on the reading thread, so one prefetch too many shows whatever the timing
            assertThat(reservedBytes).hasValue(3L * SIZE);
            assertThat(ImmutableList.copyOf(iterator).stream().map(row -> row.get(0))).containsExactly(1, 2, 3, 4, 5);
            assertThat(reservedBytes).hasValue(0);
        }
        assertThat(maxInFlight.get()).isEqualTo(4);
        assertThat(loader.acknowledged).containsExactly(0, 1, 2, 3, 4, 5);
    }

    @Test
    void testReservesHalfOfBudgetAtMost()
            throws Exception
    {
        CountDownLatch started = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> {
            if (segmentId(segment) > 0) {
                started.countDown();
                await(release);
            }
            return rowStream(segment);
        });
        AtomicLong reservedBytes = new AtomicLong();

        try (SegmentsIterator iterator = prefetching(loader, segments(6), 5, 4L * SIZE, reservedBytes)) {
            assertThat(iterator.next()).containsExactly(0);
            await(started);
            // Five segments may be prefetched at once and four fit the budget, but a result set gets half of it
            assertThat(reservedBytes).hasValue(2L * SIZE);
            assertThat(loader.loaded).containsExactlyInAnyOrder(0, 1, 2);

            release.countDown();
            assertThat(ImmutableList.copyOf(iterator)).hasSize(5);
            assertThat(reservedBytes).hasValue(0);
        }
    }

    @Test
    void testPrefetchesSegmentLargerThanHalfOfBudget()
            throws Exception
    {
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> rowStream(segment));
        AtomicLong reservedBytes = new AtomicLong();

        try (SegmentsIterator iterator = prefetching(loader, segments(3), 5, SIZE, reservedBytes)) {
            assertThat(iterator.next()).containsExactly(0);
            // One segment at a time fits, and a result set may always prefetch one
            assertThat(reservedBytes).hasValue(SIZE);
            assertThat(ImmutableList.copyOf(iterator)).hasSize(2);
            assertThat(reservedBytes).hasValue(0);
        }
    }

    @Test
    void testDownloadsOnDemandWhatCannotBeReserved()
            throws Exception
    {
        URI server = URI.create("http://localhost/");
        List<Segment> segments = ImmutableList.of(
                segment(0),
                // No size is declared
                new SpooledSegment(server.resolve("/data/1"), server.resolve("/ack/1"), DataAttributes.builder().set(ROW_OFFSET, 1L).set(ROWS_COUNT, 1L).build(), ImmutableMap.of()),
                // More than the budget
                segment(server, 2, 1, SIZE),
                segment(3));
        List<Thread> loadedBy = new CopyOnWriteArrayList<>();
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> {
            loadedBy.add(Thread.currentThread());
            return rowStream(segment);
        });
        AtomicLong reservedBytes = new AtomicLong();

        try (SegmentsIterator iterator = prefetching(loader, segments, 5, SIZE - 1, reservedBytes)) {
            assertThat(ImmutableList.copyOf(iterator).stream().map(row -> row.get(0))).containsExactly(0, 1, 2, 3);
        }
        assertThat(loader.loaded).containsExactly(0, 1, 2, 3);
        assertThat(loadedBy).containsOnly(Thread.currentThread());
        assertThat(reservedBytes).hasValue(0);
    }

    @Test
    void testSharesBudgetAcrossResultSets()
            throws Exception
    {
        // A segment that takes the whole budget, which only the public constructor shares across the JVM
        int budget = (int) SegmentPrefetcher.defaultMaxMemoryBytes();
        List<Segment> segments = ImmutableList.of(segment(0), segment(URI.create("http://localhost/"), 1, 1, budget));
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        RecordingSegmentLoader first = new RecordingSegmentLoader((segment, cancelHandler) -> {
            if (segmentId(segment) == 1) {
                cancelHandler.accept(release::countDown);
                started.countDown();
                await(release);
                throw new IOException("cancelled");
            }
            return rowStream(segment);
        });
        RecordingSegmentLoader second = new RecordingSegmentLoader((segment, cancelHandler) -> rowStream(segment));

        try (SegmentsIterator firstIterator = new SegmentsIterator(first, DECODER, segments);
                SegmentsIterator secondIterator = new SegmentsIterator(second, DECODER, segments)) {
            assertThat(firstIterator.next()).containsExactly(0);
            await(started);
            assertThat(secondIterator.next()).containsExactly(0);
            assertThat(second.loaded).containsExactly(0);
        }

        // Closing gave the budget back
        CountDownLatch prefetched = new CountDownLatch(1);
        RecordingSegmentLoader third = new RecordingSegmentLoader((segment, cancelHandler) -> {
            if (segmentId(segment) == 1) {
                prefetched.countDown();
                throw new IOException("not downloaded");
            }
            return rowStream(segment);
        });
        try (SegmentsIterator iterator = new SegmentsIterator(third, DECODER, segments)) {
            assertThat(iterator.next()).containsExactly(0);
            await(prefetched);
        }
    }

    @Test
    void testCloseCancelsDownloads()
            throws Exception
    {
        String body = IntStream.range(0, 1000)
                .mapToObj(row -> "[" + row + "]")
                .collect(joining(",", "[", "]"));
        List<String> acknowledged = new CopyOnWriteArrayList<>();
        ConnectionPool pool = new ConnectionPool();
        AtomicLong reservedBytes = new AtomicLong();
        try (MockWebServer server = new MockWebServer();
                // The reads must not time out by themselves within the deadline below: only the cancel may free the connections
                OkHttpSegmentLoader loader = new OkHttpSegmentLoader(new OkHttpClient.Builder().connectionPool(pool).readTimeout(1, MINUTES).build())) {
            server.setDispatcher(new Dispatcher()
            {
                @Override
                public MockResponse dispatch(RecordedRequest request)
                {
                    if (request.getTarget().startsWith("/ack/")) {
                        acknowledged.add(request.getTarget());
                        return new MockResponse.Builder().build();
                    }
                    if (request.getTarget().equals("/data/0")) {
                        return new MockResponse.Builder().body(body).build();
                    }
                    // Half of the body is sent, and the rest never follows
                    return new MockResponse.Builder().body(body).onResponseBody(SocketEffect.Stall.INSTANCE).build();
                }
            });
            server.start();
            URI uri = server.url("/").uri();
            List<Segment> segments = IntStream.range(0, 4)
                    .mapToObj(id -> segment(uri, id, 1000, body.length()))
                    .collect(toImmutableList());

            SegmentsIterator iterator = prefetching(loader, segments, 3, 100L * body.length(), reservedBytes);
            assertThat(iterator.next()).containsExactly(0);
            // The first segment and the three prefetched ones
            for (int request = 0; request < 4; request++) {
                assertThat(server.takeRequest(10, SECONDS)).isNotNull();
            }
            assertThat(reservedBytes).hasValue(3L * body.length());

            iterator.close();
            assertThat(reservedBytes).hasValue(0);
            // Without the calls being cancelled, the connections stay in use until the read times out
            long deadline = System.nanoTime() + SECONDS.toNanos(10);
            while ((acknowledged.size() < 4 || pool.connectionCount() != pool.idleConnectionCount()) && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            assertThat(pool.connectionCount()).isEqualTo(pool.idleConnectionCount());
            assertThat(acknowledged).containsExactlyInAnyOrder("/ack/0", "/ack/1", "/ack/2", "/ack/3");
        }
        finally {
            pool.evictAll();
        }
    }

    @Test
    void testDownloadsSegmentTheExecutorHasNotStarted()
            throws Exception
    {
        // More downloads than the shared executor has threads, none of which finishes
        CountDownLatch release = new CountDownLatch(1);
        RecordingSegmentLoader blocked = new RecordingSegmentLoader((segment, cancelHandler) -> {
            if (segmentId(segment) > 0) {
                await(release);
            }
            return rowStream(segment);
        });
        List<Thread> loadedBy = new CopyOnWriteArrayList<>();
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> {
            loadedBy.add(Thread.currentThread());
            return rowStream(segment);
        });

        try (SegmentsIterator blockedIterator = prefetching(blocked, segments(66), 65, AMPLE_MEMORY, new AtomicLong());
                SegmentsIterator iterator = prefetching(loader, segments(2), 1, AMPLE_MEMORY, new AtomicLong())) {
            assertThat(blockedIterator.next()).containsExactly(0);
            // The second segment is queued behind those downloads, so the thread that waits for it downloads it
            assertThat(ImmutableList.copyOf(iterator).stream().map(row -> row.get(0))).containsExactly(0, 1);
            assertThat(loadedBy).containsOnly(Thread.currentThread());
        }
        finally {
            release.countDown();
        }
    }

    @Test
    void testInterruptWhileWaitingCancelsDownload()
            throws Exception
    {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch cancelled = new CountDownLatch(1);
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> {
            if (segmentId(segment) == 1) {
                cancelHandler.accept(cancelled::countDown);
                started.countDown();
                await(cancelled);
                throw new IOException("cancelled");
            }
            return rowStream(segment);
        });
        AtomicLong reservedBytes = new AtomicLong();
        SegmentsIterator iterator = prefetching(loader, segments(2), 1, AMPLE_MEMORY, reservedBytes);
        assertThat(iterator.next()).containsExactly(0);
        // Wait for the executor to start the download, so that the reader waits for it and does not download itself
        await(started);

        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicBoolean interrupted = new AtomicBoolean();
        Thread reader = new Thread(() -> {
            try {
                iterator.next();
            }
            catch (Throwable t) {
                failure.set(t);
                interrupted.set(Thread.currentThread().isInterrupted());
            }
        });
        reader.start();
        while (reader.getState() != WAITING) {
            Thread.onSpinWait();
        }
        reader.interrupt();
        reader.join(SECONDS.toMillis(10));

        assertThat(reader.isAlive()).isFalse();
        assertThat(failure.get())
                .isInstanceOf(UncheckedIOException.class)
                .hasMessageContaining("Interrupted while waiting for segment download");
        assertThat(interrupted).isTrue();
        await(cancelled);
        assertThat(reservedBytes).hasValue(0);
        assertThat(loader.acknowledged).containsExactly(0, 1);
        iterator.close();
    }

    @Test
    void testPrefetchesWhileSegmentIsRead()
            throws Exception
    {
        CountDownLatch nextStarted = new CountDownLatch(1);
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> {
            if (segmentId(segment) == 2) {
                nextStarted.countDown();
            }
            return rowStream(segment);
        });
        AtomicLong reservedBytes = new AtomicLong();

        // The budget fits three segments, so that a result set may reserve one
        try (SegmentsIterator iterator = prefetching(loader, segments(4), 5, 3L * SIZE, reservedBytes)) {
            assertThat(iterator.next()).containsExactly(0);
            assertThat(reservedBytes).hasValue(SIZE);
            assertThat(iterator.next()).containsExactly(1);
            // A segment is no longer counted once it is handed to the reader, so the one after it is downloaded before it is asked for
            await(nextStarted);
            assertThat(reservedBytes).hasValue(SIZE);
            assertThat(ImmutableList.copyOf(iterator)).hasSize(2);
            assertThat(reservedBytes).hasValue(0);
        }
    }

    @Test
    void testReleasesEverySegmentWhenDownloadFails()
            throws Exception
    {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch fail = new CountDownLatch(1);
        IOException downloadFailure = new IOException("download failed");
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> {
            if (segmentId(segment) == 1) {
                started.countDown();
                await(fail);
                throw downloadFailure;
            }
            return rowStream(segment);
        });
        AtomicLong reservedBytes = new AtomicLong();
        SegmentsIterator iterator = prefetching(loader, segments(4), 2, AMPLE_MEMORY, reservedBytes);
        assertThat(iterator.next()).containsExactly(0);
        // Wait for the executor to start the download, so that the reader waits for it
        await(started);

        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread reader = new Thread(() -> {
            try {
                iterator.next();
            }
            catch (Throwable t) {
                failure.set(t);
            }
        });
        reader.start();
        while (reader.getState() != WAITING) {
            Thread.onSpinWait();
        }
        fail.countDown();
        reader.join(SECONDS.toMillis(10));

        assertThat(reader.isAlive()).isFalse();
        assertThat(failure.get())
                .isInstanceOf(UncheckedIOException.class)
                .hasCause(downloadFailure);
        // The reader waited for the download to fail, so it is not tried again
        assertThat(loader.loaded).filteredOn(id -> id == 1).hasSize(1);
        // A failed iterator cannot be read again, so nothing is left for close() to release:
        // the failed segment and those behind it are acknowledged, so that they are removed from the storage
        assertThat(reservedBytes).hasValue(0);
        assertThat(loader.acknowledged).containsExactly(0, 1, 2, 3);
        iterator.close();
        assertThat(loader.acknowledged).containsExactly(0, 1, 2, 3);
    }

    @Test
    void testDownloadsOnDemandWhenPrefetchFailedEarlier()
            throws Exception
    {
        AtomicReference<Thread> failedOn = new AtomicReference<>();
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> {
            if (segmentId(segment) == 1 && failedOn.compareAndSet(null, Thread.currentThread())) {
                throw new IOException("storage unavailable");
            }
            return rowStream(segment);
        });

        try (SegmentsIterator iterator = prefetching(loader, segments(2), 1, AMPLE_MEMORY, new AtomicLong())) {
            assertThat(iterator.next()).containsExactly(0);
            awaitIdle(failedOn);
            // The fault may be long over by the time the segment is asked for
            assertThat(iterator.next()).containsExactly(1);
        }
        // The prefetch of the second segment may start before the first one is loaded
        assertThat(loader.loaded).containsExactlyInAnyOrder(0, 1, 1);
        assertThat(loader.acknowledged).containsExactly(0, 1);
    }

    @Test
    void testKeepsPrefetchFailureWhenOnDemandDownloadFails()
            throws Exception
    {
        AtomicReference<Thread> failedOn = new AtomicReference<>();
        IOException prefetchFailure = new IOException("storage unavailable");
        IOException onDemandFailure = new IOException("storage still unavailable");
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> {
            if (segmentId(segment) == 1) {
                throw failedOn.compareAndSet(null, Thread.currentThread()) ? prefetchFailure : onDemandFailure;
            }
            return rowStream(segment);
        });

        try (SegmentsIterator iterator = prefetching(loader, segments(2), 1, AMPLE_MEMORY, new AtomicLong())) {
            assertThat(iterator.next()).containsExactly(0);
            awaitIdle(failedOn);
            assertThatThrownBy(iterator::next)
                    .isInstanceOf(UncheckedIOException.class)
                    .hasCause(onDemandFailure);
            assertThat(onDemandFailure.getSuppressed()).containsExactly(prefetchFailure);
        }
    }

    @Test
    void testFailsWhenSegmentSizeDiffers()
            throws Exception
    {
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> {
            switch (segmentId(segment)) {
                case 1:
                    return new ByteArrayInputStream("[[1]".getBytes(UTF_8));
                case 2:
                    return new ByteArrayInputStream("[[2]] ".getBytes(UTF_8));
                default:
                    return rowStream(segment);
            }
        });
        AtomicLong reservedBytes = new AtomicLong();

        try (SegmentsIterator iterator = prefetching(loader, ImmutableList.of(segment(0), segment(1)), 1, AMPLE_MEMORY, reservedBytes)) {
            assertThat(iterator.next()).containsExactly(0);
            assertThatThrownBy(iterator::next).hasRootCauseMessage("Expected segment size %s bytes, got %s", SIZE, SIZE - 1);
            assertThat(reservedBytes).hasValue(0);
        }
        try (SegmentsIterator iterator = prefetching(loader, ImmutableList.of(segment(0), segment(2)), 1, AMPLE_MEMORY, reservedBytes)) {
            assertThat(iterator.next()).containsExactly(0);
            assertThatThrownBy(iterator::next).hasRootCauseMessage("Expected segment size %s bytes, got more", SIZE);
            assertThat(reservedBytes).hasValue(0);
        }
    }

    @Test
    void testFailsWhenDownloadedStreamCannotBeClosed()
            throws Exception
    {
        IOException closeFailure = new IOException("close failed");
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> {
            if (segmentId(segment) == 0) {
                return rowStream(segment);
            }
            return new ByteArrayInputStream(row(1))
            {
                @Override
                public void close()
                        throws IOException
                {
                    throw closeFailure;
                }
            };
        });
        AtomicLong reservedBytes = new AtomicLong();

        try (SegmentsIterator iterator = prefetching(loader, segments(2), 1, AMPLE_MEMORY, reservedBytes)) {
            assertThat(iterator.next()).containsExactly(0);
            // Otherwise the rows would be handed out with nothing reserved for them
            assertThatThrownBy(iterator::next).hasCause(closeFailure);
            assertThat(reservedBytes).hasValue(0);
        }
    }

    @Test
    void testDecodesPrefetchedSegmentFromArray()
            throws Exception
    {
        List<String> decoded = new ArrayList<>();
        QueryDataDecoder decoder = new QueryDataDecoder()
        {
            @Override
            public CloseableIterator<List<Object>> decode(InputStream input, DataAttributes segmentAttributes)
                    throws IOException
            {
                decoded.add("stream");
                return DECODER.decode(input, segmentAttributes);
            }

            @Override
            public CloseableIterator<List<Object>> decode(byte[] input, DataAttributes segmentAttributes)
                    throws IOException
            {
                decoded.add("array");
                return DECODER.decode(input, segmentAttributes);
            }

            @Override
            public String encoding()
            {
                return DECODER.encoding();
            }
        };
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> rowStream(segment));

        try (SegmentsIterator iterator = new SegmentsIterator(loader, decoder, segments(2), new SegmentPrefetcher(loader, 1, AMPLE_MEMORY, new AtomicLong()))) {
            assertThat(ImmutableList.copyOf(iterator)).hasSize(2);
        }
        assertThat(decoded).containsExactly("stream", "array");
    }

    @Test
    void testCloseWhileIteratingReleasesEverySegment()
            throws Exception
    {
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> rowStream(segment));
        AtomicLong reservedBytes = new AtomicLong();
        for (int run = 0; run < 200; run++) {
            loader.acknowledged.clear();
            SegmentsIterator iterator = prefetching(loader, segments(10), 3, AMPLE_MEMORY, reservedBytes);
            CountDownLatch reading = new CountDownLatch(1);
            Thread reader = new Thread(() -> {
                try {
                    while (iterator.hasNext()) {
                        iterator.next();
                        reading.countDown();
                    }
                }
                catch (RuntimeException e) {
                    // Closed while reading
                }
            });
            reader.start();
            await(reading);
            iterator.close();
            reader.join(SECONDS.toMillis(10));

            assertThat(reader.isAlive()).isFalse();
            assertThat(reservedBytes).hasValue(0);
            assertThat(loader.acknowledged).containsExactlyInAnyOrder(0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
        }
    }

    // Waits until the executor thread that ran a download is done with it, and waits for more work
    private static void awaitIdle(AtomicReference<Thread> thread)
    {
        while (thread.get() == null || thread.get().getState() != TIMED_WAITING) {
            Thread.onSpinWait();
        }
    }

    private static void await(CountDownLatch latch)
            throws InterruptedIOException
    {
        try {
            assertThat(latch.await(10, SECONDS)).isTrue();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException();
        }
    }

    private static SegmentsIterator withoutPrefetching(SegmentLoader loader, List<Segment> segments)
    {
        return new SegmentsIterator(loader, DECODER, segments, new SegmentPrefetcher(loader, 0, 0, new AtomicLong()));
    }

    private static SegmentsIterator prefetching(SegmentLoader loader, List<Segment> segments, int maxConcurrentPrefetches, long maxMemoryBytes, AtomicLong reservedBytes)
    {
        return new SegmentsIterator(loader, DECODER, segments, new SegmentPrefetcher(loader, maxConcurrentPrefetches, maxMemoryBytes, reservedBytes));
    }

    private static List<Segment> segments(int count)
    {
        return IntStream.range(0, count)
                .mapToObj(TestSegmentsIterator::segment)
                .collect(toImmutableList());
    }

    // A single row holding the id of the segment
    private static byte[] row(int id)
    {
        return ("[[" + id + "]]").getBytes(UTF_8);
    }

    private static InputStream rowStream(SpooledSegment segment)
    {
        return new ByteArrayInputStream(row(segmentId(segment)));
    }

    private static SpooledSegment segment(int id)
    {
        return segment(URI.create("http://localhost/"), id, 1, SIZE);
    }

    private static SpooledSegment segment(URI server, int id, long rows, int size)
    {
        return new SpooledSegment(
                server.resolve("/data/" + id),
                server.resolve("/ack/" + id),
                DataAttributes.builder()
                        .set(ROW_OFFSET, id * rows)
                        .set(ROWS_COUNT, rows)
                        .set(SEGMENT_SIZE, size)
                        .build(),
                ImmutableMap.of());
    }

    private static int segmentId(SpooledSegment segment)
    {
        return Integer.parseInt(segment.getDataUri().getPath().substring("/data/".length()));
    }

    private interface Load
    {
        InputStream load(SpooledSegment segment, Consumer<Runnable> cancelHandler)
                throws IOException;
    }

    private static class RecordingSegmentLoader
            implements SegmentLoader
    {
        private final Load load;
        private final List<Integer> loaded = new CopyOnWriteArrayList<>();
        private final List<Integer> acknowledged = new CopyOnWriteArrayList<>();

        public RecordingSegmentLoader(Load load)
        {
            this.load = requireNonNull(load, "load is null");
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
            loaded.add(segmentId(segment));
            return load.load(segment, cancelHandler);
        }

        @Override
        public void acknowledge(SpooledSegment segment)
        {
            acknowledged.add(segmentId(segment));
        }

        @Override
        public void close() {}
    }
}
