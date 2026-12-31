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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static io.trino.client.spooling.DataAttribute.ROWS_COUNT;
import static io.trino.client.spooling.DataAttribute.ROW_OFFSET;
import static io.trino.client.spooling.DataAttribute.SEGMENT_SIZE;
import static java.lang.Thread.State.WAITING;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(value = 30, unit = SECONDS)
class TestSegmentsIterator
{
    private static final QueryDataDecoder DECODER = new JsonQueryDataDecoder.Factory().create(
            ImmutableList.of(new Column("id", "integer", new ClientTypeSignature("integer"))),
            DataAttributes.empty(),
            false);
    private static final byte[] ROW = "[[1]]".getBytes(UTF_8);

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
        SegmentsIterator iterator = new SegmentsIterator(loader, DECODER, ImmutableList.of(segment(0), segment(1)));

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
            SegmentsIterator iterator = new SegmentsIterator(loader, DECODER, ImmutableList.of(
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
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> new ByteArrayInputStream(ROW));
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
        Segment inline = Segment.inlined(ROW, DataAttributes.builder().set(ROW_OFFSET, 0L).set(ROWS_COUNT, 1L).build());
        iterator.set(new SegmentsIterator(loader, decoder, ImmutableList.of(inline, segment(1))));
        assertThat(iterator.get().next()).containsExactly(1);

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
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> new ByteArrayInputStream(ROW));
        SegmentsIterator iterator = new SegmentsIterator(loader, DECODER, ImmutableList.of(segment(0), segment(1)));
        assertThat(iterator.next()).containsExactly(1);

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
        RecordingSegmentLoader loader = new RecordingSegmentLoader((segment, cancelHandler) -> new ByteArrayInputStream(ROW))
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
        SegmentsIterator iterator = new SegmentsIterator(loader, DECODER, ImmutableList.of(segment(0), segment(1), segment(2)));

        assertThatThrownBy(iterator::close)
                .isInstanceOf(IOException.class)
                .hasMessage("Could not close all segments")
                .satisfies(failure -> assertThat(failure.getSuppressed()).hasSize(2));
        assertThat(loader.acknowledged).containsExactly(0, 1, 2);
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

    private static SpooledSegment segment(int id)
    {
        return segment(URI.create("http://localhost/"), id, 1, ROW.length);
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
