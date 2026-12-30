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

import com.google.common.base.VerifyException;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.client.CloseableIterator;
import io.trino.client.QueryDataDecoder;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.base.Throwables.throwIfInstanceOf;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static io.trino.client.spooling.DataAttribute.ROWS_COUNT;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestSpooledSegmentIterator
{
    private static final SpooledSegment SEGMENT = new SpooledSegment(
            URI.create("http://localhost/data"),
            URI.create("http://localhost/ack"),
            DataAttributes.builder().set(ROWS_COUNT, 1L).build(),
            ImmutableMap.of());

    @Test
    void testClosesStreamAndAcknowledgesSegmentWhenDecodingFails()
    {
        TrackingInputStream stream = new TrackingInputStream();
        RecordingSegmentLoader loader = new RecordingSegmentLoader(stream);
        IOException decodeFailure = new IOException("decode failed");

        SpooledSegmentIterator iterator = new SpooledSegmentIterator(SEGMENT, loader, failingDecoder(decodeFailure));

        assertThatThrownBy(iterator::load)
                .isInstanceOf(UncheckedIOException.class)
                .hasCause(decodeFailure);

        assertThat(stream.closed).isTrue();
        assertThat(loader.acknowledgedSegments).containsExactly(SEGMENT);

        assertThatThrownBy(iterator::load)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Iterator is already closed");
    }

    @Test
    void testSuppressesCloseFailureWhenDecodingFails()
    {
        IOException closeFailure = new IOException("close failed");
        TrackingInputStream stream = new TrackingInputStream(closeFailure);
        RecordingSegmentLoader loader = new RecordingSegmentLoader(stream);
        IOException decodeFailure = new IOException("decode failed");

        SpooledSegmentIterator iterator = new SpooledSegmentIterator(SEGMENT, loader, failingDecoder(decodeFailure));

        assertThatThrownBy(iterator::load)
                .isInstanceOf(UncheckedIOException.class)
                .cause()
                .isSameAs(decodeFailure)
                .satisfies(cause -> assertThat(cause.getSuppressed()).contains(closeFailure));
        assertThat(loader.acknowledgedSegments).containsExactly(SEGMENT);
    }

    @Test
    void testAcknowledgesSegmentWhenLoadFails()
            throws IOException
    {
        IOException loadFailure = new IOException("503 Service Unavailable");
        RecordingSegmentLoader loader = new RecordingSegmentLoader(loadFailure);

        SpooledSegmentIterator iterator = new SpooledSegmentIterator(SEGMENT, loader, unexpectedDecoder());

        assertThatThrownBy(iterator::load)
                .isInstanceOf(UncheckedIOException.class)
                .hasCause(loadFailure);
        // With the failure, and not only once the iterator is closed
        assertThat(loader.acknowledgedSegments).containsExactly(SEGMENT);

        iterator.close();
        assertThat(loader.acknowledgedSegments).containsExactly(SEGMENT);
    }

    @Test
    void testClosesStreamWhenDecoderThrowsUnchecked()
    {
        // Not only exceptions: a segment is released whatever stops its decoding
        for (Throwable decodeFailure : ImmutableList.of(new VerifyException("malformed payload"), new AssertionError("decoder bug"))) {
            TrackingInputStream stream = new TrackingInputStream();
            RecordingSegmentLoader loader = new RecordingSegmentLoader(stream);

            SpooledSegmentIterator iterator = new SpooledSegmentIterator(SEGMENT, loader, failingDecoder(decodeFailure));

            assertThatThrownBy(iterator::load)
                    .isSameAs(decodeFailure);

            assertThat(stream.closed).isTrue();
            assertThat(loader.acknowledgedSegments).containsExactly(SEGMENT);
        }
    }

    @Test
    void testClosesStreamAndAcknowledgesWhenIterationThrows()
    {
        for (Throwable iterationFailure : ImmutableList.of(new UncheckedIOException(new IOException("mid-segment failure")), new AssertionError("decoder bug"))) {
            TrackingInputStream stream = new TrackingInputStream();
            RecordingSegmentLoader loader = new RecordingSegmentLoader(stream);

            QueryDataDecoder decoder = new QueryDataDecoder()
            {
                @Override
                public CloseableIterator<List<Object>> decode(InputStream input, DataAttributes segmentAttributes)
                {
                    return new CloseableIterator<>()
                    {
                        @Override
                        public boolean hasNext()
                        {
                            return true;
                        }

                        @Override
                        public List<Object> next()
                        {
                            throwIfUnchecked(iterationFailure);
                            throw new AssertionError();
                        }

                        @Override
                        public void close() {}
                    };
                }

                @Override
                public String encoding()
                {
                    return "failing-iteration";
                }
            };

            SpooledSegmentIterator iterator = new SpooledSegmentIterator(SEGMENT, loader, decoder);
            assertThatThrownBy(iterator::next)
                    .isSameAs(iterationFailure);

            assertThat(stream.closed).isTrue();
            assertThat(loader.acknowledgedSegments).containsExactly(SEGMENT);
        }
    }

    @Test
    void testAcknowledgesUnreadSegmentOnExplicitCloseWithoutLoading()
            throws IOException
    {
        TrackingInputStream stream = new TrackingInputStream();
        RecordingSegmentLoader loader = new RecordingSegmentLoader(stream);

        try (SpooledSegmentIterator iterator = new SpooledSegmentIterator(SEGMENT, loader, unexpectedDecoder())) {
            assertThat(loader.acknowledgedSegments).isEmpty();
        }

        assertThat(loader.loadCalls.get()).isZero();
        assertThat(stream.closed).isFalse();
        assertThat(loader.acknowledgedSegments).containsExactly(SEGMENT);
    }

    private static QueryDataDecoder failingDecoder(Throwable failure)
    {
        return new QueryDataDecoder()
        {
            @Override
            public CloseableIterator<List<Object>> decode(InputStream input, DataAttributes segmentAttributes)
                    throws IOException
            {
                throwIfInstanceOf(failure, IOException.class);
                throwIfUnchecked(failure);
                throw new AssertionError(failure);
            }

            @Override
            public String encoding()
            {
                return "failing";
            }
        };
    }

    private static QueryDataDecoder unexpectedDecoder()
    {
        return new QueryDataDecoder()
        {
            @Override
            public CloseableIterator<List<Object>> decode(InputStream input, DataAttributes segmentAttributes)
            {
                throw new AssertionError("Decoder should not be invoked");
            }

            @Override
            public String encoding()
            {
                return "unexpected";
            }
        };
    }

    private static class RecordingSegmentLoader
            implements SegmentLoader
    {
        private final InputStream stream;
        private final IOException loadFailure;
        private final AtomicInteger loadCalls = new AtomicInteger();
        private final List<SpooledSegment> acknowledgedSegments = new ArrayList<>();

        private RecordingSegmentLoader(InputStream stream)
        {
            this.stream = requireNonNull(stream, "stream is null");
            this.loadFailure = null;
        }

        private RecordingSegmentLoader(IOException loadFailure)
        {
            this.stream = null;
            this.loadFailure = requireNonNull(loadFailure, "loadFailure is null");
        }

        @Override
        public InputStream load(SpooledSegment segment)
                throws IOException
        {
            loadCalls.incrementAndGet();
            if (loadFailure != null) {
                throw loadFailure;
            }
            return stream;
        }

        @Override
        public void acknowledge(SpooledSegment segment)
        {
            acknowledgedSegments.add(requireNonNull(segment, "segment is null"));
        }

        @Override
        public void close() {}
    }

    private static class TrackingInputStream
            extends InputStream
    {
        private final IOException closeFailure;
        private boolean closed;

        private TrackingInputStream()
        {
            this(null);
        }

        private TrackingInputStream(IOException closeFailure)
        {
            this.closeFailure = closeFailure;
        }

        @Override
        public int read()
        {
            return -1;
        }

        @Override
        public void close()
                throws IOException
        {
            closed = true;
            if (closeFailure != null) {
                throw closeFailure;
            }
        }
    }
}
