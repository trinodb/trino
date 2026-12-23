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
package io.trino.execution.buffer;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.execution.buffer.ExchangeStreamFrameDecoder.ChecksumVerificationException;
import io.trino.execution.buffer.ExchangeStreamFrameDecoder.ClientFrameListener;
import io.trino.execution.buffer.ExchangeStreamFrameDecoder.ProducerFrameListener;
import io.trino.execution.buffer.ExchangeStreamFrameDecoder.ProtocolViolationException;
import org.junit.jupiter.api.Test;

import java.io.EOFException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Function;

import static io.trino.execution.buffer.BufferTestUtils.createPage;
import static io.trino.execution.buffer.BufferTestUtils.serializePage;
import static io.trino.execution.buffer.ExchangeStreamFrames.BODY_LENGTH_OFFSET;
import static io.trino.execution.buffer.ExchangeStreamFrames.FLAGS_OFFSET;
import static io.trino.execution.buffer.ExchangeStreamFrames.FRAME_HEADER_SIZE;
import static io.trino.execution.buffer.ExchangeStreamFrames.MAX_STREAM_FAILED_MESSAGE_LENGTH;
import static io.trino.execution.buffer.ExchangeStreamFrames.PAGE_BATCH_HEADER_SIZE;
import static io.trino.execution.buffer.ExchangeStreamFrames.RESERVED_OFFSET;
import static io.trino.execution.buffer.ExchangeStreamFrames.TYPE_OFFSET;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeClose;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeComplete;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeGrant;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeKeepAlive;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeKeepAliveAck;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeNotify;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodePageBatch;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeStreamFailed;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_COMPRESSED_SIZE_OFFSET;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_HEADER_SIZE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestExchangeStreamFrames
{
    private static final int CLIENT_MAX_PAGE_BYTES = 1024 * 1024;
    private static final List<Slice> PAGES = ImmutableList.of(
            serializePage(createPage(1)),
            serializePage(createPage(100)),
            Slices.allocate(SERIALIZED_PAGE_HEADER_SIZE),
            serializePage(createPage(7)));

    private static final List<Frame> PRODUCER_FRAMES = ImmutableList.of(
            new Frame(ImmutableList.of(encodeNotify(3, 1024)), event("notify", 3L, 1024)),
            new Frame(encodePageBatch(5, PAGES, true), event("pageBatch", 5L, PAGES)),
            new Frame(encodePageBatch(9, ImmutableList.of(), true), event("pageBatch", 9L, ImmutableList.of())),
            new Frame(ImmutableList.of(encodeKeepAliveAck(9)), event("keepAliveAck")),
            new Frame(ImmutableList.of(encodeStreamFailed(9, 65536, "Task failed: \u00fcber")), event("streamFailed", 65536, "Task failed: \u00fcber")),
            new Frame(ImmutableList.of(encodeComplete(9)), event("complete", 9L)));

    private static final List<Frame> CLIENT_FRAMES = ImmutableList.of(
            new Frame(ImmutableList.of(encodeGrant(4, 1L << 40)), event("grant", 4L, 1L << 40)),
            new Frame(ImmutableList.of(encodeKeepAlive(4)), event("keepAlive", 4L)),
            new Frame(ImmutableList.of(encodeClose(7)), event("close", 7L)));

    @Test
    public void testRoundTrip()
    {
        // a page batch is written as its header followed by the pages themselves
        List<Slice> batch = PRODUCER_FRAMES.get(1).slices();
        for (int i = 0; i < PAGES.size(); i++) {
            assertThat(batch.get(i + 1)).isSameAs(PAGES.get(i));
        }

        assertRoundTrip(PRODUCER_FRAMES, listener -> ExchangeStreamFrameDecoder.forProducerFrames(listener, true, CLIENT_MAX_PAGE_BYTES));
        assertRoundTrip(CLIENT_FRAMES, ExchangeStreamFrameDecoder::forClientFrames);

        // a failure message is cut to the longest a frame carries, even in characters of three UTF-8 bytes
        String longMessage = "\u20ac".repeat(MAX_STREAM_FAILED_MESSAGE_LENGTH + 1);
        assertThat(decodeProducerFrames(encodeStreamFailed(9, 65536, longMessage).getBytes(), true))
                .containsExactly(event("streamFailed", 65536, longMessage.substring(0, MAX_STREAM_FAILED_MESSAGE_LENGTH)));
    }

    @Test
    public void testTruncatedStream()
    {
        byte[] stream = concatFrames(PRODUCER_FRAMES);
        List<Integer> frameEnds = new ArrayList<>(List.of(0));
        for (Frame frame : PRODUCER_FRAMES) {
            frameEnds.add(frameEnds.getLast() + frame.length());
        }
        for (int length = 0; length <= stream.length; length++) {
            RecordingListener listener = new RecordingListener();
            ExchangeStreamFrameDecoder decoder = ExchangeStreamFrameDecoder.forProducerFrames(listener, true, CLIENT_MAX_PAGE_BYTES);
            decoder.decode(ByteBuffer.wrap(stream, 0, length));
            int framesInPrefix = 0;
            while (framesInPrefix < PRODUCER_FRAMES.size() && frameEnds.get(framesInPrefix + 1) <= length) {
                framesInPrefix++;
            }
            assertThat(listener.events()).isEqualTo(PRODUCER_FRAMES.subList(0, framesInPrefix).stream().map(Frame::event).toList());
            if (frameEnds.contains(length)) {
                decoder.finish();
            }
            else {
                assertThatThrownBy(decoder::finish)
                        .isInstanceOf(UncheckedIOException.class)
                        .hasCauseInstanceOf(EOFException.class);
            }
        }
    }

    @Test
    public void testChecksumMismatch()
    {
        List<Slice> pages = PAGES.subList(0, 2);
        byte[] corrupted = concat(encodePageBatch(0, pages, true));
        corrupted[corrupted.length - 1] ^= 1;
        assertThatThrownBy(() -> decodeProducerFrames(corrupted, true))
                .isInstanceOf(ChecksumVerificationException.class)
                .hasMessageStartingWith("Data corruption, read checksum: ");

        // the producer and client must agree on whether data integrity is verified
        assertThatThrownBy(() -> decodeProducerFrames(concat(encodePageBatch(0, pages, false)), true))
                .isInstanceOf(ChecksumVerificationException.class)
                .hasMessageStartingWith("Data corruption, read checksum: ");
        assertThatThrownBy(() -> decodeProducerFrames(concat(encodePageBatch(0, pages, true)), false))
                .isInstanceOf(ChecksumVerificationException.class)
                .hasMessageStartingWith("Expected checksum to be NO_CHECKSUM");
        assertThat(decodeProducerFrames(concat(encodePageBatch(0, pages, false)), false))
                .containsExactly(event("pageBatch", 0L, pages));
    }

    @Test
    public void testInvalidFrame()
    {
        Slice batch = Slices.wrappedBuffer(concat(encodePageBatch(0, PAGES, true)));
        int batchBodyLength = batch.length() - FRAME_HEADER_SIZE;
        Slice streamFailed = encodeStreamFailed(0, 1, "failed");

        assertInvalidProducerFrames(withByte(encodeComplete(0), TYPE_OFFSET, 0x10), "Unexpected exchange stream frame type: 0x10");
        assertInvalidProducerFrames(withByte(encodeComplete(0), TYPE_OFFSET, 0xFF), "Unexpected exchange stream frame type: 0xff");
        assertInvalidProducerFrames(encodeGrant(0, 1), "Unexpected exchange stream frame type: 0x01");
        assertThatThrownBy(() -> ExchangeStreamFrameDecoder.forClientFrames(new RecordingListener()).decode(encodeComplete(0).toByteBuffer()))
                .isInstanceOf(ProtocolViolationException.class)
                .hasMessage("Unexpected exchange stream frame type: 0x13");
        assertThatThrownBy(() -> ExchangeStreamFrameDecoder.forClientFrames(new RecordingListener()).decode(withByte(encodeClose(0), TYPE_OFFSET, 0x04).toByteBuffer()))
                .isInstanceOf(ProtocolViolationException.class)
                .hasMessage("Unexpected exchange stream frame type: 0x04");
        assertInvalidProducerFrames(withByte(encodeComplete(0), FLAGS_OFFSET, 0x01), "Exchange stream frame type 0x13 has flags 0x01 and reserved bits 0x0000");
        assertInvalidProducerFrames(withByte(encodeComplete(0), RESERVED_OFFSET + 1, 0x01), "Exchange stream frame type 0x13 has flags 0x00 and reserved bits 0x0100");

        assertInvalidProducerFrames(withInt(encodeComplete(0), BODY_LENGTH_OFFSET, 1), "Invalid body length for exchange stream frame type 0x13: 1");
        assertThatThrownBy(() -> ExchangeStreamFrameDecoder.forClientFrames(new RecordingListener()).decode(withInt(encodeClose(0), BODY_LENGTH_OFFSET, 4).toByteBuffer()))
                .isInstanceOf(ProtocolViolationException.class)
                .hasMessage("Invalid body length for exchange stream frame type 0x03: 4");
        assertInvalidProducerFrames(withInt(encodeNotify(0, 1), BODY_LENGTH_OFFSET, 5), "Invalid body length for exchange stream frame type 0x11: 5");
        assertInvalidProducerFrames(withInt(batch, BODY_LENGTH_OFFSET, 11), "Invalid body length for exchange stream frame type 0x12: 11");
        assertInvalidProducerFrames(withInt(batch, BODY_LENGTH_OFFSET, -1), "Invalid body length for exchange stream frame type 0x12: -1");
        // a batch whose pages hold more than the client takes fails before a page of it is allocated
        assertInvalidProducerFrames(withInt(batch, BODY_LENGTH_OFFSET, PAGE_BATCH_HEADER_SIZE + CLIENT_MAX_PAGE_BYTES + 1), "Invalid body length for exchange stream frame type 0x12: " + (PAGE_BATCH_HEADER_SIZE + CLIENT_MAX_PAGE_BYTES + 1));
        assertInvalidProducerFrames(withInt(streamFailed, BODY_LENGTH_OFFSET, Integer.MAX_VALUE), "Invalid body length for exchange stream frame type 0x14: " + Integer.MAX_VALUE);

        // the pages of a batch must fill its body exactly
        assertInvalidProducerFrames(withInt(batch, BODY_LENGTH_OFFSET, batchBodyLength - 1), "Serialized page of ");
        assertInvalidProducerFrames(withInt(Slices.wrappedBuffer(concat(batch, Slices.allocate(1))), BODY_LENGTH_OFFSET, batchBodyLength + 1), "Exchange stream page batch of %s bytes has 1 bytes after its last page".formatted(batchBodyLength + 1));
        assertInvalidProducerFrames(withInt(batch, FRAME_HEADER_SIZE, PAGES.size() + 1), "Exchange stream page batch of %s bytes is too short for %s pages".formatted(batchBodyLength, PAGES.size() + 1));
        // a page count the body cannot hold fails with the batch header, before any page arrives
        assertInvalidProducerFrames(withInt(batch, FRAME_HEADER_SIZE, Integer.MAX_VALUE).slice(0, FRAME_HEADER_SIZE + PAGE_BATCH_HEADER_SIZE), "Exchange stream page batch of %s bytes is too short for %s pages".formatted(batchBodyLength, Integer.MAX_VALUE));
        assertInvalidProducerFrames(withInt(batch, FRAME_HEADER_SIZE + PAGE_BATCH_HEADER_SIZE + SERIALIZED_PAGE_COMPRESSED_SIZE_OFFSET, -1), "Invalid serialized page size: -1");
        assertInvalidProducerFrames(withInt(batch, FRAME_HEADER_SIZE, -1), "Invalid page count in exchange stream page batch: -1");
        assertInvalidProducerFrames(withInt(streamFailed, FRAME_HEADER_SIZE + Integer.BYTES, 5), "Invalid message length in exchange stream failure: 5");
    }

    private static void assertRoundTrip(List<Frame> frames, Function<RecordingListener, ExchangeStreamFrameDecoder> decoderFactory)
    {
        byte[] stream = concatFrames(frames);
        List<Event> expected = frames.stream().map(Frame::event).toList();
        // every split point, which cuts each header, page and frame body in two somewhere
        for (int split = 0; split <= stream.length; split++) {
            RecordingListener listener = new RecordingListener();
            ExchangeStreamFrameDecoder decoder = decoderFactory.apply(listener);
            decoder.decode(ByteBuffer.wrap(stream, 0, split));
            decoder.decode(ByteBuffer.wrap(stream, split, stream.length - split));
            decoder.finish();
            assertThat(listener.events()).isEqualTo(expected);
        }
        // and one byte at a time
        RecordingListener listener = new RecordingListener();
        ExchangeStreamFrameDecoder decoder = decoderFactory.apply(listener);
        for (int offset = 0; offset < stream.length; offset++) {
            decoder.decode(ByteBuffer.wrap(stream, offset, 1));
        }
        decoder.finish();
        assertThat(listener.events()).isEqualTo(expected);
    }

    private static void assertInvalidProducerFrames(Slice stream, String messagePrefix)
    {
        assertThatThrownBy(() -> decodeProducerFrames(stream.getBytes(), true))
                .isInstanceOf(ProtocolViolationException.class)
                .hasMessageStartingWith(messagePrefix);
    }

    private static List<Event> decodeProducerFrames(byte[] stream, boolean dataIntegrityVerificationEnabled)
    {
        RecordingListener listener = new RecordingListener();
        ExchangeStreamFrameDecoder decoder = ExchangeStreamFrameDecoder.forProducerFrames(listener, dataIntegrityVerificationEnabled, CLIENT_MAX_PAGE_BYTES);
        decoder.decode(ByteBuffer.wrap(stream));
        decoder.finish();
        return listener.events();
    }

    private static byte[] concatFrames(List<Frame> frames)
    {
        return concat(frames.stream()
                .flatMap(frame -> frame.slices().stream())
                .toArray(Slice[]::new));
    }

    private static byte[] concat(List<Slice> slices)
    {
        return concat(slices.toArray(Slice[]::new));
    }

    private static byte[] concat(Slice... slices)
    {
        DynamicSliceOutput output = new DynamicSliceOutput(1024);
        for (Slice slice : slices) {
            output.writeBytes(slice);
        }
        return output.slice().getBytes();
    }

    private static Slice withByte(Slice frame, int offset, int value)
    {
        Slice copy = Slices.wrappedBuffer(frame.getBytes());
        copy.setByte(offset, value);
        return copy;
    }

    private static Slice withInt(Slice frame, int offset, int value)
    {
        Slice copy = Slices.wrappedBuffer(frame.getBytes());
        copy.setInt(offset, value);
        return copy;
    }

    private static Event event(String type, Object... values)
    {
        return new Event(type, Arrays.asList(values));
    }

    private record Frame(List<Slice> slices, Event event)
    {
        public int length()
        {
            return slices.stream().mapToInt(Slice::length).sum();
        }
    }

    private record Event(String type, List<Object> values) {}

    private static class RecordingListener
            implements ProducerFrameListener, ClientFrameListener
    {
        private final List<Event> events = new ArrayList<>();

        @Override
        public void onNotify(long sequenceId, int nextPageBytes)
        {
            events.add(event("notify", sequenceId, nextPageBytes));
        }

        @Override
        public void onPageBatch(long startSequenceId, List<Slice> pages)
        {
            // each page is copied once, into an array of its own
            for (Slice page : pages) {
                assertThat(page.byteArrayOffset()).isZero();
                assertThat(page.byteArray()).hasSize(page.length());
            }
            events.add(event("pageBatch", startSequenceId, pages));
        }

        @Override
        public void onComplete(long finalSequenceId)
        {
            events.add(event("complete", finalSequenceId));
        }

        @Override
        public void onStreamFailed(int errorCode, String message)
        {
            events.add(event("streamFailed", errorCode, message));
        }

        @Override
        public void onKeepAliveAck()
        {
            events.add(event("keepAliveAck"));
        }

        @Override
        public void onGrant(long ackSequenceId, long grantedBytes)
        {
            events.add(event("grant", ackSequenceId, grantedBytes));
        }

        @Override
        public void onKeepAlive(long ackSequenceId)
        {
            events.add(event("keepAlive", ackSequenceId));
        }

        @Override
        public void onClose(long ackSequenceId)
        {
            events.add(event("close", ackSequenceId));
        }

        public List<Event> events()
        {
            return events;
        }
    }
}
