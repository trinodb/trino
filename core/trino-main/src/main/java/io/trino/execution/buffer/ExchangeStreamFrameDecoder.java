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
import io.airlift.slice.Slice;
import io.airlift.slice.SliceInput;
import io.airlift.slice.Slices;
import jakarta.annotation.Nullable;

import java.io.EOFException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.execution.buffer.ExchangeStreamFrames.BODY_LENGTH_OFFSET;
import static io.trino.execution.buffer.ExchangeStreamFrames.CLOSE;
import static io.trino.execution.buffer.ExchangeStreamFrames.COMPLETE;
import static io.trino.execution.buffer.ExchangeStreamFrames.FLAGS_OFFSET;
import static io.trino.execution.buffer.ExchangeStreamFrames.FRAME_HEADER_SIZE;
import static io.trino.execution.buffer.ExchangeStreamFrames.GRANT;
import static io.trino.execution.buffer.ExchangeStreamFrames.GRANT_BODY_SIZE;
import static io.trino.execution.buffer.ExchangeStreamFrames.KEEPALIVE;
import static io.trino.execution.buffer.ExchangeStreamFrames.KEEPALIVE_ACK;
import static io.trino.execution.buffer.ExchangeStreamFrames.MAX_STREAM_FAILED_BODY_SIZE;
import static io.trino.execution.buffer.ExchangeStreamFrames.NOTIFY;
import static io.trino.execution.buffer.ExchangeStreamFrames.NOTIFY_BODY_SIZE;
import static io.trino.execution.buffer.ExchangeStreamFrames.PAGE_BATCH;
import static io.trino.execution.buffer.ExchangeStreamFrames.PAGE_BATCH_HEADER_SIZE;
import static io.trino.execution.buffer.ExchangeStreamFrames.RESERVED_OFFSET;
import static io.trino.execution.buffer.ExchangeStreamFrames.SEQUENCE_ID_OFFSET;
import static io.trino.execution.buffer.ExchangeStreamFrames.STREAM_FAILED;
import static io.trino.execution.buffer.ExchangeStreamFrames.STREAM_FAILED_HEADER_SIZE;
import static io.trino.execution.buffer.ExchangeStreamFrames.TYPE_OFFSET;
import static io.trino.execution.buffer.PagesSerdeUtil.NO_CHECKSUM;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_HEADER_SIZE;
import static io.trino.execution.buffer.PagesSerdeUtil.calculateChecksum;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/**
 * Decodes the frames of one direction of an exchange stream from body chunks of any size as they
 * arrive, and passes each frame to a listener once it is complete. Each page of a {@code PAGE_BATCH}
 * is copied once into its own array. A frame of a type the other side does not send, whose
 * length does not match its type, or that breaks the frame layout otherwise fails the stream
 * with a {@link ProtocolViolationException}.
 *
 * @see ExchangeStreamFrames
 */
public final class ExchangeStreamFrameDecoder
{
    /**
     * Receives the frames a producer sends.
     */
    public interface ProducerFrameListener
    {
        void onNotify(long sequenceId, int nextPageBytes);

        void onPageBatch(long startSequenceId, List<Slice> pages);

        void onComplete(long finalSequenceId);

        void onStreamFailed(int errorCode, String message);

        void onKeepAliveAck();
    }

    /**
     * Receives the frames a client sends.
     */
    interface ClientFrameListener
    {
        void onGrant(long ackSequenceId, long grantedBytes);

        void onKeepAlive(long ackSequenceId);

        void onClose(long ackSequenceId);
    }

    @Nullable
    private final ProducerFrameListener producerListener;
    @Nullable
    private final ClientFrameListener clientListener;
    private final boolean dataIntegrityVerificationEnabled;
    private final int maxPageBytes;

    private final byte[] frameHeader = new byte[FRAME_HEADER_SIZE];
    // holds the header of a page batch, or the body of a frame no larger
    private final byte[] smallBody = new byte[PAGE_BATCH_HEADER_SIZE];
    private final SerializedPageAssembler pageAssembler = new SerializedPageAssembler();
    private int position;

    private boolean frameHeaderRead;
    private byte frameType;
    private int bodyLength;
    private long sequenceId;
    @Nullable
    private byte[] frameBody;

    private boolean batchHeaderRead;
    private int pageCount;
    private long checksum;
    private int remainingPageBytes;
    @Nullable
    private ImmutableList.Builder<Slice> pages;
    private int pagesRead;

    /**
     * Creates a decoder for the frames a producer sends. The checksum of each page batch is
     * verified when data integrity verification is enabled, and must otherwise be
     * {@link PagesSerdeUtil#NO_CHECKSUM}, so nodes configured differently are detected.
     * A page batch whose pages hold more than {@code maxPageBytes}, the largest page the client
     * accepts, fails the stream before any of its pages is allocated, like a response longer than
     * the client's maximum content length.
     */
    public static ExchangeStreamFrameDecoder forProducerFrames(ProducerFrameListener listener, boolean dataIntegrityVerificationEnabled, int maxPageBytes)
    {
        checkArgument(maxPageBytes > 0, "maxPageBytes is not positive: %s", maxPageBytes);
        return new ExchangeStreamFrameDecoder(requireNonNull(listener, "listener is null"), null, dataIntegrityVerificationEnabled, maxPageBytes);
    }

    /**
     * Creates a decoder for the frames a client sends.
     */
    static ExchangeStreamFrameDecoder forClientFrames(ClientFrameListener listener)
    {
        return new ExchangeStreamFrameDecoder(null, requireNonNull(listener, "listener is null"), false, 0);
    }

    private ExchangeStreamFrameDecoder(@Nullable ProducerFrameListener producerListener, @Nullable ClientFrameListener clientListener, boolean dataIntegrityVerificationEnabled, int maxPageBytes)
    {
        this.producerListener = producerListener;
        this.clientListener = clientListener;
        this.dataIntegrityVerificationEnabled = dataIntegrityVerificationEnabled;
        this.maxPageBytes = maxPageBytes;
    }

    /**
     * Consumes all remaining bytes of the content, passing every frame it completes to the listener.
     */
    public void decode(ByteBuffer content)
    {
        requireNonNull(content, "content is null");
        while (content.hasRemaining()) {
            if (!frameHeaderRead) {
                if (fill(frameHeader, FRAME_HEADER_SIZE, content)) {
                    readFrameHeader();
                }
            }
            else if (frameType == PAGE_BATCH) {
                decodePageBatch(content);
            }
            else if (fill(frameBody, bodyLength, content)) {
                frameHeaderRead = false;
                dispatch(Slices.wrappedBuffer(frameBody, 0, bodyLength));
            }
        }
    }

    /**
     * Verifies the stream ended at a frame boundary.
     */
    public void finish()
    {
        if (frameHeaderRead || position > 0) {
            throw new UncheckedIOException(new EOFException("Exchange stream ended in the middle of a frame"));
        }
    }

    private void readFrameHeader()
    {
        Slice header = Slices.wrappedBuffer(frameHeader);
        frameType = header.getByte(TYPE_OFFSET);
        bodyLength = header.getInt(BODY_LENGTH_OFFSET);
        sequenceId = header.getLong(SEQUENCE_ID_OFFSET);
        if (!isExpectedType(frameType)) {
            throw new ProtocolViolationException("Unexpected exchange stream frame type: 0x%02x".formatted(frameType));
        }
        // no flags are defined yet, so a frame with any is from a newer or broken peer
        if (header.getByte(FLAGS_OFFSET) != 0 || header.getShort(RESERVED_OFFSET) != 0) {
            throw new ProtocolViolationException("Exchange stream frame type 0x%02x has flags 0x%02x and reserved bits 0x%04x".formatted(frameType, header.getByte(FLAGS_OFFSET), header.getShort(RESERVED_OFFSET)));
        }
        if (!isValidBodyLength(frameType, bodyLength)) {
            throw new ProtocolViolationException("Invalid body length for exchange stream frame type 0x%02x: %s".formatted(frameType, bodyLength));
        }

        if (frameType == PAGE_BATCH) {
            frameHeaderRead = true;
            batchHeaderRead = false;
        }
        else if (bodyLength == 0) {
            dispatch(Slices.EMPTY_SLICE);
        }
        else {
            frameHeaderRead = true;
            frameBody = bodyLength <= smallBody.length ? smallBody : new byte[bodyLength];
        }
    }

    private void decodePageBatch(ByteBuffer content)
    {
        if (!batchHeaderRead) {
            if (!fill(smallBody, PAGE_BATCH_HEADER_SIZE, content)) {
                return;
            }
            Slice header = Slices.wrappedBuffer(smallBody);
            pageCount = header.getInt(0);
            checksum = header.getLong(Integer.BYTES);
            if (pageCount < 0) {
                throw new ProtocolViolationException("Invalid page count in exchange stream page batch: " + pageCount);
            }
            remainingPageBytes = bodyLength - PAGE_BATCH_HEADER_SIZE;
            // every page has a header, so a count the body cannot hold fails before any page arrives, and bounds the list
            if (pageCount > remainingPageBytes / SERIALIZED_PAGE_HEADER_SIZE) {
                throw new ProtocolViolationException("Exchange stream page batch of %s bytes is too short for %s pages".formatted(bodyLength, pageCount));
            }
            pages = ImmutableList.builderWithExpectedSize(pageCount);
            pagesRead = 0;
            batchHeaderRead = true;
        }
        while (pagesRead < pageCount) {
            if (!pageAssembler.hasPartialPage() && remainingPageBytes < SERIALIZED_PAGE_HEADER_SIZE) {
                throw new ProtocolViolationException("Exchange stream page batch of %s bytes is too short for %s pages".formatted(bodyLength, pageCount));
            }
            Slice page;
            try {
                page = pageAssembler.read(content, this::reservePageBytes);
            }
            catch (IllegalStateException e) {
                // a serialized page header with an impossible size
                throw new ProtocolViolationException(e.getMessage());
            }
            if (page == null) {
                return;
            }
            pages.add(page);
            pagesRead++;
        }
        if (remainingPageBytes != 0) {
            throw new ProtocolViolationException("Exchange stream page batch of %s bytes has %s bytes after its last page".formatted(bodyLength, remainingPageBytes));
        }

        List<Slice> batch = pages.build();
        pages = null;
        frameHeaderRead = false;
        verifyChecksum(batch);
        producerListener.onPageBatch(sequenceId, batch);
    }

    private void reservePageBytes(int pageBytes)
    {
        if (pageBytes > remainingPageBytes) {
            throw new ProtocolViolationException("Serialized page of %s bytes exceeds the %s bytes left in the exchange stream page batch".formatted(pageBytes, remainingPageBytes));
        }
        remainingPageBytes -= pageBytes;
    }

    private void verifyChecksum(List<Slice> batch)
    {
        if (dataIntegrityVerificationEnabled) {
            long calculatedChecksum = calculateChecksum(batch);
            if (checksum != calculatedChecksum) {
                throw new ChecksumVerificationException("Data corruption, read checksum: 0x%08x, calculated checksum: 0x%08x".formatted(checksum, calculatedChecksum));
            }
        }
        else if (checksum != NO_CHECKSUM) {
            throw new ChecksumVerificationException("Expected checksum to be NO_CHECKSUM (0x%08x) but is 0x%08x".formatted(NO_CHECKSUM, checksum));
        }
    }

    private void dispatch(Slice body)
    {
        switch (frameType) {
            case GRANT -> clientListener.onGrant(sequenceId, body.getLong(0));
            case KEEPALIVE -> clientListener.onKeepAlive(sequenceId);
            case CLOSE -> clientListener.onClose(sequenceId);
            case NOTIFY -> producerListener.onNotify(sequenceId, body.getInt(0));
            case COMPLETE -> producerListener.onComplete(sequenceId);
            case STREAM_FAILED -> {
                SliceInput input = body.getInput();
                int errorCode = input.readInt();
                int messageLength = input.readInt();
                if (messageLength != input.available()) {
                    throw new ProtocolViolationException("Invalid message length in exchange stream failure: " + messageLength);
                }
                producerListener.onStreamFailed(errorCode, input.readSlice(messageLength).toStringUtf8());
            }
            case KEEPALIVE_ACK -> producerListener.onKeepAliveAck();
            default -> throw new ProtocolViolationException("Unexpected exchange stream frame type: 0x%02x".formatted(frameType));
        }
    }

    private boolean isExpectedType(byte type)
    {
        if (clientListener != null) {
            return type == GRANT || type == KEEPALIVE || type == CLOSE;
        }
        return type == NOTIFY || type == PAGE_BATCH || type == COMPLETE || type == STREAM_FAILED || type == KEEPALIVE_ACK;
    }

    private boolean isValidBodyLength(byte type, int bodyLength)
    {
        return switch (type) {
            case GRANT -> bodyLength == GRANT_BODY_SIZE;
            case NOTIFY -> bodyLength == NOTIFY_BODY_SIZE;
            case PAGE_BATCH -> bodyLength >= PAGE_BATCH_HEADER_SIZE && bodyLength - PAGE_BATCH_HEADER_SIZE <= maxPageBytes;
            case STREAM_FAILED -> bodyLength >= STREAM_FAILED_HEADER_SIZE && bodyLength <= MAX_STREAM_FAILED_BODY_SIZE;
            default -> bodyLength == 0;
        };
    }

    /**
     * Copies content into the target until it holds {@code length} bytes, and returns whether it does.
     */
    private boolean fill(byte[] target, int length, ByteBuffer content)
    {
        int count = min(content.remaining(), length - position);
        content.get(target, position, count);
        position += count;
        if (position < length) {
            return false;
        }
        position = 0;
        return true;
    }

    /**
     * A page batch whose checksum does not match its pages, or whose checksum shows the producer
     * verifies data integrity differently than the client.
     */
    public static class ChecksumVerificationException
            extends RuntimeException
    {
        public ChecksumVerificationException(String message)
        {
            super(requireNonNull(message, "message is null"));
        }
    }

    /**
     * Frames that break the protocol, which a broken or incompatible peer sends again on a new
     * stream, so the stream is not retried.
     */
    public static class ProtocolViolationException
            extends RuntimeException
    {
        public ProtocolViolationException(String message)
        {
            super(requireNonNull(message, "message is null"));
        }
    }
}
