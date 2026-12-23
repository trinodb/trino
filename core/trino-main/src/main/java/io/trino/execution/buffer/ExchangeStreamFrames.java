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
import io.airlift.slice.SliceOutput;
import io.airlift.slice.Slices;

import java.nio.ByteBuffer;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.execution.buffer.PagesSerdeUtil.NO_CHECKSUM;
import static io.trino.execution.buffer.PagesSerdeUtil.calculateChecksum;
import static java.lang.Math.toIntExact;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;

/**
 * Encodes the frames of an exchange stream. Both directions of a stream carry frames that start
 * with the same 16 byte little-endian header: the frame type (1 byte), flags (1 byte, zero),
 * reserved (2 bytes, zero), the body length (4 bytes) and a sequence id (8 bytes).
 * <p>
 * The client sends:
 * <ul>
 * <li>{@code GRANT(ackSequenceId, grantedBytes)}: acknowledges the pages before the sequence id,
 * and allows the producer to send pages until it has sent {@code grantedBytes} in total.</li>
 * <li>{@code KEEPALIVE(ackSequenceId)}: acknowledges, and shows the client is alive.</li>
 * <li>{@code CLOSE(ackSequenceId)}: the client needs no more pages. The client still deletes its
 * buffer afterward, since a {@code CLOSE} that acknowledges every page of a stream that sent
 * {@code COMPLETE} leaves the buffer in place.</li>
 * </ul>
 * The producer sends:
 * <ul>
 * <li>{@code NOTIFY(sequenceId, nextPageBytes)}: the page with the sequence id is ready, and its
 * {@code nextPageBytes} serialized bytes do not fit in the credit granted.</li>
 * <li>{@code PAGE_BATCH(startSequenceId, pageCount, checksum, pages)}: serialized pages, the first
 * of which has the sequence id, with their count and checksum as in a serialized pages response.</li>
 * <li>{@code COMPLETE(finalSequenceId)}: the buffer has no more pages.</li>
 * <li>{@code STREAM_FAILED(sequenceId, errorCode, message)}: the stream ends with an error, because
 * the producing task failed, or the client's frames broke the protocol, which the error code, a
 * Trino {@link io.trino.spi.ErrorCode#getCode() error code}, tells apart.</li>
 * <li>{@code KEEPALIVE_ACK(sequenceId)}: the producing task is alive.</li>
 * </ul>
 */
public final class ExchangeStreamFrames
{
    /**
     * The version of the frames, which the client sends when it opens a stream.
     */
    public static final int PROTOCOL_VERSION = 1;

    static final int FRAME_HEADER_SIZE = 16;
    static final int TYPE_OFFSET = 0;
    static final int FLAGS_OFFSET = 1;
    static final int RESERVED_OFFSET = 2;
    static final int BODY_LENGTH_OFFSET = 4;
    static final int SEQUENCE_ID_OFFSET = 8;

    public static final byte GRANT = 0x01;
    public static final byte KEEPALIVE = 0x02;
    public static final byte CLOSE = 0x03;
    static final byte NOTIFY = 0x11;
    static final byte PAGE_BATCH = 0x12;
    static final byte COMPLETE = 0x13;
    static final byte STREAM_FAILED = 0x14;
    static final byte KEEPALIVE_ACK = 0x15;

    static final int GRANT_BODY_SIZE = Long.BYTES;
    static final int NOTIFY_BODY_SIZE = Integer.BYTES;
    static final int PAGE_BATCH_HEADER_SIZE = Integer.BYTES + Long.BYTES;
    // the most the pages of one PAGE_BATCH can hold, which bounds the largest page a stream can carry
    public static final int MAX_PAGE_BYTES = Integer.MAX_VALUE - PAGE_BATCH_HEADER_SIZE;
    static final int STREAM_FAILED_HEADER_SIZE = Integer.BYTES + Integer.BYTES;
    // a UTF-16 char encodes to at most 3 bytes of UTF-8
    static final int MAX_STREAM_FAILED_MESSAGE_LENGTH = 16 * 1024;
    static final int MAX_STREAM_FAILED_BODY_SIZE = STREAM_FAILED_HEADER_SIZE + 3 * MAX_STREAM_FAILED_MESSAGE_LENGTH;

    private ExchangeStreamFrames() {}

    /**
     * Returns the type of the frame that starts at the position of the buffer.
     */
    public static byte frameType(ByteBuffer frame)
    {
        requireNonNull(frame, "frame is null");
        return frame.get(frame.position() + TYPE_OFFSET);
    }

    public static Slice encodeGrant(long ackSequenceId, long grantedBytes)
    {
        SliceOutput output = frame(GRANT, GRANT_BODY_SIZE, ackSequenceId);
        output.writeLong(grantedBytes);
        return output.slice();
    }

    public static Slice encodeKeepAlive(long ackSequenceId)
    {
        return frame(KEEPALIVE, 0, ackSequenceId).slice();
    }

    public static Slice encodeClose(long ackSequenceId)
    {
        return frame(CLOSE, 0, ackSequenceId).slice();
    }

    public static Slice encodeNotify(long sequenceId, int nextPageBytes)
    {
        SliceOutput output = frame(NOTIFY, NOTIFY_BODY_SIZE, sequenceId);
        output.writeInt(nextPageBytes);
        return output.slice();
    }

    /**
     * Returns the frame header followed by the pages themselves, so the frame can be
     * written without copying the pages.
     */
    public static List<Slice> encodePageBatch(long startSequenceId, List<Slice> pages, boolean dataIntegrityVerificationEnabled)
    {
        requireNonNull(pages, "pages is null");
        long pagesBytes = 0;
        for (Slice page : pages) {
            pagesBytes += page.length();
        }
        checkArgument(pagesBytes <= MAX_PAGE_BYTES, "pages of %s bytes do not fit in one frame", pagesBytes);
        SliceOutput output = frame(PAGE_BATCH, PAGE_BATCH_HEADER_SIZE, toIntExact(PAGE_BATCH_HEADER_SIZE + pagesBytes), startSequenceId);
        output.writeInt(pages.size());
        output.writeLong(dataIntegrityVerificationEnabled ? calculateChecksum(pages) : NO_CHECKSUM);
        return ImmutableList.<Slice>builderWithExpectedSize(pages.size() + 1)
                .add(output.slice())
                .addAll(pages)
                .build();
    }

    public static Slice encodeComplete(long finalSequenceId)
    {
        return frame(COMPLETE, 0, finalSequenceId).slice();
    }

    /**
     * Encodes the failure with its message cut to {@value #MAX_STREAM_FAILED_MESSAGE_LENGTH} characters.
     */
    public static Slice encodeStreamFailed(long sequenceId, int errorCode, String message)
    {
        requireNonNull(message, "message is null");
        if (message.length() > MAX_STREAM_FAILED_MESSAGE_LENGTH) {
            message = message.substring(0, MAX_STREAM_FAILED_MESSAGE_LENGTH);
        }
        byte[] utf8Message = message.getBytes(UTF_8);
        SliceOutput output = frame(STREAM_FAILED, STREAM_FAILED_HEADER_SIZE + utf8Message.length, sequenceId);
        output.writeInt(errorCode);
        output.writeInt(utf8Message.length);
        output.writeBytes(utf8Message);
        return output.slice();
    }

    public static Slice encodeKeepAliveAck(long sequenceId)
    {
        return frame(KEEPALIVE_ACK, 0, sequenceId).slice();
    }

    private static SliceOutput frame(byte type, int bodyLength, long sequenceId)
    {
        return frame(type, bodyLength, bodyLength, sequenceId);
    }

    /**
     * Returns an output holding the frame header, with room for {@code writtenBodyBytes} of the body.
     */
    private static SliceOutput frame(byte type, int writtenBodyBytes, int bodyLength, long sequenceId)
    {
        SliceOutput output = Slices.allocate(FRAME_HEADER_SIZE + writtenBodyBytes).getOutput();
        output.writeByte(type);
        output.writeByte(0);
        output.writeShort(0);
        output.writeInt(bodyLength);
        output.writeLong(sequenceId);
        return output;
    }
}
