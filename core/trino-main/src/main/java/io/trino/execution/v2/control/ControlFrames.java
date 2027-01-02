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
package io.trino.execution.v2.control;

import io.trino.execution.TaskId;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static com.google.common.base.Preconditions.checkArgument;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;

/**
 * The binary envelope of the control session. Every frame has an eight byte header, the protocol
 * version, the frame type, flags and the payload length, followed by the payload. A payload is
 * at most {@link #MAX_PAYLOAD_BYTES}, so one large message cannot hold back the frames behind it on
 * the ordered stream. A larger message travels on its own request, and its frame carries only its
 * size and the id it was stored under, marked with {@link #FLAG_EXTERNAL}. See {@link ExternalPayload}.
 * <p>
 * The payload of a command frame starts with the task and the sequence of the command, ahead of
 * its body, so a worker hands the command to its task without decoding the body. See
 * {@link CommandPayload}.
 */
public final class ControlFrames
{
    public static final int PROTOCOL_VERSION = 1;
    public static final int HEADER_BYTES = 8;
    public static final int MAX_PAYLOAD_BYTES = 64 * 1024;

    // the message travels on its own request, and the frame has its size and id instead
    public static final int FLAG_EXTERNAL = 1;
    private static final int KNOWN_FLAGS = FLAG_EXTERNAL;

    // coordinator to worker
    public static final int CREATE_TASK = 1;
    public static final int UPDATE_TASK = 2;
    public static final int END_TASK = 3;
    public static final int RELEASE_TASK = 4;
    public static final int HEARTBEAT = 5;

    // worker to coordinator
    public static final int WELCOME = 64;
    public static final int TASK_STATUS = 65;
    public static final int TASK_FILTERS = 66;
    public static final int COMMAND_REJECTED = 67;
    public static final int HEARTBEAT_ACK = 68;

    private ControlFrames() {}

    public static boolean isCommand(int type)
    {
        return type == CREATE_TASK || type == UPDATE_TASK || type == END_TASK || type == RELEASE_TASK;
    }

    /**
     * Creates the id of a worker payload that is too large for a frame. The id names the task, so a
     * coordinator that cannot accept the payload knows which task to give up on.
     */
    public static String workerPayloadId(Optional<TaskId> taskId)
    {
        return taskId.map(id -> id + "_").orElse("") + UUID.randomUUID();
    }

    /**
     * The task named by the id of a worker payload, or empty for a welcome, which belongs to no task.
     */
    public static Optional<TaskId> workerPayloadTask(String payloadId)
    {
        // a query id has underscores, while the random part has none
        int separator = payloadId.lastIndexOf('_');
        return separator < 0 ? Optional.empty() : Optional.of(TaskId.valueOf(payloadId.substring(0, separator)));
    }

    public record Frame(int type, int flags, byte[] payload)
    {
        public Frame
        {
            checkArgument(type > 0 && type < 256, "Invalid frame type: %s", type);
            checkArgument(flags >= 0 && flags < 65536, "Invalid frame flags: %s", flags);
            requireNonNull(payload, "payload is null");
            checkArgument(payload.length <= MAX_PAYLOAD_BYTES, "Frame payload of %s bytes is larger than %s bytes", payload.length, MAX_PAYLOAD_BYTES);
        }

        public boolean isExternal()
        {
            return (flags & FLAG_EXTERNAL) != 0;
        }

        public int encodedSize()
        {
            return HEADER_BYTES + payload.length;
        }

        public ByteBuffer encode()
        {
            ByteBuffer buffer = ByteBuffer.allocate(encodedSize());
            writeTo(buffer);
            return buffer.flip();
        }

        public void writeTo(ByteBuffer buffer)
        {
            buffer.put((byte) PROTOCOL_VERSION);
            buffer.put((byte) type);
            buffer.putShort((short) flags);
            buffer.putInt(payload.length);
            buffer.put(payload);
        }
    }

    /**
     * Reads the next frame of a stream, or returns null at its end. A stream that ends inside a
     * frame is broken.
     */
    public static Frame readFrame(InputStream input)
            throws IOException
    {
        byte[] header = new byte[HEADER_BYTES];
        int read = input.readNBytes(header, 0, HEADER_BYTES);
        if (read == 0) {
            return null;
        }
        if (read < HEADER_BYTES) {
            throw new EOFException("Control stream ended inside a frame header");
        }
        ByteBuffer buffer = ByteBuffer.wrap(header);
        int length = parseHeader(buffer);
        byte[] payload = input.readNBytes(length);
        if (payload.length < length) {
            throw new EOFException("Control stream ended inside a frame payload");
        }
        return new Frame(header[1] & 0xFF, buffer.getShort(2) & 0xFFFF, payload);
    }

    private static int parseHeader(ByteBuffer header)
            throws IOException
    {
        int version = header.get(0) & 0xFF;
        if (version != PROTOCOL_VERSION) {
            throw new ControlProtocolException("Unsupported control frame version %s, this node supports version %s".formatted(version, PROTOCOL_VERSION));
        }
        int type = header.get(1) & 0xFF;
        if (type == 0) {
            throw new ControlProtocolException("Invalid control frame type 0");
        }
        int flags = header.getShort(2) & 0xFFFF;
        if ((flags & ~KNOWN_FLAGS) != 0) {
            throw new ControlProtocolException("Unsupported control frame flags %s".formatted(flags));
        }
        int length = header.getInt(4);
        // reject a length before allocating for it
        if (length < 0 || length > MAX_PAYLOAD_BYTES) {
            throw new ControlProtocolException("Control frame payload of %s bytes is not within 0 and %s bytes".formatted(length, MAX_PAYLOAD_BYTES));
        }
        return length;
    }

    /**
     * Assembles frames from the chunks of a stream as they arrive, which can split a frame anywhere.
     * Not thread safe; a stream delivers its chunks one at a time.
     */
    public static final class Decoder
    {
        private final ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
        private ByteBuffer payload;
        private int type;
        private int flags;

        public List<Frame> decode(ByteBuffer chunk)
                throws IOException
        {
            List<Frame> frames = new ArrayList<>();
            while (chunk.hasRemaining()) {
                if (payload == null) {
                    while (header.hasRemaining() && chunk.hasRemaining()) {
                        header.put(chunk.get());
                    }
                    if (header.hasRemaining()) {
                        break;
                    }
                    int length = parseHeader(header);
                    type = header.get(1) & 0xFF;
                    flags = header.getShort(2) & 0xFFFF;
                    payload = ByteBuffer.allocate(length);
                    header.clear();
                }
                int count = Math.min(payload.remaining(), chunk.remaining());
                payload.put(chunk.slice(chunk.position(), count));
                chunk.position(chunk.position() + count);
                if (!payload.hasRemaining()) {
                    frames.add(new Frame(type, flags, payload.array()));
                    payload = null;
                }
            }
            return frames;
        }

        public boolean isInsideFrame()
        {
            return payload != null || header.position() > 0;
        }
    }

    /**
     * The payload of a command frame. The body is the encoded command, or the {@link ExternalPayload}
     * that names it for an external frame.
     */
    public record CommandPayload(TaskId taskId, long sequence, byte[] body)
    {
        private static final int FIXED_BYTES = Short.BYTES + Long.BYTES;

        public CommandPayload
        {
            requireNonNull(taskId, "taskId is null");
            requireNonNull(body, "body is null");
        }

        public byte[] encode()
        {
            byte[] id = taskId.toString().getBytes(UTF_8);
            checkArgument(id.length <= 0xFFFF, "Task id is longer than %s bytes", 0xFFFF);
            return ByteBuffer.allocate(FIXED_BYTES + id.length + body.length)
                    .putShort((short) id.length)
                    .put(id)
                    .putLong(sequence)
                    .put(body)
                    .array();
        }

        /**
         * Reads the task and sequence of a command frame, which the worker needs to reject a command
         * whose body it cannot decode. A payload without them cannot be answered, so it breaks the stream.
         */
        public static CommandPayload decode(byte[] payload)
                throws ControlProtocolException
        {
            ByteBuffer buffer = ByteBuffer.wrap(payload);
            if (payload.length < FIXED_BYTES) {
                throw new ControlProtocolException("Control command of %s bytes is shorter than its header".formatted(payload.length));
            }
            int idLength = buffer.getShort(0) & 0xFFFF;
            int bodyOffset = FIXED_BYTES + idLength;
            if (payload.length < bodyOffset) {
                throw new ControlProtocolException("Control command of %s bytes is shorter than its task id".formatted(payload.length));
            }
            TaskId taskId;
            try {
                taskId = TaskId.valueOf(new String(payload, Short.BYTES, idLength, UTF_8));
            }
            catch (RuntimeException e) {
                throw new ControlProtocolException("Control command has an invalid task id");
            }
            return new CommandPayload(taskId, buffer.getLong(Short.BYTES + idLength), Arrays.copyOfRange(payload, bodyOffset, payload.length));
        }
    }

    /**
     * Stands in a frame for a message that travels on its own request: the size of the message in bytes,
     * so the receiver can plan for it before it fetches it, and the id it is stored under.
     */
    public record ExternalPayload(int size, String id)
    {
        public ExternalPayload
        {
            checkArgument(size >= 0, "size is negative: %s", size);
            requireNonNull(id, "id is null");
        }

        public byte[] encode()
        {
            byte[] id = this.id.getBytes(UTF_8);
            return ByteBuffer.allocate(Integer.BYTES + id.length)
                    .putInt(size)
                    .put(id)
                    .array();
        }

        public static ExternalPayload decode(byte[] body)
                throws ControlProtocolException
        {
            if (body.length < Integer.BYTES) {
                throw new ControlProtocolException("External control payload of %s bytes is shorter than its size field".formatted(body.length));
            }
            int size = ByteBuffer.wrap(body).getInt();
            if (size < 0) {
                throw new ControlProtocolException("External control payload has negative size %s".formatted(size));
            }
            return new ExternalPayload(size, new String(body, Integer.BYTES, body.length - Integer.BYTES, UTF_8));
        }
    }

    public static class ControlProtocolException
            extends IOException
    {
        public ControlProtocolException(String message)
        {
            super(message);
        }
    }
}
