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

import com.google.common.collect.ImmutableList;
import io.trino.execution.TaskId;
import io.trino.execution.v2.control.ControlFrames.CommandPayload;
import io.trino.execution.v2.control.ControlFrames.ControlProtocolException;
import io.trino.execution.v2.control.ControlFrames.Decoder;
import io.trino.execution.v2.control.ControlFrames.ExternalPayload;
import io.trino.execution.v2.control.ControlFrames.Frame;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import static io.trino.execution.v2.control.ControlFrames.FLAG_EXTERNAL;
import static io.trino.execution.v2.control.ControlFrames.HEADER_BYTES;
import static io.trino.execution.v2.control.ControlFrames.HEARTBEAT;
import static io.trino.execution.v2.control.ControlFrames.MAX_PAYLOAD_BYTES;
import static io.trino.execution.v2.control.ControlFrames.TASK_STATUS;
import static io.trino.execution.v2.control.ControlFrames.UPDATE_TASK;
import static io.trino.execution.v2.control.ControlFrames.readFrame;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestControlFrames
{
    private static final List<Frame> FRAMES = ImmutableList.of(
            new Frame(UPDATE_TASK, 0, "update".getBytes(UTF_8)),
            new Frame(HEARTBEAT, 0, new byte[0]),
            new Frame(TASK_STATUS, FLAG_EXTERNAL, new ExternalPayload(100_000, "payload-7").encode()),
            new Frame(TASK_STATUS, 0, new byte[MAX_PAYLOAD_BYTES]));

    @Test
    public void testDecodeFramesSplitAnywhere()
            throws IOException
    {
        byte[] stream = encode(FRAMES);
        // every split point up to the header of the large payload, then a sample of the large payload
        int smallFramesBytes = FRAMES.stream().limit(FRAMES.size() - 1).mapToInt(Frame::encodedSize).sum() + HEADER_BYTES;
        for (int split = 0; split <= stream.length; split += split <= smallFramesBytes ? 1 : 997) {
            Decoder decoder = new Decoder();
            List<Frame> frames = new ArrayList<>(decoder.decode(ByteBuffer.wrap(stream, 0, split)));
            frames.addAll(decoder.decode(ByteBuffer.wrap(stream, split, stream.length - split)));
            assertFrames(frames);
            assertThat(decoder.isInsideFrame()).isFalse();
        }
        // one byte at a time
        Decoder decoder = new Decoder();
        List<Frame> frames = new ArrayList<>();
        for (byte value : stream) {
            frames.addAll(decoder.decode(ByteBuffer.wrap(new byte[] {value})));
        }
        assertFrames(frames);
    }

    @Test
    public void testReadFramesFromStream()
            throws IOException
    {
        InputStream input = new ByteArrayInputStream(encode(FRAMES));
        List<Frame> frames = new ArrayList<>();
        for (Frame frame = readFrame(input); frame != null; frame = readFrame(input)) {
            frames.add(frame);
        }
        assertFrames(frames);

        byte[] truncated = encode(ImmutableList.of(new Frame(UPDATE_TASK, 0, "update".getBytes(UTF_8))));
        assertThatThrownBy(() -> readFrame(new ByteArrayInputStream(truncated, 0, truncated.length - 1)))
                .isInstanceOf(EOFException.class);
        assertThatThrownBy(() -> readFrame(new ByteArrayInputStream(truncated, 0, 3)))
                .isInstanceOf(EOFException.class);
    }

    @Test
    public void testRejectInvalidHeaders()
    {
        // a length beyond the limit is rejected before anything is allocated for it
        ByteBuffer oversized = ByteBuffer.allocate(8).put((byte) 1).put((byte) UPDATE_TASK).putShort((short) 0).putInt(MAX_PAYLOAD_BYTES + 1).flip();
        assertThatThrownBy(() -> new Decoder().decode(oversized))
                .isInstanceOf(ControlProtocolException.class)
                .hasMessageContaining("is not within 0 and");

        ByteBuffer version = ByteBuffer.allocate(8).put((byte) 2).put((byte) UPDATE_TASK).putShort((short) 0).putInt(0).flip();
        assertThatThrownBy(() -> new Decoder().decode(version))
                .isInstanceOf(ControlProtocolException.class)
                .hasMessageContaining("Unsupported control frame version 2");

        ByteBuffer type = ByteBuffer.allocate(8).put((byte) 1).put((byte) 0).putShort((short) 0).putInt(0).flip();
        assertThatThrownBy(() -> readFrame(new ByteArrayInputStream(type.array())))
                .isInstanceOf(ControlProtocolException.class)
                .hasMessageContaining("Invalid control frame type 0");

        ByteBuffer flags = ByteBuffer.allocate(8).put((byte) 1).put((byte) UPDATE_TASK).putShort((short) 2).putInt(0).flip();
        assertThatThrownBy(() -> new Decoder().decode(flags))
                .isInstanceOf(ControlProtocolException.class)
                .hasMessageContaining("Unsupported control frame flags 2");
    }

    @Test
    public void testCommandAndExternalPayload()
            throws IOException
    {
        // the task and sequence are read without the body, so a body that cannot be decoded is answered for its task
        TaskId taskId = TaskId.valueOf("query.1.2.0");
        byte[] encoded = new CommandPayload(taskId, 7, "not json".getBytes(UTF_8)).encode();
        CommandPayload decoded = CommandPayload.decode(encoded);
        assertThat(decoded.taskId()).isEqualTo(taskId);
        assertThat(decoded.sequence()).isEqualTo(7);
        assertThat(decoded.body()).isEqualTo("not json".getBytes(UTF_8));

        assertThatThrownBy(() -> CommandPayload.decode(new byte[] {0, 40, 0, 0, 0, 0, 0, 0, 0, 0}))
                .isInstanceOf(ControlProtocolException.class)
                .hasMessageContaining("shorter than its task id");
        byte[] badTaskId = new CommandPayload(taskId, 7, new byte[0]).encode();
        badTaskId[2] = '!';
        assertThatThrownBy(() -> CommandPayload.decode(badTaskId))
                .isInstanceOf(ControlProtocolException.class)
                .hasMessageContaining("invalid task id");

        ExternalPayload external = new ExternalPayload(Integer.MAX_VALUE, "query.1.2.0_7");
        assertThat(ExternalPayload.decode(external.encode())).isEqualTo(external);
        assertThatThrownBy(() -> ExternalPayload.decode(new byte[3]))
                .isInstanceOf(ControlProtocolException.class)
                .hasMessageContaining("shorter than its size field");
        assertThatThrownBy(() -> ExternalPayload.decode(new byte[] {-1, -1, -1, -1, 'x'}))
                .isInstanceOf(ControlProtocolException.class)
                .hasMessageContaining("negative size -1");
    }

    private static byte[] encode(List<Frame> frames)
    {
        ByteBuffer buffer = ByteBuffer.allocate(frames.stream().mapToInt(Frame::encodedSize).sum());
        frames.forEach(frame -> frame.writeTo(buffer));
        return buffer.array();
    }

    private static void assertFrames(List<Frame> frames)
    {
        assertThat(frames).hasSize(FRAMES.size());
        for (int i = 0; i < FRAMES.size(); i++) {
            assertThat(frames.get(i).type()).isEqualTo(FRAMES.get(i).type());
            assertThat(frames.get(i).flags()).isEqualTo(FRAMES.get(i).flags());
            assertThat(frames.get(i).payload()).isEqualTo(FRAMES.get(i).payload());
        }
    }
}
