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
import com.google.common.collect.ImmutableMap;
import io.airlift.testing.TestingTicker;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.v2.control.ControlFrames.ExternalPayload;
import io.trino.execution.v2.control.ControlFrames.Frame;
import io.trino.execution.v2.control.ControlMessages.CommandRejected;
import io.trino.execution.v2.control.ControlMessages.CreateTaskCommand;
import io.trino.execution.v2.control.ControlMessages.EndTaskCommand;
import io.trino.execution.v2.control.ControlMessages.Heartbeat;
import io.trino.execution.v2.control.ControlMessages.ReleaseTaskCommand;
import io.trino.execution.v2.control.ControlMessages.TaskFiltersMessage;
import io.trino.execution.v2.control.ControlMessages.TaskInventory;
import io.trino.execution.v2.control.ControlMessages.TaskStatusMessage;
import io.trino.execution.v2.control.ControlMessages.UpdateTaskCommand;
import io.trino.execution.v2.control.ControlMessages.Welcome;
import io.trino.execution.v2.control.ControlledTaskHost.QueuedCommand;
import io.trino.execution.v2.control.WorkerControlService.LocalEvents;
import io.trino.execution.v2.control.WorkerControlService.ServedStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.airlift.json.JsonCodec.jsonCodec;
import static io.trino.execution.v2.control.ControlFrames.COMMAND_REJECTED;
import static io.trino.execution.v2.control.ControlFrames.FLAG_EXTERNAL;
import static io.trino.execution.v2.control.ControlFrames.HEARTBEAT;
import static io.trino.execution.v2.control.ControlFrames.HEARTBEAT_ACK;
import static io.trino.execution.v2.control.ControlFrames.MAX_PAYLOAD_BYTES;
import static io.trino.execution.v2.control.ControlFrames.readFrame;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestWorkerControlService
{
    private static final String COORDINATOR = "coordinator";
    private static final int MAX_STORED_PAYLOAD_BYTES = 1024;

    private final ControlCodecs codecs = new ControlCodecs(
            jsonCodec(CreateTaskCommand.class),
            jsonCodec(UpdateTaskCommand.class),
            jsonCodec(EndTaskCommand.class),
            jsonCodec(ReleaseTaskCommand.class),
            jsonCodec(Heartbeat.class),
            jsonCodec(Welcome.class),
            jsonCodec(TaskStatusMessage.class),
            jsonCodec(TaskFiltersMessage.class),
            jsonCodec(CommandRejected.class),
            jsonCodec(TaskInfo.class));

    private TestingTicker ticker;
    private RecordingHost host;
    private WorkerControlService service;

    @BeforeEach
    public void setUp()
    {
        ticker = new TestingTicker();
        host = new RecordingHost();
        V2ControlPlaneConfig config = new V2ControlPlaneConfig()
                .setHeartbeatInterval(new Duration(10, SECONDS))
                .setLeaseDuration(new Duration(30, SECONDS))
                .setMaxStoredPayloadSize(DataSize.ofBytes(MAX_STORED_PAYLOAD_BYTES));
        service = new WorkerControlService(host, codecs, "worker", "worker-instance", true, config, ticker);
    }

    @AfterEach
    public void tearDown()
    {
        service.stop();
    }

    @Test
    public void testSilentCoordinatorLosesItsTasks()
            throws Exception
    {
        service.openStream(COORDINATOR, "instance", 1);

        ticker.increment(30, SECONDS);
        service.expireLeases();
        assertThat(service.getSessions()).isEqualTo(1);
        assertThat(host.abandoned).isEmpty();

        ticker.increment(1, SECONDS);
        service.expireLeases();
        assertThat(service.getSessions()).isEqualTo(0);
        assertThat(service.getExpiredLeases().getTotalCount()).isEqualTo(1);
        assertThat(host.abandoned).singleElement().asString().contains("did not renew the lease");
    }

    @Test
    public void testHeartbeatRenewsLease()
            throws Exception
    {
        try (ExecutorService executor = newVirtualThreadPerTaskExecutor();
                Connection connection = serve(executor)) {
            ticker.increment(20, SECONDS);
            connection.heartbeat(1);

            ticker.increment(20, SECONDS);
            service.expireLeases();
            assertThat(service.getSessions()).isEqualTo(1);
            assertThat(host.abandoned).isEmpty();
            assertThat(host.renewals).isNotEmpty();

            ticker.increment(11, SECONDS);
            service.expireLeases();
            assertThat(service.getSessions()).isEqualTo(0);
            assertThat(host.abandoned).hasSize(1);
        }
    }

    @Test
    public void testRestartedCoordinatorLosesItsTasks()
            throws Exception
    {
        RecordingEvents previous = new RecordingEvents();
        service.openLocalStream(COORDINATOR, "instance-1", 5, previous);

        // a new coordinator instance starts over at the first generation
        service.openLocalStream(COORDINATOR, "instance-2", 1, new RecordingEvents());
        assertThat(previous.closed).isTrue();
        assertThat(host.abandoned).singleElement().asString().contains("restarted");
        assertThat(service.getSessions()).isEqualTo(1);
    }

    @Test
    public void testUndecodableCommandFailsOnlyItsTask()
            throws Exception
    {
        TaskId taskId = TaskId.valueOf("query.1.2.0");
        try (ExecutorService executor = newVirtualThreadPerTaskExecutor();
                Connection connection = serve(executor)) {
            UpdateTaskCommand update = new UpdateTaskCommand(taskId, 2, ImmutableList.of(), Optional.empty(), ImmutableMap.of());
            connection.send(ControlCodecs.commandFrame(update, 0, "not json".getBytes(UTF_8)));
            // the stream still serves the coordinator
            connection.heartbeat(1);

            QueuedCommand command = host.submitted.poll();
            assertThat(command).isNotNull();
            assertThat(command.taskId()).isEqualTo(taskId);
            assertThat(command.sequence()).isEqualTo(2);
            assertThatThrownBy(command::decode).isInstanceOf(IOException.class);
        }
    }

    @Test
    public void testUploadedPayloadsAreBoundedUntilApplied()
            throws Exception
    {
        TaskId taskId = TaskId.valueOf("query.1.2.0");
        UpdateTaskCommand update = new UpdateTaskCommand(taskId, 2, ImmutableList.of(), Optional.empty(), ImmutableMap.of());
        byte[] payload = codecs.encodeCommand(update);
        assertThat(service.storePayload(COORDINATOR, "instance", "update", payload)).isTrue();
        assertThat(service.getStoredPayloadBytes()).isEqualTo(payload.length);

        // an upload that does not fit is refused, and takes no room
        assertThat(service.storePayload(COORDINATOR, "instance", "too-large", new byte[MAX_STORED_PAYLOAD_BYTES - payload.length + 1])).isFalse();
        assertThat(service.getRefusedPayloads().getTotalCount()).isEqualTo(1);
        assertThat(service.getStoredPayloadBytes()).isEqualTo(payload.length);

        try (ExecutorService executor = newVirtualThreadPerTaskExecutor();
                Connection connection = serve(executor)) {
            connection.send(ControlCodecs.commandFrame(update, FLAG_EXTERNAL, new ExternalPayload(payload.length, "update").encode()));
            connection.heartbeat(1);
            QueuedCommand command = host.submitted.poll();
            assertThat(command).isNotNull();
            assertThat(command.decode()).isEqualTo(update);

            // applying the command frees its payload
            command.finished();
            assertThat(service.getStoredPayloadBytes()).isZero();
            assertThat(service.storePayload(COORDINATOR, "instance", "fits", new byte[MAX_STORED_PAYLOAD_BYTES])).isTrue();
        }
    }

    @Test
    public void testRestartedCoordinatorDropsOnlyUploadsOfItsPreviousInstance()
            throws Exception
    {
        service.openLocalStream(COORDINATOR, "instance-1", 1, new RecordingEvents());
        assertThat(service.storePayload(COORDINATOR, "instance-1", "previous", new byte[100])).isTrue();
        // the new instance can upload a payload before it opens its first stream
        assertThat(service.storePayload(COORDINATOR, "instance-2", "next", new byte[10])).isTrue();

        service.openLocalStream(COORDINATOR, "instance-2", 1, new RecordingEvents());
        assertThat(service.getStoredPayloadBytes()).isEqualTo(10);
    }

    @Test
    public void testWorkerPayloadIsDroppedOnceFetchedOrStreamReplaced()
            throws Exception
    {
        TaskId taskId = TaskId.valueOf("query.1.2.0");
        try (ExecutorService executor = newVirtualThreadPerTaskExecutor();
                Connection connection = serve(executor)) {
            UpdateTaskCommand update = new UpdateTaskCommand(taskId, 2, ImmutableList.of(), Optional.empty(), ImmutableMap.of());
            connection.send(ControlCodecs.commandFrame(update, 0, codecs.encodeCommand(update)));
            connection.heartbeat(1);

            CommandRejected rejected = new CommandRejected(taskId, 2, "x".repeat(MAX_PAYLOAD_BYTES));
            host.events.commandRejected(rejected);
            Frame frame = connection.awaitFrame(COMMAND_REJECTED);
            assertThat(frame.isExternal()).isTrue();
            ExternalPayload external = ExternalPayload.decode(frame.payload());
            String payloadId = external.id();
            assertThat(external.size()).isGreaterThan(MAX_PAYLOAD_BYTES);
            assertThat(service.getSentPayloadBytes()).isEqualTo(external.size());
            // the messages of the worker leave the room of the uploads to the commands of the coordinator
            assertThat(service.getStoredPayloadBytes()).isZero();
            assertThat(service.storePayload(COORDINATOR, "instance", "fits", new byte[MAX_STORED_PAYLOAD_BYTES])).isTrue();

            assertThat(service.takePayload(COORDINATOR, payloadId).map(codecs::decodeCommandRejected)).hasValue(rejected);
            assertThat(service.getSentPayloadBytes()).isZero();
            assertThat(service.takePayload(COORDINATOR, payloadId)).isEmpty();

            // the payloads of a stream go away unfetched once a newer one replaces it
            host.events.commandRejected(rejected);
            String unfetchedPayloadId = ExternalPayload.decode(connection.awaitFrame(COMMAND_REJECTED).payload()).id();
            assertThat(service.getSentPayloadBytes()).isGreaterThan(MAX_PAYLOAD_BYTES);
            service.openStream(COORDINATOR, "instance", 2);
            assertThat(service.getSentPayloadBytes()).isZero();
            assertThat(service.takePayload(COORDINATOR, unfetchedPayloadId)).isEmpty();
        }
    }

    private Connection serve(ExecutorService executor)
            throws Exception
    {
        PipedOutputStream toWorker = new PipedOutputStream();
        PipedInputStream workerInput = new PipedInputStream(toWorker, 1 << 20);
        PipedInputStream fromWorker = new PipedInputStream(1 << 20);
        PipedOutputStream workerOutput = new PipedOutputStream(fromWorker);
        ServedStream stream = service.openStream(COORDINATOR, "instance", 1);
        executor.execute(() -> stream.serve(workerInput, workerOutput));
        return new Connection(toWorker, fromWorker);
    }

    private class Connection
            implements AutoCloseable
    {
        private final PipedOutputStream output;
        private final InputStream input;

        private Connection(PipedOutputStream output, InputStream input)
        {
            this.output = output;
            this.input = input;
        }

        public void send(Frame frame)
                throws IOException
        {
            output.write(frame.encode().array());
            output.flush();
        }

        /**
         * Sends a heartbeat, and waits until the worker echoes it, so every frame sent before it was read.
         */
        public void heartbeat(long sequence)
                throws IOException
        {
            send(codecs.heartbeat(HEARTBEAT, sequence));
            while (true) {
                Frame ack = awaitFrame(HEARTBEAT_ACK);
                if (codecs.decodeHeartbeat(ack.payload()).sequence() == sequence) {
                    return;
                }
            }
        }

        /**
         * Reads the frames of the worker until one of the type arrives.
         */
        public Frame awaitFrame(int type)
                throws IOException
        {
            while (true) {
                Frame frame = readFrame(input);
                assertThat(frame).isNotNull();
                if (frame.type() == type) {
                    return frame;
                }
            }
        }

        @Override
        public void close()
        {
            service.stop();
        }
    }

    private static class RecordingHost
            implements ControlledTaskHost
    {
        private final BlockingQueue<QueuedCommand> submitted = new LinkedBlockingQueue<>();
        private volatile TaskEvents events;
        private final List<String> abandoned = new CopyOnWriteArrayList<>();
        private final List<String> renewals = new CopyOnWriteArrayList<>();

        @Override
        public void submit(String owner, QueuedCommand command, TaskEvents events)
        {
            this.events = events;
            submitted.add(command);
        }

        @Override
        public List<TaskInventory> inventory(String owner)
        {
            return ImmutableList.of();
        }

        @Override
        public void replay(String owner) {}

        @Override
        public void renewLeases(String owner)
        {
            renewals.add(owner);
        }

        @Override
        public void abandon(String owner, String reason)
        {
            abandoned.add(reason);
        }

        @Override
        public Optional<TaskInfo> taskInfo(TaskId taskId, boolean summarize)
        {
            return Optional.empty();
        }
    }

    private static class RecordingEvents
            implements LocalEvents
    {
        private final AtomicBoolean closed = new AtomicBoolean();

        @Override
        public void closed()
        {
            closed.set(true);
        }

        @Override
        public void taskStatus(TaskStatusMessage status) {}

        @Override
        public void taskFilters(TaskFiltersMessage filters) {}

        @Override
        public void commandRejected(CommandRejected rejected) {}
    }
}
