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

import com.google.inject.Inject;
import io.airlift.json.JsonCodec;
import io.trino.execution.TaskInfo;
import io.trino.execution.v2.control.ControlFrames.CommandPayload;
import io.trino.execution.v2.control.ControlFrames.Frame;
import io.trino.execution.v2.control.ControlMessages.CommandRejected;
import io.trino.execution.v2.control.ControlMessages.CreateTaskCommand;
import io.trino.execution.v2.control.ControlMessages.EndTaskCommand;
import io.trino.execution.v2.control.ControlMessages.Heartbeat;
import io.trino.execution.v2.control.ControlMessages.ReleaseTaskCommand;
import io.trino.execution.v2.control.ControlMessages.TaskCommand;
import io.trino.execution.v2.control.ControlMessages.TaskFiltersMessage;
import io.trino.execution.v2.control.ControlMessages.TaskStatusMessage;
import io.trino.execution.v2.control.ControlMessages.UpdateTaskCommand;
import io.trino.execution.v2.control.ControlMessages.Welcome;

import java.io.IOException;

import static io.trino.execution.v2.control.ControlFrames.CREATE_TASK;
import static io.trino.execution.v2.control.ControlFrames.END_TASK;
import static io.trino.execution.v2.control.ControlFrames.RELEASE_TASK;
import static io.trino.execution.v2.control.ControlFrames.UPDATE_TASK;
import static java.util.Objects.requireNonNull;

/**
 * Encodes and decodes the payloads of the control messages.
 */
public final class ControlCodecs
{
    private final JsonCodec<CreateTaskCommand> createTaskCodec;
    private final JsonCodec<UpdateTaskCommand> updateTaskCodec;
    private final JsonCodec<EndTaskCommand> endTaskCodec;
    private final JsonCodec<ReleaseTaskCommand> releaseTaskCodec;
    private final JsonCodec<Heartbeat> heartbeatCodec;
    private final JsonCodec<Welcome> welcomeCodec;
    private final JsonCodec<TaskStatusMessage> taskStatusCodec;
    private final JsonCodec<TaskFiltersMessage> taskFiltersCodec;
    private final JsonCodec<CommandRejected> commandRejectedCodec;
    private final JsonCodec<TaskInfo> taskInfoCodec;

    @Inject
    public ControlCodecs(
            JsonCodec<CreateTaskCommand> createTaskCodec,
            JsonCodec<UpdateTaskCommand> updateTaskCodec,
            JsonCodec<EndTaskCommand> endTaskCodec,
            JsonCodec<ReleaseTaskCommand> releaseTaskCodec,
            JsonCodec<Heartbeat> heartbeatCodec,
            JsonCodec<Welcome> welcomeCodec,
            JsonCodec<TaskStatusMessage> taskStatusCodec,
            JsonCodec<TaskFiltersMessage> taskFiltersCodec,
            JsonCodec<CommandRejected> commandRejectedCodec,
            JsonCodec<TaskInfo> taskInfoCodec)
    {
        this.createTaskCodec = requireNonNull(createTaskCodec, "createTaskCodec is null");
        this.updateTaskCodec = requireNonNull(updateTaskCodec, "updateTaskCodec is null");
        this.endTaskCodec = requireNonNull(endTaskCodec, "endTaskCodec is null");
        this.releaseTaskCodec = requireNonNull(releaseTaskCodec, "releaseTaskCodec is null");
        this.heartbeatCodec = requireNonNull(heartbeatCodec, "heartbeatCodec is null");
        this.welcomeCodec = requireNonNull(welcomeCodec, "welcomeCodec is null");
        this.taskStatusCodec = requireNonNull(taskStatusCodec, "taskStatusCodec is null");
        this.taskFiltersCodec = requireNonNull(taskFiltersCodec, "taskFiltersCodec is null");
        this.commandRejectedCodec = requireNonNull(commandRejectedCodec, "commandRejectedCodec is null");
        this.taskInfoCodec = requireNonNull(taskInfoCodec, "taskInfoCodec is null");
    }

    public static int frameType(TaskCommand command)
    {
        return switch (command) {
            case CreateTaskCommand _ -> CREATE_TASK;
            case UpdateTaskCommand _ -> UPDATE_TASK;
            case EndTaskCommand _ -> END_TASK;
            case ReleaseTaskCommand _ -> RELEASE_TASK;
        };
    }

    /**
     * The frame of a command, whose body is the encoded command, or the id it was uploaded under
     * for an external frame.
     */
    public static Frame commandFrame(TaskCommand command, int flags, byte[] body)
    {
        return new Frame(frameType(command), flags, new CommandPayload(command.taskId(), command.sequence(), body).encode());
    }

    public byte[] encodeCommand(TaskCommand command)
    {
        return switch (command) {
            case CreateTaskCommand create -> createTaskCodec.toJsonBytes(create);
            case UpdateTaskCommand update -> updateTaskCodec.toJsonBytes(update);
            case EndTaskCommand end -> endTaskCodec.toJsonBytes(end);
            case ReleaseTaskCommand release -> releaseTaskCodec.toJsonBytes(release);
        };
    }

    public TaskCommand decodeCommand(int type, byte[] payload)
            throws IOException
    {
        try {
            return switch (type) {
                case CREATE_TASK -> createTaskCodec.fromJson(payload);
                case UPDATE_TASK -> updateTaskCodec.fromJson(payload);
                case END_TASK -> endTaskCodec.fromJson(payload);
                case RELEASE_TASK -> releaseTaskCodec.fromJson(payload);
                default -> throw new ControlFrames.ControlProtocolException("Unexpected command frame type " + type);
            };
        }
        catch (IllegalArgumentException e) {
            throw new IOException("Invalid control frame of type %s".formatted(type), e);
        }
    }

    public Frame heartbeat(int type, long sequence)
    {
        return new Frame(type, 0, heartbeatCodec.toJsonBytes(new Heartbeat(sequence)));
    }

    public Heartbeat decodeHeartbeat(byte[] payload)
    {
        return heartbeatCodec.fromJson(payload);
    }

    public byte[] encodeWelcome(Welcome welcome)
    {
        return welcomeCodec.toJsonBytes(welcome);
    }

    public Welcome decodeWelcome(byte[] payload)
    {
        return welcomeCodec.fromJson(payload);
    }

    public byte[] encodeTaskStatus(TaskStatusMessage message)
    {
        return taskStatusCodec.toJsonBytes(message);
    }

    public TaskStatusMessage decodeTaskStatus(byte[] payload)
    {
        return taskStatusCodec.fromJson(payload);
    }

    public byte[] encodeTaskFilters(TaskFiltersMessage message)
    {
        return taskFiltersCodec.toJsonBytes(message);
    }

    public TaskFiltersMessage decodeTaskFilters(byte[] payload)
    {
        return taskFiltersCodec.fromJson(payload);
    }

    public byte[] encodeCommandRejected(CommandRejected message)
    {
        return commandRejectedCodec.toJsonBytes(message);
    }

    public CommandRejected decodeCommandRejected(byte[] payload)
    {
        return commandRejectedCodec.fromJson(payload);
    }

    public JsonCodec<TaskInfo> taskInfoCodec()
    {
        return taskInfoCodec;
    }
}
