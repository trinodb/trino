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

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.v2.control.ControlMessages.CommandRejected;
import io.trino.execution.v2.control.ControlMessages.TaskCommand;
import io.trino.execution.v2.control.ControlMessages.TaskFiltersMessage;
import io.trino.execution.v2.control.ControlMessages.TaskStatusMessage;
import io.trino.execution.v2.control.ControlMessages.Welcome;
import io.trino.execution.v2.control.WorkerChannel.TaskListener;
import io.trino.execution.v2.control.WorkerControlService.LocalEvents;
import io.trino.execution.v2.control.WorkerControlService.LocalStream;
import io.trino.execution.v2.control.WorkerControlService.StaleStreamException;
import io.trino.spi.TrinoException;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.REMOTE_HOST_GONE;
import static java.util.Objects.requireNonNull;

/**
 * The control session with the worker in the coordinator's own process. It passes commands and
 * events as objects, without encoding them or using the network, and a task's commands still go
 * through the task's mailbox on the host, so they keep their order.
 */
public final class LocalWorkerChannel
        implements WorkerChannel, LocalEvents
{
    private final String nodeId;
    private final WorkerControlService service;
    private final LocalStream stream;
    private final Welcome welcome;
    private final ConcurrentMap<TaskId, TaskListener> listeners = new ConcurrentHashMap<>();

    public LocalWorkerChannel(String nodeId, String coordinatorId, String coordinatorInstanceId, WorkerControlService service)
    {
        this.nodeId = requireNonNull(nodeId, "nodeId is null");
        this.service = requireNonNull(service, "service is null");
        try {
            this.stream = service.openLocalStream(coordinatorId, coordinatorInstanceId, 1, this);
        }
        catch (StaleStreamException e) {
            throw new IllegalStateException(e);
        }
        this.welcome = stream.welcome();
    }

    @Override
    public String nodeId()
    {
        return nodeId;
    }

    @Override
    public boolean isReady()
    {
        return welcome.v2ExecutionAvailable();
    }

    @Override
    public boolean cannotBecomeReady()
    {
        return !welcome.v2ExecutionAvailable();
    }

    @Override
    public Optional<String> unavailableReason()
    {
        if (welcome.v2ExecutionAvailable()) {
            return Optional.empty();
        }
        return Optional.of("Node %s does not run V2 tasks".formatted(nodeId));
    }

    @Override
    public Optional<String> workerInstanceId()
    {
        return Optional.of(welcome.workerInstanceId());
    }

    @Override
    public void register(TaskId taskId, TaskListener listener)
    {
        listeners.put(taskId, requireNonNull(listener, "listener is null"));
    }

    @Override
    public void unregister(TaskId taskId)
    {
        listeners.remove(taskId);
    }

    @Override
    public void send(TaskCommand command)
    {
        stream.submit(command);
    }

    public void heartbeat()
    {
        stream.heartbeat();
    }

    @Override
    public ListenableFuture<TaskInfo> fetchTaskInfo(TaskId taskId, boolean summarize)
    {
        return service.host().taskInfo(taskId, summarize)
                .<ListenableFuture<TaskInfo>>map(Futures::immediateFuture)
                .orElseGet(() -> immediateFailedFuture(new TrinoException(GENERIC_INTERNAL_ERROR, "Task %s is not a controlled task of this node".formatted(taskId))));
    }

    @Override
    public void taskStatus(TaskStatusMessage status)
    {
        TaskListener listener = listeners.get(status.taskId());
        if (listener != null) {
            listener.status(status);
        }
    }

    @Override
    public void taskFilters(TaskFiltersMessage filters)
    {
        TaskListener listener = listeners.get(filters.taskId());
        if (listener != null) {
            listener.filters(filters);
        }
    }

    @Override
    public void commandRejected(CommandRejected rejected)
    {
        TaskListener listener = listeners.get(rejected.taskId());
        if (listener != null) {
            listener.rejected(rejected);
        }
    }

    @Override
    public void closed()
    {
        TrinoException cause = new TrinoException(REMOTE_HOST_GONE, "Local control session of node %s closed".formatted(nodeId));
        listeners.values().forEach(listener -> listener.lost(cause));
    }
}
