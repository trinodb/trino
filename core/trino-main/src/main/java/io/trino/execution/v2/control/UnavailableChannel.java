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

import com.google.common.util.concurrent.ListenableFuture;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.v2.control.ControlMessages.TaskCommand;
import io.trino.spi.TrinoException;

import java.util.Optional;

import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static java.util.Objects.requireNonNull;

/**
 * A worker this coordinator cannot open a control session with, so admission declines queries that need it.
 */
final class UnavailableChannel
        implements WorkerChannel
{
    private final String nodeId;
    private final String reason;

    UnavailableChannel(String nodeId, String reason)
    {
        this.nodeId = requireNonNull(nodeId, "nodeId is null");
        this.reason = requireNonNull(reason, "reason is null");
    }

    @Override
    public String nodeId()
    {
        return nodeId;
    }

    @Override
    public boolean isReady()
    {
        return false;
    }

    @Override
    public boolean cannotBecomeReady()
    {
        return true;
    }

    @Override
    public Optional<String> unavailableReason()
    {
        return Optional.of("Node %s cannot keep a control session: %s".formatted(nodeId, reason));
    }

    @Override
    public Optional<String> workerInstanceId()
    {
        return Optional.empty();
    }

    @Override
    public void register(TaskId taskId, TaskListener listener)
    {
        throw new UnsupportedOperationException(reason);
    }

    @Override
    public void unregister(TaskId taskId) {}

    @Override
    public void send(TaskCommand command)
    {
        throw new UnsupportedOperationException(reason);
    }

    @Override
    public ListenableFuture<TaskInfo> fetchTaskInfo(TaskId taskId, boolean summarize)
    {
        return immediateFailedFuture(new TrinoException(GENERIC_INTERNAL_ERROR, reason));
    }
}
