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
import io.trino.execution.v2.control.ControlMessages.CommandRejected;
import io.trino.execution.v2.control.ControlMessages.TaskCommand;
import io.trino.execution.v2.control.ControlMessages.TaskFiltersMessage;
import io.trino.execution.v2.control.ControlMessages.TaskStatusMessage;
import io.trino.spi.TrinoException;

import java.util.Optional;

/**
 * The coordinator end of the control session with one worker, shared by all queries.
 */
public interface WorkerChannel
{
    String nodeId();

    /**
     * Whether the worker accepted a stream and runs V2 tasks, so a query can place tasks on it.
     */
    boolean isReady();

    /**
     * Whether the channel cannot become ready without a change of settings on this coordinator or
     * the worker, so a query need not wait for it.
     */
    boolean cannotBecomeReady();

    /**
     * Why the channel cannot take tasks, if it cannot.
     */
    Optional<String> unavailableReason();

    /**
     * The instance of the worker process the channel talks to.
     */
    Optional<String> workerInstanceId();

    /**
     * Routes the events of a task to its listener, until the task is unregistered.
     */
    void register(TaskId taskId, TaskListener listener);

    void unregister(TaskId taskId);

    /**
     * Queues a command. Never blocks. The commands for one task reach the worker in order, and the
     * channel sends those the worker may not have applied again on a new stream.
     */
    void send(TaskCommand command);

    /**
     * Fetches the information of a task, which the worker keeps until the task is released.
     */
    ListenableFuture<TaskInfo> fetchTaskInfo(TaskId taskId, boolean summarize);

    /**
     * What the worker reports about a task. Called on the channel's threads; a listener must not block.
     */
    interface TaskListener
    {
        void status(TaskStatusMessage status);

        void filters(TaskFiltersMessage filters);

        void rejected(CommandRejected rejected);

        /**
         * The worker restarted, cannot be reached for longer than the channel waits, or cannot exchange a
         * message of the task with the coordinator, so the task is gone.
         */
        void lost(TrinoException cause);
    }
}
