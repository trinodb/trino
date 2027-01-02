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
import io.trino.execution.TaskInfo;
import io.trino.execution.v2.control.ControlMessages.CommandRejected;
import io.trino.execution.v2.control.ControlMessages.TaskCommand;
import io.trino.execution.v2.control.ControlMessages.TaskFiltersMessage;
import io.trino.execution.v2.control.ControlMessages.TaskInventory;
import io.trino.execution.v2.control.ControlMessages.TaskStatusMessage;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

/**
 * Runs the tasks a coordinator controls through its control session. A host owns its tasks
 * outright, so it can change how they run without changing the session or the scheduler.
 * <p>
 * A host creates a task only for a create command, and never for a lookup, so a late or repeated
 * command cannot bring back a task that ended. The commands for one task are applied in order on
 * the task's own mailbox, so a slow command for one task never delays the commands for another.
 */
public interface ControlledTaskHost
{
    /**
     * Queues a command for its task. Never blocks.
     *
     * @param owner the coordinator that controls the task
     * @param events receives what happens to the task, for as long as the owner exists
     */
    void submit(String owner, QueuedCommand command, TaskEvents events);

    /**
     * Every task of the owner that the host has not released, with the highest command it applied.
     */
    List<TaskInventory> inventory(String owner);

    /**
     * Sends the current status and the collected dynamic filters of every task of the owner again,
     * after the owner lost some of the events.
     */
    void replay(String owner);

    /**
     * Keeps the running tasks of the owner alive, since its coordinator is still there.
     */
    void renewLeases(String owner);

    /**
     * Aborts every task of an owner whose coordinator is gone, and forgets the owner.
     */
    void abandon(String owner, String reason);

    /**
     * The information of a task of the host, which never creates a task.
     */
    Optional<TaskInfo> taskInfo(TaskId taskId, boolean summarize);

    /**
     * A command whose task and sequence are known before its body is decoded. The host decodes it
     * on the mailbox of its task, so a command that cannot be decoded fails only its task.
     */
    interface QueuedCommand
    {
        /**
         * The frame type of the command.
         */
        int type();

        TaskId taskId();

        long sequence();

        TaskCommand decode()
                throws IOException;

        /**
         * Called once the command was applied, or can never be, so it can drop what it holds.
         */
        void finished();
    }

    interface TaskEvents
    {
        void taskStatus(TaskStatusMessage status);

        void taskFilters(TaskFiltersMessage filters);

        /**
         * Sends all the filters and then the status on one stream, so a stream that carries the
         * status also carries every filter ahead of it.
         */
        default void taskFiltersAndStatus(List<TaskFiltersMessage> filters, TaskStatusMessage status)
        {
            filters.forEach(this::taskFilters);
            taskStatus(status);
        }

        void commandRejected(CommandRejected rejected);
    }
}
