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
import io.trino.execution.ExecutionFailureInfo;
import io.trino.execution.SplitAssignment;
import io.trino.execution.TaskId;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStatus;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.server.TaskUpdateRequest;
import io.trino.spi.predicate.Domain;
import io.trino.sql.planner.plan.DynamicFilterId;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * The messages of the control session. Their payloads use the JSON codecs of the existing task
 * protocol, because plan fragments, splits and domains only have JSON codecs.
 * <p>
 * Every command for a task carries a sequence number, one higher than the previous command for
 * the task. The worker applies a task's commands in order once, and reports the highest one it
 * applied, so the coordinator knows which commands to send again on a new stream.
 */
public final class ControlMessages
{
    private ControlMessages() {}

    public sealed interface TaskCommand
            permits CreateTaskCommand,
                    EndTaskCommand,
                    ReleaseTaskCommand,
                    UpdateTaskCommand
    {
        TaskId taskId();

        /**
         * The position of the command among the commands for its task, from 1, or 0 for a command
         * that does not take a position.
         */
        long sequence();
    }

    /**
     * The only command that creates a task. A worker creates a task once; a later create for the
     * same task is a duplicate if its sequence was applied, and is rejected otherwise.
     *
     * @param splitWeightTarget the weight of the splits the worker should hold queued or running for each task
     */
    public record CreateTaskCommand(TaskId taskId, long sequence, long splitWeightTarget, TaskUpdateRequest request)
            implements TaskCommand
    {
        public CreateTaskCommand
        {
            requireNonNull(taskId, "taskId is null");
            checkArgument(sequence == 1, "A task is created by its first command: %s", sequence);
            checkArgument(splitWeightTarget > 0, "splitWeightTarget is not positive");
            requireNonNull(request, "request is null");
            checkArgument(request.initialState().isPresent(), "A create needs the initial state");
            checkArgument(request.outputIds().isPresent(), "A create needs the output buffers");
        }
    }

    public record UpdateTaskCommand(
            TaskId taskId,
            long sequence,
            List<SplitAssignment> splitAssignments,
            Optional<OutputBuffers> outputBuffers,
            Map<DynamicFilterId, Domain> dynamicFilterDomains)
            implements TaskCommand
    {
        public UpdateTaskCommand
        {
            requireNonNull(taskId, "taskId is null");
            checkArgument(sequence > 1, "An update follows the create: %s", sequence);
            splitAssignments = ImmutableList.copyOf(splitAssignments);
            requireNonNull(outputBuffers, "outputBuffers is null");
            dynamicFilterDomains = ImmutableMap.copyOf(dynamicFilterDomains);
        }
    }

    public enum EndKind
    {
        CANCEL,
        ABORT,
        FAIL,
    }

    /**
     * Ends a task. An end is final: the worker keeps a tombstone for the task, so a create that
     * arrives later is rejected. An end with sequence 0 is a fence for a task the coordinator does
     * not know, such as one a worker lists after a reconnect.
     */
    public record EndTaskCommand(TaskId taskId, long sequence, EndKind kind, Optional<ExecutionFailureInfo> failure)
            implements TaskCommand
    {
        public EndTaskCommand
        {
            requireNonNull(taskId, "taskId is null");
            checkArgument(sequence >= 0, "sequence is negative");
            requireNonNull(kind, "kind is null");
            requireNonNull(failure, "failure is null");
            checkArgument(failure.isPresent() == (kind == EndKind.FAIL), "Only a failed task has a failure");
        }
    }

    /**
     * Tells the worker that the coordinator has the final information of the ended task, so the
     * worker no longer keeps it for the coordinator. Takes no sequence, so it can follow any command.
     */
    public record ReleaseTaskCommand(TaskId taskId)
            implements TaskCommand
    {
        public ReleaseTaskCommand
        {
            requireNonNull(taskId, "taskId is null");
        }

        @Override
        public long sequence()
        {
            return 0;
        }
    }

    /**
     * Renews the lease of the coordinator's tasks when sent by the coordinator, and proves the
     * worker reads the stream when echoed.
     */
    public record Heartbeat(long sequence) {}

    /**
     * The first frame of a stream from the worker.
     *
     * @param inventory every task of the coordinator the worker has, with the highest command it applied
     */
    public record Welcome(String workerNodeId, String workerInstanceId, long generation, boolean v2ExecutionAvailable, List<TaskInventory> inventory)
    {
        public Welcome
        {
            requireNonNull(workerNodeId, "workerNodeId is null");
            requireNonNull(workerInstanceId, "workerInstanceId is null");
            inventory = ImmutableList.copyOf(inventory);
        }
    }

    public record TaskInventory(TaskId taskId, long appliedSequence, TaskState state)
    {
        public TaskInventory
        {
            requireNonNull(taskId, "taskId is null");
            requireNonNull(state, "state is null");
        }
    }

    /**
     * The newest status of a task. A newer one replaces an older one that was not sent yet.
     *
     * @param splitWeightCredit the total weight of partitioned splits the task accepts, counted from the start, so it only grows
     */
    public record TaskStatusMessage(TaskId taskId, long appliedSequence, long splitWeightCredit, TaskStatus status)
    {
        public TaskStatusMessage
        {
            requireNonNull(taskId, "taskId is null");
            requireNonNull(status, "status is null");
        }
    }

    /**
     * Dynamic filter domains the task collected. A worker sends all of them again on a new stream,
     * so the coordinator ignores the ones it has.
     */
    public record TaskFiltersMessage(TaskId taskId, Map<DynamicFilterId, Domain> domains)
    {
        public TaskFiltersMessage
        {
            requireNonNull(taskId, "taskId is null");
            domains = ImmutableMap.copyOf(domains);
        }
    }

    /**
     * A command the worker did not apply, which the coordinator cannot repair by sending it again.
     */
    public record CommandRejected(TaskId taskId, long sequence, String reason)
    {
        public CommandRejected
        {
            requireNonNull(taskId, "taskId is null");
            requireNonNull(reason, "reason is null");
        }
    }
}
