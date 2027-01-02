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
package io.trino.execution.scheduler;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.execution.RemoteTask;
import io.trino.execution.TaskState;
import io.trino.execution.buffer.CheckpointSegment;
import io.trino.spi.TrinoTransportException;
import io.trino.sql.planner.plan.PlanFragmentId;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.addSuccessCallback;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.trino.spi.HostAddress.fromUri;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_ERROR;
import static java.util.Objects.requireNonNull;

/**
 * Learns from the tasks of one attempt at a region where they have stored the checkpoint. A worker can finish a task and be gone
 * before it says so. The checkpoint is then lost, like the output of a task that failed.
 */
class CheckpointCollector
        implements TaskLifecycleListener
{
    private final CheckpointObjects objects;

    @GuardedBy("this")
    private final List<ListenableFuture<List<CheckpointSegment>>> taskSegments = new ArrayList<>();

    CheckpointCollector(CheckpointObjects objects)
    {
        this.objects = requireNonNull(objects, "objects is null");
    }

    @Override
    public void taskCreated(PlanFragmentId fragmentId, RemoteTask task)
    {
        SettableFuture<List<CheckpointSegment>> future = SettableFuture.create();
        synchronized (this) {
            taskSegments.add(future);
        }
        ListenableFuture<List<CheckpointSegment>> segments = task.getCheckpointSegments();
        addSuccessCallback(segments, objects::add, directExecutor());
        task.addFinalTaskInfoListener(taskInfo -> {
            if (segments.isDone() && taskInfo.taskStatus().state() == TaskState.FINISHED) {
                future.set(getFutureValue(segments));
            }
            else {
                future.setException(new TrinoTransportException(
                        REMOTE_TASK_ERROR,
                        fromUri(task.getTaskStatus().self()),
                        "Task %s did not report its checkpoint".formatted(task.getTaskId())));
            }
        });
    }

    @Override
    public void noMoreTasks(PlanFragmentId fragmentId) {}

    /**
     * Returns the whole checkpoint. Call this only once all tasks are created.
     */
    synchronized ListenableFuture<List<CheckpointSegment>> collect()
    {
        return Futures.transform(
                Futures.allAsList(ImmutableList.copyOf(taskSegments)),
                segments -> segments.stream()
                        .flatMap(Collection::stream)
                        .collect(toImmutableList()),
                directExecutor());
    }
}
