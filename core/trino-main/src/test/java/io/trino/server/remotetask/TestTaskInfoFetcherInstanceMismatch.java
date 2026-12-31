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
package io.trino.server.remotetask;

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.json.JsonCodec;
import io.airlift.units.Duration;
import io.trino.execution.TaskInfo;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStatus;
import io.trino.operator.RetryPolicy;
import io.trino.spi.TrinoException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.execution.TaskState.FAILED;
import static io.trino.execution.TaskState.PLANNED;
import static io.trino.execution.TaskState.RUNNING;
import static io.trino.execution.TaskStatus.STARTING_VERSION;
import static io.trino.server.remotetask.TestTaskInfoFetcher.TASK_ID;
import static io.trino.server.remotetask.TestTaskInfoFetcher.createStatusFetcher;
import static io.trino.server.remotetask.TestTaskInfoFetcher.createTaskInfo;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_MISMATCH;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

public class TestTaskInfoFetcherInstanceMismatch
{
    @Test
    @Timeout(10)
    public void testInstanceMismatchFinalizesTaskInfo()
            throws Exception
    {
        ScheduledExecutorService executor = Executors.newScheduledThreadPool(2);
        try {
            long originalInstanceId = 42L;
            TaskInfo initialTaskInfo = createTaskInfo(originalInstanceId, STARTING_VERSION, RUNNING);

            ContinuousTaskStatusFetcher statusFetcher = createStatusFetcher(
                    initialTaskInfo.taskStatus(), _ -> {}, executor, executor);
            TaskInfoFetcher fetcher = createFetcher(initialTaskInfo, statusFetcher, executor);

            // Simulate coordinator force-failing the status (as failLocallyImmediately does)
            TaskStatus failedStatus = TaskStatus.failWith(
                    statusFetcher.getTaskStatus(), FAILED, ImmutableList.of());
            statusFetcher.updateTaskStatus(failedStatus);

            CompletableFuture<TaskInfo> finalTaskInfoFuture = new CompletableFuture<>();
            fetcher.addFinalTaskInfoListener(finalTaskInfoFuture::complete);

            // Feed a response with a different instance id and low version
            fetcher.updateTaskInfo(createTaskInfo(999L, 1, RUNNING));

            // finalTaskInfo must be set promptly using the authoritative local FAILED status
            TaskInfo finalTaskInfo = finalTaskInfoFuture.get(5, SECONDS);
            assertThat(finalTaskInfo.taskStatus().state()).isEqualTo(FAILED);
            assertThat(finalTaskInfo.taskStatus().taskInstanceId()).isEqualTo(originalInstanceId);
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    @Timeout(10)
    public void testMismatchWithLowVersionStillFinalizes()
            throws Exception
    {
        ScheduledExecutorService executor = Executors.newScheduledThreadPool(2);
        try {
            long originalInstanceId = 42L;
            long highVersion = 50L;
            TaskInfo initialTaskInfo = createTaskInfo(originalInstanceId, highVersion, RUNNING);

            ContinuousTaskStatusFetcher statusFetcher = createStatusFetcher(
                    initialTaskInfo.taskStatus(), _ -> {}, executor, executor);
            TaskInfoFetcher fetcher = createFetcher(initialTaskInfo, statusFetcher, executor);

            // Force status to FAILED
            TaskStatus failedStatus = TaskStatus.failWith(
                    statusFetcher.getTaskStatus(), FAILED, ImmutableList.of());
            statusFetcher.updateTaskStatus(failedStatus);

            CompletableFuture<TaskInfo> finalTaskInfoFuture = new CompletableFuture<>();
            fetcher.addFinalTaskInfoListener(finalTaskInfoFuture::complete);

            // Mismatched instance with version=1, much lower than held version=50
            // Without the fix, updateTaskInfo silently rejects this (version too low)
            // and finalTaskInfo stays empty.
            fetcher.updateTaskInfo(createTaskInfo(999L, 1, RUNNING));

            TaskInfo finalTaskInfo = finalTaskInfoFuture.get(5, SECONDS);
            assertThat(finalTaskInfo.taskStatus().state()).isEqualTo(FAILED);
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    @Timeout(10)
    public void testNormalResponseIsNotMismatch()
            throws Exception
    {
        ScheduledExecutorService executor = Executors.newScheduledThreadPool(2);
        try {
            long originalInstanceId = 42L;
            TaskInfo initialTaskInfo = createTaskInfo(originalInstanceId, STARTING_VERSION, RUNNING);

            ContinuousTaskStatusFetcher statusFetcher = createStatusFetcher(
                    initialTaskInfo.taskStatus(), _ -> {}, executor, executor);
            TaskInfoFetcher fetcher = createFetcher(initialTaskInfo, statusFetcher, executor);

            CompletableFuture<TaskInfo> finalTaskInfoFuture = new CompletableFuture<>();
            fetcher.addFinalTaskInfoListener(finalTaskInfoFuture::complete);

            // Normal done response from the same instance — must finalize
            fetcher.updateTaskInfo(createTaskInfo(originalInstanceId, STARTING_VERSION + 1, TaskState.FINISHED));

            TaskInfo finalTaskInfo = finalTaskInfoFuture.get(5, SECONDS);
            assertThat(finalTaskInfo.taskStatus().state()).isEqualTo(TaskState.FINISHED);
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    @Timeout(10)
    public void testInstanceSeenOnlyByTaskInfoIsEnforcedOnTaskStatus()
            throws Exception
    {
        ScheduledExecutorService executor = Executors.newScheduledThreadPool(2);
        try {
            TaskInfo initialTaskInfo = createTaskInfo(0, STARTING_VERSION, PLANNED);

            CompletableFuture<Throwable> failure = new CompletableFuture<>();
            ContinuousTaskStatusFetcher statusFetcher = createStatusFetcher(initialTaskInfo.taskStatus(), failure::complete, executor, executor);
            TaskInfoFetcher fetcher = createFetcher(initialTaskInfo, statusFetcher, executor);

            fetcher.updateTaskInfo(createTaskInfo(42L, STARTING_VERSION + 1, RUNNING));
            assertThat(statusFetcher.getTaskStatus().taskInstanceId()).isZero();

            statusFetcher.updateTaskStatus(createTaskInfo(999L, STARTING_VERSION + 1, RUNNING).taskStatus());

            assertThat(failure.get(5, SECONDS))
                    .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(REMOTE_TASK_MISMATCH.toErrorCode()));
            assertThat(statusFetcher.getTaskStatus().taskInstanceId()).isZero();
        }
        finally {
            executor.shutdownNow();
        }
    }

    private static TaskInfoFetcher createFetcher(
            TaskInfo initialTask,
            ContinuousTaskStatusFetcher statusFetcher,
            ScheduledExecutorService executor)
    {
        return new TaskInfoFetcher(
                _ -> {},
                statusFetcher,
                initialTask,
                new RemoteTaskNodeInstance(TASK_ID, "node-instance"),
                new TestingHttpClient(_ -> { throw new UnsupportedOperationException(); }),
                () -> noopTracer().spanBuilder("test"),
                new Duration(10, SECONDS),
                JsonCodec.jsonCodec(TaskInfo.class),
                new Duration(10, SECONDS),
                false,
                executor,
                executor,
                executor,
                new RemoteTaskStats(),
                Optional.empty(),
                RetryPolicy.NONE,
                Ticker.systemTicker());
    }
}
