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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.Response;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.http.client.testing.TestingResponse;
import io.airlift.json.JsonCodec;
import io.airlift.testing.TestingTicker;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.DynamicFiltersCollector.VersionedDynamicFilterDomains;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStatus;
import io.trino.execution.buffer.BufferState;
import io.trino.execution.buffer.OutputBufferInfo;
import io.trino.execution.buffer.OutputBufferStatus;
import io.trino.operator.RetryPolicy;
import io.trino.operator.TaskStats;
import io.trino.server.DynamicFilterService;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URI;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.Callable;
import java.util.concurrent.Delayed;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static com.google.common.net.MediaType.JSON_UTF_8;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.http.client.HttpStatus.INTERNAL_SERVER_ERROR;
import static io.airlift.http.client.HttpStatus.OK;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.execution.TaskState.ABORTING;
import static io.trino.execution.TaskState.FINISHED;
import static io.trino.execution.TaskState.RUNNING;
import static io.trino.execution.TaskStatus.STARTING_VERSION;
import static io.trino.metadata.TestingMetadataManager.createTestingMetadataManager;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

public class TestTaskInfoFetcher
{
    static final TaskId TASK_ID = new TaskId(new StageId("test", 1), 0, 0);
    static final URI TASK_URI = URI.create("http://fake.invalid/task/node/test.1.0.0");

    private static final int MAX_TASKS_PER_ADVANCE = 1_000;
    private static final JsonCodec<TaskInfo> TASK_INFO_CODEC = JsonCodec.jsonCodec(TaskInfo.class);
    private static final JsonCodec<TaskStatus> TASK_STATUS_CODEC = JsonCodec.jsonCodec(TaskStatus.class);
    private static final JsonCodec<VersionedDynamicFilterDomains> DYNAMIC_FILTERS_CODEC = JsonCodec.jsonCodec(VersionedDynamicFilterDomains.class);

    @Test
    public void testExactIntervalSchedulingReducesWakeups()
    {
        TestingTicker ticker = new TestingTicker();
        ManualScheduledExecutorService updateExecutor = new ManualScheduledExecutorService(ticker);
        ManualScheduledExecutorService errorExecutor = new ManualScheduledExecutorService(ticker);
        AtomicInteger requestCount = new AtomicInteger();
        AtomicLong version = new AtomicLong(STARTING_VERSION);
        HttpClient httpClient = new TestingHttpClient(_ -> {
            requestCount.incrementAndGet();
            return okResponse(createTaskInfo(42L, version.incrementAndGet(), RUNNING));
        });

        TaskInfoFetcher fetcher = createFetcher(
                createTaskInfo(42L, STARTING_VERSION, RUNNING),
                _ -> {},
                httpClient,
                new Duration(3, SECONDS),
                directExecutor(),
                updateExecutor,
                errorExecutor,
                ticker);

        fetcher.start();
        assertThat(updateExecutor.executedTaskCount()).isZero();

        // With a 3s update interval, advancing 10s wakes the scheduler once per interval (at 3s, 6s, and 9s)
        advance(ticker, 10, SECONDS, updateExecutor, errorExecutor);

        assertThat(updateExecutor.executedTaskCount()).isEqualTo(3);
        assertThat(requestCount.get()).isEqualTo(3);
        assertThat(fetcher.getTaskInfo().taskStatus().version()).isEqualTo(STARTING_VERSION + 3);
    }

    @Test
    public void testZeroWakeupsWhileHttpRequestIsInFlight()
    {
        TestingTicker ticker = new TestingTicker();
        ManualScheduledExecutorService updateExecutor = new ManualScheduledExecutorService(ticker);
        ManualScheduledExecutorService errorExecutor = new ManualScheduledExecutorService(ticker);
        ManualExecutorService httpExecutor = new ManualExecutorService();
        HttpClient httpClient = new TestingHttpClient(
                _ -> okResponse(createTaskInfo(42L, STARTING_VERSION + 1, RUNNING)),
                httpExecutor);

        TaskInfoFetcher fetcher = createFetcher(
                createTaskInfo(42L, STARTING_VERSION, RUNNING),
                _ -> {},
                httpClient,
                new Duration(3, SECONDS),
                directExecutor(),
                updateExecutor,
                errorExecutor,
                ticker);

        fetcher.start();

        // First request fires at 3s
        advance(ticker, 3, SECONDS, updateExecutor, errorExecutor);
        assertThat(updateExecutor.executedTaskCount()).isEqualTo(1);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(1);
        assertThat(httpExecutor.pendingTaskCount()).isEqualTo(1);

        // No scheduler wakeups occur while a request is in flight
        advance(ticker, 5, SECONDS, updateExecutor, errorExecutor);
        assertThat(updateExecutor.executedTaskCount()).isEqualTo(1);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(1);

        // Complete request at t=8s; next poll must be scheduled for t=11s
        httpExecutor.runNext();
        assertThat(fetcher.getTaskInfo().taskStatus().version()).isEqualTo(STARTING_VERSION + 1);

        advance(ticker, 2_999, MILLISECONDS, updateExecutor, errorExecutor);
        assertThat(updateExecutor.executedTaskCount()).isEqualTo(1);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(1);

        advance(ticker, 1, MILLISECONDS, updateExecutor, errorExecutor);
        assertThat(updateExecutor.executedTaskCount()).isEqualTo(2);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(2);
    }

    @Test
    public void testQueuedCallbackPreventsDuplicateRequest()
    {
        TestingTicker ticker = new TestingTicker();
        ManualScheduledExecutorService updateExecutor = new ManualScheduledExecutorService(ticker);
        ManualScheduledExecutorService errorExecutor = new ManualScheduledExecutorService(ticker);
        ManualExecutorService httpExecutor = new ManualExecutorService();
        Queue<Runnable> callbacks = new ArrayDeque<>();
        HttpClient httpClient = new TestingHttpClient(
                _ -> okResponse(createTaskInfo(42L, STARTING_VERSION + 1, RUNNING)),
                httpExecutor);

        TaskInfoFetcher fetcher = createFetcher(
                createTaskInfo(42L, STARTING_VERSION, RUNNING),
                _ -> {},
                httpClient,
                new Duration(3, SECONDS),
                callbacks::add,
                updateExecutor,
                errorExecutor,
                ticker);

        fetcher.start();

        // At t=3s: request is sent and HTTP future completes, but its response callback stays queued
        advance(ticker, 3, SECONDS, updateExecutor, errorExecutor);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(1);
        httpExecutor.runNext();
        assertThat(callbacks).hasSize(1);

        // Advance well past the interval while callback is still queued: no second request goes out
        advance(ticker, 10, SECONDS, updateExecutor, errorExecutor);
        assertThat(updateExecutor.executedTaskCount()).isEqualTo(1);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(1);

        // Draining the callback applies the response and schedules the next fetch one interval later
        while (!callbacks.isEmpty()) {
            callbacks.poll().run();
        }
        assertThat(fetcher.getTaskInfo().taskStatus().version()).isEqualTo(STARTING_VERSION + 1);

        advance(ticker, 2_999, MILLISECONDS, updateExecutor, errorExecutor);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(1);

        advance(ticker, 1, MILLISECONDS, updateExecutor, errorExecutor);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(2);
    }

    @Test
    public void testTaskUpdatePostponesFetchAndReschedulesWhileRunning()
    {
        TestingTicker ticker = new TestingTicker();
        ManualScheduledExecutorService updateExecutor = new ManualScheduledExecutorService(ticker);
        ManualScheduledExecutorService errorExecutor = new ManualScheduledExecutorService(ticker);
        AtomicInteger requestCount = new AtomicInteger();
        HttpClient httpClient = new TestingHttpClient(_ -> {
            requestCount.incrementAndGet();
            return okResponse(createTaskInfo(42L, STARTING_VERSION + 3, RUNNING));
        });

        TaskInfoFetcher fetcher = createFetcher(
                createTaskInfo(42L, STARTING_VERSION, RUNNING),
                _ -> {},
                httpClient,
                new Duration(3, SECONDS),
                directExecutor(),
                updateExecutor,
                errorExecutor,
                ticker);

        fetcher.start();

        // Task updates at t=1s and t=2s postpone lastUpdateNanos without waking the scheduler early
        advance(ticker, 1, SECONDS, updateExecutor, errorExecutor);
        fetcher.updateTaskInfoFromTaskUpdate(createTaskInfo(42L, STARTING_VERSION + 1, RUNNING));
        advance(ticker, 1, SECONDS, updateExecutor, errorExecutor);
        fetcher.updateTaskInfoFromTaskUpdate(createTaskInfo(42L, STARTING_VERSION + 2, RUNNING));

        advance(ticker, 999, MILLISECONDS, updateExecutor, errorExecutor);
        assertThat(updateExecutor.executedTaskCount()).isZero();
        assertThat(requestCount.get()).isZero();

        // At t=3s, the scheduled check sees 2s remaining and reschedules for t=5s
        // (the running task clears scheduledFuture so it can reschedule itself)
        advance(ticker, 1, MILLISECONDS, updateExecutor, errorExecutor);
        assertThat(updateExecutor.executedTaskCount()).isEqualTo(1);
        assertThat(requestCount.get()).isZero();
        assertThat(updateExecutor.pendingTaskCount()).isEqualTo(1);

        advance(ticker, 1_999, MILLISECONDS, updateExecutor, errorExecutor);
        assertThat(updateExecutor.executedTaskCount()).isEqualTo(1);
        assertThat(requestCount.get()).isZero();

        // At t=5s, the rescheduled one-shot fires and sends the HTTP request
        advance(ticker, 1, MILLISECONDS, updateExecutor, errorExecutor);
        assertThat(updateExecutor.executedTaskCount()).isEqualTo(2);
        assertThat(requestCount.get()).isEqualTo(1);
        assertThat(fetcher.getTaskInfo().taskStatus().version()).isEqualTo(STARTING_VERSION + 3);
    }

    @Test
    public void testErrorBackoffSuspendsPollingUntilPermit()
    {
        TestingTicker ticker = new TestingTicker();
        ManualScheduledExecutorService updateExecutor = new ManualScheduledExecutorService(ticker);
        ManualScheduledExecutorService errorExecutor = new ManualScheduledExecutorService(ticker);
        ManualExecutorService httpExecutor = new ManualExecutorService();
        Queue<TestingHttpClient.Processor> responses = new ArrayDeque<>(List.of(
                _ -> {
                    throw new IOException("transient failure 1");
                },
                _ -> {
                    throw new IOException("transient failure 2");
                },
                _ -> okResponse(createTaskInfo(42L, STARTING_VERSION + 1, RUNNING))));
        HttpClient httpClient = new TestingHttpClient(
                request -> requireNonNull(responses.poll(), "unexpected request").handle(request),
                httpExecutor);

        // Use a 10ms update interval, smaller than Backoff's 50ms delay after the 2nd failure
        TaskInfoFetcher fetcher = createFetcher(
                createTaskInfo(42L, STARTING_VERSION, RUNNING),
                _ -> {},
                httpClient,
                new Duration(10, MILLISECONDS),
                directExecutor(),
                updateExecutor,
                errorExecutor,
                ticker);

        fetcher.start();

        // t=10ms: request #1 fails (failureCount=1, backoff=0ms) -> reschedules at t=20ms
        advance(ticker, 10, MILLISECONDS, updateExecutor, errorExecutor);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(1);
        httpExecutor.runNext();

        // t=20ms: request #2 fails (failureCount=2, backoff=50ms until t=70ms) -> reschedules at t=30ms
        advance(ticker, 10, MILLISECONDS, updateExecutor, errorExecutor);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(2);
        httpExecutor.runNext();

        // t=30ms: pollOrReschedule enters errorRateLimit (40ms remaining until t=70ms)
        advance(ticker, 10, MILLISECONDS, updateExecutor, errorExecutor);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(2);
        assertThat(errorExecutor.scheduledTaskCount()).isEqualTo(1);
        assertThat(errorExecutor.pendingTaskCount()).isEqualTo(1);
        assertThat(updateExecutor.pendingTaskCount()).isZero();

        // While waiting on errorRateLimit (t=30ms..69ms), polling stays suspended and no extra permits are scheduled
        long updateWakeupsBeforeBackoff = updateExecutor.executedTaskCount();
        advance(ticker, 39, MILLISECONDS, updateExecutor, errorExecutor);
        assertThat(updateExecutor.executedTaskCount()).isEqualTo(updateWakeupsBeforeBackoff);
        assertThat(errorExecutor.scheduledTaskCount()).isEqualTo(1);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(2);

        // At t=70ms: errorRateLimit completes once and sends request #3
        advance(ticker, 1, MILLISECONDS, updateExecutor, errorExecutor);
        assertThat(errorExecutor.executedTaskCount()).isEqualTo(1);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(3);

        // Request #3 succeeds and resumes normal 10ms one-shot scheduling
        httpExecutor.runNext();
        assertThat(fetcher.getTaskInfo().taskStatus().version()).isEqualTo(STARTING_VERSION + 1);
        assertThat(updateExecutor.pendingTaskCount()).isEqualTo(1);

        advance(ticker, 10, MILLISECONDS, updateExecutor, errorExecutor);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(4);
    }

    @Test
    public void testStopCancelsPendingScheduledFutureAndErrorBackoff()
    {
        TestingTicker ticker = new TestingTicker();
        ManualScheduledExecutorService updateExecutor = new ManualScheduledExecutorService(ticker);
        ManualScheduledExecutorService errorExecutor = new ManualScheduledExecutorService(ticker);
        ManualExecutorService httpExecutor = new ManualExecutorService();
        HttpClient httpClient = new TestingHttpClient(
                _ -> {
                    throw new IOException("transient failure");
                },
                httpExecutor);

        TaskInfoFetcher fetcher = createFetcher(
                createTaskInfo(42L, STARTING_VERSION, RUNNING),
                _ -> {},
                httpClient,
                new Duration(3, SECONDS),
                directExecutor(),
                updateExecutor,
                errorExecutor,
                ticker);

        fetcher.start();
        Future<?> pendingFuture = updateExecutor.lastScheduledFuture();
        assertThat(pendingFuture).isNotNull().isNotCancelled();

        // Updating to a terminal state invokes stop() and cancels the pending scheduledFuture
        fetcher.updateTaskInfo(createTaskInfo(42L, STARTING_VERSION + 1, FINISHED));
        assertThat(pendingFuture).isCancelled();

        advance(ticker, 10, SECONDS, updateExecutor, errorExecutor);
        assertThat(updateExecutor.executedTaskCount()).isZero();
        assertThat(httpExecutor.submittedTaskCount()).isZero();

        // Also verify stop() cancels a pending errorRateLimitFuture during backoff
        TaskInfoFetcher backoffFetcher = createFetcher(
                createTaskInfo(42L, STARTING_VERSION, RUNNING),
                _ -> {},
                httpClient,
                new Duration(10, MILLISECONDS),
                directExecutor(),
                updateExecutor,
                errorExecutor,
                ticker);
        backoffFetcher.start();

        advance(ticker, 10, MILLISECONDS, updateExecutor, errorExecutor);
        httpExecutor.runNext();
        advance(ticker, 10, MILLISECONDS, updateExecutor, errorExecutor);
        httpExecutor.runNext();
        advance(ticker, 10, MILLISECONDS, updateExecutor, errorExecutor);

        Future<?> errorBackoffFuture = errorExecutor.lastScheduledFuture();
        assertThat(errorBackoffFuture).isNotNull().isNotCancelled();

        backoffFetcher.updateTaskInfo(createTaskInfo(42L, STARTING_VERSION + 1, FINISHED));
        assertThat(errorBackoffFuture).isCancelled();
    }

    @Test
    public void testTerminatingStateIsNotReplacedByRunning()
    {
        // A worker reports a terminating state at the same version as its last running report,
        // so a running report applied afterward must not revert the task to running
        TaskInfo running = createTaskInfo(42L, STARTING_VERSION, RUNNING);
        TaskInfo aborting = createTaskInfo(42L, STARTING_VERSION, ABORTING);
        TestingTicker ticker = new TestingTicker();
        ManualScheduledExecutorService executor = new ManualScheduledExecutorService(ticker);
        TaskInfoFetcher fetcher = createFetcher(
                running,
                _ -> {},
                new TestingHttpClient(_ -> { throw new UnsupportedOperationException(); }),
                new Duration(3, SECONDS),
                directExecutor(),
                executor,
                executor,
                ticker);

        fetcher.updateTaskInfo(aborting);
        fetcher.updateTaskInfo(running);
        assertThat(fetcher.getTaskInfo().taskStatus().state()).isEqualTo(ABORTING);

        // The status fetcher applies the same rule
        ContinuousTaskStatusFetcher statusFetcher = createStatusFetcher(running.taskStatus(), _ -> {}, directExecutor(), executor);
        statusFetcher.updateTaskStatus(aborting.taskStatus());
        statusFetcher.updateTaskStatus(running.taskStatus());
        assertThat(statusFetcher.getTaskStatus().state()).isEqualTo(ABORTING);
    }

    @Test
    public void testShutdownRejectedExecutionHandledCleanly()
    {
        // Case 1: updateScheduledExecutor is already shut down when cleanupRequest() runs
        TestingTicker ticker = new TestingTicker();
        ManualScheduledExecutorService updateExecutor = new ManualScheduledExecutorService(ticker);
        ManualScheduledExecutorService errorExecutor = new ManualScheduledExecutorService(ticker);
        ManualExecutorService httpExecutor = new ManualExecutorService();
        HttpClient httpClient = new TestingHttpClient(
                _ -> okResponse(createTaskInfo(42L, STARTING_VERSION + 1, RUNNING)),
                httpExecutor);
        List<Throwable> failures = new ArrayList<>();

        TaskInfoFetcher fetcher = createFetcher(
                createTaskInfo(42L, STARTING_VERSION, RUNNING),
                failures::add,
                httpClient,
                new Duration(3, SECONDS),
                directExecutor(),
                updateExecutor,
                errorExecutor,
                ticker);

        fetcher.start();
        advance(ticker, 3, SECONDS, updateExecutor, errorExecutor);
        assertThat(httpExecutor.pendingTaskCount()).isEqualTo(1);

        updateExecutor.shutdown();
        httpExecutor.runNext();
        assertThat(fetcher.getTaskInfo().taskStatus().version()).isEqualTo(STARTING_VERSION + 1);
        assertThat(failures).isEmpty();

        // Case 2: racing shutdown where isShutdown() is false before schedule(), then throws RejectedExecutionException
        ManualScheduledExecutorService racingExecutor = new ManualScheduledExecutorService(ticker);
        ManualExecutorService racingHttpExecutor = new ManualExecutorService();
        HttpClient racingHttpClient = new TestingHttpClient(
                _ -> okResponse(createTaskInfo(42L, STARTING_VERSION + 1, RUNNING)),
                racingHttpExecutor);
        List<Throwable> racingFailures = new ArrayList<>();

        TaskInfoFetcher racingFetcher = createFetcher(
                createTaskInfo(42L, STARTING_VERSION, RUNNING),
                racingFailures::add,
                racingHttpClient,
                new Duration(3, SECONDS),
                directExecutor(),
                racingExecutor,
                errorExecutor,
                ticker);

        racingFetcher.start();
        advance(ticker, 3, SECONDS, racingExecutor, errorExecutor);
        assertThat(racingHttpExecutor.pendingTaskCount()).isEqualTo(1);

        racingExecutor.enableShutdownRaceOnNextSchedule();
        racingHttpExecutor.runNext();
        assertThat(racingFetcher.getTaskInfo().taskStatus().version()).isEqualTo(STARTING_VERSION + 1);
        assertThat(racingFailures).isEmpty();
    }

    @Test
    public void testUnexpectedExceptionFromExecuteAsyncReschedulesWithoutTightSpin()
    {
        // With 3s updateInterval: unexpected synchronous exception reschedules after 3s and recovers
        TestingTicker ticker = new TestingTicker();
        ManualScheduledExecutorService updateExecutor = new ManualScheduledExecutorService(ticker);
        ManualScheduledExecutorService errorExecutor = new ManualScheduledExecutorService(ticker);
        ManualExecutorService httpExecutor = new ManualExecutorService();
        httpExecutor.failNextSubmission(new RuntimeException("unexpected synchronous failure"));
        HttpClient httpClient = new TestingHttpClient(
                _ -> okResponse(createTaskInfo(42L, STARTING_VERSION + 1, RUNNING)),
                httpExecutor);

        TaskInfoFetcher fetcher = createFetcher(
                createTaskInfo(42L, STARTING_VERSION, RUNNING),
                _ -> {},
                httpClient,
                new Duration(3, SECONDS),
                directExecutor(),
                updateExecutor,
                errorExecutor,
                ticker);

        fetcher.start();

        // At t=3s: executeAsync throws synchronously; fetcher catches it and reschedules after 3s (at t=6s)
        advance(ticker, 3, SECONDS, updateExecutor, errorExecutor);
        assertThat(updateExecutor.executedTaskCount()).isEqualTo(1);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(1);
        assertThat(updateExecutor.pendingTaskCount()).isEqualTo(1);

        // No tight spin before t=6s
        advance(ticker, 2_999, MILLISECONDS, updateExecutor, errorExecutor);
        assertThat(updateExecutor.executedTaskCount()).isEqualTo(1);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(1);

        // At t=6s: retry succeeds
        advance(ticker, 1, MILLISECONDS, updateExecutor, errorExecutor);
        assertThat(updateExecutor.executedTaskCount()).isEqualTo(2);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(2);
        httpExecutor.runNext();
        assertThat(fetcher.getTaskInfo().taskStatus().version()).isEqualTo(STARTING_VERSION + 1);

        // With 1ms updateInterval (config minimum): unexpected exception still backs off by at least 100ms
        ManualScheduledExecutorService smallIntervalExecutor = new ManualScheduledExecutorService(ticker);
        ManualExecutorService smallIntervalHttpExecutor = new ManualExecutorService();
        smallIntervalHttpExecutor.failNextSubmission(new RuntimeException("unexpected failure with small interval"));
        HttpClient smallIntervalClient = new TestingHttpClient(
                _ -> okResponse(createTaskInfo(42L, STARTING_VERSION + 1, FINISHED)),
                smallIntervalHttpExecutor);

        TaskInfoFetcher smallIntervalFetcher = createFetcher(
                createTaskInfo(42L, STARTING_VERSION, RUNNING),
                _ -> {},
                smallIntervalClient,
                new Duration(1, MILLISECONDS),
                directExecutor(),
                smallIntervalExecutor,
                errorExecutor,
                ticker);

        smallIntervalFetcher.start();
        advance(ticker, 1, MILLISECONDS, smallIntervalExecutor, errorExecutor);
        assertThat(smallIntervalExecutor.executedTaskCount()).isEqualTo(1);
        assertThat(smallIntervalHttpExecutor.submittedTaskCount()).isEqualTo(1);

        advance(ticker, 99, MILLISECONDS, smallIntervalExecutor, errorExecutor);
        assertThat(smallIntervalExecutor.executedTaskCount()).isEqualTo(1);

        advance(ticker, 1, MILLISECONDS, smallIntervalExecutor, errorExecutor);
        assertThat(smallIntervalExecutor.executedTaskCount()).isEqualTo(2);
        assertThat(smallIntervalHttpExecutor.submittedTaskCount()).isEqualTo(2);
        assertThat(smallIntervalHttpExecutor.pendingTaskCount()).isEqualTo(1);
        smallIntervalHttpExecutor.runNext();
        assertThat(smallIntervalFetcher.getTaskInfo().taskStatus().version()).isEqualTo(STARTING_VERSION + 1);
    }

    @Test
    public void testFatalCallbackReschedulesAtUpdateIntervalWhenNotYetDone()
    {
        TestingTicker ticker = new TestingTicker();
        ManualScheduledExecutorService updateExecutor = new ManualScheduledExecutorService(ticker);
        ManualScheduledExecutorService errorExecutor = new ManualScheduledExecutorService(ticker);
        ManualExecutorService httpExecutor = new ManualExecutorService();
        Queue<TestingHttpClient.Processor> responses = new ArrayDeque<>(List.of(
                _ -> TestingResponse.mockResponse(INTERNAL_SERVER_ERROR, JSON_UTF_8, ""),
                _ -> okResponse(createTaskInfo(42L, STARTING_VERSION + 1, FINISHED))));
        HttpClient httpClient = new TestingHttpClient(
                request -> requireNonNull(responses.poll(), "unexpected request").handle(request),
                httpExecutor);
        AtomicReference<Throwable> fatalError = new AtomicReference<>();

        TaskInfoFetcher fetcher = createFetcher(
                createTaskInfo(42L, STARTING_VERSION, RUNNING),
                fatalError::set,
                httpClient,
                new Duration(3, SECONDS),
                directExecutor(),
                updateExecutor,
                errorExecutor,
                ticker);

        fetcher.start();

        // At t=3s: server responds 500 -> fatal callback runs, onFail does not immediately mark taskInfo done
        advance(ticker, 3, SECONDS, updateExecutor, errorExecutor);
        httpExecutor.runNext();
        assertThat(fatalError.get()).isNotNull();

        // Must wait updateInterval (3s) rather than spinning at 0ns
        advance(ticker, 2_999, MILLISECONDS, updateExecutor, errorExecutor);
        assertThat(updateExecutor.executedTaskCount()).isEqualTo(1);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(1);

        // At t=6s: next poll executes and receives terminal task info, stopping further polling
        advance(ticker, 1, MILLISECONDS, updateExecutor, errorExecutor);
        assertThat(updateExecutor.executedTaskCount()).isEqualTo(2);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(2);
        httpExecutor.runNext();

        advance(ticker, 10, SECONDS, updateExecutor, errorExecutor);
        assertThat(updateExecutor.executedTaskCount()).isEqualTo(2);
        assertThat(httpExecutor.submittedTaskCount()).isEqualTo(2);
    }

    private static Response okResponse(TaskInfo taskInfo)
    {
        return TestingResponse.mockResponse(OK, JSON_UTF_8, TASK_INFO_CODEC.toJson(taskInfo));
    }

    private static void advance(TestingTicker ticker, long duration, TimeUnit unit, ManualScheduledExecutorService... executors)
    {
        long targetTimeNanos = ticker.read() + unit.toNanos(duration);
        int executedTasks = 0;
        while (true) {
            ManualScheduledExecutorService nextExecutor = null;
            long earliestTriggerNanos = Long.MAX_VALUE;
            for (ManualScheduledExecutorService executor : executors) {
                Optional<Long> triggerNanos = executor.peekNextTriggerTimeNanos();
                if (triggerNanos.isPresent() && triggerNanos.get() <= targetTimeNanos && triggerNanos.get() < earliestTriggerNanos) {
                    earliestTriggerNanos = triggerNanos.get();
                    nextExecutor = executor;
                }
            }
            if (nextExecutor == null) {
                break;
            }
            if (++executedTasks > MAX_TASKS_PER_ADVANCE) {
                throw new AssertionError("Exceeded %d ready tasks while advancing %d %s; possible zero-delay rescheduling loop"
                        .formatted(MAX_TASKS_PER_ADVANCE, duration, unit));
            }
            if (earliestTriggerNanos > ticker.read()) {
                ticker.increment(earliestTriggerNanos - ticker.read(), NANOSECONDS);
            }
            nextExecutor.runNextReadyTask();
        }
        if (targetTimeNanos > ticker.read()) {
            ticker.increment(targetTimeNanos - ticker.read(), NANOSECONDS);
        }
    }

    private static TaskInfoFetcher createFetcher(
            TaskInfo initialTaskInfo,
            Consumer<Throwable> onFail,
            HttpClient httpClient,
            Duration updateInterval,
            Executor callbackExecutor,
            ScheduledExecutorService updateScheduledExecutor,
            ScheduledExecutorService errorScheduledExecutor,
            TestingTicker ticker)
    {
        ContinuousTaskStatusFetcher statusFetcher = createStatusFetcher(initialTaskInfo.taskStatus(), _ -> {}, directExecutor(), errorScheduledExecutor);
        return new TaskInfoFetcher(
                onFail,
                statusFetcher,
                initialTaskInfo,
                new RemoteTaskNodeInstance(TASK_ID, "node-instance"),
                httpClient,
                () -> noopTracer().spanBuilder("test"),
                updateInterval,
                TASK_INFO_CODEC,
                new Duration(10, SECONDS),
                false,
                callbackExecutor,
                updateScheduledExecutor,
                errorScheduledExecutor,
                new RemoteTaskStats(),
                Optional.empty(),
                RetryPolicy.NONE,
                ticker);
    }

    static ContinuousTaskStatusFetcher createStatusFetcher(
            TaskStatus initialStatus,
            Consumer<Throwable> onFail,
            Executor executor,
            ScheduledExecutorService errorScheduledExecutor)
    {
        DynamicFiltersFetcher dynamicFiltersFetcher = new DynamicFiltersFetcher(
                _ -> {},
                TASK_ID,
                TASK_URI,
                new RemoteTaskNodeInstance(TASK_ID, "node-instance"),
                new Duration(10, SECONDS),
                DYNAMIC_FILTERS_CODEC,
                executor,
                new TestingHttpClient(_ -> { throw new UnsupportedOperationException(); }),
                () -> noopTracer().spanBuilder("test"),
                new Duration(10, SECONDS),
                errorScheduledExecutor,
                new RemoteTaskStats(),
                new DynamicFilterService(
                        createTestingMetadataManager(),
                        PLANNER_CONTEXT.getFunctionManager(),
                        PLANNER_CONTEXT.getTypeManager(),
                        new DynamicFilterConfig()));

        return new ContinuousTaskStatusFetcher(
                onFail,
                _ -> {},
                initialStatus,
                new RemoteTaskNodeInstance(TASK_ID, "node-instance"),
                new Duration(10, SECONDS),
                TASK_STATUS_CODEC,
                dynamicFiltersFetcher,
                executor,
                new TestingHttpClient(_ -> { throw new UnsupportedOperationException(); }),
                () -> noopTracer().spanBuilder("test"),
                new Duration(10, SECONDS),
                errorScheduledExecutor,
                new RemoteTaskStats());
    }

    static TaskInfo createTaskInfo(long taskInstanceId, long version, TaskState state)
    {
        TaskStatus status = new TaskStatus(
                TASK_ID,
                taskInstanceId,
                version,
                state,
                TASK_URI,
                "node-id",
                false,
                ImmutableList.of(),
                0,
                0,
                OutputBufferStatus.initial(),
                DataSize.ofBytes(0),
                DataSize.ofBytes(0),
                DataSize.ofBytes(0),
                OptionalInt.empty(),
                DataSize.ofBytes(0),
                DataSize.ofBytes(0),
                DataSize.ofBytes(0),
                0,
                new Duration(0, MILLISECONDS),
                0,
                0,
                0,
                0,
                0,
                ImmutableSet.of(),
                Optional.empty(),
                Optional.empty());

        return new TaskInfo(
                status,
                Instant.now(),
                new OutputBufferInfo(
                        "UNINITIALIZED",
                        BufferState.OPEN,
                        true,
                        true,
                        0,
                        0,
                        0,
                        0,
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty()),
                ImmutableSet.of(),
                new TaskStats(Instant.now(), null),
                Optional.empty(),
                false,
                RuntimeConstraintWiringReport.EMPTY);
    }

    private static final class ManualExecutorService
            extends AbstractExecutorService
    {
        private final Queue<Runnable> pendingTasks = new ArrayDeque<>();
        private final AtomicInteger submittedTaskCount = new AtomicInteger();
        private RuntimeException nextSubmissionFailure;
        private boolean shutdown;

        public void failNextSubmission(RuntimeException failure)
        {
            this.nextSubmissionFailure = requireNonNull(failure, "failure is null");
        }

        public int submittedTaskCount()
        {
            return submittedTaskCount.get();
        }

        public int pendingTaskCount()
        {
            return pendingTasks.size();
        }

        public void runNext()
        {
            Runnable task = requireNonNull(pendingTasks.poll(), "no pending task");
            task.run();
        }

        @Override
        public void execute(Runnable command)
        {
            submittedTaskCount.incrementAndGet();
            if (nextSubmissionFailure != null) {
                RuntimeException failure = nextSubmissionFailure;
                nextSubmissionFailure = null;
                throw failure;
            }
            if (shutdown) {
                throw new RejectedExecutionException("Executor is shut down");
            }
            pendingTasks.add(command);
        }

        @Override
        public void shutdown()
        {
            shutdown = true;
        }

        @Override
        public List<Runnable> shutdownNow()
        {
            shutdown = true;
            List<Runnable> remaining = new ArrayList<>(pendingTasks);
            pendingTasks.clear();
            return remaining;
        }

        @Override
        public boolean isShutdown()
        {
            return shutdown;
        }

        @Override
        public boolean isTerminated()
        {
            return shutdown && pendingTasks.isEmpty();
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit)
        {
            return isTerminated();
        }
    }

    private static final class ManualScheduledExecutorService
            extends AbstractExecutorService
            implements ScheduledExecutorService
    {
        private final TestingTicker ticker;
        private final PriorityQueue<ManualScheduledFuture<?>> queue = new PriorityQueue<>(
                Comparator.comparingLong((ManualScheduledFuture<?> future) -> future.triggerTimeNanos())
                        .thenComparingLong(ManualScheduledFuture::sequence));
        private final AtomicLong sequenceGenerator = new AtomicLong();

        private boolean shutdown;
        private boolean shutdownRaceOnNextSchedule;
        private long scheduledTaskCount;
        private long executedTaskCount;
        private ManualScheduledFuture<?> lastScheduledFuture;

        private ManualScheduledExecutorService(TestingTicker ticker)
        {
            this.ticker = requireNonNull(ticker, "ticker is null");
        }

        public void enableShutdownRaceOnNextSchedule()
        {
            this.shutdownRaceOnNextSchedule = true;
        }

        public long scheduledTaskCount()
        {
            return scheduledTaskCount;
        }

        public long executedTaskCount()
        {
            return executedTaskCount;
        }

        public ManualScheduledFuture<?> lastScheduledFuture()
        {
            return lastScheduledFuture;
        }

        public int pendingTaskCount()
        {
            pruneCancelled();
            return queue.size();
        }

        public Optional<Long> peekNextTriggerTimeNanos()
        {
            pruneCancelled();
            ManualScheduledFuture<?> next = queue.peek();
            return next == null ? Optional.empty() : Optional.of(next.triggerTimeNanos());
        }

        public void runNextReadyTask()
        {
            pruneCancelled();
            ManualScheduledFuture<?> next = queue.poll();
            if (next != null && !next.isCancelled()) {
                executedTaskCount++;
                next.run();
            }
        }

        private void pruneCancelled()
        {
            while (!queue.isEmpty() && queue.peek().isCancelled()) {
                queue.poll();
            }
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit)
        {
            return scheduleInternal(() -> {
                command.run();
                return null;
            }, delay, unit);
        }

        @Override
        public <V> ScheduledFuture<V> schedule(Callable<V> callable, long delay, TimeUnit unit)
        {
            return scheduleInternal(callable, delay, unit);
        }

        private <V> ScheduledFuture<V> scheduleInternal(Callable<V> callable, long delay, TimeUnit unit)
        {
            if (shutdownRaceOnNextSchedule) {
                shutdownRaceOnNextSchedule = false;
                shutdown = true;
                throw new RejectedExecutionException("Simulated shutdown race");
            }
            if (shutdown) {
                throw new RejectedExecutionException("Executor is shut down");
            }
            long triggerTimeNanos = ticker.read() + max(0L, unit.toNanos(delay));
            ManualScheduledFuture<V> future = new ManualScheduledFuture<>(
                    callable,
                    triggerTimeNanos,
                    sequenceGenerator.incrementAndGet(),
                    ticker);
            queue.add(future);
            scheduledTaskCount++;
            lastScheduledFuture = future;
            return future;
        }

        @Override
        public ScheduledFuture<?> scheduleAtFixedRate(Runnable command, long initialDelay, long period, TimeUnit unit)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ScheduledFuture<?> scheduleWithFixedDelay(Runnable command, long initialDelay, long delay, TimeUnit unit)
        {
            throw new UnsupportedOperationException("TaskInfoFetcher should use one-shot schedule instead of scheduleWithFixedDelay");
        }

        @Override
        public void execute(Runnable command)
        {
            schedule(command, 0, NANOSECONDS);
        }

        @Override
        public void shutdown()
        {
            shutdown = true;
        }

        @Override
        public List<Runnable> shutdownNow()
        {
            shutdown = true;
            List<Runnable> remaining = new ArrayList<>();
            while (!queue.isEmpty()) {
                queue.poll().cancel(true);
            }
            return remaining;
        }

        @Override
        public boolean isShutdown()
        {
            return shutdown;
        }

        @Override
        public boolean isTerminated()
        {
            return shutdown && queue.isEmpty();
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit)
        {
            return isTerminated();
        }
    }

    private static final class ManualScheduledFuture<V>
            implements ScheduledFuture<V>
    {
        private final Callable<V> callable;
        private final long triggerTimeNanos;
        private final long sequence;
        private final TestingTicker ticker;
        private boolean cancelled;
        private boolean done;
        private V result;
        private Throwable failure;

        private ManualScheduledFuture(Callable<V> callable, long triggerTimeNanos, long sequence, TestingTicker ticker)
        {
            this.callable = requireNonNull(callable, "callable is null");
            this.triggerTimeNanos = triggerTimeNanos;
            this.sequence = sequence;
            this.ticker = requireNonNull(ticker, "ticker is null");
        }

        public long triggerTimeNanos()
        {
            return triggerTimeNanos;
        }

        public long sequence()
        {
            return sequence;
        }

        public void run()
        {
            if (cancelled) {
                return;
            }
            // Keep done == false while executing, matching java.util.concurrent.FutureTask semantics
            try {
                result = callable.call();
            }
            catch (Throwable e) {
                failure = e;
            }
            finally {
                done = true;
            }
        }

        @Override
        public long getDelay(TimeUnit unit)
        {
            return unit.convert(triggerTimeNanos - ticker.read(), NANOSECONDS);
        }

        @Override
        public int compareTo(Delayed other)
        {
            if (other instanceof ManualScheduledFuture<?> manualOther) {
                int cmp = Long.compare(triggerTimeNanos, manualOther.triggerTimeNanos);
                return cmp != 0 ? cmp : Long.compare(sequence, manualOther.sequence);
            }
            return Long.compare(getDelay(NANOSECONDS), other.getDelay(NANOSECONDS));
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning)
        {
            if (done) {
                return false;
            }
            cancelled = true;
            done = true;
            return true;
        }

        @Override
        public boolean isCancelled()
        {
            return cancelled;
        }

        @Override
        public boolean isDone()
        {
            return done;
        }

        @Override
        public V get()
                throws ExecutionException
        {
            if (failure != null) {
                throw new ExecutionException(failure);
            }
            return result;
        }

        @Override
        public V get(long timeout, TimeUnit unit)
                throws ExecutionException, TimeoutException
        {
            if (!done) {
                throw new TimeoutException();
            }
            return get();
        }
    }
}
