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
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.concurrent.SetThreadName;
import io.airlift.http.client.FullJsonResponseHandler;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.HttpUriBuilder;
import io.airlift.http.client.Request;
import io.airlift.json.JsonCodec;
import io.airlift.log.Logger;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.SpanBuilder;
import io.trino.execution.StateMachine;
import io.trino.execution.StateMachine.StateChangeListener;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStatus;
import io.trino.execution.buffer.CheckpointSegment;
import io.trino.execution.buffer.SpoolingOutputStats;
import io.trino.operator.RetryPolicy;

import java.net.URI;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.net.MediaType.JSON_UTF_8;
import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.http.client.HttpUriBuilder.uriBuilderFrom;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.airlift.units.Duration.succinctNanos;
import static io.trino.operator.RetryPolicy.TASK;
import static io.trino.server.InternalHeaders.TRINO_NODE_INSTANCE_ID_HEADER;
import static io.trino.server.remotetask.TaskResponseHandler.createTaskResponseHandler;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

public class TaskInfoFetcher
{
    private static final Logger log = Logger.get(TaskInfoFetcher.class);

    private static final long MIN_UNEXPECTED_FAILURE_RETRY_DELAY_NANOS = MILLISECONDS.toNanos(100);
    private static final SpoolingOutputStats.Snapshot ALREADY_RETRIEVED_MARKER = new SpoolingOutputStats.Snapshot(Slices.EMPTY_SLICE, 0);

    private final TaskId taskId;
    private final RemoteTaskNodeInstance nodeInstance;
    private final Consumer<Throwable> onFail;
    private final ContinuousTaskStatusFetcher taskStatusFetcher;
    private final StateMachine<TaskInfo> taskInfo;
    private final StateMachine<Optional<TaskInfo>> finalTaskInfo;
    private final JsonCodec<TaskInfo> taskInfoCodec;

    private final long updateIntervalNanos;
    private final Ticker ticker;
    private final AtomicLong lastUpdateNanos = new AtomicLong();
    private final ScheduledExecutorService updateScheduledExecutor;

    private final Executor executor;
    private final HttpClient httpClient;
    private final Supplier<SpanBuilder> spanBuilderFactory;
    private final RequestErrorTracker errorTracker;

    private final boolean summarizeTaskInfo;
    private final RemoteTaskStats stats;
    private final Optional<DataSize> estimatedMemory;

    private final AtomicReference<SpoolingOutputStats.Snapshot> spoolingOutputStats = new AtomicReference<>();

    private final SettableFuture<List<CheckpointSegment>> checkpointSegments = SettableFuture.create();

    private final RetryPolicy retryPolicy;

    @GuardedBy("this")
    private boolean running;

    @GuardedBy("this")
    private ScheduledFuture<?> scheduledFuture;

    @GuardedBy("this")
    private ListenableFuture<FullJsonResponseHandler.JsonResponse<TaskInfo>> future;

    @GuardedBy("this")
    private ListenableFuture<Void> errorRateLimitFuture;

    public TaskInfoFetcher(
            Consumer<Throwable> onFail,
            ContinuousTaskStatusFetcher taskStatusFetcher,
            TaskInfo initialTask,
            RemoteTaskNodeInstance nodeInstance,
            HttpClient httpClient,
            Supplier<SpanBuilder> spanBuilderFactory,
            Duration updateInterval,
            JsonCodec<TaskInfo> taskInfoCodec,
            Duration maxErrorDuration,
            boolean summarizeTaskInfo,
            Executor executor,
            ScheduledExecutorService updateScheduledExecutor,
            ScheduledExecutorService errorScheduledExecutor,
            RemoteTaskStats stats,
            Optional<DataSize> estimatedMemory,
            RetryPolicy retryPolicy,
            Ticker ticker)
    {
        requireNonNull(initialTask, "initialTask is null");
        requireNonNull(errorScheduledExecutor, "errorScheduledExecutor is null");

        this.taskId = initialTask.taskStatus().taskId();
        this.nodeInstance = requireNonNull(nodeInstance, "nodeInstance is null");
        this.onFail = requireNonNull(onFail, "onFail is null");
        this.taskStatusFetcher = requireNonNull(taskStatusFetcher, "taskStatusFetcher is null");
        this.taskInfo = new StateMachine<>("task " + taskId, executor, initialTask);
        this.finalTaskInfo = new StateMachine<>("task-" + taskId, executor, Optional.empty());
        this.taskInfoCodec = requireNonNull(taskInfoCodec, "taskInfoCodec is null");

        this.updateIntervalNanos = updateInterval.roundTo(NANOSECONDS);
        this.ticker = requireNonNull(ticker, "ticker is null");
        this.updateScheduledExecutor = requireNonNull(updateScheduledExecutor, "updateScheduledExecutor is null");
        this.errorTracker = new RequestErrorTracker(taskId, initialTask.taskStatus().self(), maxErrorDuration, errorScheduledExecutor, "getting info for task", ticker);

        this.summarizeTaskInfo = summarizeTaskInfo;

        this.executor = requireNonNull(executor, "executor is null");
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        this.spanBuilderFactory = requireNonNull(spanBuilderFactory, "spanBuilderFactory is null");
        this.stats = requireNonNull(stats, "stats is null");
        this.estimatedMemory = requireNonNull(estimatedMemory, "estimatedMemory is null");
        this.retryPolicy = requireNonNull(retryPolicy, "retryPolicy is null");
    }

    public TaskInfo getTaskInfo()
    {
        return taskInfo.get();
    }

    public synchronized void start()
    {
        if (running) {
            // already running
            return;
        }
        running = true;
        errorTracker.reset();
        // Wait one interval before the first fetch: initial start follows a task update that returns TaskInfo,
        // and resume after termination pause follows a cleanup response or status update.
        lastUpdateNanos.set(ticker.read());
        scheduleNextUpdate();
    }

    synchronized void stop()
    {
        running = false;
        if (future != null) {
            future.cancel(true);
            future = null;
        }
        if (scheduledFuture != null) {
            scheduledFuture.cancel(true);
            scheduledFuture = null;
        }
        if (errorRateLimitFuture != null) {
            errorRateLimitFuture.cancel(false);
            errorRateLimitFuture = null;
        }
    }

    /**
     * Add a listener for the final task info.  This notification is guaranteed to be fired only once.
     * Listener is always notified asynchronously using a dedicated notification thread pool so, care should
     * be taken to avoid leaking {@code this} when adding a listener in a constructor. Additionally, it is
     * possible notifications are observed out of order due to the asynchronous execution.
     */
    public void addFinalTaskInfoListener(StateChangeListener<TaskInfo> stateChangeListener)
    {
        AtomicBoolean done = new AtomicBoolean();
        StateChangeListener<Optional<TaskInfo>> fireOnceStateChangeListener = finalTaskInfo -> {
            if (finalTaskInfo.isPresent() && done.compareAndSet(false, true)) {
                stateChangeListener.stateChanged(finalTaskInfo.get());
            }
        };
        finalTaskInfo.addStateChangeListener(fireOnceStateChangeListener);
        fireOnceStateChangeListener.stateChanged(finalTaskInfo.get());
    }

    public Optional<SpoolingOutputStats.Snapshot> retrieveAndDropSpoolingOutputStats()
    {
        Optional<TaskInfo> finalTaskInfo = this.finalTaskInfo.get();
        checkState(finalTaskInfo.isPresent(), "finalTaskInfo must be present");
        TaskState taskState = finalTaskInfo.get().taskStatus().state();
        checkState(taskState == TaskState.FINISHED, "task must be FINISHED, got: %s", taskState);
        SpoolingOutputStats.Snapshot result = spoolingOutputStats.getAndSet(ALREADY_RETRIEVED_MARKER);
        checkState(result != ALREADY_RETRIEVED_MARKER, "spooling output stats were already retrieved");
        return Optional.ofNullable(result);
    }

    public ListenableFuture<List<CheckpointSegment>> getCheckpointSegments()
    {
        return nonCancellationPropagating(checkpointSegments);
    }

    private synchronized void scheduleNextUpdate()
    {
        scheduleNextUpdate(remainingDelayNanos());
    }

    private synchronized void scheduleNextUpdate(long delayNanos)
    {
        if (!running) {
            return;
        }
        if (isDone(getTaskInfo())) {
            stop();
            return;
        }
        if (hasPendingRequestOrBackoff()) {
            return;
        }
        if (scheduledFuture != null && !scheduledFuture.isDone()) {
            return;
        }
        if (updateScheduledExecutor.isShutdown()) {
            return;
        }
        try {
            scheduledFuture = updateScheduledExecutor.schedule(this::pollOrReschedule, delayNanos, NANOSECONDS);
        }
        catch (RejectedExecutionException e) {
            if (updateScheduledExecutor.isShutdown()) {
                return;
            }
            throw e;
        }
    }

    private synchronized boolean hasPendingRequestOrBackoff()
    {
        return future != null || (errorRateLimitFuture != null && !errorRateLimitFuture.isDone());
    }

    private long remainingDelayNanos()
    {
        long lastUpdate = lastUpdateNanos.get();
        long elapsedNanos = max(0L, ticker.read() - lastUpdate);
        if (elapsedNanos >= updateIntervalNanos) {
            return 0;
        }
        return updateIntervalNanos - elapsedNanos;
    }

    private synchronized void pollOrReschedule()
    {
        // Clear scheduledFuture before rescheduling because ScheduledFuture.isDone() is still false while running
        scheduledFuture = null;
        pollOrRescheduleInternal();
    }

    private synchronized void onErrorRateLimitComplete(ListenableFuture<Void> completedRateLimit)
    {
        if (errorRateLimitFuture != completedRateLimit) {
            return;
        }
        errorRateLimitFuture = null;
        pollOrRescheduleInternal();
    }

    private synchronized void pollOrRescheduleInternal()
    {
        try {
            if (!running) {
                return;
            }
            if (isDone(getTaskInfo())) {
                stop();
                return;
            }
            if (hasPendingRequestOrBackoff()) {
                return;
            }

            long remainingNanos = remainingDelayNanos();
            if (remainingNanos > 0) {
                scheduleNextUpdate(remainingNanos);
                return;
            }

            sendNextRequest();
        }
        catch (Throwable e) {
            // retry after a delay so a synchronous failure cannot stop polling or spin
            log.error(e, "Unexpected error while getting task info");
            scheduleNextUpdate(max(updateIntervalNanos, MIN_UNEXPECTED_FAILURE_RETRY_DELAY_NANOS));
        }
    }

    private synchronized void sendNextRequest()
    {
        // if throttled due to error, asynchronously wait for timeout and try again
        ListenableFuture<Void> errorRateLimit = errorTracker.acquireRequestPermit();
        if (!errorRateLimit.isDone()) {
            errorRateLimitFuture = errorRateLimit;
            errorRateLimit.addListener(() -> onErrorRateLimitComplete(errorRateLimit), executor);
            return;
        }

        TaskStatus taskStatus = getTaskInfo().taskStatus();
        HttpUriBuilder httpUriBuilder = uriBuilderFrom(taskStatus.self());
        URI uri = summarizeTaskInfo ? httpUriBuilder.addParameter("summarize").build() : httpUriBuilder.build();
        String nodeInstanceId = nodeInstance.nodeInstanceId();
        Request request = prepareGet()
                .setUri(uri)
                .setHeader(CONTENT_TYPE, JSON_UTF_8.toString())
                .setHeader(TRINO_NODE_INSTANCE_ID_HEADER, nodeInstanceId)
                .setSpanBuilder(spanBuilderFactory.get())
                .build();

        errorTracker.startRequest();
        future = httpClient.executeAsync(request, createTaskResponseHandler(taskInfoCodec));
        Futures.addCallback(future, new SimpleHttpResponseHandler<>(new TaskInfoResponseCallback(), request.getUri(), _ -> nodeInstance.canRetryRejectedRequest(nodeInstanceId), stats), executor);
    }

    synchronized void updateTaskInfo(TaskInfo newTaskInfo)
    {
        updateTaskInfo(newTaskInfo, isTaskInstanceMismatch(newTaskInfo));
    }

    /**
     * Applies the task info returned by a task update and postpones the next fetch.
     */
    void updateTaskInfoFromTaskUpdate(TaskInfo newTaskInfo)
    {
        lastUpdateNanos.set(ticker.read());
        updateTaskInfo(newTaskInfo);
    }

    private synchronized void updateTaskInfo(TaskInfo newTaskInfo, boolean taskInstanceMismatch)
    {
        TaskStatus localTaskStatus = taskStatusFetcher.getTaskStatus();
        newTaskInfo = newTaskInfo.withTaskStatus(newTaskInfo.taskStatus().withoutOutputSkew());

        if (taskInstanceMismatch) {
            // Defer until TaskStatusFetcher (running in loop) detects the mismatch and marks the task done (FAILED) locally.
            // Finalizing now would use task info from the restarted worker's task instance.
            if (!localTaskStatus.state().isDone()) {
                log.debug(
                        "Task %s received TaskInfo with mismatched instance id (expected %s, observed %s) but local status is %s; deferring finalization",
                        taskId,
                        taskStatusFetcher.getExpectedTaskInstanceId(),
                        newTaskInfo.taskStatus().taskInstanceId(),
                        localTaskStatus.state());
                return;
            }
            log.warn(
                    "Task %s received a TaskInfo from a different task instance (expected %s, observed %s); worker at %s likely restarted. Finalizing task info locally.",
                    taskId,
                    taskStatusFetcher.getExpectedTaskInstanceId(),
                    newTaskInfo.taskStatus().taskInstanceId(),
                    newTaskInfo.taskStatus().self());
            newTaskInfo = getTaskInfo().withTaskStatus(localTaskStatus);
        }
        TaskStatus newRemoteTaskStatus = newTaskInfo.taskStatus();

        if (!newRemoteTaskStatus.taskId().equals(taskId)) {
            log.debug("Task ID mismatch on remote task status. Member task ID is %s, but remote task ID is %s. This will confuse finalTaskInfo listeners.", taskId, newRemoteTaskStatus.taskId());
        }

        if (localTaskStatus.state().isDone() && newRemoteTaskStatus.state().isDone() && localTaskStatus.state() != newRemoteTaskStatus.state()) {
            // prefer local
            newTaskInfo = newTaskInfo.withTaskStatus(localTaskStatus);
            if (!localTaskStatus.taskId().equals(taskId)) {
                log.debug("Task ID mismatch on local task status. Member task ID is %s, but status-fetcher ID is %s. This will confuse finalTaskInfo listeners.", taskId, newRemoteTaskStatus.taskId());
            }
        }

        if (estimatedMemory.isPresent()) {
            newTaskInfo = newTaskInfo.withEstimatedMemory(estimatedMemory.get());
        }

        // The segments have keys that the query info must not show
        Optional<List<CheckpointSegment>> newCheckpointSegments = newTaskInfo.outputBuffers().checkpointSegments();
        if (newCheckpointSegments.isPresent()) {
            checkpointSegments.set(newCheckpointSegments.get());
            newTaskInfo = newTaskInfo.pruneCheckpointSegments();
        }

        boolean missingSpoolingOutputStats = false;
        if (newTaskInfo.taskStatus().state().isDone()) {
            boolean wasSet = spoolingOutputStats.compareAndSet(null, newTaskInfo.outputBuffers().spoolingOutputStats().orElse(null));
            if (newTaskInfo.taskStatus().state() == TaskState.FINISHED && retryPolicy == TASK && wasSet && spoolingOutputStats.get() == null) {
                missingSpoolingOutputStats = true;
                if (log.isDebugEnabled()) {
                    log.debug("Task %s was updated to null spoolingOutputStats. Future calls to retrieveAndDropSpoolingOutputStats will fail; taskInfo=%s", taskId, taskInfoCodec.toJson(newTaskInfo));
                }
            }
            newTaskInfo = newTaskInfo.pruneSpoolingOutputStats();
        }

        TaskInfo newValue = newTaskInfo;
        boolean updated = taskInfo.setIf(newValue, oldValue -> {
            TaskStatus oldTaskStatus = oldValue.taskStatus();
            TaskStatus newTaskStatus = newValue.taskStatus();
            if (oldTaskStatus.state().isDone()) {
                // never update if the task has reached a terminal state
                return false;
            }
            if (oldTaskStatus.state().isTerminating() && !newTaskStatus.state().isTerminatingOrDone()) {
                // never update a terminating task to a state that is neither terminating nor done, since a task never resumes running
                return false;
            }
            // don't update to an older version (same version is ok)
            return newTaskStatus.version() >= oldTaskStatus.version();
        });

        if (updated && newValue.taskStatus().state().isDone()) {
            taskStatusFetcher.updateTaskStatus(newTaskInfo.taskStatus());
            boolean finalTaskInfoUpdated = finalTaskInfo.compareAndSet(Optional.empty(), Optional.of(newValue));
            if (missingSpoolingOutputStats && finalTaskInfoUpdated) {
                log.debug("Updated finalTaskInfo for task %s to one with missing spoolingOutputStats", taskId);
            }
            stop();
        }
    }

    private class TaskInfoResponseCallback
            implements SimpleHttpResponseCallback<TaskInfo>
    {
        private final long requestStartNanos = ticker.read();

        @Override
        public void success(TaskInfo newValue)
        {
            try (SetThreadName _ = new SetThreadName("TaskInfoFetcher-" + taskId)) {
                lastUpdateNanos.set(ticker.read());

                updateStats(requestStartNanos);
                boolean taskInstanceMismatch = taskStatusFetcher.recordRemoteTaskStatus(newValue.taskStatus());
                if (!taskInstanceMismatch) {
                    errorTracker.requestSucceeded();
                }
                updateTaskInfo(newValue, taskInstanceMismatch);
            }
            finally {
                cleanupRequest();
            }
        }

        @Override
        public void failed(Throwable cause)
        {
            try (SetThreadName _ = new SetThreadName("TaskInfoFetcher-" + taskId)) {
                lastUpdateNanos.set(ticker.read());

                // if task not already done, record error
                if (!isDone(getTaskInfo())) {
                    errorTracker.requestFailed(cause);
                }
            }
            catch (Error e) {
                onFail.accept(e);
                throw e;
            }
            catch (RuntimeException e) {
                onFail.accept(e);
            }
            finally {
                cleanupRequest();
            }
        }

        @Override
        public void fatal(Throwable cause)
        {
            try (SetThreadName _ = new SetThreadName("TaskInfoFetcher-" + taskId)) {
                lastUpdateNanos.set(ticker.read());
                onFail.accept(cause);
            }
            finally {
                cleanupRequest();
            }
        }
    }

    private boolean isTaskInstanceMismatch(TaskInfo newTaskInfo)
    {
        return taskStatusFetcher.isTaskInstanceMismatch(newTaskInfo.taskStatus().taskInstanceId());
    }

    private synchronized void cleanupRequest()
    {
        if (future != null && future.isDone()) {
            // remove outstanding reference to JSON response
            future = null;
        }
        scheduleNextUpdate();
    }

    private void updateStats(long currentRequestStartNanos)
    {
        stats.infoRoundTripMillis(succinctNanos(max(0L, ticker.read() - currentRequestStartNanos)).toMillis());
    }

    private static boolean isDone(TaskInfo taskInfo)
    {
        return taskInfo.taskStatus().state().isDone();
    }
}
