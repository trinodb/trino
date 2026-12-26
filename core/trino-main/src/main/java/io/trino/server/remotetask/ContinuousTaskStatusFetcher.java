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

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.concurrent.SetThreadName;
import io.airlift.http.client.FullJsonResponseHandler;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.Request;
import io.airlift.json.JsonCodec;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.SpanBuilder;
import io.trino.execution.OutputSkewReport;
import io.trino.execution.StateMachine;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStatus;
import io.trino.spi.HostAddress;
import io.trino.spi.TrinoException;

import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static com.google.common.net.MediaType.JSON_UTF_8;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.http.client.HttpUriBuilder.uriBuilderFrom;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.airlift.units.Duration.nanosSince;
import static io.trino.server.InternalHeaders.TRINO_CURRENT_VERSION_HEADER;
import static io.trino.server.InternalHeaders.TRINO_MAX_WAIT_HEADER;
import static io.trino.server.InternalHeaders.TRINO_NODE_INSTANCE_ID_HEADER;
import static io.trino.server.remotetask.TaskResponseHandler.createTaskResponseHandler;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_MISMATCH;
import static io.trino.util.Failures.REMOTE_TASK_MISMATCH_ERROR;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

class ContinuousTaskStatusFetcher
{
    private static final Logger log = Logger.get(ContinuousTaskStatusFetcher.class);

    private final TaskId taskId;
    private final RemoteTaskNodeInstance nodeInstance;
    private final Consumer<Throwable> onFail;
    private final Consumer<OutputSkewReport> onOutputSkew;
    private final StateMachine<TaskStatus> taskStatus;
    private final AtomicLong expectedTaskInstanceId = new AtomicLong();
    private final AtomicBoolean remoteTaskDone = new AtomicBoolean();
    private final JsonCodec<TaskStatus> taskStatusCodec;
    private final DynamicFiltersFetcher dynamicFiltersFetcher;

    private final Duration refreshMaxWait;
    private final Executor executor;
    private final HttpClient httpClient;
    private final Supplier<SpanBuilder> spanBuilderFactory;
    private final RequestErrorTracker errorTracker;
    private final RemoteTaskStats stats;

    @GuardedBy("this")
    private boolean running;

    @GuardedBy("this")
    private long generation;

    @GuardedBy("this")
    private ListenableFuture<FullJsonResponseHandler.JsonResponse<TaskStatus>> future;

    public ContinuousTaskStatusFetcher(
            Consumer<Throwable> onFail,
            Consumer<OutputSkewReport> onOutputSkew,
            TaskStatus initialTaskStatus,
            RemoteTaskNodeInstance nodeInstance,
            Duration refreshMaxWait,
            JsonCodec<TaskStatus> taskStatusCodec,
            DynamicFiltersFetcher dynamicFiltersFetcher,
            Executor executor,
            HttpClient httpClient,
            Supplier<SpanBuilder> spanBuilderFactory,
            Duration maxErrorDuration,
            ScheduledExecutorService errorScheduledExecutor,
            RemoteTaskStats stats)
    {
        requireNonNull(initialTaskStatus, "initialTaskStatus is null");

        this.taskId = initialTaskStatus.taskId();
        this.nodeInstance = requireNonNull(nodeInstance, "nodeInstance is null");
        this.onFail = requireNonNull(onFail, "onFail is null");
        this.onOutputSkew = requireNonNull(onOutputSkew, "onOutputSkew is null");
        this.taskStatus = new StateMachine<>("task-" + taskId, executor, initialTaskStatus);
        this.expectedTaskInstanceId.set(initialTaskStatus.taskInstanceId());

        this.refreshMaxWait = requireNonNull(refreshMaxWait, "refreshMaxWait is null");
        this.taskStatusCodec = requireNonNull(taskStatusCodec, "taskStatusCodec is null");
        this.dynamicFiltersFetcher = requireNonNull(dynamicFiltersFetcher, "dynamicFiltersFetcher is null");

        this.executor = requireNonNull(executor, "executor is null");
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        this.spanBuilderFactory = requireNonNull(spanBuilderFactory, "spanBuilderFactory is null");

        this.errorTracker = new RequestErrorTracker(taskId, initialTaskStatus.self(), maxErrorDuration, errorScheduledExecutor, "getting task status");
        this.stats = requireNonNull(stats, "stats is null");
    }

    public synchronized void start()
    {
        if (running) {
            // already running
            return;
        }
        running = true;
        errorTracker.reset();
        scheduleNextRequest();
    }

    public synchronized void stop()
    {
        running = false;
        generation++;
        if (future != null) {
            future.cancel(true);
            future = null;
        }
    }

    private synchronized void scheduleNextRequest()
    {
        // stopped or done?
        TaskStatus taskStatus = getTaskStatus();
        if (!running || taskStatus.state().isDone()) {
            return;
        }

        // outstanding request?
        if (future != null && !future.isDone()) {
            // this should never happen
            log.error("Cannot reschedule update because an update is already running");
            return;
        }

        // if throttled due to error, asynchronously wait for timeout and try again
        ListenableFuture<Void> errorRateLimit = errorTracker.acquireRequestPermit();
        if (!errorRateLimit.isDone()) {
            long requestGeneration = generation;
            errorRateLimit.addListener(() -> scheduleNextRequest(requestGeneration), executor);
            return;
        }

        String nodeInstanceId = nodeInstance.nodeInstanceId();
        Request request = prepareGet()
                .setUri(uriBuilderFrom(taskStatus.self()).appendPath("status").build())
                .setHeader(CONTENT_TYPE, JSON_UTF_8.toString())
                .setHeader(TRINO_CURRENT_VERSION_HEADER, Long.toString(taskStatus.version()))
                .setHeader(TRINO_MAX_WAIT_HEADER, refreshMaxWait.toString())
                .setHeader(TRINO_NODE_INSTANCE_ID_HEADER, nodeInstanceId)
                .setSpanBuilder(spanBuilderFactory.get())
                .build();

        errorTracker.startRequest();
        long requestGeneration = generation;
        future = httpClient.executeAsync(request, createTaskResponseHandler(taskStatusCodec));
        Futures.addCallback(future, new SimpleHttpResponseHandler<>(new TaskStatusResponseCallback(requestGeneration), request.getUri(), _ -> nodeInstance.canRetryRejectedRequest(nodeInstanceId), stats), executor);
    }

    private synchronized void scheduleNextRequest(long expectedGeneration)
    {
        if (generation != expectedGeneration) {
            return;
        }
        scheduleNextRequest();
    }

    /**
     * Records a status reported by the remote worker, marking the remote task done once
     * the expected task instance reports a terminal state. Statuses synthesized locally by
     * the coordinator must not be passed here so background cleanup continues retrying.
     *
     * @return true if the status came from a different task instance
     */
    boolean recordRemoteTaskStatus(TaskStatus remoteStatus)
    {
        boolean mismatch = isTaskInstanceMismatch(remoteStatus.taskInstanceId());
        if (!mismatch && remoteStatus.state().isDone()) {
            remoteTaskDone.set(true);
        }
        return mismatch;
    }

    /**
     * Marks the remote task as gone when the worker restarted and there is nothing left to clean up.
     */
    void markRemoteTaskGone()
    {
        remoteTaskDone.set(true);
    }

    boolean isRemoteTaskDone()
    {
        return remoteTaskDone.get();
    }

    TaskStatus getTaskStatus()
    {
        return taskStatus.get();
    }

    long getExpectedTaskInstanceId()
    {
        return expectedTaskInstanceId.get();
    }

    /**
     * Checks whether a response was produced by a different task instance than the one this
     * task is tracking. A restarted worker rejects the requests based on the node instance id,
     * so this happens only when the worker no longer remembers the task, for example because
     * it was removed after it had completed, and creates a new task on demand
     * ({@code SqlTaskManager#getTask}) with a different {@code taskInstanceId}.
     *
     * <p>Both the task status and the task info responses are checked here. The first non-zero
     * instance id seen in either is latched as the expected value, so the mismatch is detected
     * even when only one of them reached the coordinator before the task was replaced.
     */
    boolean isTaskInstanceMismatch(long remoteInstanceId)
    {
        if (remoteInstanceId == 0) {
            return false;
        }
        expectedTaskInstanceId.compareAndSet(0, remoteInstanceId);
        return expectedTaskInstanceId.get() != remoteInstanceId;
    }

    private class TaskStatusResponseCallback
            implements SimpleHttpResponseCallback<TaskStatus>
    {
        private final long requestStartNanos = System.nanoTime();
        private final long requestGeneration;

        private TaskStatusResponseCallback(long requestGeneration)
        {
            this.requestGeneration = requestGeneration;
        }

        @Override
        public void success(TaskStatus value)
        {
            try (SetThreadName _ = new SetThreadName("ContinuousTaskStatusFetcher-" + taskId)) {
                updateStats(requestStartNanos);
                boolean taskMismatch = recordRemoteTaskStatus(value);
                updateTaskStatus(value, taskMismatch);
                errorTracker.requestSucceeded();
            }
            finally {
                completeRequest(requestGeneration, true);
            }
        }

        @Override
        public void failed(Throwable cause)
        {
            try (SetThreadName _ = new SetThreadName("ContinuousTaskStatusFetcher-" + taskId)) {
                updateStats(requestStartNanos);
                // if task not already done, record error
                TaskStatus taskStatus = getTaskStatus();
                if (!taskStatus.state().isDone()) {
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
                completeRequest(requestGeneration, true);
            }
        }

        @Override
        public void fatal(Throwable cause)
        {
            try (SetThreadName _ = new SetThreadName("ContinuousTaskStatusFetcher-" + taskId)) {
                updateStats(requestStartNanos);
                onFail.accept(cause);
            }
            finally {
                completeRequest(requestGeneration, false);
            }
        }
    }

    private synchronized void completeRequest(long requestGeneration, boolean reschedule)
    {
        if (generation != requestGeneration) {
            return;
        }
        if (future != null && future.isDone()) {
            // remove outstanding reference to JSON response
            future = null;
        }
        if (reschedule) {
            scheduleNextRequest();
        }
    }

    void updateTaskStatus(TaskStatus newValue)
    {
        updateTaskStatus(newValue, isTaskInstanceMismatch(newValue.taskInstanceId()));
    }

    private void updateTaskStatus(TaskStatus newValue, boolean taskMismatch)
    {
        if (!taskMismatch) {
            newValue.outputSkew().ifPresent(onOutputSkew);
            // change to new value if old value is not changed and new value has a newer version
            taskStatus.setIf(newValue.withoutOutputSkew(), oldValue -> {
                if (oldValue.state().isDone()) {
                    // never update if the task has reached a terminal state
                    return false;
                }
                if (oldValue.state().isTerminating() && !newValue.state().isTerminatingOrDone()) {
                    // never update a terminating task to a state that is neither terminating nor done, since a task never resumes running
                    return false;
                }
                // don't update to an older version (same version is ok)
                return newValue.version() >= oldValue.version();
            });
        }

        if (taskMismatch) {
            // This will also set the task status to FAILED state directly.
            // Additionally, this will issue a DELETE for the task to the worker.
            // While sending the DELETE is not required, it is preferred because a task was created by the previous request.
            onFail.accept(new TrinoException(REMOTE_TASK_MISMATCH, format("%s (%s)", REMOTE_TASK_MISMATCH_ERROR, HostAddress.fromUri(getTaskStatus().self()))));
        }

        dynamicFiltersFetcher.updateDynamicFiltersVersionAndFetchIfNecessary(newValue.dynamicFiltersVersion());
    }

    /**
     * Listener is always notified asynchronously using a dedicated notification thread pool so, care should
     * be taken to avoid leaking {@code this} when adding a listener in a constructor. Additionally, it is
     * possible notifications are observed out of order due to the asynchronous execution.
     */
    public void addStateChangeListener(StateMachine.StateChangeListener<TaskStatus> stateChangeListener)
    {
        taskStatus.addStateChangeListener(stateChangeListener);
    }

    private void updateStats(long currentRequestStartNanos)
    {
        stats.statusRoundTripMillis(nanosSince(currentRequestStartNanos).toMillis());
    }
}
