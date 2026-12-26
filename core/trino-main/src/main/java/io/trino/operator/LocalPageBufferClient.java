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
package io.trino.operator;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.execution.SqlTaskManager;
import io.trino.execution.SqlTaskManager.SqlTaskWithResults;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.BufferResult;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.spi.TrinoException;
import jakarta.annotation.Nullable;

import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.concurrent.MoreFutures.addTimeout;
import static io.trino.execution.TaskState.ABORTED;
import static io.trino.execution.TaskState.ABORTING;
import static io.trino.execution.TaskState.FAILED;
import static io.trino.execution.TaskState.FAILING;
import static io.trino.execution.buffer.BufferResult.emptyResults;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPagePositionCount;
import static io.trino.server.TaskResource.DEFAULT_MAX_WAIT_TIME;
import static io.trino.server.TaskResource.randomizeWaitTime;
import static io.trino.spi.HostAddress.fromUri;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_FAILED;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_MISMATCH;
import static io.trino.util.Failures.REMOTE_TASK_MISMATCH_ERROR;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

@ThreadSafe
final class LocalPageBufferClient
        implements PageBufferClient
{
    private static final Logger log = Logger.get(LocalPageBufferClient.class);

    private final SqlTaskManager sqlTaskManager;
    private final TaskId remoteTaskId;
    private final URI location;
    private final OutputBufferId bufferId;
    private final DataSize maxResponseSize;
    private final DataSize maxResponseContentLength;
    private final boolean acknowledgePages;
    private final ClientCallback clientCallback;
    private final ScheduledExecutorService scheduledExecutor;
    private final Executor callbackExecutor;

    // Serializes handleResult, handleFailure, and failAsync per client.
    // Lock ordering: callbackLock -> DirectExchangeClient -> this. Never acquired by scheduleRequest(), close(), or getStatus().
    private final Object callbackLock = new Object();

    @GuardedBy("this")
    private boolean closed;
    @GuardedBy("this")
    private boolean scheduled;
    @GuardedBy("this")
    private boolean completed;
    @GuardedBy("this")
    private boolean destroyed;
    @GuardedBy("this")
    private OptionalLong taskInstanceId = OptionalLong.empty();
    @GuardedBy("this")
    private long token;
    @GuardedBy("this")
    @Nullable
    private ListenableFuture<BufferResult> future;
    @GuardedBy("this")
    private Instant lastUpdate = Instant.now();

    private final AtomicBoolean stateListenerRegistered = new AtomicBoolean();
    private final AtomicInteger pagesReceived = new AtomicInteger();
    private final AtomicLong rowsReceived = new AtomicLong();
    private final AtomicInteger completedFetches = new AtomicInteger();
    // synchronized on `this` for update
    private volatile long averageRequestSizeInBytes;

    LocalPageBufferClient(
            SqlTaskManager sqlTaskManager,
            TaskId remoteTaskId,
            URI location,
            DataSize maxResponseSize,
            DataSize maxResponseContentLength,
            boolean acknowledgePages,
            ClientCallback clientCallback,
            ScheduledExecutorService scheduledExecutor,
            Executor callbackExecutor)
    {
        this.sqlTaskManager = requireNonNull(sqlTaskManager, "sqlTaskManager is null");
        this.remoteTaskId = requireNonNull(remoteTaskId, "remoteTaskId is null");
        this.location = requireNonNull(location, "location is null");
        this.bufferId = extractBufferId(location);
        this.maxResponseSize = requireNonNull(maxResponseSize, "maxResponseSize is null");
        this.maxResponseContentLength = requireNonNull(maxResponseContentLength, "maxResponseContentLength is null");
        this.acknowledgePages = acknowledgePages;
        this.clientCallback = requireNonNull(clientCallback, "clientCallback is null");
        this.scheduledExecutor = requireNonNull(scheduledExecutor, "scheduledExecutor is null");
        this.callbackExecutor = requireNonNull(callbackExecutor, "callbackExecutor is null");
    }

    @Override
    public TaskId getRemoteTaskId()
    {
        return remoteTaskId;
    }

    @Override
    public long getAverageRequestSizeInBytes()
    {
        return averageRequestSizeInBytes;
    }

    @VisibleForTesting
    int getCompletedFetches()
    {
        return completedFetches.get();
    }

    @Override
    public synchronized PageBufferClientStatus getStatus()
    {
        String state;
        if (closed) {
            state = "closed";
        }
        else if (future != null) {
            state = "running";
        }
        else if (scheduled) {
            state = "scheduled";
        }
        else if (completed) {
            state = "completed";
        }
        else {
            state = "queued";
        }
        return new PageBufferClientStatus(
                location,
                state,
                lastUpdate,
                rowsReceived.get(),
                pagesReceived.get(),
                OptionalLong.empty(),
                OptionalInt.empty(),
                // Request counters track HTTP requests only
                0,
                0,
                0,
                0,
                "local");
    }

    @Override
    public void scheduleRequest()
    {
        long requestToken;
        synchronized (this) {
            if (closed || future != null || scheduled || completed) {
                return;
            }
            scheduled = true;
            requestToken = token;
            lastUpdate = Instant.now();
        }

        // Deliberately read the local producer buffer synchronously under DirectExchangeClient's monitor:
        // producer buffers do not call back into the exchange client, avoiding an extra executor hop.
        SqlTaskWithResults taskWithResults;
        ListenableFuture<BufferResult> resultFuture = null;
        try {
            taskWithResults = sqlTaskManager.getTaskResults(remoteTaskId, bufferId, requestToken, maxResponseSize);
            resultFuture = taskWithResults.getResultsFuture();

            // Match TaskResource.getResults bounded wait so a parked read wakes up to refresh heartbeats
            // and re-check task state. Attach the callback only to the timeout future so a timeout and
            // a real result cannot both deliver.
            if (!resultFuture.isDone()) {
                BufferResult emptyTimeoutResult = emptyResults(taskWithResults.getTaskInstanceId(), requestToken, false);
                resultFuture = addTimeout(
                        resultFuture,
                        () -> emptyTimeoutResult,
                        randomizeWaitTime(DEFAULT_MAX_WAIT_TIME),
                        scheduledExecutor);
            }

            if (stateListenerRegistered.compareAndSet(false, true)) {
                sqlTaskManager.addStateChangeListener(remoteTaskId, newState -> {
                    if (newState == FAILED || newState == FAILING || newState == ABORTED || newState == ABORTING) {
                        failAsync(remoteTaskFailed());
                    }
                });
            }
        }
        catch (Throwable t) {
            if (resultFuture != null) {
                resultFuture.cancel(false);
            }
            synchronized (this) {
                scheduled = false;
            }
            failAsync(t);
            return;
        }

        synchronized (this) {
            scheduled = false;
            if (closed) {
                resultFuture.cancel(false);
                return;
            }
            future = resultFuture;
        }

        ListenableFuture<BufferResult> expectedFuture = resultFuture;
        try {
            Futures.addCallback(resultFuture, new FutureCallback<>()
            {
                @Override
                public void onSuccess(BufferResult result)
                {
                    synchronized (callbackLock) {
                        try {
                            handleResult(taskWithResults, result, expectedFuture);
                        }
                        catch (Throwable t) {
                            handleFailure(t, expectedFuture);
                        }
                    }
                }

                @Override
                public void onFailure(Throwable t)
                {
                    synchronized (callbackLock) {
                        handleFailure(t, expectedFuture);
                    }
                }
            }, callbackExecutor);
        }
        catch (Throwable t) {
            synchronized (this) {
                if (future == expectedFuture) {
                    future = null;
                }
            }
            expectedFuture.cancel(false);
            failAsync(t);
        }
    }

    private void handleResult(SqlTaskWithResults taskWithResults, BufferResult result, ListenableFuture<BufferResult> expectedFuture)
    {
        boolean taskFailed;
        OptionalLong mismatchedExpectedTaskInstanceId = OptionalLong.empty();
        boolean tokenMatched = false;
        synchronized (this) {
            if (future == expectedFuture) {
                future = null;
            }
            lastUpdate = Instant.now();
            if (closed) {
                return;
            }
            taskFailed = taskWithResults.isTaskFailedOrFailing();
            if (!taskFailed) {
                if (taskInstanceId.isEmpty()) {
                    taskInstanceId = OptionalLong.of(result.taskInstanceId());
                }
                else if (taskInstanceId.orElseThrow() != result.taskInstanceId()) {
                    mismatchedExpectedTaskInstanceId = taskInstanceId;
                }

                if (mismatchedExpectedTaskInstanceId.isEmpty()) {
                    if (result.token() == token) {
                        token = result.nextToken();
                        tokenMatched = true;
                    }
                    if (result.bufferComplete()) {
                        completed = true;
                    }
                }
            }
        }

        taskWithResults.recordHeartbeat();

        if (taskFailed) {
            clientCallback.clientFailed(this, remoteTaskFailed());
            return;
        }

        if (mismatchedExpectedTaskInstanceId.isPresent()) {
            clientCallback.clientFailed(this, new TrinoException(REMOTE_TASK_MISMATCH, format(
                    "%s (%s). Expected taskInstanceId: %s, received taskInstanceId: %s",
                    REMOTE_TASK_MISMATCH_ERROR,
                    fromUri(location),
                    mismatchedExpectedTaskInstanceId.orElseThrow(),
                    result.taskInstanceId())));
            return;
        }

        List<Slice> pages = tokenMatched ? result.serializedPages() : List.of();
        long bytesReceived = 0;
        long rowCount = 0;
        for (Slice page : pages) {
            bytesReceived += page.length();
            rowCount += getSerializedPagePositionCount(page);
        }

        if (bytesReceived > maxResponseContentLength.toBytes()) {
            destroyTaskResultsOnce();
            clientCallback.clientFailed(this, new PageTooLargeException());
            return;
        }

        if (!pages.isEmpty() && acknowledgePages) {
            try {
                sqlTaskManager.acknowledgeTaskResults(remoteTaskId, bufferId, result.nextToken());
            }
            catch (RuntimeException e) {
                log.debug(e, "Error acknowledging local task results for %s/%s", remoteTaskId, bufferId);
            }
        }

        boolean pagesAccepted = clientCallback.addPages(this, pages);
        if (!pages.isEmpty() && pagesAccepted) {
            pagesReceived.addAndGet(pages.size());
            rowsReceived.addAndGet(rowCount);
        }

        recordCompletedFetch(bytesReceived);

        if (result.bufferComplete()) {
            destroyTaskResultsOnce();
            clientCallback.clientFinished(this);
        }
        else {
            clientCallback.requestComplete(this);
        }
    }

    private synchronized void recordCompletedFetch(long bytesReceived)
    {
        int fetches = completedFetches.incrementAndGet();
        // AVG_n = AVG_(n-1) * (n-1)/n + VALUE_n / n
        averageRequestSizeInBytes = (long) ((1.0 * averageRequestSizeInBytes * (fetches - 1)) + bytesReceived) / fetches;
    }

    @VisibleForTesting
    void handleFailure(Throwable t, ListenableFuture<BufferResult> expectedFuture)
    {
        synchronized (this) {
            if (future == expectedFuture) {
                future = null;
            }
            lastUpdate = Instant.now();
            if (closed) {
                return;
            }
        }
        clientCallback.clientFailed(this, t);
    }

    private void failAsync(Throwable cause)
    {
        callbackExecutor.execute(() -> {
            synchronized (callbackLock) {
                synchronized (this) {
                    if (closed || completed) {
                        return;
                    }
                }
                clientCallback.clientFailed(this, cause);
            }
        });
    }

    private TrinoException remoteTaskFailed()
    {
        return new TrinoException(REMOTE_TASK_FAILED, format("Remote task failed: %s", remoteTaskId));
    }

    @Override
    public void close()
    {
        ListenableFuture<BufferResult> futureToCancel;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            futureToCancel = future;
            future = null;
            lastUpdate = Instant.now();
        }
        if (futureToCancel != null) {
            futureToCancel.cancel(false);
        }
        destroyTaskResultsOnce();
    }

    private void destroyTaskResultsOnce()
    {
        synchronized (this) {
            if (destroyed) {
                return;
            }
            destroyed = true;
        }
        try {
            sqlTaskManager.destroyTaskResults(remoteTaskId, bufferId);
        }
        catch (RuntimeException e) {
            log.debug(e, "Error destroying local task results for %s/%s", remoteTaskId, bufferId);
        }
    }

    private static OutputBufferId extractBufferId(URI location)
    {
        // Path built by PipelinedStageExecution / PipelinedQueryScheduler: {baseUri}/v1/task/{taskId}/results/{bufferId}
        String path = location.getPath();
        int lastSlash = path.lastIndexOf('/');
        checkArgument(lastSlash >= 0 && lastSlash < path.length() - 1, "Invalid buffer location: %s", location);
        return OutputBufferId.valueOf(path.substring(lastSlash + 1));
    }
}
