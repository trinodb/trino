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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.http.client.FullJsonResponseHandler.JsonResponse;
import io.airlift.http.client.HeaderName;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.Request;
import io.airlift.http.client.ResponseHandler;
import io.airlift.http.client.ResponseTooLargeException;
import io.airlift.http.client.StatusResponseHandler.StatusResponse;
import io.airlift.log.Logger;
import io.airlift.stats.CounterStat;
import io.airlift.units.Duration;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.v2.control.ControlFrames.CommandPayload;
import io.trino.execution.v2.control.ControlFrames.ControlProtocolException;
import io.trino.execution.v2.control.ControlFrames.ExternalPayload;
import io.trino.execution.v2.control.ControlFrames.Frame;
import io.trino.execution.v2.control.ControlMessages.CommandRejected;
import io.trino.execution.v2.control.ControlMessages.ReleaseTaskCommand;
import io.trino.execution.v2.control.ControlMessages.TaskCommand;
import io.trino.execution.v2.control.ControlMessages.TaskFiltersMessage;
import io.trino.execution.v2.control.ControlMessages.TaskInventory;
import io.trino.execution.v2.control.ControlMessages.TaskStatusMessage;
import io.trino.execution.v2.control.ControlMessages.Welcome;
import io.trino.spi.TrinoException;
import org.eclipse.jetty.client.AsyncRequestContent;
import org.eclipse.jetty.client.Response;
import org.eclipse.jetty.client.Result;
import org.eclipse.jetty.http.HttpMethod;
import org.eclipse.jetty.http.HttpVersion;
import org.eclipse.jetty.io.Content;
import org.eclipse.jetty.util.Callback;

import java.io.EOFException;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.addExceptionCallback;
import static io.airlift.concurrent.MoreFutures.addSuccessCallback;
import static io.airlift.http.client.FullJsonResponseHandler.createFullJsonResponseHandler;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.http.client.HttpUriBuilder.uriBuilderFrom;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.airlift.http.client.Request.Builder.preparePut;
import static io.airlift.http.client.StaticBodyGenerator.createStaticBodyGenerator;
import static io.airlift.http.client.StatusResponseHandler.createStatusResponseHandler;
import static io.airlift.units.Duration.succinctNanos;
import static io.trino.execution.v2.control.ControlCodecs.commandFrame;
import static io.trino.execution.v2.control.ControlCodecs.frameType;
import static io.trino.execution.v2.control.ControlFrames.COMMAND_REJECTED;
import static io.trino.execution.v2.control.ControlFrames.FLAG_EXTERNAL;
import static io.trino.execution.v2.control.ControlFrames.HEARTBEAT;
import static io.trino.execution.v2.control.ControlFrames.HEARTBEAT_ACK;
import static io.trino.execution.v2.control.ControlFrames.MAX_PAYLOAD_BYTES;
import static io.trino.execution.v2.control.ControlFrames.TASK_FILTERS;
import static io.trino.execution.v2.control.ControlFrames.TASK_STATUS;
import static io.trino.execution.v2.control.ControlFrames.WELCOME;
import static io.trino.execution.v2.control.ControlFrames.workerPayloadTask;
import static io.trino.execution.v2.control.V2ControlResource.CONTROL_STREAM_TYPE;
import static io.trino.execution.v2.control.V2ControlResource.COORDINATOR_ID_HEADER;
import static io.trino.execution.v2.control.V2ControlResource.COORDINATOR_INSTANCE_HEADER;
import static io.trino.execution.v2.control.V2ControlResource.GENERATION_HEADER;
import static io.trino.execution.v2.control.V2ControlResource.MISDIRECTED_REQUEST;
import static io.trino.execution.v2.control.V2ControlResource.VERSION_HEADER;
import static io.trino.execution.v2.control.V2ControlResource.WORKER_INSTANCE_HEADER;
import static io.trino.execution.v2.control.V2ControlResource.WORKER_NODE_HEADER;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.REMOTE_HOST_GONE;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_ERROR;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * The control session with a remote worker. It keeps one long {@code POST /v2/control} open, whose
 * request body carries the commands and whose response carries the worker's events, both as frames.
 * <p>
 * The channel keeps every command for a task until the worker reports it applied it. When a stream
 * breaks, the channel opens a new one with a higher generation and the worker instance it expects.
 * The worker answers with the commands it applied for each task, and the channel sends the rest
 * again. A worker that restarted rejects the stream, and its tasks are lost at once. The channel
 * also replaces its stream on an interval, so no stream outlives its authentication token.
 * <p>
 * The writer takes turns between tasks, so one query sending many splits does not delay a cancel of
 * another, and a command too large for a frame is uploaded on its own request first, holding back
 * only the commands of its own task. A worker refuses an upload while it holds too many payloads,
 * until it applies the commands they belong to, so the channel retries an upload with backoff for
 * as long as it tries to reach an unreachable worker.
 */
@ThreadSafe
public final class HttpWorkerChannel
        implements WorkerChannel
{
    private static final Logger log = Logger.get(HttpWorkerChannel.class);
    private static final int MAX_WRITE_BATCH_BYTES = 256 * 1024;
    private static final long[] BACKOFF_MILLIS = {0, 50, 100, 250, 500, 1000};

    private final String nodeId;
    private final URI nodeUri;
    private final URI controlUri;
    private final String coordinatorId;
    private final String coordinatorInstanceId;
    private final org.eclipse.jetty.client.HttpClient streamClient;
    private final HttpClient sideClient;
    // the most bytes a stream holds in payloads fetched and not yet handed on
    private final long payloadBudgetBytes;
    private final Supplier<Map<String, String>> authenticationHeaders;
    private final ControlCodecs codecs;
    private final Executor executor;
    private final long heartbeatNanos;
    private final long silenceNanos;
    private final long rotationNanos;
    private final long maxErrorNanos;
    private final LongSupplier generations;
    private final CounterStat reconnects;
    private final CounterStat lostTasks;

    @GuardedBy("this")
    private long generation;
    @GuardedBy("this")
    private Stream current;
    @GuardedBy("this")
    private Stream pending;
    @GuardedBy("this")
    private Optional<String> workerInstanceId = Optional.empty();
    @GuardedBy("this")
    private boolean v2ExecutionAvailable;
    @GuardedBy("this")
    private boolean welcomed;
    // the worker serves no control streams, as when it runs without V2 execution, until a stream is welcomed
    @GuardedBy("this")
    private boolean controlUnavailable;
    @GuardedBy("this")
    private Optional<String> failure = Optional.of("Control session is not open yet");
    @GuardedBy("this")
    private long failingSinceNanos;
    @GuardedBy("this")
    private int consecutiveFailures;
    @GuardedBy("this")
    private long nextConnectNanos;
    @GuardedBy("this")
    private boolean closed;
    @GuardedBy("this")
    private final Map<TaskId, TaskLog> tasks = new LinkedHashMap<>();
    // commands without a place in the order of a task, sent once on the current stream
    @GuardedBy("this")
    private final ArrayDeque<Frame> outOfBand = new ArrayDeque<>();
    @GuardedBy("this")
    private long heartbeatSequence;

    public HttpWorkerChannel(
            String nodeId,
            URI nodeUri,
            String coordinatorId,
            String coordinatorInstanceId,
            org.eclipse.jetty.client.HttpClient streamClient,
            HttpClient sideClient,
            long payloadBudgetBytes,
            Supplier<Map<String, String>> authenticationHeaders,
            ControlCodecs codecs,
            Executor executor,
            LongSupplier generations,
            Duration heartbeatInterval,
            Duration sessionRotationInterval,
            Duration maxErrorDuration,
            CounterStat reconnects,
            CounterStat lostTasks)
    {
        this.nodeId = requireNonNull(nodeId, "nodeId is null");
        this.nodeUri = requireNonNull(nodeUri, "nodeUri is null");
        this.controlUri = uriBuilderFrom(nodeUri).appendPath("/v2/control").build();
        this.coordinatorId = requireNonNull(coordinatorId, "coordinatorId is null");
        this.coordinatorInstanceId = requireNonNull(coordinatorInstanceId, "coordinatorInstanceId is null");
        this.streamClient = requireNonNull(streamClient, "streamClient is null");
        this.sideClient = requireNonNull(sideClient, "sideClient is null");
        this.payloadBudgetBytes = payloadBudgetBytes;
        this.authenticationHeaders = requireNonNull(authenticationHeaders, "authenticationHeaders is null");
        this.codecs = requireNonNull(codecs, "codecs is null");
        this.executor = requireNonNull(executor, "executor is null");
        this.heartbeatNanos = heartbeatInterval.roundTo(NANOSECONDS);
        // a worker answers every heartbeat, so several missing answers mean the stream is stuck
        this.silenceNanos = max(heartbeatNanos * 5, MILLISECONDS.toNanos(2000));
        this.rotationNanos = sessionRotationInterval.roundTo(NANOSECONDS);
        this.maxErrorNanos = maxErrorDuration.roundTo(NANOSECONDS);
        this.generations = requireNonNull(generations, "generations is null");
        this.reconnects = requireNonNull(reconnects, "reconnects is null");
        this.lostTasks = requireNonNull(lostTasks, "lostTasks is null");
        this.nextConnectNanos = System.nanoTime();
    }

    @Override
    public String nodeId()
    {
        return nodeId;
    }

    public URI nodeUri()
    {
        return nodeUri;
    }

    @Override
    public synchronized boolean isReady()
    {
        return welcomed && failure.isEmpty() && v2ExecutionAvailable;
    }

    @Override
    public synchronized boolean cannotBecomeReady()
    {
        // the worker runs no V2 tasks until it restarts with other settings
        return closed || controlUnavailable || (welcomed && failure.isEmpty() && !v2ExecutionAvailable);
    }

    @Override
    public synchronized Optional<String> unavailableReason()
    {
        if (failure.isPresent()) {
            return failure.map(reason -> "Control session with node %s is not open: %s".formatted(nodeId, reason));
        }
        if (!v2ExecutionAvailable) {
            return Optional.of("Node %s does not run V2 tasks".formatted(nodeId));
        }
        return Optional.empty();
    }

    @Override
    public synchronized Optional<String> workerInstanceId()
    {
        return workerInstanceId;
    }

    @Override
    public void register(TaskId taskId, TaskListener listener)
    {
        synchronized (this) {
            checkState(!tasks.containsKey(taskId), "Task %s is already registered", taskId);
            if (!closed) {
                tasks.put(taskId, new TaskLog(listener));
                return;
            }
        }
        // the node left after the query placed a task on it
        notifyLost(ImmutableList.of(listener), new TrinoException(REMOTE_HOST_GONE, "Node %s left the cluster".formatted(nodeId)));
    }

    @Override
    public synchronized void unregister(TaskId taskId)
    {
        tasks.remove(taskId);
    }

    @Override
    public void send(TaskCommand command)
    {
        byte[] payload = codecs.encodeCommand(command);
        if (command instanceof ReleaseTaskCommand) {
            synchronized (this) {
                tasks.remove(command.taskId());
                outOfBand.add(commandFrame(command, 0, payload));
                notifyAll();
            }
            return;
        }
        // the limit covers the task and sequence ahead of the body
        byte[] inline = new CommandPayload(command.taskId(), command.sequence(), payload).encode();
        Outbound outbound;
        if (inline.length <= MAX_PAYLOAD_BYTES) {
            outbound = new Outbound(command.sequence(), new Frame(frameType(command), 0, inline), null);
        }
        else {
            String payloadId = UUID.randomUUID().toString();
            outbound = new Outbound(command.sequence(), commandFrame(command, FLAG_EXTERNAL, new ExternalPayload(payload.length, payloadId).encode()), SettableFuture.create());
            upload(command.taskId(), payloadId, payload, outbound.uploaded, 0, 0);
        }
        synchronized (this) {
            TaskLog log = tasks.get(command.taskId());
            if (log == null) {
                // the task was lost or released
                return;
            }
            log.add(outbound);
            notifyAll();
        }
    }

    @Override
    public ListenableFuture<TaskInfo> fetchTaskInfo(TaskId taskId, boolean summarize)
    {
        Request request = prepareGet()
                .setUri(uriBuilderFrom(controlUri).appendPath("task").appendPath(taskId.toString()).addParameter("summarize", String.valueOf(summarize)).build())
                .build();
        ListenableFuture<JsonResponse<TaskInfo>> response = sideClient.executeAsync(request, createFullJsonResponseHandler(codecs.taskInfoCodec()));
        return Futures.transform(response, result -> {
            if (result.getStatusCode() != 200 || !result.hasValue()) {
                throw new TrinoException(REMOTE_TASK_ERROR, "Failed to fetch info of task %s from node %s: %s %s".formatted(taskId, nodeId, result.getStatusCode(), result.getResponseBody()));
            }
            return result.getValue();
        }, directExecutor());
    }

    /**
     * Keeps the session alive: opens a stream when there is none, replaces an old or silent one, and
     * gives up on the tasks of a worker that stayed unreachable. Called on an interval.
     */
    public void maintain()
    {
        List<Stream> toAbort = new ArrayList<>();
        List<TaskListener> lost = ImmutableList.of();
        String lastFailure = null;
        boolean connect = false;
        long now = System.nanoTime();
        synchronized (this) {
            if (closed) {
                return;
            }
            if (current != null && now - current.lastReceivedNanos > silenceNanos) {
                toAbort.add(current);
            }
            if (pending != null && now - pending.startNanos > silenceNanos) {
                toAbort.add(pending);
            }
            if (current == null && pending == null && now - nextConnectNanos >= 0) {
                connect = true;
            }
            else if (current != null && pending == null && toAbort.isEmpty() && now - current.startNanos > rotationNanos && now - nextConnectNanos >= 0) {
                // a stream proves its authentication only when it opens
                connect = true;
            }
            if (current != null && current.welcomed && now - current.welcomedNanos > silenceNanos) {
                // the stream stayed up, so the failures are over; a stream that fails right after its welcome keeps counting
                failingSinceNanos = 0;
                consecutiveFailures = 0;
            }
            boolean healthy = current != null && current.welcomed;
            if (failingSinceNanos != 0 && now - failingSinceNanos > maxErrorNanos && !healthy && !tasks.isEmpty()) {
                lost = loseTasks();
                lastFailure = failure.orElse("unknown failure");
            }
        }
        toAbort.forEach(stream -> stream.abort(new TimeoutException("Control stream of node %s was silent".formatted(nodeId))));
        if (!lost.isEmpty()) {
            // a TLS or authentication failure must not look like a network outage
            notifyLost(lost, new TrinoException(REMOTE_HOST_GONE, "Could not reach node %s for %s: %s".formatted(nodeId, succinctNanos(maxErrorNanos), lastFailure)));
        }
        if (connect) {
            connect();
        }
    }

    /**
     * Closes the session with a node that left the cluster or moved, and gives up on its tasks.
     */
    public void close(String reason)
    {
        List<Stream> streams = new ArrayList<>();
        List<TaskListener> lost;
        synchronized (this) {
            closed = true;
            if (current != null) {
                streams.add(current);
            }
            if (pending != null) {
                streams.add(pending);
            }
            lost = loseTasks();
            welcomed = false;
            failure = Optional.of(reason);
            notifyAll();
        }
        streams.forEach(Stream::finish);
        notifyLost(lost, new TrinoException(REMOTE_HOST_GONE, "Control session with node %s closed: %s".formatted(nodeId, reason)));
    }

    @VisibleForTesting
    public synchronized long generation()
    {
        return generation;
    }

    /**
     * Breaks the current stream as a network failure would.
     */
    @VisibleForTesting
    public void breakStream()
    {
        Stream stream;
        synchronized (this) {
            stream = current;
        }
        if (stream != null) {
            stream.abort(new IOException("Stream broken for testing"));
        }
    }

    @VisibleForTesting
    public void rotate()
    {
        connect();
    }

    private void connect()
    {
        Stream stream;
        synchronized (this) {
            if (closed || pending != null) {
                return;
            }
            // the generations come from a counter of the coordinator, so a channel opened again for the same node continues above the old one
            generation = max(generation + 1, generations.getAsLong());
            stream = new Stream(generation);
            pending = stream;
        }
        stream.open(workerInstanceIdForConnect());
    }

    private synchronized Optional<String> workerInstanceIdForConnect()
    {
        return workerInstanceId;
    }

    private void onWelcome(Stream stream, Welcome welcome)
    {
        List<TaskListener> lost = new ArrayList<>();
        Stream replaced = null;
        synchronized (this) {
            if (closed || (stream != pending && stream != current)) {
                return;
            }
            if (welcome.generation() != stream.generation) {
                stream.abort(new IOException("Worker welcomed generation %s on stream %s".formatted(welcome.generation(), stream.generation)));
                return;
            }
            if (!welcome.workerNodeId().equals(nodeId)) {
                // another node took over the address, as when a node restarts at a new address
                stream.abort(new IOException("Node at %s is %s, not %s".formatted(nodeUri, welcome.workerNodeId(), nodeId)));
                return;
            }
            if (workerInstanceId.isPresent() && failure.isPresent()) {
                reconnects.update(1);
            }
            if (workerInstanceId.isPresent() && !workerInstanceId.get().equals(welcome.workerInstanceId())) {
                // the worker checks the instance the stream names, so this is a different process at the same address
                lost.addAll(loseTasks());
            }
            workerInstanceId = Optional.of(welcome.workerInstanceId());
            v2ExecutionAvailable = welcome.v2ExecutionAvailable();
            Map<TaskId, TaskInventory> inventory = new HashMap<>();
            for (TaskInventory task : welcome.inventory()) {
                inventory.put(task.taskId(), task);
            }
            for (Map.Entry<TaskId, TaskLog> entry : ImmutableList.copyOf(tasks.entrySet())) {
                TaskLog log = entry.getValue();
                TaskInventory task = inventory.remove(entry.getKey());
                if (task != null) {
                    log.acknowledge(task.appliedSequence());
                    log.rewind();
                }
                else if (log.acknowledged > 0) {
                    // the worker applied the create of this task, so it cannot have forgotten it without a restart
                    tasks.remove(entry.getKey());
                    lost.add(log.listener);
                }
                else {
                    // this worker instance never applied the create, since it keeps a tombstone for every task it ended
                    log.rewind();
                }
            }
            // tasks the coordinator no longer knows, which only a release frees
            for (TaskId unknown : inventory.keySet()) {
                ReleaseTaskCommand release = new ReleaseTaskCommand(unknown);
                outOfBand.add(commandFrame(release, 0, codecs.encodeCommand(release)));
            }
            if (stream == pending) {
                replaced = current;
                current = stream;
                pending = null;
            }
            stream.welcomed = true;
            stream.welcomedNanos = System.nanoTime();
            welcomed = true;
            controlUnavailable = false;
            failure = Optional.empty();
            notifyAll();
        }
        if (replaced != null) {
            replaced.finish();
        }
        notifyLost(lost, new TrinoException(REMOTE_HOST_GONE, "Node %s restarted".formatted(nodeId)));
    }

    private void onStreamEnd(Stream stream, int status, Optional<String> reportedInstance, Throwable cause)
    {
        List<TaskListener> lost = ImmutableList.of();
        TrinoException lostCause = null;
        synchronized (this) {
            boolean wasCurrent = stream == current;
            boolean wasPending = stream == pending;
            if (wasCurrent) {
                current = null;
            }
            if (wasPending) {
                pending = null;
            }
            if (!wasCurrent && !wasPending) {
                // a stream that was replaced
                return;
            }
            if (status == 412) {
                // the worker restarted, and its tasks are gone
                lost = loseTasks();
                lostCause = new TrinoException(REMOTE_HOST_GONE, "Node %s restarted".formatted(nodeId));
                workerInstanceId = reportedInstance;
                nextConnectNanos = System.nanoTime();
                failure = Optional.of("Worker restarted");
                welcomed = false;
            }
            else if (wasCurrent && pending != null) {
                // the worker ended the stream, cleanly or with a reset, because the pending one replaced it
                notifyAll();
                return;
            }
            else if (wasPending && current != null && !closed) {
                // the current stream still works, so only the replacement waits before the next attempt
                consecutiveFailures++;
                nextConnectNanos = System.nanoTime() + MILLISECONDS.toNanos(BACKOFF_MILLIS[min(consecutiveFailures, BACKOFF_MILLIS.length - 1)]);
                log.debug(cause, "Replacement control stream %s with node %s ended with status %s", stream.generation, nodeId, status);
            }
            else if (!closed) {
                long now = System.nanoTime();
                if (failingSinceNanos == 0) {
                    failingSinceNanos = now;
                }
                consecutiveFailures++;
                nextConnectNanos = now + MILLISECONDS.toNanos(BACKOFF_MILLIS[min(consecutiveFailures, BACKOFF_MILLIS.length - 1)]);
                String reason = cause == null ? "stream ended with status " + status : String.valueOf(cause.getMessage());
                failure = Optional.of(reason);
                if (status == 404) {
                    // a worker without V2 execution has no control resource, so admission need not wait for it, while the channel keeps trying in case it restarts with V2
                    controlUnavailable = true;
                }
                log.debug(cause, "Control stream %s with node %s ended: %s", stream.generation, nodeId, reason);
            }
            notifyAll();
        }
        if (lostCause != null) {
            notifyLost(lost, lostCause);
        }
    }

    @GuardedBy("this")
    private List<TaskListener> loseTasks()
    {
        List<TaskListener> listeners = tasks.values().stream()
                .map(log -> log.listener)
                .collect(toImmutableList());
        tasks.clear();
        return listeners;
    }

    private void notifyLost(List<TaskListener> listeners, TrinoException cause)
    {
        lostTasks.update(listeners.size());
        for (TaskListener listener : listeners) {
            try {
                listener.lost(cause);
            }
            catch (RuntimeException e) {
                log.error(e, "Task listener failed");
            }
        }
    }

    private void onFrame(Stream stream, Frame frame)
            throws IOException
    {
        switch (frame.type()) {
            // the writer sends nothing but heartbeats on the stream until the welcome arrives
            case WELCOME -> payload(stream, frame, payload -> onWelcome(stream, codecs.decodeWelcome(payload)));
            case HEARTBEAT_ACK -> {}
            case TASK_STATUS -> payload(stream, frame, payload -> onStatus(codecs.decodeTaskStatus(payload)));
            case TASK_FILTERS -> payload(stream, frame, payload -> onFilters(codecs.decodeTaskFilters(payload)));
            case COMMAND_REJECTED -> {
                if (frame.isExternal()) {
                    payload(stream, frame, payload -> onRejected(codecs.decodeCommandRejected(payload)));
                }
                else {
                    // waits for nothing, since the next stream would not bring the reason again
                    onRejected(codecs.decodeCommandRejected(frame.payload()));
                }
            }
            default -> throw new ControlProtocolException("Unexpected frame type %s from node %s".formatted(frame.type(), nodeId));
        }
    }

    /**
     * Hands frames of a stream on in the order they came. A payload too large for a frame comes on its own
     * request, and the frames behind it wait for it, since a done status must not overtake the filters ahead of
     * it. Payloads are fetched ahead of their turn, which saves a round trip for each, but only while the ones
     * fetched and not yet handed on fit the largest response the coordinator accepts. The rest stay on the worker.
     * A payload that cannot be fetched breaks the stream, and the worker sends its current state again on the next
     * one. A payload larger than the coordinator accepts would break that one too, so it ends its task instead.
     */
    private void payload(Stream stream, Frame frame, Consumer<byte[]> consumer)
            throws ControlProtocolException
    {
        Future.State previous = stream.delivered.state();
        if (previous == Future.State.FAILED || previous == Future.State.CANCELLED) {
            // a frame ahead of this one was lost, so the stream is breaking, and its successor brings the current state
            return;
        }
        if (!frame.isExternal()) {
            if (previous == Future.State.SUCCESS) {
                consumer.accept(frame.payload());
            }
            else {
                deliver(stream, frame, immediateFuture(frame.payload()), consumer);
            }
            return;
        }
        ExternalPayload external = ExternalPayload.decode(frame.payload());
        ListenableFuture<Optional<byte[]>> fetched = stream.fetch(external);
        // a failed fetch breaks the stream at once, not only when its turn comes
        addExceptionCallback(fetched, t -> onFrameLost(stream, frame, t));
        deliver(stream, frame, fetched, payload -> payload.ifPresentOrElse(consumer, () -> onPayloadTooLarge(external.id())));
        addSuccessCallback(stream.delivered, () -> stream.release(external));
    }

    /**
     * Hands a frame on once the frames ahead of it were handed on and its content is here.
     */
    private <T> void deliver(Stream stream, Frame frame, ListenableFuture<T> content, Consumer<T> consumer)
    {
        stream.delivered = Futures.transform(
                Futures.transformAsync(stream.delivered, _ -> content, directExecutor()),
                value -> {
                    consumer.accept(value);
                    return null;
                },
                executor);
        addExceptionCallback(stream.delivered, t -> onFrameLost(stream, frame, t));
    }

    private void onFrameLost(Stream stream, Frame frame, Throwable t)
    {
        // every frame behind a lost one is lost with it, and only the first one is worth a warning
        if (stream.stopFetches()) {
            if (isEndedOrReplaced(stream)) {
                // the worker drops the payloads of a stream when it closes, and the next one brings the current state
                log.debug(t, "Failed to take a %s frame of ended control stream %s from node %s", frame.type(), stream.generation, nodeId);
            }
            else {
                log.warn(t, "Failed to take a %s frame of the control stream from node %s", frame.type(), nodeId);
            }
        }
        stream.abort(t);
    }

    private ListenableFuture<Optional<byte[]>> fetchPayload(String payloadId)
    {
        Request request = prepareGet()
                .setUri(uriBuilderFrom(controlUri).appendPath("payload").appendPath(payloadId).build())
                .setHeader(HeaderName.of(COORDINATOR_ID_HEADER), coordinatorId)
                .build();
        return sideClient.executeAsync(request, new BytesResponseHandler());
    }

    /**
     * Whether the stream ended, or another one took its place or is about to. The worker closes the
     * older stream before the welcome of the newer one reaches this channel.
     */
    private synchronized boolean isEndedOrReplaced(Stream stream)
    {
        return stream != pending && (stream != current || pending != null);
    }

    private void onPayloadTooLarge(String payloadId)
    {
        TaskId taskId = workerPayloadTask(payloadId)
                .orElseThrow(() -> new TrinoException(REMOTE_TASK_ERROR, "Welcome of node %s is larger than v2-control.http-client.max-response-content-length of the coordinator".formatted(nodeId)));
        TaskListener listener = listener(taskId);
        if (listener == null) {
            // the task was lost or released
            return;
        }
        // the worker forgets a released task, so it does not send the message again on the next stream
        send(new ReleaseTaskCommand(taskId));
        listener.lost(new TrinoException(REMOTE_TASK_ERROR, "Control message for task %s from node %s is larger than v2-control.http-client.max-response-content-length of the coordinator".formatted(taskId, nodeId)));
    }

    private void onStatus(TaskStatusMessage status)
    {
        TaskListener listener;
        synchronized (this) {
            TaskLog log = tasks.get(status.taskId());
            if (log == null) {
                return;
            }
            log.acknowledge(status.appliedSequence());
            listener = log.listener;
        }
        listener.status(status);
    }

    private void onFilters(TaskFiltersMessage filters)
    {
        TaskListener listener = listener(filters.taskId());
        if (listener != null) {
            listener.filters(filters);
        }
    }

    private void onRejected(CommandRejected rejected)
    {
        TaskListener listener = listener(rejected.taskId());
        if (listener != null) {
            listener.rejected(rejected);
        }
    }

    private synchronized TaskListener listener(TaskId taskId)
    {
        TaskLog log = tasks.get(taskId);
        return log == null ? null : log.listener;
    }

    /**
     * Uploads the payload of a command, and retries until the worker stores it, nothing waits for it
     * any more, or the uploads failed for the error budget of the channel, which then fails the task.
     */
    private void upload(TaskId taskId, String payloadId, byte[] payload, SettableFuture<Void> uploaded, int failures, long failingSinceNanos)
    {
        Request request = preparePut()
                .setUri(uriBuilderFrom(controlUri).appendPath("payload").appendPath(payloadId).build())
                .setHeader(HeaderName.of(COORDINATOR_ID_HEADER), coordinatorId)
                .setHeader(HeaderName.of(COORDINATOR_INSTANCE_HEADER), coordinatorInstanceId)
                .setHeader(CONTENT_TYPE, "application/octet-stream")
                .setBodyGenerator(createStaticBodyGenerator(payload))
                .build();
        Futures.addCallback(sideClient.executeAsync(request, createStatusResponseHandler()), new FutureCallback<>()
        {
            @Override
            public void onSuccess(StatusResponse response)
            {
                if (response.getStatusCode() / 100 == 2) {
                    uploaded.set(null);
                    wake();
                    return;
                }
                onFailure(new IOException("Upload of control payload %s to node %s failed with status %s".formatted(payloadId, nodeId, response.getStatusCode())));
            }

            @Override
            public void onFailure(Throwable t)
            {
                long now = System.nanoTime();
                long failingSince = failures == 0 ? now : failingSinceNanos;
                // the callback runs on a virtual thread, so it waits out the backoff in place, and stops on an interrupt
                if (now - failingSince <= maxErrorNanos && awaitsUpload(taskId) && backOff(failures + 1) && awaitsUpload(taskId)) {
                    upload(taskId, payloadId, payload, uploaded, failures + 1, failingSince);
                    return;
                }
                uploaded.setException(t);
                TaskListener listener;
                synchronized (HttpWorkerChannel.this) {
                    // a task that was released, or lost as when the channel closed, has no one left to tell
                    TaskLog log = tasks.remove(taskId);
                    listener = log == null ? null : log.listener;
                }
                if (listener != null) {
                    listener.lost(new TrinoException(REMOTE_TASK_ERROR, "Could not send a command for task %s to node %s".formatted(taskId, nodeId), t));
                }
            }
        }, executor);
    }

    private synchronized boolean awaitsUpload(TaskId taskId)
    {
        return !closed && tasks.containsKey(taskId);
    }

    private static boolean backOff(int failures)
    {
        try {
            MILLISECONDS.sleep(BACKOFF_MILLIS[min(failures, BACKOFF_MILLIS.length - 1)]);
            return true;
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private synchronized void wake()
    {
        notifyAll();
    }

    /**
     * Collects the frames the writer of the stream sends next, taking turns between tasks, or
     * waits for some. Returns empty when the stream is done.
     */
    private synchronized Optional<List<Frame>> nextFrames(Stream stream)
            throws InterruptedException
    {
        while (true) {
            if (closed || stream.done || (stream != current && stream != pending)) {
                return Optional.empty();
            }
            List<Frame> frames = new ArrayList<>();
            long now = System.nanoTime();
            if (stream.welcomed) {
                int bytes = 0;
                while (!outOfBand.isEmpty() && bytes < MAX_WRITE_BATCH_BYTES) {
                    Frame frame = outOfBand.poll();
                    frames.add(frame);
                    bytes += frame.encodedSize();
                }
                boolean progress = true;
                while (progress && bytes < MAX_WRITE_BATCH_BYTES) {
                    progress = false;
                    for (TaskLog log : tasks.values()) {
                        Optional<Frame> frame = log.next();
                        if (frame.isPresent()) {
                            frames.add(frame.get());
                            bytes += frame.get().encodedSize();
                            progress = true;
                        }
                    }
                }
            }
            if (now - stream.lastHeartbeatNanos >= heartbeatNanos) {
                heartbeatSequence++;
                frames.add(codecs.heartbeat(HEARTBEAT, heartbeatSequence));
                stream.lastHeartbeatNanos = now;
            }
            if (!frames.isEmpty()) {
                return Optional.of(frames);
            }
            long waitNanos = heartbeatNanos - (now - stream.lastHeartbeatNanos);
            NANOSECONDS.timedWait(this, max(waitNanos, 1));
        }
    }

    private static final class TaskLog
    {
        private final TaskListener listener;
        // commands the worker did not report applied, in order
        private final List<Outbound> log = new ArrayList<>();
        // the commands at the start of the log that were written on the current stream
        private int written;
        private long acknowledged;

        private TaskLog(TaskListener listener)
        {
            this.listener = requireNonNull(listener, "listener is null");
        }

        public void add(Outbound outbound)
        {
            if (outbound.sequence > 0 && outbound.sequence <= acknowledged) {
                return;
            }
            log.add(outbound);
        }

        public void acknowledge(long appliedSequence)
        {
            if (appliedSequence <= acknowledged) {
                return;
            }
            acknowledged = appliedSequence;
            int removed = 0;
            while (!log.isEmpty() && log.getFirst().sequence > 0 && log.getFirst().sequence <= appliedSequence) {
                log.removeFirst();
                removed++;
            }
            written = max(0, written - removed);
        }

        public void rewind()
        {
            written = 0;
        }

        /**
         * The next command to write, unless its payload is still being uploaded.
         */
        public Optional<Frame> next()
        {
            if (written >= log.size()) {
                return Optional.empty();
            }
            Outbound outbound = log.get(written);
            if (outbound.uploaded != null && !(outbound.uploaded.isDone() && !outbound.uploaded.isCancelled() && uploadSucceeded(outbound.uploaded))) {
                return Optional.empty();
            }
            written++;
            return Optional.of(outbound.frame);
        }

        private static boolean uploadSucceeded(SettableFuture<Void> uploaded)
        {
            try {
                uploaded.get();
                return true;
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
            catch (ExecutionException e) {
                return false;
            }
        }
    }

    private record Outbound(long sequence, Frame frame, SettableFuture<Void> uploaded) {}

    private record PayloadFetch(ExternalPayload payload, SettableFuture<Optional<byte[]>> bytes) {}

    private final class Stream
    {
        private final long generation;
        private final long startNanos = System.nanoTime();
        private final AsyncRequestContent content = new AsyncRequestContent(CONTROL_STREAM_TYPE);
        private final ControlFrames.Decoder decoder = new ControlFrames.Decoder();
        private volatile long lastReceivedNanos = System.nanoTime();
        // guarded by the channel
        private long lastHeartbeatNanos = startNanos - heartbeatNanos;
        private boolean welcomed;
        private long welcomedNanos;
        private boolean done;
        private volatile org.eclipse.jetty.client.Request request;
        private volatile int status;
        private volatile Optional<String> reportedInstance = Optional.empty();
        // the delivery of the last frame, set only by the reader of the response
        private ListenableFuture<Void> delivered = immediateVoidFuture();
        // the payloads that wait for room in the budget, in stream order
        @GuardedBy("this")
        private final ArrayDeque<PayloadFetch> waitingFetches = new ArrayDeque<>();
        // the sizes of the payloads from the start of their fetch until they were handed on
        @GuardedBy("this")
        private long heldBytes;
        @GuardedBy("this")
        private boolean fetchesStopped;

        private Stream(long generation)
        {
            this.generation = generation;
        }

        public void open(Optional<String> expectedInstance)
        {
            try {
                send(expectedInstance);
            }
            catch (RuntimeException e) {
                synchronized (HttpWorkerChannel.this) {
                    done = true;
                }
                onStreamEnd(this, 0, Optional.empty(), e);
            }
        }

        private void send(Optional<String> expectedInstance)
        {
            Map<String, String> headers = ImmutableMap.<String, String>builder()
                    .putAll(authenticationHeaders.get())
                    .put(VERSION_HEADER, String.valueOf(ControlFrames.PROTOCOL_VERSION))
                    .put(COORDINATOR_ID_HEADER, coordinatorId)
                    .put(COORDINATOR_INSTANCE_HEADER, coordinatorInstanceId)
                    .put(GENERATION_HEADER, String.valueOf(generation))
                    // a node that moved must not reach the node that now has its old address
                    .put(WORKER_NODE_HEADER, nodeId)
                    // a compressor would hold frames back until it fills a block
                    .put("Accept-Encoding", "identity")
                    .buildOrThrow();
            org.eclipse.jetty.client.Request request = streamClient.newRequest(controlUri)
                    .method(HttpMethod.POST)
                    .version(HttpVersion.HTTP_2)
                    // the heartbeats find a dead stream, so the stream itself never times out
                    .timeout(0, MILLISECONDS)
                    .idleTimeout(0, MILLISECONDS)
                    .headers(fields -> {
                        headers.forEach(fields::put);
                        expectedInstance.ifPresent(instance -> fields.put(WORKER_INSTANCE_HEADER, instance));
                    })
                    .body(content)
                    .onResponseHeaders(this::onHeaders)
                    .onResponseContentAsync(this::onContent);
            this.request = request;
            request.send(this::onComplete);
            Thread.ofVirtual().name("v2-control-writer-" + nodeId).start(this::writeLoop);
        }

        private void onHeaders(Response response)
        {
            status = response.getStatus();
            reportedInstance = Optional.ofNullable(response.getHeaders().get(WORKER_INSTANCE_HEADER));
            if (status == MISDIRECTED_REQUEST) {
                // the node at the address refused the stream before it touched its own session with this coordinator
                abort(new IOException("Node at %s is not node %s".formatted(nodeUri, nodeId)));
            }
            else if (status == 404) {
                abort(new IOException("Node %s does not serve control streams".formatted(nodeId)));
            }
            else if (status != 200) {
                abort(new IOException("Node %s rejected the control stream with status %s".formatted(nodeId, status)));
            }
        }

        private void onContent(Response response, Content.Chunk chunk, Runnable demander)
        {
            try {
                if (status == 200) {
                    lastReceivedNanos = System.nanoTime();
                    for (Frame frame : decoder.decode(chunk.getByteBuffer().slice())) {
                        onFrame(this, frame);
                    }
                }
                if (chunk.isLast()) {
                    // the worker ended its half of the stream, and the request body stays open until the stream is aborted
                    abort(new EOFException("Node %s ended the control stream".formatted(nodeId)));
                    return;
                }
                demander.run();
            }
            catch (IOException | RuntimeException e) {
                abort(e);
            }
        }

        private void onComplete(Result result)
        {
            synchronized (HttpWorkerChannel.this) {
                done = true;
                HttpWorkerChannel.this.notifyAll();
            }
            Throwable cause = result.isFailed() ? result.getFailure() : null;
            onStreamEnd(this, status, reportedInstance, cause);
        }

        private void writeLoop()
        {
            try {
                while (true) {
                    Optional<List<Frame>> frames = nextFrames(this);
                    if (frames.isEmpty()) {
                        break;
                    }
                    ByteBuffer buffer = ByteBuffer.allocate(frames.get().stream().mapToInt(Frame::encodedSize).sum());
                    frames.get().forEach(frame -> frame.writeTo(buffer));
                    buffer.flip();
                    CompletableFuture<Void> written = new CompletableFuture<>();
                    content.write(buffer, Callback.from(() -> written.complete(null), written::completeExceptionally));
                    // wait until the frames are sent, so a worker that does not read stops the writer, not the coordinator
                    written.get();
                }
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                abort(e);
            }
            catch (ExecutionException | RuntimeException e) {
                abort(e);
            }
            finally {
                content.close();
            }
        }

        /**
         * Fetches a payload once the payloads the stream named before it are on their way, and it fits the
         * budget or nothing else is held.
         */
        private ListenableFuture<Optional<byte[]>> fetch(ExternalPayload payload)
        {
            PayloadFetch fetch = new PayloadFetch(payload, SettableFuture.create());
            synchronized (this) {
                // on a breaking stream the delivery fails with the lost frame ahead of it, so nothing waits for these bytes
                if (!fetchesStopped) {
                    waitingFetches.add(fetch);
                }
            }
            startFetches();
            return fetch.bytes();
        }

        /**
         * Gives back the room of a payload that was handed on.
         */
        private void release(ExternalPayload payload)
        {
            synchronized (this) {
                heldBytes -= payload.size();
            }
            startFetches();
        }

        /**
         * Drops the fetches that wait, and returns whether this call was the one to stop them.
         */
        private synchronized boolean stopFetches()
        {
            waitingFetches.clear();
            boolean stopped = !fetchesStopped;
            fetchesStopped = true;
            return stopped;
        }

        private void startFetches()
        {
            while (true) {
                PayloadFetch fetch;
                synchronized (this) {
                    fetch = waitingFetches.peek();
                    // a payload larger than the budget is fetched alone
                    if (fetch == null || (heldBytes > 0 && heldBytes + fetch.payload().size() > payloadBudgetBytes)) {
                        return;
                    }
                    waitingFetches.remove();
                    heldBytes += fetch.payload().size();
                }
                // a client that refuses the request fails the fetch, so the stream breaks
                fetch.bytes().setFuture(Futures.submitAsync(() -> fetchPayload(fetch.payload().id()), directExecutor()));
            }
        }

        public void abort(Throwable cause)
        {
            org.eclipse.jetty.client.Request request = this.request;
            if (request != null) {
                request.abort(cause);
            }
        }

        /**
         * Ends a stream that was replaced, by closing the request body.
         */
        public void finish()
        {
            synchronized (HttpWorkerChannel.this) {
                done = true;
                HttpWorkerChannel.this.notifyAll();
            }
            abort(new IOException("Control stream %s of node %s was replaced".formatted(generation, nodeId)));
        }
    }

    /**
     * Reads a payload, or returns empty if it is larger than the client accepts.
     */
    private static final class BytesResponseHandler
            implements ResponseHandler<Optional<byte[]>, RuntimeException>
    {
        @Override
        public Optional<byte[]> handleException(Request request, Exception exception)
        {
            if (exception instanceof ResponseTooLargeException) {
                return Optional.empty();
            }
            throw new TrinoException(REMOTE_TASK_ERROR, "Failed to fetch control payload", exception);
        }

        @Override
        public Optional<byte[]> handle(Request request, io.airlift.http.client.Response response)
        {
            if (response.getStatusCode() != 200) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Fetching control payload failed with status " + response.getStatusCode());
            }
            try {
                return Optional.of(response.getInputStream().readAllBytes());
            }
            catch (IOException e) {
                throw new TrinoException(REMOTE_TASK_ERROR, "Failed to read control payload", e);
            }
        }
    }
}
