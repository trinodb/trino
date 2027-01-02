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
import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.airlift.node.NodeInfo;
import io.airlift.stats.CounterStat;
import io.trino.execution.TaskId;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.v2.control.ControlFrames.CommandPayload;
import io.trino.execution.v2.control.ControlFrames.ControlProtocolException;
import io.trino.execution.v2.control.ControlFrames.Frame;
import io.trino.execution.v2.control.ControlMessages.CommandRejected;
import io.trino.execution.v2.control.ControlMessages.TaskCommand;
import io.trino.execution.v2.control.ControlMessages.TaskFiltersMessage;
import io.trino.execution.v2.control.ControlMessages.TaskStatusMessage;
import io.trino.execution.v2.control.ControlMessages.Welcome;
import io.trino.execution.v2.control.ControlledTaskHost.QueuedCommand;
import io.trino.execution.v2.control.ControlledTaskHost.TaskEvents;
import jakarta.annotation.PreDestroy;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.execution.v2.control.ControlFrames.COMMAND_REJECTED;
import static io.trino.execution.v2.control.ControlFrames.FLAG_EXTERNAL;
import static io.trino.execution.v2.control.ControlFrames.HEARTBEAT;
import static io.trino.execution.v2.control.ControlFrames.HEARTBEAT_ACK;
import static io.trino.execution.v2.control.ControlFrames.MAX_PAYLOAD_BYTES;
import static io.trino.execution.v2.control.ControlFrames.TASK_FILTERS;
import static io.trino.execution.v2.control.ControlFrames.TASK_STATUS;
import static io.trino.execution.v2.control.ControlFrames.WELCOME;
import static io.trino.execution.v2.control.ControlFrames.isCommand;
import static io.trino.execution.v2.control.ControlFrames.workerPayloadId;
import static java.lang.Math.max;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * The worker end of the control sessions, one per coordinator. A session outlives its streams: a
 * coordinator replaces a broken or old stream with a new one of a higher generation, and the
 * worker stops reading the older one before it accepts anything from the new one, so a delayed
 * stream can never apply a command after its replacement started.
 * <p>
 * The tasks of a coordinator stay leased while it sends frames. When none arrive for the lease
 * duration, on any stream, the worker aborts the tasks, since the coordinator is gone or cannot
 * reach the worker.
 * <p>
 * A command too large for a frame is uploaded on its own request and kept until the command is
 * applied or its coordinator restarts. The stored payloads are bounded by a total size, and an upload
 * beyond it is refused until applied commands free their payloads. A message of the worker too large
 * for a frame waits in its session until the coordinator fetches it, and counts separately, so the
 * messages of the worker never crowd out the commands of the coordinator.
 */
@ThreadSafe
public final class WorkerControlService
{
    private static final Logger log = Logger.get(WorkerControlService.class);
    private static final long MIN_PAYLOAD_RETENTION_NANOS = TimeUnit.MINUTES.toNanos(5);

    private final ControlledTaskHost host;
    private final ControlCodecs codecs;
    private final String nodeId;
    private final String instanceId;
    private final boolean v2ExecutionAvailable;
    private final long heartbeatMillis;
    private final long leaseNanos;
    // a stored payload that is never applied stays while a frame naming it can still arrive: until the coordinator gives up on the tasks of an unreachable worker, or the worker on the tasks of a silent coordinator
    private final long payloadRetentionNanos;
    private final long maxStoredPayloadBytes;
    private final Ticker ticker;
    private final ConcurrentMap<String, OwnerSession> owners = new ConcurrentHashMap<>();
    private final ConcurrentMap<PayloadKey, StoredPayload> payloads = new ConcurrentHashMap<>();
    private final AtomicLong storedPayloadBytes = new AtomicLong();
    private final AtomicLong sentPayloadBytes = new AtomicLong();
    private final AtomicLong sessionIds = new AtomicLong();
    private final ScheduledExecutorService reaper = newSingleThreadScheduledExecutor(daemonThreadsNamed("v2-control-lease"));

    private final CounterStat rejectedCommands = new CounterStat();
    private final CounterStat expiredLeases = new CounterStat();
    private final CounterStat refusedPayloads = new CounterStat();

    @Inject
    public WorkerControlService(ControlledTaskHost host, ControlCodecs codecs, NodeInfo nodeInfo, TaskManagerConfig taskManagerConfig, V2ControlPlaneConfig config)
    {
        this(host,
                codecs,
                nodeInfo.getNodeId(),
                nodeInfo.getInstanceId(),
                taskManagerConfig.isV2ExecutionEnabled() && taskManagerConfig.isThreadPerDriverSchedulerEnabled(),
                config,
                Ticker.systemTicker());
    }

    @VisibleForTesting
    WorkerControlService(ControlledTaskHost host, ControlCodecs codecs, String nodeId, String instanceId, boolean v2ExecutionAvailable, V2ControlPlaneConfig config, Ticker ticker)
    {
        this.host = requireNonNull(host, "host is null");
        this.codecs = requireNonNull(codecs, "codecs is null");
        this.nodeId = requireNonNull(nodeId, "nodeId is null");
        this.instanceId = requireNonNull(instanceId, "instanceId is null");
        this.v2ExecutionAvailable = v2ExecutionAvailable;
        this.heartbeatMillis = config.getHeartbeatInterval().toMillis();
        this.leaseNanos = config.getLeaseDuration().roundTo(NANOSECONDS);
        this.payloadRetentionNanos = max(MIN_PAYLOAD_RETENTION_NANOS, config.getMaxErrorDuration().roundTo(NANOSECONDS) + leaseNanos);
        this.maxStoredPayloadBytes = config.getMaxStoredPayloadSize().toBytes();
        this.ticker = requireNonNull(ticker, "ticker is null");
        reaper.scheduleWithFixedDelay(this::expireLeases, heartbeatMillis, heartbeatMillis, MILLISECONDS);
    }

    @PreDestroy
    public void stop()
    {
        reaper.shutdownNow();
        owners.values().forEach(OwnerSession::closeStream);
    }

    public String nodeId()
    {
        return nodeId;
    }

    public String instanceId()
    {
        return instanceId;
    }

    public ControlledTaskHost host()
    {
        return host;
    }

    /**
     * Opens a stream for a coordinator, and fences its older streams.
     *
     * @throws StaleStreamException if the coordinator already opened a stream of this or a higher generation
     */
    public ServedStream openStream(String coordinatorId, String coordinatorInstanceId, long generation)
            throws StaleStreamException
    {
        while (true) {
            OwnerSession owner = owner(coordinatorId, coordinatorInstanceId, false);
            ServedStream stream = new ServedStream(owner, generation);
            if (owner.attach(stream)) {
                return stream;
            }
        }
    }

    /**
     * Connects the coordinator of this process without a network, for tasks that run on the coordinator.
     */
    public LocalStream openLocalStream(String coordinatorId, String coordinatorInstanceId, long generation, LocalEvents events)
            throws StaleStreamException
    {
        while (true) {
            OwnerSession owner = owner(coordinatorId, coordinatorInstanceId, true);
            LocalStream stream = new LocalStream(owner, generation, events);
            if (owner.attach(stream)) {
                return stream;
            }
        }
    }

    /**
     * Stores a payload a coordinator instance uploaded for a command, or returns false if the stored
     * payloads would exceed their total size.
     */
    public boolean storePayload(String coordinatorId, String coordinatorInstanceId, String payloadId, byte[] payload)
    {
        if (storedPayloadBytes.addAndGet(payload.length) > maxStoredPayloadBytes) {
            storedPayloadBytes.addAndGet(-payload.length);
            refusedPayloads.update(1);
            return false;
        }
        StoredPayload previous = payloads.put(new PayloadKey(coordinatorId, coordinatorInstanceId, payloadId), new StoredPayload(payload, ticker.read() + payloadRetentionNanos));
        if (previous != null) {
            storedPayloadBytes.addAndGet(-previous.payload().length);
        }
        return true;
    }

    /**
     * Hands a coordinator a payload the worker sent in place of a frame, and drops it, since nothing
     * fetches a payload twice. A fetch that fails breaks the stream, and the worker sends its messages
     * again with new payloads on the next one. A payload too large for the coordinator ends its task
     * instead.
     */
    public Optional<byte[]> takePayload(String coordinatorId, String payloadId)
    {
        OwnerSession owner = owners.get(coordinatorId);
        if (owner == null) {
            return Optional.empty();
        }
        return owner.takePayload(payloadId);
    }

    @Managed
    public int getSessions()
    {
        return owners.size();
    }

    @Managed
    public long getStoredPayloadBytes()
    {
        return storedPayloadBytes.get();
    }

    @Managed
    public long getSentPayloadBytes()
    {
        return sentPayloadBytes.get();
    }

    @Managed
    @Nested
    public CounterStat getRejectedCommands()
    {
        return rejectedCommands;
    }

    @Managed
    @Nested
    public CounterStat getExpiredLeases()
    {
        return expiredLeases;
    }

    @Managed
    @Nested
    public CounterStat getRefusedPayloads()
    {
        return refusedPayloads;
    }

    @VisibleForTesting
    public long generation(String coordinatorId)
    {
        OwnerSession owner = owners.get(coordinatorId);
        return owner == null ? 0 : owner.generation();
    }

    private OwnerSession owner(String coordinatorId, String coordinatorInstanceId, boolean local)
    {
        requireNonNull(coordinatorId, "coordinatorId is null");
        requireNonNull(coordinatorInstanceId, "coordinatorInstanceId is null");
        while (true) {
            OwnerSession owner = owners.computeIfAbsent(coordinatorId, _ -> new OwnerSession(coordinatorId, coordinatorInstanceId, local));
            if (owner.coordinatorInstanceId.equals(coordinatorInstanceId)) {
                return owner;
            }
            // the coordinator restarted, so nothing will ever read the tasks of its previous instance
            if (owners.remove(coordinatorId, owner)) {
                owner.abandon();
                endSession(owner, "Coordinator %s restarted".formatted(coordinatorId));
                // nothing applies the commands of the previous instance, while the new one may have uploaded payloads already
                removePayloads(key -> key.coordinatorId().equals(coordinatorId) && key.coordinatorInstanceId().equals(owner.coordinatorInstanceId));
            }
        }
    }

    @VisibleForTesting
    void expireLeases()
    {
        try {
            long now = ticker.read();
            for (Map.Entry<PayloadKey, StoredPayload> entry : payloads.entrySet()) {
                if (entry.getValue().expiry() - now < 0) {
                    removePayload(entry.getKey(), entry.getValue());
                }
            }
            for (OwnerSession owner : owners.values()) {
                owner.removeExpiredPayloads(now);
                if (!owner.local && owner.expire(now)) {
                    owners.remove(owner.coordinatorId, owner);
                    expiredLeases.update(1);
                    log.warn("Control session of coordinator %s expired, aborting its tasks", owner.coordinatorId);
                    endSession(owner, "Coordinator %s did not renew the lease of its tasks within %s ms".formatted(owner.coordinatorId, NANOSECONDS.toMillis(leaseNanos)));
                }
            }
        }
        catch (Throwable t) {
            log.error(t, "Error expiring control session leases");
        }
    }

    private void endSession(OwnerSession owner, String reason)
    {
        host.abandon(owner.key, reason);
        // uploads outlive the session, since the next session of the same coordinator instance sends again the commands this one did not apply
        owner.removeSentPayloads();
    }

    private void removePayload(PayloadKey key)
    {
        StoredPayload removed = payloads.remove(key);
        if (removed != null) {
            storedPayloadBytes.addAndGet(-removed.payload().length);
        }
    }

    private void removePayload(PayloadKey key, StoredPayload payload)
    {
        if (payloads.remove(key, payload)) {
            storedPayloadBytes.addAndGet(-payload.payload().length);
        }
    }

    private void removePayloads(Predicate<PayloadKey> predicate)
    {
        for (Map.Entry<PayloadKey, StoredPayload> entry : payloads.entrySet()) {
            if (predicate.test(entry.getKey())) {
                removePayload(entry.getKey(), entry.getValue());
            }
        }
    }

    private record PayloadKey(String coordinatorId, String coordinatorInstanceId, String payloadId)
    {
        private PayloadKey
        {
            requireNonNull(coordinatorId, "coordinatorId is null");
            requireNonNull(coordinatorInstanceId, "coordinatorInstanceId is null");
            requireNonNull(payloadId, "payloadId is null");
        }
    }

    private record StoredPayload(byte[] payload, long expiry) {}

    public static class StaleStreamException
            extends Exception
    {
        public StaleStreamException(String message)
        {
            super(message);
        }
    }

    /**
     * What the coordinator of this process receives from a local stream.
     */
    public interface LocalEvents
            extends TaskEvents
    {
        void closed();
    }

    private abstract static class Stream
            implements TaskEvents
    {
        protected final OwnerSession owner;
        protected final long generation;

        protected Stream(OwnerSession owner, long generation)
        {
            this.owner = requireNonNull(owner, "owner is null");
            this.generation = generation;
        }

        protected boolean isCurrent()
        {
            return owner.isCurrent(this);
        }

        abstract void close();
    }

    @ThreadSafe
    private final class OwnerSession
            implements TaskEvents
    {
        private final String coordinatorId;
        private final String coordinatorInstanceId;
        private final String key;
        private final boolean local;
        private final AtomicLong lastSeenNanos = new AtomicLong(ticker.read());

        @GuardedBy("this")
        private long generation;
        @GuardedBy("this")
        private Stream current;
        // set before the host abandons the tasks, so no command can create a task the host would miss
        @GuardedBy("this")
        private boolean abandoned;
        // rejections are not state a replay sends again, so keep the ones no stream took off its queue
        @GuardedBy("this")
        private final List<CommandRejected> undeliveredRejections = new ArrayList<>();
        // the messages of the worker too large for a frame, until the coordinator fetches them
        private final ConcurrentMap<String, StoredPayload> sentPayloads = new ConcurrentHashMap<>();

        private OwnerSession(String coordinatorId, String coordinatorInstanceId, boolean local)
        {
            this.coordinatorId = coordinatorId;
            this.coordinatorInstanceId = coordinatorInstanceId;
            // a session that replaces an expired one of the same coordinator instance must not share its tasks
            this.key = coordinatorId + "@" + coordinatorInstanceId + "#" + sessionIds.incrementAndGet();
            this.local = local;
        }

        public synchronized long generation()
        {
            return generation;
        }

        public void touch()
        {
            lastSeenNanos.set(ticker.read());
        }

        /**
         * Makes the stream the current one, or returns false if the session was abandoned and the
         * stream must attach to a new session.
         */
        public boolean attach(Stream stream)
                throws StaleStreamException
        {
            Stream previous;
            List<CommandRejected> rejections;
            synchronized (this) {
                if (abandoned) {
                    return false;
                }
                if (stream.generation <= generation) {
                    throw new StaleStreamException("Control stream generation %s of coordinator %s is not newer than generation %s".formatted(stream.generation, coordinatorId, generation));
                }
                generation = stream.generation;
                previous = current;
                current = stream;
                // under the lock, so an expiry that checks the lease after this sees the new stream
                touch();
                rejections = ImmutableList.copyOf(undeliveredRejections);
                undeliveredRejections.clear();
            }
            if (previous != null) {
                previous.close();
            }
            rejections.forEach(stream::commandRejected);
            return true;
        }

        /**
         * Applies a command of the stream, unless a newer stream replaced it or the session was abandoned.
         * The check and the hand-off to the host happen under one lock, so a command of a replaced stream
         * can never follow the commands of its replacement, and none can follow the abandonment.
         */
        public synchronized boolean submit(Stream stream, QueuedCommand command)
        {
            if (abandoned || current != stream) {
                return false;
            }
            host.submit(key, command, this);
            return true;
        }

        public void abandon()
        {
            Stream stream;
            synchronized (this) {
                abandoned = true;
                stream = current;
                current = null;
            }
            if (stream != null) {
                stream.close();
            }
        }

        /**
         * Abandons the session if its lease ran out. The lease is checked under the lock, so a stream
         * that attached since the caller looked keeps the tasks.
         */
        public boolean expire(long now)
        {
            Stream stream;
            synchronized (this) {
                if (abandoned || now - lastSeenNanos.get() <= leaseNanos) {
                    return false;
                }
                abandoned = true;
                stream = current;
                current = null;
            }
            if (stream != null) {
                stream.close();
            }
            return true;
        }

        public synchronized boolean isCurrent(Stream stream)
        {
            return current == stream;
        }

        public void detach(Stream stream)
        {
            synchronized (this) {
                if (current != stream) {
                    return;
                }
                current = null;
            }
            stream.close();
        }

        public void closeStream()
        {
            Stream stream;
            synchronized (this) {
                stream = current;
                current = null;
            }
            if (stream != null) {
                stream.close();
            }
        }

        private synchronized Stream current()
        {
            return current;
        }

        public String keepPayload(Optional<TaskId> taskId, byte[] payload)
        {
            String payloadId = workerPayloadId(taskId);
            sentPayloads.put(payloadId, new StoredPayload(payload, ticker.read() + payloadRetentionNanos));
            sentPayloadBytes.addAndGet(payload.length);
            return payloadId;
        }

        public Optional<byte[]> takePayload(String payloadId)
        {
            StoredPayload removed = sentPayloads.remove(payloadId);
            if (removed == null) {
                return Optional.empty();
            }
            sentPayloadBytes.addAndGet(-removed.payload().length);
            return Optional.of(removed.payload());
        }

        public void removeExpiredPayloads(long now)
        {
            sentPayloads.forEach((payloadId, payload) -> {
                if (payload.expiry() - now < 0) {
                    removeSentPayload(payloadId, payload);
                }
            });
        }

        public void removeSentPayloads()
        {
            sentPayloads.forEach(this::removeSentPayload);
        }

        private void removeSentPayload(String payloadId, StoredPayload payload)
        {
            if (sentPayloads.remove(payloadId, payload)) {
                sentPayloadBytes.addAndGet(-payload.payload().length);
            }
        }

        @Override
        public void taskStatus(TaskStatusMessage status)
        {
            Stream stream = current();
            if (stream != null) {
                stream.taskStatus(status);
            }
        }

        @Override
        public void taskFilters(TaskFiltersMessage filters)
        {
            Stream stream = current();
            if (stream != null) {
                stream.taskFilters(filters);
            }
        }

        @Override
        public void taskFiltersAndStatus(List<TaskFiltersMessage> filters, TaskStatusMessage status)
        {
            // one stream takes them all, so a stream that replaces the current one in between cannot get the status without every filter
            Stream stream = current();
            if (stream != null) {
                stream.taskFiltersAndStatus(filters, status);
            }
        }

        @Override
        public void commandRejected(CommandRejected rejected)
        {
            rejectedCommands.update(1);
            deliver(rejected);
        }

        public void deliver(CommandRejected rejected)
        {
            Stream stream;
            synchronized (this) {
                stream = current;
                if (stream == null) {
                    undeliveredRejections.add(rejected);
                    return;
                }
            }
            stream.commandRejected(rejected);
        }
    }

    /**
     * A command the coordinator of this process passed without encoding it.
     */
    private record DecodedCommand(TaskCommand command)
            implements QueuedCommand
    {
        @Override
        public int type()
        {
            return ControlCodecs.frameType(command);
        }

        @Override
        public TaskId taskId()
        {
            return command.taskId();
        }

        @Override
        public long sequence()
        {
            return command.sequence();
        }

        @Override
        public TaskCommand decode()
        {
            return command;
        }

        @Override
        public void finished() {}
    }

    /**
     * A command read from a stream, whose body is decoded on the mailbox of its task.
     */
    private final class FramedCommand
            implements QueuedCommand
    {
        private final String coordinatorId;
        private final int type;
        private final CommandPayload payload;
        private final Optional<PayloadKey> external;

        private FramedCommand(String coordinatorId, String coordinatorInstanceId, Frame frame)
                throws ControlProtocolException
        {
            this.coordinatorId = coordinatorId;
            this.type = frame.type();
            this.payload = CommandPayload.decode(frame.payload());
            this.external = frame.isExternal() ? Optional.of(new PayloadKey(coordinatorId, coordinatorInstanceId, new String(payload.body(), UTF_8))) : Optional.empty();
        }

        @Override
        public int type()
        {
            return type;
        }

        @Override
        public TaskId taskId()
        {
            return payload.taskId();
        }

        @Override
        public long sequence()
        {
            return payload.sequence();
        }

        @Override
        public TaskCommand decode()
                throws IOException
        {
            byte[] body = payload.body();
            if (external.isPresent()) {
                StoredPayload stored = payloads.get(external.get());
                if (stored == null) {
                    throw new IOException("Control payload %s of coordinator %s was not uploaded".formatted(external.get().payloadId(), coordinatorId));
                }
                body = stored.payload();
            }
            TaskCommand command = codecs.decodeCommand(type, body);
            if (!command.taskId().equals(payload.taskId()) || command.sequence() != payload.sequence()) {
                throw new IOException("Command %s for task %s does not match its frame, for command %s of task %s".formatted(command.sequence(), command.taskId(), payload.sequence(), payload.taskId()));
            }
            return command;
        }

        @Override
        public void finished()
        {
            external.ifPresent(WorkerControlService.this::removePayload);
        }
    }

    /**
     * A stream of the coordinator of this process, which passes messages without encoding them.
     */
    public final class LocalStream
            extends Stream
    {
        private final LocalEvents events;
        private volatile boolean closed;

        private LocalStream(OwnerSession owner, long generation, LocalEvents events)
        {
            super(owner, generation);
            this.events = requireNonNull(events, "events is null");
        }

        public Welcome welcome()
        {
            return new Welcome(nodeId, instanceId, generation, v2ExecutionAvailable, host.inventory(owner.key));
        }

        public void submit(TaskCommand command)
        {
            if (!closed) {
                owner.submit(this, new DecodedCommand(command));
            }
        }

        public void heartbeat()
        {
            owner.touch();
            host.renewLeases(owner.key);
        }

        @Override
        public void taskStatus(TaskStatusMessage status)
        {
            if (!closed) {
                events.taskStatus(status);
            }
        }

        @Override
        public void taskFilters(TaskFiltersMessage filters)
        {
            if (!closed) {
                events.taskFilters(filters);
            }
        }

        @Override
        public void commandRejected(CommandRejected rejected)
        {
            if (!closed) {
                events.commandRejected(rejected);
            }
        }

        @Override
        void close()
        {
            if (!closed) {
                closed = true;
                events.closed();
            }
        }

        public void detach()
        {
            owner.detach(this);
        }
    }

    /**
     * A stream served on an HTTP/2 request: the request body carries the coordinator's frames, and
     * the response carries the worker's. The reader only decodes frames and queues commands on the
     * mailboxes of their tasks, so a slow task never stops the stream. The writer sends the newest
     * status of each task once, however often it changed meanwhile, and keeps everything else in order.
     */
    public final class ServedStream
            extends Stream
    {
        @GuardedBy("this")
        private final Map<TaskId, TaskStatusMessage> statuses = new LinkedHashMap<>();
        @GuardedBy("this")
        private final ArrayDeque<QueuedFrame> frames = new ArrayDeque<>();
        @GuardedBy("this")
        private long heartbeatToEcho = -1;
        @GuardedBy("this")
        private boolean closed;

        private ServedStream(OwnerSession owner, long generation)
        {
            super(owner, generation);
        }

        public String workerInstanceId()
        {
            return instanceId;
        }

        /**
         * Serves the stream until it breaks, ends or is replaced, on the calling thread.
         */
        public void serve(InputStream input, OutputStream output)
        {
            Thread reader = Thread.ofVirtual()
                    .name("v2-control-reader-" + owner.coordinatorId)
                    .start(() -> read(input));
            try {
                // the welcome goes first, so the coordinator learns which commands to send again before anything else
                write(output, frame(WELCOME, Optional.empty(), codecs.encodeWelcome(new Welcome(nodeId, instanceId, generation, v2ExecutionAvailable, host.inventory(owner.key)))));
                output.flush();
                host.replay(owner.key);
                writeLoop(output);
            }
            catch (IOException e) {
                log.debug(e, "Control stream %s of coordinator %s broke", generation, owner.coordinatorId);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            finally {
                owner.detach(this);
                close();
                reader.interrupt();
            }
        }

        private void writeLoop(OutputStream output)
                throws IOException, InterruptedException
        {
            long nextHeartbeat = System.nanoTime() + MILLISECONDS.toNanos(heartbeatMillis);
            while (true) {
                List<QueuedFrame> queued;
                List<TaskStatusMessage> drained;
                long heartbeat = -1;
                synchronized (this) {
                    long waitNanos = nextHeartbeat - System.nanoTime();
                    while (!closed && frames.isEmpty() && statuses.isEmpty() && heartbeatToEcho < 0 && waitNanos > 0) {
                        NANOSECONDS.timedWait(this, waitNanos);
                        waitNanos = nextHeartbeat - System.nanoTime();
                    }
                    if (closed) {
                        return;
                    }
                    queued = ImmutableList.copyOf(frames);
                    frames.clear();
                    drained = ImmutableList.copyOf(statuses.values());
                    statuses.clear();
                    if (heartbeatToEcho >= 0 || waitNanos <= 0) {
                        heartbeat = max(heartbeatToEcho, 0);
                        heartbeatToEcho = -1;
                        nextHeartbeat = System.nanoTime() + MILLISECONDS.toNanos(heartbeatMillis);
                    }
                }
                // encoded outside the lock, so a replay of many tasks never holds up their mailboxes or the reader
                for (QueuedFrame frame : queued) {
                    write(output, frame.frame());
                }
                for (TaskStatusMessage status : drained) {
                    write(output, frame(TASK_STATUS, Optional.of(status.taskId()), codecs.encodeTaskStatus(status)));
                }
                if (heartbeat >= 0) {
                    write(output, codecs.heartbeat(HEARTBEAT_ACK, heartbeat));
                }
                output.flush();
            }
        }

        private void read(InputStream input)
        {
            try {
                while (true) {
                    Frame frame = ControlFrames.readFrame(input);
                    if (frame == null) {
                        throw new EOFException("Coordinator closed the control stream");
                    }
                    if (!isCurrent()) {
                        // a newer stream replaced this one, and only that one may apply commands
                        return;
                    }
                    owner.touch();
                    if (frame.type() == HEARTBEAT) {
                        long sequence = decodeHeartbeat(frame);
                        host.renewLeases(owner.key);
                        synchronized (this) {
                            heartbeatToEcho = sequence;
                            notifyAll();
                        }
                        continue;
                    }
                    if (!isCommand(frame.type())) {
                        throw new ControlProtocolException("Unexpected control frame type %s from a coordinator".formatted(frame.type()));
                    }
                    // only the task and sequence are read here; a body that cannot be decoded fails its task, not the stream
                    if (!owner.submit(this, new FramedCommand(owner.coordinatorId, owner.coordinatorInstanceId, frame))) {
                        return;
                    }
                }
            }
            catch (ControlProtocolException e) {
                log.warn(e, "Control stream %s of coordinator %s broke the control protocol", generation, owner.coordinatorId);
            }
            catch (IOException | RuntimeException e) {
                if (!Thread.currentThread().isInterrupted()) {
                    log.debug(e, "Stopped reading control stream %s of coordinator %s", generation, owner.coordinatorId);
                }
            }
            finally {
                owner.detach(this);
            }
        }

        @Override
        public synchronized void taskStatus(TaskStatusMessage status)
        {
            putStatus(status);
            notifyAll();
        }

        @Override
        public void taskFiltersAndStatus(List<TaskFiltersMessage> filters, TaskStatusMessage status)
        {
            List<QueuedFrame> filterFrames = filters.stream()
                    .map(this::filtersFrame)
                    .collect(toImmutableList());
            synchronized (this) {
                // the writer drains the frames ahead of the statuses, so the filters reach the coordinator first
                if (!closed) {
                    frames.addAll(filterFrames);
                    putStatus(status);
                    notifyAll();
                    return;
                }
            }
            filterFrames.forEach(frame -> discard(frame.frame()));
        }

        @GuardedBy("this")
        private void putStatus(TaskStatusMessage status)
        {
            if (closed) {
                return;
            }
            TaskStatusMessage previous = statuses.get(status.taskId());
            if (previous == null || previous.status().version() <= status.status().version()) {
                statuses.put(status.taskId(), status);
            }
        }

        private long decodeHeartbeat(Frame frame)
                throws ControlProtocolException
        {
            try {
                return codecs.decodeHeartbeat(frame.payload()).sequence();
            }
            catch (IllegalArgumentException e) {
                throw new ControlProtocolException("Invalid heartbeat: " + e.getMessage());
            }
        }

        @Override
        public void taskFilters(TaskFiltersMessage filters)
        {
            enqueue(filtersFrame(filters));
        }

        private QueuedFrame filtersFrame(TaskFiltersMessage filters)
        {
            return new QueuedFrame(frame(TASK_FILTERS, Optional.of(filters.taskId()), codecs.encodeTaskFilters(filters)), Optional.empty());
        }

        @Override
        public void commandRejected(CommandRejected rejected)
        {
            if (!enqueue(new QueuedFrame(frame(COMMAND_REJECTED, Optional.of(rejected.taskId()), codecs.encodeCommandRejected(rejected)), Optional.of(rejected)))) {
                // the stream closed meanwhile, and the next one carries the rejection
                owner.deliver(rejected);
            }
        }

        private boolean enqueue(QueuedFrame frame)
        {
            synchronized (this) {
                if (!closed) {
                    frames.add(frame);
                    notifyAll();
                    return true;
                }
            }
            discard(frame.frame());
            return false;
        }

        /**
         * A payload too large for a frame waits for the coordinator to fetch it on its own request.
         */
        private Frame frame(int type, Optional<TaskId> taskId, byte[] payload)
        {
            if (payload.length <= MAX_PAYLOAD_BYTES) {
                return new Frame(type, 0, payload);
            }
            return new Frame(type, FLAG_EXTERNAL, owner.keepPayload(taskId, payload).getBytes(UTF_8));
        }

        /**
         * Drops the payload of a frame the stream never sent, which the coordinator therefore never fetches.
         */
        private void discard(Frame frame)
        {
            if (frame.isExternal()) {
                owner.takePayload(new String(frame.payload(), UTF_8));
            }
        }

        private static void write(OutputStream output, Frame frame)
                throws IOException
        {
            output.write(frame.encode().array());
        }

        /**
         * Closes the stream, and hands the rejections it did not send to the session, for the stream
         * that replaces this one.
         */
        @Override
        void close()
        {
            List<QueuedFrame> unsent;
            synchronized (this) {
                closed = true;
                notifyAll();
                unsent = ImmutableList.copyOf(frames);
                frames.clear();
            }
            unsent.forEach(frame -> discard(frame.frame()));
            unsent.stream()
                    .flatMap(frame -> frame.rejection().stream())
                    .forEach(owner::deliver);
        }
    }

    private record QueuedFrame(Frame frame, Optional<CommandRejected> rejection) {}
}
