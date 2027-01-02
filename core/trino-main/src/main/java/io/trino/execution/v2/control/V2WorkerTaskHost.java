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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.trino.Session;
import io.trino.execution.DynamicFiltersCollector.VersionedDynamicFilterDomains;
import io.trino.execution.SqlTaskManager;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.TaskInitialization;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStatus;
import io.trino.execution.V2WorkerTask;
import io.trino.execution.v2.V2LocalExecutionPlanner.Declined;
import io.trino.execution.v2.V2LocalExecutionPlanner.Prepared;
import io.trino.execution.v2.control.ControlMessages.CommandRejected;
import io.trino.execution.v2.control.ControlMessages.CreateTaskCommand;
import io.trino.execution.v2.control.ControlMessages.EndTaskCommand;
import io.trino.execution.v2.control.ControlMessages.ReleaseTaskCommand;
import io.trino.execution.v2.control.ControlMessages.TaskFiltersMessage;
import io.trino.execution.v2.control.ControlMessages.TaskInventory;
import io.trino.execution.v2.control.ControlMessages.TaskStatusMessage;
import io.trino.execution.v2.control.ControlMessages.UpdateTaskCommand;
import io.trino.metadata.SessionPropertyManager;
import io.trino.server.TaskUpdateRequest;
import io.trino.spi.TrinoException;
import io.trino.spi.predicate.Domain;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.DynamicFilterId;
import jakarta.annotation.PreDestroy;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.MoreExecutors.newSequentialExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.concurrent.Threads.virtualThreadsNamed;
import static io.trino.execution.TaskState.PLANNED;
import static io.trino.execution.v2.control.ControlFrames.CREATE_TASK;
import static io.trino.execution.v2.control.ControlFrames.END_TASK;
import static io.trino.execution.v2.control.ControlFrames.UPDATE_TASK;
import static io.trino.spi.StandardErrorCode.ABANDONED_TASK;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.Executors.newThreadPerTaskExecutor;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Runs controlled tasks as {@link V2WorkerTask}s. A task reports each change of its status and each
 * finished split, so the host sends the coordinator a status and new split credit as they happen.
 * A task publishes its end only with its final info and dynamic filters, so a done status is sent
 * as soon as it is seen. Tasks charge the node's memory pool through the query context they share
 * with the V1 tasks of their query.
 */
@ThreadSafe
public final class V2WorkerTaskHost
        implements ControlledTaskHost
{
    private static final Logger log = Logger.get(V2WorkerTaskHost.class);

    private final SqlTaskManager taskManager;
    private final SessionPropertyManager sessionPropertyManager;
    private final long tombstoneNanos;
    private final ExecutorService executor = newThreadPerTaskExecutor(virtualThreadsNamed("v2-control-task#v%s"));
    private final ScheduledExecutorService tombstoneCleaner = newSingleThreadScheduledExecutor(daemonThreadsNamed("v2-control-tombstones"));

    private final ConcurrentMap<TaskId, HostedTask> tasks = new ConcurrentHashMap<>();
    // ended or released tasks, with the time until which a late command for them is ignored
    private final ConcurrentMap<TaskId, Long> tombstones = new ConcurrentHashMap<>();

    @Inject
    public V2WorkerTaskHost(SqlTaskManager taskManager, SessionPropertyManager sessionPropertyManager, V2ControlPlaneConfig config)
    {
        this.taskManager = requireNonNull(taskManager, "taskManager is null");
        this.sessionPropertyManager = requireNonNull(sessionPropertyManager, "sessionPropertyManager is null");
        this.tombstoneNanos = config.getTombstoneDuration().roundTo(NANOSECONDS);
        tombstoneCleaner.scheduleWithFixedDelay(this::removeExpiredTombstones, 1, 1, SECONDS);
    }

    @PreDestroy
    public void stop()
    {
        tombstoneCleaner.shutdownNow();
        executor.shutdownNow();
    }

    @Override
    public void submit(String owner, QueuedCommand command, TaskEvents events)
    {
        requireNonNull(owner, "owner is null");
        requireNonNull(command, "command is null");
        requireNonNull(events, "events is null");
        TaskId taskId = command.taskId();
        HostedTask task = tasks.get(taskId);
        if (task == null) {
            boolean tombstoned = isTombstoned(taskId);
            switch (command.type()) {
                case CREATE_TASK -> {
                    if (tombstoned) {
                        reject(command, events, "Task %s already ended".formatted(taskId));
                        return;
                    }
                    HostedTask created = new HostedTask(taskId, owner, events);
                    task = tasks.putIfAbsent(taskId, created);
                    if (task == null) {
                        task = created;
                    }
                }
                case END_TASK -> {
                    // a fence for a task that does not exist yet, so a create that arrives later cannot start it
                    tombstone(taskId);
                    command.finished();
                    return;
                }
                case UPDATE_TASK -> {
                    // a late command for an ended task meets its tombstone, and a command before the create is a protocol error
                    if (tombstoned) {
                        command.finished();
                    }
                    else {
                        reject(command, events, "Task %s does not exist".formatted(taskId));
                    }
                    return;
                }
                default -> {
                    // a release of a task this host no longer has
                    command.finished();
                    return;
                }
            }
        }
        if (!task.owner.equals(owner)) {
            reject(command, events, "Task %s belongs to another coordinator".formatted(taskId));
            return;
        }
        HostedTask hostedTask = task;
        hostedTask.mailbox.execute(() -> hostedTask.apply(command));
    }

    private void reject(QueuedCommand command, TaskEvents events, String reason)
    {
        command.finished();
        executor.execute(() -> events.commandRejected(new CommandRejected(command.taskId(), command.sequence(), reason)));
    }

    @Override
    public List<TaskInventory> inventory(String owner)
    {
        return tasks.values().stream()
                .filter(task -> task.owner.equals(owner))
                .map(HostedTask::inventory)
                .collect(toImmutableList());
    }

    @Override
    public void replay(String owner)
    {
        for (HostedTask task : tasks.values()) {
            if (task.owner.equals(owner)) {
                task.mailbox.execute(task::replay);
            }
        }
    }

    @Override
    public void renewLeases(String owner)
    {
        for (HostedTask task : tasks.values()) {
            if (task.owner.equals(owner)) {
                task.renewLease();
            }
        }
    }

    @Override
    public void abandon(String owner, String reason)
    {
        for (HostedTask task : tasks.values()) {
            if (task.owner.equals(owner)) {
                task.mailbox.execute(() -> task.abandon(reason));
            }
        }
    }

    @Override
    public Optional<TaskInfo> taskInfo(TaskId taskId, boolean summarize)
    {
        HostedTask hosted = tasks.get(taskId);
        V2WorkerTask task = hosted == null ? null : hosted.task;
        if (task == null) {
            return Optional.empty();
        }
        // The coordinator learns the end of a task only from its done status, which goes out with the final
        // dynamic filters, so done info is served only once that status is on its way
        boolean ended = hosted.isEnded();
        TaskInfo info = task.getTaskInfo(summarize);
        if (!ended && info.taskStatus().state().isDone()) {
            return Optional.empty();
        }
        return Optional.of(info);
    }

    @VisibleForTesting
    public Set<TaskId> hostedTasks()
    {
        return ImmutableSet.copyOf(tasks.keySet());
    }

    private void removeExpiredTombstones()
    {
        try {
            long now = System.nanoTime();
            tombstones.values().removeIf(expiry -> expiry - now < 0);
        }
        catch (Throwable t) {
            log.error(t, "Error removing expired tombstones of controlled tasks");
        }
    }

    private boolean isTombstoned(TaskId taskId)
    {
        Long expiry = tombstones.get(taskId);
        return expiry != null && expiry - System.nanoTime() > 0;
    }

    private void tombstone(TaskId taskId)
    {
        tombstones.put(taskId, System.nanoTime() + tombstoneNanos);
    }

    private final class HostedTask
            implements V2WorkerTask.Listener
    {
        private final TaskId taskId;
        private final String owner;
        private final TaskEvents events;
        // runs the commands and status changes of the task one at a time, in order
        private final Executor mailbox = newSequentialExecutor(executor);
        // the weight of the partitioned splits the task finished
        private final AtomicLong completedSplitWeight = new AtomicLong();
        // a status push waits on the mailbox, so a burst of changes sends one status
        private final AtomicBoolean pushQueued = new AtomicBoolean();

        // set once on the mailbox, by the create command; the task manager has a task for the id exactly when this is set
        private volatile V2WorkerTask task;
        // the fields below are only changed on the mailbox
        private volatile long appliedSequence;
        private volatile TaskStatus latestStatus;
        private volatile boolean released;
        private long splitWeightTarget;
        private long splitWeightCredit;
        private TaskState sentState;
        private long sentVersion = -1;
        private long sentCredit = -1;
        private long sentSequence = -1;
        private long dynamicFiltersVersion;
        private final Map<DynamicFilterId, Domain> dynamicFilters = new LinkedHashMap<>();

        private HostedTask(TaskId taskId, String owner, TaskEvents events)
        {
            this.taskId = requireNonNull(taskId, "taskId is null");
            this.owner = requireNonNull(owner, "owner is null");
            this.events = requireNonNull(events, "events is null");
        }

        @Override
        public void statusChanged()
        {
            queuePush();
        }

        @Override
        public void partitionedSplitFinished(long splitWeight)
        {
            completedSplitWeight.addAndGet(splitWeight);
            queuePush();
        }

        private void queuePush()
        {
            if (!released && pushQueued.compareAndSet(false, true)) {
                mailbox.execute(() -> {
                    pushQueued.set(false);
                    push(false);
                });
            }
        }

        public TaskInventory inventory()
        {
            TaskStatus status = latestStatus;
            return new TaskInventory(taskId, appliedSequence, status == null ? PLANNED : status.state());
        }

        public void apply(QueuedCommand queued)
        {
            try {
                if (released) {
                    return;
                }
                try {
                    if ((queued.type() == CREATE_TASK || queued.type() == UPDATE_TASK) && queued.sequence() <= appliedSequence) {
                        // the coordinator sent it again after a reconnect, and the body may be gone
                        push(true);
                        return;
                    }
                    switch (queued.decode()) {
                        case CreateTaskCommand create -> create(create);
                        case UpdateTaskCommand update -> update(update);
                        case EndTaskCommand end -> end(end);
                        case ReleaseTaskCommand _ -> release();
                    }
                }
                catch (Throwable t) {
                    fail(queued, t);
                }
            }
            finally {
                queued.finished();
            }
        }

        private void fail(QueuedCommand queued, Throwable failure)
        {
            log.warn(failure, "Failed to apply command %s to task %s", queued.sequence(), taskId);
            reject(queued.sequence(), "Failed to apply command to task %s: %s".formatted(taskId, failure.getMessage()));
            V2WorkerTask current = task;
            if (current == null) {
                // nothing runs for the task, so forget it, and a later command for it meets the tombstone
                released = true;
                tasks.remove(taskId, this);
                tombstone(taskId);
                return;
            }
            // the task fails, so the coordinator sending the command again must not apply it again
            appliedSequence = max(appliedSequence, queued.sequence());
            if (!isEnded()) {
                current.fail(failure);
                push(true);
            }
        }

        private void create(CreateTaskCommand create)
        {
            TaskUpdateRequest request = create.request();
            TaskInitialization initialization = request.initialState().orElseThrow().toTaskInitialization(sessionPropertyManager);
            PlanFragment fragment = initialization.fragment();
            Session session = initialization.session();
            // the coordinator admitted the query because every fragment runs on V2, so a worker that disagrees fails the task rather than run it on another engine
            Prepared prepared;
            switch (taskManager.prepareV2Task(session, fragment)) {
                case Prepared value -> prepared = value;
                case Declined(String reason) -> {
                    released = true;
                    tasks.remove(taskId, this);
                    tombstone(taskId);
                    reject(create.sequence(), "Worker declined fragment %s of task %s for V2 execution: %s".formatted(fragment.getId(), taskId, reason));
                    return;
                }
            }
            splitWeightTarget = create.splitWeightTarget();
            splitWeightCredit = create.splitWeightTarget();
            task = taskManager.createV2Task(
                    session,
                    taskId,
                    initialization.stageSpan(),
                    fragment,
                    prepared,
                    initialization.tableCredentials(),
                    request.splitAssignments(),
                    request.outputIds().orElseThrow(),
                    request.dynamicFilterDomains(),
                    this);
            appliedSequence = create.sequence();
            push(true);
        }

        private void update(UpdateTaskCommand update)
        {
            if (update.sequence() != appliedSequence + 1) {
                reject(update.sequence(), "Task %s received command %s after command %s".formatted(taskId, update.sequence(), appliedSequence));
                return;
            }
            if (!isEnded()) {
                task.update(update.splitAssignments(), update.outputBuffers(), update.dynamicFilterDomains());
            }
            appliedSequence = update.sequence();
            push(true);
        }

        private void end(EndTaskCommand end)
        {
            tombstone(taskId);
            V2WorkerTask current = task;
            if (current == null) {
                // the create failed, so there is no task to end
                released = true;
                tasks.remove(taskId, this);
                return;
            }
            appliedSequence = max(appliedSequence, end.sequence());
            if (!isEnded()) {
                switch (end.kind()) {
                    case CANCEL -> current.cancel();
                    case ABORT -> current.abort();
                    case FAIL -> current.fail(end.failure().orElseThrow().toException());
                }
            }
            push(true);
        }

        private void release()
        {
            released = true;
            tombstone(taskId);
            tasks.remove(taskId, this);
            V2WorkerTask current = task;
            if (current != null && !isEnded()) {
                // the coordinator no longer reads the task, so nothing may keep running for it
                current.abort();
            }
        }

        public void abandon(String reason)
        {
            if (released) {
                return;
            }
            released = true;
            tombstone(taskId);
            tasks.remove(taskId, this);
            V2WorkerTask current = task;
            if (current != null && !isEnded()) {
                current.fail(new TrinoException(ABANDONED_TASK, reason));
            }
        }

        public void replay()
        {
            if (released) {
                return;
            }
            push(true, true);
        }

        public void renewLease()
        {
            V2WorkerTask current = task;
            if (!released && current != null) {
                current.recordHeartbeat();
            }
        }

        /**
         * Sends the current status of the task, with the credit for the splits it finished. A status the
         * coordinator already has is sent again only when forced, after a command or a lost event.
         */
        private void push(boolean force)
        {
            push(force, false);
        }

        private void push(boolean force, boolean resendFilters)
        {
            V2WorkerTask current = task;
            if (released || current == null) {
                return;
            }
            TaskStatus status = current.getTaskStatus();
            TaskStatus previous = latestStatus;
            if (previous != null && (previous.version() > status.version() || previous.state().isDone())) {
                status = previous;
            }
            Map<DynamicFilterId, Domain> newFilters = collectDynamicFilters(current, status);
            // the credit only grows, so a lost or repeated grant does no harm
            splitWeightCredit = max(splitWeightCredit, completedSplitWeight.get() + splitWeightTarget);
            boolean unchanged = status.state() == sentState && status.version() == sentVersion && splitWeightCredit == sentCredit && appliedSequence == sentSequence;
            boolean sendStatus = force || !unchanged;
            // The filters go before a done status, since the coordinator stops reading a task once it learns its end.
            // A done status, or a replay on a new stream, carries all filters again, because the stream that took
            // the earlier ones may have dropped them; the coordinator merges a repeated filter harmlessly.
            Map<DynamicFilterId, Domain> filtersToSend = newFilters;
            if (resendFilters || (sendStatus && status.state().isDone())) {
                filtersToSend = dynamicFilters;
            }
            // each filter has its own message, since the coordinator limits the size of a message, and only the size of a single filter is bounded
            List<TaskFiltersMessage> filters = filtersToSend.entrySet().stream()
                    .map(filter -> new TaskFiltersMessage(taskId, ImmutableMap.of(filter.getKey(), filter.getValue())))
                    .collect(toImmutableList());
            // the task counts as ended, and serves its done info, before its done status goes out, since the
            // coordinator asks for the final info as soon as it sees that status
            latestStatus = status;
            if (status.state().isDone()) {
                tombstone(taskId);
            }
            if (!sendStatus) {
                filters.forEach(events::taskFilters);
                return;
            }
            sentState = status.state();
            sentVersion = status.version();
            sentCredit = splitWeightCredit;
            sentSequence = appliedSequence;
            TaskStatusMessage message = new TaskStatusMessage(taskId, appliedSequence, splitWeightCredit, status);
            if (filters.isEmpty()) {
                events.taskStatus(message);
            }
            else {
                events.taskFiltersAndStatus(filters, message);
            }
        }

        private Map<DynamicFilterId, Domain> collectDynamicFilters(V2WorkerTask current, TaskStatus status)
        {
            if (status.dynamicFiltersVersion() <= dynamicFiltersVersion) {
                return ImmutableMap.of();
            }
            VersionedDynamicFilterDomains domains = current.acknowledgeAndGetNewDynamicFilterDomains(dynamicFiltersVersion);
            dynamicFiltersVersion = max(dynamicFiltersVersion, domains.getVersion());
            domains.getDynamicFilterDomains().forEach((id, domain) -> dynamicFilters.merge(id, domain, Domain::union));
            return domains.getDynamicFilterDomains();
        }

        public boolean isEnded()
        {
            TaskStatus status = latestStatus;
            return status != null && status.state().isDone();
        }

        private void reject(long sequence, String reason)
        {
            events.commandRejected(new CommandRejected(taskId, sequence, reason));
        }
    }
}
