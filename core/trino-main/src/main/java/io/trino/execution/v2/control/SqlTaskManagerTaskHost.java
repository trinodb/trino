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
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.opentelemetry.api.trace.Span;
import io.trino.Session;
import io.trino.execution.DynamicFiltersCollector.VersionedDynamicFilterDomains;
import io.trino.execution.ScheduledSplit;
import io.trino.execution.SplitAssignment;
import io.trino.execution.SqlTaskManager;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.TaskStatus;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.execution.v2.V2LocalExecutionPlanner;
import io.trino.execution.v2.V2LocalExecutionPlanner.Declined;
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
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.PreDestroy;

import java.util.HashSet;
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

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.addCallback;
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
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * Runs controlled tasks on the existing {@link SqlTaskManager}, through its public methods only.
 * The task manager creates a task for any lookup of an unknown task, so this host calls it only for
 * tasks it created and has not released. Tasks keep charging the node's memory pool as before.
 * <p>
 * The task manager does not report when a split finishes, so the host looks at the status of the
 * tasks that still receive splits on a short interval to grant them credit for more splits.
 */
@ThreadSafe
public final class SqlTaskManagerTaskHost
        implements ControlledTaskHost
{
    private static final Logger log = Logger.get(SqlTaskManagerTaskHost.class);
    private static final long FINAL_INFO_CHECK_MILLIS = 5;
    private static final int MAX_FINAL_INFO_CHECKS = 200;

    private final SqlTaskManager taskManager;
    private final SessionPropertyManager sessionPropertyManager;
    private final long tombstoneNanos;
    private final ExecutorService executor = newThreadPerTaskExecutor(virtualThreadsNamed("v2-control-task#v%s"));
    private final ScheduledExecutorService refresher = newSingleThreadScheduledExecutor(daemonThreadsNamed("v2-control-credit"));

    private final ConcurrentMap<TaskId, HostedTask> tasks = new ConcurrentHashMap<>();
    // ended or released tasks, with the time until which a late command for them is ignored
    private final ConcurrentMap<TaskId, Long> tombstones = new ConcurrentHashMap<>();

    @Inject
    public SqlTaskManagerTaskHost(SqlTaskManager taskManager, SessionPropertyManager sessionPropertyManager, V2ControlPlaneConfig config)
    {
        this.taskManager = requireNonNull(taskManager, "taskManager is null");
        this.sessionPropertyManager = requireNonNull(sessionPropertyManager, "sessionPropertyManager is null");
        this.tombstoneNanos = config.getTombstoneDuration().roundTo(NANOSECONDS);
        long refreshMillis = max(1, config.getCreditRefreshInterval().toMillis());
        refresher.scheduleWithFixedDelay(this::refresh, refreshMillis, refreshMillis, MILLISECONDS);
    }

    @PreDestroy
    public void stop()
    {
        refresher.shutdownNow();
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
                task.mailbox.execute(task::renewLease);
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
        HostedTask task = tasks.get(taskId);
        if (task == null || !task.isCreated()) {
            return Optional.empty();
        }
        Optional<TaskInfo> info;
        if (task.isEnded()) {
            // a finished task is read without a lookup, which would create the task again once the task manager removed it
            info = taskManager.getFinalTaskInfo(taskId);
        }
        else {
            TaskInfo current = taskManager.getTaskInfo(taskId);
            // the coordinator learns the end of a task from its status, which waits until the final info and filters are frozen
            info = current.taskStatus().state().isDone() ? Optional.empty() : Optional.of(current);
        }
        return summarize ? info.map(TaskInfo::summarize) : info;
    }

    @VisibleForTesting
    public Set<TaskId> hostedTasks()
    {
        return ImmutableSet.copyOf(tasks.keySet());
    }

    private void refresh()
    {
        try {
            long now = System.nanoTime();
            tombstones.values().removeIf(expiry -> expiry - now < 0);
            for (HostedTask task : tasks.values()) {
                if (task.needsCredit()) {
                    task.mailbox.execute(task::refreshCredit);
                }
            }
        }
        catch (Throwable t) {
            log.error(t, "Error refreshing split credit of controlled tasks");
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
    {
        private final TaskId taskId;
        private final String owner;
        private final TaskEvents events;
        // runs the commands and status changes of the task one at a time, in order
        private final Executor mailbox = newSequentialExecutor(executor);

        // the fields below are only changed on the mailbox
        private volatile long appliedSequence;
        // the task manager has a task from the moment it was asked to create one, even if that failed
        private volatile boolean registered;
        private volatile TaskStatus latestStatus;
        private volatile boolean needsCredit;
        private volatile boolean released;
        private Session session;
        private Span stageSpan;
        private OutputBuffers outputBuffers;
        private Set<PlanNodeId> partitionedSources = ImmutableSet.of();
        private final Set<PlanNodeId> completedPartitionedSources = new HashSet<>();
        private long splitWeightTarget;
        private long receivedSplitWeight;
        private long splitWeightCredit;
        private long dynamicFiltersVersion;
        // a done status that waits for the task to freeze its final info
        private TaskStatus heldDoneStatus;
        private int finalInfoChecks;
        private final Map<DynamicFilterId, Domain> dynamicFilters = new LinkedHashMap<>();

        private HostedTask(TaskId taskId, String owner, TaskEvents events)
        {
            this.taskId = requireNonNull(taskId, "taskId is null");
            this.owner = requireNonNull(owner, "owner is null");
            this.events = requireNonNull(events, "events is null");
        }

        /**
         * Whether a command was applied to the task, or failed it, so the task manager has the task and
         * a lookup cannot race the create.
         */
        public boolean isCreated()
        {
            return appliedSequence > 0;
        }

        public boolean needsCredit()
        {
            return needsCredit && !released;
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
                        sendStatus();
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
            if (!registered) {
                // nothing runs for the task, so forget it, and a later command for it meets the tombstone
                released = true;
                tasks.remove(taskId, this);
                tombstone(taskId);
                return;
            }
            // the task fails, so the coordinator sending the command again must not apply it again
            appliedSequence = max(appliedSequence, queued.sequence());
            if (!isEnded()) {
                TaskInfo info = taskManager.failTask(taskId, failure);
                status(info.taskStatus());
            }
        }

        private void create(CreateTaskCommand create)
        {
            TaskUpdateRequest request = create.request();
            PlanFragment fragment = request.fragment().orElseThrow();
            Session session = request.session().toSession(sessionPropertyManager, request.extraCredentials(), request.exchangeEncryptionKey());
            // the coordinator admitted the query because every fragment runs on V2, so a worker that disagrees fails the task rather than run it on another engine
            if (V2LocalExecutionPlanner.prepare(session, fragment) instanceof Declined(String reason)) {
                released = true;
                tasks.remove(taskId, this);
                tombstone(taskId);
                reject(create.sequence(), "Worker declined fragment %s of task %s for V2 execution: %s".formatted(fragment.getId(), taskId, reason));
                return;
            }
            this.session = session;
            this.splitWeightTarget = create.splitWeightTarget();
            this.splitWeightCredit = create.splitWeightTarget();
            this.stageSpan = request.stageSpan();
            this.outputBuffers = request.outputIds();
            this.partitionedSources = ImmutableSet.copyOf(fragment.getPartitionedSources());
            this.needsCredit = !partitionedSources.isEmpty();
            receive(request.splitAssignments());
            registered = true;
            TaskInfo info = taskManager.updateTask(
                    session,
                    taskId,
                    request.stageSpan(),
                    request.fragment(),
                    request.tableCredentials(),
                    request.splitAssignments(),
                    request.outputIds(),
                    request.dynamicFilterDomains(),
                    request.speculative(),
                    // only the status is read, so the task skips its detailed statistics
                    true);
            appliedSequence = create.sequence();
            status(info.taskStatus());
            watch(info.taskStatus().version());
        }

        private void update(UpdateTaskCommand update)
        {
            if (update.sequence() != appliedSequence + 1) {
                reject(update.sequence(), "Task %s received command %s after command %s".formatted(taskId, update.sequence(), appliedSequence));
                return;
            }
            if (isEnded()) {
                appliedSequence = update.sequence();
                sendStatus();
                return;
            }
            update.outputBuffers()
                    .filter(buffers -> buffers.getVersion() > outputBuffers.getVersion())
                    .ifPresent(buffers -> outputBuffers = buffers);
            receive(update.splitAssignments());
            TaskInfo info = taskManager.updateTask(
                    session,
                    taskId,
                    stageSpan,
                    Optional.empty(),
                    ImmutableMap.of(),
                    update.splitAssignments(),
                    outputBuffers,
                    update.dynamicFilterDomains(),
                    false,
                    true);
            appliedSequence = update.sequence();
            status(info.taskStatus());
        }

        private void end(EndTaskCommand end)
        {
            tombstone(taskId);
            if (!registered) {
                // the create failed before the task manager had the task, so there is none to end, and a lookup would create one
                released = true;
                tasks.remove(taskId, this);
                return;
            }
            appliedSequence = max(appliedSequence, end.sequence());
            if (isEnded()) {
                sendStatus();
                return;
            }
            TaskInfo info = switch (end.kind()) {
                case CANCEL -> taskManager.cancelTask(taskId);
                case ABORT -> taskManager.abortTask(taskId);
                case FAIL -> taskManager.failTask(taskId, end.failure().orElseThrow().toException());
            };
            status(info.taskStatus());
        }

        private void release()
        {
            released = true;
            tombstone(taskId);
            tasks.remove(taskId, this);
            if (registered && !isEnded()) {
                // the coordinator no longer reads the task, so nothing may keep running for it
                taskManager.abortTask(taskId);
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
            if (registered && !isEnded()) {
                taskManager.failTask(taskId, new TrinoException(ABANDONED_TASK, reason));
            }
        }

        public void replay()
        {
            if (released) {
                return;
            }
            // the filters go first, since the coordinator takes a done status as the end of the filters
            if (!dynamicFilters.isEmpty()) {
                events.taskFilters(new TaskFiltersMessage(taskId, ImmutableMap.copyOf(dynamicFilters)));
            }
            sendStatus();
        }

        public void renewLease()
        {
            if (!released && registered && !isEnded()) {
                // a lookup of a task records that its coordinator still uses it
                taskManager.getTaskStatus(taskId);
            }
        }

        public void refreshCredit()
        {
            if (released || !registered || isEnded()) {
                return;
            }
            long previousCredit = splitWeightCredit;
            TaskStatus status = taskManager.getTaskStatus(taskId);
            if (status.state().isDone()) {
                status(status);
                return;
            }
            latestStatus = status;
            updateCredit(status);
            if (splitWeightCredit != previousCredit) {
                events.taskStatus(new TaskStatusMessage(taskId, appliedSequence, splitWeightCredit, status));
            }
        }

        private void watch(long version)
        {
            ListenableFuture<TaskStatus> future = taskManager.getTaskStatus(taskId, version);
            addCallback(future, new FutureCallback<>()
            {
                @Override
                public void onSuccess(TaskStatus status)
                {
                    if (released) {
                        return;
                    }
                    status(status);
                    if (!status.state().isDone()) {
                        watch(status.version());
                    }
                }

                @Override
                public void onFailure(Throwable t)
                {
                    if (!released) {
                        log.warn(t, "Failed to watch the status of task %s", taskId);
                        reject(0, "Lost the status of task %s: %s".formatted(taskId, t.getMessage()));
                    }
                }
            }, mailbox);
        }

        private void status(TaskStatus status)
        {
            TaskStatus previous = latestStatus;
            if (previous != null && previous.version() > status.version()) {
                status = previous;
            }
            if (status.state().isDone()) {
                Optional<TaskStatus> finalStatus = finalStatus(status);
                if (finalStatus.isEmpty()) {
                    return;
                }
                status = finalStatus.get();
            }
            latestStatus = status;
            collectDynamicFilters(status);
            if (status.state().isDone()) {
                needsCredit = false;
                tombstone(taskId);
            }
            updateCredit(status);
            events.taskStatus(new TaskStatusMessage(taskId, appliedSequence, splitWeightCredit, status));
        }

        /**
         * The task publishes its done state before it freezes its final info and dynamic filters, and the
         * coordinator takes the done state as the end of both, so the done state waits until they are frozen.
         */
        private Optional<TaskStatus> finalStatus(TaskStatus doneStatus)
        {
            Optional<TaskInfo> finalInfo = taskManager.getFinalTaskInfo(taskId);
            if (finalInfo.isPresent()) {
                heldDoneStatus = null;
                TaskStatus frozen = finalInfo.get().taskStatus();
                return Optional.of(frozen.version() >= doneStatus.version() ? frozen : doneStatus);
            }
            if (finalInfoChecks >= MAX_FINAL_INFO_CHECKS) {
                // the task manager no longer has the task, so its final info and filters are lost
                log.warn("Task %s did not freeze its final info", taskId);
                heldDoneStatus = null;
                return Optional.of(doneStatus);
            }
            boolean scheduled = heldDoneStatus != null;
            heldDoneStatus = doneStatus;
            if (!scheduled) {
                finalInfoChecks++;
                refresher.schedule(() -> mailbox.execute(this::checkFinalInfo), FINAL_INFO_CHECK_MILLIS, MILLISECONDS);
            }
            return Optional.empty();
        }

        private void checkFinalInfo()
        {
            TaskStatus held = heldDoneStatus;
            heldDoneStatus = null;
            if (!released && held != null) {
                status(held);
            }
        }

        private void sendStatus()
        {
            TaskStatus status = latestStatus;
            if (status != null && !status.state().isDone() && !released) {
                // a current status, since the task manager does not version split progress
                status = taskManager.getTaskStatus(taskId);
            }
            if (status != null) {
                status(status);
            }
        }

        private void collectDynamicFilters(TaskStatus status)
        {
            if (status.dynamicFiltersVersion() <= dynamicFiltersVersion) {
                return;
            }
            VersionedDynamicFilterDomains domains = taskManager.acknowledgeAndGetNewDynamicFilterDomains(taskId, dynamicFiltersVersion);
            dynamicFiltersVersion = max(dynamicFiltersVersion, domains.getVersion());
            if (domains.getDynamicFilterDomains().isEmpty()) {
                return;
            }
            domains.getDynamicFilterDomains().forEach((id, domain) -> dynamicFilters.merge(id, domain, Domain::union));
            events.taskFilters(new TaskFiltersMessage(taskId, domains.getDynamicFilterDomains()));
        }

        /**
         * Grants credit for the weight of the splits the task finished, so the task holds about the target
         * weight queued or running. The credit only grows, so a lost or repeated grant does no harm.
         */
        private void updateCredit(TaskStatus status)
        {
            if (partitionedSources.isEmpty()) {
                return;
            }
            long outstanding = status.queuedPartitionedSplitsWeight() + status.runningPartitionedSplitsWeight();
            long completed = max(0, receivedSplitWeight - outstanding);
            splitWeightCredit = max(splitWeightCredit, completed + splitWeightTarget);
        }

        private void receive(List<SplitAssignment> assignments)
        {
            for (SplitAssignment assignment : assignments) {
                if (!partitionedSources.contains(assignment.getPlanNodeId())) {
                    continue;
                }
                for (ScheduledSplit split : assignment.getSplits()) {
                    receivedSplitWeight += split.split().getSplitWeight().getRawValue();
                }
                if (assignment.isNoMoreSplits()) {
                    completedPartitionedSources.add(assignment.getPlanNodeId());
                }
            }
            if (completedPartitionedSources.containsAll(partitionedSources)) {
                needsCredit = false;
            }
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
