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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.trino.Session;
import io.trino.exchange.DirectExchangeInput;
import io.trino.execution.BasicStageInfo;
import io.trino.execution.BasicStageStats;
import io.trino.execution.BasicStagesInfo;
import io.trino.execution.ExecutionFailureInfo;
import io.trino.execution.LocationFactory;
import io.trino.execution.QueryState;
import io.trino.execution.QueryStateMachine;
import io.trino.execution.ScheduledSplit;
import io.trino.execution.SplitAssignment;
import io.trino.execution.StageId;
import io.trino.execution.StageInfo;
import io.trino.execution.StageStateMachine;
import io.trino.execution.StagesInfo;
import io.trino.execution.TableInfo;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStatus;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.scheduler.QueryScheduler;
import io.trino.execution.scheduler.SplitSchedulerStats;
import io.trino.execution.scheduler.StageExecution;
import io.trino.execution.v2.control.ControlMessages.CommandRejected;
import io.trino.execution.v2.control.ControlMessages.CreateTaskCommand;
import io.trino.execution.v2.control.ControlMessages.EndKind;
import io.trino.execution.v2.control.ControlMessages.EndTaskCommand;
import io.trino.execution.v2.control.ControlMessages.ReleaseTaskCommand;
import io.trino.execution.v2.control.ControlMessages.TaskFiltersMessage;
import io.trino.execution.v2.control.ControlMessages.TaskStatusMessage;
import io.trino.execution.v2.control.ControlMessages.UpdateTaskCommand;
import io.trino.execution.v2.control.V2Admission.QueryPlan;
import io.trino.execution.v2.control.V2Admission.StagePlan;
import io.trino.execution.v2.control.WorkerChannel.TaskListener;
import io.trino.metadata.Metadata;
import io.trino.metadata.Split;
import io.trino.node.InternalNode;
import io.trino.operator.TaskStats;
import io.trino.server.DynamicFilterService;
import io.trino.server.TaskUpdateRequest;
import io.trino.spi.HostAddress;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.predicate.Domain;
import io.trino.split.RemoteSplit;
import io.trino.split.SplitSource;
import io.trino.split.SplitSource.SplitBatch;
import io.trino.sql.planner.ConnectorTableCredentialsVisitor;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.SplitSourceFactory;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.tracing.TrinoAttributes;

import java.net.URI;
import java.net.UnknownHostException;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.http.client.HttpUriBuilder.uriBuilderFrom;
import static io.trino.execution.BasicStageStats.aggregateBasicStageStats;
import static io.trino.execution.TaskInfo.createInitialTask;
import static io.trino.execution.TaskStatus.failWith;
import static io.trino.operator.ExchangeOperator.REMOTE_CATALOG_HANDLE;
import static io.trino.server.DynamicFilterService.getOutboundDynamicFilters;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.NO_NODES_AVAILABLE;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_FAILED;
import static io.trino.util.Failures.toFailure;
import static java.lang.Math.max;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * Schedules a query admitted by {@link V2Admission} through the V2 control plane. One actor, a
 * virtual thread that drains a mailbox, owns the stages, the tasks, the split credit and the
 * lifecycle of the query, so no state needs a lock. It never waits: split sources are drained by
 * a fetcher thread for each source, which the actor grants demand, and the channels and the task
 * info fetches report back through the mailbox. Readers get immutable snapshots of the task infos
 * of each stage.
 * <p>
 * All tasks are created at start with their final output buffers. A consumer learns about a
 * producer task only after the worker confirmed it created the task, so nothing reads the results
 * of a task that does not exist.
 */
public final class V2QueryScheduler
        implements QueryScheduler
{
    private static final Logger log = Logger.get(V2QueryScheduler.class);
    private static final long FINAL_INFO_RETRY_NANOS = MILLISECONDS.toNanos(100);
    private static final int FINAL_INFO_ATTEMPTS = 20;
    private static final int MAX_EVENTS_PER_FLUSH = 1024;

    private final QueryStateMachine queryStateMachine;
    private final Session session;
    private final QueryPlan plan;
    private final WorkerChannels channels;
    private final SplitSourceFactory splitSourceFactory;
    private final DynamicFilterService dynamicFilterService;
    private final Metadata metadata;
    private final ScheduledExecutorService timer;
    private final boolean summarizeTaskInfo;
    private final int splitBatchSize;
    private final long splitWeightTarget;
    private final long taskInfoUpdateNanos;
    private final long finalInfoTimeoutNanos;
    private final Span schedulerSpan;

    private final Map<StageId, Stage> stages;
    private final Map<TaskId, Task> tasks = new HashMap<>();
    private final LinkedBlockingQueue<Runnable> mailbox = new LinkedBlockingQueue<>();

    private volatile boolean terminated;
    private boolean started;
    private boolean queryDone;
    private long queryDoneNanos;
    private boolean rootInputsComplete;
    private boolean finishing;
    private ScheduledFuture<?> ticker;

    public V2QueryScheduler(
            QueryStateMachine queryStateMachine,
            QueryPlan plan,
            boolean summarizeTaskInfo,
            WorkerChannels channels,
            SplitSourceFactory splitSourceFactory,
            DynamicFilterService dynamicFilterService,
            Metadata metadata,
            LocationFactory locationFactory,
            Tracer tracer,
            SplitSchedulerStats schedulerStats,
            ScheduledExecutorService timer,
            int splitBatchSize,
            long splitWeightTarget,
            Duration taskInfoUpdateInterval,
            Duration finalInfoTimeout)
    {
        this.queryStateMachine = requireNonNull(queryStateMachine, "queryStateMachine is null");
        this.session = queryStateMachine.getSession();
        this.plan = requireNonNull(plan, "plan is null");
        this.summarizeTaskInfo = summarizeTaskInfo;
        this.channels = requireNonNull(channels, "channels is null");
        this.splitSourceFactory = requireNonNull(splitSourceFactory, "splitSourceFactory is null");
        this.dynamicFilterService = requireNonNull(dynamicFilterService, "dynamicFilterService is null");
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.timer = requireNonNull(timer, "timer is null");
        this.splitBatchSize = splitBatchSize;
        this.splitWeightTarget = splitWeightTarget;
        this.taskInfoUpdateNanos = taskInfoUpdateInterval.roundTo(NANOSECONDS);
        this.finalInfoTimeoutNanos = finalInfoTimeout.roundTo(NANOSECONDS);
        this.schedulerSpan = tracer.spanBuilder("scheduler")
                .setParent(Context.current().with(session.getQuerySpan()))
                .setAttribute(TrinoAttributes.QUERY_ID, queryStateMachine.getQueryId().toString())
                .startSpan();

        ImmutableMap.Builder<StageId, Stage> stages = ImmutableMap.builder();
        for (StagePlan stagePlan : plan.stages()) {
            StageStateMachine stateMachine = new StageStateMachine(
                    stagePlan.stageId(),
                    stagePlan.fragment(),
                    TableInfo.extract(session, metadata, stagePlan.fragment()),
                    queryStateMachine.getStateMachineExecutor(),
                    tracer,
                    schedulerSpan,
                    schedulerStats);
            Stage stage = new Stage(stagePlan, stateMachine);
            for (int partition = 0; partition < stagePlan.taskNodes().size(); partition++) {
                TaskId taskId = new TaskId(stagePlan.stageId(), partition, 0);
                InternalNode node = stagePlan.taskNodes().get(partition);
                TaskInfo initial = createInitialTask(taskId, locationFactory.createTaskLocation(node, taskId), node.getNodeIdentifier(), false, Optional.empty(), new TaskStats(Instant.now(), null));
                Task task = new Task(stage, partition, node, initial);
                stage.tasks.add(task);
                tasks.put(taskId, task);
            }
            stage.publish();
            stages.put(stagePlan.stageId(), stage);
        }
        this.stages = stages.buildOrThrow();
        for (Stage stage : this.stages.values()) {
            for (StageId child : stage.plan.children()) {
                this.stages.get(child).consumers.add(stage);
            }
            stage.stateMachine.addFinalStageInfoListener(_ -> queryStateMachine.updateFinalQueryInfo(() -> Optional.of(getStagesInfo())));
        }
        // the query publishes the scheduler before it starts it, so scheduling goes ahead of any stage cancel or task failure
        mailbox.add(this::schedule);
    }

    @Override
    public void start()
    {
        synchronized (this) {
            if (started) {
                return;
            }
            started = true;
        }
        if (queryStateMachine.isDone()) {
            schedulerSpan.end();
            return;
        }
        Thread.ofVirtual()
                .name("v2-query-" + queryStateMachine.getQueryId())
                .start(this::run);
    }

    @Override
    public void cancelStage(StageId stageId)
    {
        post(() -> {
            Stage stage = stages.get(stageId);
            if (stage != null) {
                cancel(stage);
            }
        });
    }

    @Override
    public void failTask(TaskId taskId, Throwable failureCause)
    {
        post(() -> {
            Task task = tasks.get(taskId);
            if (task == null || task.isDone() || task.ended || queryDone) {
                return;
            }
            // the task reports the failure it was given, but an ended task no longer fails its stage, so the stage and the query fail here
            if (task.created) {
                task.end(EndKind.FAIL, Optional.of(toFailure(failureCause)));
            }
            task.stage.state = StageExecution.State.FAILED;
            task.stage.stateMachine.transitionToFailed(failureCause);
            fail(failureCause);
        });
    }

    @Override
    public BasicStageStats getBasicStageStats()
    {
        return aggregateBasicStageStats(stages.values().stream()
                .map(stage -> stage.stateMachine.getBasicStageStats(() -> stage.taskInfos))
                .collect(toImmutableList()));
    }

    @Override
    public BasicStagesInfo getBasicStagesInfo()
    {
        return new BasicStagesInfo(
                plan.rootStageId(),
                stages.values().stream()
                        .map(stage -> {
                            BasicStageInfo stageInfo = stage.stateMachine.getBasicStageInfo(() -> stage.taskInfos);
                            return stage.plan.children().isEmpty() ? stageInfo : stageInfo.withSubStages(stage.plan.children());
                        })
                        .collect(toImmutableList()));
    }

    @Override
    public StagesInfo getStagesInfo()
    {
        return new StagesInfo(
                plan.rootStageId(),
                stages.values().stream()
                        .map(stage -> {
                            StageInfo stageInfo = stage.stateMachine.getStageInfo(() -> stage.taskInfos);
                            return stage.plan.children().isEmpty() ? stageInfo : stageInfo.withSubStages(stage.plan.children());
                        })
                        .collect(toImmutableList()));
    }

    @Override
    public long getUserMemoryReservation()
    {
        return stages.values().stream()
                .mapToLong(stage -> stage.stateMachine.getUserMemoryReservation())
                .sum();
    }

    @Override
    public long getTotalMemoryReservation()
    {
        return stages.values().stream()
                .mapToLong(stage -> stage.stateMachine.getTotalMemoryReservation())
                .sum();
    }

    @Override
    public Duration getTotalCpuTime()
    {
        long millis = stages.values().stream()
                .flatMap(stage -> stage.taskInfos.stream())
                .mapToLong(taskInfo -> taskInfo.stats().totalCpuTime().toMillis())
                .sum();
        return new Duration(millis, MILLISECONDS);
    }

    @Override
    public long getPhysicalInputDataSize()
    {
        return stages.values().stream()
                .flatMap(stage -> stage.taskInfos.stream())
                .mapToLong(taskInfo -> taskInfo.stats().physicalInputDataSize().toBytes())
                .sum();
    }

    @Override
    public long getPhysicalWrittenDataSize()
    {
        return stages.values().stream()
                .flatMap(stage -> stage.taskInfos.stream())
                .mapToLong(taskInfo -> taskInfo.stats().physicalWrittenDataSize().toBytes())
                .sum();
    }

    @Override
    public long getOutputDataSize()
    {
        return stages.get(plan.rootStageId()).taskInfos.stream()
                .mapToLong(taskInfo -> taskInfo.stats().outputDataSize().toBytes())
                .sum();
    }

    private void post(Runnable event)
    {
        if (!terminated) {
            mailbox.add(event);
        }
    }

    private void run()
    {
        List<Runnable> events = new ArrayList<>();
        while (!terminated) {
            try {
                events.add(mailbox.take());
            }
            catch (InterruptedException _) {
                Thread.currentThread().interrupt();
                return;
            }
            // the events queued behind the first share one flush, so a burst of task statuses sends one update to each task
            mailbox.drainTo(events, MAX_EVENTS_PER_FLUSH - 1);
            for (Runnable event : events) {
                if (terminated) {
                    break;
                }
                try {
                    event.run();
                }
                catch (Throwable t) {
                    log.error(t, "Error scheduling query %s", queryStateMachine.getQueryId());
                    fail(t);
                }
            }
            events.clear();
            try {
                flush();
            }
            catch (Throwable t) {
                log.error(t, "Error sending commands for query %s", queryStateMachine.getQueryId());
                fail(t);
            }
        }
    }

    private void schedule()
    {
        queryStateMachine.addStateChangeListener(state -> {
            if (state.isDone()) {
                post(() -> queryDone(state));
            }
        });
        // the ticker gives up on the tasks that never report back, so it runs even when scheduling fails part way
        long tickMillis = max(10, NANOSECONDS.toMillis(taskInfoUpdateNanos) / 4);
        ticker = timer.scheduleWithFixedDelay(() -> post(this::tick), tickMillis, tickMillis, MILLISECONDS);
        queryStateMachine.addOutputTaskFailureListener((_, failure) -> {
            // reading the results of a failed task; the status of the task reports why it failed
            if (!(failure instanceof TrinoException exception && REMOTE_TASK_FAILED.toErrorCode().equals(exception.getErrorCode()))) {
                post(() -> fail(failure));
            }
        });

        // create the producers first, so the consumers learn about them early
        for (Stage stage : ImmutableList.copyOf(stages.values()).reverse()) {
            stage.stateMachine.transitionToScheduling();
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials = extractTableCredentials(stage.plan.fragment());
            for (Task task : stage.tasks) {
                task.create(tableCredentials);
            }
            dynamicFilterService.stageCannotScheduleMoreTasks(stage.plan.stageId(), 0, stage.tasks.size());

            Set<DynamicFilterId> outboundFilters = getOutboundDynamicFilters(stage.plan.fragment());
            if (!outboundFilters.isEmpty()) {
                dynamicFilterService.registerDynamicFilterConsumer(
                        queryStateMachine.getQueryId(),
                        0,
                        outboundFilters,
                        domains -> post(() -> stage.addDynamicFilters(domains)));
            }

            if (!stage.plan.fragment().getPartitionedSources().isEmpty()) {
                Map<PlanNodeId, SplitSource> splitSources = splitSourceFactory.createSplitSources(session, stage.stateMachine.getStageSpan(), stage.plan.fragment());
                for (Map.Entry<PlanNodeId, SplitSource> entry : splitSources.entrySet()) {
                    SplitFetcher fetcher = new SplitFetcher(stage, entry.getKey(), entry.getValue());
                    stage.fetchers.put(entry.getKey(), fetcher);
                    stage.pendingSplits.put(entry.getKey(), new ArrayDeque<>());
                }
                stage.fetchers.values().forEach(SplitFetcher::start);
            }
            stage.state = StageExecution.State.SCHEDULED;
        }
        queryStateMachine.transitionToRunning();
    }

    private Map<PlanNodeId, ConnectorTableCredentials> extractTableCredentials(PlanFragment fragment)
    {
        ImmutableMap.Builder<PlanNodeId, ConnectorTableCredentials> builder = ImmutableMap.builder();
        fragment.getRoot().accept(new ConnectorTableCredentialsVisitor(session, metadata, builder), null);
        return builder.buildOrThrow();
    }

    private void tick()
    {
        long now = System.nanoTime();
        for (Task task : tasks.values()) {
            if (task.finalInfo.isPresent() || task.infoFetchInFlight) {
                continue;
            }
            if (task.isDone()) {
                if (now - task.nextFinalInfoAttemptNanos >= 0) {
                    task.fetchFinalInfo();
                }
            }
            else if (task.createAcknowledged && now - task.lastInfoFetchNanos >= taskInfoUpdateNanos) {
                task.fetchInfo();
            }
        }
        if (queryDone && now - queryDoneNanos >= finalInfoTimeoutNanos) {
            // a worker that is gone never reports the end of its tasks
            for (Task task : tasks.values()) {
                if (task.finalInfo.isEmpty()) {
                    task.giveUpFinalInfo();
                }
            }
        }
        checkTerminated();
    }

    private void fail(Throwable cause)
    {
        queryStateMachine.transitionToFailed(cause);
    }

    private void queryDone(QueryState state)
    {
        if (queryDone) {
            return;
        }
        queryDone = true;
        queryDoneNanos = System.nanoTime();
        for (Stage stage : stages.values()) {
            stage.fetchers.values().forEach(SplitFetcher::close);
            for (Task task : stage.tasks) {
                if (!task.created) {
                    // scheduling failed before the task was sent, so no worker reports its end
                    task.giveUpFinalInfo();
                }
                else if (!task.isDone() && !task.ended) {
                    task.end(state == QueryState.FINISHED ? EndKind.CANCEL : EndKind.ABORT, Optional.empty());
                }
            }
            if (state == QueryState.FINISHED) {
                stage.stateMachine.transitionToFinished();
            }
            else {
                stage.stateMachine.transitionToAborted();
            }
            if (!stage.state.isDone()) {
                stage.state = state == QueryState.FINISHED ? StageExecution.State.CANCELED : StageExecution.State.ABORTED;
            }
            stage.checkFinal();
        }
        schedulerSpan.end();
        queryStateMachine.updateQueryInfo(Optional.of(getStagesInfo()));
        checkTerminated();
    }

    private void checkTerminated()
    {
        if (!queryDone || tasks.values().stream().anyMatch(task -> task.finalInfo.isEmpty())) {
            return;
        }
        terminated = true;
        if (ticker != null) {
            ticker.cancel(false);
        }
        mailbox.clear();
    }

    private void cancel(Stage stage)
    {
        if (stage.state.isDone()) {
            return;
        }
        stage.state = StageExecution.State.CANCELED;
        if (stage.plan.stageId().equals(plan.rootStageId())) {
            // the results of the query are incomplete without the root stage
            queryStateMachine.transitionToCanceled();
        }
        stage.fetchers.values().forEach(SplitFetcher::close);
        for (Task task : stage.tasks) {
            if (task.created && !task.isDone() && !task.ended) {
                task.end(EndKind.CANCEL, Optional.empty());
            }
        }
        // a source with other consumers keeps running, and must not keep output for this stage
        for (Map.Entry<PlanNodeId, Map<StageId, Integer>> source : stage.plan.sources().entrySet()) {
            for (StageId sourceStageId : source.getValue().keySet()) {
                Stage sourceStage = stages.get(sourceStageId);
                if (sourceStage.plan.consumerCount() == 1) {
                    continue;
                }
                Set<OutputBufferId> buffers = new HashSet<>();
                for (Task task : stage.tasks) {
                    buffers.add(stage.plan.sourceBuffer(source.getKey(), sourceStageId, sourceStage.plan.consumerCount(), task.partition));
                }
                sourceStage.abandonBuffers(buffers);
            }
        }
        stageStateChanged(stage);
    }

    private void stageStateChanged(Stage stage)
    {
        if (stage.state == StageExecution.State.FAILED) {
            return;
        }
        // cancel a stage once none of its consumers needs more input
        for (StageId child : stage.plan.children()) {
            Stage childStage = stages.get(child);
            if (childStage.consumers.stream().allMatch(consumer -> consumer.state == StageExecution.State.FLUSHING || consumer.state.isDone())) {
                cancel(childStage);
            }
        }
        if (!queryDone && !finishing &&
                stages.get(plan.rootStageId()).state == StageExecution.State.FINISHED &&
                stages.values().stream().allMatch(each -> each.state == StageExecution.State.FINISHED || each.state == StageExecution.State.CANCELED)) {
            finishing = true;
            for (Stage each : stages.values()) {
                each.stateMachine.transitionToFinished();
                each.checkFinal();
            }
            queryStateMachine.transitionToFinishing();
        }
    }

    /**
     * Tells the consumers about a producer task the worker created.
     */
    private void producerCreated(Task producer, URI self)
    {
        Stage stage = producer.stage;
        stage.createdTasks++;
        boolean allCreated = stage.createdTasks == stage.tasks.size();
        if (stage.consumers.isEmpty()) {
            // the root stage, read by the coordinator
            String location = uriBuilderFrom(self).appendPath("results").appendPath("0").toString();
            queryStateMachine.updateInputsForQueryResults(ImmutableList.of(new DirectExchangeInput(producer.taskId, location, producer.workerInstanceId())), false);
            if (allCreated && !rootInputsComplete) {
                rootInputsComplete = true;
                queryStateMachine.updateInputsForQueryResults(ImmutableList.of(), true);
            }
            return;
        }
        for (Stage consumer : stage.consumers) {
            for (Map.Entry<PlanNodeId, Map<StageId, Integer>> source : consumer.plan.sources().entrySet()) {
                if (!source.getValue().containsKey(stage.plan.stageId())) {
                    continue;
                }
                PlanNodeId remoteSource = source.getKey();
                boolean noMoreSplits = source.getValue().keySet().stream().allMatch(sourceStage -> stages.get(sourceStage).createdTasks == stages.get(sourceStage).tasks.size());
                for (Task task : consumer.tasks) {
                    OutputBufferId buffer = consumer.plan.sourceBuffer(remoteSource, stage.plan.stageId(), stage.plan.consumerCount(), task.partition);
                    String location = uriBuilderFrom(self).appendPath("results").appendPath(String.valueOf(buffer.id())).toString();
                    Split split = new Split(REMOTE_CATALOG_HANDLE, new RemoteSplit(new DirectExchangeInput(producer.taskId, location, producer.workerInstanceId())));
                    task.addSplit(remoteSource, split);
                    if (noMoreSplits) {
                        task.noMoreSplits(remoteSource);
                    }
                }
            }
        }
    }

    private void flush()
    {
        for (Stage stage : stages.values()) {
            for (Task task : stage.tasks) {
                task.flush();
            }
            if (stage.changed) {
                stage.publish();
            }
        }
    }

    private final class Stage
    {
        private final StagePlan plan;
        private final StageStateMachine stateMachine;
        private final List<Task> tasks = new ArrayList<>();
        private final List<Stage> consumers = new ArrayList<>();
        private final Map<PlanNodeId, SplitFetcher> fetchers = new LinkedHashMap<>();
        private final Map<PlanNodeId, ArrayDeque<Split>> pendingSplits = new LinkedHashMap<>();
        private final Set<PlanNodeId> completeSources = new HashSet<>();
        private final Set<DynamicFilterId> sentFilters = new HashSet<>();
        private final Set<OutputBufferId> abandonedBuffers = new HashSet<>();

        private StageExecution.State state = StageExecution.State.PLANNED;
        private PipelinedOutputBuffers outputBuffers;
        private int createdTasks;
        private boolean changed;
        private boolean finalInfoSet;
        private volatile List<TaskInfo> taskInfos = ImmutableList.of();

        private Stage(StagePlan plan, StageStateMachine stateMachine)
        {
            this.plan = plan;
            this.stateMachine = stateMachine;
            this.outputBuffers = plan.outputBuffers();
        }

        private void publish()
        {
            taskInfos = tasks.stream()
                    .map(Task::taskInfo)
                    .collect(toImmutableList());
            changed = false;
        }

        private void addDynamicFilters(Map<DynamicFilterId, Domain> domains)
        {
            Map<DynamicFilterId, Domain> newDomains = new HashMap<>();
            domains.forEach((filterId, domain) -> {
                if (sentFilters.add(filterId)) {
                    newDomains.put(filterId, domain);
                }
            });
            if (newDomains.isEmpty()) {
                return;
            }
            for (Task task : tasks) {
                if (!task.isDone() && !task.ended) {
                    task.pendingFilters.putAll(newDomains);
                }
            }
        }

        private void abandonBuffers(Set<OutputBufferId> buffers)
        {
            if (!abandonedBuffers.addAll(buffers)) {
                return;
            }
            for (OutputBufferId buffer : buffers) {
                outputBuffers = outputBuffers.withAbandonedBuffer(buffer);
            }
            for (Task task : tasks) {
                if (!task.isDone() && !task.ended) {
                    task.outputBuffersChanged = true;
                }
            }
        }

        private void splitBatch(SplitFetcher fetcher, List<Split> splits, boolean lastBatch)
        {
            fetcher.inFlight = false;
            if (state.isDone()) {
                return;
            }
            pendingSplits.get(fetcher.planNodeId).addAll(splits);
            if (lastBatch) {
                fetcher.exhausted = true;
            }
            assignSplits();
        }

        /**
         * Assigns the splits of one partitioned source at a time, in the order of the fragment. A task
         * runs the splits of a source only after the sources before it have no more splits, so splits
         * of a later source would hold credit that the earlier source needs.
         */
        private void assignSplits()
        {
            // a canceled stage ended its tasks, so no task is left to take a split
            if (state.isDone()) {
                return;
            }
            for (PlanNodeId planNodeId : plan.fragment().getPartitionedSources()) {
                if (completeSources.contains(planNodeId)) {
                    continue;
                }
                ArrayDeque<Split> pending = pendingSplits.get(planNodeId);
                Iterator<Split> iterator = pending.iterator();
                while (iterator.hasNext()) {
                    Split split = iterator.next();
                    Optional<Task> target = selectTask(split);
                    if (target.isEmpty()) {
                        if (split.isRemotelyAccessible()) {
                            // no task has credit, so neither does any later split
                            break;
                        }
                        continue;
                    }
                    iterator.remove();
                    target.get().addSplit(planNodeId, split);
                    target.get().sentWeight += split.getSplitWeight().getRawValue();
                }

                SplitFetcher fetcher = fetchers.get(planNodeId);
                if (fetcher.exhausted && pending.isEmpty()) {
                    completeSources.add(planNodeId);
                    tasks.forEach(task -> task.noMoreSplits(planNodeId));
                    continue;
                }
                // splits pinned to busy nodes must not keep the splits of idle nodes from being fetched
                boolean idleTask = tasks.stream().anyMatch(task -> !task.isDone() && !task.ended && task.credit > task.sentWeight);
                if (!fetcher.exhausted && !fetcher.inFlight && (pending.size() < tasks.size() * 2L || (idleTask && pending.size() < (long) tasks.size() * splitBatchSize))) {
                    fetcher.inFlight = true;
                    fetcher.demand.release();
                }
                return;
            }
        }

        private Optional<Task> selectTask(Split split)
        {
            Task best = null;
            long bestCredit = 0;
            boolean candidate = false;
            for (Task task : tasks) {
                if (task.isDone() || task.ended) {
                    continue;
                }
                if (!split.isRemotelyAccessible() && !hostsTask(split.getAddresses(), task.node)) {
                    continue;
                }
                candidate = true;
                long available = task.credit - task.sentWeight;
                if (available > bestCredit) {
                    best = task;
                    bestCredit = available;
                }
            }
            if (!candidate) {
                throw new TrinoException(NO_NODES_AVAILABLE, "No task runs on the nodes of split %s".formatted(split));
            }
            return Optional.ofNullable(best);
        }

        private void taskStateChanged()
        {
            if (state.isDone()) {
                return;
            }
            StageExecution.State previous = state;
            if (tasks.stream().allMatch(task -> task.state() == TaskState.FINISHED)) {
                state = StageExecution.State.FINISHED;
            }
            else if (tasks.stream().anyMatch(task -> task.state() == TaskState.FLUSHING) &&
                    tasks.stream().allMatch(task -> task.state() == TaskState.FLUSHING || task.state() == TaskState.FINISHED)) {
                state = StageExecution.State.FLUSHING;
            }
            else if (tasks.stream().anyMatch(task -> task.state() == TaskState.RUNNING)) {
                state = StageExecution.State.RUNNING;
                stateMachine.transitionToRunning();
            }
            if (state != previous) {
                if (state == StageExecution.State.FINISHED) {
                    stateMachine.transitionToFinished();
                    fetchers.values().forEach(SplitFetcher::close);
                }
                else if (state == StageExecution.State.FLUSHING) {
                    stateMachine.transitionToRunning();
                }
                stageStateChanged(this);
            }
            checkFinal();
        }

        private void checkFinal()
        {
            if (finalInfoSet || !stateMachine.getState().isDone() || tasks.stream().anyMatch(task -> task.finalInfo.isEmpty())) {
                return;
            }
            finalInfoSet = true;
            publish();
            stateMachine.setAllTasksFinal(taskInfos);
        }
    }

    private static boolean hostsTask(List<HostAddress> addresses, InternalNode node)
    {
        for (HostAddress address : addresses) {
            if (address.equals(node.getHostAndPort())) {
                return true;
            }
            // a split with a host without a port runs on any node of that host, as with the default scheduler
            if (!address.hasPort() && (address.getHostText().equals(node.getHost()) || resolvesTo(address, node))) {
                return true;
            }
        }
        return false;
    }

    private static boolean resolvesTo(HostAddress address, InternalNode node)
    {
        try {
            return address.toInetAddress().equals(node.getInternalAddress());
        }
        catch (UnknownHostException e) {
            return false;
        }
    }

    private final class Task
            implements TaskListener
    {
        private final Stage stage;
        private final TaskId taskId;
        private final int partition;
        private final InternalNode node;
        private final WorkerChannel channel;

        private final Map<PlanNodeId, List<ScheduledSplit>> pendingSplits = new LinkedHashMap<>();
        private final Set<PlanNodeId> pendingNoMoreSplits = new HashSet<>();
        private final Set<PlanNodeId> noMoreSplitsSent = new HashSet<>();
        private final Map<DynamicFilterId, Domain> pendingFilters = new HashMap<>();
        private final Set<PlanNodeId> abandonedSources = new HashSet<>();

        private long nextSequence = 1;
        private long nextSplitId;
        private long sentWeight;
        private long credit;
        private boolean created;
        private boolean createAcknowledged;
        private boolean ended;
        private boolean outputBuffersChanged;
        private TaskStatus status;
        // the newest status before the task ended, which readers see until the final statistics arrive
        private TaskStatus runningStatus;
        private TaskInfo info;
        private Optional<TaskInfo> finalInfo = Optional.empty();
        private boolean infoFetchInFlight;
        private long lastInfoFetchNanos = System.nanoTime();
        private long nextFinalInfoAttemptNanos = System.nanoTime();
        private int finalInfoAttempts;
        private long previousUserMemory;
        private long previousRevocableMemory;
        private boolean finalMemoryReported;

        private Task(Stage stage, int partition, InternalNode node, TaskInfo initial)
        {
            this.stage = stage;
            this.taskId = initial.taskStatus().taskId();
            this.partition = partition;
            this.node = node;
            this.channel = channels.channel(node);
            this.info = initial;
            this.status = initial.taskStatus();
            this.runningStatus = status;
        }

        private TaskState state()
        {
            return status.state();
        }

        private boolean isDone()
        {
            return status.state().isDone();
        }

        private TaskInfo taskInfo()
        {
            if (finalInfo.isPresent()) {
                return finalInfo.get();
            }
            // a done task without its final statistics would make the query information final too early
            return info.withTaskStatus(isDone() ? runningStatus : status);
        }

        private void create(Map<PlanNodeId, ConnectorTableCredentials> tableCredentials)
        {
            channel.register(taskId, this);
            TaskUpdateRequest request = new TaskUpdateRequest(
                    session.toSessionRepresentation(),
                    session.getIdentity().getExtraCredentials(),
                    stage.stateMachine.getStageSpan(),
                    // as the default scheduler does, the worker needs no statistics or costs
                    Optional.of(stage.plan.fragment().withoutStatsAndCosts()),
                    tableCredentials,
                    ImmutableList.of(),
                    stage.outputBuffers,
                    ImmutableMap.of(),
                    session.getExchangeEncryptionKey(),
                    false);
            channel.send(new CreateTaskCommand(taskId, nextSequence++, splitWeightTarget, request));
            created = true;
        }

        private String workerInstanceId()
        {
            return channel.workerInstanceId().orElse(node.getInstanceId());
        }

        private void addSplit(PlanNodeId planNodeId, Split split)
        {
            if (ended || isDone()) {
                return;
            }
            pendingSplits.computeIfAbsent(planNodeId, _ -> new ArrayList<>()).add(new ScheduledSplit(nextSplitId++, planNodeId, split));
        }

        private void noMoreSplits(PlanNodeId planNodeId)
        {
            if (ended || isDone() || noMoreSplitsSent.contains(planNodeId)) {
                return;
            }
            pendingNoMoreSplits.add(planNodeId);
        }

        private void flush()
        {
            if (ended || isDone()) {
                pendingSplits.clear();
                pendingNoMoreSplits.clear();
                pendingFilters.clear();
                outputBuffersChanged = false;
                return;
            }
            if (pendingSplits.isEmpty() && pendingNoMoreSplits.isEmpty() && pendingFilters.isEmpty() && !outputBuffersChanged) {
                return;
            }
            ImmutableList.Builder<SplitAssignment> assignments = ImmutableList.builder();
            Set<PlanNodeId> planNodeIds = new HashSet<>(pendingSplits.keySet());
            planNodeIds.addAll(pendingNoMoreSplits);
            for (PlanNodeId planNodeId : planNodeIds) {
                List<ScheduledSplit> splits = pendingSplits.getOrDefault(planNodeId, ImmutableList.of());
                assignments.add(new SplitAssignment(planNodeId, new HashSet<>(splits), pendingNoMoreSplits.contains(planNodeId)));
            }
            noMoreSplitsSent.addAll(pendingNoMoreSplits);
            channel.send(new UpdateTaskCommand(
                    taskId,
                    nextSequence++,
                    assignments.build(),
                    outputBuffersChanged ? Optional.of(stage.outputBuffers) : Optional.empty(),
                    ImmutableMap.copyOf(pendingFilters)));
            pendingSplits.clear();
            pendingNoMoreSplits.clear();
            pendingFilters.clear();
            outputBuffersChanged = false;
        }

        private void end(EndKind kind, Optional<ExecutionFailureInfo> failure)
        {
            flush();
            ended = true;
            channel.send(new EndTaskCommand(taskId, nextSequence++, kind, failure));
        }

        @Override
        public void status(TaskStatusMessage message)
        {
            post(() -> onStatus(message));
        }

        @Override
        public void filters(TaskFiltersMessage filters)
        {
            post(() -> dynamicFilterService.addTaskDynamicFilters(taskId, filters.domains()));
        }

        @Override
        public void rejected(CommandRejected rejected)
        {
            post(() -> {
                fail(new TrinoException(GENERIC_INTERNAL_ERROR, "Worker %s rejected command %s for task %s: %s".formatted(node.getNodeIdentifier(), rejected.sequence(), taskId, rejected.reason())));
                if (rejected.sequence() == 1 && !createAcknowledged) {
                    // the worker did not create the task, so it never reports the end of it
                    status = failWith(status, TaskState.FAILED, ImmutableList.of(toFailure(new TrinoException(GENERIC_INTERNAL_ERROR, rejected.reason()))));
                    giveUpFinalInfo();
                }
            });
        }

        @Override
        public void lost(TrinoException cause)
        {
            post(() -> {
                if (finalInfo.isPresent()) {
                    return;
                }
                if (!queryDone) {
                    fail(cause);
                }
                status = failWith(status, TaskState.FAILED, ImmutableList.of(toFailure(cause)));
                giveUpFinalInfo();
            });
        }

        private void onStatus(TaskStatusMessage message)
        {
            if (finalInfo.isPresent()) {
                return;
            }
            TaskStatus newStatus = message.status();
            TaskState previousState = status.state();
            boolean newer = newStatus.version() >= status.version() && !isDone();
            if (newer) {
                status = newStatus;
                if (!newStatus.state().isDone()) {
                    runningStatus = newStatus;
                }
                stage.changed = true;
                updateMemory();
            }
            if (message.appliedSequence() >= 1 && !createAcknowledged) {
                createAcknowledged = true;
                producerCreated(this, newStatus.self());
            }
            if (message.splitWeightCredit() > credit) {
                credit = message.splitWeightCredit();
                // a task that just ended fails its stage below, before a split pinned to its node finds no task
                if (!isDone() && !stage.pendingSplits.isEmpty()) {
                    stage.assignSplits();
                }
            }
            if (!newer) {
                return;
            }

            if (!newStatus.abandonedRemoteSources().isEmpty()) {
                abandonRemoteSources(newStatus.abandonedRemoteSources());
            }
            if (newStatus.state() == previousState) {
                return;
            }
            if (newStatus.state() == TaskState.FAILED && !queryDone && !ended) {
                stage.state = StageExecution.State.FAILED;
                Throwable cause = newStatus.failures().isEmpty()
                        ? new TrinoException(GENERIC_INTERNAL_ERROR, "Task %s failed for an unknown reason".formatted(taskId))
                        : newStatus.failures().getFirst().toException();
                stage.stateMachine.transitionToFailed(cause);
                fail(cause);
            }
            else if ((newStatus.state() == TaskState.CANCELED || newStatus.state() == TaskState.ABORTED) && !queryDone && !ended) {
                // only the coordinator ends a task early, so the worker ended it on its own
                TrinoException cause = new TrinoException(GENERIC_INTERNAL_ERROR, "Task %s was %s by node %s".formatted(taskId, newStatus.state().toString().toLowerCase(ENGLISH), node.getNodeIdentifier()));
                stage.state = StageExecution.State.FAILED;
                stage.stateMachine.transitionToFailed(cause);
                fail(cause);
            }
            if (newStatus.state().isDone()) {
                fetchFinalInfo();
            }
            stage.taskStateChanged();
        }

        private void abandonRemoteSources(Set<PlanNodeId> remoteSources)
        {
            for (PlanNodeId remoteSource : remoteSources) {
                Map<StageId, Integer> sourceStages = stage.plan.sources().get(remoteSource);
                if (sourceStages == null || !abandonedSources.add(remoteSource)) {
                    continue;
                }
                boolean sourceStagesCancelled = stage.state == StageExecution.State.FLUSHING || stage.state.isDone();
                for (StageId sourceStageId : sourceStages.keySet()) {
                    Stage sourceStage = stages.get(sourceStageId);
                    // a flushing or finished stage cancels the source stages it is the only consumer of
                    if (sourceStagesCancelled && sourceStage.plan.consumerCount() == 1) {
                        continue;
                    }
                    sourceStage.abandonBuffers(ImmutableSet.of(stage.plan.sourceBuffer(remoteSource, sourceStageId, sourceStage.plan.consumerCount(), partition)));
                }
            }
        }

        private void updateMemory()
        {
            if (finalMemoryReported) {
                return;
            }
            long currentUserMemory = status.memoryReservation().toBytes();
            long currentRevocableMemory = status.revocableMemoryReservation().toBytes();
            if (status.state().isDone()) {
                currentUserMemory = 0;
                currentRevocableMemory = 0;
                finalMemoryReported = true;
            }
            long deltaUserMemory = currentUserMemory - previousUserMemory;
            long deltaRevocableMemory = currentRevocableMemory - previousRevocableMemory;
            long deltaTotalMemory = deltaUserMemory + deltaRevocableMemory;
            previousUserMemory = currentUserMemory;
            previousRevocableMemory = currentRevocableMemory;
            stage.stateMachine.updateMemoryUsage(deltaUserMemory, deltaRevocableMemory, deltaTotalMemory);
            queryStateMachine.updateMemoryUsage(deltaUserMemory, deltaRevocableMemory, deltaTotalMemory, currentUserMemory, currentRevocableMemory, currentUserMemory + currentRevocableMemory);
        }

        private void fetchInfo()
        {
            infoFetchInFlight = true;
            lastInfoFetchNanos = System.nanoTime();
            Futures.addCallback(channel.fetchTaskInfo(taskId, summarizeTaskInfo), new FutureCallback<>()
            {
                @Override
                public void onSuccess(TaskInfo result)
                {
                    post(() -> {
                        infoFetchInFlight = false;
                        if (finalInfo.isEmpty()) {
                            info = result;
                            // a done status comes only over the control stream, after the task's final dynamic filters
                            if (result.taskStatus().version() > status.version() && !result.taskStatus().state().isDone()) {
                                TaskStatusMessage message = new TaskStatusMessage(taskId, 1, credit, result.taskStatus());
                                onStatus(message);
                            }
                            stage.changed = true;
                            if (isDone()) {
                                // the task ended while this fetch was in flight, which kept the final fetch from starting
                                fetchFinalInfo();
                            }
                        }
                    });
                }

                @Override
                public void onFailure(Throwable t)
                {
                    post(() -> {
                        infoFetchInFlight = false;
                        if (isDone()) {
                            fetchFinalInfo();
                        }
                    });
                }
            }, directExecutor());
        }

        private void fetchFinalInfo()
        {
            if (finalInfo.isPresent() || infoFetchInFlight) {
                return;
            }
            infoFetchInFlight = true;
            finalInfoAttempts++;
            Futures.addCallback(channel.fetchTaskInfo(taskId, summarizeTaskInfo), new FutureCallback<>()
            {
                @Override
                public void onSuccess(TaskInfo result)
                {
                    post(() -> {
                        infoFetchInFlight = false;
                        if (result.taskStatus().state().isDone()) {
                            setFinalInfo(result);
                        }
                        else {
                            retryFinalInfo();
                        }
                    });
                }

                @Override
                public void onFailure(Throwable t)
                {
                    post(() -> {
                        infoFetchInFlight = false;
                        retryFinalInfo();
                    });
                }
            }, directExecutor());
        }

        private void retryFinalInfo()
        {
            if (finalInfoAttempts >= FINAL_INFO_ATTEMPTS) {
                giveUpFinalInfo();
                return;
            }
            nextFinalInfoAttemptNanos = System.nanoTime() + FINAL_INFO_RETRY_NANOS;
        }

        /**
         * Ends the task without the statistics of the worker, which cannot report them.
         */
        private void giveUpFinalInfo()
        {
            if (finalInfo.isPresent()) {
                return;
            }
            TaskStatus finalStatus = isDone() ? status : failWith(status, TaskState.ABORTED, ImmutableList.of());
            status = finalStatus;
            updateMemory();
            setFinalInfo(info.withTaskStatus(finalStatus));
        }

        private void setFinalInfo(TaskInfo taskInfo)
        {
            checkState(taskInfo.taskStatus().state().isDone(), "final task info is not done");
            if (!isDone()) {
                status = taskInfo.taskStatus();
                updateMemory();
            }
            finalInfo = Optional.of(taskInfo);
            if (created) {
                channel.send(new ReleaseTaskCommand(taskId));
            }
            channel.unregister(taskId);
            stage.changed = true;
            stage.taskStateChanged();
            stage.checkFinal();
            checkTerminated();
        }
    }

    /**
     * Drains one split source on its own virtual thread, a batch at a time when the actor asks
     * for more, so the actor never waits for a connector.
     */
    private final class SplitFetcher
    {
        private final Stage stage;
        private final PlanNodeId planNodeId;
        private final SplitSource splitSource;
        private final Semaphore demand = new Semaphore(0);
        private volatile boolean closed;
        private Thread thread;
        // owned by the actor
        private boolean inFlight = true;
        private boolean exhausted;

        private SplitFetcher(Stage stage, PlanNodeId planNodeId, SplitSource splitSource)
        {
            this.stage = stage;
            this.planNodeId = planNodeId;
            this.splitSource = splitSource;
            demand.release();
        }

        private void start()
        {
            thread = Thread.ofVirtual()
                    .name("v2-splits-" + stage.plan.stageId() + "-" + planNodeId)
                    .start(this::run);
        }

        private void close()
        {
            if (closed) {
                return;
            }
            closed = true;
            if (thread != null) {
                thread.interrupt();
            }
        }

        private void run()
        {
            long start = System.nanoTime();
            try {
                while (!closed) {
                    demand.acquire();
                    if (closed) {
                        return;
                    }
                    SplitBatch batch = splitSource.getNextBatch(splitBatchSize).get();
                    List<Split> splits = ImmutableList.copyOf(batch.getSplits());
                    boolean lastBatch = batch.isLastBatch();
                    if (lastBatch) {
                        stage.stateMachine.recordSplitSourceMetrics(planNodeId, splitSource.getMetrics(), start);
                    }
                    post(() -> stage.splitBatch(this, splits, lastBatch));
                    if (lastBatch) {
                        return;
                    }
                }
            }
            catch (InterruptedException _) {
                // closed
            }
            catch (Throwable t) {
                if (!closed) {
                    Throwable cause = t instanceof ExecutionException ? t.getCause() : t;
                    post(() -> fail(cause));
                }
            }
            finally {
                try {
                    splitSource.close();
                }
                catch (RuntimeException e) {
                    log.warn(e, "Error closing split source %s of stage %s", planNodeId, stage.plan.stageId());
                }
            }
        }
    }
}
