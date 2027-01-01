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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Supplier;
import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.LinkedHashMultimap;
import com.google.common.collect.Multimap;
import com.google.common.collect.SetMultimap;
import com.google.common.net.MediaType;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.concurrent.SetThreadName;
import io.airlift.http.client.ByteBufferBodyGenerator;
import io.airlift.http.client.FullJsonResponseHandler.JsonResponse;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.HttpUriBuilder;
import io.airlift.http.client.Request;
import io.airlift.json.JsonCodec;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.trino.Session;
import io.trino.SessionRepresentation;
import io.trino.execution.DynamicFiltersCollector;
import io.trino.execution.DynamicFiltersCollector.VersionedDynamicFilterDomains;
import io.trino.execution.ExecutionFailureInfo;
import io.trino.execution.FutureStateChange;
import io.trino.execution.JoinKeySalting.ExtractedKey;
import io.trino.execution.JoinKeySalting.InstallationStatus;
import io.trino.execution.NodeTaskMap.PartitionedSplitCountTracker;
import io.trino.execution.OutputSkewReport;
import io.trino.execution.PartitionedSplitsInfo;
import io.trino.execution.RemoteTask;
import io.trino.execution.SaltedKeys;
import io.trino.execution.ScheduledSplit;
import io.trino.execution.SplitAssignment;
import io.trino.execution.StateMachine.StateChangeListener;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStatus;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.execution.buffer.PipelinedBufferInfo;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.SpoolingOutputStats;
import io.trino.metadata.Split;
import io.trino.node.InternalNode;
import io.trino.operator.RetryPolicy;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.operator.TaskStats;
import io.trino.server.DynamicFilterService;
import io.trino.server.ExtractJoinKeyRequest;
import io.trino.server.FailTaskRequest;
import io.trino.server.InstallJoinKeyResponse;
import io.trino.server.RuntimeConstraintService;
import io.trino.server.TaskUpdateRequest;
import io.trino.server.TaskUpdateRequest.InitialState;
import io.trino.spi.SplitWeight;
import io.trino.spi.TrinoException;
import io.trino.spi.TrinoTransportException;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintBatchCollector;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintBatchCollector.Batch;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintContributionBatch;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintProtocol;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshot;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshotReference;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintUpdateBatch;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport;
import io.trino.tracing.TrinoAttributes;

import java.net.URI;
import java.time.Instant;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.http.client.HttpStatus.OK;
import static io.airlift.http.client.HttpStatus.PRECONDITION_FAILED;
import static io.airlift.http.client.HttpStatus.SERVICE_UNAVAILABLE;
import static io.airlift.http.client.HttpUriBuilder.uriBuilderFrom;
import static io.airlift.http.client.JsonResponseHandler.createJsonResponseHandler;
import static io.airlift.http.client.Request.Builder.prepareDelete;
import static io.airlift.http.client.Request.Builder.preparePost;
import static io.airlift.http.client.StaticBodyGenerator.createStaticBodyGenerator;
import static io.airlift.units.Duration.nanosSince;
import static io.trino.SystemSessionProperties.getMaxRemoteTaskRequestSize;
import static io.trino.SystemSessionProperties.getMaxUnacknowledgedSplitsPerTask;
import static io.trino.SystemSessionProperties.getRemoteTaskGuaranteedSplitsPerRequest;
import static io.trino.SystemSessionProperties.getRemoteTaskRequestSizeHeadroom;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static io.trino.SystemSessionProperties.isRemoteTaskAdaptiveUpdateRequestSizeEnabled;
import static io.trino.TrinoMediaTypes.TRINO_PAGES;
import static io.trino.execution.DynamicFiltersCollector.INITIAL_DYNAMIC_FILTERS_VERSION;
import static io.trino.execution.TaskInfo.createInitialTask;
import static io.trino.execution.TaskState.FAILED;
import static io.trino.execution.TaskState.FINISHED;
import static io.trino.execution.TaskStatus.failWith;
import static io.trino.server.InternalHeaders.TRINO_NODE_INSTANCE_ID_HEADER;
import static io.trino.server.remotetask.RequestErrorTracker.logError;
import static io.trino.server.remotetask.TaskResponseHandler.createTaskResponseHandler;
import static io.trino.spi.HostAddress.fromUri;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_ERROR;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_MISMATCH;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.DISABLED;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.FINAL;
import static io.trino.util.Failures.REMOTE_TASK_MISMATCH_ERROR;
import static io.trino.util.Failures.toFailure;
import static java.lang.Math.addExact;
import static java.lang.Math.clamp;
import static java.lang.String.format;
import static java.net.HttpURLConnection.HTTP_UNAVAILABLE;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

public final class HttpRemoteTask
        implements RemoteTask
{
    private static final Logger log = Logger.get(HttpRemoteTask.class);
    private static final int MAX_RUNTIME_CONSTRAINTS_PER_UPDATE = 128;
    private static final long NO_ACKNOWLEDGED_OUTPUT_BUFFERS_VERSION = -1;

    // The worker waits up to 10 seconds, and 5 more when it is busy, for the join to have the key ready
    private static final Duration EXTRACT_JOIN_KEY_TIMEOUT = new Duration(20, SECONDS);
    private static final Duration INSTALL_JOIN_KEY_TIMEOUT = new Duration(20, SECONDS);

    private final TaskId taskId;

    private final Session session;
    private final SessionRepresentation sessionRepresentation;
    private final Span stageSpan;
    private final String nodeId;
    private final RemoteTaskNodeInstance nodeInstance;
    private final AtomicBoolean speculative;
    private final PlanFragment planFragment;
    private final Map<PlanNodeId, ConnectorTableCredentials> tableCredentials;

    private final AtomicLong nextSplitId = new AtomicLong();

    private final RemoteTaskStats stats;
    private final Tracer tracer;
    private final Span span;
    private final TaskInfoFetcher taskInfoFetcher;
    private final ContinuousTaskStatusFetcher taskStatusFetcher;
    private final DynamicFiltersFetcher dynamicFiltersFetcher;
    // present only when the task's query exchanges runtime constraints
    private final Optional<RuntimeConstraintFetcher> runtimeConstraintFetcher;
    private final Optional<RuntimeConstraintBatchCollector<RuntimeConstraintId, RuntimeConstraintSnapshotReference>> outboundRuntimeConstraints;
    private final RuntimeConstraintPayloadStore runtimeConstraintPayloadStore;
    private final Optional<RuntimeConstraintService> runtimeConstraintService;
    // The requests for the task's output that the task did not yet report applying or rejecting. Other tasks' updates add
    // them through the broker, so they have their own lock, and a task never holds its lock while calling the service.
    @GuardedBy("pendingRuntimeConstraintWiringRequests")
    private final Set<RuntimeConstraintRequest> pendingRuntimeConstraintWiringRequests = new LinkedHashSet<>();
    private final Set<RuntimeConstraintId> subscribedRuntimeConstraints = ConcurrentHashMap.newKeySet();
    // every task update repeats the wiring report, so only a changed report is applied
    private final AtomicReference<RuntimeConstraintWiringReport> appliedRuntimeConstraintWiringReport = new AtomicReference<>(RuntimeConstraintWiringReport.EMPTY);

    private final DynamicFiltersCollector outboundDynamicFiltersCollector;
    // The version of dynamic filters that has been successfully sent to the worker
    private final AtomicLong sentDynamicFiltersVersion = new AtomicLong(INITIAL_DYNAMIC_FILTERS_VERSION);
    private final AtomicReference<SaltedKeys> saltedKeys = new AtomicReference<>();
    // The version of salted keys that has been successfully sent to the worker
    private final AtomicLong sentSaltedKeysVersion = new AtomicLong();
    private volatile Consumer<OutputSkewReport> outputSkewListener = _ -> {};
    private final AtomicLong terminationStartedNanos = new AtomicLong();
    private final AtomicReference<ScheduledFuture<?>> terminationTimerFuture = new AtomicReference<>();

    private final AtomicReference<Future<?>> currentRequest = new AtomicReference<>();

    @GuardedBy("this")
    private final SetMultimap<PlanNodeId, ScheduledSplit> pendingSplits = LinkedHashMultimap.create();
    private final int maxUnacknowledgedSplits;
    @GuardedBy("this")
    private volatile int pendingSourceSplitCount;
    @GuardedBy("this")
    private volatile long pendingSourceSplitsWeight;
    @GuardedBy("this")
    private volatile long assignedPartitionedSplitsWeight;
    @GuardedBy("this")
    // The keys of this map represent all plan nodes that have "no more splits".
    // The boolean value of each entry represents whether the "no more splits" notification is pending delivery to workers.
    private final Map<PlanNodeId, Boolean> noMoreSplits = new HashMap<>();
    private final AtomicReference<OutputBuffers> outputBuffers = new AtomicReference<>();
    private final FutureStateChange<Void> whenSplitQueueHasSpace = new FutureStateChange<>();
    @GuardedBy("this")
    private boolean splitQueueHasSpace = true;
    @GuardedBy("this")
    private OptionalLong whenSplitQueueHasSpaceThreshold = OptionalLong.empty();

    @VisibleForTesting
    final AtomicInteger splitBatchSize;

    private final boolean summarizeTaskInfo;

    private final HttpClient httpClient;
    private final Executor executor;
    private final ScheduledExecutorService errorScheduledExecutor;
    private final Duration maxErrorDuration;
    private final Duration taskTerminationTimeout;

    private final JsonCodec<TaskInfo> taskInfoCodec;
    private final JsonCodec<TaskUpdateRequest> taskUpdateRequestCodec;
    private final JsonCodec<FailTaskRequest> failTaskRequestCodec;
    private final JsonCodec<ExtractJoinKeyRequest> extractJoinKeyRequestCodec;
    private final JsonCodec<InstallJoinKeyResponse> installJoinKeyResponseCodec;

    private final RequestErrorTracker updateErrorTracker;

    private final AtomicInteger pendingRequestsCounter = new AtomicInteger(0);
    private final AtomicBoolean sendPlan = new AtomicBoolean(true);
    // The version of output buffers that has been successfully acknowledged by the worker
    private final AtomicLong acknowledgedOutputBuffersVersion = new AtomicLong(NO_ACKNOWLEDGED_OUTPUT_BUFFERS_VERSION);

    private final PartitionedSplitCountTracker partitionedSplitCountTracker;

    private final AtomicBoolean started = new AtomicBoolean(false);
    private final AtomicBoolean terminating = new AtomicBoolean(false);
    private final AtomicBoolean finalCleanupScheduled = new AtomicBoolean(false);

    private final int guaranteedSplitsPerRequest;
    private final long maxRequestSizeInBytes;
    private final long requestSizeHeadroomInBytes;
    private final boolean adaptiveUpdateRequestSizeEnabled;

    public HttpRemoteTask(
            Session session,
            Span stageSpan,
            TaskId taskId,
            InternalNode node,
            boolean speculative,
            URI location,
            PlanFragment planFragment,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            Multimap<PlanNodeId, Split> initialSplits,
            OutputBuffers outputBuffers,
            HttpClient httpClient,
            Executor executor,
            ScheduledExecutorService updateScheduledExecutor,
            ScheduledExecutorService errorScheduledExecutor,
            Duration maxErrorDuration,
            Duration taskStatusRefreshMaxWait,
            Duration taskInfoUpdateInterval,
            Duration taskTerminationTimeout,
            boolean summarizeTaskInfo,
            JsonCodec<TaskStatus> taskStatusCodec,
            JsonCodec<VersionedDynamicFilterDomains> dynamicFilterDomainsCodec,
            JsonCodec<RuntimeConstraintContributionBatch> runtimeConstraintContributionsCodec,
            JsonCodec<TaskInfo> taskInfoCodec,
            JsonCodec<TaskUpdateRequest> taskUpdateRequestCodec,
            JsonCodec<FailTaskRequest> failTaskRequestCodec,
            JsonCodec<ExtractJoinKeyRequest> extractJoinKeyRequestCodec,
            JsonCodec<InstallJoinKeyResponse> installJoinKeyResponseCodec,
            PartitionedSplitCountTracker partitionedSplitCountTracker,
            Tracer tracer,
            RemoteTaskStats stats,
            DynamicFilterService dynamicFilterService,
            Set<DynamicFilterId> outboundDynamicFilterIds,
            Optional<RuntimeConstraintService> runtimeConstraintService,
            RuntimeConstraintPayloadStore runtimeConstraintPayloadStore,
            Optional<DataSize> estimatedMemory)
    {
        requireNonNull(session, "session is null");
        requireNonNull(stageSpan, "stageSpan is null");
        requireNonNull(taskId, "taskId is null");
        requireNonNull(node, "node is null");
        requireNonNull(location, "location is null");
        requireNonNull(planFragment, "planFragment is null");
        requireNonNull(tableCredentials, "tableCredentials is null");
        requireNonNull(outputBuffers, "outputBuffers is null");
        requireNonNull(httpClient, "httpClient is null");
        requireNonNull(executor, "executor is null");
        requireNonNull(taskStatusCodec, "taskStatusCodec is null");
        requireNonNull(taskInfoCodec, "taskInfoCodec is null");
        requireNonNull(taskUpdateRequestCodec, "taskUpdateRequestCodec is null");
        requireNonNull(partitionedSplitCountTracker, "partitionedSplitCountTracker is null");
        requireNonNull(stats, "stats is null");
        requireNonNull(outboundDynamicFilterIds, "outboundDynamicFilterIds is null");
        requireNonNull(runtimeConstraintService, "runtimeConstraintService is null");
        requireNonNull(runtimeConstraintPayloadStore, "runtimeConstraintPayloadStore is null");
        requireNonNull(estimatedMemory, "estimatedMemory is null");

        try (SetThreadName _ = new SetThreadName("HttpRemoteTask-" + taskId)) {
            this.taskId = taskId;
            this.session = session;
            // workers don't read prepared statements
            this.sessionRepresentation = session.toTaskSessionRepresentation();
            this.stageSpan = stageSpan;
            this.nodeId = node.getNodeIdentifier();
            this.nodeInstance = new RemoteTaskNodeInstance(taskId, node.getInstanceId());
            this.speculative = new AtomicBoolean(speculative);
            // workers don't read the stats and costs
            this.planFragment = planFragment.withoutStatsAndCosts();
            this.tableCredentials = ImmutableMap.copyOf(tableCredentials);
            this.outputBuffers.set(outputBuffers);
            this.httpClient = httpClient;
            this.executor = executor;
            this.errorScheduledExecutor = errorScheduledExecutor;
            this.maxErrorDuration = requireNonNull(maxErrorDuration, "maxErrorDuration is null");
            this.taskTerminationTimeout = requireNonNull(taskTerminationTimeout, "taskTerminationTimeout is null");
            this.summarizeTaskInfo = summarizeTaskInfo;
            this.taskInfoCodec = taskInfoCodec;
            this.taskUpdateRequestCodec = taskUpdateRequestCodec;
            this.failTaskRequestCodec = failTaskRequestCodec;
            this.extractJoinKeyRequestCodec = requireNonNull(extractJoinKeyRequestCodec, "extractJoinKeyRequestCodec is null");
            this.installJoinKeyResponseCodec = requireNonNull(installJoinKeyResponseCodec, "installJoinKeyResponseCodec is null");
            this.updateErrorTracker = new RequestErrorTracker(taskId, location, maxErrorDuration, errorScheduledExecutor, "updating task");
            this.partitionedSplitCountTracker = requireNonNull(partitionedSplitCountTracker, "partitionedSplitCountTracker is null");
            this.tracer = requireNonNull(tracer, "tracer is null");
            this.span = createSpanBuilder("remote-task", stageSpan).startSpan();
            this.stats = stats;

            for (Entry<PlanNodeId, Split> entry : initialSplits.entries()) {
                ScheduledSplit scheduledSplit = new ScheduledSplit(nextSplitId.getAndIncrement(), entry.getKey(), entry.getValue());
                pendingSplits.put(entry.getKey(), scheduledSplit);
            }
            maxUnacknowledgedSplits = getMaxUnacknowledgedSplitsPerTask(session);

            this.guaranteedSplitsPerRequest = getRemoteTaskGuaranteedSplitsPerRequest(session);
            this.maxRequestSizeInBytes = getMaxRemoteTaskRequestSize(session).toBytes();
            this.requestSizeHeadroomInBytes = getRemoteTaskRequestSizeHeadroom(session).toBytes();
            this.splitBatchSize = new AtomicInteger(maxUnacknowledgedSplits);
            long numOfPartitionedSources = planFragment.getPartitionedSources().size();
            // Currently it supports only when there is one partitioned source.
            // TODO. https://github.com/trinodb/trino/issues/15820
            this.adaptiveUpdateRequestSizeEnabled = numOfPartitionedSources == 1 && isRemoteTaskAdaptiveUpdateRequestSizeEnabled(session);
            if (numOfPartitionedSources > 1) {
                log.debug(
                        "%s - There are more than one partitioned sources: numOfPartitionedSources=%s",
                        taskId,
                        planFragment.getPartitionedSources().size());
            }

            int pendingSourceSplitCount = 0;
            long pendingSourceSplitsWeight = 0;
            for (PlanNodeId planNodeId : planFragment.getPartitionedSources()) {
                Collection<Split> tableScanSplits = initialSplits.get(planNodeId);
                if (!tableScanSplits.isEmpty()) {
                    pendingSourceSplitCount += tableScanSplits.size();
                    pendingSourceSplitsWeight = addExact(pendingSourceSplitsWeight, SplitWeight.rawValueSum(tableScanSplits, Split::getSplitWeight));
                }
            }
            this.pendingSourceSplitCount = pendingSourceSplitCount;
            this.pendingSourceSplitsWeight = pendingSourceSplitsWeight;
            this.assignedPartitionedSplitsWeight = pendingSourceSplitsWeight;

            Optional<List<PipelinedBufferInfo>> pipelinedBufferStates = Optional.empty();
            if (outputBuffers instanceof PipelinedOutputBuffers buffers) {
                pipelinedBufferStates = Optional.of(
                        buffers.getBuffers()
                                .keySet().stream()
                                .map(outputId -> new PipelinedBufferInfo(outputId, 0, 0, 0, 0, 0, false))
                                .collect(toImmutableList()));
            }

            TaskInfo initialTask = createInitialTask(taskId, location, nodeId, this.speculative.get(), pipelinedBufferStates, new TaskStats(Instant.now(), null));

            this.dynamicFiltersFetcher = new DynamicFiltersFetcher(
                    this::fatalUnacknowledgedFailure,
                    taskId,
                    location,
                    nodeInstance,
                    taskStatusRefreshMaxWait,
                    dynamicFilterDomainsCodec,
                    executor,
                    httpClient,
                    () -> createSpanBuilder("task-dynamic-filters", span),
                    maxErrorDuration,
                    errorScheduledExecutor,
                    stats,
                    dynamicFilterService);
            this.runtimeConstraintService = runtimeConstraintService;
            this.runtimeConstraintFetcher = runtimeConstraintService.map(service -> new RuntimeConstraintFetcher(
                    taskId,
                    location,
                    nodeInstance,
                    taskStatusRefreshMaxWait,
                    runtimeConstraintContributionsCodec,
                    executor,
                    httpClient,
                    () -> createSpanBuilder("task-runtime-constraints", span),
                    maxErrorDuration,
                    errorScheduledExecutor,
                    stats,
                    service,
                    this::triggerUpdate));

            this.taskStatusFetcher = new ContinuousTaskStatusFetcher(
                    this::fatalUnacknowledgedFailure,
                    report -> outputSkewListener.accept(report),
                    initialTask.taskStatus(),
                    nodeInstance,
                    taskStatusRefreshMaxWait,
                    taskStatusCodec,
                    dynamicFiltersFetcher,
                    executor,
                    httpClient,
                    () -> createSpanBuilder("task-status", span),
                    maxErrorDuration,
                    errorScheduledExecutor,
                    stats);

            RetryPolicy retryPolicy = getRetryPolicy(session);
            this.taskInfoFetcher = new TaskInfoFetcher(
                    this::fatalUnacknowledgedFailure,
                    taskStatusFetcher,
                    initialTask,
                    nodeInstance,
                    httpClient,
                    () -> createSpanBuilder("task-info", span),
                    taskInfoUpdateInterval,
                    taskInfoCodec,
                    maxErrorDuration,
                    summarizeTaskInfo,
                    executor,
                    updateScheduledExecutor,
                    errorScheduledExecutor,
                    stats,
                    estimatedMemory,
                    retryPolicy,
                    Ticker.systemTicker());

            taskStatusFetcher.addStateChangeListener(newStatus -> {
                runtimeConstraintFetcher.ifPresent(fetcher -> fetcher.updateSequenceAndFetchIfNecessary(newStatus.runtimeConstraintContributionsSequence()));
                TaskState state = newStatus.state();
                // cleanup when done or partially cleanup when terminating begins
                if (state.isTerminatingOrDone()) {
                    cleanUpTask(state);
                }
                else {
                    // synchronized with cleanUpTask so a stale status cannot overwrite the final zero count
                    synchronized (this) {
                        partitionedSplitCountTracker.setPartitionedSplits(getPartitionedSplitsInfo());
                    }
                    updateSplitQueueSpace();
                }
                if (state.isDone()) {
                    span.end();
                }
            });
            taskInfoFetcher.addFinalTaskInfoListener(_ -> cancelTerminationTimer());

            this.outboundDynamicFiltersCollector = new DynamicFiltersCollector(this::triggerUpdate);
            dynamicFilterService.registerDynamicFilterConsumer(
                    taskId.queryId(),
                    taskId.attemptId(),
                    outboundDynamicFilterIds,
                    outboundDynamicFiltersCollector::updateDomains);

            // only a query without retries exchanges runtime constraints, so it has one generation
            this.outboundRuntimeConstraints = runtimeConstraintService.map(_ -> new RuntimeConstraintBatchCollector<>(
                    0,
                    RuntimeConstraintSnapshotReference::constraintId));
            this.runtimeConstraintPayloadStore = runtimeConstraintPayloadStore;
            runtimeConstraintService.ifPresent(service -> {
                // The task receives the requests for its output, and the snapshots of the constraints that earlier tasks of
                // its fragment applied, in the request that creates it. Every such constraint is requested before an earlier
                // task applies it, so registering after the lookup gives the task its request too.
                Set<RuntimeConstraintId> appliedConstraints = service.findAppliedRuntimeConstraints(taskId, planFragment.getId());
                service.registerTaskRuntimeConstraintWiring(taskId, planFragment.getId(), this::addRuntimeConstraintWiringRequests);
                subscribeRuntimeConstraints(service, appliedConstraints);
                taskInfoFetcher.addFinalTaskInfoListener(taskInfo -> {
                    addRuntimeConstraintWiring(service, taskInfo.runtimeConstraintWiringReport());
                    service.taskRuntimeConstraintWiringFinished(taskId, planFragment.getId());
                    if (taskInfo.taskStatus().state() == FINISHED) {
                        service.taskRuntimeConstraintContributionsFinished(taskId, taskInfo.taskStatus().runtimeConstraintContributionsSequence());
                    }
                });
            });

            partitionedSplitCountTracker.setPartitionedSplits(getPartitionedSplitsInfo());
            updateSplitQueueSpace();
        }
    }

    @Override
    public TaskId getTaskId()
    {
        return taskId;
    }

    @Override
    public String getNodeId()
    {
        return nodeId;
    }

    @Override
    public String getNodeInstanceId()
    {
        return nodeInstance.nodeInstanceId();
    }

    @Override
    public TaskInfo getTaskInfo()
    {
        return taskInfoFetcher.getTaskInfo();
    }

    @Override
    public TaskStatus getTaskStatus()
    {
        return taskStatusFetcher.getTaskStatus();
    }

    @Override
    public void start()
    {
        try (SetThreadName _ = new SetThreadName("HttpRemoteTask-" + taskId)) {
            synchronized (this) {
                started.set(true);
                if (terminating.get()) {
                    resumePollingForTermination();
                    return;
                }
                // trigger initial task update and start continuous fetchers
                triggerUpdate();

                dynamicFiltersFetcher.start();
                runtimeConstraintFetcher.ifPresent(RuntimeConstraintFetcher::start);
                taskStatusFetcher.start();
                taskInfoFetcher.start();
            }
        }
    }

    @Override
    public synchronized void addSplits(Multimap<PlanNodeId, Split> splitsBySource)
    {
        requireNonNull(splitsBySource, "splitsBySource is null");

        // only add pending split if not done
        if (getTaskStatus().state().isTerminatingOrDone() || terminating.get()) {
            return;
        }

        boolean needsUpdate = false;
        for (Entry<PlanNodeId, Collection<Split>> entry : splitsBySource.asMap().entrySet()) {
            PlanNodeId sourceId = entry.getKey();
            Collection<Split> splits = entry.getValue();
            boolean isPartitionedSource = planFragment.isPartitionedSources(sourceId);

            checkState(!noMoreSplits.containsKey(sourceId), "noMoreSplits has already been set for %s", sourceId);
            int added = 0;
            long addedWeight = 0;
            for (Split split : splits) {
                if (pendingSplits.put(sourceId, new ScheduledSplit(nextSplitId.getAndIncrement(), sourceId, split))) {
                    if (isPartitionedSource) {
                        added++;
                        addedWeight = addExact(addedWeight, split.getSplitWeight().getRawValue());
                    }
                }
            }
            if (isPartitionedSource) {
                pendingSourceSplitCount += added;
                pendingSourceSplitsWeight = addExact(pendingSourceSplitsWeight, addedWeight);
                assignedPartitionedSplitsWeight = addExact(assignedPartitionedSplitsWeight, addedWeight);
                partitionedSplitCountTracker.setPartitionedSplits(getPartitionedSplitsInfo());
            }
            needsUpdate = true;
        }
        updateSplitQueueSpace();

        if (needsUpdate) {
            triggerUpdate();
        }
    }

    @Override
    public synchronized void noMoreSplits(PlanNodeId sourceId)
    {
        if (noMoreSplits.containsKey(sourceId) || terminating.get()) {
            return;
        }

        noMoreSplits.put(sourceId, true);
        triggerUpdate();
    }

    @Override
    public void setOutputBuffers(OutputBuffers newOutputBuffers)
    {
        if (getTaskStatus().state().isTerminatingOrDone() || terminating.get()) {
            return;
        }

        long previousVersion = outputBuffers.getAndUpdate(previousOutputBuffers -> {
            if (newOutputBuffers.getVersion() > previousOutputBuffers.getVersion()) {
                return newOutputBuffers;
            }

            return previousOutputBuffers;
        }).getVersion();

        if (newOutputBuffers.getVersion() > previousVersion) {
            triggerUpdate();
        }
    }

    @Override
    public void setSaltedKeys(SaltedKeys newSaltedKeys)
    {
        requireNonNull(newSaltedKeys, "newSaltedKeys is null");
        if (getTaskStatus().state().isTerminatingOrDone() || terminating.get()) {
            return;
        }

        SaltedKeys previousSaltedKeys = saltedKeys.getAndAccumulate(
                newSaltedKeys,
                (current, update) -> current == null || update.version() > current.version() ? update : current);

        if (previousSaltedKeys == null || newSaltedKeys.version() > previousSaltedKeys.version()) {
            triggerUpdate();
        }
    }

    @Override
    public void setOutputSkewListener(Consumer<OutputSkewReport> listener)
    {
        outputSkewListener = requireNonNull(listener, "listener is null");
    }

    @Override
    public ListenableFuture<ExtractedKey> extractJoinKey(PlanNodeId joinId, Slice key, List<Integer> keyOrder, long maxBytes)
    {
        Request request = prepareJoinKeyRequest(joinId, "extract-key")
                .setHeader(CONTENT_TYPE, MediaType.JSON_UTF_8.toString())
                .setBodyGenerator(createStaticBodyGenerator(extractJoinKeyRequestCodec.toJsonBytes(new ExtractJoinKeyRequest(key, keyOrder, maxBytes))))
                .setRequestTimeout(EXTRACT_JOIN_KEY_TIMEOUT)
                .setSpanBuilder(createSpanBuilder("task-extract-join-key", span))
                .build();
        return httpClient.executeAsync(request, new ExtractedKeyResponseHandler());
    }

    @Override
    public ListenableFuture<InstallationStatus> installJoinKey(PlanNodeId joinId, Slice rows)
    {
        Request request = prepareJoinKeyRequest(joinId, "install-key")
                .setHeader(CONTENT_TYPE, TRINO_PAGES)
                .setBodyGenerator(new ByteBufferBodyGenerator(rows.toByteBuffer()))
                .setRequestTimeout(INSTALL_JOIN_KEY_TIMEOUT)
                .setSpanBuilder(createSpanBuilder("task-install-join-key", span))
                .build();
        return Futures.transform(
                httpClient.executeAsync(request, createJsonResponseHandler(installJoinKeyResponseCodec)),
                InstallJoinKeyResponse::status,
                directExecutor());
    }

    private Request.Builder prepareJoinKeyRequest(PlanNodeId joinId, String action)
    {
        return preparePost()
                .setUri(uriBuilderFrom(getTaskStatus().self())
                        .appendPath("join")
                        .appendPath(joinId.toString())
                        .appendPath(action)
                        .build())
                .setHeader(TRINO_NODE_INSTANCE_ID_HEADER, nodeInstance.nodeInstanceId());
    }

    @Override
    public void setSpeculative(boolean speculative)
    {
        checkArgument(!speculative, "we can only move task from speculative to non-speculative");
        if (this.speculative.compareAndSet(true, speculative)) {
            // versioning should be not needed here as we can only migrate task from speculative to non-speculative; so out of order requests do not matter
            triggerUpdate();
        }
    }

    @Override
    public PartitionedSplitsInfo getPartitionedSplitsInfo()
    {
        TaskStatus taskStatus = getTaskStatus();
        if (taskStatus.state().isDone()) {
            return PartitionedSplitsInfo.forZeroSplits();
        }
        // Do not consider queued or unacknowledged splits if the task is in the process of terminating
        if (taskStatus.state().isTerminating()) {
            return PartitionedSplitsInfo.forSplitCountAndWeightSum(taskStatus.runningPartitionedDrivers(), taskStatus.runningPartitionedSplitsWeight());
        }
        PartitionedSplitsInfo unacknowledgedSplitsInfo = getUnacknowledgedPartitionedSplitsInfo();
        int count = unacknowledgedSplitsInfo.getCount() + taskStatus.queuedPartitionedDrivers() + taskStatus.runningPartitionedDrivers();
        long weight = unacknowledgedSplitsInfo.getWeightSum() + taskStatus.queuedPartitionedSplitsWeight() + taskStatus.runningPartitionedSplitsWeight();
        return PartitionedSplitsInfo.forSplitCountAndWeightSum(count, weight);
    }

    @SuppressWarnings("FieldAccessNotGuarded")
    public PartitionedSplitsInfo getUnacknowledgedPartitionedSplitsInfo()
    {
        int count = pendingSourceSplitCount;
        long weight = pendingSourceSplitsWeight;
        return PartitionedSplitsInfo.forSplitCountAndWeightSum(count, weight);
    }

    @Override
    public PartitionedSplitsInfo getQueuedPartitionedSplitsInfo()
    {
        TaskStatus taskStatus = getTaskStatus();
        if (taskStatus.state().isTerminatingOrDone()) {
            return PartitionedSplitsInfo.forZeroSplits();
        }
        PartitionedSplitsInfo unacknowledgedSplitsInfo = getUnacknowledgedPartitionedSplitsInfo();
        int count = unacknowledgedSplitsInfo.getCount() + taskStatus.queuedPartitionedDrivers();
        long weight = unacknowledgedSplitsInfo.getWeightSum() + taskStatus.queuedPartitionedSplitsWeight();
        return PartitionedSplitsInfo.forSplitCountAndWeightSum(count, weight);
    }

    @Override
    public int getUnacknowledgedPartitionedSplitCount()
    {
        return getPendingSourceSplitCount();
    }

    @Override
    public Optional<SpoolingOutputStats.Snapshot> retrieveAndDropSpoolingOutputStats()
    {
        return taskInfoFetcher.retrieveAndDropSpoolingOutputStats();
    }

    @SuppressWarnings("FieldAccessNotGuarded")
    private int getPendingSourceSplitCount()
    {
        return pendingSourceSplitCount;
    }

    private long getQueuedPartitionedSplitsWeight()
    {
        TaskStatus taskStatus = getTaskStatus();
        if (taskStatus.state().isTerminatingOrDone()) {
            return 0;
        }
        return getPendingSourceSplitsWeight() + taskStatus.queuedPartitionedSplitsWeight();
    }

    @SuppressWarnings("FieldAccessNotGuarded")
    @Override
    public long getAssignedPartitionedSplitsWeight()
    {
        return assignedPartitionedSplitsWeight;
    }

    @SuppressWarnings("FieldAccessNotGuarded")
    private long getPendingSourceSplitsWeight()
    {
        return pendingSourceSplitsWeight;
    }

    @Override
    public void addStateChangeListener(StateChangeListener<TaskStatus> stateChangeListener)
    {
        try (SetThreadName _ = new SetThreadName("HttpRemoteTask-" + taskId)) {
            taskStatusFetcher.addStateChangeListener(stateChangeListener);
        }
    }

    @Override
    public void addFinalTaskInfoListener(StateChangeListener<TaskInfo> stateChangeListener)
    {
        taskInfoFetcher.addFinalTaskInfoListener(stateChangeListener);
    }

    @Override
    public synchronized ListenableFuture<Void> whenSplitQueueHasSpace(long weightThreshold)
    {
        if (whenSplitQueueHasSpaceThreshold.isPresent()) {
            checkArgument(weightThreshold == whenSplitQueueHasSpaceThreshold.orElseThrow(), "Multiple split queue space notification thresholds not supported");
        }
        else {
            whenSplitQueueHasSpaceThreshold = OptionalLong.of(weightThreshold);
            updateSplitQueueSpace();
        }
        if (splitQueueHasSpace) {
            return immediateVoidFuture();
        }
        return whenSplitQueueHasSpace.createNewListener();
    }

    @VisibleForTesting
    DynamicFiltersFetcher getDynamicFiltersFetcher()
    {
        return dynamicFiltersFetcher;
    }

    @VisibleForTesting
    Optional<RuntimeConstraintFetcher> getRuntimeConstraintFetcher()
    {
        return runtimeConstraintFetcher;
    }

    @VisibleForTesting
    Optional<RuntimeConstraintBatchCollector<RuntimeConstraintId, RuntimeConstraintSnapshotReference>> getOutboundRuntimeConstraints()
    {
        return outboundRuntimeConstraints;
    }

    /// Sends the snapshots of runtime constraints the task consumes, replacing any not yet sent for the same constraint.
    /// The task fetches the payload of a final snapshot from the coordinator, so the update carries only a reference. A
    /// task that is done receives no more updates, so it drops the snapshots that arrive after that.
    @VisibleForTesting
    void addRuntimeConstraintSnapshots(List<RuntimeConstraintSnapshot> snapshots)
    {
        RuntimeConstraintBatchCollector<RuntimeConstraintId, RuntimeConstraintSnapshotReference> outbound = outboundRuntimeConstraints
                .orElseThrow(() -> new IllegalStateException("task does not exchange runtime constraints: " + taskId));
        if (getTaskStatus().state().isDone()) {
            return;
        }
        boolean changed = false;
        for (RuntimeConstraintSnapshot snapshot : snapshots) {
            changed |= outbound.update(toReference(snapshot), 0);
        }
        if (getTaskStatus().state().isDone()) {
            // the task became done while the snapshots were added, and the cleanup that drops what it was not sent may
            // already have run
            outbound.acknowledge(Long.MAX_VALUE);
            return;
        }
        if (changed) {
            triggerUpdate();
        }
    }

    private void addRuntimeConstraintWiringRequests(List<RuntimeConstraintRequest> requests)
    {
        boolean changed;
        synchronized (pendingRuntimeConstraintWiringRequests) {
            changed = !getTaskStatus().state().isDone() && pendingRuntimeConstraintWiringRequests.addAll(requests);
        }
        if (changed) {
            triggerUpdate();
        }
    }

    private void processRuntimeConstraintWiring(TaskInfo taskInfo)
    {
        runtimeConstraintService.ifPresent(service -> {
            RuntimeConstraintWiringReport report = taskInfo.runtimeConstraintWiringReport();
            addRuntimeConstraintWiring(service, report);
            synchronized (pendingRuntimeConstraintWiringRequests) {
                pendingRuntimeConstraintWiringRequests.removeAll(report.appliedOutputRequests());
                pendingRuntimeConstraintWiringRequests.removeAll(report.rejectedOutputRequests());
            }
            subscribeRuntimeConstraints(service, report.appliedOutputRequests().stream()
                    .map(RuntimeConstraintRequest::constraintId)
                    .collect(toImmutableSet()));
        });
    }

    private void addRuntimeConstraintWiring(RuntimeConstraintService service, RuntimeConstraintWiringReport report)
    {
        if (!report.equals(appliedRuntimeConstraintWiringReport.getAndSet(report))) {
            service.addTaskRuntimeConstraintWiring(taskId, planFragment.getId(), report);
        }
    }

    /// Sends the task the snapshot of each constraint once it is terminal.
    private void subscribeRuntimeConstraints(RuntimeConstraintService service, Set<RuntimeConstraintId> constraintIds)
    {
        Set<RuntimeConstraintId> added = constraintIds.stream()
                .filter(subscribedRuntimeConstraints::add)
                .collect(toImmutableSet());
        if (!added.isEmpty()) {
            service.registerRuntimeConstraintConsumer(taskId, added, this::addRuntimeConstraintSnapshots);
        }
    }

    private RuntimeConstraintSnapshotReference toReference(RuntimeConstraintSnapshot snapshot)
    {
        if (snapshot.state() != FINAL) {
            return RuntimeConstraintSnapshotReference.terminal(snapshot);
        }
        // a payload the coordinator cannot serve lets every row pass
        return runtimeConstraintPayloadStore.publish(session.getQueryId(), snapshot)
                .orElseGet(() -> RuntimeConstraintSnapshotReference.terminal(
                        RuntimeConstraintSnapshot.terminal(snapshot.constraintId(), snapshot.generation(), snapshot.version(), DISABLED)));
    }

    private synchronized void updateSplitQueueSpace()
    {
        // Must check whether the unacknowledged split count threshold is reached even without listeners registered yet
        splitQueueHasSpace = getUnacknowledgedPartitionedSplitCount() < maxUnacknowledgedSplits &&
                (whenSplitQueueHasSpaceThreshold.isEmpty() || getQueuedPartitionedSplitsWeight() < whenSplitQueueHasSpaceThreshold.orElseThrow());
        // Only trigger notifications if a listener might be registered
        if (splitQueueHasSpace && whenSplitQueueHasSpaceThreshold.isPresent()) {
            whenSplitQueueHasSpace.complete(null, executor);
        }
    }

    private synchronized void processTaskUpdate(TaskInfo newValue, List<SplitAssignment> splitAssignments)
    {
        taskStatusFetcher.updateTaskStatus(newValue.taskStatus());
        taskInfoFetcher.updateTaskInfoFromTaskUpdate(newValue);

        // remove acknowledged splits, which frees memory
        for (SplitAssignment assignment : splitAssignments) {
            PlanNodeId planNodeId = assignment.getPlanNodeId();
            boolean isPartitionedSource = planFragment.isPartitionedSources(planNodeId);
            int removed = 0;
            long removedWeight = 0;
            for (ScheduledSplit split : assignment.getSplits()) {
                if (pendingSplits.remove(planNodeId, split)) {
                    if (isPartitionedSource) {
                        removed++;
                        removedWeight = addExact(removedWeight, split.split().getSplitWeight().getRawValue());
                    }
                }
            }
            if (assignment.isNoMoreSplits()) {
                noMoreSplits.put(planNodeId, false);
            }
            if (isPartitionedSource) {
                pendingSourceSplitCount -= removed;
                pendingSourceSplitsWeight -= removedWeight;
            }
        }

        // increment pendingRequestsCounter by 1 when there are still pending splits
        if (pendingSourceSplitCount > 0) {
            pendingRequestsCounter.incrementAndGet();
        }

        // Update node level split tracker before split queue space to ensure it's up to date before waking up the scheduler
        partitionedSplitCountTracker.setPartitionedSplits(getPartitionedSplitsInfo());
        updateSplitQueueSpace();
    }

    private void updateTaskInfo(TaskInfo taskInfo)
    {
        taskStatusFetcher.updateTaskStatus(taskInfo.taskStatus());
        taskInfoFetcher.updateTaskInfo(taskInfo);
    }

    private void scheduleUpdate()
    {
        executor.execute(this::sendUpdate);
    }

    private void triggerUpdate()
    {
        if (!started.get()) {
            // task has not started yet
            return;
        }
        if (pendingRequestsCounter.getAndIncrement() == 0) {
            // schedule update if this is the first update requested
            scheduleUpdate();
        }
    }

    /**
     * Adaptively adjust batch size to meet expected request size:
     * If requestSize is not equal to expectedSize, this function will try to estimate and adjust the batch size proportionally based on
     * current nums of splits and size of request.
     */
    @VisibleForTesting
    boolean adjustSplitBatchSize(List<SplitAssignment> splitAssignments, long requestSize, int currentSplitBatchSize)
    {
        if ((requestSize > maxRequestSizeInBytes && currentSplitBatchSize > guaranteedSplitsPerRequest) || (requestSize < maxRequestSizeInBytes && currentSplitBatchSize < maxUnacknowledgedSplits)) {
            int newSplitBatchSize = currentSplitBatchSize;
            int numSplits = 0;
            for (SplitAssignment splitAssignment : splitAssignments) {
                // Adjustment applies only to partitioned sources.
                if (planFragment.isPartitionedSources(splitAssignment.getPlanNodeId())) {
                    numSplits = splitAssignment.getSplits().size();
                    break;
                }
            }
            if (numSplits != 0) {
                newSplitBatchSize = clamp((numSplits * (maxRequestSizeInBytes - requestSizeHeadroomInBytes)) / requestSize, guaranteedSplitsPerRequest, maxUnacknowledgedSplits);
            }
            if (newSplitBatchSize != currentSplitBatchSize) {
                log.debug("%s - Split batch size changed: prevSize=%s, newSize=%s", taskId, currentSplitBatchSize, newSplitBatchSize);
                splitBatchSize.set(newSplitBatchSize);
            }
            // abandon current request and reschedule update if size of request body exceeds requestSizeLimit and splitBatchSize is updated
            if (numSplits > newSplitBatchSize && requestSize > maxRequestSizeInBytes) {
                log.debug(
                        "%s - current taskUpdateRequestJson exceeded limit: %d, currentSplitBatchSize: %d, newSplitBatchSize: %d",
                        taskId,
                        requestSize,
                        currentSplitBatchSize,
                        newSplitBatchSize);
                return true; // reschedule needed
            }
        }
        return false;
    }

    private void sendUpdate()
    {
        try {
            sendUpdateInternal();
        }
        catch (Throwable e) {
            fatalUnacknowledgedFailure(new TrinoException(GENERIC_INTERNAL_ERROR, "unexpected error calling sendUpdate()", e));
        }
    }

    private void sendUpdateInternal()
    {
        TaskStatus taskStatus = getTaskStatus();
        // don't update if the task is already finishing or finished, or if we have sent a termination command
        if (taskStatus.state().isTerminatingOrDone() || terminating.get()) {
            return;
        }
        checkState(started.get());

        int currentPendingRequestsCounter = pendingRequestsCounter.get();
        checkState(currentPendingRequestsCounter > 0, "sendUpdate shouldn't be called without pending requests");

        // if throttled due to error, asynchronously wait for timeout and try again
        ListenableFuture<Void> errorRateLimit = updateErrorTracker.acquireRequestPermit();
        if (!errorRateLimit.isDone()) {
            errorRateLimit.addListener(this::sendUpdate, executor);
            return;
        }

        int currentSplitBatchSize = splitBatchSize.get();
        List<SplitAssignment> splitAssignments = getSplitAssignments(currentSplitBatchSize);
        VersionedDynamicFilterDomains dynamicFilterDomains = outboundDynamicFiltersCollector.acknowledgeAndGetNewDomains(sentDynamicFiltersVersion.get());
        Optional<Batch<RuntimeConstraintSnapshotReference>> runtimeConstraintBatch = outboundRuntimeConstraints.map(outbound -> {
            outbound.acknowledge(taskStatus.runtimeConstraintUpdateAcknowledgement());
            return outbound.getPendingBatch(Long.MAX_VALUE, MAX_RUNTIME_CONSTRAINTS_PER_UPDATE);
        });
        Optional<RuntimeConstraintUpdateBatch> runtimeConstraintUpdates = runtimeConstraintBatch
                .filter(batch -> !batch.values().isEmpty())
                .map(batch -> new RuntimeConstraintUpdateBatch(
                        RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION,
                        batch.sequence(),
                        outboundRuntimeConstraints.orElseThrow().getGeneration(),
                        batch.values()));

        List<RuntimeConstraintRequest> runtimeConstraintWiringRequests;
        synchronized (pendingRuntimeConstraintWiringRequests) {
            runtimeConstraintWiringRequests = ImmutableList.copyOf(pendingRuntimeConstraintWiringRequests);
        }
        Optional<SaltedKeys> newSaltedKeys = Optional.ofNullable(saltedKeys.get())
                .filter(keys -> keys.version() > sentSaltedKeysVersion.get());

        Optional<InitialState> initialState = sendPlan.get() ?
                Optional.of(new InitialState(
                        sessionRepresentation,
                        session.getIdentity().getExtraCredentials(),
                        session.getExchangeEncryptionKey(),
                        stageSpan,
                        planFragment,
                        tableCredentials)) :
                Optional.empty();
        OutputBuffers currentOutputBuffers = outputBuffers.get();
        boolean includeOutputBuffers = initialState.isPresent() || currentOutputBuffers.getVersion() != acknowledgedOutputBuffersVersion.get();

        TaskUpdateRequest updateRequest = new TaskUpdateRequest(
                initialState,
                splitAssignments,
                includeOutputBuffers ? Optional.of(currentOutputBuffers) : Optional.empty(),
                dynamicFilterDomains.getDynamicFilterDomains(),
                newSaltedKeys,
                speculative.get(),
                runtimeConstraintWiringRequests,
                runtimeConstraintUpdates,
                runtimeConstraintFetcher.map(RuntimeConstraintFetcher::getSequence).orElse(0L));
        byte[] taskUpdateRequestJson = taskUpdateRequestCodec.toJsonBytes(updateRequest);

        // try to adjust batch size to meet expected request size
        if (adaptiveUpdateRequestSizeEnabled && adjustSplitBatchSize(splitAssignments, taskUpdateRequestJson.length, currentSplitBatchSize)) {
            scheduleUpdate();
            return;
        }

        if (initialState.isPresent()) {
            stats.updateWithPlanBytes(taskUpdateRequestJson.length);
        }
        if (!dynamicFilterDomains.getDynamicFilterDomains().isEmpty()) {
            stats.updateWithDynamicFilterBytes(taskUpdateRequestJson.length);
        }

        HttpUriBuilder uriBuilder = getHttpUriBuilder(taskStatus);
        String nodeInstanceId = nodeInstance.nodeInstanceId();
        Request request = preparePost()
                .setUri(uriBuilder.build())
                .setHeader(CONTENT_TYPE, MediaType.JSON_UTF_8.toString())
                .setHeader(TRINO_NODE_INSTANCE_ID_HEADER, nodeInstanceId)
                .setBodyGenerator(createStaticBodyGenerator(taskUpdateRequestJson))
                .setSpanBuilder(createSpanBuilder("task-update", span))
                .build();

        ListenableFuture<JsonResponse<TaskInfo>> future;
        synchronized (this) {
            if (getTaskStatus().state().isTerminatingOrDone() || terminating.get()) {
                return;
            }
            updateErrorTracker.startRequest();
            future = httpClient.executeAsync(request, createTaskResponseHandler(taskInfoCodec));
            checkState(currentRequest.getAndSet(future) == null, "There should be no previous request running");
        }

        Futures.addCallback(
                future,
                new SimpleHttpResponseHandler<>(
                        new UpdateResponseHandler(
                                splitAssignments,
                                dynamicFilterDomains.getVersion(),
                                newSaltedKeys.map(SaltedKeys::version),
                                runtimeConstraintBatch.map(Batch::hasMore).orElse(false),
                                currentOutputBuffers.getVersion(),
                                System.nanoTime(),
                                currentPendingRequestsCounter),
                        request.getUri(),
                        mismatch -> nodeInstance.redirectTaskUpdate(mismatch.actualNodeInstanceId()),
                        stats),
                executor);
    }

    private synchronized List<SplitAssignment> getSplitAssignments(int currentSplitBatchSize)
    {
        return Stream.concat(planFragment.getPartitionedSourceNodes().stream(), planFragment.getRemoteSourceNodes().stream())
                .filter(Objects::nonNull)
                .map(PlanNode::getId)
                .map(planNodeId -> getSplitAssignment(planNodeId, currentSplitBatchSize))
                .filter(Objects::nonNull)
                .collect(toImmutableList());
    }

    private synchronized SplitAssignment getSplitAssignment(PlanNodeId planNodeId, int currentSplitBatchSize)
    {
        Set<ScheduledSplit> splits = pendingSplits.get(planNodeId);
        boolean pendingNoMoreSplits = Boolean.TRUE.equals(this.noMoreSplits.get(planNodeId));
        boolean noMoreSplits = this.noMoreSplits.containsKey(planNodeId);

        // limit the number of splits only for a partitioned source
        if (planFragment.isPartitionedSources(planNodeId) && currentSplitBatchSize < splits.size()) {
            log.debug("%s - Splits are limited by splitBatchSize: splitBatchSize=%s, splits=%s, planNodeId=%s", taskId, currentSplitBatchSize, splits.size(), planNodeId);
            splits = splits.stream()
                    .sorted(Comparator.comparingLong(ScheduledSplit::sequenceId))
                    .limit(currentSplitBatchSize)
                    .collect(Collectors.toCollection(LinkedHashSet::new));
            // if not last batch, we need to defer setting no more splits
            noMoreSplits = false;
        }

        SplitAssignment assignment = null;
        if (!splits.isEmpty() || pendingNoMoreSplits) {
            assignment = new SplitAssignment(planNodeId, splits, noMoreSplits);
        }
        return assignment;
    }

    @Override
    public void abort()
    {
        // Only trigger abort commands if we aren't already canceling or failing the task remotely
        if (!terminating.compareAndSet(false, true)) {
            return;
        }

        synchronized (this) {
            try (SetThreadName _ = new SetThreadName("HttpRemoteTask-" + taskId)) {
                TaskStatus taskStatus = beginTermination();
                if (!taskStatus.state().isTerminatingOrDone()) {
                    scheduleAsyncCleanupRequest(CleanupAction.ABORT, true);
                }
            }
        }
    }

    @Override
    public void cancel()
    {
        // Only cancel the task if we aren't already attempting to abort or fail the task remotely
        if (!terminating.compareAndSet(false, true)) {
            return;
        }

        synchronized (this) {
            try (SetThreadName _ = new SetThreadName("HttpRemoteTask-" + taskId)) {
                TaskStatus taskStatus = beginTermination();
                if (!taskStatus.state().isTerminatingOrDone()) {
                    scheduleAsyncCleanupRequest(CleanupAction.CANCEL, false);
                }
            }
        }
    }

    private synchronized TaskStatus beginTermination()
    {
        TaskStatus taskStatus = getTaskStatus();
        if (!taskStatus.state().isDone()) {
            stopRequestsForTermination(taskStatus.state());
            startTerminationTimer();
        }
        return taskStatus;
    }

    private synchronized void stopRequestsForTermination(TaskState state)
    {
        cancelCurrentUpdateRequest();
        dynamicFiltersFetcher.stop();
        runtimeConstraintFetcher.ifPresent(RuntimeConstraintFetcher::stop);
        if (!state.isTerminatingOrDone()) {
            taskStatusFetcher.stop();
            taskInfoFetcher.stop();
        }
    }

    private synchronized void cancelCurrentUpdateRequest()
    {
        Future<?> request = currentRequest.getAndSet(null);
        if (request != null) {
            request.cancel(true);
        }
    }

    private synchronized void resumePollingForTermination()
    {
        if (!started.get()) {
            return;
        }
        TaskState statusState = getTaskStatus().state();
        if (statusState.isTerminating()) {
            taskStatusFetcher.start();
            taskInfoFetcher.start();
        }
        else if (statusState.isDone() && !getTaskInfo().taskStatus().state().isDone()) {
            taskInfoFetcher.start();
        }
    }

    private void cleanUpTask(TaskState taskState)
    {
        checkState(taskState.isTerminatingOrDone(), "attempt to clean up a task that is not terminating or done: %s", taskState);

        // clear pending splits to free memory
        synchronized (this) {
            pendingSplits.clear();
            pendingSourceSplitCount = 0;
            pendingSourceSplitsWeight = 0;
            partitionedSplitCountTracker.setPartitionedSplits(getPartitionedSplitsInfo());
            splitQueueHasSpace = true;
            whenSplitQueueHasSpace.complete(null, executor);
        }

        // clear pending outbound dynamic filters and runtime constraints to free memory
        outboundDynamicFiltersCollector.acknowledge(Long.MAX_VALUE);
        outboundRuntimeConstraints.ifPresent(outbound -> outbound.acknowledge(Long.MAX_VALUE));
        synchronized (pendingRuntimeConstraintWiringRequests) {
            pendingRuntimeConstraintWiringRequests.clear();
        }
        if (taskState == FINISHED) {
            // Restart in case failRemotely stopped the fetcher before learning the worker had already finished
            dynamicFiltersFetcher.start();
            runtimeConstraintFetcher.ifPresent(RuntimeConstraintFetcher::start);
        }
        else {
            dynamicFiltersFetcher.stop();
            // nothing reads the contributions of a task that did not finish, and the worker releases them itself
            runtimeConstraintFetcher.ifPresent(RuntimeConstraintFetcher::stop);
        }

        if (taskState.isDone()) {
            taskStatusFetcher.stop();
            outputSkewListener = _ -> {};
            cancelCurrentUpdateRequest();
            resumePollingForTermination();

            // The remote task is likely to get a delete from the PageBufferClient first.
            // We send an additional delete anyway to get the final TaskInfo
            scheduleAsyncCleanupRequest(CleanupAction.CLEANUP, true);
        }
        else {
            // Worker acknowledged a terminating state; resume status and info polling until termination completes
            resumePollingForTermination();
            startTerminationTimer();
        }
    }

    private void startTerminationTimer()
    {
        if (getTaskStatus().state().isDone() && getTaskInfo().taskStatus().state().isDone()) {
            return;
        }
        long terminationStartedNanos = this.terminationStartedNanos.get();
        if (terminationStartedNanos == 0) {
            long currentTimeNanos = System.nanoTime();
            // If reported time is exactly 0, increase it by 1 nanosecond so that "0" can be treated as "not set"
            if (currentTimeNanos == 0) {
                currentTimeNanos = 1;
            }
            if (this.terminationStartedNanos.compareAndSet(0, currentTimeNanos)) {
                try {
                    ScheduledFuture<?> timerFuture = errorScheduledExecutor.schedule(this::checkTerminationTimeout, taskTerminationTimeout.roundTo(NANOSECONDS), NANOSECONDS);
                    terminationTimerFuture.set(timerFuture);
                    if (getTaskStatus().state().isDone() && getTaskInfo().taskStatus().state().isDone()) {
                        cancelTerminationTimer();
                    }
                }
                catch (RejectedExecutionException e) {
                    log.debug(e, "Unable to schedule termination timer for task %s", taskId);
                }
            }
        }
        else {
            Duration terminatingTime = nanosSince(terminationStartedNanos);
            if (terminatingTime.compareTo(taskTerminationTimeout) >= 0) {
                checkTerminationTimeout();
            }
        }
    }

    private void cancelTerminationTimer()
    {
        ScheduledFuture<?> timerFuture = terminationTimerFuture.getAndSet(null);
        if (timerFuture != null) {
            timerFuture.cancel(false);
        }
    }

    private synchronized void checkTerminationTimeout()
    {
        terminationTimerFuture.set(null);
        TaskState state = getTaskStatus().state();
        if (!state.isDone()) {
            fatalUnacknowledgedFailure(new TrinoException(REMOTE_TASK_ERROR, format("Task %s failed to terminate after %s, last known state: %s", taskId, taskTerminationTimeout, state)));
            // the worker never reported a final state, so final task info will not arrive from it
            forceFinalizationUsingTaskStatus();
        }
        else if (!getTaskInfo().taskStatus().state().isDone()) {
            // status was finalized locally (for example failLocallyImmediately), but the worker never reported final task info
            forceFinalizationUsingTaskStatus();
        }
    }

    private enum CleanupAction
    {
        CANCEL("cancel", false),
        ABORT("abort", false),
        FAIL("fail", false),
        CLEANUP("cleanup", true);

        private final String description;
        private final boolean finalCleanup;

        CleanupAction(String description, boolean finalCleanup)
        {
            this.description = requireNonNull(description, "description is null");
            this.finalCleanup = finalCleanup;
        }

        public String description()
        {
            return description;
        }

        public boolean isFinalCleanup()
        {
            return finalCleanup;
        }
    }

    private void scheduleAsyncCleanupRequest(CleanupAction action, boolean abort)
    {
        scheduleAsyncCleanupRequest(action, () -> buildDeleteTaskRequest(abort));
    }

    private void scheduleAsyncCleanupRequest(CleanupAction action, FailTaskRequest failTaskRequest)
    {
        scheduleAsyncCleanupRequest(action, () -> buildFailTaskRequest(failTaskRequest));
    }

    private void scheduleAsyncCleanupRequest(CleanupAction action, Supplier<Request> remoteRequestSupplier)
    {
        // Only allow a single final cleanup request
        if (action.isFinalCleanup() && !finalCleanupScheduled.compareAndSet(false, true)) {
            return;
        }

        Request request = remoteRequestSupplier.get();
        doScheduleAsyncCleanupRequest(new Backoff(maxErrorDuration), request, action);
    }

    private boolean shouldStopCleanupRetry(CleanupAction action)
    {
        boolean remoteTaskFinalized = taskStatusFetcher.isRemoteTaskDone() && getTaskInfo().taskStatus().state().isDone();
        boolean supersededByFinalCleanup = !action.isFinalCleanup() && finalCleanupScheduled.get();
        return remoteTaskFinalized || supersededByFinalCleanup;
    }

    private Request buildDeleteTaskRequest(boolean abort)
    {
        HttpUriBuilder uriBuilder = getHttpUriBuilder(getTaskStatus()).addParameter("abort", "" + abort);
        return prepareDelete()
                .setUri(uriBuilder.build())
                .setHeader(TRINO_NODE_INSTANCE_ID_HEADER, nodeInstance.nodeInstanceId())
                .setSpanBuilder(createSpanBuilder("task-delete", span))
                .build();
    }

    private Request buildFailTaskRequest(FailTaskRequest failTaskRequest)
    {
        HttpUriBuilder uriBuilder = getHttpUriBuilder(getTaskStatus());
        uriBuilder = uriBuilder.appendPath("fail");
        return preparePost()
                .setUri(uriBuilder.build())
                .setHeader(CONTENT_TYPE, MediaType.JSON_UTF_8.toString())
                .setHeader(TRINO_NODE_INSTANCE_ID_HEADER, nodeInstance.nodeInstanceId())
                .setBodyGenerator(createStaticBodyGenerator(failTaskRequestCodec.toJsonBytes(failTaskRequest)))
                .setSpanBuilder(createSpanBuilder("task-fail", span))
                .build();
    }

    private void doScheduleAsyncCleanupRequest(Backoff cleanupBackoff, Request request, CleanupAction action)
    {
        if (shouldStopCleanupRetry(action)) {
            return;
        }
        Futures.addCallback(httpClient.executeAsync(request, createTaskResponseHandler(taskInfoCodec)), new FutureCallback<>()
        {
            @Override
            public void onSuccess(JsonResponse<TaskInfo> result)
            {
                if (result.getStatusCode() == PRECONDITION_FAILED.code()) {
                    Optional<String> actualNodeInstanceId = result.getHeader(TRINO_NODE_INSTANCE_ID_HEADER);
                    if (actualNodeInstanceId.isPresent() && !actualNodeInstanceId.get().equals(request.getHeader(TRINO_NODE_INSTANCE_ID_HEADER))) {
                        if (!action.isFinalCleanup()) {
                            nodeInstance.redirectCleanup(actualNodeInstanceId.get());
                        }
                        // Clean up the task on the restarted instance too, so it never runs there and redirected readers learn it is gone
                        Request redirectedRequest = Request.Builder.fromRequest(request)
                                .setHeader(TRINO_NODE_INSTANCE_ID_HEADER, actualNodeInstanceId.get())
                                .build();
                        doScheduleAsyncCleanupRequest(cleanupBackoff, redirectedRequest, action);
                        return;
                    }
                    // The worker has been restarted, so the task is gone and there is nothing to clean up
                    taskStatusFetcher.markRemoteTaskGone();
                    fatalUnacknowledgedFailure(new TrinoException(REMOTE_TASK_MISMATCH, format("%s (%s)", REMOTE_TASK_MISMATCH_ERROR, fromUri(request.getUri()))));
                    return;
                }
                if (result.getStatusCode() != OK.code()) {
                    onFailure(exceptionForErrorCode(result, request.getUri()));
                    return;
                }

                try {
                    if (!result.hasValue()) {
                        throw new IllegalArgumentException("TaskInfo result did not contain JSON payload", result.getException());
                    }
                    TaskInfo remoteTaskInfo = result.getValue();
                    synchronized (HttpRemoteTask.this) {
                        taskStatusFetcher.recordRemoteTaskStatus(remoteTaskInfo.taskStatus());
                        updateTaskInfo(remoteTaskInfo);
                    }
                }
                catch (Throwable e) {
                    log.error(e, "Error in async cleanup on %s for %s", action.description(), request.getUri());
                    throw e;
                }
                finally {
                    // if cleanup operation has not at least started task termination, mark the task failed
                    TaskState taskState = getTaskInfo().taskStatus().state();
                    if (!taskState.isTerminatingOrDone()) {
                        fatalAsyncCleanupFailure(new TrinoTransportException(REMOTE_TASK_ERROR, fromUri(request.getUri()), format("Unable to %s task at %s, last known state was: %s", action.description(), request.getUri(), taskState)));
                    }
                }
            }

            private static RuntimeException exceptionForErrorCode(JsonResponse<TaskInfo> result, URI uri)
            {
                return switch (result.getStatusCode()) {
                    case HTTP_UNAVAILABLE -> new RetryableResponseException(SERVICE_UNAVAILABLE, uri);
                    default -> new RuntimeException("Unexpected http status code " + result.getStatusCode());
                };
            }

            @Override
            @SuppressWarnings("FormatStringAnnotation") // we manipulate the format string and there's no way to make Error Prone accept the result
            public void onFailure(Throwable failure)
            {
                try {
                    if (shouldStopCleanupRetry(action)) {
                        return;
                    }

                    if (failure instanceof RejectedExecutionException && httpClient.isClosed()) {
                        String message = format("Unable to %s task at %s. HTTP client is closed.", action.description(), request.getUri());
                        if (getTaskInfo().taskStatus().state().isDone()) {
                            log.debug(failure, "%s", message);
                        }
                        else {
                            logError(failure, message);
                            fatalAsyncCleanupFailure(new TrinoTransportException(REMOTE_TASK_ERROR, fromUri(request.getUri()), message));
                        }
                        return;
                    }

                    // record failure
                    if (cleanupBackoff.failure()) {
                        String message = format("Unable to %s task at %s. Back off depleted.", action.description(), request.getUri());
                        if (getTaskInfo().taskStatus().state().isDone()) {
                            log.debug(failure, "%s", message);
                        }
                        else {
                            logError(failure, message);
                            fatalAsyncCleanupFailure(new TrinoTransportException(REMOTE_TASK_ERROR, fromUri(request.getUri()), message));
                        }
                        return;
                    }

                    // reschedule
                    long delayNanos = cleanupBackoff.getBackoffDelayNanos();
                    if (delayNanos == 0) {
                        doScheduleAsyncCleanupRequest(cleanupBackoff, request, action);
                    }
                    else {
                        errorScheduledExecutor.schedule(() -> doScheduleAsyncCleanupRequest(cleanupBackoff, request, action), delayNanos, NANOSECONDS);
                    }
                }
                catch (Throwable t) {
                    log.error(t, "Error handling failure of async cleanup on %s for %s", action.description(), request.getUri());
                    throw t;
                }
            }

            private void fatalAsyncCleanupFailure(TrinoTransportException cause)
            {
                synchronized (HttpRemoteTask.this) {
                    try (SetThreadName _ = new SetThreadName("HttpRemoteTask-" + taskId)) {
                        TaskStatus taskStatus = getTaskStatus();
                        if (taskStatus.state().isDone()) {
                            log.warn("Task %s already in terminal state %s; cannot overwrite with FAILED due to %s",
                                    taskStatus.taskId(),
                                    taskStatus.state(),
                                    cause);
                        }
                        else {
                            List<ExecutionFailureInfo> failures = ImmutableList.<ExecutionFailureInfo>builderWithExpectedSize(taskStatus.failures().size() + 1)
                                    .add(toFailure(cause))
                                    .addAll(taskStatus.failures())
                                    .build();
                            taskStatus = failWith(taskStatus, FAILED, failures);
                        }
                        updateTaskInfo(getTaskInfo().withTaskStatus(taskStatus));
                    }
                    catch (Throwable t) {
                        log.error(t, "Error marking task %s as failed due to %s", taskId, cause);
                        throw t;
                    }
                }
            }
        }, executor);
    }

    /**
     * Move the task directly to the failed state if there was a failure in this task
     */
    private synchronized void fatalUnacknowledgedFailure(Throwable cause)
    {
        try (SetThreadName _ = new SetThreadName("HttpRemoteTask-" + taskId)) {
            TaskStatus taskStatus = getTaskStatus();
            if (!taskStatus.state().isDone()) {
                // Update the taskInfo with the new taskStatus.

                // Generally, we send a cleanup request to the worker, and update the TaskInfo on
                // the coordinator based on what we fetched from the worker. If we somehow cannot
                // get the cleanup request to the worker, the TaskInfo that we fetch for the worker
                // likely will not say the task is done however many times we try. In this case,
                // we have to set the local query info directly so that we stop trying to fetch
                // updated TaskInfo from the worker. This way, the task on the worker eventually
                // expires due to lack of activity.
                List<ExecutionFailureInfo> failures = ImmutableList.<ExecutionFailureInfo>builderWithExpectedSize(taskStatus.failures().size() + 1)
                        .add(toFailure(cause))
                        .addAll(taskStatus.failures())
                        .build();
                taskStatus = failWith(taskStatus, FAILED, failures);
                if (cause instanceof TrinoTransportException) {
                    // Since this TaskInfo is updated in the client without having received them from the
                    // worker, the stats may not reflect the actual final stats had we been able to reach the worker
                    // to get them.
                    updateTaskInfo(getTaskInfo().withTaskStatus(taskStatus));
                }
                else {
                    // Let the status callbacks trigger the cleanup command remotely after switching states
                    taskStatusFetcher.updateTaskStatus(taskStatus);
                }
            }
            else {
                // Even though state in taskStatus is Done already it could not be the case for task info.
                // We could have received valid response from taskStatusFetcher just before the worker went
                // down, but taskInfoFetcher still holds old state.
                // Update taskInfo so task is not stuck in FTE execution mode which depends on final task info
                // being delivered.
                updateTaskInfo(getTaskInfo().withTaskStatus(taskStatus));
            }
        }
    }

    /**
     * Trigger remote task failure. Task status transitions once the remote node responds or the termination timeout expires.
     */
    @Override
    public void failRemotely(Throwable cause)
    {
        if (!terminating.compareAndSet(false, true)) {
            return;
        }

        synchronized (this) {
            try (SetThreadName _ = new SetThreadName("HttpRemoteTask-" + taskId)) {
                TaskStatus taskStatus = beginTermination();
                if (!taskStatus.state().isTerminatingOrDone()) {
                    log.debug(cause, "Remote task %s failed with %s", taskStatus.self(), cause);
                    scheduleAsyncCleanupRequest(CleanupAction.FAIL, new FailTaskRequest(toFailure(cause)));
                }
            }
        }
    }

    @Override
    public void forceFinalizationUsingTaskStatus()
    {
        checkState(getTaskStatus().state().isDone(), "task status is not terminal");
        taskInfoFetcher.updateTaskInfo(getTaskInfo().withTaskStatus(getTaskStatus()));
    }

    @Override
    public void failLocallyImmediately(Throwable cause)
    {
        requireNonNull(cause, "cause is null");
        // Prevent concurrent abort commands after this point
        terminating.set(true);
        synchronized (this) {
            try (SetThreadName _ = new SetThreadName("HttpRemoteTask-" + taskId)) {
                TaskStatus taskStatus = getTaskStatus();
                if (!taskStatus.state().isDone()) {
                    cancelCurrentUpdateRequest();
                    dynamicFiltersFetcher.stop();
                    runtimeConstraintFetcher.ifPresent(RuntimeConstraintFetcher::stop);
                    taskStatusFetcher.stop();
                    startTerminationTimer();
                    // Record and force the task into a failed state immediately without waiting for the task to respond. A final cleanup
                    // command will be sent to the task, but will not await the response
                    List<ExecutionFailureInfo> failures = ImmutableList.<ExecutionFailureInfo>builderWithExpectedSize(taskStatus.failures().size() + 1)
                            .add(toFailure(cause))
                            .addAll(taskStatus.failures())
                            .build();
                    taskStatusFetcher.updateTaskStatus(failWith(taskStatus, FAILED, failures));
                }
            }
        }
    }

    private HttpUriBuilder getHttpUriBuilder(TaskStatus taskStatus)
    {
        HttpUriBuilder uriBuilder = uriBuilderFrom(taskStatus.self());
        if (summarizeTaskInfo) {
            uriBuilder.addParameter("summarize");
        }
        return uriBuilder;
    }

    private SpanBuilder createSpanBuilder(String name, Span parent)
    {
        return tracer.spanBuilder(name)
                .setParent(Context.current().with(parent))
                .setAttribute(TrinoAttributes.QUERY_ID, taskId.queryId().toString())
                .setAttribute(TrinoAttributes.STAGE_ID, taskId.stageId().toString())
                .setAttribute(TrinoAttributes.TASK_ID, taskId.toString());
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .addValue(getTaskInfo())
                .toString();
    }

    private class UpdateResponseHandler
            implements SimpleHttpResponseCallback<TaskInfo>
    {
        private final List<SplitAssignment> splitAssignments;
        private final long currentRequestDynamicFiltersVersion;
        private final Optional<Long> currentRequestSaltedKeysVersion;
        private final boolean runtimeConstraintsRemaining;
        private final long currentRequestOutputBuffersVersion;
        private final long currentRequestStartNanos;
        private final int currentPendingRequestsCounter;

        private UpdateResponseHandler(
                List<SplitAssignment> splitAssignments,
                long currentRequestDynamicFiltersVersion,
                Optional<Long> currentRequestSaltedKeysVersion,
                boolean runtimeConstraintsRemaining,
                long currentRequestOutputBuffersVersion,
                long currentRequestStartNanos,
                int currentPendingRequestsCounter)
        {
            this.splitAssignments = ImmutableList.copyOf(requireNonNull(splitAssignments, "splitAssignments is null"));
            this.currentRequestDynamicFiltersVersion = currentRequestDynamicFiltersVersion;
            this.currentRequestSaltedKeysVersion = requireNonNull(currentRequestSaltedKeysVersion, "currentRequestSaltedKeysVersion is null");
            this.runtimeConstraintsRemaining = runtimeConstraintsRemaining;
            this.currentRequestOutputBuffersVersion = currentRequestOutputBuffersVersion;
            this.currentRequestStartNanos = currentRequestStartNanos;
            this.currentPendingRequestsCounter = currentPendingRequestsCounter;
        }

        @Override
        public void success(TaskInfo value)
        {
            try (SetThreadName _ = new SetThreadName("UpdateResponseHandler-" + taskId)) {
                sentDynamicFiltersVersion.set(currentRequestDynamicFiltersVersion);
                // Remove dynamic filters which were successfully sent to free up memory
                outboundDynamicFiltersCollector.acknowledge(currentRequestDynamicFiltersVersion);
                currentRequestSaltedKeysVersion.ifPresent(sentSaltedKeysVersion::set);
                outboundRuntimeConstraints.ifPresent(outbound -> outbound.acknowledge(value.taskStatus().runtimeConstraintUpdateAcknowledgement()));
                sendPlan.set(value.needsPlan());
                if (!value.needsPlan()) {
                    acknowledgedOutputBuffersVersion.set(currentRequestOutputBuffersVersion);
                }
                currentRequest.set(null);
                updateStats();
                nodeInstance.taskUpdateSucceeded();
                updateErrorTracker.requestSucceeded();
                taskStatusFetcher.recordRemoteTaskStatus(value.taskStatus());
                processRuntimeConstraintWiring(value);
                processTaskUpdate(value, splitAssignments);
                if (pendingRequestsCounter.addAndGet(-currentPendingRequestsCounter) > 0) {
                    // schedule an update because triggerUpdate was called in the meantime
                    scheduleUpdate();
                }
                else if (runtimeConstraintsRemaining) {
                    // send the snapshots that did not fit this request
                    triggerUpdate();
                }
            }
        }

        @Override
        public void failed(Throwable cause)
        {
            try (SetThreadName _ = new SetThreadName("UpdateResponseHandler-" + taskId)) {
                try {
                    currentRequest.set(null);
                    updateStats();
                    nodeInstance.taskUpdateFailed(cause);

                    if (cause instanceof NodeInstanceMismatchException) {
                        // the task was redirected to the current instance of the worker, which is up
                        updateErrorTracker.requestSucceeded();
                    }
                    else if (!getTaskStatus().state().isDone()) {
                        // if task not already done, record error
                        updateErrorTracker.requestFailed(cause);
                    }

                    // on failure assume we need to update again
                    scheduleUpdate();
                }
                catch (Error e) {
                    fatalUnacknowledgedFailure(e);
                    throw e;
                }
                catch (RuntimeException e) {
                    fatalUnacknowledgedFailure(e);
                }
            }
        }

        @Override
        public void fatal(Throwable cause)
        {
            try (SetThreadName _ = new SetThreadName("UpdateResponseHandler-" + taskId)) {
                fatalUnacknowledgedFailure(cause);
            }
        }

        private void updateStats()
        {
            Duration requestRoundTrip = nanosSince(currentRequestStartNanos);
            stats.updateRoundTripMillis(requestRoundTrip.toMillis());
        }
    }
}
