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
package io.trino.server;

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.inject.Inject;
import io.airlift.concurrent.BoundedExecutor;
import io.airlift.http.server.HttpServerConfig;
import io.airlift.log.Logger;
import io.airlift.node.NodeInfo;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.stats.TimeStat;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.connector.CatalogHandle;
import io.trino.execution.FailureInjector;
import io.trino.execution.FailureInjector.InjectedFailure;
import io.trino.execution.JoinKeySalting.ExtractedKey;
import io.trino.execution.SqlTaskManager;
import io.trino.execution.SqlTaskManager.SqlTaskOutput;
import io.trino.execution.SqlTaskManager.SqlTaskWithResults;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.TaskInitialization;
import io.trino.execution.TaskStatus;
import io.trino.execution.buffer.BufferResult;
import io.trino.execution.buffer.ExchangeStreamProducer;
import io.trino.execution.buffer.ExchangeStreamStats;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.metadata.SessionPropertyManager;
import io.trino.server.security.ResourceSecurity;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.InternalServerErrorException;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.ServiceUnavailableException;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.container.CompletionCallback;
import jakarta.ws.rs.container.Suspended;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.Status;
import jakarta.ws.rs.core.StreamingOutput;
import jakarta.ws.rs.core.UriInfo;
import org.eclipse.jetty.ee11.servlet.ServletChannel;
import org.eclipse.jetty.ee11.servlet.ServletContextRequest;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeoutException;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.addTimeout;
import static io.airlift.jaxrs.AsyncResponseHandler.bindAsyncResponse;
import static io.trino.TrinoMediaTypes.TRINO_EXCHANGE_STREAM;
import static io.trino.TrinoMediaTypes.TRINO_PAGES;
import static io.trino.execution.JoinKeySalting.ExtractionStatus.NOT_READY;
import static io.trino.execution.buffer.BufferResult.emptyResults;
import static io.trino.execution.buffer.ExchangeStreamFrames.PROTOCOL_VERSION;
import static io.trino.server.AsyncResponseUtils.withFallbackAfterTimeout;
import static io.trino.server.InternalHeaders.TRINO_BUFFER_COMPLETE;
import static io.trino.server.InternalHeaders.TRINO_CURRENT_VERSION;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_IDLE_TIMEOUT_MILLIS;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_KEEPALIVE_INTERVAL_MILLIS;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_MAX_BATCH_BYTES;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_MAX_PAGE_BYTES;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_VERSION;
import static io.trino.server.InternalHeaders.TRINO_JOIN_KEY_STATUS;
import static io.trino.server.InternalHeaders.TRINO_MAX_SIZE;
import static io.trino.server.InternalHeaders.TRINO_MAX_WAIT;
import static io.trino.server.InternalHeaders.TRINO_NODE_INSTANCE_ID;
import static io.trino.server.InternalHeaders.TRINO_PAGE_NEXT_TOKEN;
import static io.trino.server.InternalHeaders.TRINO_PAGE_TOKEN;
import static io.trino.server.InternalHeaders.TRINO_RUNTIME_CONSTRAINT_SEQUENCE;
import static io.trino.server.InternalHeaders.TRINO_TASK_FAILED;
import static io.trino.server.InternalHeaders.TRINO_TASK_INSTANCE_ID;
import static io.trino.server.security.ResourceSecurity.AccessType.INTERNAL_ONLY;
import static jakarta.ws.rs.core.Response.status;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Manages tasks on this worker node
 */
@Path("/v1/task")
@ResourceSecurity(INTERNAL_ONLY)
public class TaskResource
{
    private static final Logger log = Logger.get(TaskResource.class);

    private static final Duration ADDITIONAL_WAIT_TIME = new Duration(5, SECONDS);
    public static final Duration DEFAULT_MAX_WAIT_TIME = new Duration(2, SECONDS);
    private static final Duration EXTRACT_JOIN_KEY_WAIT_TIME = new Duration(10, SECONDS);

    private final String nodeInstanceId;
    private final StartupStatus startupStatus;
    private final SqlTaskManager taskManager;
    private final SessionPropertyManager sessionPropertyManager;
    private final PagesInputStreamFactory pagesInputStreamFactory;
    private final Executor responseExecutor;
    private final ScheduledExecutorService timeoutExecutor;
    private final FailureInjector failureInjector;
    private final Duration http2StreamIdleTimeout;
    private final Duration idleTimeout;
    private final TimeStat readFromOutputBufferTime = new TimeStat();
    private final TimeStat resultsRequestTime = new TimeStat();
    private final ExchangeStreamStats exchangeStreamStats = new ExchangeStreamStats();

    @Inject
    public TaskResource(
            NodeInfo nodeInfo,
            StartupStatus startupStatus,
            SqlTaskManager taskManager,
            SessionPropertyManager sessionPropertyManager,
            PagesInputStreamFactory pagesInputStreamFactory,
            @ForAsyncHttp BoundedExecutor responseExecutor,
            @ForAsyncHttp ScheduledExecutorService timeoutExecutor,
            FailureInjector failureInjector,
            HttpServerConfig httpServerConfig)
    {
        this.nodeInstanceId = nodeInfo.getInstanceId();
        this.startupStatus = requireNonNull(startupStatus, "startupStatus is null");
        this.taskManager = requireNonNull(taskManager, "taskManager is null");
        this.sessionPropertyManager = requireNonNull(sessionPropertyManager, "sessionPropertyManager is null");
        this.pagesInputStreamFactory = requireNonNull(pagesInputStreamFactory, "pagesInputStreamFactory is null");
        this.responseExecutor = requireNonNull(responseExecutor, "responseExecutor is null");
        this.timeoutExecutor = requireNonNull(timeoutExecutor, "timeoutExecutor is null");
        this.failureInjector = requireNonNull(failureInjector, "failureInjector is null");
        this.http2StreamIdleTimeout = httpServerConfig.getHttp2StreamIdleTimeout();
        this.idleTimeout = httpServerConfig.getNetworkMaxIdleTime();
    }

    @GET
    @Produces(MediaType.APPLICATION_JSON)
    public List<TaskInfo> getAllTaskInfo(@Context UriInfo uriInfo)
    {
        return taskManager.getAllTaskInfo(shouldSummarize(uriInfo)).stream()
                .map(TaskInfo::pruneCheckpointSegments)
                .collect(toImmutableList());
    }

    @POST
    @Path("{taskId}")
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    public void createOrUpdateTask(
            @PathParam("taskId") TaskId taskId,
            TaskUpdateRequest taskUpdateRequest,
            @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId,
            @Context UriInfo uriInfo,
            @Suspended AsyncResponse asyncResponse)
    {
        requireNonNull(taskUpdateRequest, "taskUpdateRequest is null");
        failRequestIfNodeInstanceMismatch(expectedNodeInstanceId);
        if (failRequestIfInvalid(asyncResponse)) {
            return;
        }

        Optional<TaskInitialization> initialization = taskUpdateRequest.initialState()
                .map(initialState -> initialState.toTaskInitialization(sessionPropertyManager));
        Optional<String> traceToken = initialization.isPresent()
                ? initialization.get().session().getTraceToken()
                : taskManager.getTraceToken(taskId);

        if (injectFailure(traceToken, taskId, RequestType.CREATE_OR_UPDATE_TASK, asyncResponse)) {
            return;
        }

        TaskInfo taskInfo = taskManager.updateTask(
                initialization,
                taskId,
                taskUpdateRequest.splitAssignments(),
                taskUpdateRequest.outputIds(),
                taskUpdateRequest.dynamicFilterDomains(),
                taskUpdateRequest.saltedKeys(),
                taskUpdateRequest.speculative(),
                taskUpdateRequest.runtimeConstraintWiringRequests(),
                taskUpdateRequest.runtimeConstraintUpdates(),
                taskUpdateRequest.runtimeConstraintContributionAcknowledgement(),
                shouldSummarize(uriInfo));

        asyncResponse.resume(Response.ok().entity(taskInfo).build());
    }

    @GET
    @Path("{taskId}")
    @Produces(MediaType.APPLICATION_JSON)
    public void getTaskInfo(
            @PathParam("taskId") TaskId taskId,
            @HeaderParam(TRINO_CURRENT_VERSION) Long currentVersion,
            @HeaderParam(TRINO_MAX_WAIT) Duration maxWait,
            @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId,
            @Context UriInfo uriInfo,
            @Suspended AsyncResponse asyncResponse)
    {
        requireNonNull(taskId, "taskId is null");
        failRequestIfNodeInstanceMismatch(expectedNodeInstanceId);
        if (failRequestIfInvalid(asyncResponse)) {
            return;
        }

        if (injectFailure(taskManager.getTraceToken(taskId), taskId, RequestType.GET_TASK_INFO, asyncResponse)) {
            return;
        }

        boolean summarize = shouldSummarize(uriInfo);
        if (currentVersion == null || maxWait == null) {
            TaskInfo taskInfo = taskManager.getTaskInfo(taskId, summarize);
            if (expectedNodeInstanceId == null) {
                // Only the coordinator, which names the node instance, may learn the keys of a checkpoint. The web UI shows other responses.
                taskInfo = taskInfo.pruneCheckpointSegments();
            }
            asyncResponse.resume(taskInfo);
            return;
        }

        Duration waitTime = randomizeWaitTime(maxWait);
        ListenableFuture<TaskInfo> futureTaskInfo = taskManager.getTaskInfo(taskId, currentVersion, summarize);
        if (!futureTaskInfo.isDone()) {
            futureTaskInfo = addTimeout(
                    futureTaskInfo,
                    () -> taskManager.getTaskInfo(taskId, summarize),
                    waitTime,
                    timeoutExecutor);
        }

        ListenableFuture<Response> response = Futures.transform(futureTaskInfo, taskInfo -> Response.ok(taskInfo).build(), directExecutor());
        // For hard timeout, add an additional time to max wait for thread scheduling contention and GC
        Duration timeout = new Duration(waitTime.toMillis() + ADDITIONAL_WAIT_TIME.toMillis(), MILLISECONDS);
        bindAsyncResponse(asyncResponse, withFallbackAfterTimeout(response, timeout, () -> serviceUnavailable(timeout), timeoutExecutor), responseExecutor);
    }

    @GET
    @Path("{taskId}/status")
    @Produces(MediaType.APPLICATION_JSON)
    public void getTaskStatus(
            @PathParam("taskId") TaskId taskId,
            @HeaderParam(TRINO_CURRENT_VERSION) Long currentVersion,
            @HeaderParam(TRINO_MAX_WAIT) Duration maxWait,
            @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId,
            @Suspended AsyncResponse asyncResponse)
    {
        requireNonNull(taskId, "taskId is null");
        failRequestIfNodeInstanceMismatch(expectedNodeInstanceId);
        if (failRequestIfInvalid(asyncResponse)) {
            return;
        }

        if (injectFailure(taskManager.getTraceToken(taskId), taskId, RequestType.GET_TASK_STATUS, asyncResponse)) {
            return;
        }

        if (currentVersion == null || maxWait == null) {
            TaskStatus taskStatus = taskManager.getTaskStatus(taskId);
            asyncResponse.resume(taskStatus);
            return;
        }

        Duration waitTime = randomizeWaitTime(maxWait);
        // TODO: With current implementation, a newly completed driver group won't trigger immediate HTTP response,
        // leading to a slight delay of approx 1 second, which is not a major issue for any query that are heavy weight enough
        // to justify group-by-group execution. In order to fix this, REST endpoint /v1/{task}/status will need change.
        ListenableFuture<TaskStatus> futureTaskStatus = taskManager.getTaskStatus(taskId, currentVersion);
        if (!futureTaskStatus.isDone()) {
            futureTaskStatus = addTimeout(
                    futureTaskStatus,
                    () -> taskManager.getTaskStatus(taskId),
                    waitTime,
                    timeoutExecutor);
        }

        // For hard timeout, add an additional time to max wait for thread scheduling contention and GC
        Duration timeout = new Duration(waitTime.toMillis() + ADDITIONAL_WAIT_TIME.toMillis(), MILLISECONDS);

        ListenableFuture<Response> response = Futures.transform(futureTaskStatus, taskStatus -> Response.ok(taskStatus).build(), directExecutor());
        bindAsyncResponse(asyncResponse, withFallbackAfterTimeout(response, timeout, () -> serviceUnavailable(timeout), timeoutExecutor), responseExecutor);
    }

    @GET
    @Path("{taskId}/dynamicfilters")
    @Produces(MediaType.APPLICATION_JSON)
    public void acknowledgeAndGetNewDynamicFilterDomains(
            @PathParam("taskId") TaskId taskId,
            @HeaderParam(TRINO_CURRENT_VERSION) Long currentDynamicFiltersVersion,
            @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId,
            @Suspended AsyncResponse asyncResponse)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(currentDynamicFiltersVersion, "currentDynamicFiltersVersion is null");
        failRequestIfNodeInstanceMismatch(expectedNodeInstanceId);
        if (failRequestIfInvalid(asyncResponse)) {
            return;
        }

        if (injectFailure(taskManager.getTraceToken(taskId), taskId, RequestType.ACKNOWLEDGE_AND_GET_NEW_DYNAMIC_FILTER_DOMAINS, asyncResponse)) {
            return;
        }

        asyncResponse.resume(taskManager.acknowledgeAndGetNewDynamicFilterDomains(taskId, currentDynamicFiltersVersion));
    }

    @GET
    @Path("{taskId}/runtimeconstraints")
    @Produces(MediaType.APPLICATION_JSON)
    public void acknowledgeAndGetRuntimeConstraintContributions(
            @PathParam("taskId") TaskId taskId,
            @HeaderParam(TRINO_RUNTIME_CONSTRAINT_SEQUENCE) @DefaultValue("0") long currentRuntimeConstraintSequence,
            @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId,
            @Suspended AsyncResponse asyncResponse)
    {
        requireNonNull(taskId, "taskId is null");
        failRequestIfNodeInstanceMismatch(expectedNodeInstanceId);
        if (failRequestIfInvalid(asyncResponse)) {
            return;
        }

        if (injectFailure(taskManager.getTraceToken(taskId), taskId, RequestType.ACKNOWLEDGE_AND_GET_RUNTIME_CONSTRAINT_CONTRIBUTIONS, asyncResponse)) {
            return;
        }

        asyncResponse.resume(taskManager.acknowledgeAndGetRuntimeConstraintContributions(taskId, currentRuntimeConstraintSequence));
    }

    @DELETE
    @Path("{taskId}")
    @Produces(MediaType.APPLICATION_JSON)
    public TaskInfo deleteTask(
            @PathParam("taskId") TaskId taskId,
            @QueryParam("abort") @DefaultValue("true") boolean abort,
            @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId,
            @Context UriInfo uriInfo)
    {
        requireNonNull(taskId, "taskId is null");
        failRequestIfNodeInstanceMismatch(expectedNodeInstanceId);
        boolean summarize = shouldSummarize(uriInfo);
        if (abort) {
            return taskManager.abortTask(taskId, summarize);
        }
        return taskManager.cancelTask(taskId, summarize);
    }

    @POST
    @Path("{taskId}/fail")
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    public TaskInfo failTask(
            @PathParam("taskId") TaskId taskId,
            FailTaskRequest failTaskRequest,
            @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId,
            @Context UriInfo uriInfo)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(failTaskRequest, "failTaskRequest is null");
        failRequestIfNodeInstanceMismatch(expectedNodeInstanceId);
        return taskManager.failTask(taskId, failTaskRequest.getFailureInfo().toException(), shouldSummarize(uriInfo));
    }

    @GET
    @Path("{taskId}/results/{bufferId}/{token}")
    @Produces(TRINO_PAGES)
    public void getResults(
            @PathParam("taskId") TaskId taskId,
            @PathParam("bufferId") PipelinedOutputBuffers.OutputBufferId bufferId,
            @PathParam("token") long token,
            @HeaderParam(TRINO_MAX_SIZE) DataSize maxSize,
            @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId,
            @Suspended AsyncResponse asyncResponse)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(bufferId, "bufferId is null");
        failRequestIfNodeInstanceMismatch(expectedNodeInstanceId);

        if (injectFailure(taskManager.getTraceToken(taskId), taskId, RequestType.GET_RESULTS, asyncResponse)) {
            return;
        }

        long start = System.nanoTime();
        SqlTaskWithResults taskWithResults = taskManager.getTaskResults(taskId, bufferId, token, maxSize);
        ListenableFuture<BufferResult> bufferResultFuture = taskWithResults.getResultsFuture();
        BufferResult emptyBufferResults = emptyResults(taskWithResults.getTaskInstanceId(), token, false);

        Duration waitTime = randomizeWaitTime(DEFAULT_MAX_WAIT_TIME);
        if (!bufferResultFuture.isDone()) {
            bufferResultFuture = addTimeout(
                    bufferResultFuture,
                    () -> emptyBufferResults,
                    waitTime,
                    timeoutExecutor);
        }

        ListenableFuture<Response> responseFuture = Futures.transform(bufferResultFuture, results -> createBufferResultResponse(pagesInputStreamFactory, taskWithResults, results), directExecutor());

        asyncResponse.register((CompletionCallback) _ -> resultsRequestTime.add(Duration.nanosSince(start)));
        // For hard timeout, add an additional time to max wait for thread scheduling contention and GC
        Duration timeout = new Duration(waitTime.toMillis() + ADDITIONAL_WAIT_TIME.toMillis(), MILLISECONDS);
        bindAsyncResponse(
                asyncResponse,
                withFallbackAfterTimeout(responseFuture, timeout, () -> createBufferResultResponse(pagesInputStreamFactory, taskWithResults, emptyBufferResults), timeoutExecutor),
                responseExecutor);
        responseFuture.addListener(() -> readFromOutputBufferTime.add(Duration.nanosSince(start)), directExecutor());
    }

    @POST
    @Path("{taskId}/results/{bufferId}/stream")
    @Consumes(TRINO_EXCHANGE_STREAM)
    @Produces(TRINO_EXCHANGE_STREAM)
    public void streamResults(
            @PathParam("taskId") TaskId taskId,
            @PathParam("bufferId") PipelinedOutputBuffers.OutputBufferId bufferId,
            @HeaderParam(TRINO_PAGE_TOKEN) @DefaultValue("0") long resumeSequenceId,
            @HeaderParam(TRINO_EXCHANGE_STREAM_VERSION) Integer version,
            @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId,
            @HeaderParam(TRINO_EXCHANGE_STREAM_IDLE_TIMEOUT_MILLIS) Long clientIdleTimeoutMillis,
            @HeaderParam(TRINO_EXCHANGE_STREAM_MAX_PAGE_BYTES) Long maxPageBytes,
            @Context HttpServletRequest servletRequest,
            InputStream input,
            @Suspended AsyncResponse asyncResponse)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(bufferId, "bufferId is null");
        failRequestIfNodeInstanceMismatch(expectedNodeInstanceId);
        if (version == null) {
            throw badStreamRequest("Missing %s header".formatted(TRINO_EXCHANGE_STREAM_VERSION));
        }
        if (version != PROTOCOL_VERSION) {
            throw badStreamRequest("Exchange stream version %s in %s header is not supported, this node supports version %s".formatted(version, TRINO_EXCHANGE_STREAM_VERSION, PROTOCOL_VERSION));
        }
        // the client sends frames while the response streams, which an HTTP/1.1 connection or proxy may not carry
        if (!"HTTP/2.0".equals(servletRequest.getProtocol())) {
            throw streamRequestError(Status.HTTP_VERSION_NOT_SUPPORTED, "Exchange stream requires HTTP/2, which internal-communication.http2.enabled turns on, but the request uses %s".formatted(servletRequest.getProtocol()));
        }
        if (resumeSequenceId < 0) {
            throw badStreamRequest("Invalid exchange stream resume sequence id in %s header: %s".formatted(TRINO_PAGE_TOKEN, resumeSequenceId));
        }
        // a client without an idle timeout sends none
        if (clientIdleTimeoutMillis != null && clientIdleTimeoutMillis <= 0) {
            throw badStreamRequest("Invalid exchange stream idle timeout in %s header: %s ms".formatted(TRINO_EXCHANGE_STREAM_IDLE_TIMEOUT_MILLIS, clientIdleTimeoutMillis));
        }
        if (maxPageBytes == null) {
            throw badStreamRequest("Missing %s header".formatted(TRINO_EXCHANGE_STREAM_MAX_PAGE_BYTES));
        }
        if (maxPageBytes <= 0) {
            throw badStreamRequest("Invalid exchange stream max page size in %s header: %s bytes".formatted(TRINO_EXCHANGE_STREAM_MAX_PAGE_BYTES, maxPageBytes));
        }
        // a stuck reader must abort the response, which only the server's channel can do once the response is committed
        ServletChannel servletChannel = servletChannel(servletRequest);

        if (injectFailure(taskManager.getTraceToken(taskId), taskId, RequestType.GET_RESULTS, asyncResponse)) {
            return;
        }

        SqlTaskOutput taskOutput = taskManager.getTaskOutputForStream(taskId, bufferId);
        long keepAliveIntervalMillis = ExchangeStreamProducer.keepAliveIntervalMillis(
                clientIdleTimeoutMillis == null ? OptionalLong.empty() : OptionalLong.of(clientIdleTimeoutMillis),
                http2StreamIdleTimeout,
                idleTimeout);
        ExchangeStreamProducer producer = new ExchangeStreamProducer(
                taskOutput,
                resumeSequenceId,
                pagesInputStreamFactory.isDataIntegrityVerificationEnabled(),
                clientDone -> injectStreamFailure(taskId, clientDone),
                keepAliveIntervalMillis,
                maxPageBytes,
                exchangeStreamStats,
                failure -> {
                    // the channel resets the stream when the response completes, and serves no later request
                    servletChannel.abort(failure);
                    return servletChannel.isAborted();
                });
        asyncResponse.resume(Response.ok()
                .header(TRINO_TASK_INSTANCE_ID, taskOutput.getTaskInstanceId())
                .header(TRINO_EXCHANGE_STREAM_KEEPALIVE_INTERVAL_MILLIS, keepAliveIntervalMillis)
                .header(TRINO_EXCHANGE_STREAM_MAX_BATCH_BYTES, producer.getMaxBatchBytes())
                .type(TRINO_EXCHANGE_STREAM)
                .entity((StreamingOutput) output -> producer.serve(input, output))
                .build());
    }

    @GET
    @Path("{taskId}/results/{bufferId}/{token}/acknowledge")
    public Response acknowledgeResults(
            @PathParam("taskId") TaskId taskId,
            @PathParam("bufferId") PipelinedOutputBuffers.OutputBufferId bufferId,
            @PathParam("token") long token,
            @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(bufferId, "bufferId is null");
        failRequestIfNodeInstanceMismatch(expectedNodeInstanceId);

        taskManager.acknowledgeTaskResults(taskId, bufferId, token);
        return Response.ok().build();
    }

    @DELETE
    @Path("{taskId}/results/{bufferId}")
    public void destroyTaskResults(
            @PathParam("taskId") TaskId taskId,
            @PathParam("bufferId") PipelinedOutputBuffers.OutputBufferId bufferId,
            @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId,
            @Suspended AsyncResponse asyncResponse)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(bufferId, "bufferId is null");
        failRequestIfNodeInstanceMismatch(expectedNodeInstanceId);

        if (injectFailure(taskManager.getTraceToken(taskId), taskId, RequestType.DESTROY_RESULTS, asyncResponse)) {
            return;
        }

        taskManager.destroyTaskResults(taskId, bufferId);
        asyncResponse.resume(Response.noContent().build());
    }

    /**
     * Returns the build rows of a key as a serialized page, with the outcome in a header. A task or join that does not exist is not an error.
     */
    @POST
    @Path("{taskId}/join/{planNodeId}/extract-key")
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(TRINO_PAGES)
    public void extractJoinKey(
            @PathParam("taskId") TaskId taskId,
            @PathParam("planNodeId") PlanNodeId planNodeId,
            ExtractJoinKeyRequest request,
            @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId,
            @Suspended AsyncResponse asyncResponse)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(planNodeId, "planNodeId is null");
        requireNonNull(request, "request is null");
        failRequestIfNodeInstanceMismatch(expectedNodeInstanceId);
        if (failRequestIfInvalid(asyncResponse)) {
            return;
        }

        if (injectFailure(taskManager.getExistingTaskTraceToken(taskId), taskId, RequestType.EXTRACT_JOIN_KEY, asyncResponse)) {
            return;
        }

        ListenableFuture<ExtractedKey> extracted = taskManager.extractJoinKey(taskId, planNodeId, request.key(), request.keyOrder(), request.maxBytes());
        if (!extracted.isDone()) {
            extracted = addTimeout(extracted, () -> ExtractedKey.withoutRows(NOT_READY), EXTRACT_JOIN_KEY_WAIT_TIME, timeoutExecutor);
        }

        ListenableFuture<Response> response = Futures.transform(extracted, TaskResource::createExtractedKeyResponse, directExecutor());
        // For hard timeout, add an additional time to max wait for thread scheduling contention and GC
        Duration timeout = new Duration(EXTRACT_JOIN_KEY_WAIT_TIME.toMillis() + ADDITIONAL_WAIT_TIME.toMillis(), MILLISECONDS);
        bindAsyncResponse(
                asyncResponse,
                withFallbackAfterTimeout(response, timeout, () -> createExtractedKeyResponse(ExtractedKey.withoutRows(NOT_READY)), timeoutExecutor),
                responseExecutor);
    }

    /**
     * Installs the build rows of a key, as extract-key returned them.
     */
    @POST
    @Path("{taskId}/join/{planNodeId}/install-key")
    @Consumes(TRINO_PAGES)
    @Produces(MediaType.APPLICATION_JSON)
    public void installJoinKey(
            @PathParam("taskId") TaskId taskId,
            @PathParam("planNodeId") PlanNodeId planNodeId,
            byte[] rows,
            @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId,
            @Suspended AsyncResponse asyncResponse)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(planNodeId, "planNodeId is null");
        requireNonNull(rows, "rows is null");
        failRequestIfNodeInstanceMismatch(expectedNodeInstanceId);
        if (failRequestIfInvalid(asyncResponse)) {
            return;
        }

        if (injectFailure(taskManager.getExistingTaskTraceToken(taskId), taskId, RequestType.INSTALL_JOIN_KEY, asyncResponse)) {
            return;
        }

        asyncResponse.resume(new InstallJoinKeyResponse(taskManager.installJoinKey(taskId, planNodeId, Slices.wrappedBuffer(rows))));
    }

    @POST
    @Path("pruneCatalogs")
    @Consumes(MediaType.APPLICATION_JSON)
    public void pruneCatalogs(Set<CatalogHandle> catalogHandles)
    {
        taskManager.pruneCatalogs(catalogHandles);
    }

    private void failRequestIfNodeInstanceMismatch(String expectedNodeInstanceId)
    {
        // Task requests are addressed to a particular instance of the server. When the server is restarted, the tasks it was running
        // are gone. Reject the request, so that such a task is not silently re-created on demand and the caller learns about
        // the restart no matter how much it knew about the task before.
        if (expectedNodeInstanceId != null && !expectedNodeInstanceId.equals(nodeInstanceId)) {
            throw new WebApplicationException(status(Status.PRECONDITION_FAILED)
                    // lets the caller redirect the request when it knows the task never reached the previous instance
                    .header(TRINO_NODE_INSTANCE_ID, nodeInstanceId)
                    .type(MediaType.TEXT_PLAIN)
                    .entity("Request is addressed to node instance %s, but this is node instance %s".formatted(expectedNodeInstanceId, nodeInstanceId))
                    .build());
        }
    }

    private boolean failRequestIfInvalid(AsyncResponse asyncResponse)
    {
        if (!startupStatus.isStartupComplete()) {
            // When worker node is restarted after a crash, coordinator may be still unaware of the situation and may attempt to schedule tasks on it.
            // Ideally the coordinator should not schedule tasks on worker that is not ready, but in pipelined execution there is currently no way to move a task.
            // Accepting a request too early will likely lead to some failure and HTTP 500 (INTERNAL_SERVER_ERROR) response. The coordinator won't retry on this.
            // Send 503 (SERVICE_UNAVAILABLE) so that request is retried.
            asyncResponse.resume(new ServiceUnavailableException("The server is not fully started yet"));
            return true;
        }
        return false;
    }

    private boolean injectFailure(
            Optional<String> traceToken,
            TaskId taskId,
            RequestType requestType,
            AsyncResponse asyncResponse)
    {
        Optional<InjectedFailure> injectedFailure = getInjectedFailure(traceToken, taskId);
        if (injectedFailure.isEmpty()) {
            return false;
        }

        InjectedFailure failure = injectedFailure.get();
        Duration timeout = failureInjector.getRequestTimeout();
        switch (failure.getInjectedFailureType()) {
            case TASK_MANAGEMENT_REQUEST_FAILURE -> {
                if (requestType.isTaskManagement()) {
                    log.info("Failing %s request for task %s", requestType, taskId);
                    asyncResponse.resume(new InternalServerErrorException("Task %s failed".formatted(taskId)));
                    return true;
                }
            }
            case TASK_MANAGEMENT_REQUEST_TIMEOUT -> {
                if (requestType.isTaskManagement()) {
                    log.info("Timing out %s request for task %s", requestType, taskId);
                    asyncResponse.setTimeout(timeout.toMillis(), MILLISECONDS);
                    return true;
                }
            }
            case TASK_GET_RESULTS_REQUEST_FAILURE -> {
                if (!requestType.isTaskManagement()) {
                    log.info("Failing %s request for task %s", requestType, taskId);
                    asyncResponse.resume(new InternalServerErrorException("Task %s failed".formatted(taskId)));
                    return true;
                }
            }
            case TASK_GET_RESULTS_REQUEST_TIMEOUT -> {
                if (!requestType.isTaskManagement()) {
                    log.info("Timing out %s request for task %s", requestType, taskId);
                    asyncResponse.setTimeout(timeout.toMillis(), MILLISECONDS);
                    return true;
                }
            }
            case TASK_FAILURE -> {
                log.info("Injecting failure for task %s at %s", taskId, requestType);
                taskManager.failTask(taskId, injectedFailure.get().getTaskFailureException());
            }
            default -> throw new IllegalArgumentException("unexpected failure type: " + failure.getInjectedFailureType());
        }

        return false;
    }

    private Optional<InjectedFailure> getInjectedFailure(Optional<String> traceToken, TaskId taskId)
    {
        return traceToken.flatMap(token -> failureInjector.getInjectedFailure(
                token,
                taskId.stageId().id(),
                taskId.partitionId(),
                taskId.attemptId()));
    }

    /**
     * The server's channel of a request, found through its async context, since the request a resource
     * gets may be a proxy of it.
     */
    private static ServletChannel servletChannel(HttpServletRequest servletRequest)
    {
        return ServletContextRequest.getServletContextRequest(servletRequest.getAsyncContext().getRequest()).getServletChannel();
    }

    private static WebApplicationException badStreamRequest(String message)
    {
        return streamRequestError(Status.BAD_REQUEST, message);
    }

    private static WebApplicationException streamRequestError(Status status, String message)
    {
        return new WebApplicationException(status(status)
                .type(MediaType.TEXT_PLAIN)
                .entity(message)
                .build());
    }

    /**
     * Applies an injected results failure to an open exchange stream, before each page batch and before the completion.
     */
    private void injectStreamFailure(TaskId taskId, ListenableFuture<?> clientDone)
            throws IOException
    {
        Optional<InjectedFailure> injectedFailure = getInjectedFailure(taskManager.getTraceToken(taskId), taskId);
        if (injectedFailure.isEmpty()) {
            return;
        }

        InjectedFailure failure = injectedFailure.get();
        switch (failure.getInjectedFailureType()) {
            case TASK_MANAGEMENT_REQUEST_FAILURE, TASK_MANAGEMENT_REQUEST_TIMEOUT -> {}
            case TASK_GET_RESULTS_REQUEST_FAILURE -> {
                log.info("Failing %s stream for task %s", RequestType.GET_RESULTS, taskId);
                throw new IOException("Task %s failed".formatted(taskId));
            }
            case TASK_GET_RESULTS_REQUEST_TIMEOUT -> {
                log.info("Timing out %s stream for task %s", RequestType.GET_RESULTS, taskId);
                try {
                    // stop writing, like a results request that is never answered, and then break the
                    // stream; a client that gave up already ends the wait, so the stream holds nothing longer
                    clientDone.get(failureInjector.getRequestTimeout().toMillis(), MILLISECONDS);
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                catch (ExecutionException | TimeoutException _) {
                }
                throw new IOException("Task %s timed out".formatted(taskId));
            }
            case TASK_FAILURE -> {
                log.info("Injecting failure for task %s at %s stream", taskId, RequestType.GET_RESULTS);
                taskManager.failTask(taskId, failure.getTaskFailureException());
            }
        }
    }

    private enum RequestType
    {
        CREATE_OR_UPDATE_TASK(true),
        GET_TASK_INFO(true),
        GET_TASK_STATUS(true),
        ACKNOWLEDGE_AND_GET_NEW_DYNAMIC_FILTER_DOMAINS(true),
        ACKNOWLEDGE_AND_GET_RUNTIME_CONSTRAINT_CONTRIBUTIONS(true),
        EXTRACT_JOIN_KEY(true),
        INSTALL_JOIN_KEY(true),
        GET_RESULTS(false),
        DESTROY_RESULTS(false);

        private final boolean taskManagement;

        RequestType(boolean taskManagement)
        {
            this.taskManagement = taskManagement;
        }

        public boolean isTaskManagement()
        {
            return taskManagement;
        }
    }

    @Managed
    @Nested
    public TimeStat getReadFromOutputBufferTime()
    {
        return readFromOutputBufferTime;
    }

    @Managed
    @Nested
    public TimeStat getResultsRequestTime()
    {
        return resultsRequestTime;
    }

    @Managed
    @Nested
    public ExchangeStreamStats getExchangeStreamStats()
    {
        return exchangeStreamStats;
    }

    private static boolean shouldSummarize(UriInfo uriInfo)
    {
        return uriInfo.getQueryParameters().containsKey("summarize");
    }

    public static Duration randomizeWaitTime(Duration waitTime)
    {
        // Randomize in [T/2, T], so wait is not near zero and the client-supplied max wait time is respected
        long halfWaitMillis = waitTime.toMillis() / 2;
        return new Duration(halfWaitMillis + ThreadLocalRandom.current().nextLong(halfWaitMillis), MILLISECONDS);
    }

    private static Response createBufferResultResponse(PagesInputStreamFactory pagesInputStreamFactory, SqlTaskWithResults taskWithResults, BufferResult result)
    {
        List<Slice> serializedPages = result.serializedPages();

        Response.ResponseBuilder response = Response.status(serializedPages.isEmpty() ? Status.NO_CONTENT : Status.OK)
                .header(TRINO_TASK_INSTANCE_ID, result.taskInstanceId())
                .header(TRINO_PAGE_TOKEN, result.token())
                .header(TRINO_PAGE_NEXT_TOKEN, result.nextToken())
                .header(TRINO_BUFFER_COMPLETE, result.bufferComplete())
                // check for task failure after getting the result to ensure it's consistent with isBufferComplete()
                .header(TRINO_TASK_FAILED, taskWithResults.isTaskFailedOrFailing());

        if (serializedPages.isEmpty()) {
            return response.build();
        }

        return response
                .type(TRINO_PAGES)
                .entity((StreamingOutput) output ->
                        pagesInputStreamFactory.write(output, serializedPages))
                .build();
    }

    private static Response createExtractedKeyResponse(ExtractedKey extracted)
    {
        Response.ResponseBuilder response = Response.ok()
                .header(TRINO_JOIN_KEY_STATUS, extracted.status());
        Slice rows = extracted.rows();
        if (rows.length() == 0) {
            return response.build();
        }
        return response
                .type(TRINO_PAGES)
                .entity((StreamingOutput) output -> output.write(rows.byteArray(), rows.byteArrayOffset(), rows.length()))
                .build();
    }

    private static Response serviceUnavailable(Duration timeout)
    {
        return status(Response.Status.SERVICE_UNAVAILABLE)
                .entity("Timed out after waiting for " + timeout.convertToMostSuccinctTimeUnit())
                .build();
    }
}
