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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ListMultimap;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import io.airlift.http.client.HeaderName;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.HttpClientConfig;
import io.airlift.http.client.JsonResponseHandler;
import io.airlift.http.client.Request;
import io.airlift.http.client.Response;
import io.airlift.http.client.ResponseHandler;
import io.airlift.http.client.StatusResponseHandler.StatusResponse;
import io.airlift.http.client.StringResponseHandler.StringResponse;
import io.airlift.http.client.jetty.JettyHttpClient;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.airlift.slice.Slice;
import io.opentelemetry.api.trace.Span;
import io.trino.Session;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.JoinKeySalting.ExtractionStatus;
import io.trino.execution.JoinKeySalting.InstallationStatus;
import io.trino.execution.SqlTask;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.TaskInitialization;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.operator.ForExchange;
import io.trino.operator.RetryPolicy;
import io.trino.operator.TaskRuntimeConstraintManager;
import io.trino.server.TaskUpdateRequest.InitialState;
import io.trino.server.remotetask.RuntimeConstraintPayloadStore;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.spi.QueryId;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import io.trino.sql.planner.runtimeconstraint.ProducerBindingId;
import io.trino.sql.planner.runtimeconstraint.ProducerGroupId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintContributionBatch;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintProtocol;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshot;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshotReference;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintUpdateBatch;
import io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilterBuilder;
import io.trino.util.Failures;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;

import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.net.MediaType.JSON_UTF_8;
import static io.airlift.http.client.HeaderNames.ACCEPT_ENCODING;
import static io.airlift.http.client.HeaderNames.CONTENT_ENCODING;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.http.client.HttpStatus.BAD_REQUEST;
import static io.airlift.http.client.HttpStatus.GONE;
import static io.airlift.http.client.HttpStatus.HTTP_VERSION_NOT_SUPPORTED;
import static io.airlift.http.client.HttpStatus.NO_CONTENT;
import static io.airlift.http.client.HttpStatus.OK;
import static io.airlift.http.client.HttpStatus.PRECONDITION_FAILED;
import static io.airlift.http.client.HttpUriBuilder.uriBuilderFrom;
import static io.airlift.http.client.JsonBodyGenerator.jsonBodyGenerator;
import static io.airlift.http.client.JsonResponseHandler.createJsonResponseHandler;
import static io.airlift.http.client.Request.Builder.prepareDelete;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.airlift.http.client.Request.Builder.preparePost;
import static io.airlift.http.client.StaticBodyGenerator.createStaticBodyGenerator;
import static io.airlift.http.client.StatusResponseHandler.createStatusResponseHandler;
import static io.airlift.http.client.StringResponseHandler.createStringResponseHandler;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.airlift.json.JsonCodec.mapJsonCodec;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.TrinoMediaTypes.TRINO_EXCHANGE_STREAM;
import static io.trino.TrinoMediaTypes.TRINO_PAGES;
import static io.trino.execution.buffer.ExchangeStreamFrames.PROTOCOL_VERSION;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeStreamFailed;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_IDLE_TIMEOUT_MILLIS_HEADER;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_KEEPALIVE_INTERVAL_MILLIS_HEADER;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_MAX_BATCH_BYTES_HEADER;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_MAX_PAGE_BYTES_HEADER;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_VERSION_HEADER;
import static io.trino.server.InternalHeaders.TRINO_JOIN_KEY_STATUS_HEADER;
import static io.trino.server.InternalHeaders.TRINO_MAX_SIZE_HEADER;
import static io.trino.server.InternalHeaders.TRINO_NODE_INSTANCE_ID_HEADER;
import static io.trino.server.InternalHeaders.TRINO_PAGE_TOKEN_HEADER;
import static io.trino.server.InternalHeaders.TRINO_RUNTIME_CONSTRAINT_SEQUENCE_HEADER;
import static io.trino.server.InternalHeaders.TRINO_TASK_INSTANCE_ID_HEADER;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_FAILED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.FINAL;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.BLOCK_BYTES;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static jakarta.ws.rs.core.MediaType.APPLICATION_JSON;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
final class TestTaskResource
{
    private TestingTrinoServer server;
    private HttpClient httpClient;

    @BeforeAll
    void setup()
    {
        server = TestingTrinoServer.create();
        // internal client, authenticated for the internal-only task resource
        httpClient = server.getInstance(Key.get(HttpClient.class, ForExchange.class));
    }

    @AfterAll
    void tearDown()
            throws Exception
    {
        server.close();
        server = null;
        httpClient = null;
    }

    @Test
    void testRequestToDifferentNodeInstance()
    {
        TaskId taskId = new TaskId(new StageId("different_node_instance", 0), 0, 0);

        StatusResponse response = getTaskStatus(taskId, Optional.of("other-" + server.getCurrentNode().getInstanceId()));
        assertThat(response.getStatusCode()).isEqualTo(PRECONDITION_FAILED.code());
        // the caller learns the current instance, so it can redirect a task which never reached the previous one
        assertThat(response.getHeader(TRINO_NODE_INSTANCE_ID_HEADER)).contains(server.getCurrentNode().getInstanceId());
        // the task must not be created on demand
        assertThat(server.getTaskManager().getAllTasks())
                .extracting(SqlTask::getTaskId)
                .doesNotContain(taskId);
    }

    @Test
    void testRequestToSameNodeInstance()
    {
        TaskId taskId = new TaskId(new StageId("same_node_instance", 0), 0, 0);

        assertThat(getTaskStatus(taskId, Optional.of(server.getCurrentNode().getInstanceId())).getStatusCode())
                .isEqualTo(OK.code());
        assertThat(server.getTaskManager().getAllTasks())
                .extracting(SqlTask::getTaskId)
                .contains(taskId);
    }

    @Test
    void testRequestWithoutNodeInstance()
    {
        TaskId taskId = new TaskId(new StageId("no_node_instance", 0), 0, 0);

        assertThat(getTaskStatus(taskId, Optional.empty()).getStatusCode())
                .isEqualTo(OK.code());
        assertThat(server.getTaskManager().getAllTasks())
                .extracting(SqlTask::getTaskId)
                .contains(taskId);
    }

    @Test
    void testResultsRequestToDifferentNodeInstance()
    {
        TaskId taskId = new TaskId(new StageId("results_different_node_instance", 0), 0, 0);

        assertThat(get(taskId, "results/0/0", Optional.of("other-" + server.getCurrentNode().getInstanceId())).getStatusCode())
                .isEqualTo(PRECONDITION_FAILED.code());
        assertThat(openResultsStream(taskId, "other-" + server.getCurrentNode().getInstanceId(), 0).statusCode())
                .isEqualTo(PRECONDITION_FAILED.code());
        // the task must not be created on demand
        assertThat(server.getTaskManager().getAllTasks())
                .extracting(SqlTask::getTaskId)
                .doesNotContain(taskId);
    }

    @Test
    void testResultsRequestTimeRecorded()
    {
        TaskResource taskResource = server.getInstance(Key.get(TaskResource.class));
        double requestCount = taskResource.getResultsRequestTime().getAllTime().getCount();
        TaskId taskId = new TaskId(new StageId("results_request_time", 0), 0, 0);

        assertThat(getTaskResults(taskId).getStatusCode()).isEqualTo(NO_CONTENT.code());
        // the request is recorded once the response is written, which may complete after the client reads it
        assertEventually(() -> assertThat(taskResource.getResultsRequestTime().getAllTime().getCount()).isGreaterThan(requestCount));
    }

    @Test
    void testResultsReadDoesNotRefreshHeartbeat()
    {
        TaskId taskId = new TaskId(new StageId("results_no_heartbeat_refresh", 0), 0, 0);

        assertThat(getTaskStatus(taskId, Optional.empty()).getStatusCode()).isEqualTo(OK.code());
        SqlTask sqlTask = server.getTaskManager().getAllTasks().stream()
                .filter(task -> task.getTaskId().equals(taskId))
                .findFirst()
                .orElseThrow();
        Instant heartbeatBeforeResultsRead = sqlTask.lastHeartbeat();

        // An uninitialized buffer read waits 1-2s before returning 204 NO_CONTENT and must not advance lastHeartbeat
        assertThat(getTaskResults(taskId).getStatusCode()).isEqualTo(NO_CONTENT.code());
        assertThat(sqlTask.lastHeartbeat()).isEqualTo(heartbeatBeforeResultsRead);

        assertThat(getTaskStatus(taskId, Optional.empty()).getStatusCode()).isEqualTo(OK.code());
        assertThat(sqlTask.lastHeartbeat()).isAfter(heartbeatBeforeResultsRead);
    }

    @Test
    void testRuntimeConstraintTransport()
    {
        QueryId queryId = new QueryId("runtime_constraint_transport");
        TaskId taskId = new TaskId(new StageId(queryId, 1), 0, 0);
        Session session = testSessionBuilder()
                .setQueryId(queryId)
                .build();
        // a task that waits for its remote source, so it stays running
        Symbol key = new Symbol(BIGINT, "key");
        PlanFragment fragment = new PlanFragment(
                new PlanFragmentId("1"),
                new RemoteSourceNode(new PlanNodeId("source"), new PlanFragmentId("2"), ImmutableList.of(key), Optional.empty(), REPARTITION, RetryPolicy.NONE),
                ImmutableSet.of(key),
                FIXED_HASH_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(),
                new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(key)), ImmutableList.of(key))
                        .withBucketToPartition(Optional.of(new int[] {0, 1})),
                OptionalInt.empty(),
                StatsAndCosts.empty(),
                ImmutableList.of(),
                ImmutableMap.of());
        OutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(PARTITIONED)
                .withBuffer(new OutputBufferId(0), 0)
                .withBuffer(new OutputBufferId(1), 1)
                .withNoMoreBufferIds();
        JsonCodec<TaskUpdateRequest> codec = server.getInstance(Key.get(new TypeLiteral<JsonCodec<TaskUpdateRequest>>() {}));
        RuntimeConstraintPayloadStore payloadStore = server.getInstance(Key.get(RuntimeConstraintPayloadStore.class));
        payloadStore.registerQuery(queryId);

        try {
            assertThat(updateTask(taskId, codec.toJsonBytes(taskUpdateRequest(session, Optional.of(fragment), outputBuffers, Optional.empty()))).getStatusCode())
                    .isEqualTo(OK.code());
            TaskRuntimeConstraintManager manager = server.getTaskManager().getQueryContext(queryId).getTaskContextByTaskId(taskId).getRuntimeConstraintManager();
            RuntimeConstraintId constraintId = new RuntimeConstraintId("join");
            manager.registerConsumer(constraintId);

            // the largest filter of two partitions, two full slabs, which the coordinator encodes once for every task
            PartitionedBloomPayload filter = (PartitionedBloomPayload) fullBloomFilter(0).union(fullBloomFilter(1));
            RuntimeConstraintSnapshotReference reference = payloadStore.publish(queryId, RuntimeConstraintSnapshot.finalSnapshot(constraintId, manager.getGeneration(), 1, RuntimeConstraintPayloadStore.publishedForm(filter))).orElseThrow();
            RuntimeConstraintUpdateBatch updates = new RuntimeConstraintUpdateBatch(
                    RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION,
                    1,
                    manager.getGeneration(),
                    ImmutableList.of(reference));
            byte[] update = codec.toJsonBytes(taskUpdateRequest(session, Optional.empty(), outputBuffers, Optional.of(updates)));
            // the task update names the filter rather than carrying it
            assertThat(update.length).isLessThan(10_000);

            assertThat(updateTask(taskId, update).getStatusCode()).isEqualTo(OK.code());
            assertThat(manager.getUpdateAcknowledgement()).isEqualTo(1);
            // the worker fetches the whole filter from the coordinator, rather than disabling it
            assertEventually(() -> assertThat(manager.getSnapshot(constraintId)).hasValueSatisfying(snapshot -> {
                assertThat(snapshot.state()).isEqualTo(FINAL);
                assertThat(snapshot.payload()).contains(filter);
            }));

            // the coordinator fetches a contribution, and its next fetch acknowledges it
            SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(BLOCK_BYTES);
            builder.insert(new long[] {11}, 1);
            PartitionedBloomPayload contribution = PartitionedBloomPayload.ofPartition(2, ImmutableList.of(BIGINT), 0, builder.build());
            assertThat(manager.addContribution(new ProducerGroupId("join"), new ProducerBindingId("join"), contribution, OptionalLong.empty())).isTrue();
            RuntimeConstraintContributionBatch batch = getRuntimeConstraintContributions(taskId, 0);
            assertThat(batch.sequence()).isEqualTo(1);
            assertThat(batch.contributions()).singleElement().satisfies(fetched -> assertThat(fetched.payload()).isEqualTo(contribution));
            // a fetch meant for another instance of the node acknowledges nothing
            long retainedBytes = manager.getRetainedBytes();
            Request misaddressed = prepareTaskGet(taskId, "runtimeconstraints")
                    .setHeader(TRINO_RUNTIME_CONSTRAINT_SEQUENCE_HEADER, "1")
                    .setHeader(TRINO_NODE_INSTANCE_ID_HEADER, "other-" + server.getCurrentNode().getInstanceId())
                    .build();
            assertThat(httpClient.execute(misaddressed, createStatusResponseHandler()).getStatusCode()).isEqualTo(PRECONDITION_FAILED.code());
            assertThat(manager.getRetainedBytes()).isEqualTo(retainedBytes);
            assertThat(getRuntimeConstraintContributions(taskId, 1).contributions()).isEmpty();
            assertThat(manager.getRetainedBytes()).isEqualTo(filter.getRetainedSizeInBytes());

            // the coordinator releases the payloads of a query that is done, so a task fetching one learns it is gone
            payloadStore.removeQuery(queryId);
            Request released = prepareGet()
                    .setUri(reference.payloadLocation().orElseThrow())
                    .build();
            assertThat(httpClient.execute(released, createStatusResponseHandler()).getStatusCode()).isEqualTo(GONE.code());
        }
        finally {
            server.getTaskManager().cancelTask(taskId);
            payloadStore.removeQuery(queryId);
        }
    }

    private static TaskUpdateRequest taskUpdateRequest(
            Session session,
            Optional<PlanFragment> fragment,
            OutputBuffers outputBuffers,
            Optional<RuntimeConstraintUpdateBatch> updates)
    {
        return new TaskUpdateRequest(
                fragment.map(present -> new InitialState(
                        session.toSessionRepresentation(),
                        ImmutableMap.of(),
                        Optional.empty(),
                        Span.getInvalid(),
                        present,
                        ImmutableMap.of())),
                ImmutableList.of(),
                Optional.of(outputBuffers),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                updates,
                0);
    }

    private static PartitionedBloomPayload fullBloomFilter(int partition)
    {
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(SplitBlockBloomFilterBuilder.MAX_SLAB_BYTES);
        long[] hashes = new long[1 << 20];
        // enough rows that the filter keeps its whole slab
        for (int chunk = 0; chunk < 4; chunk++) {
            for (int index = 0; index < hashes.length; index++) {
                hashes[index] = ((long) (partition * 4 + chunk) << 32 | index) * 0x9E3779B97F4A7C15L;
            }
            builder.insert(hashes, hashes.length);
        }
        return PartitionedBloomPayload.ofPartition(2, ImmutableList.of(BIGINT), partition, builder.build());
    }

    private StatusResponse updateTask(TaskId taskId, byte[] taskUpdateRequest)
    {
        Request request = preparePost()
                .setUri(uriBuilderFrom(server.getBaseUrl()).appendPath("/v1/task").appendPath(taskId.toString()).build())
                .setHeader(CONTENT_TYPE, JSON_UTF_8.toString())
                .setBodyGenerator(createStaticBodyGenerator(taskUpdateRequest))
                .build();
        return httpClient.execute(request, createStatusResponseHandler());
    }

    private RuntimeConstraintContributionBatch getRuntimeConstraintContributions(TaskId taskId, long acknowledgedSequence)
    {
        Request request = prepareTaskGet(taskId, "runtimeconstraints")
                .setHeader(TRINO_RUNTIME_CONSTRAINT_SEQUENCE_HEADER, String.valueOf(acknowledgedSequence))
                .build();
        JsonCodec<RuntimeConstraintContributionBatch> codec = server.getInstance(Key.get(JsonCodecFactory.class)).jsonCodec(RuntimeConstraintContributionBatch.class);
        return httpClient.execute(request, createJsonResponseHandler(codec));
    }

    @Test
    void testSummarizeQueryParameter()
    {
        JsonCodecFactory codecFactory = server.getInstance(Key.get(JsonCodecFactory.class));
        JsonCodec<TaskInfo> taskInfoCodec = codecFactory.jsonCodec(TaskInfo.class);
        JsonCodec<List<TaskInfo>> taskInfoListCodec = codecFactory.listJsonCodec(TaskInfo.class);
        JsonCodec<FailTaskRequest> failTaskRequestCodec = codecFactory.jsonCodec(FailTaskRequest.class);
        JsonResponseHandler<TaskInfo> taskInfoHandler = createJsonResponseHandler(taskInfoCodec);
        JsonResponseHandler<List<TaskInfo>> taskInfoListHandler = createJsonResponseHandler(taskInfoListCodec);

        TaskId taskId = new TaskId(new StageId("summarize_task_resource", 0), 0, 0);
        startRunningTask(taskId);

        // Unsummarized response includes pipeline stats and detailed output buffer metadata
        Request getFull = prepareGet()
                .setUri(uriBuilderFrom(server.getBaseUrl())
                        .appendPath("/v1/task")
                        .appendPath(taskId.toString())
                        .build())
                .build();
        TaskInfo fullInfo = httpClient.execute(getFull, taskInfoHandler);
        assertThat(fullInfo.stats().pipelines()).isNotEmpty();
        assertThat(fullInfo.outputBuffers().pipelinedBufferStates()).isPresent();
        assertThat(fullInfo.outputBuffers().utilization()).isPresent();
        assertThat(fullInfo.outputBuffers().metrics()).isPresent();

        Request getSummarized = prepareGet()
                .setUri(uriBuilderFrom(server.getBaseUrl())
                        .appendPath("/v1/task")
                        .appendPath(taskId.toString())
                        .addParameter("summarize")
                        .build())
                .build();
        TaskInfo summarizedInfo = httpClient.execute(getSummarized, taskInfoHandler);
        assertThat(summarizedInfo.taskStatus().taskId()).isEqualTo(taskId);
        assertThat(summarizedInfo.stats().pipelines()).isEmpty();
        assertThat(summarizedInfo.outputBuffers().pipelinedBufferStates()).isEmpty();
        assertThat(summarizedInfo.outputBuffers().utilization()).isEmpty();
        assertThat(summarizedInfo.outputBuffers().metrics()).isEmpty();

        Request getAllSummarized = prepareGet()
                .setUri(uriBuilderFrom(server.getBaseUrl())
                        .appendPath("/v1/task")
                        .addParameter("summarize")
                        .build())
                .build();
        List<TaskInfo> allSummarized = httpClient.execute(getAllSummarized, taskInfoListHandler);
        assertThat(allSummarized)
                .anySatisfy(info -> {
                    assertThat(info.taskStatus().taskId()).isEqualTo(taskId);
                    assertThat(info.stats().pipelines()).isEmpty();
                    assertThat(info.outputBuffers().pipelinedBufferStates()).isEmpty();
                });

        Request deleteSummarized = prepareDelete()
                .setUri(uriBuilderFrom(server.getBaseUrl())
                        .appendPath("/v1/task")
                        .appendPath(taskId.toString())
                        .addParameter("abort", "true")
                        .addParameter("summarize")
                        .build())
                .build();
        TaskInfo deletedInfo = httpClient.execute(deleteSummarized, taskInfoHandler);
        assertThat(deletedInfo.taskStatus().taskId()).isEqualTo(taskId);
        assertThat(deletedInfo.taskStatus().state().isTerminatingOrDone()).isTrue();
        assertThat(deletedInfo.outputBuffers().pipelinedBufferStates()).isEmpty();

        TaskId failTaskId = new TaskId(new StageId("summarize_fail_task_resource", 0), 0, 0);
        startRunningTask(failTaskId);
        Request failSummarized = preparePost()
                .setUri(uriBuilderFrom(server.getBaseUrl())
                        .appendPath("/v1/task")
                        .appendPath(failTaskId.toString())
                        .appendPath("fail")
                        .addParameter("summarize")
                        .build())
                .setHeader(CONTENT_TYPE, APPLICATION_JSON)
                .setBodyGenerator(jsonBodyGenerator(failTaskRequestCodec, new FailTaskRequest(Failures.toFailure(new RuntimeException("test failure")))))
                .build();
        TaskInfo failedInfo = httpClient.execute(failSummarized, taskInfoHandler);
        assertThat(failedInfo.taskStatus().taskId()).isEqualTo(failTaskId);
        assertThat(failedInfo.taskStatus().state().isTerminatingOrDone()).isTrue();
        assertThat(failedInfo.outputBuffers().pipelinedBufferStates()).isEmpty();
    }

    private void startRunningTask(TaskId taskId)
    {
        Symbol symbol = new Symbol(BIGINT, "col");
        PlanFragment fragment = new PlanFragment(
                new PlanFragmentId("fragment"),
                new RemoteSourceNode(
                        new PlanNodeId("remoteSource"),
                        new PlanFragmentId("source"),
                        ImmutableList.of(symbol),
                        Optional.empty(),
                        ExchangeNode.Type.GATHER,
                        RetryPolicy.NONE),
                ImmutableSet.of(symbol),
                SINGLE_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(),
                new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), ImmutableList.of(symbol))
                        .withBucketToPartition(Optional.of(new int[1])),
                OptionalInt.empty(),
                StatsAndCosts.empty(),
                ImmutableList.of(),
                ImmutableMap.of());
        OutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(PARTITIONED)
                .withBuffer(new OutputBufferId(0), 0)
                .withNoMoreBufferIds();
        server.getTaskManager().updateTask(
                Optional.of(new TaskInitialization(TEST_SESSION, Span.getInvalid(), fragment, ImmutableMap.of())),
                taskId,
                ImmutableList.of(),
                Optional.of(outputBuffers),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0,
                false);
    }

    @Test
    void testResultsStreamOfFailedTask()
    {
        TaskId taskId = new TaskId(new StageId("results_stream_failed_task", 0), 0, 0);
        server.getTaskManager().failTask(taskId, new RuntimeException("test failure"));

        StreamResponse response = openResultsStream(taskId, server.getCurrentNode().getInstanceId(), 0);
        assertThat(response.statusCode()).isEqualTo(OK.code());
        assertThat(response.headers().get(CONTENT_TYPE)).containsExactly(TRINO_EXCHANGE_STREAM);
        assertThat(response.headers().get(TRINO_TASK_INSTANCE_ID_HEADER)).hasSize(1);
        // a third of the client's idle timeout, which is shorter than the server's HTTP/2 stream idle timeout,
        // and a batch no larger than the client accepts
        assertThat(response.headers().get(TRINO_EXCHANGE_STREAM_KEEPALIVE_INTERVAL_MILLIS_HEADER)).containsExactly("2000");
        assertThat(response.headers().get(TRINO_EXCHANGE_STREAM_MAX_BATCH_BYTES_HEADER)).containsExactly("1048576");
        // the client accepts only an uncompressed stream, so frames are not held back by a compressor
        assertThat(response.headers().get(CONTENT_ENCODING)).isEmpty();
        assertThat(response.body()).isEqualTo(encodeStreamFailed(0, REMOTE_TASK_FAILED.toErrorCode().getCode(), "Task producing the exchange stream failed"));
    }

    @Test
    void testResultsStreamResumedOnNewTaskInstance()
    {
        // the task the client read from is gone, and the stream reaches a new instance of it
        TaskId taskId = new TaskId(new StageId("results_stream_new_task_instance", 0), 0, 0);

        StreamResponse response = openResultsStream(taskId, server.getCurrentNode().getInstanceId(), 5);
        // the new instance cannot take the acknowledgement, but the client learns the instance and fails the query with a task mismatch
        assertThat(response.statusCode()).isEqualTo(OK.code());
        assertThat(response.headers().get(TRINO_TASK_INSTANCE_ID_HEADER)).hasSize(1);
        assertThat(response.body().length()).isZero();
    }

    @Test
    void testInvalidJsonIsNotQuoted()
    {
        // extra credentials are a map, whose keys are data too
        assertInvalidJson("{\"initialState\": {\"extraCredentials\": {\"secret\": {}}}}", "MismatchedInputException at .initialState.extraCredentials[key] (line 1, column 50)");
        assertInvalidJson("{\"splitAssignments\": [\"secret\"]}", "MismatchedInputException at .splitAssignments[0] (line 1, column 23)");
        assertInvalidJson("{\"speculative\":\n secret}", "StreamReadException (line 2, column 2)");
    }

    private void assertInvalidJson(String json, String error)
    {
        StringResponse response = httpClient.execute(
                preparePost()
                        .setUri(uriBuilderFrom(server.getBaseUrl()).appendPath("/v1/task/invalid_json.0.0.0").build())
                        .setHeader(CONTENT_TYPE, JSON_UTF_8.toString())
                        .setBodyGenerator(createStaticBodyGenerator(json, UTF_8))
                        .build(),
                createStringResponseHandler());
        assertThat(response.getStatusCode()).isEqualTo(BAD_REQUEST.code());
        assertThat(response.getHeader(CONTENT_TYPE)).hasValue(APPLICATION_JSON);
        assertThat(mapJsonCodec(String.class, String.class).fromJson(response.getBody())).isEqualTo(ImmutableMap.of(
                "code", "JSON_PARSING_ERROR",
                "message", "Invalid JSON: " + error));
    }

    @Test
    void testInvalidResultsStreamRequest()
    {
        TaskId taskId = new TaskId(new StageId("results_stream_invalid_request", 0), 0, 0);
        String nodeInstanceId = server.getCurrentNode().getInstanceId();

        // each rejection names the header that is missing or invalid
        StreamResponse negativeResume = openResultsStream(taskId, nodeInstanceId, -1);
        assertThat(negativeResume.statusCode()).isEqualTo(BAD_REQUEST.code());
        assertThat(negativeResume.body().toStringUtf8()).containsIgnoringCase(TRINO_PAGE_TOKEN_HEADER.toString());
        for (Map<HeaderName, String> headers : ImmutableList.of(
                ImmutableMap.of(TRINO_EXCHANGE_STREAM_VERSION_HEADER, ""),
                ImmutableMap.of(TRINO_EXCHANGE_STREAM_VERSION_HEADER, String.valueOf(PROTOCOL_VERSION + 1)),
                ImmutableMap.of(TRINO_EXCHANGE_STREAM_IDLE_TIMEOUT_MILLIS_HEADER, "0"),
                ImmutableMap.of(TRINO_EXCHANGE_STREAM_MAX_PAGE_BYTES_HEADER, "0"),
                ImmutableMap.of(TRINO_EXCHANGE_STREAM_MAX_PAGE_BYTES_HEADER, ""))) {
            StreamResponse response = openResultsStream(taskId, nodeInstanceId, 0, headers);
            assertThat(response.statusCode())
                    .describedAs("stream with %s", headers)
                    .isEqualTo(BAD_REQUEST.code());
            assertThat(response.body().toStringUtf8())
                    .describedAs("stream with %s", headers)
                    .containsIgnoringCase(getOnlyElement(headers.keySet()).toString());
        }
        // a value that is not a number fails before the resource sees it
        assertThat(openResultsStream(taskId, nodeInstanceId, 0, ImmutableMap.of(TRINO_EXCHANGE_STREAM_IDLE_TIMEOUT_MILLIS_HEADER, "6s")).statusCode())
                .isEqualTo(BAD_REQUEST.code());
        // the client sends its frames while the response streams, which needs HTTP/2
        try (JettyHttpClient http1Client = new JettyHttpClient("http1", new HttpClientConfig().setHttp2Enabled(false), ImmutableList.of(server.getInstance(Key.get(InternalAuthenticationManager.class))))) {
            StreamResponse response = openResultsStream(http1Client, taskId, nodeInstanceId, 0, ImmutableMap.of());
            assertThat(response.statusCode()).isEqualTo(HTTP_VERSION_NOT_SUPPORTED.code());
            assertThat(response.body().toStringUtf8()).contains("internal-communication.http2.enabled");
        }
        // the task must not be created on demand
        assertThat(server.getTaskManager().getAllTasks())
                .extracting(SqlTask::getTaskId)
                .doesNotContain(taskId);
    }

    private StreamResponse openResultsStream(TaskId taskId, String nodeInstanceId, long resumeSequenceId)
    {
        return openResultsStream(taskId, nodeInstanceId, resumeSequenceId, ImmutableMap.of());
    }

    private StreamResponse openResultsStream(TaskId taskId, String nodeInstanceId, long resumeSequenceId, Map<HeaderName, String> headers)
    {
        return openResultsStream(httpClient, taskId, nodeInstanceId, resumeSequenceId, headers);
    }

    private StreamResponse openResultsStream(HttpClient client, TaskId taskId, String nodeInstanceId, long resumeSequenceId, Map<HeaderName, String> headers)
    {
        Map<HeaderName, String> streamHeaders = new HashMap<>(ImmutableMap.of(
                TRINO_EXCHANGE_STREAM_VERSION_HEADER, String.valueOf(PROTOCOL_VERSION),
                TRINO_EXCHANGE_STREAM_IDLE_TIMEOUT_MILLIS_HEADER, "6000",
                TRINO_EXCHANGE_STREAM_MAX_PAGE_BYTES_HEADER, "1048576"));
        streamHeaders.putAll(headers);
        Request.Builder request = preparePost()
                .setUri(uriBuilderFrom(server.getBaseUrl()).appendPath("/v1/task").appendPath(taskId.toString()).appendPath("results/0/stream").build())
                .setHeader(TRINO_NODE_INSTANCE_ID_HEADER, nodeInstanceId)
                .setHeader(TRINO_PAGE_TOKEN_HEADER, String.valueOf(resumeSequenceId))
                .setHeader(CONTENT_TYPE, TRINO_EXCHANGE_STREAM)
                .setHeader(ACCEPT_ENCODING, "identity")
                // the client ends its frames at once, and the stream ends after the task failure
                .setBodyGenerator(createStaticBodyGenerator(new byte[0]));
        // an empty value stands for a missing header
        streamHeaders.forEach((name, value) -> {
            if (!value.isEmpty()) {
                request.setHeader(name, value);
            }
        });
        return client.execute(request.build(), new ResponseHandler<StreamResponse, RuntimeException>()
        {
            @Override
            public StreamResponse handleException(Request request, Exception exception)
            {
                throw new RuntimeException(exception);
            }

            @Override
            public StreamResponse handle(Request request, Response response)
            {
                try {
                    return new StreamResponse(response.getStatusCode(), response.getHeaders(), wrappedBuffer(response.getInputStream().readAllBytes()));
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        });
    }

    private record StreamResponse(int statusCode, ListMultimap<HeaderName, String> headers, Slice body) {}

    @Test
    void testJoinKeysOfTaskWithoutJoin()
    {
        // The task may still be created, but not by these requests
        TaskId unknown = new TaskId(new StageId("join_of_unknown_task", 0), 0, 0);
        assertJoinKeyAnswers(unknown, ExtractionStatus.NOT_READY, InstallationStatus.NOT_READY);
        assertThat(server.getTaskManager().getAllTasks())
                .extracting(SqlTask::getTaskId)
                .doesNotContain(unknown);

        TaskId unplanned = new TaskId(new StageId("join_of_unplanned_task", 0), 0, 0);
        getTaskStatus(unplanned, Optional.empty());
        assertJoinKeyAnswers(unplanned, ExtractionStatus.NOT_READY, InstallationStatus.NOT_READY);

        server.getTaskManager().cancelTask(unplanned);
        assertJoinKeyAnswers(unplanned, ExtractionStatus.UNAVAILABLE, InstallationStatus.REFUSED);
    }

    private void assertJoinKeyAnswers(TaskId taskId, ExtractionStatus extraction, InstallationStatus installation)
    {
        var join = uriBuilderFrom(server.getBaseUrl()).appendPath("/v1/task").appendPath(taskId.toString()).appendPath("join/5");
        JsonCodec<ExtractJoinKeyRequest> requestCodec = server.getInstance(Key.get(JsonCodecFactory.class)).jsonCodec(ExtractJoinKeyRequest.class);

        StringResponse extracted = httpClient.execute(
                preparePost()
                        .setUri(uriBuilderFrom(join.build()).appendPath("extract-key").build())
                        .setHeader(CONTENT_TYPE, "application/json")
                        .setBodyGenerator(jsonBodyGenerator(requestCodec, new ExtractJoinKeyRequest(utf8Slice("key"), ImmutableList.of(0), 1000)))
                        .build(),
                createStringResponseHandler());
        assertThat(extracted.getStatusCode()).isEqualTo(OK.code());
        assertThat(extracted.getHeader(TRINO_JOIN_KEY_STATUS_HEADER)).contains(extraction.name());

        InstallJoinKeyResponse installed = httpClient.execute(
                preparePost()
                        .setUri(uriBuilderFrom(join.build()).appendPath("install-key").build())
                        .setHeader(CONTENT_TYPE, TRINO_PAGES)
                        .setBodyGenerator(createStaticBodyGenerator(new byte[] {1, 2, 3}))
                        .build(),
                createJsonResponseHandler(jsonCodec(InstallJoinKeyResponse.class)));
        assertThat(installed.status()).isEqualTo(installation);
    }

    private StatusResponse getTaskStatus(TaskId taskId, Optional<String> nodeInstanceId)
    {
        return get(taskId, "status", nodeInstanceId);
    }

    private StatusResponse getTaskResults(TaskId taskId)
    {
        Request request = prepareTaskGet(taskId, "results/0/0")
                .setHeader(TRINO_MAX_SIZE_HEADER, "1MB")
                .build();
        return httpClient.execute(request, createStatusResponseHandler());
    }

    private StatusResponse get(TaskId taskId, String path, Optional<String> nodeInstanceId)
    {
        Request.Builder request = prepareTaskGet(taskId, path);
        nodeInstanceId.ifPresent(instanceId -> request.setHeader(TRINO_NODE_INSTANCE_ID_HEADER, instanceId));
        return httpClient.execute(request.build(), createStatusResponseHandler());
    }

    private Request.Builder prepareTaskGet(TaskId taskId, String path)
    {
        return prepareGet()
                .setUri(uriBuilderFrom(server.getBaseUrl()).appendPath("/v1/task").appendPath(taskId.toString()).appendPath(path).build());
    }
}
