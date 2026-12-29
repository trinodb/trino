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
import com.google.inject.Key;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.JsonResponseHandler;
import io.airlift.http.client.Request;
import io.airlift.http.client.StatusResponseHandler.StatusResponse;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.opentelemetry.api.trace.Span;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.SqlTask;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.operator.ForExchange;
import io.trino.operator.RetryPolicy;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.util.Failures;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.http.client.HttpStatus.NO_CONTENT;
import static io.airlift.http.client.HttpStatus.OK;
import static io.airlift.http.client.HttpStatus.PRECONDITION_FAILED;
import static io.airlift.http.client.HttpUriBuilder.uriBuilderFrom;
import static io.airlift.http.client.JsonBodyGenerator.jsonBodyGenerator;
import static io.airlift.http.client.JsonResponseHandler.createJsonResponseHandler;
import static io.airlift.http.client.Request.Builder.prepareDelete;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.airlift.http.client.Request.Builder.preparePost;
import static io.airlift.http.client.StatusResponseHandler.createStatusResponseHandler;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.server.InternalHeaders.TRINO_MAX_SIZE_HEADER;
import static io.trino.server.InternalHeaders.TRINO_NODE_INSTANCE_ID_HEADER;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.testing.assertions.Assert.assertEventually;
import static jakarta.ws.rs.core.MediaType.APPLICATION_JSON;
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
                TEST_SESSION,
                taskId,
                Span.getInvalid(),
                Optional.of(fragment),
                ImmutableMap.of(),
                ImmutableList.of(),
                outputBuffers,
                ImmutableMap.of(),
                false,
                false);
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
