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
import com.google.common.collect.ListMultimap;
import com.google.inject.Key;
import io.airlift.http.client.HeaderName;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.HttpClientConfig;
import io.airlift.http.client.Request;
import io.airlift.http.client.Response;
import io.airlift.http.client.ResponseHandler;
import io.airlift.http.client.StatusResponseHandler.StatusResponse;
import io.airlift.http.client.jetty.JettyHttpClient;
import io.airlift.slice.Slice;
import io.trino.execution.SqlTask;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.operator.ForExchange;
import io.trino.server.testing.TestingTrinoServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.http.client.HeaderNames.ACCEPT_ENCODING;
import static io.airlift.http.client.HeaderNames.CONTENT_ENCODING;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.http.client.HttpStatus.BAD_REQUEST;
import static io.airlift.http.client.HttpStatus.HTTP_VERSION_NOT_SUPPORTED;
import static io.airlift.http.client.HttpStatus.NO_CONTENT;
import static io.airlift.http.client.HttpStatus.OK;
import static io.airlift.http.client.HttpStatus.PRECONDITION_FAILED;
import static io.airlift.http.client.HttpUriBuilder.uriBuilderFrom;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.airlift.http.client.Request.Builder.preparePost;
import static io.airlift.http.client.StaticBodyGenerator.createStaticBodyGenerator;
import static io.airlift.http.client.StatusResponseHandler.createStatusResponseHandler;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.TrinoMediaTypes.TRINO_EXCHANGE_STREAM;
import static io.trino.execution.buffer.ExchangeStreamFrames.PROTOCOL_VERSION;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeStreamFailed;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_IDLE_TIMEOUT_MILLIS_HEADER;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_KEEPALIVE_INTERVAL_MILLIS_HEADER;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_MAX_BATCH_BYTES_HEADER;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_MAX_PAGE_BYTES_HEADER;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_VERSION_HEADER;
import static io.trino.server.InternalHeaders.TRINO_MAX_SIZE_HEADER;
import static io.trino.server.InternalHeaders.TRINO_NODE_INSTANCE_ID_HEADER;
import static io.trino.server.InternalHeaders.TRINO_PAGE_TOKEN_HEADER;
import static io.trino.server.InternalHeaders.TRINO_TASK_INSTANCE_ID_HEADER;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_FAILED;
import static io.trino.testing.assertions.Assert.assertEventually;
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
