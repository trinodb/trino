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
package io.trino.operator;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.inject.Key;
import io.airlift.http.client.HeaderName;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.Request;
import io.airlift.http.client.testing.TestingResponse;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.Duration;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.ExchangeStreamFrameDecoder.ProtocolViolationException;
import io.trino.operator.JettyExchangeTransportClient.StreamResponseHandler;
import io.trino.server.security.ResourceSecurity;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.spi.Page;
import jakarta.annotation.Nullable;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.StreamingOutput;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static io.airlift.http.client.HeaderNames.CONTENT_ENCODING;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.http.client.HttpStatus.OK;
import static io.airlift.http.client.HttpUriBuilder.uriBuilderFrom;
import static io.airlift.http.client.Request.Builder.preparePost;
import static io.airlift.jaxrs.JaxrsBinder.jaxrsBinder;
import static io.trino.TrinoMediaTypes.TRINO_EXCHANGE_STREAM;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeClose;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeComplete;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeGrant;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeKeepAlive;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeNotify;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodePageBatch;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_KEEPALIVE_INTERVAL_MILLIS;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_KEEPALIVE_INTERVAL_MILLIS_HEADER;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_MAX_BATCH_BYTES;
import static io.trino.server.InternalHeaders.TRINO_EXCHANGE_STREAM_MAX_BATCH_BYTES_HEADER;
import static io.trino.server.InternalHeaders.TRINO_PAGE_TOKEN;
import static io.trino.server.InternalHeaders.TRINO_TASK_INSTANCE_ID;
import static io.trino.server.InternalHeaders.TRINO_TASK_INSTANCE_ID_HEADER;
import static io.trino.server.security.ResourceSecurity.AccessType.INTERNAL_ONLY;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_FAILED;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestJettyExchangeTransportClient
{
    private TestingTrinoServer server;
    private JettyExchangeTransportClient transportClient;

    @BeforeAll
    public void setup()
    {
        // idle timeouts of an hour on both sides keep the periodic keepalives, every third of the shorter one, out of the tests,
        // and a stream outlasts the request timeout of the exchange HTTP client
        server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.of(
                        "http-server.http2.stream-idle-timeout", "1h",
                        "exchange.http-client.request-timeout", "1s"))
                .setAdditionalModule(binder -> jaxrsBinder(binder).bind(ScriptedProducerResource.class))
                .build();
        // the internal HTTP/2 client that streams exchanges between nodes
        HttpClient httpClient = server.getInstance(Key.get(HttpClient.class, ForExchange.class));
        transportClient = new JettyExchangeTransportClient(httpClient, false, new Duration(1, HOURS), new Duration(10, SECONDS), 1024 * 1024);
    }

    @AfterAll
    public void tearDown()
            throws Exception
    {
        transportClient.close();
        transportClient = null;
        server.close();
        server = null;
    }

    @Test
    public void testFailedTaskStreamEndsOnClientClose()
            throws Exception
    {
        TaskId taskId = new TaskId(new StageId("failed_task_stream", 0), 0, 0);
        server.getTaskManager().failTask(taskId, new RuntimeException("test failure"));

        RecordingListener listener = new RecordingListener();
        ExchangeStream stream = openStream(taskId, listener);
        try {
            assertThat(listener.next()).isEqualTo("open");
            // the producer reports the failure while the client's frames are still open, and writes nothing more
            assertThat(listener.next()).isEqualTo("streamFailed %s".formatted(REMOTE_TASK_FAILED.toErrorCode().getCode()));
            stream.sendControl(encodeKeepAlive(0).toByteBuffer());
            assertThat(listener.poll(200, MILLISECONDS)).describedAs("event before the client closed").isNull();
            // and ends the response cleanly once the client ends its frames
            stream.sendControl(encodeClose(0).toByteBuffer());
            assertThat(listener.next()).isEqualTo("error " + EOFException.class.getSimpleName());
        }
        finally {
            stream.cancel();
        }
    }

    @Test
    public void testStreamFailsOnProtocolViolation()
            throws Exception
    {
        // the task is created on demand, and its buffer stays open and empty
        TaskId taskId = new TaskId(new StageId("protocol_violation_stream", 0), 0, 0);

        RecordingListener listener = new RecordingListener();
        ExchangeStream stream = openStream(taskId, listener);
        try {
            assertThat(listener.next()).isEqualTo("open");
            stream.sendControl(encodeGrant(0, -1).toByteBuffer());
            assertThat(listener.next()).isEqualTo("streamFailed %s".formatted(GENERIC_INTERNAL_ERROR.toErrorCode().getCode()));
            // the producer discards the frames the client still sends, and ends the response cleanly once they end, since
            // a reset could overtake the failure
            stream.sendControl(encodeKeepAlive(0).toByteBuffer());
            assertThat(listener.poll(200, MILLISECONDS)).describedAs("event before the client closed").isNull();
            stream.sendControl(encodeClose(0).toByteBuffer());
            assertThat(listener.next()).isEqualTo("error " + EOFException.class.getSimpleName());
        }
        finally {
            stream.cancel();
        }
    }

    @Test
    public void testStreamResumesAtSequenceId()
            throws Exception
    {
        // a new stream resumes at the first page the client has not received, which the producer learns from the request
        RecordingListener listener = new RecordingListener();
        ExchangeStream stream = openScriptedStream("resume", 5, listener);
        try {
            assertThat(listener.next()).isEqualTo("open");
            assertThat(listener.next()).isEqualTo("pageBatch 5");
            assertThat(listener.next()).isEqualTo("complete 6");
            stream.sendControl(encodeClose(6).toByteBuffer());
            assertThat(listener.next()).isEqualTo("error " + EOFException.class.getSimpleName());
        }
        finally {
            stream.cancel();
        }
    }

    @Test
    public void testStreamFailsOnMalformedFrame()
            throws Exception
    {
        // a frame of a type the client does not know fails the stream as it arrives, and nothing follows the failure
        RecordingListener listener = new RecordingListener();
        ExchangeStream stream = openScriptedStream("malformed", 0, listener);
        try {
            assertThat(listener.next()).isEqualTo("open");
            assertThat(listener.next()).isEqualTo("error " + ProtocolViolationException.class.getSimpleName());
            assertThat(listener.poll(200, MILLISECONDS)).describedAs("event after the failure").isNull();
        }
        finally {
            stream.cancel();
        }

        // a response that ends in the middle of a frame fails the stream once it ends
        RecordingListener truncatedListener = new RecordingListener();
        ExchangeStream truncatedStream = openScriptedStream("truncated", 0, truncatedListener);
        try {
            assertThat(truncatedListener.next()).isEqualTo("open");
            truncatedStream.sendControl(encodeClose(0).toByteBuffer());
            assertThat(truncatedListener.next()).isEqualTo("error " + UncheckedIOException.class.getSimpleName());
            assertThat(truncatedListener.poll(200, MILLISECONDS)).describedAs("event after the failure").isNull();
        }
        finally {
            truncatedStream.cancel();
        }
    }

    @Test
    public void testStreamOutlastsRequestTimeout()
            throws Exception
    {
        // a stream lasts as long as its exchange, so it stays open past the request timeout of the exchange HTTP client
        RecordingListener listener = new RecordingListener();
        ExchangeStream stream = openScriptedStream("idle", 0, listener);
        try {
            assertThat(listener.next()).isEqualTo("open");
            assertThat(listener.next()).isEqualTo("notify 0");
            assertThat(listener.poll(3, SECONDS)).describedAs("event before the client closed").isNull();
            stream.sendControl(encodeClose(0).toByteBuffer());
            assertThat(listener.next()).isEqualTo("error " + EOFException.class.getSimpleName());
        }
        finally {
            stream.cancel();
        }
    }

    private ExchangeStream openStream(TaskId taskId, ExchangeStreamListener listener)
    {
        URI location = uriBuilderFrom(server.getBaseUrl()).appendPath("/v1/task").appendPath(taskId.toString()).appendPath("results/0").build();
        return transportClient.openStream(location, server.getCurrentNode().getInstanceId(), 0, listener);
    }

    private ExchangeStream openScriptedStream(String script, long resumeSequenceId, ExchangeStreamListener listener)
    {
        URI location = uriBuilderFrom(server.getBaseUrl()).appendPath("/v1/test/exchange").appendPath(script).build();
        return transportClient.openStream(location, server.getCurrentNode().getInstanceId(), resumeSequenceId, listener);
    }

    @Test
    public void testRejectsInvalidStreamResponse()
    {
        // the client asks for an unencoded stream, and frames cannot be read from one that a proxy or server encoded anyway
        assertRejected(ImmutableMap.of(CONTENT_ENCODING, "gzip"), "Expected an exchange stream without content encoding from server but got gzip");
        // the producer must say how often it writes, and batch no more than the client accepts
        assertRejected(ImmutableMap.of(TRINO_EXCHANGE_STREAM_KEEPALIVE_INTERVAL_MILLIS_HEADER, ""), "Expected %s header".formatted(TRINO_EXCHANGE_STREAM_KEEPALIVE_INTERVAL_MILLIS_HEADER));
        assertRejected(ImmutableMap.of(TRINO_EXCHANGE_STREAM_KEEPALIVE_INTERVAL_MILLIS_HEADER, "0"), "Expected a positive %s header but got 0".formatted(TRINO_EXCHANGE_STREAM_KEEPALIVE_INTERVAL_MILLIS_HEADER));
        assertRejected(ImmutableMap.of(TRINO_EXCHANGE_STREAM_KEEPALIVE_INTERVAL_MILLIS_HEADER, "5s"), "Expected a valid %s header but got 5s".formatted(TRINO_EXCHANGE_STREAM_KEEPALIVE_INTERVAL_MILLIS_HEADER));
        assertRejected(ImmutableMap.of(TRINO_EXCHANGE_STREAM_MAX_BATCH_BYTES_HEADER, "0"), "Expected a positive %s header of at most 1024 but got 0".formatted(TRINO_EXCHANGE_STREAM_MAX_BATCH_BYTES_HEADER));
        assertRejected(ImmutableMap.of(TRINO_EXCHANGE_STREAM_MAX_BATCH_BYTES_HEADER, "1025"), "Expected a positive %s header of at most 1024 but got 1025".formatted(TRINO_EXCHANGE_STREAM_MAX_BATCH_BYTES_HEADER));
    }

    private static void assertRejected(Map<HeaderName, String> headerChanges, String message)
    {
        Map<HeaderName, String> headers = new LinkedHashMap<>(ImmutableMap.of(
                CONTENT_TYPE, TRINO_EXCHANGE_STREAM,
                TRINO_TASK_INSTANCE_ID_HEADER, "task-instance",
                TRINO_EXCHANGE_STREAM_KEEPALIVE_INTERVAL_MILLIS_HEADER, "5000",
                TRINO_EXCHANGE_STREAM_MAX_BATCH_BYTES_HEADER, "1024"));
        headers.putAll(headerChanges);
        ImmutableListMultimap.Builder<HeaderName, String> responseHeaders = ImmutableListMultimap.builder();
        // an empty value stands for a missing header
        headers.forEach((name, value) -> {
            if (!value.isEmpty()) {
                responseHeaders.put(name, value);
            }
        });
        Request request = preparePost().setUri(URI.create("http://localhost:8080/v1/task/query.1.0.0/results/0/stream")).build();
        TestingResponse response = new TestingResponse(OK, responseHeaders.build(), new byte[0]);
        assertThatThrownBy(() -> new StreamResponseHandler(new FailingListener(), true, 1024).handleHeaders(request, response))
                .describedAs("response with %s", headerChanges)
                .isInstanceOf(PageTransportErrorException.class)
                .hasMessageContaining(message);
    }

    /**
     * A producer that answers a stream with the frames of the script the location names. Like a
     * producer, it ends the response only once the client ends its frames, since a reset could
     * overtake the response.
     */
    @Path("/v1/test/exchange")
    public static class ScriptedProducerResource
    {
        private static final Slice PAGE = createTestingPagesSerdeFactory().createSerializer(Optional.empty()).serialize(new Page(createLongSequenceBlock(0, 10)));

        @ResourceSecurity(INTERNAL_ONLY)
        @POST
        @Path("{script}/stream")
        @Consumes(TRINO_EXCHANGE_STREAM)
        @Produces(TRINO_EXCHANGE_STREAM)
        public Response stream(
                @PathParam("script") String script,
                @HeaderParam(TRINO_PAGE_TOKEN) @DefaultValue("0") long resumeSequenceId,
                InputStream input)
        {
            List<Slice> frames = switch (script) {
                // the pages start at the sequence id of the request
                case "resume" -> ImmutableList.<Slice>builder()
                        .addAll(encodePageBatch(resumeSequenceId, ImmutableList.of(PAGE), false))
                        .add(encodeComplete(resumeSequenceId + 1))
                        .build();
                case "malformed" -> {
                    byte[] frame = encodeComplete(0).getBytes();
                    // the frame type, in the first byte of the header, is one no version of the protocol defines
                    frame[0] = 0x7F;
                    yield ImmutableList.of(Slices.wrappedBuffer(frame));
                }
                case "truncated" -> ImmutableList.of(encodeComplete(0).slice(0, 10));
                // Jersey sends the headers only with the first bytes, so the stream opens with an announcement and then idles
                case "idle" -> ImmutableList.of(encodeNotify(0, PAGE.length()));
                default -> throw new IllegalArgumentException("Unknown script: " + script);
            };
            StreamingOutput body = output -> {
                for (Slice frame : frames) {
                    output.write(frame.getBytes());
                }
                output.flush();
                try {
                    input.transferTo(OutputStream.nullOutputStream());
                }
                catch (IOException _) {
                    // the client reset the stream
                }
            };
            return Response.ok(body)
                    .type(TRINO_EXCHANGE_STREAM)
                    .header(TRINO_TASK_INSTANCE_ID, "task-instance")
                    .header(TRINO_EXCHANGE_STREAM_KEEPALIVE_INTERVAL_MILLIS, HOURS.toMillis(1))
                    .header(TRINO_EXCHANGE_STREAM_MAX_BATCH_BYTES, 1024 * 1024)
                    .build();
        }
    }

    private static class RecordingListener
            implements ExchangeStreamListener
    {
        private final BlockingQueue<String> events = new LinkedBlockingQueue<>();

        public String next()
                throws InterruptedException
        {
            String event = poll(10, SECONDS);
            assertThat(event).describedAs("next stream event").isNotNull();
            return event;
        }

        @Nullable
        public String poll(long timeout, TimeUnit unit)
                throws InterruptedException
        {
            return events.poll(timeout, unit);
        }

        @Override
        public void onOpen(String taskInstanceId, long keepAliveIntervalMillis)
        {
            events.add("open");
        }

        @Override
        public void onError(Throwable failure)
        {
            events.add("error " + failure.getClass().getSimpleName());
        }

        @Override
        public void onNotify(long sequenceId, int nextPageBytes)
        {
            events.add("notify %s".formatted(sequenceId));
        }

        @Override
        public void onPageBatch(long startSequenceId, List<Slice> pages)
        {
            events.add("pageBatch %s".formatted(startSequenceId));
        }

        @Override
        public void onComplete(long finalSequenceId)
        {
            events.add("complete %s".formatted(finalSequenceId));
        }

        @Override
        public void onStreamFailed(int errorCode, String message)
        {
            events.add("streamFailed %s".formatted(errorCode));
        }

        @Override
        public void onKeepAliveAck()
        {
            events.add("keepAliveAck");
        }
    }

    private static class FailingListener
            implements ExchangeStreamListener
    {
        @Override
        public void onOpen(String taskInstanceId, long keepAliveIntervalMillis)
        {
            throw new AssertionError("invalid stream opened");
        }

        @Override
        public void onError(Throwable failure)
        {
            throw new AssertionError("unexpected error", failure);
        }

        @Override
        public void onNotify(long sequenceId, int nextPageBytes)
        {
            throw new AssertionError("unexpected frame");
        }

        @Override
        public void onPageBatch(long startSequenceId, List<Slice> pages)
        {
            throw new AssertionError("unexpected frame");
        }

        @Override
        public void onComplete(long finalSequenceId)
        {
            throw new AssertionError("unexpected frame");
        }

        @Override
        public void onStreamFailed(int errorCode, String message)
        {
            throw new AssertionError("unexpected frame");
        }

        @Override
        public void onKeepAliveAck()
        {
            throw new AssertionError("unexpected frame");
        }
    }
}
