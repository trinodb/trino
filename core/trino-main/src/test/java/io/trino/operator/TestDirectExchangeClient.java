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
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.configuration.secrets.SecretsResolver;
import io.airlift.http.client.HeaderName;
import io.airlift.http.client.HttpClientConfig;
import io.airlift.http.client.HttpStatus;
import io.airlift.http.client.Request;
import io.airlift.http.client.Response;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.http.client.testing.TestingResponse;
import io.airlift.node.NodeInfo;
import io.airlift.slice.Slice;
import io.airlift.tracing.Tracing;
import io.airlift.units.DataSize;
import io.airlift.units.DataSize.Unit;
import io.airlift.units.Duration;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.trino.FeaturesConfig;
import io.trino.FeaturesConfig.DataIntegrityVerification;
import io.trino.block.BlockAssertions;
import io.trino.exchange.ExchangeManagerConfig;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.exchange.ExchangeMetricsCollector;
import io.trino.execution.StageId;
import io.trino.execution.TaskFailureListener;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.PageDeserializer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.buffer.PartitionedOutputBuffer;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.memory.context.SimpleLocalMemoryContext;
import io.trino.operator.LoopbackExchangeTransport.Producer;
import io.trino.server.PagesInputStreamFactory;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spi.TrinoTransportException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.Maps.uniqueIndex;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static io.airlift.concurrent.MoreFutures.tryGetFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.trino.TrinoMediaTypes.TRINO_PAGES;
import static io.trino.execution.TestSqlTaskExecution.TASK_ID;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPagePositionCount;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.server.InternalHeaders.TRINO_BUFFER_COMPLETE_HEADER;
import static io.trino.server.InternalHeaders.TRINO_PAGE_NEXT_TOKEN_HEADER;
import static io.trino.server.InternalHeaders.TRINO_PAGE_TOKEN_HEADER;
import static io.trino.server.InternalHeaders.TRINO_TASK_FAILED_HEADER;
import static io.trino.server.InternalHeaders.TRINO_TASK_INSTANCE_ID_HEADER;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.exchange.ExchangeId.createRandomExchangeId;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Math.toIntExact;
import static java.util.Collections.nCopies;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestDirectExchangeClient
{
    private static final DataSize MAX_RESPONSE_CONTENT_LENGTH = DataSize.of(32, Unit.MEGABYTE);

    private ScheduledExecutorService scheduler;
    private ExecutorService pageBufferClientCallbackExecutor;
    private PagesSerdeFactory serdeFactory;

    @BeforeAll
    public void setUp()
    {
        scheduler = newScheduledThreadPool(4, daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
        pageBufferClientCallbackExecutor = Executors.newSingleThreadExecutor();
        serdeFactory = createTestingPagesSerdeFactory(LZ4);
    }

    @AfterAll
    public void tearDown()
    {
        if (scheduler != null) {
            scheduler.shutdownNow();
            scheduler = null;
        }
        if (pageBufferClientCallbackExecutor != null) {
            pageBufferClientCallbackExecutor.shutdownNow();
            pageBufferClientCallbackExecutor = null;
        }
        serdeFactory = null;
    }

    @Test
    public void testHappyPath()
            throws Exception
    {
        DataSize maxResponseSize = DataSize.of(10, Unit.MEGABYTE);
        MockExchangeRequestProcessor processor = new MockExchangeRequestProcessor(maxResponseSize);

        List<Slice> pages = ImmutableList.of(createSerializedPage(1), createSerializedPage(2), createSerializedPage(3));

        URI location = URI.create("http://localhost:8080");
        pages.forEach(page -> processor.addPage(location, page));
        processor.setComplete(location);

        TestingDirectExchangeBuffer buffer = new TestingDirectExchangeBuffer(DataSize.of(1, Unit.MEGABYTE));

        @SuppressWarnings("resource")
        DirectExchangeClient exchangeClient = createDirectExchangeClient(buffer, maxResponseSize, processor);

        assertThat(buffer.getAllTasks()).isEmpty();
        assertThat(buffer.getPages().asMap()).isEmpty();
        assertThat(buffer.getFinishedTasks()).isEmpty();
        assertThat(buffer.getFailedTasks().asMap()).isEmpty();
        assertThat(buffer.isNoMoreTasks()).isFalse();

        TaskId taskId = new TaskId(new StageId("query", 1), 0, 0);
        exchangeClient.addLocation(taskId, location, "node-instance");
        assertThat(buffer.getAllTasks()).containsExactly(taskId);
        exchangeClient.noMoreLocations();
        assertThat(buffer.isNoMoreTasks()).isTrue();

        buffer.whenTaskFinished(taskId).get(10, SECONDS);
        assertThat(buffer.getFinishedTasks()).containsExactly(taskId);
        assertThat(buffer.getPages().get(taskId)).hasSize(3);
        assertThat(buffer.getFailedTasks().asMap()).isEmpty();

        assertThat(exchangeClient.isFinished()).isFalse();
        buffer.setFinished(true);
        assertThat(exchangeClient.isFinished()).isTrue();

        DirectExchangeClientStatus status = exchangeClient.getStatus();
        assertThat(status.getBufferedPages()).isEqualTo(0);

        // client should have sent only 3 requests: GET the pages, GET the completion signal, then DELETE the buffer
        assertStatus(getOnlyElement(exchangeClient.getPageBufferClientStatuses()), location, "closed", 3, 3, 3, "not scheduled");
        assertThat(status.getRequestDuration().getDigest().getCount()).isEqualTo(2.0);

        exchangeClient.close();

        assertEventually(() -> assertThat(getOnlyElement(exchangeClient.getPageBufferClientStatuses()).getHttpRequestState())
                .describedAs("httpRequestState")
                .isEqualTo("not scheduled"));

        assertThat(buffer.getFinishedTasks()).containsExactly(taskId);
        assertThat(buffer.getFailedTasks().asMap()).isEmpty();
        assertThat(buffer.getPages().size()).isEqualTo(3);
    }

    @Test
    public void testStreamingHappyPath()
    {
        DataSize maxResponseSize = DataSize.of(10, Unit.MEGABYTE);
        MockExchangeRequestProcessor processor = new MockExchangeRequestProcessor(maxResponseSize);

        URI location = URI.create("http://localhost:8080");
        processor.addPage(location, createPage(1));
        processor.addPage(location, createPage(2));
        processor.addPage(location, createPage(3));
        processor.setComplete(location);

        @SuppressWarnings("resource")
        DirectExchangeClient exchangeClient = createDirectExchangeClient(
                new StreamingDirectExchangeBuffer(scheduler, DataSize.of(32, Unit.MEGABYTE)),
                maxResponseSize,
                processor);

        exchangeClient.addLocation(new TaskId(new StageId("query", 1), 0, 0), location, "node-instance");
        exchangeClient.noMoreLocations();

        assertThat(exchangeClient.isFinished()).isFalse();
        assertPageEquals(getNextPage(exchangeClient), createPage(1));
        assertThat(exchangeClient.isFinished()).isFalse();
        assertPageEquals(getNextPage(exchangeClient), createPage(2));
        assertThat(exchangeClient.isFinished()).isFalse();
        assertPageEquals(getNextPage(exchangeClient), createPage(3));
        assertThat(getNextPage(exchangeClient)).isNull();
        assertThat(exchangeClient.isFinished()).isTrue();

        DirectExchangeClientStatus status = exchangeClient.getStatus();
        assertThat(status.getBufferedPages()).isEqualTo(0);

        // client should have sent only 3 requests: GET the pages, GET the completion signal, then DELETE the buffer
        assertStatus(getOnlyElement(exchangeClient.getPageBufferClientStatuses()), location, "closed", 3, 3, 3, "not scheduled");

        exchangeClient.close();
    }

    @Test
    public void testAddLocation()
            throws Exception
    {
        DataSize maxResponseSize = DataSize.of(10, Unit.MEGABYTE);
        MockExchangeRequestProcessor processor = new MockExchangeRequestProcessor(maxResponseSize);

        TaskId task1 = new TaskId(new StageId("query", 1), 0, 0);
        TaskId task2 = new TaskId(new StageId("query", 1), 1, 0);
        TaskId task3 = new TaskId(new StageId("query", 1), 2, 0);

        URI location1 = URI.create("http://localhost:8080/1");
        URI location2 = URI.create("http://localhost:8080/2");
        URI location3 = URI.create("http://localhost:8080/3");

        processor.addPage(location1, createSerializedPage(1));
        processor.addPage(location1, createSerializedPage(2));

        TestingDirectExchangeBuffer buffer = new TestingDirectExchangeBuffer(DataSize.of(1, Unit.MEGABYTE));

        @SuppressWarnings("resource")
        DirectExchangeClient exchangeClient = createDirectExchangeClient(buffer, maxResponseSize, processor);

        assertThat(buffer.getAllTasks()).isEmpty();
        assertThat(buffer.getPages().asMap()).isEmpty();
        assertThat(buffer.getFinishedTasks()).isEmpty();
        assertThat(buffer.getFailedTasks().asMap()).isEmpty();
        assertThat(buffer.isNoMoreTasks()).isFalse();

        exchangeClient.addLocation(task1, location1, "node-instance");
        assertThat(buffer.getAllTasks()).containsExactly(task1);
        assertTaskIsNotFinished(buffer, task1);

        processor.setComplete(location1);
        buffer.whenTaskFinished(task1).get(10, SECONDS);
        assertThat(buffer.getPages().get(task1)).hasSize(2);
        assertThat(buffer.getFinishedTasks()).containsExactly(task1);

        exchangeClient.addLocation(task2, location2, "node-instance");
        assertThat(buffer.getAllTasks()).containsExactlyInAnyOrder(task1, task2);
        assertTaskIsNotFinished(buffer, task2);

        processor.setComplete(location2);
        buffer.whenTaskFinished(task2).get(10, SECONDS);
        assertThat(buffer.getFinishedTasks()).containsExactlyInAnyOrder(task1, task2);
        assertThat(buffer.getPages().get(task2)).isEmpty();

        exchangeClient.addLocation(task3, location3, "node-instance");
        assertThat(buffer.getAllTasks()).containsExactlyInAnyOrder(task1, task2, task3);
        assertTaskIsNotFinished(buffer, task3);

        exchangeClient.noMoreLocations();
        assertThat(buffer.isNoMoreTasks()).isTrue();

        assertThat(buffer.getAllTasks()).containsExactlyInAnyOrder(task1, task2, task3);
        assertTaskIsNotFinished(buffer, task3);

        exchangeClient.close();
        buffer.whenTaskFinished(task3).get(10, SECONDS);
        assertThat(buffer.getFinishedTasks()).containsExactlyInAnyOrder(task1, task2, task3);
        assertThat(buffer.getFailedTasks().asMap()).isEmpty();

        assertEventually(() -> assertThat(exchangeClient.getPageBufferClientStatuses().get(0).getHttpRequestState())
                .describedAs("httpRequestState")
                .isEqualTo("not scheduled"));
        assertEventually(() -> assertThat(exchangeClient.getPageBufferClientStatuses().get(1).getHttpRequestState())
                .describedAs("httpRequestState")
                .isEqualTo("not scheduled"));
        assertEventually(() -> assertThat(exchangeClient.getPageBufferClientStatuses().get(2).getHttpRequestState())
                .describedAs("httpRequestState")
                .isEqualTo("not scheduled"));

        assertThat(exchangeClient.isFinished()).isTrue();
    }

    @Test
    @Timeout(10)
    public void testStreamingAddLocation()
            throws Exception
    {
        DataSize maxResponseSize = DataSize.of(10, Unit.MEGABYTE);
        MockExchangeRequestProcessor processor = new MockExchangeRequestProcessor(maxResponseSize);

        @SuppressWarnings("resource")
        DirectExchangeClient exchangeClient = createDirectExchangeClient(
                new StreamingDirectExchangeBuffer(scheduler, DataSize.of(32, Unit.MEGABYTE)),
                maxResponseSize,
                new TestingHttpClient(processor, newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-testAddLocation-%s"))));

        URI location1 = URI.create("http://localhost:8081/foo");
        processor.addPage(location1, createPage(1));
        processor.addPage(location1, createPage(2));
        processor.addPage(location1, createPage(3));
        processor.setComplete(location1);
        exchangeClient.addLocation(new TaskId(new StageId("query", 1), 0, 0), location1, "node-instance");

        assertThat(exchangeClient.isFinished()).isFalse();
        assertPageEquals(getNextPage(exchangeClient), createPage(1));
        assertThat(exchangeClient.isFinished()).isFalse();
        assertPageEquals(getNextPage(exchangeClient), createPage(2));
        assertThat(exchangeClient.isFinished()).isFalse();
        assertPageEquals(getNextPage(exchangeClient), createPage(3));

        assertThat(exchangeClient.pollPage()).isNull();
        ListenableFuture<Void> firstBlocked = exchangeClient.isBlocked();
        assertThat(tryGetFutureValue(firstBlocked, 10, MILLISECONDS)).isEmpty();
        assertThat(firstBlocked.isDone()).isFalse();

        assertThat(exchangeClient.pollPage()).isNull();
        ListenableFuture<Void> secondBlocked = exchangeClient.isBlocked();
        assertThat(tryGetFutureValue(secondBlocked, 10, MILLISECONDS)).isEmpty();
        assertThat(secondBlocked.isDone()).isFalse();

        assertThat(exchangeClient.pollPage()).isNull();
        ListenableFuture<Void> thirdBlocked = exchangeClient.isBlocked();
        assertThat(tryGetFutureValue(thirdBlocked, 10, MILLISECONDS)).isEmpty();
        assertThat(thirdBlocked.isDone()).isFalse();

        thirdBlocked.cancel(true);
        assertThat(thirdBlocked.isDone()).isTrue();
        assertThat(tryGetFutureValue(firstBlocked, 10, MILLISECONDS)).isEmpty();
        assertThat(firstBlocked.isDone()).isFalse();
        assertThat(tryGetFutureValue(secondBlocked, 10, MILLISECONDS)).isEmpty();
        assertThat(secondBlocked.isDone()).isFalse();

        assertThat(exchangeClient.isFinished()).isFalse();

        URI location2 = URI.create("http://localhost:8082/bar");
        processor.addPage(location2, createPage(4));
        processor.addPage(location2, createPage(5));
        processor.addPage(location2, createPage(6));
        processor.setComplete(location2);
        exchangeClient.addLocation(new TaskId(new StageId("query", 1), 1, 0), location2, "node-instance");

        tryGetFutureValue(firstBlocked, 5, SECONDS);
        assertThat(firstBlocked.isDone()).isTrue();
        tryGetFutureValue(secondBlocked, 5, SECONDS);
        assertThat(secondBlocked.isDone()).isTrue();

        assertThat(exchangeClient.isFinished()).isFalse();
        assertPageEquals(getNextPage(exchangeClient), createPage(4));
        assertThat(exchangeClient.isFinished()).isFalse();
        assertPageEquals(getNextPage(exchangeClient), createPage(5));
        assertThat(exchangeClient.isFinished()).isFalse();
        assertPageEquals(getNextPage(exchangeClient), createPage(6));

        assertThat(tryGetFutureValue(exchangeClient.isBlocked(), 10, MILLISECONDS)).isEmpty();
        assertThat(exchangeClient.isFinished()).isFalse();

        exchangeClient.noMoreLocations();
        // The transition to closed may happen asynchronously, since it requires that all the HTTP clients
        // receive a final GONE response, so just spin until it's closed or the test times out.
        while (!exchangeClient.isFinished()) {
            Thread.sleep(1);
        }
        exchangeClient.close();

        Map<URI, PageBufferClientStatus> statuses = uniqueIndex(exchangeClient.getPageBufferClientStatuses(), PageBufferClientStatus::getUri);
        assertStatus(statuses.get(location1), location1, "closed", 3, 3, 3, "not scheduled");
        assertStatus(statuses.get(location2), location2, "closed", 3, 3, 3, "not scheduled");
    }

    @Test
    public void testStreamingTaskFailure()
    {
        DataSize maxResponseSize = DataSize.of(10, Unit.MEGABYTE);
        MockExchangeRequestProcessor processor = new MockExchangeRequestProcessor(maxResponseSize);

        TaskId task1 = new TaskId(new StageId("query", 1), 0, 0);
        TaskId task2 = new TaskId(new StageId("query", 1), 1, 0);

        URI location1 = URI.create("http://localhost:8080/1");
        URI location2 = URI.create("http://localhost:8080/2");

        processor.addPage(location1, createPage(1));

        StreamingDirectExchangeBuffer buffer = new StreamingDirectExchangeBuffer(scheduler, DataSize.of(1, Unit.MEGABYTE));

        DirectExchangeClient exchangeClient = createDirectExchangeClient(
                buffer,
                maxResponseSize,
                new Duration(1, SECONDS),
                new TestingHttpClient(processor, scheduler));

        exchangeClient.addLocation(task1, location1, "node-instance");
        exchangeClient.addLocation(task2, location2, "node-instance");

        assertPageEquals(getNextPage(exchangeClient), createPage(1));

        processor.setComplete(location1);

        assertThat(tryGetFutureValue(exchangeClient.isBlocked(), 10, MILLISECONDS)).isEmpty();

        RuntimeException randomException = new RuntimeException("randomfailure");
        processor.setFailed(location2, randomException);

        assertThatThrownBy(() -> getNextPage(exchangeClient)).hasMessageContaining("Encountered too many errors talking to a worker node");

        assertThat(exchangeClient.isFinished()).isFalse();
    }

    @Test
    public void testDeduplicationTaskFailure()
            throws Exception
    {
        DataSize maxResponseSize = DataSize.of(10, Unit.MEGABYTE);
        MockExchangeRequestProcessor processor = new MockExchangeRequestProcessor(maxResponseSize);

        TaskId attempt0Task1 = new TaskId(new StageId("query", 1), 0, 0);
        TaskId attempt1Task1 = new TaskId(new StageId("query", 1), 1, 0);
        TaskId attempt1Task2 = new TaskId(new StageId("query", 1), 2, 0);

        URI attempt0Task1Location = URI.create("http://localhost:8080/1/0");
        URI attempt1Task1Location = URI.create("http://localhost:8080/1/1");
        URI attempt1Task2Location = URI.create("http://localhost:8080/2/1");

        processor.setFailed(attempt0Task1Location, new RuntimeException("randomfailure"));
        processor.addPage(attempt1Task1Location, createPage(1));
        processor.setComplete(attempt1Task1Location);
        processor.setFailed(attempt1Task2Location, new RuntimeException("randomfailure"));

        DeduplicatingDirectExchangeBuffer buffer = new DeduplicatingDirectExchangeBuffer(
                scheduler,
                DataSize.of(1, Unit.MEGABYTE),
                RetryPolicy.QUERY,
                new ExchangeManagerRegistry(OpenTelemetry.noop(), Tracing.noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig()),
                Optional.of(new ExchangeMetricsCollector(ImmutableList::of, java.time.Duration.ofMillis(1))),
                new QueryId("query"),
                Span.getInvalid(),
                createRandomExchangeId());

        DirectExchangeClient exchangeClient = createDirectExchangeClient(
                buffer,
                maxResponseSize,
                new Duration(1, SECONDS),
                new TestingHttpClient(processor, scheduler));

        exchangeClient.addLocation(attempt0Task1, attempt0Task1Location, "node-instance");
        assertThat(tryGetFutureValue(exchangeClient.isBlocked(), 10, MILLISECONDS)).isEmpty();

        exchangeClient.addLocation(attempt1Task1, attempt1Task1Location, "node-instance");
        exchangeClient.addLocation(attempt1Task2, attempt1Task2Location, "node-instance");
        assertThat(tryGetFutureValue(exchangeClient.isBlocked(), 10, MILLISECONDS)).isEmpty();

        exchangeClient.noMoreLocations();
        exchangeClient.isBlocked().get(10, SECONDS);

        assertThatThrownBy(() -> getNextPage(exchangeClient)).hasMessageContaining("Encountered too many errors talking to a worker node");

        assertThat(exchangeClient.isFinished()).isFalse();
    }

    @Test
    public void testDeduplication()
            throws Exception
    {
        DataSize maxResponseSize = DataSize.of(10, Unit.MEGABYTE);
        MockExchangeRequestProcessor processor = new MockExchangeRequestProcessor(maxResponseSize);

        TaskId taskP0A0 = new TaskId(new StageId("query", 1), 0, 0);
        TaskId taskP1A0 = new TaskId(new StageId("query", 1), 1, 0);
        TaskId taskP0A1 = new TaskId(new StageId("query", 1), 0, 1);

        URI locationP0A0 = URI.create("http://localhost:8080/1");
        URI locationP1A0 = URI.create("http://localhost:8080/2");
        URI locationP0A1 = URI.create("http://localhost:8080/3");

        processor.addPage(locationP1A0, createSerializedPage(1));
        processor.addPage(locationP0A1, createSerializedPage(2));
        processor.addPage(locationP0A1, createSerializedPage(3));

        @SuppressWarnings("resource")
        DirectExchangeClient exchangeClient = createDirectExchangeClient(
                new DeduplicatingDirectExchangeBuffer(
                        scheduler,
                        DataSize.of(1, Unit.KILOBYTE),
                        RetryPolicy.QUERY,
                        new ExchangeManagerRegistry(OpenTelemetry.noop(), Tracing.noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig()),
                        Optional.of(new ExchangeMetricsCollector(ImmutableList::of, java.time.Duration.ofMillis(1))),
                        new QueryId("query"),
                        Span.getInvalid(),
                        createRandomExchangeId()),
                maxResponseSize,
                new Duration(1, SECONDS),
                new TestingHttpClient(processor, scheduler));

        exchangeClient.addLocation(taskP0A0, locationP0A0, "node-instance");
        exchangeClient.addLocation(taskP1A0, locationP1A0, "node-instance");
        exchangeClient.addLocation(taskP0A1, locationP0A1, "node-instance");

        processor.setComplete(locationP0A0);
        // Failing attempt 0. Results from all tasks for attempt 0 must be discarded.
        processor.setFailed(locationP1A0, new RuntimeException("failure"));
        processor.setComplete(locationP0A1);

        assertThat(exchangeClient.isFinished()).isFalse();
        assertThatThrownBy(() -> exchangeClient.isBlocked().get(50, MILLISECONDS))
                .isInstanceOf(TimeoutException.class);

        exchangeClient.noMoreLocations();
        exchangeClient.isBlocked().get(10, SECONDS);

        List<Page> pages = new ArrayList<>();
        PageDeserializer deserializer = serdeFactory.createDeserializer(Optional.empty());
        while (!exchangeClient.isFinished()) {
            Slice page = exchangeClient.pollPage();
            if (page == null) {
                break;
            }
            pages.add(deserializer.deserialize(page));
        }

        assertThat(pages).hasSize(2);
        assertThat(pages.stream().map(Page::getPositionCount).collect(toImmutableSet())).containsAll(ImmutableList.of(2, 3));
        assertEventually(() -> assertThat(exchangeClient.isFinished()).isTrue());

        assertEventually(() -> {
            assertThat(exchangeClient.getPageBufferClientStatuses().get(0).getHttpRequestState())
                    .describedAs("httpRequestState")
                    .isEqualTo("not scheduled");
            assertThat(exchangeClient.getPageBufferClientStatuses().get(1).getHttpRequestState())
                    .describedAs("httpRequestState")
                    .isEqualTo("not scheduled");
            assertThat(exchangeClient.getPageBufferClientStatuses().get(2).getHttpRequestState())
                    .describedAs("httpRequestState")
                    .isEqualTo("not scheduled");
        });

        exchangeClient.close();
    }

    @Test
    public void testDeduplicationReleasesMemoryOfPreviousAttempt()
    {
        DataSize maxResponseSize = DataSize.of(10, Unit.MEGABYTE);
        MockExchangeRequestProcessor processor = new MockExchangeRequestProcessor(maxResponseSize);

        TaskId taskP0A0 = new TaskId(new StageId("query", 1), 0, 0);
        TaskId taskP0A1 = new TaskId(new StageId("query", 1), 0, 1);
        TaskId taskP0A2 = new TaskId(new StageId("query", 1), 0, 2);
        URI locationP0A0 = URI.create("http://localhost:8080/1");
        URI locationP0A1 = URI.create("http://localhost:8080/2");
        URI locationP0A2 = URI.create("http://localhost:8080/3");
        processor.addPage(locationP0A0, createSerializedPage(1));

        DeduplicatingDirectExchangeBuffer buffer = new DeduplicatingDirectExchangeBuffer(
                scheduler,
                DataSize.of(1, Unit.KILOBYTE),
                RetryPolicy.QUERY,
                new ExchangeManagerRegistry(OpenTelemetry.noop(), Tracing.noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig()),
                Optional.empty(),
                new QueryId("query"),
                Span.getInvalid(),
                createRandomExchangeId());
        LocalMemoryContext memoryContext = new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test");

        try (DirectExchangeClient exchangeClient = new DirectExchangeClient(
                "localhost",
                DataIntegrityVerification.ABORT,
                buffer,
                maxResponseSize,
                MAX_RESPONSE_CONTENT_LENGTH,
                1,
                new Duration(1, SECONDS),
                true,
                new TestingHttpClient(processor, scheduler),
                scheduler,
                memoryContext,
                pageBufferClientCallbackExecutor,
                (_, _) -> {})) {
            exchangeClient.addLocation(taskP0A0, locationP0A0, "node-instance");
            assertEventually(() -> assertThat(memoryContext.getBytes())
                    .isPositive()
                    .isEqualTo(buffer.getRetainedSizeInBytes()));

            // a task of the next attempt makes the buffer drop the page of the first attempt
            exchangeClient.addLocation(taskP0A1, locationP0A1, "node-instance");
            assertThat(buffer.getRetainedSizeInBytes()).isZero();
            assertThat(memoryContext.getBytes()).isZero();

            // a location added after close must not touch the released memory context
            exchangeClient.close();
            memoryContext.close();
            exchangeClient.addLocation(taskP0A2, locationP0A2, "node-instance");
        }
    }

    @Test
    public void testTaskFailure()
            throws Exception
    {
        DataSize maxResponseSize = DataSize.of(10, Unit.MEGABYTE);
        MockExchangeRequestProcessor processor = new MockExchangeRequestProcessor(maxResponseSize);

        TaskId task1 = new TaskId(new StageId("query", 1), 0, 0);
        TaskId task2 = new TaskId(new StageId("query", 1), 1, 0);
        TaskId task3 = new TaskId(new StageId("query", 1), 2, 0);
        TaskId task4 = new TaskId(new StageId("query", 1), 3, 0);

        URI location1 = URI.create("http://localhost:8080/1");
        URI location2 = URI.create("http://localhost:8080/2");
        URI location3 = URI.create("http://localhost:8080/3");
        URI location4 = URI.create("http://localhost:8080/4");

        processor.addPage(location1, createSerializedPage(1));
        processor.addPage(location4, createSerializedPage(2));
        processor.addPage(location4, createSerializedPage(3));

        TestingDirectExchangeBuffer buffer = new TestingDirectExchangeBuffer(DataSize.of(1, Unit.MEGABYTE));

        Set<TaskId> failedTasks = ConcurrentHashMap.newKeySet();
        CountDownLatch latch = new CountDownLatch(2);

        @SuppressWarnings("resource")
        DirectExchangeClient exchangeClient = createDirectExchangeClient(
                DataIntegrityVerification.ABORT,
                buffer,
                maxResponseSize,
                1,
                new Duration(1, SECONDS),
                new TestingHttpClient(processor, scheduler),
                new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test"),
                (taskId, _) -> {
                    failedTasks.add(taskId);
                    latch.countDown();
                });

        assertThat(buffer.getAllTasks()).isEmpty();
        assertThat(buffer.getPages().asMap()).isEmpty();
        assertThat(buffer.getFinishedTasks()).isEmpty();
        assertThat(buffer.getFailedTasks().asMap()).isEmpty();
        assertThat(buffer.isNoMoreTasks()).isFalse();

        exchangeClient.addLocation(task1, location1, "node-instance");
        assertThat(buffer.getAllTasks()).containsExactly(task1);
        assertTaskIsNotFinished(buffer, task1);

        processor.setComplete(location1);
        buffer.whenTaskFinished(task1).get(10, SECONDS);
        assertThat(buffer.getPages().get(task1)).hasSize(1);
        assertThat(buffer.getFinishedTasks()).containsExactly(task1);

        exchangeClient.addLocation(task2, location2, "node-instance");
        assertThat(buffer.getAllTasks()).containsExactlyInAnyOrder(task1, task2);
        assertTaskIsNotFinished(buffer, task2);

        RuntimeException randomException = new RuntimeException("randomfailure");
        processor.setFailed(location2, randomException);
        buffer.whenTaskFailed(task2).get(10, SECONDS);

        assertThat(buffer.getFinishedTasks()).containsExactly(task1);
        assertThat(buffer.getFailedTasks().keySet()).containsExactly(task2);
        assertThat(buffer.getPages().get(task2)).isEmpty();

        exchangeClient.addLocation(task3, location3, "node-instance");
        assertThat(buffer.getAllTasks()).containsExactlyInAnyOrder(task1, task2, task3);
        assertTaskIsNotFinished(buffer, task2);
        assertTaskIsNotFinished(buffer, task3);

        TrinoException trinoException = new TrinoException(GENERIC_INTERNAL_ERROR, "generic internal error");
        processor.setFailed(location3, trinoException);
        buffer.whenTaskFailed(task3).get(10, SECONDS);

        assertThat(buffer.getFinishedTasks()).containsExactly(task1);
        assertThat(buffer.getFailedTasks().keySet()).containsExactlyInAnyOrder(task2, task3);
        assertThat(buffer.getPages().get(task2)).isEmpty();
        assertThat(buffer.getPages().get(task3)).isEmpty();

        assertThat(latch.await(10, SECONDS)).isTrue();
        assertThat(failedTasks).isEqualTo(ImmutableSet.of(task2, task3));

        exchangeClient.addLocation(task4, location4, "node-instance");
        assertThat(buffer.getAllTasks()).containsExactlyInAnyOrder(task1, task2, task3, task4);
        assertTaskIsNotFinished(buffer, task4);

        processor.setComplete(location4);
        buffer.whenTaskFinished(task4).get(10, SECONDS);
        assertThat(buffer.getPages().get(task4)).hasSize(2);
        assertThat(buffer.getFinishedTasks()).containsExactlyInAnyOrder(task1, task4);

        assertThat(exchangeClient.isFinished()).isFalse();
        buffer.setFinished(true);
        assertThat(exchangeClient.isFinished()).isTrue();

        exchangeClient.close();

        assertEventually(() -> assertThat(exchangeClient.getPageBufferClientStatuses().get(0).getHttpRequestState())
                .describedAs("httpRequestState")
                .isEqualTo("not scheduled"));
        assertEventually(() -> assertThat(exchangeClient.getPageBufferClientStatuses().get(1).getHttpRequestState())
                .describedAs("httpRequestState")
                .isEqualTo("not scheduled"));
        assertEventually(() -> assertThat(exchangeClient.getPageBufferClientStatuses().get(2).getHttpRequestState())
                .describedAs("httpRequestState")
                .isEqualTo("not scheduled"));
        assertEventually(() -> assertThat(exchangeClient.getPageBufferClientStatuses().get(3).getHttpRequestState())
                .describedAs("httpRequestState")
                .isEqualTo("not scheduled"));

        assertThat(buffer.getFinishedTasks()).containsExactlyInAnyOrder(task1, task4);
        assertThat(buffer.getFailedTasks().keySet()).containsExactlyInAnyOrder(task2, task3);
        assertThat(buffer.getFailedTasks().asMap().get(task2)).hasSize(1);
        assertThat(buffer.getFailedTasks().asMap().get(task2).iterator().next()).isInstanceOf(TrinoTransportException.class);
        assertThat(buffer.getFailedTasks().asMap().get(task3)).hasSize(1);
        assertThat(buffer.getFailedTasks().asMap().get(task3).iterator().next()).isEqualTo(trinoException);

        assertThat(exchangeClient.isFinished()).isTrue();
    }

    private static void assertTaskIsNotFinished(TestingDirectExchangeBuffer buffer, TaskId task)
    {
        assertThatThrownBy(() -> buffer.whenTaskFinished(task).get(50, MILLISECONDS))
                .isInstanceOf(TimeoutException.class);
    }

    @Test
    public void testStreamingBufferLimit()
    {
        DataSize maxResponseSize = DataSize.ofBytes(1);
        MockExchangeRequestProcessor processor = new MockExchangeRequestProcessor(maxResponseSize);

        URI location = URI.create("http://localhost:8080");

        // add a pages
        processor.addPage(location, createPage(1));
        processor.addPage(location, createPage(2));
        processor.addPage(location, createPage(3));
        processor.setComplete(location);

        @SuppressWarnings("resource")
        DirectExchangeClient exchangeClient = createDirectExchangeClient(
                new StreamingDirectExchangeBuffer(scheduler, DataSize.ofBytes(1)),
                maxResponseSize,
                new TestingHttpClient(processor, newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-testBufferLimit-%s"))));

        exchangeClient.addLocation(new TaskId(new StageId("query", 1), 0, 0), location, "node-instance");
        exchangeClient.noMoreLocations();
        assertThat(exchangeClient.isFinished()).isFalse();

        long start = System.nanoTime();
        for (int pageNumber = 1; pageNumber <= 3; pageNumber++) {
            // wait for a page to be fetched
            do {
                // there is no thread coordination here, so sleep is the best we can do
                assertThat(Duration.nanosSince(start)).isLessThan(new Duration(5, SECONDS));
                sleepUninterruptibly(100, MILLISECONDS);
            }
            while (exchangeClient.getStatus().getBufferedPages() == 0);

            // client should have sent a single request for a single page
            assertThat(exchangeClient.getStatus().getBufferedPages()).isEqualTo(1);
            assertThat(exchangeClient.getStatus().getBufferedBytes()).isGreaterThan(0);
            assertStatus(getOnlyElement(exchangeClient.getPageBufferClientStatuses()), location, "queued", pageNumber, pageNumber, pageNumber, "not scheduled");

            // remove the page
            assertPageEquals(exchangeClient.pollPage(), createPage(pageNumber));
        }

        // wait for client to decide there are no more pages
        assertThat(getNextPage(exchangeClient)).isNull();
        assertThat(exchangeClient.getStatus().getBufferedPages()).isEqualTo(0);
        assertThat(exchangeClient.isFinished()).isTrue();
        exchangeClient.close();
        assertStatus(getOnlyElement(exchangeClient.getPageBufferClientStatuses()), location, "closed", 3, 5, 5, "not scheduled");
    }

    @Test
    public void testStreamingAbortOnDataCorruption()
    {
        URI location = URI.create("http://localhost:8080");
        DirectExchangeClient exchangeClient = setUpDataCorruption(DataIntegrityVerification.ABORT, location);

        assertThatThrownBy(() -> getNextPage(exchangeClient))
                .isInstanceOf(TrinoException.class)
                .hasMessageMatching("Checksum verification failure on localhost when reading from http://localhost:8080/0: Data corruption, read checksum: 0x7d7292e0ba4ce122, calculated checksum: 0x251e82faf1acd745");

        exchangeClient.close();
    }

    @Test
    public void testStreamingRetryDataCorruption()
    {
        URI location = URI.create("http://localhost:8080");
        DirectExchangeClient exchangeClient = setUpDataCorruption(DataIntegrityVerification.RETRY, location);

        assertThat(exchangeClient.isFinished()).isFalse();
        assertPageEquals(getNextPage(exchangeClient), createPage(1));
        assertThat(exchangeClient.isFinished()).isFalse();
        assertPageEquals(getNextPage(exchangeClient), createPage(2));
        assertThat(getNextPage(exchangeClient)).isNull();
        assertThat(exchangeClient.isFinished()).isTrue();
        exchangeClient.close();

        DirectExchangeClientStatus status = exchangeClient.getStatus();
        assertThat(status.getBufferedPages()).isEqualTo(0);
        assertThat(status.getBufferedBytes()).isEqualTo(0);

        assertStatus(getOnlyElement(exchangeClient.getPageBufferClientStatuses()), location, "closed", 2, 4, 4, "not scheduled");
    }

    @Test
    public void testStreamingWithoutDataIntegrityVerification()
            throws Exception
    {
        FeaturesConfig featuresConfig = new FeaturesConfig()
                .setExchangeDataIntegrityVerification(DataIntegrityVerification.NONE);

        Page expectedPage = createPage(1);
        Slice serializedPage = createSerializedPage(1);
        ByteArrayOutputStream encodedBody = new ByteArrayOutputStream();
        new PagesInputStreamFactory(featuresConfig).write(encodedBody, ImmutableList.of(serializedPage));
        byte[] payload = encodedBody.toByteArray();

        URI location = URI.create("http://localhost:8080");
        TestingHttpClient.Processor processor = request -> {
            if (request.getMethod().equals("DELETE")) {
                return new TestingResponse(HttpStatus.NO_CONTENT, ImmutableListMultimap.of(), new byte[0]);
            }
            if (request.getUri().getPath().equals("/0")) {
                return new TestingResponse(
                        HttpStatus.OK,
                        ImmutableListMultimap.<HeaderName, String>builder()
                                .put(CONTENT_TYPE, TRINO_PAGES)
                                .put(TRINO_TASK_INSTANCE_ID_HEADER, "task-instance")
                                .put(TRINO_PAGE_TOKEN_HEADER, "0")
                                .put(TRINO_PAGE_NEXT_TOKEN_HEADER, "1")
                                .put(TRINO_BUFFER_COMPLETE_HEADER, "false")
                                .put(TRINO_TASK_FAILED_HEADER, "false")
                                .build(),
                        payload);
            }
            if (request.getUri().getPath().equals("/1")) {
                return new TestingResponse(
                        HttpStatus.NO_CONTENT,
                        ImmutableListMultimap.<HeaderName, String>builder()
                                .put(TRINO_TASK_INSTANCE_ID_HEADER, "task-instance")
                                .put(TRINO_PAGE_TOKEN_HEADER, "1")
                                .put(TRINO_PAGE_NEXT_TOKEN_HEADER, "1")
                                .put(TRINO_BUFFER_COMPLETE_HEADER, "true")
                                .put(TRINO_TASK_FAILED_HEADER, "false")
                                .build(),
                        new byte[0]);
            }
            return new TestingResponse(HttpStatus.NO_CONTENT, ImmutableListMultimap.of(), new byte[0]);
        };

        DirectExchangeClientFactory factory = new DirectExchangeClientFactory(
                new NodeInfo("test"),
                featuresConfig,
                new DirectExchangeClientConfig(),
                new TestingHttpClient(processor, scheduler),
                new HttpClientConfig(),
                scheduler,
                new ExchangeManagerRegistry(OpenTelemetry.noop(), Tracing.noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig()),
                Optional.empty());
        try (DirectExchangeClient exchangeClient = factory.get(
                new QueryId("query"),
                createRandomExchangeId(),
                Span.getInvalid(),
                new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test"),
                (_, _) -> {},
                RetryPolicy.NONE)) {
            exchangeClient.addLocation(new TaskId(new StageId("query", 1), 0, 0), location, "node-instance");
            exchangeClient.noMoreLocations();

            assertPageEquals(getNextPage(exchangeClient), expectedPage);
            assertThat(getNextPage(exchangeClient)).isNull();
            assertThat(exchangeClient.isFinished()).isTrue();
        }
        finally {
            factory.stop();
        }
    }

    @Test
    public void testStreamingAbortOnUnexpectedChecksumWhenNone()
    {
        URI location = URI.create("http://localhost:8080");
        DataSize maxResponseSize = DataSize.of(10, Unit.MEGABYTE);
        MockExchangeRequestProcessor processor = new MockExchangeRequestProcessor(maxResponseSize);
        processor.addPage(location, createPage(1));
        processor.setComplete(location);

        try (DirectExchangeClient exchangeClient = new DirectExchangeClient(
                "localhost",
                DataIntegrityVerification.NONE,
                new StreamingDirectExchangeBuffer(scheduler, DataSize.of(32, Unit.MEGABYTE)),
                maxResponseSize,
                MAX_RESPONSE_CONTENT_LENGTH,
                1,
                new Duration(1, TimeUnit.MINUTES),
                true,
                new TestingHttpClient(processor, scheduler),
                scheduler,
                new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test"),
                pageBufferClientCallbackExecutor,
                (_, _) -> {})) {
            exchangeClient.addLocation(new TaskId(new StageId("query", 1), 0, 0), location, "node-instance");
            exchangeClient.noMoreLocations();

            assertThatThrownBy(() -> getNextPage(exchangeClient))
                    .isInstanceOf(TrinoException.class)
                    .hasMessageMatching("Checksum verification failure on localhost when reading from http://localhost:8080/0: Expected checksum to be NO_CHECKSUM \\(0x123456789abcdef\\) but is 0x[0-9a-f]+");
            assertThat(getOnlyElement(exchangeClient.getPageBufferClientStatuses()).getRequestsScheduled()).isEqualTo(1);
        }
    }

    private DirectExchangeClient setUpDataCorruption(DataIntegrityVerification dataIntegrityVerification, URI location)
    {
        DataSize maxResponseSize = DataSize.of(10, Unit.MEGABYTE);

        MockExchangeRequestProcessor delegate = new MockExchangeRequestProcessor(maxResponseSize);
        delegate.addPage(location, createPage(1));
        delegate.addPage(location, createPage(2));
        delegate.setComplete(location);

        TestingHttpClient.Processor processor = new TestingHttpClient.Processor()
        {
            private int completedRequests;
            private TestingResponse savedResponse;

            @Override
            public synchronized Response handle(Request request)
                    throws Exception
            {
                if (completedRequests == 0) {
                    verify(savedResponse == null);
                    TestingResponse response = (TestingResponse) delegate.handle(request);
                    checkState(response.getStatusCode() == HttpStatus.OK.code(), "Unexpected status code: %s", response.getStatusCode());
                    byte[] bytes = response.getInputStream().readAllBytes();
                    checkState(bytes.length > 42, "too short");
                    savedResponse = new TestingResponse(HttpStatus.OK, response.getHeaders(), bytes.clone());
                    // corrupt
                    bytes[42]++;
                    completedRequests++;
                    return new TestingResponse(HttpStatus.OK, response.getHeaders(), bytes);
                }

                if (completedRequests == 1) {
                    verify(savedResponse != null);
                    Response response = savedResponse;
                    savedResponse = null;
                    completedRequests++;
                    return response;
                }

                completedRequests++;
                return delegate.handle(request);
            }
        };

        DirectExchangeClient exchangeClient = createDirectExchangeClient(
                dataIntegrityVerification,
                new StreamingDirectExchangeBuffer(scheduler, DataSize.of(32, Unit.MEGABYTE)),
                maxResponseSize,
                1,
                new Duration(1, TimeUnit.MINUTES),
                new TestingHttpClient(processor, scheduler),
                new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test"),
                (_, _) -> {});

        exchangeClient.addLocation(new TaskId(new StageId("query", 1), 0, 0), location, "node-instance");
        exchangeClient.noMoreLocations();

        return exchangeClient;
    }

    @Test
    public void testStreamingClose()
            throws Exception
    {
        DataSize maxResponseSize = DataSize.ofBytes(1);
        MockExchangeRequestProcessor processor = new MockExchangeRequestProcessor(maxResponseSize);

        URI location = URI.create("http://localhost:8080");
        processor.addPage(location, createPage(1));
        processor.addPage(location, createPage(2));
        processor.addPage(location, createPage(3));

        @SuppressWarnings("resource")
        DirectExchangeClient exchangeClient = createDirectExchangeClient(
                new StreamingDirectExchangeBuffer(scheduler, DataSize.ofBytes(1)),
                maxResponseSize,
                new TestingHttpClient(processor, newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-testClose-%s"))));
        exchangeClient.addLocation(new TaskId(new StageId("query", 1), 0, 0), location, "node-instance");
        exchangeClient.noMoreLocations();

        // fetch a page
        assertThat(exchangeClient.isFinished()).isFalse();
        assertPageEquals(getNextPage(exchangeClient), createPage(1));

        // close client while pages are still available
        exchangeClient.close();
        while (!exchangeClient.isFinished()) {
            MILLISECONDS.sleep(10);
        }
        assertThat(exchangeClient.isFinished()).isTrue();
        assertThat(exchangeClient.pollPage()).isNull();
        assertThat(exchangeClient.getStatus().getBufferedPages()).isEqualTo(0);

        PageBufferClientStatus clientStatus = getOnlyElement(exchangeClient.getPageBufferClientStatuses());
        assertThat(clientStatus.getUri()).isEqualTo(location);
        assertThat(clientStatus.getState())
                .describedAs("status")
                .isEqualTo("closed");
        assertThat(clientStatus.getHttpRequestState())
                .describedAs("httpRequestState")
                .isEqualTo("not scheduled");
    }

    @Test
    public void testStreamProtocolClose()
    {
        // a stream closed while the producer still has pages never finishes on its own, so closing the client completes it
        LoopbackExchangeTransport transport = new LoopbackExchangeTransport(true);
        URI location = URI.create("http://localhost:8080/0");
        OutputBufferId bufferId = new OutputBufferId(0);
        PartitionedOutputBuffer outputBuffer = LoopbackExchangeTransport.createOutputBuffer(bufferId, scheduler);
        outputBuffer.enqueue(0, ImmutableList.of(createSerializedPage(1), createSerializedPage(2), createSerializedPage(3)));
        transport.addProducer(location, outputBuffer, bufferId, "node-instance");

        @SuppressWarnings("resource")
        DirectExchangeClient exchangeClient = createStreamingDirectExchangeClient(
                new StreamingDirectExchangeBuffer(scheduler, DataSize.ofBytes(1)),
                new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test"),
                transport,
                DataSize.ofBytes(1));
        exchangeClient.addLocation(new TaskId(new StageId("query", 1), 0, 0), location, "node-instance");
        exchangeClient.noMoreLocations();

        // fetch a page
        assertThat(exchangeClient.isFinished()).isFalse();
        assertPageEquals(getNextPage(exchangeClient), createPage(1));

        // close client while pages are still available
        exchangeClient.close();
        assertThat(exchangeClient.isFinished()).isTrue();
        assertThat(exchangeClient.pollPage()).isNull();
        assertThat(exchangeClient.getStatus().getBufferedPages()).isEqualTo(0);

        PageBufferClientStatus clientStatus = getOnlyElement(exchangeClient.getPageBufferClientStatuses());
        assertThat(clientStatus.getUri()).isEqualTo(location);
        assertThat(clientStatus.getState())
                .describedAs("status")
                .isEqualTo("closed");
        assertThat(clientStatus.getHttpRequestState())
                .describedAs("httpRequestState")
                .isEqualTo("not scheduled");
        transport.close();
    }

    @Test
    public void testStreamProtocolStatus()
    {
        // a stream reports each page batch as a request, along with the streams that failed and those opened to resume
        LoopbackExchangeTransport transport = new LoopbackExchangeTransport(true);
        URI location = URI.create("http://localhost:8080/0");
        OutputBufferId bufferId = new OutputBufferId(0);
        PartitionedOutputBuffer outputBuffer = LoopbackExchangeTransport.createOutputBuffer(bufferId, scheduler);
        Slice page = createSerializedPage(1);
        outputBuffer.enqueue(0, ImmutableList.of(page));
        outputBuffer.setNoMorePages();
        Producer producer = transport.addProducer(location, outputBuffer, bufferId, "node-instance");
        // the first stream breaks before it sends the page, and the next one resumes at it
        producer.resetInNextPageBatch(0);

        @SuppressWarnings("resource")
        DirectExchangeClient exchangeClient = createStreamingDirectExchangeClient(
                new StreamingDirectExchangeBuffer(scheduler, DataSize.of(32, Unit.MEGABYTE)),
                new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test"),
                transport,
                DataSize.of(10, Unit.MEGABYTE));
        exchangeClient.addLocation(new TaskId(new StageId("query", 1), 0, 0), location, "node-instance");
        exchangeClient.noMoreLocations();

        assertPageEquals(getNextPage(exchangeClient), createPage(1));
        assertThat(getNextPage(exchangeClient)).isNull();
        assertThat(exchangeClient.isFinished()).isTrue();

        DirectExchangeClientStatus status = exchangeClient.getStatus();
        assertThat(status.getSuccessfulRequestsCount()).isEqualTo(1);
        assertThat(status.getAverageBytesPerRequest()).isEqualTo(page.length());
        assertThat(status.getFailedStreams()).isEqualTo(1);
        assertThat(status.getReopenedStreams()).isEqualTo(1);

        exchangeClient.close();
        transport.close();
    }

    @Test
    public void testStreamProtocolStaysWithinBudget()
            throws Exception
    {
        // many producers of pages that each take a quarter of the budget
        assertStreamedWithinBudget(128, 2, DataSize.of(1, Unit.MEGABYTE), DataSize.of(4, Unit.MEGABYTE));
        // a page larger than the whole budget
        assertStreamedWithinBudget(1, 1, DataSize.of(4, Unit.MEGABYTE), DataSize.of(1, Unit.MEGABYTE));
    }

    private void assertStreamedWithinBudget(int producerCount, int pagesPerProducer, DataSize pageSize, DataSize budget)
            throws Exception
    {
        Page page = createPage(toIntExact(pageSize.toBytes() / Long.BYTES) - 64);
        Slice serializedPage = createTestingPagesSerdeFactory().createSerializer(Optional.empty()).serialize(page);
        LoopbackExchangeTransport transport = new LoopbackExchangeTransport(true);
        PeakMemoryContext memoryContext = new PeakMemoryContext();

        @SuppressWarnings("resource")
        DirectExchangeClient exchangeClient = new DirectExchangeClient(
                "localhost",
                DataIntegrityVerification.ABORT,
                new StreamingDirectExchangeBuffer(scheduler, budget),
                DataSize.of(10, Unit.MEGABYTE),
                MAX_RESPONSE_CONTENT_LENGTH,
                1,
                new Duration(1, TimeUnit.MINUTES),
                true,
                new TestingHttpClient(_ -> {
                    throw new UnsupportedOperationException("streamed pages need no requests");
                }, scheduler),
                scheduler,
                memoryContext,
                pageBufferClientCallbackExecutor,
                (_, _) -> {},
                "",
                Optional.empty(),
                Optional.of(transport),
                budget,
                Optional.empty());

        for (int producer = 0; producer < producerCount; producer++) {
            URI location = URI.create("http://localhost:8080/" + producer);
            OutputBufferId bufferId = new OutputBufferId(0);
            PartitionedOutputBuffer buffer = LoopbackExchangeTransport.createOutputBuffer(bufferId, scheduler);
            buffer.enqueue(0, nCopies(pagesPerProducer, serializedPage));
            buffer.setNoMorePages();
            transport.addProducer(location, buffer, bufferId, "node-instance");
            exchangeClient.addLocation(new TaskId(new StageId("query", 1), producer, 0), location, "node-instance");
        }
        exchangeClient.noMoreLocations();

        int pages = 0;
        long rows = 0;
        while (!exchangeClient.isFinished()) {
            Slice received = exchangeClient.pollPage();
            if (received == null) {
                exchangeClient.isBlocked().get(10, SECONDS);
                continue;
            }
            pages++;
            rows += getSerializedPagePositionCount(received);
        }
        assertThat(pages).isEqualTo(producerCount * pagesPerProducer);
        assertThat(rows).isEqualTo((long) producerCount * pagesPerProducer * page.getPositionCount());
        // every charge, the pages buffered plus the credit granted for pages not yet received, stayed within the budget and one page
        assertThat(memoryContext.getPeakBytes()).isLessThanOrEqualTo(budget.toBytes() + serializedPage.getRetainedSize());

        exchangeClient.close();
        transport.close();
    }

    @Test
    public void testStreamCreditChargedWhileBufferBusy()
            throws Exception
    {
        // a buffer that spills holds its lock while it writes, so reading its size waits; credit granted meanwhile is
        // charged before the producer may send pages for it, without waiting for the buffer or for a callback thread
        Slice serializedPage = createTestingPagesSerdeFactory().createSerializer(Optional.empty()).serialize(createPage(1));
        CountDownLatch bufferReleased = new CountDownLatch(1);
        StreamingDirectExchangeBuffer buffer = new StreamingDirectExchangeBuffer(scheduler, DataSize.of(1, Unit.MEGABYTE))
        {
            @Override
            public long getRetainedSizeInBytes()
            {
                awaitUninterruptibly(bufferReleased);
                return super.getRetainedSizeInBytes();
            }
        };
        LoopbackExchangeTransport transport = new LoopbackExchangeTransport(true);
        PeakMemoryContext memoryContext = new PeakMemoryContext();

        @SuppressWarnings("resource")
        DirectExchangeClient exchangeClient = new DirectExchangeClient(
                "localhost",
                DataIntegrityVerification.ABORT,
                buffer,
                DataSize.of(10, Unit.MEGABYTE),
                MAX_RESPONSE_CONTENT_LENGTH,
                1,
                new Duration(1, TimeUnit.MINUTES),
                true,
                new TestingHttpClient(_ -> {
                    throw new UnsupportedOperationException("streamed pages need no requests");
                }, scheduler),
                scheduler,
                memoryContext,
                pageBufferClientCallbackExecutor,
                (_, _) -> {},
                "",
                Optional.empty(),
                Optional.of(transport),
                DataSize.of(1, Unit.MEGABYTE),
                Optional.empty());

        URI location = URI.create("http://localhost:8080/0");
        OutputBufferId bufferId = new OutputBufferId(0);
        PartitionedOutputBuffer outputBuffer = LoopbackExchangeTransport.createOutputBuffer(bufferId, scheduler);
        outputBuffer.enqueue(0, ImmutableList.of(serializedPage));
        outputBuffer.setNoMorePages();
        transport.addProducer(location, outputBuffer, bufferId, "node-instance");
        try {
            exchangeClient.addLocation(new TaskId(new StageId("query", 1), 0, 0), location, "node-instance");
            exchangeClient.noMoreLocations();
            assertEventually(() -> assertThat(memoryContext.getPeakBytes()).isGreaterThanOrEqualTo(serializedPage.length()));
        }
        finally {
            bufferReleased.countDown();
        }

        // the page arrives once the buffer takes it
        assertEventually(() -> assertThat(exchangeClient.pollPage()).isEqualTo(serializedPage));
        exchangeClient.close();
        transport.close();
    }

    @Test
    public void testScheduleWhenOneClientFilledBuffer()
    {
        DataSize maxResponseSize = DataSize.of(8, Unit.MEGABYTE);

        URI locationOne = URI.create("http://localhost:8080");
        URI locationTwo = URI.create("http://localhost:8081");
        MockExchangeRequestProcessor processor = new MockExchangeRequestProcessor(maxResponseSize);

        HttpPageBufferClient clientToBeUsed = createHttpPageBufferClient(processor, maxResponseSize, locationOne, new MockClientCallback());
        HttpPageBufferClient clientToBeSkipped = createHttpPageBufferClient(processor, maxResponseSize, locationTwo, new MockClientCallback());
        clientToBeUsed.requestSucceeded(DataSize.of(33, Unit.MEGABYTE).toBytes());
        clientToBeSkipped.requestSucceeded(DataSize.of(1, Unit.MEGABYTE).toBytes());

        @SuppressWarnings("resource")
        DirectExchangeClient exchangeClient = createDirectExchangeClient(
                new StreamingDirectExchangeBuffer(scheduler, DataSize.of(32, Unit.MEGABYTE)),
                maxResponseSize,
                processor);
        exchangeClient.getAllClients().putAll(Map.of(locationOne, clientToBeUsed, locationTwo, clientToBeSkipped));
        exchangeClient.getQueuedClients().addAll(ImmutableList.of(clientToBeUsed, clientToBeSkipped));

        int clientCount = exchangeClient.scheduleRequestIfNecessary();
        // The first client filled the buffer. There is no place for the another one
        assertThat(clientCount).isEqualTo(1);
        assertThat(exchangeClient.getRunningClients()).hasSize(1);
    }

    @Test
    public void testScheduleWhenAllClientsAreEmpty()
    {
        DataSize maxResponseSize = DataSize.of(8, Unit.MEGABYTE);

        URI locationOne = URI.create("http://localhost:8080");
        URI locationTwo = URI.create("http://localhost:8081");
        MockExchangeRequestProcessor processor = new MockExchangeRequestProcessor(maxResponseSize);

        HttpPageBufferClient firstClient = createHttpPageBufferClient(processor, maxResponseSize, locationOne, new MockClientCallback());
        HttpPageBufferClient secondClient = createHttpPageBufferClient(processor, maxResponseSize, locationTwo, new MockClientCallback());

        @SuppressWarnings("resource")
        DirectExchangeClient exchangeClient = createDirectExchangeClient(
                new StreamingDirectExchangeBuffer(scheduler, DataSize.of(32, Unit.MEGABYTE)),
                maxResponseSize,
                processor);
        exchangeClient.getAllClients().putAll(Map.of(locationOne, firstClient, locationTwo, secondClient));
        exchangeClient.getQueuedClients().addAll(ImmutableList.of(firstClient, secondClient));

        int clientCount = exchangeClient.scheduleRequestIfNecessary();
        assertThat(clientCount).isEqualTo(2);
        assertThat(exchangeClient.getRunningClients()).hasSize(2);
    }

    @Test
    public void testScheduleWhenThereIsPendingClient()
    {
        DataSize maxResponseSize = DataSize.of(8, Unit.MEGABYTE);

        URI locationOne = URI.create("http://localhost:8080");
        URI locationTwo = URI.create("http://localhost:8081");

        MockExchangeRequestProcessor processor = new MockExchangeRequestProcessor(maxResponseSize);

        HttpPageBufferClient pendingClient = createHttpPageBufferClient(processor, maxResponseSize, locationOne, new MockClientCallback());
        HttpPageBufferClient clientToBeSkipped = createHttpPageBufferClient(processor, maxResponseSize, locationTwo, new MockClientCallback());

        pendingClient.requestSucceeded(DataSize.of(33, Unit.MEGABYTE).toBytes());

        @SuppressWarnings("resource")
        DirectExchangeClient exchangeClient = createDirectExchangeClient(
                new StreamingDirectExchangeBuffer(scheduler, DataSize.of(32, Unit.MEGABYTE)),
                maxResponseSize,
                processor);
        exchangeClient.getAllClients().putAll(Map.of(locationOne, pendingClient, locationTwo, clientToBeSkipped));
        exchangeClient.getRunningClients().add(pendingClient);
        exchangeClient.getQueuedClients().add(clientToBeSkipped);

        int clientCount = exchangeClient.scheduleRequestIfNecessary();
        // The first client is pending and it reserved the space in the buffer. There is no place for the another one
        assertThat(clientCount).isEqualTo(0);
        assertThat(exchangeClient.getRunningClients()).hasSize(1);
    }

    @Test
    public void testScheduleWhenBufferIsUnbounded()
    {
        DataSize maxResponseSize = DataSize.of(8, Unit.MEGABYTE);

        URI locationOne = URI.create("http://localhost:8080");
        URI locationTwo = URI.create("http://localhost:8081");
        MockExchangeRequestProcessor processor = new MockExchangeRequestProcessor(maxResponseSize);

        HttpPageBufferClient firstClient = createHttpPageBufferClient(processor, maxResponseSize, locationOne, new MockClientCallback());
        HttpPageBufferClient secondClient = createHttpPageBufferClient(processor, maxResponseSize, locationTwo, new MockClientCallback());

        // a large first response would use up any bounded budget, so the second client is scheduled only if the budget stays unlimited
        firstClient.requestSucceeded(DataSize.of(1, Unit.PETABYTE).toBytes());
        // an unlimited capacity times an even multiplier is the product that used to wrap negative
        int evenMultiplier = 2;

        // the query retry buffer always reports unlimited free capacity
        @SuppressWarnings("resource")
        DirectExchangeClient exchangeClient = createDirectExchangeClient(
                DataIntegrityVerification.ABORT,
                new DeduplicatingDirectExchangeBuffer(
                        scheduler,
                        DataSize.of(1, Unit.MEGABYTE),
                        RetryPolicy.QUERY,
                        new ExchangeManagerRegistry(OpenTelemetry.noop(), Tracing.noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig()),
                        Optional.empty(),
                        new QueryId("query"),
                        Span.getInvalid(),
                        createRandomExchangeId()),
                maxResponseSize,
                evenMultiplier,
                new Duration(1, TimeUnit.MINUTES),
                new TestingHttpClient(processor, scheduler),
                new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test"),
                (_, _) -> {});
        exchangeClient.getAllClients().putAll(Map.of(locationOne, firstClient, locationTwo, secondClient));
        exchangeClient.getQueuedClients().addAll(ImmutableList.of(firstClient, secondClient));

        int clientCount = exchangeClient.scheduleRequestIfNecessary();
        assertThat(clientCount).isEqualTo(2);
        assertThat(exchangeClient.getRunningClients()).hasSize(2);
    }

    @Test
    @Timeout(10)
    public void testMemoryChargeMatchesBufferAfterDelayedUpdate()
            throws Exception
    {
        DataSize maxResponseSize = DataSize.of(10, Unit.MEGABYTE);
        TaskId taskId = new TaskId(new StageId("query", 1), 0, 0);
        StreamingDirectExchangeBuffer buffer = new StreamingDirectExchangeBuffer(scheduler, DataSize.of(1, Unit.MEGABYTE));
        buffer.addTask(taskId);
        HoldFirstUpdateMemoryContext memoryContext = new HoldFirstUpdateMemoryContext();

        @SuppressWarnings("resource")
        DirectExchangeClient exchangeClient = createDirectExchangeClient(
                DataIntegrityVerification.ABORT,
                buffer,
                maxResponseSize,
                1,
                new Duration(1, TimeUnit.MINUTES),
                new TestingHttpClient(new MockExchangeRequestProcessor(maxResponseSize), scheduler),
                memoryContext,
                (_, _) -> {});

        // a reader takes the only page, and is delayed before it charges memory for the now empty buffer
        buffer.addPages(taskId, ImmutableList.of(createSerializedPage(1)));
        Future<Slice> delayedPoll = scheduler.submit(exchangeClient::pollPage);
        FutureTask<Slice> secondPoll = new FutureTask<>(exchangeClient::pollPage);
        try {
            memoryContext.awaitHeldUpdate();

            // meanwhile two pages arrive, and another reader takes one and charges memory for the page left,
            // unless it has to wait for the delayed reader to finish its update
            buffer.addPages(taskId, ImmutableList.of(createSerializedPage(2), createSerializedPage(3)));
            Thread secondReader = new Thread(secondPoll, "test-second-reader");
            secondReader.setDaemon(true);
            secondReader.start();
            assertEventually(() -> assertThat(secondPoll.isDone() || secondReader.getState() == Thread.State.WAITING)
                    .describedAs("second reader is done or waiting")
                    .isTrue());
        }
        finally {
            memoryContext.releaseHeldUpdate();
        }

        assertThat(delayedPoll.get(10, SECONDS)).isNotNull();
        assertThat(secondPoll.get(10, SECONDS)).isNotNull();
        assertThat(memoryContext.getBytes()).isEqualTo(buffer.getRetainedSizeInBytes());

        exchangeClient.close();
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    public void testFetchGateStopsNewGetsAllowsDeleteAndCoalesces()
            throws Exception
    {
        DataSize maxResponseSize = DataSize.of(1, Unit.MEGABYTE);
        URI locationInFlight = URI.create("http://localhost:8080");
        URI locationCompleting = URI.create("http://localhost:8081");
        URI locationGatedOne = URI.create("http://localhost:8082");
        URI locationGatedTwo = URI.create("http://localhost:8083");

        MockExchangeRequestProcessor processor = new MockExchangeRequestProcessor(maxResponseSize);
        processor.addPage(locationInFlight, createSerializedPage(10));
        processor.setComplete(locationInFlight);
        processor.setComplete(locationCompleting);
        processor.addPage(locationGatedOne, createSerializedPage(20));
        processor.setComplete(locationGatedOne);
        processor.addPage(locationGatedTwo, createSerializedPage(30));
        processor.setComplete(locationGatedTwo);

        CountDownLatch inFlightStarted = new CountDownLatch(2);
        CountDownLatch releaseInFlight = new CountDownLatch(1);
        AtomicInteger inFlightGets = new AtomicInteger();
        AtomicInteger completingGets = new AtomicInteger();
        AtomicInteger completingDeletes = new AtomicInteger();
        AtomicInteger gatedOneGets = new AtomicInteger();
        AtomicInteger gatedTwoGets = new AtomicInteger();

        AtomicBoolean open = new AtomicBoolean(true);
        SettableFuture<Void> reopen = SettableFuture.create();
        AtomicInteger whenOpenCalls = new AtomicInteger();
        DirectExchangeClient.FetchGate gate = new DirectExchangeClient.FetchGate()
        {
            @Override
            public boolean isOpen()
            {
                return open.get();
            }

            @Override
            public ListenableFuture<Void> whenOpen()
            {
                whenOpenCalls.incrementAndGet();
                return reopen;
            }
        };

        StreamingDirectExchangeBuffer buffer = new StreamingDirectExchangeBuffer(scheduler, DataSize.of(4, Unit.MEGABYTE));
        SimpleLocalMemoryContext memoryContext = new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test");
        try (ExecutorService httpExecutor = newCachedThreadPool(daemonThreadsNamed("test-fetch-gate-http-%s"));
                TestingHttpClient httpClient = new TestingHttpClient(request -> {
                    String uri = request.getUri().toString();
                    if (request.getMethod().equals("DELETE") && uri.startsWith(locationCompleting.toString())) {
                        completingDeletes.incrementAndGet();
                    }
                    else if (request.getMethod().equals("GET")) {
                        if ((uri.startsWith(locationInFlight.toString()) && inFlightGets.incrementAndGet() == 1)
                                || (uri.startsWith(locationCompleting.toString()) && completingGets.incrementAndGet() == 1)) {
                            inFlightStarted.countDown();
                            try {
                                assertThat(releaseInFlight.await(10, SECONDS)).isTrue();
                            }
                            catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new RuntimeException(e);
                            }
                        }
                        else if (uri.startsWith(locationGatedOne.toString())) {
                            gatedOneGets.incrementAndGet();
                        }
                        else if (uri.startsWith(locationGatedTwo.toString())) {
                            gatedTwoGets.incrementAndGet();
                        }
                    }
                    return processor.handle(request);
                }, httpExecutor);
                DirectExchangeClient exchangeClient = new DirectExchangeClient(
                        "localhost",
                        DataIntegrityVerification.ABORT,
                        buffer,
                        maxResponseSize,
                        MAX_RESPONSE_CONTENT_LENGTH,
                        2,
                        new Duration(10, SECONDS),
                        false,
                        httpClient,
                        scheduler,
                        memoryContext,
                        pageBufferClientCallbackExecutor,
                        (_, _) -> {})) {
            exchangeClient.setFetchGate(gate);
            exchangeClient.addLocation(new TaskId(new StageId("query", 1), 0, 0), locationInFlight, "node-instance");
            exchangeClient.addLocation(new TaskId(new StageId("query", 1), 1, 0), locationCompleting, "node-instance");
            assertThat(inFlightStarted.await(10, SECONDS)).isTrue();

            // Close gate while both GETs are in flight; adding more locations must not GET and must coalesce whenOpen().
            open.set(false);
            exchangeClient.addLocation(new TaskId(new StageId("query", 1), 2, 0), locationGatedOne, "node-instance");
            exchangeClient.addLocation(new TaskId(new StageId("query", 1), 3, 0), locationGatedTwo, "node-instance");
            exchangeClient.noMoreLocations();

            releaseInFlight.countDown();
            assertEventually(() -> {
                assertThat(buffer.getBufferedPageCount()).isEqualTo(1);
                assertThat(completingDeletes).hasValue(1);
                assertThat(memoryContext.getBytes()).isEqualTo(buffer.getRetainedSizeInBytes()).isPositive();
            });
            pageBufferClientCallbackExecutor.submit(() -> {}).get(10, SECONDS);
            assertThat(inFlightGets).hasValue(1);
            assertThat(gatedOneGets).hasValue(0);
            assertThat(gatedTwoGets).hasValue(0);
            assertThat(whenOpenCalls).hasValue(1);

            // Reopening resumes all gated clients via the coalesced callback.
            open.set(true);
            reopen.set(null);
            int pagesRead = 0;
            while (!exchangeClient.isFinished()) {
                Slice page = getNextPage(exchangeClient);
                if (page != null) {
                    pagesRead++;
                }
            }
            assertThat(pagesRead).isEqualTo(3);
            assertThat(gatedOneGets.get()).isGreaterThanOrEqualTo(1);
            assertThat(gatedTwoGets.get()).isGreaterThanOrEqualTo(1);
        }
        assertThat(memoryContext.getBytes()).isZero();
    }

    private DirectExchangeClient createDirectExchangeClient(DirectExchangeBuffer buffer, DataSize maxResponseSize, TestingHttpClient.Processor processor)
    {
        return createDirectExchangeClient(buffer, maxResponseSize, new TestingHttpClient(processor, scheduler));
    }

    private DirectExchangeClient createDirectExchangeClient(DirectExchangeBuffer buffer, DataSize maxResponseSize, TestingHttpClient httpClient)
    {
        return createDirectExchangeClient(buffer, maxResponseSize, new Duration(1, TimeUnit.MINUTES), httpClient);
    }

    private DirectExchangeClient createDirectExchangeClient(DirectExchangeBuffer buffer, DataSize maxResponseSize, Duration maxErrorDuration, TestingHttpClient httpClient)
    {
        return createDirectExchangeClient(
                DataIntegrityVerification.ABORT,
                buffer,
                maxResponseSize,
                1,
                maxErrorDuration,
                httpClient,
                new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test"),
                (_, _) -> {});
    }

    private DirectExchangeClient createDirectExchangeClient(
            DataIntegrityVerification dataIntegrityVerification,
            DirectExchangeBuffer buffer,
            DataSize maxResponseSize,
            int concurrentRequestMultiplier,
            Duration maxErrorDuration,
            TestingHttpClient httpClient,
            LocalMemoryContext memoryContext,
            TaskFailureListener taskFailureListener)
    {
        return new DirectExchangeClient(
                "localhost",
                dataIntegrityVerification,
                buffer,
                maxResponseSize,
                MAX_RESPONSE_CONTENT_LENGTH,
                concurrentRequestMultiplier,
                maxErrorDuration,
                true,
                httpClient,
                scheduler,
                memoryContext,
                pageBufferClientCallbackExecutor,
                taskFailureListener);
    }

    private DirectExchangeClient createStreamingDirectExchangeClient(DirectExchangeBuffer buffer, LocalMemoryContext memoryContext, LoopbackExchangeTransport transport, DataSize budget)
    {
        return new DirectExchangeClient(
                "localhost",
                DataIntegrityVerification.ABORT,
                buffer,
                DataSize.of(10, Unit.MEGABYTE),
                MAX_RESPONSE_CONTENT_LENGTH,
                1,
                new Duration(1, TimeUnit.MINUTES),
                true,
                new TestingHttpClient(_ -> {
                    throw new UnsupportedOperationException("streamed pages need no requests");
                }, scheduler),
                scheduler,
                memoryContext,
                pageBufferClientCallbackExecutor,
                (_, _) -> {},
                "",
                Optional.empty(),
                Optional.of(transport),
                budget,
                Optional.empty());
    }

    private HttpPageBufferClient createHttpPageBufferClient(TestingHttpClient.Processor processor, DataSize expectedMaxSize, URI location, PullPageBufferClient.ClientCallback callback)
    {
        return new HttpPageBufferClient(
                "localhost",
                new TestingHttpClient(processor, scheduler),
                DataIntegrityVerification.ABORT,
                expectedMaxSize,
                MAX_RESPONSE_CONTENT_LENGTH,
                new Duration(1, TimeUnit.MINUTES),
                true,
                TASK_ID,
                location,
                "node-instance",
                callback,
                scheduler,
                pageBufferClientCallbackExecutor);
    }

    private static Page createPage(int size)
    {
        return new Page(BlockAssertions.createLongSequenceBlock(0, size));
    }

    private Slice createSerializedPage(int size)
    {
        return serdeFactory.createSerializer(Optional.empty()).serialize(createPage(size));
    }

    private static Slice getNextPage(DirectExchangeClient exchangeClient)
    {
        ListenableFuture<Slice> futurePage = Futures.transform(exchangeClient.isBlocked(), _ -> exchangeClient.isFinished() ? null : exchangeClient.pollPage(), directExecutor());
        return tryGetFutureValue(futurePage, 100, TimeUnit.SECONDS).orElse(null);
    }

    private void assertPageEquals(Slice actualPage, Page expectedPage)
    {
        assertThat(actualPage).isNotNull();
        assertThat(getSerializedPagePositionCount(actualPage)).isEqualTo(expectedPage.getPositionCount());
        assertThat(serdeFactory.createDeserializer(Optional.empty()).deserialize(actualPage).getChannelCount()).isEqualTo(expectedPage.getChannelCount());
    }

    private static void assertStatus(
            PageBufferClientStatus clientStatus,
            URI location,
            String status,
            int pagesReceived,
            int requestsScheduled,
            int requestsCompleted,
            String httpRequestState)
    {
        assertThat(clientStatus.getUri()).isEqualTo(location);
        assertThat(clientStatus.getState())
                .describedAs("status")
                .isEqualTo(status);
        assertThat(clientStatus.getPagesReceived())
                .describedAs("pagesReceived")
                .isEqualTo(pagesReceived);
        assertThat(clientStatus.getRequestsScheduled())
                .describedAs("requestsScheduled")
                .isEqualTo(requestsScheduled);
        assertThat(clientStatus.getRequestsCompleted())
                .describedAs("requestsCompleted")
                .isEqualTo(requestsCompleted);
        assertThat(clientStatus.getHttpRequestState())
                .describedAs("httpRequestState")
                .isEqualTo(httpRequestState);
    }

    private static class PeakMemoryContext
            implements LocalMemoryContext
    {
        private final AtomicLong bytes = new AtomicLong();
        private final AtomicLong peakBytes = new AtomicLong();

        @Override
        public long getBytes()
        {
            return bytes.get();
        }

        @Override
        public ListenableFuture<Void> setBytes(long bytes)
        {
            this.bytes.set(bytes);
            peakBytes.accumulateAndGet(bytes, Math::max);
            return immediateVoidFuture();
        }

        @Override
        public ListenableFuture<Void> addBytes(long delta)
        {
            return setBytes(bytes.get() + delta);
        }

        @Override
        public boolean trySetBytes(long bytes)
        {
            setBytes(bytes);
            return true;
        }

        @Override
        public void close() {}

        public long getPeakBytes()
        {
            return peakBytes.get();
        }
    }

    private static class MockClientCallback
            implements PullPageBufferClient.ClientCallback
    {
        @Override
        public boolean addPages(PageBufferClient client, List<Slice> pages)
        {
            return false;
        }

        @Override
        public void requestComplete(PullPageBufferClient client) {}

        @Override
        public void clientFinished(PageBufferClient client) {}

        @Override
        public void clientFailed(PageBufferClient client, Throwable cause) {}
    }

    // Blocks the first setBytes call, after the caller has read the size and before the size is stored, until released
    private static class HoldFirstUpdateMemoryContext
            implements LocalMemoryContext
    {
        private final AtomicBoolean holdFirstUpdate = new AtomicBoolean(true);
        private final CountDownLatch updateHeld = new CountDownLatch(1);
        private final CountDownLatch updateReleased = new CountDownLatch(1);
        private final AtomicLong bytes = new AtomicLong();

        public void awaitHeldUpdate()
                throws InterruptedException
        {
            updateHeld.await();
        }

        public void releaseHeldUpdate()
        {
            updateReleased.countDown();
        }

        @Override
        public long getBytes()
        {
            return bytes.get();
        }

        @Override
        public ListenableFuture<Void> setBytes(long bytes)
        {
            if (holdFirstUpdate.compareAndSet(true, false)) {
                updateHeld.countDown();
                awaitUninterruptibly(updateReleased);
            }
            this.bytes.set(bytes);
            return immediateVoidFuture();
        }

        @Override
        public ListenableFuture<Void> addBytes(long delta)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean trySetBytes(long bytes)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close()
        {
            throw new UnsupportedOperationException();
        }
    }
}
